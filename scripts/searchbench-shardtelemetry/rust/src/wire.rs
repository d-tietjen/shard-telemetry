//! Only loopback endpoints. API counters remain distinct from network bytes.
use std::path::Path;
use std::time::Duration;

use eden_logger_export::ExportLogsServiceResponse;
use prost::Message;
use reqwest::{Client, Response, StatusCode};
use shard_telemetry::{NativeLogTransferConfig, ShardTelemetryClient};

use crate::{
    Result,
    config::{self, Arm, Config},
};

mod capture;
mod observed;
#[cfg(test)]
mod tests;

enum Http {
    Original(Client),
    Observed(observed::Http),
}

impl Http {
    fn attach(&self, client: ShardTelemetryClient) -> ShardTelemetryClient {
        match self {
            Self::Observed(obs) => client.with_exchange_observer(obs.recorder.clone()),
            Self::Original(_) => client,
        }
    }
}

pub struct Wire {
    pub runtime: tokio::runtime::Runtime,
    pub native: Option<(ShardTelemetryClient, NativeLogTransferConfig)>,
    http: Http,
    token: String,
    tenant: String,
    receiver: String,
    flush: String,
    timeout: Duration,
}

impl Wire {
    pub fn new(cfg: &Config, arm: Arm, observations: Option<&Path>) -> Result<Self> {
        let runtime = config::runtime()?;
        let http = match observations {
            Some(path) => Http::Observed(observed::Http::new(path)?),
            None => Http::Original(
                Client::builder()
                    .no_proxy()
                    .redirect(reqwest::redirect::Policy::none())
                    .build()?,
            ),
        };
        let native = if arm == Arm::Native {
            let client = http.attach(config::client()?);
            let caps = runtime.block_on(client.describe())?;
            if u32::from(caps.logical_partitions[0]) != cfg.partitions || !caps.append_queryable {
                return Err("native partition or indexed acknowledgement contract differs".into());
            }
            let mut transfer = NativeLogTransferConfig::new(cfg.tenant.as_str());
            transfer.max_sender_bytes = crate::memory::SENDER_BYTES;
            transfer.max_frame_bytes = transfer.max_frame_bytes.min(cfg.max_request_bytes);
            Some((client, transfer))
        } else {
            None
        };
        Ok(Self {
            runtime,
            native,
            http,
            token: config::token()?,
            tenant: cfg.tenant.clone(),
            receiver: format!(
                "http://{}/v1/logs",
                config::endpoint("ST_OTLP_PORT", 34318)?
            ),
            flush: format!("http://{}/flush", config::endpoint("ST_HTTP_PORT", 32100)?),
            timeout: Duration::from_secs(cfg.timeout_seconds),
        })
    }

    pub fn check_observer(&self) -> Result<()> {
        if let Http::Observed(observed) = &self.http {
            observed.recorder.check()?;
        }
        Ok(())
    }

    pub fn reader(&self, client: ShardTelemetryClient) -> crate::reads::Reader {
        let client = match &self.http {
            Http::Original(_) => client,
            Http::Observed(obs) => client.with_exchange_observer(std::sync::Arc::new(
                capture::ProbeObserver(obs.recorder.clone()),
            )),
        };
        crate::reads::Reader::Remote(client)
    }

    pub fn finish_observer(&self) -> Result<Option<serde_json::Value>> {
        match &self.http {
            Http::Original(_) => Ok(None),
            Http::Observed(observed) => observed.recorder.finish(self.native.is_some()).map(Some),
        }
    }

    async fn post(&self, url: &str, payload: Vec<u8>, expected: StatusCode) -> Result<usize> {
        let client = match &self.http {
            Http::Observed(observed) => return observed.post(self, url, payload, expected).await,
            Http::Original(client) => client,
        };
        let response = client
            .post(url)
            .bearer_auth(&self.token)
            .header("X-Scope-OrgID", &self.tenant)
            .header("Content-Type", "application/x-protobuf")
            .timeout(self.timeout)
            .body(payload)
            .send()
            .await?;
        if response.status() != expected {
            return Err(format!("receiver failed with HTTP {}", response.status()).into());
        }
        let body = body(response).await?;
        if expected == StatusCode::OK {
            check_receipt(&body)?;
        }
        Ok(body.len())
    }

    pub fn send(&self, bytes: Vec<u8>) -> Result<usize> {
        self.runtime
            .block_on(self.post(&self.receiver, bytes, StatusCode::OK))
    }

    pub fn settle(&self) -> Result<()> {
        self.runtime
            .block_on(self.post(&self.flush, Vec::new(), StatusCode::NO_CONTENT))?;
        Ok(())
    }
}

async fn body(mut response: Response) -> Result<Vec<u8>> {
    let mut buffer = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        if buffer.len().saturating_add(chunk.len()) > 64 << 10 {
            return Err("OTLP response exceeds 64 KiB".into());
        }
        buffer.extend_from_slice(&chunk);
    }
    Ok(buffer)
}

pub fn check_receipt(bytes: &[u8]) -> Result<()> {
    if let Some(partial) = ExportLogsServiceResponse::decode(bytes)?.partial_success
        && (partial.rejected_log_records != 0 || !partial.error_message.is_empty())
    {
        return Err(format!(
            "OTLP partial success or warning, rejected {} records",
            partial.rejected_log_records
        )
        .into());
    }
    Ok(())
}
