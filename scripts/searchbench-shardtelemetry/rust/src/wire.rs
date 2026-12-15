//! Only loopback endpoints. API counters remain distinct from network bytes.
use std::time::Duration;

use eden_logger_export::ExportLogsServiceResponse;
use prost::Message;
use reqwest::{Client, Response, StatusCode};
use shard_telemetry::{NativeLogTransferConfig, ShardTelemetryClient};

use crate::{
    Result,
    config::{self, Arm, Config},
};

pub struct Wire {
    pub runtime: tokio::runtime::Runtime,
    pub native: Option<(ShardTelemetryClient, NativeLogTransferConfig)>,
    client: Client,
    token: String,
    tenant: String,
    receiver: String,
    flush: String,
    timeout: Duration,
}

impl Wire {
    pub fn new(cfg: &Config, arm: Arm) -> Result<Self> {
        let runtime = config::runtime()?;
        let native = if arm == Arm::Native {
            let client = config::client()?;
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
        let client = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .build()?;
        Ok(Self {
            runtime,
            native,
            client,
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

    async fn post(&self, url: &str, payload: Vec<u8>, expected: StatusCode) -> Result<Vec<u8>> {
        let response = self
            .client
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
        body(response).await
    }

    pub fn send(&self, bytes: Vec<u8>) -> Result<usize> {
        let body = self
            .runtime
            .block_on(self.post(&self.receiver, bytes, StatusCode::OK))?;
        check_receipt(&body)?;
        Ok(body.len())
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
