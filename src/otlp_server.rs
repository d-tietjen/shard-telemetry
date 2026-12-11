use std::borrow::Cow;
use std::future::Future;
use std::io::Read;
use std::net::SocketAddr;
use std::sync::Arc;

use axum::Router;
use axum::body::to_bytes;
use axum::extract::{Request as HttpRequest, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use flate2::read::GzDecoder;
use foldhash::{HashMap, HashMapExt};
use opentelemetry_proto::tonic::collector::{
    logs::v1::{
        ExportLogsServiceRequest, ExportLogsServiceResponse,
        logs_service_server::{LogsService, LogsServiceServer},
    },
    metrics::v1::{
        ExportMetricsServiceRequest, ExportMetricsServiceResponse,
        metrics_service_server::{MetricsService, MetricsServiceServer},
    },
    trace::v1::{
        ExportTraceServiceRequest, ExportTraceServiceResponse,
        trace_service_server::{TraceService, TraceServiceServer},
    },
};
use prost::Message;
use rayon::prelude::*;
use serde::Serialize;
use serde::de::DeserializeOwned;
use tonic::codec::CompressionEncoding;
use tonic::service::interceptor::InterceptedService;
use tonic::{Request, Response as GrpcResponse, Status};

use crate::production::IngestBufferAdmission;
use crate::{
    DurableTelemetryStore, LokiApiError, NativePartitionAppend, OtlpLogDecoder,
    OtlpTelemetryDecoder, ProductionRuntime, ServiceState, ShardTelemetryConfig, TelemetryError,
    TelemetryResult, TelemetryRouter, prepare_log_envelope_with_context, prepare_metric_envelope,
    prepare_trace_envelope,
};

/// Production OTLP receiver limits and single-tenant identity.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OtlpReceiverConfig {
    /// Authenticated tenant assigned to OTLP data.
    pub tenant: Arc<str>,
    /// Maximum decompressed request body. Defaults to 64 MiB.
    pub max_request_bytes: usize,
    /// Per-signal partition and bounded storage configuration.
    pub signals: ShardTelemetryConfig,
    /// Wait for owner-stripe query visibility before acknowledging.
    pub wait_for_index: bool,
}

impl Default for OtlpReceiverConfig {
    fn default() -> Self {
        Self {
            tenant: Arc::from("default"),
            max_request_bytes: 64 * 1024 * 1024,
            signals: ShardTelemetryConfig::default(),
            wait_for_index: true,
        }
    }
}

impl OtlpReceiverConfig {
    fn validate(&self) -> TelemetryResult<()> {
        self.signals.validate()?;
        if self.tenant.is_empty() {
            return Err(TelemetryError::InvalidConfiguration(
                "OTLP tenant must not be empty".into(),
            ));
        }
        if self.max_request_bytes == 0 || self.max_request_bytes > 64 * 1024 * 1024 {
            return Err(TelemetryError::InvalidConfiguration(
                "OTLP request limit must be in 1..=64 MiB".into(),
            ));
        }
        Ok(())
    }
}

/// Shared OTLP transport implementation backed by the durable telemetry store.
#[derive(Clone)]
pub struct OtlpIngestService {
    store: Arc<DurableTelemetryStore>,
    config: OtlpReceiverConfig,
    router: TelemetryRouter,
    production: Option<Arc<ProductionRuntime>>,
}

impl std::fmt::Debug for OtlpIngestService {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("OtlpIngestService")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl OtlpIngestService {
    /// Creates a transport-independent OTLP ingestion service.
    pub fn new(
        store: Arc<DurableTelemetryStore>,
        mut config: OtlpReceiverConfig,
    ) -> TelemetryResult<Self> {
        config.validate()?;
        if let Some(maximum) = store.bounded_ingest_bytes() {
            config.max_request_bytes = config.max_request_bytes.min(maximum);
        }
        let router = TelemetryRouter::from_config(&config.signals);
        Ok(Self {
            store,
            router,
            config,
            production: None,
        })
    }

    /// Attaches the shared fail-closed authentication, lifecycle, and admission runtime.
    #[must_use]
    pub fn with_production(mut self, production: Option<Arc<ProductionRuntime>>) -> Self {
        self.production = production;
        self
    }

    fn ingest_logs(&self, request: ExportLogsServiceRequest) -> Result<usize, LokiApiError> {
        let events = OtlpLogDecoder
            .decode_request(&request)
            .map_err(|error| LokiApiError::bad_request(error.to_string()))?;
        let item_count = events.len();
        let mut partitions = HashMap::new();
        let mut routing_identities = HashMap::<(usize, usize), Vec<u8>>::new();
        for event in events {
            let identity_key = (
                Arc::as_ptr(&event.resource) as usize,
                Arc::as_ptr(&event.scope) as usize,
            );
            let identity = match routing_identities.entry(identity_key) {
                std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::hash_map::Entry::Vacant(entry) => entry.insert(
                    rmp_serde::to_vec(&(event.resource.as_ref(), event.scope.as_ref()))
                        .map_err(|error| LokiApiError::bad_request(error.to_string()))?,
                ),
            };
            let partition = self
                .router
                .log(&self.config.tenant, event.trace_id, identity);
            partitions
                .entry(partition)
                .or_insert_with(Vec::new)
                .push(event);
        }
        let mut appends = self.store.install_append_parallelism(|| {
            partitions
                .into_par_iter()
                .map(|(topic_partition, events)| {
                    let (envelope, transient_context) =
                        prepare_log_envelope_with_context(&self.config.tenant, &events)
                            .map_err(|error| LokiApiError::bad_request(error.to_string()))?;
                    Ok(NativePartitionAppend {
                        topic_partition,
                        envelope,
                        transient_context: Some(transient_context),
                    })
                })
                .collect::<Result<Vec<_>, LokiApiError>>()
        })?;
        appends.sort_unstable_by_key(|append| append.topic_partition);
        self.append(appends)?;
        Ok(item_count)
    }

    fn ingest_traces(&self, request: ExportTraceServiceRequest) -> Result<usize, LokiApiError> {
        let decoder = OtlpTelemetryDecoder;
        let events = decoder
            .decode_trace_request(&self.config.tenant, &request)
            .map_err(|error| LokiApiError::bad_request(error.to_string()))?;
        let item_count = events.len();
        let partitions = decoder.partition_traces_unordered(&self.router, events);
        let mut appends = self.store.install_append_parallelism(|| {
            partitions
                .into_par_iter()
                .map(|(topic_partition, events)| {
                    Ok(NativePartitionAppend {
                        topic_partition,
                        envelope: prepare_trace_envelope(topic_partition, events)
                            .map_err(|error| LokiApiError::bad_request(error.to_string()))?,
                        transient_context: None,
                    })
                })
                .collect::<Result<Vec<_>, LokiApiError>>()
        })?;
        appends.sort_unstable_by_key(|append| append.topic_partition);
        self.append(appends)?;
        Ok(item_count)
    }

    fn ingest_metrics(&self, request: ExportMetricsServiceRequest) -> Result<usize, LokiApiError> {
        let decoder = OtlpTelemetryDecoder;
        let events = decoder
            .decode_metric_request(&self.config.tenant, &request)
            .map_err(|error| LokiApiError::bad_request(error.to_string()))?;
        let item_count = events.len();
        let series = decoder.partition_metrics_unordered(&self.router, events);
        let mut appends = self.store.install_append_parallelism(|| {
            series
                .into_par_iter()
                .map(|((topic_partition, fingerprint), events)| {
                    Ok((
                        topic_partition,
                        fingerprint,
                        NativePartitionAppend {
                            topic_partition,
                            envelope: prepare_metric_envelope(topic_partition, events)
                                .map_err(|error| LokiApiError::bad_request(error.to_string()))?,
                            transient_context: None,
                        },
                    ))
                })
                .collect::<Result<Vec<_>, LokiApiError>>()
        })?;
        appends.sort_unstable_by_key(|(partition, fingerprint, _)| (*partition, *fingerprint));
        // Each partition is contiguous after sorting, so its nth series can
        // go directly to round n without searching every prior round.
        let mut rounds = Vec::<Vec<NativePartitionAppend>>::new();
        let mut current_partition = None;
        let mut partition_round = 0;
        for (topic_partition, _, append) in appends {
            if current_partition != Some(topic_partition) {
                current_partition = Some(topic_partition);
                partition_round = 0;
            }
            if rounds.len() == partition_round {
                rounds.push(Vec::new());
            }
            rounds[partition_round].push(append);
            partition_round += 1;
        }
        for appends in rounds {
            self.append(appends)?;
        }
        Ok(item_count)
    }

    fn append(&self, partitions: Vec<NativePartitionAppend>) -> Result<(), LokiApiError> {
        if partitions.is_empty() {
            return Ok(());
        }
        self.store
            .append_prepared_telemetry_partitions(partitions, self.config.wait_for_index)
            .map(|_| ())
    }

    fn grpc_request_size<T: Message>(&self, request: &T) -> Result<usize, Status> {
        let encoded_len = request.encoded_len();
        if encoded_len > self.config.max_request_bytes {
            return Err(Status::resource_exhausted(
                "OTLP request exceeds the configured decompressed limit",
            ));
        }
        Ok(encoded_len)
    }

    #[allow(clippy::result_large_err)]
    fn authorize_http(
        &self,
        headers: &HeaderMap,
    ) -> Result<Option<tokio::sync::OwnedSemaphorePermit>, Response> {
        validate_http_tenant(headers, &self.config.tenant)?;
        let Some(runtime) = &self.production else {
            return Ok(None);
        };
        let authenticated = bearer_token(headers).is_some_and(|token| runtime.authenticates(token));
        if !authenticated {
            if bearer_token(headers).is_none() {
                runtime.record_authentication_failure();
            }
            return Err(otlp_http_error(
                StatusCode::UNAUTHORIZED,
                "valid production bearer token is required",
            ));
        }
        runtime.try_http().map(Some).ok_or_else(|| {
            otlp_http_error(
                StatusCode::TOO_MANY_REQUESTS,
                "HTTP concurrency limit exceeded",
            )
        })
    }

    fn authorize_grpc<T>(&self, request: &Request<T>) -> Result<(), Status> {
        let observed_tenant = request
            .metadata()
            .get("x-scope-orgid")
            .and_then(|value| value.to_str().ok());
        if observed_tenant.is_some_and(|tenant| tenant != self.config.tenant.as_ref()) {
            return Err(Status::permission_denied(
                "OTLP tenant does not match the authenticated tenant",
            ));
        }
        let Some(runtime) = &self.production else {
            return Ok(());
        };
        let authenticated = request
            .metadata()
            .get("authorization")
            .and_then(|value| value.to_str().ok())
            .and_then(strip_bearer)
            .is_some_and(|token| runtime.authenticates(token));
        if !authenticated {
            return Err(Status::unauthenticated(
                "valid production bearer token is required",
            ));
        }
        Ok(())
    }

    fn reserve_ingest(
        &self,
        source_bytes: usize,
    ) -> Result<Option<tokio::sync::OwnedSemaphorePermit>, StatusCode> {
        let Some(runtime) = &self.production else {
            return Ok(None);
        };
        runtime.try_ingest(source_bytes).map(Some).ok_or_else(|| {
            if runtime.lifecycle().state() == ServiceState::Ready {
                StatusCode::TOO_MANY_REQUESTS
            } else {
                StatusCode::SERVICE_UNAVAILABLE
            }
        })
    }

    fn reserve_ingest_buffer(&self) -> Result<Option<IngestBufferAdmission>, StatusCode> {
        let Some(runtime) = &self.production else {
            return Ok(None);
        };
        runtime.try_ingest_buffer().map_err(|state| {
            if state == ServiceState::Ready {
                StatusCode::TOO_MANY_REQUESTS
            } else {
                StatusCode::SERVICE_UNAVAILABLE
            }
        })
    }

    #[allow(clippy::result_large_err)]
    fn admit_grpc_body(&self, mut request: Request<()>) -> Result<Request<()>, Status> {
        self.authorize_grpc(&request)?;
        if let Some(admission) = self
            .reserve_ingest_buffer()
            .map_err(grpc_admission_status)?
        {
            request.extensions_mut().insert(admission);
        }
        Ok(request)
    }

    fn record_ingest(&self, source_bytes: usize, records: usize) {
        if let Some(runtime) = &self.production {
            runtime.record_ingest(source_bytes, records);
        }
    }

    async fn grpc_export<T, R>(
        &self,
        request: Request<T>,
        ingest: fn(&Self, T) -> Result<usize, LokiApiError>,
    ) -> Result<GrpcResponse<R>, Status>
    where
        T: Message + Send + 'static,
        R: Default,
    {
        self.authorize_grpc(&request)?;
        let source_bytes = self.grpc_request_size(request.get_ref())?;
        let permit = self
            .reserve_ingest(source_bytes)
            .map_err(grpc_admission_status)?;
        let service = self.clone();
        let (_, extensions, message) = request.into_parts();
        tokio::task::spawn_blocking(move || {
            let _admission = (permit, extensions);
            let count = ingest(&service, message)?;
            service.record_ingest(source_bytes, count);
            Ok::<(), LokiApiError>(())
        })
        .await
        .map_err(|error| Status::internal(format!("OTLP ingest worker failed: {error}")))?
        .map_err(grpc_ingest_status)?;
        Ok(GrpcResponse::new(R::default()))
    }
}

/// Builds the OTLP/HTTP router for `/v1/{logs,traces,metrics}`.
///
/// `/otlp/v1/logs` remains as the Loki-compatible log alias.
pub fn otlp_http_router(service: OtlpIngestService) -> Router {
    Router::new()
        .route("/v1/logs", post(http_logs))
        .route("/otlp/v1/logs", post(http_logs))
        .route("/v1/traces", post(http_traces))
        .route("/v1/metrics", post(http_metrics))
        .with_state(service)
}

async fn http_logs(State(service): State<OtlpIngestService>, request: HttpRequest) -> Response {
    http_export::<ExportLogsServiceRequest, ExportLogsServiceResponse>(
        &service,
        request,
        OtlpIngestService::ingest_logs,
    )
    .await
}

async fn http_traces(State(service): State<OtlpIngestService>, request: HttpRequest) -> Response {
    http_export::<ExportTraceServiceRequest, ExportTraceServiceResponse>(
        &service,
        request,
        OtlpIngestService::ingest_traces,
    )
    .await
}

async fn http_metrics(State(service): State<OtlpIngestService>, request: HttpRequest) -> Response {
    http_export::<ExportMetricsServiceRequest, ExportMetricsServiceResponse>(
        &service,
        request,
        OtlpIngestService::ingest_metrics,
    )
    .await
}

async fn http_export<RequestMessage, ResponseMessage>(
    service: &OtlpIngestService,
    request: HttpRequest,
    ingest: fn(&OtlpIngestService, RequestMessage) -> Result<usize, LokiApiError>,
) -> Response
where
    RequestMessage: Message + Default + DeserializeOwned + Send + 'static,
    ResponseMessage: Message + Default + Serialize,
{
    let (parts, body) = request.into_parts();
    let headers = parts.headers;
    let http_permit = match service.authorize_http(&headers) {
        Ok(permit) => permit,
        Err(response) => return response,
    };
    let buffer = match service.reserve_ingest_buffer() {
        Ok(permit) => permit,
        Err(status) => {
            return otlp_http_error(status, "OTLP ingestion staging is unavailable or full");
        }
    };
    let max_bytes = service.config.max_request_bytes;
    let body = match to_bytes(body, max_bytes).await {
        Ok(body) => body,
        Err(_) => {
            return otlp_http_error(
                StatusCode::PAYLOAD_TOO_LARGE,
                "OTLP body exceeds the configured limit or could not be read",
            );
        }
    };
    let json = headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.starts_with("application/json"));
    let owned_service = service.clone();
    let completed = tokio::task::spawn_blocking(move || {
        let _admission = (http_permit, buffer);
        let decoded = decode_http_body(&headers, &body, max_bytes)?;
        let source_bytes = decoded.len();
        let request = if json {
            serde_json::from_slice(&decoded).map_err(|error| error.to_string())
        } else {
            RequestMessage::decode(decoded.as_ref()).map_err(|error| error.to_string())
        }
        .map_err(|error| otlp_http_error(StatusCode::BAD_REQUEST, &error))?;
        drop(decoded);
        drop(body);
        let _ingest = owned_service
            .reserve_ingest(source_bytes)
            .map_err(|status| {
                otlp_http_error(status, "OTLP ingestion is unavailable or limited")
            })?;
        let item_count = ingest(&owned_service, request)
            .map_err(|error| otlp_http_error(error.status(), &error.to_string()))?;
        owned_service.record_ingest(source_bytes, item_count);
        Ok::<(), Response>(())
    })
    .await;
    match completed {
        Ok(Ok(())) => (),
        Ok(Err(response)) => return response,
        Err(error) => {
            return otlp_http_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                &format!("OTLP ingest worker failed: {error}"),
            );
        }
    }
    let response = ResponseMessage::default();
    if json {
        match serde_json::to_vec(&response) {
            Ok(body) => (
                [(
                    header::CONTENT_TYPE,
                    HeaderValue::from_static("application/json"),
                )],
                body,
            )
                .into_response(),
            Err(error) => otlp_http_error(StatusCode::INTERNAL_SERVER_ERROR, &error.to_string()),
        }
    } else {
        (
            [(
                header::CONTENT_TYPE,
                HeaderValue::from_static("application/x-protobuf"),
            )],
            response.encode_to_vec(),
        )
            .into_response()
    }
}

fn bearer_token(headers: &HeaderMap) -> Option<&str> {
    headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(strip_bearer)
}

fn strip_bearer(value: &str) -> Option<&str> {
    value
        .strip_prefix("Bearer ")
        .filter(|token| !token.is_empty())
}

#[allow(clippy::result_large_err)]
fn validate_http_tenant(headers: &HeaderMap, configured: &str) -> Result<(), Response> {
    if let Some(observed) = headers
        .get("x-scope-orgid")
        .and_then(|value| value.to_str().ok())
        && observed != configured
    {
        return Err(otlp_http_error(
            StatusCode::FORBIDDEN,
            "OTLP tenant does not match the authenticated tenant",
        ));
    }
    Ok(())
}

#[allow(clippy::result_large_err)]
fn decode_http_body<'a>(
    headers: &HeaderMap,
    body: &'a [u8],
    max_request_bytes: usize,
) -> Result<Cow<'a, [u8]>, Response> {
    let gzip = headers
        .get(header::CONTENT_ENCODING)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.eq_ignore_ascii_case("gzip"));
    if !gzip {
        if body.len() > max_request_bytes {
            return Err(otlp_http_error(
                StatusCode::PAYLOAD_TOO_LARGE,
                "OTLP request exceeds the configured limit",
            ));
        }
        return Ok(Cow::Borrowed(body));
    }
    let mut decoder = GzDecoder::new(body);
    let mut decoded = Vec::new();
    decoder
        .by_ref()
        .take((max_request_bytes as u64).saturating_add(1))
        .read_to_end(&mut decoded)
        .map_err(|error| otlp_http_error(StatusCode::BAD_REQUEST, &error.to_string()))?;
    if decoded.len() > max_request_bytes {
        return Err(otlp_http_error(
            StatusCode::PAYLOAD_TOO_LARGE,
            "decompressed OTLP request exceeds the configured limit",
        ));
    }
    Ok(Cow::Owned(decoded))
}

fn otlp_http_error(status: StatusCode, message: &str) -> Response {
    (
        status,
        [(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        )],
        serde_json::json!({"code": status.as_u16(), "message": message}).to_string(),
    )
        .into_response()
}

#[tonic::async_trait]
impl LogsService for OtlpIngestService {
    async fn export(
        &self,
        request: Request<ExportLogsServiceRequest>,
    ) -> Result<GrpcResponse<ExportLogsServiceResponse>, Status> {
        self.grpc_export(request, Self::ingest_logs).await
    }
}

#[tonic::async_trait]
impl TraceService for OtlpIngestService {
    async fn export(
        &self,
        request: Request<ExportTraceServiceRequest>,
    ) -> Result<GrpcResponse<ExportTraceServiceResponse>, Status> {
        self.grpc_export(request, Self::ingest_traces).await
    }
}

#[tonic::async_trait]
impl MetricsService for OtlpIngestService {
    async fn export(
        &self,
        request: Request<ExportMetricsServiceRequest>,
    ) -> Result<GrpcResponse<ExportMetricsServiceResponse>, Status> {
        self.grpc_export(request, Self::ingest_metrics).await
    }
}

fn grpc_admission_status(status: StatusCode) -> Status {
    if status == StatusCode::SERVICE_UNAVAILABLE {
        Status::unavailable("OTLP ingestion is unavailable")
    } else {
        Status::resource_exhausted("OTLP ingestion concurrency or rate limit exceeded")
    }
}

fn grpc_ingest_status(error: LokiApiError) -> Status {
    let message = error.to_string();
    match error.status() {
        StatusCode::BAD_REQUEST => Status::invalid_argument(message),
        StatusCode::TOO_MANY_REQUESTS => Status::resource_exhausted(message),
        StatusCode::SERVICE_UNAVAILABLE => Status::unavailable(message),
        _ => Status::internal(message),
    }
}

/// Serves OTLP/gRPC logs, traces, and metrics with gzip support.
pub async fn serve_otlp_grpc<F>(
    address: SocketAddr,
    service: OtlpIngestService,
    shutdown: F,
) -> Result<(), tonic::transport::Error>
where
    F: Future<Output = ()> + Send + 'static,
{
    let maximum = service
        .store
        .bounded_ingest_bytes()
        .map(|_| service.config.max_request_bytes);
    let admission = service.clone();
    let admit = move |request| admission.admit_grpc_body(request);
    let logs = LogsServiceServer::new(service.clone())
        .accept_compressed(CompressionEncoding::Gzip)
        .send_compressed(CompressionEncoding::Gzip);
    let traces = TraceServiceServer::new(service.clone())
        .accept_compressed(CompressionEncoding::Gzip)
        .send_compressed(CompressionEncoding::Gzip);
    let metrics = MetricsServiceServer::new(service)
        .accept_compressed(CompressionEncoding::Gzip)
        .send_compressed(CompressionEncoding::Gzip);
    let (logs, traces, metrics) = if let Some(maximum) = maximum {
        (
            logs.max_decoding_message_size(maximum),
            traces.max_decoding_message_size(maximum),
            metrics.max_decoding_message_size(maximum),
        )
    } else {
        (logs, traces, metrics)
    };
    tonic::transport::Server::builder()
        .add_service(InterceptedService::new(logs, admit.clone()))
        .add_service(InterceptedService::new(traces, admit.clone()))
        .add_service(InterceptedService::new(metrics, admit))
        .serve_with_shutdown(address, shutdown)
        .await
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    use axum::body::Body;
    use axum::http::Request as HttpRequest;
    use opentelemetry_proto::tonic::metrics::v1::{
        Gauge, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics, metric, number_data_point,
    };
    use tower::ServiceExt;

    use super::*;
    use crate::{
        DurableTelemetryConfig, MetricQuery, ShardTelemetryConfig, SignalConfig, StripeConfig,
    };

    fn test_service() -> (OtlpIngestService, std::path::PathBuf) {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_nanos();
        let directory = std::env::temp_dir().join(format!(
            "shard-telemetry-otlp-routes-{}-{nonce}",
            std::process::id()
        ));
        let store = Arc::new(
            DurableTelemetryStore::open(DurableTelemetryConfig {
                data_directory: directory.clone(),
                object_store_directory: None,
                s3_object_store: None,
                recovery_journal: false,
                retention: None,
                shard_count: 1,
                tenant_partitions: 1,
                append_linger: Duration::ZERO,
                stripe: StripeConfig::default(),
                indexed_ack_timeout: Duration::from_secs(30),
            })
            .expect("store opens"),
        );
        let one = std::num::NonZeroU16::new(1).unwrap();
        let default_signals = ShardTelemetryConfig::default();
        let service = OtlpIngestService::new(
            store,
            OtlpReceiverConfig {
                tenant: Arc::from("tenant-a"),
                signals: ShardTelemetryConfig {
                    logs: SignalConfig {
                        logical_partitions: one,
                        physical_stripes: one,
                        ..default_signals.logs
                    },
                    traces: SignalConfig {
                        logical_partitions: one,
                        physical_stripes: one,
                        ..default_signals.traces
                    },
                    metrics: SignalConfig {
                        logical_partitions: one,
                        physical_stripes: one,
                        ..default_signals.metrics
                    },
                    ..default_signals
                },
                ..OtlpReceiverConfig::default()
            },
        )
        .expect("OTLP service opens");
        (service, directory)
    }

    #[test]
    fn colliding_metric_series_are_encoded_and_appended_in_bounded_rounds() {
        let (service, directory) = test_service();
        let metric = |name: &str, value: i64| Metric {
            name: name.to_owned(),
            data: Some(metric::Data::Gauge(Gauge {
                data_points: vec![NumberDataPoint {
                    time_unix_nano: 10,
                    value: Some(number_data_point::Value::AsInt(value)),
                    ..NumberDataPoint::default()
                }],
            })),
            ..Metric::default()
        };
        let request = ExportMetricsServiceRequest {
            resource_metrics: vec![ResourceMetrics {
                scope_metrics: vec![ScopeMetrics {
                    metrics: vec![metric("requests", 1), metric("errors", 2)],
                    ..ScopeMetrics::default()
                }],
                ..ResourceMetrics::default()
            }],
        };

        assert_eq!(service.ingest_metrics(request).unwrap(), 2);
        for name in ["requests", "errors"] {
            let points = service
                .store
                .query_metrics(&MetricQuery {
                    tenant: Arc::from("tenant-a"),
                    name: Some(Arc::from(name)),
                    limit: 10,
                    ..MetricQuery::default()
                })
                .unwrap();
            assert_eq!(points.len(), 1, "{name}");
        }

        drop(service);
        fs::remove_dir_all(directory).expect("cleanup");
    }

    #[test]
    fn gzip_decoder_enforces_decompressed_limit() {
        use std::io::Write;

        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        encoder.write_all(&vec![7; 1_025]).unwrap();
        let body = encoder.finish().unwrap();
        let headers =
            HeaderMap::from_iter([(header::CONTENT_ENCODING, HeaderValue::from_static("gzip"))]);
        assert!(decode_http_body(&headers, &body, 1_024).is_err());
    }

    #[test]
    fn uncompressed_http_body_is_borrowed() {
        let headers = HeaderMap::new();
        let body = [1_u8, 2, 3];
        let decoded = decode_http_body(&headers, &body, body.len()).expect("body is within limit");
        assert!(matches!(decoded, std::borrow::Cow::Borrowed(_)));
        assert_eq!(decoded.as_ref(), body);
    }

    #[tokio::test]
    async fn saturated_otlp_staging_refuses_http_before_reading_the_body() {
        let (service, directory) = test_service();
        let lifecycle = Arc::new(crate::ServiceLifecycle::new());
        lifecycle.mark_ready();
        let credential = "fixture-secret-at-least-sixteen-bytes";
        let runtime = Arc::new(
            ProductionRuntime::new(
                crate::SingleTenantConfig {
                    tenant: Arc::from("tenant-a"),
                    bearer_token: Arc::from(credential),
                    max_http_in_flight: 2,
                    max_ingest_in_flight: 1,
                    max_query_in_flight: 1,
                    ingest_bytes_per_second: 0,
                    ingest_burst_bytes: 0,
                    max_tail_subscribers: 1,
                    max_native_connections: 1,
                    query_timeout: Duration::from_secs(5),
                    native_auth_timeout: Duration::from_secs(5),
                },
                lifecycle,
            )
            .expect("bound runtime")
            .with_ingest_buffer_slots(1)
            .expect("one staging slot"),
        );
        let service = service.with_production(Some(runtime));
        let mut grpc = Request::new(());
        grpc.metadata_mut().insert(
            "authorization",
            format!("Bearer {credential}")
                .parse()
                .expect("credential header"),
        );
        let grpc = service.admit_grpc_body(grpc).expect("gRPC body admitted");
        let app = otlp_http_router(service);
        let http = || {
            HttpRequest::post("/v1/metrics")
                .header(header::AUTHORIZATION, format!("Bearer {credential}"))
        };
        let unread = futures_util::stream::poll_fn(
            |_| -> std::task::Poll<Option<Result<axum::body::Bytes, std::io::Error>>> {
                panic!("a refused OTLP request must not stage its body")
            },
        );
        let denied = app
            .clone()
            .oneshot(http().body(Body::from_stream(unread)).unwrap())
            .await
            .expect("overload response");
        assert_eq!(denied.status(), StatusCode::TOO_MANY_REQUESTS);
        drop(grpc);
        let accepted = app
            .oneshot(http().body(Body::empty()).unwrap())
            .await
            .expect("retry response");
        assert_eq!(accepted.status(), StatusCode::OK);
        fs::remove_dir_all(directory).expect("cleanup");
    }

    #[tokio::test]
    async fn otlp_preserves_retryable_append_errors_on_both_transports() {
        let (service, directory) = test_service();
        let unavailable = |_: &OtlpIngestService, _: ExportLogsServiceRequest| {
            Err(LokiApiError::backend_unavailable(
                "fixture publication unavailable",
            ))
        };
        let response = http_export::<_, ExportLogsServiceResponse>(
            &service,
            HttpRequest::post("/v1/logs")
                .body(Body::empty())
                .expect("request"),
            unavailable,
        )
        .await;
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let status = service
            .grpc_export::<_, ExportLogsServiceResponse>(
                Request::new(ExportLogsServiceRequest::default()),
                unavailable,
            )
            .await
            .expect_err("storage unavailable");
        assert_eq!(status.code(), tonic::Code::Unavailable);
        drop(service);
        fs::remove_dir_all(directory).expect("cleanup");
    }

    #[tokio::test]
    async fn bounded_store_clamps_raw_otlp_before_decode_despite_receiver_override() {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_nanos();
        let directory = std::env::temp_dir().join(format!(
            "shard-telemetry-otlp-resident-{}-{nonce}",
            std::process::id()
        ));
        let mut config =
            crate::EmbeddedTelemetryConfig::bounded_local(&directory, Duration::from_secs(3_600));
        config.store.tenant_partitions = 256;
        config = config.with_max_ram_bytes(64 * 1024 * 1024);
        let store = Arc::new(
            DurableTelemetryStore::open_with_object_tier_config_and_local_limits(
                config.store,
                config.object_tier,
                config.local_limits,
            )
            .expect("real bounded store"),
        );
        let maximum = store.maximum_append_bytes();
        let service = OtlpIngestService::new(
            store.clone(),
            OtlpReceiverConfig {
                max_request_bytes: 64 * 1024 * 1024,
                ..OtlpReceiverConfig::default()
            },
        )
        .expect("receiver override is clamped");
        assert_eq!(service.config.max_request_bytes, maximum);
        let app = otlp_http_router(service.clone());
        let response = app
            .clone()
            .oneshot(
                HttpRequest::post("/v1/metrics")
                    .header(header::CONTENT_TYPE, "application/x-protobuf")
                    .body(Body::from(vec![0xff; maximum + 1]))
                    .expect("oversized malformed body"),
            )
            .await
            .expect("body limit response");
        assert_eq!(
            response.status(),
            StatusCode::PAYLOAD_TOO_LARGE,
            "raw input fails before protobuf decoding"
        );
        let response = app
            .clone()
            .oneshot(
                HttpRequest::post("/v1/metrics")
                    .header(header::CONTENT_TYPE, "application/x-protobuf")
                    .body(Body::empty())
                    .expect("valid later request"),
            )
            .await
            .expect("empty export");
        assert_eq!(response.status(), StatusCode::OK);
        assert!(
            store
                .query_metrics(&MetricQuery {
                    tenant: Arc::from("default"),
                    ..Default::default()
                })
                .expect("no records admitted")
                .is_empty()
        );
        drop(app);
        drop(service);
        drop(store);
        fs::remove_dir_all(directory).expect("cleanup");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn every_otlp_http_and_grpc_signal_accepts_an_empty_valid_export() {
        let (service, directory) = test_service();
        let app = otlp_http_router(service.clone());
        for path in ["/v1/logs", "/otlp/v1/logs", "/v1/traces", "/v1/metrics"] {
            let response = app
                .clone()
                .oneshot(
                    HttpRequest::post(path)
                        .header(header::CONTENT_TYPE, "application/x-protobuf")
                        .body(Body::empty())
                        .expect("request"),
                )
                .await
                .expect("OTLP HTTP response");
            assert_eq!(response.status(), StatusCode::OK, "{path}");
            assert_eq!(
                response.headers()[header::CONTENT_TYPE],
                "application/x-protobuf"
            );
        }
        assert!(
            LogsService::export(&service, Request::new(ExportLogsServiceRequest::default()))
                .await
                .is_ok()
        );
        assert!(
            TraceService::export(&service, Request::new(ExportTraceServiceRequest::default()))
                .await
                .is_ok()
        );
        assert!(
            MetricsService::export(
                &service,
                Request::new(ExportMetricsServiceRequest::default())
            )
            .await
            .is_ok()
        );

        drop(app);
        drop(service);
        fs::remove_dir_all(directory).expect("cleanup");
    }
}
