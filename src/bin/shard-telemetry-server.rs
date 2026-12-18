use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use axum::serve::ListenerExt;
use clap::Parser;
use shard_telemetry::{
    CatalogRoot, DurableTelemetryConfig, DurableTelemetryLimits, DurableTelemetryStore,
    EmbeddedTelemetryConfig, LokiApiConfig, NativeServerConfig, ObjectTierConfig,
    OtlpIngestService, OtlpReceiverConfig, ProductionRuntime, PrometheusApiConfig,
    PrometheusService, S3ObjectStoreConfig, S3ObjectStorePublicationLimits, ServiceLifecycle,
    ShardTelemetryConfig, SharedTelemetryObjectStore, SignalConfig, SingleTenantConfig,
    StripeConfig, TelemetryObjectTier, TempoApiConfig, TempoService, loki_router,
    loki_router_with_clickhouse, otlp_http_router, prometheus_router, serve_bounded_query_http,
    serve_native, serve_otlp_grpc, single_tenant_loki_router, tempo_router,
};

#[derive(Debug, Parser)]
#[command(
    name = "shard-telemetry-server",
    about = "Standalone signal-native ShardTelemetry server"
)]
struct Arguments {
    /// HTTP listen address.
    #[arg(long, default_value = "127.0.0.1:3100")]
    listen: SocketAddr,
    /// High-throughput native binary protocol listen address.
    #[arg(long, default_value = "127.0.0.1:3101")]
    native_listen: SocketAddr,
    /// OTLP/gRPC listen address.
    #[arg(long, default_value = "127.0.0.1:4317")]
    otlp_grpc_listen: SocketAddr,
    /// OTLP/HTTP listen address.
    #[arg(long, default_value = "127.0.0.1:4318")]
    otlp_http_listen: SocketAddr,
    /// Tenant used when X-Scope-OrgID is absent.
    #[arg(long, default_value = "fake")]
    default_tenant: String,
    /// File containing the bearer token required by Loki, OTLP, and native TCP.
    #[arg(long)]
    auth_token_file: Option<PathBuf>,
    /// Explicitly starts without production authentication and admission controls.
    #[arg(long, default_value_t = false)]
    insecure_development_mode: bool,
    /// Maximum number of entries returned by one query.
    #[arg(long, default_value_t = 5_000)]
    max_query_limit: usize,
    /// Optional memory allowance in bytes for the authenticated standalone store.
    #[arg(long)]
    max_ram_bytes: Option<u64>,
    /// Durable local data directory.
    #[arg(long, default_value = "./shard-telemetry-data")]
    data_directory: PathBuf,
    /// Local object-store backend; mutually exclusive with S3.
    #[arg(long)]
    object_store_directory: Option<PathBuf>,
    /// S3 or S3-compatible bucket for the durable compressed tier.
    #[arg(long)]
    object_store_s3_bucket: Option<String>,
    /// Key prefix dedicated to this deployment inside the S3 bucket.
    #[arg(long, default_value = "shard-telemetry")]
    object_store_s3_prefix: String,
    /// Optional AWS region override; otherwise the standard AWS chain is used.
    #[arg(long)]
    object_store_s3_region: Option<String>,
    /// Optional S3-compatible endpoint.
    #[arg(long)]
    object_store_s3_endpoint: Option<String>,
    /// Explicitly permits a plaintext S3-compatible endpoint in development.
    #[arg(long, default_value_t = false)]
    object_store_s3_allow_http: bool,
    /// Uses virtual-hosted-style S3 requests.
    #[arg(long, default_value_t = false)]
    object_store_s3_virtual_hosted_style: bool,
    /// Seconds between ownership reclamation and compressed-tier checkpoints.
    #[arg(long, default_value_t = 60)]
    object_store_maintenance_interval_seconds: u64,
    /// Grace after root replacement before cross-process readers' exact keys are reclaimed.
    #[arg(long, default_value_t = 600)]
    object_store_reader_grace_seconds: u64,
    /// Maximum publication duration before a replacement owner may replay PENDING cleanup.
    #[arg(long, default_value_t = 1_800)]
    object_store_writer_lease_seconds: u64,
    /// Retain a duplicate raw-payload journal to accelerate hot-index recovery.
    ///
    /// Enabled by default because it reduces restart recovery time substantially.
    /// Use `--no-recovery-journal` when append throughput and storage are more
    /// important than restart latency.
    #[arg(long, default_value_t = true)]
    recovery_journal: bool,
    /// Disable the default hot-index recovery journal.
    #[arg(long, default_value_t = false)]
    no_recovery_journal: bool,
    /// Retain logs, traces, and metrics for this many seconds; zero is indefinite.
    #[arg(long, default_value_t = 0)]
    retention_seconds: u64,
    /// Seconds between batch-aligned physical retention passes.
    #[arg(long, default_value_t = 300)]
    retention_compaction_interval_seconds: u64,
    /// Number of physical owner stripes.
    #[arg(long, default_value_t = 16)]
    shards: u32,
    /// Tokio async worker threads. Defaults to the shard count capped at the
    /// host's available parallelism.
    #[arg(long)]
    runtime_worker_threads: Option<usize>,
    /// Stable tenant partitions spread over physical stripes.
    #[arg(long, default_value_t = 256)]
    tenant_partitions: u32,
    /// Microseconds shard-stream may collect adjacent appends before one sync.
    #[arg(long, default_value_t = 250)]
    append_linger_micros: u64,
    /// Maximum seconds a durable append waits for indexed read visibility.
    #[arg(long, default_value_t = 300)]
    indexed_ack_timeout_seconds: u64,
    /// Acknowledge native appends after the compressed WAL commit instead of
    /// waiting for the stripe index to become query-visible.
    #[arg(long, default_value_t = false)]
    native_durable_ack: bool,
    /// File containing the bearer token that enables the ClickHouse scan route.
    /// When omitted, the route is not registered.
    #[arg(long)]
    clickhouse_token_file: Option<PathBuf>,
    /// Maximum concurrent HTTP requests in single-tenant production mode.
    #[arg(long, default_value_t = 1_024)]
    max_http_in_flight: usize,
    /// Maximum concurrent ingest requests across HTTP and native TCP.
    #[arg(long, default_value_t = 256)]
    max_ingest_in_flight: usize,
    /// Maximum concurrent query requests across HTTP and native TCP.
    #[arg(long, default_value_t = 256)]
    max_query_in_flight: usize,
    /// Sustained ingest byte rate; zero disables byte-rate limiting.
    #[arg(long, default_value_t = 0)]
    ingest_bytes_per_second: u64,
    /// Ingest byte burst accepted by the token bucket.
    #[arg(long, default_value_t = 64 * 1024 * 1024)]
    ingest_burst_bytes: u64,
    /// Maximum concurrent Loki tail subscribers.
    #[arg(long, default_value_t = 128)]
    max_tail_subscribers: usize,
    /// Maximum simultaneously connected native TCP clients.
    #[arg(long, default_value_t = 4_096)]
    max_native_connections: usize,
    /// Maximum seconds allowed for one Loki, Arrow, or native query.
    #[arg(long, default_value_t = 30)]
    query_timeout_seconds: u64,
    /// Maximum seconds a native connection may wait before authentication.
    #[arg(long, default_value_t = 5)]
    native_auth_timeout_seconds: u64,
    /// Maximum seconds allowed for an administrative flush.
    #[arg(long, default_value_t = 300)]
    flush_timeout_seconds: u64,
}

const MAX_BLOCKING_WORKER_THREADS: usize = 64;
const MAX_APPEND_SUBMISSION_WORKER_THREADS: usize = 64;
const MAX_DURABLE_SINK_WORKER_THREADS: usize = 256;
const MIN_OBJECT_STORE_WORKER_THREADS: usize = 4;
const MAX_OBJECT_STORE_WORKER_THREADS: usize = 64;
const HTTP_REQUEST_BYTES: usize = 16 * 1024 * 1024;
const MIN_CONTROL_OBJECT_BYTES: usize = 64 * 1024;

#[derive(Debug, Clone, Copy)]
struct StandaloneRamPlan {
    engine_bytes: usize,
    ingest_bytes: usize,
    query_bytes: usize,
    bytes_per_read: u32,
    http_ingest_slots: usize,
    max_http_request_bytes: usize,
    publication_limits: Option<S3ObjectStorePublicationLimits>,
    recovery_bytes: usize,
    max_control_object_bytes: usize,
}

impl StandaloneRamPlan {
    fn from_arguments(arguments: &Arguments) -> Result<Option<Self>, String> {
        let Some(max_bytes) = arguments.max_ram_bytes else {
            return Ok(None);
        };
        if arguments.insecure_development_mode {
            return Err("--max-ram-bytes requires authenticated standalone mode".into());
        }
        if arguments.object_store_directory.is_none() && arguments.object_store_s3_bucket.is_none()
        {
            return Err("--max-ram-bytes requires a local or S3 immutable object tier".into());
        }
        let max_bytes = usize::try_from(max_bytes)
            .map_err(|_| "--max-ram-bytes exceeds the platform address space")?;
        let shards = u16::try_from(arguments.shards)
            .ok()
            .and_then(std::num::NonZeroU16::new)
            .ok_or("--shards must be in 1..=65535")?;
        let partitions = u16::try_from(arguments.tenant_partitions)
            .ok()
            .and_then(std::num::NonZeroU16::new)
            .ok_or("--tenant-partitions must be in 1..=65535")?;
        // The startup factory retains one catalog per signal, physical shard,
        // and logical partition. Account for its fixed structures before
        // granting transient root/object reads. Populated catalogs also need
        // admission for the variable state they actually retain.
        let minimum_catalog_bytes = usize::from(shards.get())
            .checked_mul(usize::from(partitions.get()))
            .and_then(|n| n.checked_mul(3))
            .and_then(|n| {
                n.checked_mul(
                    std::mem::size_of::<TelemetryObjectTier<SharedTelemetryObjectStore>>()
                        + std::mem::size_of::<CatalogRoot>(),
                )
            })
            .ok_or("catalog topology exceeds the platform address space")?;
        let publication_limits = arguments
            .object_store_s3_bucket
            .as_ref()
            .map(|_| {
                S3ObjectStorePublicationLimits::for_ram_budget(max_bytes)
                    .ok_or("--max-ram-bytes cannot reserve one S3 publication")
            })
            .transpose()?;
        let available = max_bytes - publication_limits.map_or(0, |limits| limits.max_upload_bytes);
        let engine_bytes = available / 2;
        let ingest_bytes = available / 8;
        let query_bytes = available / 8;
        let recovery_bytes = available - engine_bytes - ingest_bytes - query_bytes;
        let max_control_object_bytes = recovery_bytes.saturating_sub(minimum_catalog_bytes) / 4;
        if max_control_object_bytes < MIN_CONTROL_OBJECT_BYTES {
            return Err(format!(
                "--max-ram-bytes cannot reserve catalog recovery for {shards} shards and {partitions} partitions"
            ));
        }
        // Embedded mode reserves three fragment-sized query working sets
        // across the physical owners. At the request boundary charge at least
        // that complete store-wide working set before admitting a read.
        let bytes_per_read = u32::try_from(engine_bytes / 16 * 3)
            .map_err(|_| "--max-ram-bytes exceeds the supported single-read allowance")?;
        // Native input and output use half the ingress allowance. Bound the
        // staged HTTP and gRPC wire sizes with room for decompression and decode.
        let http_ingest_slots = arguments.max_ingest_in_flight.clamp(1, 4);
        let max_http_request_bytes =
            (ingest_bytes / 16 / http_ingest_slots).min(HTTP_REQUEST_BYTES);
        Ok(Some(Self {
            engine_bytes,
            ingest_bytes,
            query_bytes,
            bytes_per_read,
            http_ingest_slots,
            max_http_request_bytes,
            publication_limits,
            recovery_bytes,
            max_control_object_bytes,
        }))
    }

    fn configure_store(
        self,
        store: DurableTelemetryConfig,
        mut object_tier: ObjectTierConfig,
        local_limits: DurableTelemetryLimits,
    ) -> Result<
        (
            DurableTelemetryConfig,
            ObjectTierConfig,
            DurableTelemetryLimits,
        ),
        shard_telemetry::LokiApiError,
    > {
        // Leave room for the transport copy and decoding alongside the encoded
        // control object. The tier's existing minimum applies to this limit.
        object_tier.max_control_object_bytes = object_tier
            .max_control_object_bytes
            .min(u64::try_from(self.max_control_object_bytes).unwrap_or(u64::MAX));
        EmbeddedTelemetryConfig {
            store,
            local_limits,
            object_tier,
            max_ram_bytes: None,
            memory_profile: Default::default(),
            max_ssd_bytes: None,
            shutdown_flush_timeout: std::time::Duration::from_secs(30),
        }
        .into_ram_bounded_store_config(u64::try_from(self.engine_bytes).unwrap_or(u64::MAX))
    }

    fn upload_bytes(self) -> usize {
        self.publication_limits
            .map_or(0, |limits| limits.max_upload_bytes)
    }

    fn limit_native_transport(self, config: &mut NativeServerConfig) {
        // Native append input and replies have disjoint reservations. Budgeted
        // native query frames use the separate read allowance.
        let wire_reserve = self.ingest_bytes / 4;
        config.max_inbound_bytes_total = config.max_inbound_bytes_total.min(wire_reserve);
        config.max_frame_bytes = config.max_frame_bytes.min(config.max_inbound_bytes_total);
        config.max_outbound_bytes_total = config.max_outbound_bytes_total.min(wire_reserve);
        config.max_outbound_bytes_per_connection = config
            .max_outbound_bytes_per_connection
            .min(config.max_outbound_bytes_total);
    }
}

fn runtime_worker_threads(
    shards: u32,
    configured: Option<usize>,
) -> Result<usize, Box<dyn std::error::Error + Send + Sync>> {
    if let Some(configured) = configured {
        if configured == 0 {
            return Err("--runtime-worker-threads must be nonzero".into());
        }
        return Ok(configured);
    }
    let available = std::thread::available_parallelism()
        .map(usize::from)
        .unwrap_or(1);
    Ok(usize::try_from(shards)
        .unwrap_or(available)
        .clamp(1, available))
}

fn blocking_worker_threads(shards: u32, runtime_workers: usize) -> usize {
    let shard_budget = usize::try_from(shards)
        .unwrap_or(MAX_BLOCKING_WORKER_THREADS)
        .saturating_mul(4);
    runtime_workers
        // Append tasks synchronously wait for shard-stream's WAL lane and
        // durable sink checkpoint. Keep enough blocking capacity to overlap
        // those waits across the physical owner stripes.
        .saturating_mul(4)
        .clamp(8, MAX_BLOCKING_WORKER_THREADS)
        .min(shard_budget.max(8))
}

fn object_store_worker_threads(runtime_workers: usize) -> usize {
    runtime_workers.clamp(
        MIN_OBJECT_STORE_WORKER_THREADS,
        MAX_OBJECT_STORE_WORKER_THREADS,
    )
}

#[cfg(feature = "dial9")]
fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let arguments = Arguments::parse();
    let memory = StandaloneRamPlan::from_arguments(&arguments)?;
    let worker_threads =
        runtime_worker_threads(arguments.shards, arguments.runtime_worker_threads)?;
    let blocking_threads = blocking_worker_threads(arguments.shards, worker_threads);
    let (recorder, runtime) = dial9::recorder_from_env_with(move |builder| {
        builder
            .worker_threads(worker_threads)
            .max_blocking_threads(blocking_threads);
    })?;
    let result = dial9::block_on(&runtime, run(arguments, worker_threads, memory));
    drop(runtime);
    recorder.graceful_shutdown(std::time::Duration::from_secs(1));
    #[cfg(feature = "s3-client-observations")]
    shard_telemetry::S3ObjectStore::finish_client_observations()?;
    result
}

#[cfg(not(feature = "dial9"))]
fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let arguments = Arguments::parse();
    let memory = StandaloneRamPlan::from_arguments(&arguments)?;
    let worker_threads =
        runtime_worker_threads(arguments.shards, arguments.runtime_worker_threads)?;
    let blocking_threads = blocking_worker_threads(arguments.shards, worker_threads);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(worker_threads)
        .max_blocking_threads(blocking_threads)
        .enable_all()
        .build()?;
    let result = runtime.block_on(run(arguments, worker_threads, memory));
    #[cfg(feature = "s3-client-observations")]
    {
        drop(runtime);
        shard_telemetry::S3ObjectStore::finish_client_observations()?;
    }
    result
}

async fn run(
    arguments: Arguments,
    worker_threads: usize,
    memory: Option<StandaloneRamPlan>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    if arguments.max_query_limit == 0 {
        return Err("--max-query-limit must be nonzero".into());
    }
    if arguments.flush_timeout_seconds == 0 {
        return Err("--flush-timeout-seconds must be nonzero".into());
    }
    if arguments.query_timeout_seconds == 0 {
        return Err("--query-timeout-seconds must be nonzero".into());
    }
    if arguments.native_auth_timeout_seconds == 0 {
        return Err("--native-auth-timeout-seconds must be nonzero".into());
    }
    if arguments.retention_seconds > 0 && arguments.retention_compaction_interval_seconds == 0 {
        return Err(
            "--retention-compaction-interval-seconds must be nonzero when retention is enabled"
                .into(),
        );
    }
    if arguments.object_store_maintenance_interval_seconds == 0 {
        return Err("--object-store-maintenance-interval-seconds must be nonzero".into());
    }
    if arguments.object_store_writer_lease_seconds == 0 {
        return Err("--object-store-writer-lease-seconds must be nonzero".into());
    }
    if arguments.insecure_development_mode && arguments.auth_token_file.is_some() {
        return Err("--insecure-development-mode conflicts with --auth-token-file".into());
    }
    let lifecycle = Arc::new(ServiceLifecycle::new());
    let production = match arguments.auth_token_file.as_ref() {
        Some(path) => {
            let token = read_secret(path, "production authentication")?;
            let runtime = ProductionRuntime::new(
                SingleTenantConfig {
                    tenant: Arc::from(arguments.default_tenant.as_str()),
                    bearer_token: token,
                    max_http_in_flight: arguments.max_http_in_flight,
                    max_ingest_in_flight: arguments.max_ingest_in_flight,
                    max_query_in_flight: arguments.max_query_in_flight,
                    ingest_bytes_per_second: arguments.ingest_bytes_per_second,
                    ingest_burst_bytes: arguments.ingest_burst_bytes,
                    max_tail_subscribers: arguments.max_tail_subscribers,
                    max_native_connections: arguments.max_native_connections,
                    query_timeout: std::time::Duration::from_secs(arguments.query_timeout_seconds),
                    native_auth_timeout: std::time::Duration::from_secs(
                        arguments.native_auth_timeout_seconds,
                    ),
                },
                Arc::clone(&lifecycle),
            )?;
            let runtime = match memory {
                Some(memory) => runtime
                    .with_read_memory_budget(memory.query_bytes, memory.bytes_per_read)?
                    .with_ingest_buffer_slots(memory.http_ingest_slots)?,
                None => runtime,
            };
            Some(Arc::new(runtime))
        }
        None if arguments.insecure_development_mode => None,
        None => {
            return Err(
                "--auth-token-file is required unless --insecure-development-mode is explicit"
                    .into(),
            );
        }
    };
    if arguments.object_store_directory.is_some() && arguments.object_store_s3_bucket.is_some() {
        return Err("--object-store-directory conflicts with --object-store-s3-bucket".into());
    }
    if arguments.object_store_s3_bucket.is_none()
        && (arguments.object_store_s3_region.is_some()
            || arguments.object_store_s3_endpoint.is_some()
            || arguments.object_store_s3_allow_http
            || arguments.object_store_s3_virtual_hosted_style)
    {
        return Err("S3 object-store options require --object-store-s3-bucket".into());
    }
    if production.is_some() && arguments.object_store_s3_allow_http {
        return Err("plaintext S3 endpoints are forbidden in production mode".into());
    }
    if production.is_some()
        && arguments.object_store_directory.is_none()
        && arguments.object_store_s3_bucket.is_none()
    {
        return Err(
            "a local or S3 object store is required in production mode for durable compressed checkpoints"
                .into(),
        );
    }
    let object_tier_configured =
        arguments.object_store_directory.is_some() || arguments.object_store_s3_bucket.is_some();
    if object_tier_configured
        && arguments.object_store_reader_grace_seconds <= arguments.query_timeout_seconds
    {
        return Err(
            "--object-store-reader-grace-seconds must exceed --query-timeout-seconds".into(),
        );
    }
    if object_tier_configured
        && arguments.object_store_writer_lease_seconds <= arguments.flush_timeout_seconds
    {
        return Err(
            "--object-store-writer-lease-seconds must exceed --flush-timeout-seconds".into(),
        );
    }
    let object_tier_config = ObjectTierConfig {
        retirement_grace: std::time::Duration::from_secs(
            arguments.object_store_reader_grace_seconds,
        ),
        transaction_lease: std::time::Duration::from_secs(
            arguments.object_store_writer_lease_seconds,
        ),
        ..ObjectTierConfig::default()
    };
    let s3_object_store = arguments
        .object_store_s3_bucket
        .map(|bucket| S3ObjectStoreConfig {
            bucket,
            prefix: arguments.object_store_s3_prefix,
            region: arguments.object_store_s3_region,
            endpoint: arguments.object_store_s3_endpoint,
            allow_http: arguments.object_store_s3_allow_http,
            virtual_hosted_style: arguments.object_store_s3_virtual_hosted_style,
        });
    let storage_limits = DurableTelemetryLimits {
        append_submission_threads: Some(worker_threads.min(MAX_APPEND_SUBMISSION_WORKER_THREADS)),
        durable_sink_threads: Some(worker_threads.min(MAX_DURABLE_SINK_WORKER_THREADS)),
        object_store_threads: Some(object_store_worker_threads(worker_threads)),
        ..DurableTelemetryLimits::default()
    };
    let store_config = DurableTelemetryConfig {
        data_directory: arguments.data_directory,
        object_store_directory: arguments.object_store_directory,
        s3_object_store,
        recovery_journal: arguments.recovery_journal && !arguments.no_recovery_journal,
        retention: (arguments.retention_seconds > 0)
            .then(|| std::time::Duration::from_secs(arguments.retention_seconds)),
        shard_count: arguments.shards,
        tenant_partitions: arguments.tenant_partitions,
        append_linger: std::time::Duration::from_micros(arguments.append_linger_micros),
        stripe: StripeConfig::default(),
        indexed_ack_timeout: std::time::Duration::from_secs(arguments.indexed_ack_timeout_seconds),
    };
    let (store_config, object_tier_config, storage_limits) = match memory {
        Some(memory) => {
            let configured =
                memory.configure_store(store_config, object_tier_config, storage_limits)?;
            eprintln!(
                "standalone memory allowances: engine={} ingest={} query={} upload={} recovery={}",
                memory.engine_bytes,
                memory.ingest_bytes,
                memory.query_bytes,
                memory.upload_bytes(),
                memory.recovery_bytes,
            );
            configured
        }
        None => (store_config, object_tier_config, storage_limits),
    };
    let mut native_config = NativeServerConfig {
        wait_for_index: !arguments.native_durable_ack,
        production: production.clone(),
        ..NativeServerConfig::default()
    };
    if let Some(memory) = memory {
        memory.limit_native_transport(&mut native_config);
    }
    let native_config = native_config.validate()?;
    let listener = tokio::net::TcpListener::bind(arguments.listen).await?;
    let native_listener = tokio::net::TcpListener::bind(arguments.native_listen).await?;
    let otlp_http_listener = tokio::net::TcpListener::bind(arguments.otlp_http_listen).await?;
    let store = Arc::new(match memory {
        Some(memory) => DurableTelemetryStore::open_with_catalog_recovery_limit(
            store_config,
            object_tier_config,
            storage_limits,
            memory.publication_limits,
            memory.recovery_bytes,
        )?,
        None => DurableTelemetryStore::open_with_object_tier_config_and_local_limits(
            store_config,
            object_tier_config,
            storage_limits,
        )?,
    });
    let api_config = LokiApiConfig {
        default_tenant: Arc::from(arguments.default_tenant.as_str()),
        max_query_limit: arguments.max_query_limit,
        max_request_bytes: memory
            .map_or(HTTP_REQUEST_BYTES, |memory| memory.max_http_request_bytes),
    };
    let logical_partitions = u16::try_from(arguments.tenant_partitions)
        .ok()
        .and_then(std::num::NonZeroU16::new)
        .ok_or("--tenant-partitions must be in 1..=65535")?;
    let physical_stripes = std::num::NonZeroU16::new(
        u16::try_from(arguments.shards).map_err(|_| "--shards must be in 1..=65535")?,
    )
    .ok_or("--shards must be nonzero")?;
    let otlp_service = OtlpIngestService::new(
        Arc::clone(&store),
        OtlpReceiverConfig {
            tenant: Arc::from(arguments.default_tenant.as_str()),
            signals: ShardTelemetryConfig {
                logs: SignalConfig {
                    logical_partitions,
                    physical_stripes,
                    ..ShardTelemetryConfig::default().logs
                },
                traces: SignalConfig {
                    logical_partitions,
                    physical_stripes,
                    ..ShardTelemetryConfig::default().traces
                },
                metrics: SignalConfig {
                    logical_partitions,
                    physical_stripes,
                    ..ShardTelemetryConfig::default().metrics
                },
                ..ShardTelemetryConfig::default()
            },
            wait_for_index: true,
            max_request_bytes: memory.map_or_else(
                || OtlpReceiverConfig::default().max_request_bytes,
                |memory| memory.max_http_request_bytes,
            ),
        },
    )?
    .with_production(production.clone());
    let otlp_app = otlp_http_router(otlp_service.clone());
    let prometheus_service = PrometheusService::new(
        Arc::clone(&store),
        PrometheusApiConfig {
            tenant: Arc::from(arguments.default_tenant.as_str()),
            logical_partitions,
            max_request_bytes: memory.map_or_else(
                || PrometheusApiConfig::default().max_request_bytes,
                |memory| memory.max_http_request_bytes,
            ),
        },
    )?
    .with_production(production.clone());
    let tempo_service = TempoService::new(
        Arc::clone(&store),
        TempoApiConfig {
            tenant: Arc::from(arguments.default_tenant.as_str()),
            ..TempoApiConfig::default()
        },
    )?
    .with_production(production.clone());
    let clickhouse_token = arguments
        .clickhouse_token_file
        .as_ref()
        .map(|path| read_secret(path, "ClickHouse"))
        .transpose()?;
    let flush_timeout = std::time::Duration::from_secs(arguments.flush_timeout_seconds);
    let app = match production.as_ref() {
        Some(runtime) => single_tenant_loki_router(
            store.clone(),
            api_config,
            Arc::clone(runtime),
            clickhouse_token,
            flush_timeout,
        )?,
        None => match clickhouse_token {
            Some(token) => loki_router_with_clickhouse(store.clone(), api_config, token)?,
            None => loki_router(store.clone(), api_config),
        },
    }
    .merge(prometheus_router(prometheus_service))
    .merge(tempo_router(tempo_service));
    #[cfg(feature = "s3-read-observations")]
    if store.is_read_only() && production.is_some() {
        lifecycle.observe_s3_reads();
    }
    lifecycle.mark_ready();
    let (shutdown, _) = tokio::sync::broadcast::channel::<()>(1);
    let signal = shutdown.clone();
    let mut administrative_shutdown = lifecycle.subscribe_shutdown();
    let shutdown_lifecycle = Arc::clone(&lifecycle);
    let shutdown_store = Arc::clone(&store);
    tokio::spawn(async move {
        let administrative = tokio::select! {
            () = shutdown_signal() => false,
            result = administrative_shutdown.changed() => {
                if result.is_ok() && !*administrative_shutdown.borrow() {
                    return;
                }
                true
            }
        };
        if !administrative {
            shutdown_lifecycle.begin_draining();
            let result = tokio::task::spawn_blocking(move || {
                shard_telemetry::LokiStore::flush(shutdown_store.as_ref(), flush_timeout)
            })
            .await;
            match result {
                Ok(Ok(())) => shutdown_lifecycle.request_shutdown(),
                Ok(Err(error)) => {
                    shutdown_lifecycle.mark_failed(format!("shutdown flush failed: {error}"));
                    shutdown_lifecycle.request_shutdown();
                }
                Err(error) => {
                    shutdown_lifecycle.mark_failed(format!("shutdown flush task failed: {error}"));
                    shutdown_lifecycle.request_shutdown();
                }
            }
        }
        let _ = signal.send(());
    });
    let mut http_shutdown = shutdown.subscribe();
    let mut native_shutdown = shutdown.subscribe();
    let mut otlp_http_shutdown = shutdown.subscribe();
    let mut otlp_grpc_shutdown = shutdown.subscribe();
    // A detached archive still applies retention cutoffs to queries. Starting
    // the writer's retention ticker would mark the reader failed on its first tick.
    let writable = !store.is_read_only();
    if !writable {
        eprintln!(
            "telemetry archive is read-only. Restore the matching local source before writing."
        );
    }
    if writable && object_tier_configured {
        let maintenance_store = Arc::clone(&store);
        let maintenance_lifecycle = Arc::clone(&lifecycle);
        let mut maintenance_shutdown = shutdown.subscribe();
        let interval =
            std::time::Duration::from_secs(arguments.object_store_maintenance_interval_seconds);
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    biased;
                    _ = maintenance_shutdown.recv() => break,
                    _ = ticker.tick() => {
                        let store = Arc::clone(&maintenance_store);
                        let result = tokio::task::spawn_blocking(move || {
                            shard_telemetry::LokiStore::flush(store.as_ref(), flush_timeout)
                        })
                        .await;
                        match result {
                            Ok(Ok(())) => {}
                            Ok(Err(error)) if memory.is_some() && error.is_backend_unavailable() => {
                                eprintln!("object-tier maintenance deferred: {error}");
                            }
                            Ok(Err(error)) => {
                                maintenance_lifecycle.mark_failed(format!(
                                    "object-tier maintenance failed: {error}"
                                ));
                                break;
                            }
                            Err(error) => {
                                maintenance_lifecycle.mark_failed(format!(
                                    "object-tier maintenance task failed: {error}"
                                ));
                                break;
                            }
                        }
                    }
                }
            }
        });
    }
    if writable && arguments.retention_seconds > 0 {
        let retention_store = Arc::clone(&store);
        let retention_lifecycle = Arc::clone(&lifecycle);
        let mut retention_shutdown = shutdown.subscribe();
        let interval =
            std::time::Duration::from_secs(arguments.retention_compaction_interval_seconds);
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    biased;
                    _ = retention_shutdown.recv() => break,
                    _ = ticker.tick() => {
                        let store = Arc::clone(&retention_store);
                        match tokio::task::spawn_blocking(move || store.compact_retention()).await {
                            Ok(Ok(_)) => {}
                            Ok(Err(error)) if memory.is_some() && error.is_backend_unavailable() => {
                                eprintln!("retention compaction deferred: {error}");
                            }
                            Ok(Err(error)) => {
                                retention_lifecycle.mark_failed(format!(
                                    "retention compaction failed: {error}"
                                ));
                                break;
                            }
                            Err(error) => {
                                retention_lifecycle.mark_failed(format!(
                                    "retention compaction task failed: {error}"
                                ));
                                break;
                            }
                        }
                    }
                }
            }
        });
    }
    let http = async move {
        let shutdown = async move {
            let _ = http_shutdown.recv().await;
        };
        if memory.is_some() {
            serve_bounded_query_http(listener, app, shutdown).await
        } else {
            let listener = listener.tap_io(|stream| {
                let _ = stream.set_nodelay(true);
            });
            axum::serve(listener, app)
                .with_graceful_shutdown(shutdown)
                .await
        }
    };
    let native = serve_native(
        native_listener,
        Arc::clone(&store),
        native_config,
        async move {
            let _ = native_shutdown.recv().await;
        },
    );
    let otlp_http_listener = otlp_http_listener.tap_io(|stream| {
        let _ = stream.set_nodelay(true);
    });
    let otlp_http = axum::serve(otlp_http_listener, otlp_app).with_graceful_shutdown(async move {
        let _ = otlp_http_shutdown.recv().await;
    });
    let otlp_grpc = async move {
        serve_otlp_grpc(arguments.otlp_grpc_listen, otlp_service, async move {
            let _ = otlp_grpc_shutdown.recv().await;
        })
        .await
        .map_err(std::io::Error::other)
    };
    tokio::try_join!(http, native, otlp_http, otlp_grpc)?;
    Ok(())
}

fn read_secret(
    path: &std::path::Path,
    purpose: &str,
) -> Result<Arc<str>, Box<dyn std::error::Error + Send + Sync>> {
    let metadata = std::fs::metadata(path)?;
    if !metadata.is_file() {
        return Err(format!("{purpose} token path {} is not a file", path.display()).into());
    }
    if metadata.len() > 4_096 {
        return Err(format!("{purpose} token file {} exceeds 4096 bytes", path.display()).into());
    }
    let token = std::fs::read_to_string(path)?;
    let token = token.trim();
    if token.is_empty() {
        return Err(format!("{purpose} token file {} is empty", path.display()).into());
    }
    Ok(Arc::from(token))
}

async fn shutdown_signal() {
    let interrupt = async {
        tokio::signal::ctrl_c()
            .await
            .expect("failed to install Ctrl+C handler");
    };
    #[cfg(unix)]
    let terminate = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("failed to install SIGTERM handler")
            .recv()
            .await;
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        () = interrupt => {}
        () = terminate => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn blocking_worker_budget_tracks_runtime_and_shards() {
        assert_eq!(blocking_worker_threads(1, 1), 8);
        assert_eq!(blocking_worker_threads(4, 4), 16);
        assert_eq!(blocking_worker_threads(16, 4), 16);
        assert_eq!(blocking_worker_threads(16, 16), 64);
        assert_eq!(blocking_worker_threads(256, 64), 64);
    }

    #[test]
    fn object_store_worker_budget_tracks_runtime_budget() {
        assert_eq!(object_store_worker_threads(1), 4);
        assert_eq!(object_store_worker_threads(4), 4);
        assert_eq!(object_store_worker_threads(16), 16);
        assert_eq!(object_store_worker_threads(128), 64);
    }

    #[test]
    fn ram_plan_is_opt_in_and_refuses_unfunded_s3_or_catalogs() {
        let mut arguments = Arguments::parse_from(["shard-telemetry-server"]);
        assert!(
            StandaloneRamPlan::from_arguments(&arguments)
                .expect("legacy configuration")
                .is_none()
        );

        arguments.object_store_s3_bucket = Some("telemetry-test".into());
        arguments.max_ram_bytes = Some(8 * 1024 * 1024);
        assert!(
            StandaloneRamPlan::from_arguments(&arguments)
                .expect_err("the upload cannot fit")
                .contains("reserve one S3 publication")
        );

        arguments.max_ram_bytes = Some(64 * 1024 * 1024);
        arguments.tenant_partitions = u32::from(u16::MAX);
        assert!(
            StandaloneRamPlan::from_arguments(&arguments)
                .expect_err("the catalog topology cannot fit")
                .contains("cannot reserve catalog recovery")
        );
    }

    #[test]
    fn s3_ram_plan_reuses_embedded_limits_and_preserves_store_identity() {
        let arguments = Arguments::parse_from([
            "shard-telemetry-server",
            "--max-ram-bytes",
            "67108864",
            "--object-store-s3-bucket",
            "telemetry-test",
        ]);
        let memory = StandaloneRamPlan::from_arguments(&arguments)
            .expect("funded plan")
            .expect("budget configured");
        assert_eq!(
            memory.engine_bytes
                + memory.ingest_bytes
                + memory.query_bytes
                + memory.upload_bytes()
                + memory.recovery_bytes,
            64 * 1024 * 1024,
        );
        assert_eq!(
            memory.upload_bytes(),
            S3ObjectStorePublicationLimits::MIN_UPLOAD_BYTES
        );
        assert_eq!(
            memory
                .publication_limits
                .expect("S3 upload reserve")
                .max_concurrent_uploads,
            1
        );
        assert!(
            usize::try_from(memory.bytes_per_read).expect("platform bytes") <= memory.query_bytes
        );
        let source = DurableTelemetryConfig {
            data_directory: PathBuf::from("telemetry-budget-test"),
            object_store_directory: None,
            s3_object_store: arguments
                .object_store_s3_bucket
                .map(|bucket| S3ObjectStoreConfig {
                    bucket,
                    prefix: "test/standalone".into(),
                    region: Some("us-east-1".into()),
                    endpoint: None,
                    allow_http: false,
                    virtual_hosted_style: false,
                }),
            recovery_journal: true,
            retention: None,
            shard_count: arguments.shards,
            tenant_partitions: arguments.tenant_partitions,
            append_linger: std::time::Duration::from_micros(250),
            stripe: StripeConfig::default(),
            indexed_ack_timeout: std::time::Duration::from_secs(30),
        };
        let expected_s3 = source.s3_object_store.clone();
        let (store, tier, limits) = memory
            .configure_store(
                source,
                ObjectTierConfig::default(),
                DurableTelemetryLimits::default(),
            )
            .expect("validated embedded limits");
        assert_eq!(store.shard_count, arguments.shards);
        assert_eq!(store.tenant_partitions, arguments.tenant_partitions);
        assert_eq!(store.s3_object_store, expected_s3);
        assert!(store.recovery_journal);
        assert!(limits.native_resident.is_some());
        assert!(limits.native_query_work.is_some());
        assert!(limits.max_lifetime_rollup_series.is_none());
        assert!(
            tier.max_control_object_bytes < ObjectTierConfig::default().max_control_object_bytes
        );
    }
}
