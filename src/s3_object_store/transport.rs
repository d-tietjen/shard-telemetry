//! Explicit opt-in transport configuration; existing constructors keep their policy.

use std::time::{Duration, Instant};

use object_store::aws::{AmazonS3Builder, AmazonS3ConfigKey};
use object_store::{ClientConfigKey, RetryConfig};
use tokio::sync::mpsc::unbounded_channel;

use super::*;

impl Default for S3ObjectStoreTransportLimits {
    fn default() -> Self {
        Self {
            request_timeout_ms: 30_000,
            connect_timeout_ms: 5_000,
            retry_timeout_ms: 180_000,
            max_retries: 10,
        }
    }
}

pub(super) struct ValidatedTransportLimits(S3ObjectStoreTransportLimits);

impl ValidatedTransportLimits {
    pub(super) fn new(limits: S3ObjectStoreTransportLimits) -> TelemetryResult<Self> {
        let now = Instant::now();
        if limits.request_timeout_ms == 0
            || limits.connect_timeout_ms == 0
            || limits.retry_timeout_ms == 0
            || limits.connect_timeout_ms > limits.request_timeout_ms
            || limits.max_retries.checked_add(1).is_none()
            || [
                limits.request_timeout_ms,
                limits.connect_timeout_ms,
                limits.retry_timeout_ms,
            ]
            .iter()
            .any(|&ms| now.checked_add(Duration::from_millis(ms)).is_none())
        {
            return Err(TelemetryError::InvalidConfiguration(
                "S3 transport needs positive representable timeouts, connect <= request, and a finite attempt count".into(),
            ));
        }
        Ok(Self(limits))
    }

    pub(super) fn apply(self, builder: AmazonS3Builder) -> AmazonS3Builder {
        // Preserve the other ClientOptions fields set by from_env, which leaves
        // RetryConfig at its defaults.
        let limits = self.0;
        builder
            .with_config(
                AmazonS3ConfigKey::Client(ClientConfigKey::Timeout),
                format!("{}ms", limits.request_timeout_ms),
            )
            .with_config(
                AmazonS3ConfigKey::Client(ClientConfigKey::ConnectTimeout),
                format!("{}ms", limits.connect_timeout_ms),
            )
            .with_retry(RetryConfig {
                max_retries: limits.max_retries,
                retry_timeout: Duration::from_millis(limits.retry_timeout_ms),
                ..RetryConfig::default()
            })
    }
}

pub(super) fn apply_transport_limits(
    builder: AmazonS3Builder,
    limits: Option<ValidatedTransportLimits>,
) -> AmazonS3Builder {
    match limits {
        Some(limits) => limits.apply(builder),
        None => builder,
    }
}

impl CatalogDiscovery {
    pub(super) fn enabled(self, builder: &AmazonS3Builder) -> bool {
        // Both the generic endpoint and the service override may be supplied
        // by the environment. Use the actual builder after all overrides.
        match self {
            Self::Exact | Self::Owned => false,
            Self::ConsistentListing => true,
            Self::DefaultEndpoint => {
                builder
                    .get_config_value(&AmazonS3ConfigKey::Endpoint)
                    .is_none()
                    && builder
                        .get_config_value(&AmazonS3ConfigKey::S3Endpoint)
                        .is_none()
            }
        }
    }
}

struct RuntimeOptions {
    threads: usize,
    guard: Option<Box<dyn Send>>,
}

impl S3ObjectStore {
    /// Track each owned upload attempt and keep the writer's reservation
    /// through shutdown, even if transport work outlives the last reply.
    pub(crate) fn open_with_publication_guard(
        config: S3ObjectStoreConfig,
        threads: usize,
        limits: S3ObjectStoreTransportLimits,
        publication: S3ObjectStorePublicationLimits,
        guard: impl Send + 'static,
    ) -> TelemetryResult<Self> {
        Self::open_runtime(
            config,
            RuntimeOptions {
                threads,
                guard: Some(Box::new(guard)),
            },
            Some(limits),
            Some(publication),
            CatalogDiscovery::Owned,
        )
    }

    pub(crate) fn open_configured(
        config: S3ObjectStoreConfig,
        configured_threads: Option<usize>,
        limits: Option<S3ObjectStoreTransportLimits>,
        publication: Option<S3ObjectStorePublicationLimits>,
        discovery: CatalogDiscovery,
    ) -> TelemetryResult<Self> {
        Self::open_runtime(
            config,
            RuntimeOptions {
                threads: configured_threads.unwrap_or(DEFAULT_RUNTIME_WORKER_THREADS),
                guard: None,
            },
            limits,
            publication,
            discovery,
        )
    }

    fn open_runtime(
        config: S3ObjectStoreConfig,
        runtime: RuntimeOptions,
        limits: Option<S3ObjectStoreTransportLimits>,
        publication: Option<S3ObjectStorePublicationLimits>,
        discovery: CatalogDiscovery,
    ) -> TelemetryResult<Self> {
        config.validate()?;
        if !(1..=MAX_RUNTIME_WORKER_THREADS).contains(&runtime.threads) {
            return Err(TelemetryError::InvalidConfiguration(
                "S3 runtime worker threads must be in 1..=64".into(),
            ));
        }
        let request_timeout = limits.unwrap_or_default().request_timeout_ms;
        let limits = limits.map(ValidatedTransportLimits::new).transpose()?;
        let publication = publication
            .map(|limits| PublicationBudget::new(limits, Duration::from_millis(request_timeout)))
            .transpose()?;
        let mut builder = AmazonS3Builder::from_env()
            .with_bucket_name(&config.bucket)
            .with_allow_http(config.allow_http)
            .with_virtual_hosted_style_request(config.virtual_hosted_style);
        if let Some(region) = &config.region {
            builder = builder.with_region(region);
        }
        if let Some(endpoint) = &config.endpoint {
            builder = builder.with_endpoint(endpoint);
        }
        if discovery == CatalogDiscovery::Owned {
            builder = builder.with_http_connector(owned_upload::Connector);
        }
        let builder = apply_transport_limits(builder, limits);
        let fresh_catalog = discovery.enabled(&builder);
        Self::start_with_builder(
            config,
            runtime,
            builder,
            publication,
            fresh_catalog,
            #[cfg(feature = "s3-client-observations")]
            std::env::var_os("ST_S3_CLIENT_OBSERVATIONS")
                .as_deref()
                .map(Path::new),
            #[cfg(feature = "s3-read-observations")]
            std::env::var_os("ST_S3_READ_OBSERVATIONS")
                .as_deref()
                .map(Path::new),
        )
    }

    // An ordinary private composition boundary also lets tests exercise the real
    // provider against an owned local HTTP endpoint without changing process env.
    fn start_with_builder(
        config: S3ObjectStoreConfig,
        options: RuntimeOptions,
        builder: AmazonS3Builder,
        publication: Option<PublicationBudget>,
        fresh_catalog: bool,
        #[cfg(feature = "s3-client-observations")] output: Option<&Path>,
        #[cfg(feature = "s3-read-observations")] reads: Option<&Path>,
    ) -> TelemetryResult<Self> {
        let builder = if fresh_catalog {
            builder.with_http_connector(catalog::Connector)
        } else {
            builder
        };
        #[cfg(feature = "s3-client-observations")]
        let (builder, capture) = observation::configure(
            builder,
            output,
            #[cfg(feature = "s3-read-observations")]
            reads,
        )?;
        let store = builder
            .build()
            .map_err(|error| cloud_error("configure", &config.bucket, error))?;
        let store = Arc::new(store);
        let (sender, mut receiver) = unbounded_channel::<CloudTask>();
        std::thread::Builder::new()
            .name("shard-telemetry-s3".into())
            .spawn(move || {
                let _guard = options.guard;
                let runtime = match tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(options.threads)
                    .enable_all()
                    .thread_name("shard-telemetry-s3-io")
                    .build()
                {
                    Ok(runtime) => runtime,
                    Err(error) => {
                        eprintln!("shard-telemetry could not start S3 runtime: {error}");
                        return;
                    }
                };
                runtime.block_on(async move {
                    while let Some(task) = receiver.recv().await {
                        tokio::spawn(task(Arc::clone(&store)));
                    }
                });
            })
            .map_err(|error| TelemetryError::ObjectStore(format!("start S3 runtime: {error}")))?;
        Ok(Self {
            sender,
            #[cfg(feature = "s3-client-observations")]
            capture,
            prefix: Arc::from(config.prefix),
            fresh_catalog,
            publication: publication.map(Arc::new),
        })
    }
}

#[cfg(test)]
#[path = "transport_tests.rs"]
pub(super) mod tests;
