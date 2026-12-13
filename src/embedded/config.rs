use super::*;
use crate::S3ObjectStorePublicationLimits;

impl S3ObjectStorePublicationLimits {
    /// Reserves S3 publication capacity from a total runtime memory allowance.
    ///
    /// The publication reserve is at least one multipart window. The host
    /// subtracts this amount before allocating store and query budgets.
    #[must_use]
    pub fn for_ram_budget(total_bytes: usize) -> Option<Self> {
        let max_upload_bytes = (total_bytes / 8).max(Self::MIN_UPLOAD_BYTES);
        (max_upload_bytes < total_bytes).then_some(Self {
            max_upload_bytes,
            max_concurrent_uploads: max_upload_bytes / Self::MIN_UPLOAD_BYTES,
        })
    }
}

impl EmbeddedTelemetryConfig {
    /// Creates an embedded runtime configuration around one durable store.
    #[must_use]
    pub fn new(store: DurableTelemetryConfig) -> Self {
        // Embedded mode still owns one append-submission and durable-sink
        // dispatcher pool. Size both from the physical shard topology so a
        // multi-shard embedded store retains the same owner parallelism as a
        // standalone server. A remote sink also needs independent delivery
        // lanes so an indexed wait on logs cannot stop both other signals.
        let worker_count = usize::try_from(store.shard_count)
            .unwrap_or(64)
            .clamp(1, 64);
        let local_limits = DurableTelemetryLimits {
            max_lifetime_rollup_series: Some(100_000),
            append_submission_threads: Some(worker_count),
            durable_sink_threads: Some(if store.s3_object_store.is_some() {
                worker_count.max(3)
            } else {
                worker_count
            }),
            queue_slots_per_shard: 64,
            queue_bytes_per_shard: 2 * 1024 * 1024,
            target_pack_bytes: 512 * 1024,
            max_batch_bytes: 1024 * 1024,
            max_fetch_bytes: 1024 * 1024,
            ..DurableTelemetryLimits::default()
        };
        Self {
            store,
            local_limits,
            object_tier: ObjectTierConfig::default(),
            max_ram_bytes: None,
            memory_profile: EmbeddedMemoryProfile::Balanced,
            max_ssd_bytes: None,
            shutdown_flush_timeout: Duration::from_secs(30),
        }
    }

    /// Derives and validates durable storage limits without opening the store.
    ///
    /// Hosts that own their own listener or lifecycle can reuse the embedded
    /// memory policy here after reserving their transport and admission budgets.
    pub fn into_ram_bounded_store_config(
        self,
        store_bytes: u64,
    ) -> Result<
        (
            DurableTelemetryConfig,
            ObjectTierConfig,
            DurableTelemetryLimits,
        ),
        LokiApiError,
    > {
        let configured = self.apply_store_ram_limits(store_bytes);
        configured.validate_store_ram_limits(store_bytes)?;
        configured
            .object_tier
            .validate()
            .map_err(|error| LokiApiError::configuration(error.to_string()))?;
        Ok((
            configured.store,
            configured.object_tier,
            configured.local_limits,
        ))
    }

    /// Creates a one-shard, SSD-backed embedded configuration with time-based
    /// retention.
    ///
    /// The local immutable object directory lives below `data_directory`, so
    /// completed blocks can replace raw WAL packs while remaining queryable.
    /// Call [`EmbeddedTelemetryRuntime::compact_retention`] periodically to
    /// reclaim complete groups older than `retention`.
    #[must_use]
    pub fn bounded_local(data_directory: impl Into<PathBuf>, retention: Duration) -> Self {
        Self::bounded(data_directory, retention, EmbeddedEvictionPolicy::Delete)
    }

    /// Creates a one-shard embedded store with a recent local window and an
    /// explicit eviction destination.
    #[must_use]
    pub fn bounded(
        data_directory: impl Into<PathBuf>,
        retention: Duration,
        eviction: EmbeddedEvictionPolicy,
    ) -> Self {
        let data_directory = data_directory.into();
        let (object_store_directory, s3_object_store) = match eviction {
            EmbeddedEvictionPolicy::Delete => (Some(data_directory.join("objects")), None),
            EmbeddedEvictionPolicy::OffloadToS3(s3) => (None, Some(s3)),
        };
        let mut config = Self::new(DurableTelemetryConfig {
            object_store_directory,
            data_directory,
            s3_object_store,
            recovery_journal: false,
            retention: Some(retention),
            shard_count: 1,
            tenant_partitions: 1,
            append_linger: Duration::from_micros(250),
            stripe: StripeConfig::default(),
            indexed_ack_timeout: Duration::from_secs(30),
        });
        if config.store.s3_object_store.is_none() {
            // Embedded mode has one process and the tier already protects
            // active readers with generation leases, so no cross-process grace
            // window is required before deleting expired local objects.
            config.object_tier.retirement_grace = Duration::ZERO;
        }
        config
    }

    /// Derives finite encoded/materialization ceilings from a RAM allowance.
    ///
    /// One quarter reserves sealed native payloads across logical partitions;
    /// append and query work have separate per-owner reserves. The remaining
    /// allowance is divided across queues, heads, dictionaries and caches.
    /// S3 publication is reserved separately before deriving those limits.
    /// A local or S3 immutable tier is required. These declared state charges
    /// do not measure allocator overhead, startup metadata or process RSS.
    /// Configurations without a RAM allowance retain their existing policy.
    #[must_use]
    pub fn with_max_ram_bytes(mut self, max_bytes: u64) -> Self {
        self.max_ram_bytes = Some(max_bytes);
        let store_bytes = self.store_ram_bytes(max_bytes).unwrap_or_default();
        self.apply_store_ram_limits(store_bytes)
    }

    /// Selects an embedded memory policy and derives all limits from one cap.
    /// Call after choosing the topology and eviction destination.
    #[must_use]
    pub fn with_memory_profile(mut self, profile: EmbeddedMemoryProfile, max_bytes: u64) -> Self {
        self.memory_profile = profile;
        self.with_max_ram_bytes(max_bytes)
    }

    /// Validates the configured byte split before opening files or starting workers.
    pub fn memory_plan(&self) -> Result<Option<EmbeddedMemoryPlan>, LokiApiError> {
        let Some(max_bytes) = self.max_ram_bytes else {
            if self.memory_profile != EmbeddedMemoryProfile::Balanced {
                return Err(LokiApiError::configuration(
                    "Reader and Writer require max_ram_bytes",
                ));
            }
            return Ok(None);
        };
        let store_bytes = self.store_ram_bytes(max_bytes)?;
        if self.memory_profile != EmbeddedMemoryProfile::Balanced {
            let log_head = self.local_limits.signals.logs.head_memory_bytes_per_stripe;
            let available = log_head / self.store.tenant_partitions.max(1) as usize;
            if self
                .object_tier
                .log_pack_work_bytes
                .is_none_or(|bytes| bytes < 4096 || bytes > available)
            {
                return Err(LokiApiError::configuration(
                    "log pack work exceeds the profiled log head",
                ));
            }
        }
        let mut plan = self.validate_store_ram_limits(store_bytes)?;
        plan.catalog = self.catalog_bytes(max_bytes)?;
        plan.publication = max_bytes - store_bytes - plan.catalog;
        if plan.charged_bytes() > max_bytes {
            return Err(LokiApiError::configuration(
                "embedded memory plan exceeds max_ram_bytes",
            ));
        }
        Ok(Some(plan))
    }

    fn query_fragment(&self, bytes: u64) -> u64 {
        match self.memory_profile {
            EmbeddedMemoryProfile::Balanced => bytes / 16,
            EmbeddedMemoryProfile::Writer => bytes / 24,
            EmbeddedMemoryProfile::Reader => bytes / 12,
        }
    }

    fn apply_store_ram_limits(mut self, max_bytes: u64) -> Self {
        self.local_limits.correlations = crate::CorrelationConfig::disabled();
        let stripes = u64::from(
            self.store
                .shard_count
                .min(self.store.tenant_partitions)
                .max(1),
        );
        let physical_shards = u64::from(self.store.shard_count.max(1));
        let mut resident = crate::NativeResidentLimits::for_ram_budget(
            max_bytes,
            physical_shards,
            u16::try_from(self.store.tenant_partitions).unwrap_or(u16::MAX),
            u16::try_from(self.store.tenant_partitions).unwrap_or(u16::MAX),
        );
        resident.clamp_partition_bytes(self.object_tier.max_group_payload_bytes);
        self.local_limits.native_resident = Some(resident);
        self.object_tier.target_group_payload_bytes = self
            .object_tier
            .target_group_payload_bytes
            .min(resident.publication_target_bytes());
        self.object_tier.max_group_payload_bytes = self
            .object_tier
            .max_group_payload_bytes
            .min(resident.max_payload_bytes_per_partition);
        let work = crate::NativeQueryWorkLimits::for_fragment(
            self.query_fragment(max_bytes),
            physical_shards,
        );
        self.local_limits.native_query_work = Some(work);
        for (cache, ceiling) in [
            (
                &mut self.local_limits.payload_cache,
                work.max_encoded_block_bytes,
            ),
            (
                &mut self.local_limits.control_cache,
                work.max_control_object_bytes,
            ),
        ] {
            let ceiling = u64::try_from(ceiling).unwrap_or(u64::MAX);
            cache.chunk_bytes = cache.chunk_bytes.min(ceiling).max(1);
            cache.max_read_bytes = cache.max_read_bytes.min(ceiling).max(cache.chunk_bytes);
        }
        let queue_total = match self.memory_profile {
            EmbeddedMemoryProfile::Balanced => max_bytes / 16,
            EmbeddedMemoryProfile::Writer => max_bytes / 12,
            EmbeddedMemoryProfile::Reader => max_bytes / 24,
        };
        self.local_limits.queue_bytes_per_shard =
            usize_from_u64((queue_total / physical_shards).max(1));
        self.local_limits.queue_slots_per_shard = self
            .local_limits
            .queue_slots_per_shard
            .min(self.local_limits.queue_bytes_per_shard)
            .max(1);
        self.local_limits.max_batch_bytes = self
            .local_limits
            .max_batch_bytes
            .min((self.local_limits.queue_bytes_per_shard / 2).max(1));
        self.local_limits.max_fetch_bytes = self
            .local_limits
            .max_fetch_bytes
            .min(self.local_limits.max_batch_bytes)
            .max(1);
        self.local_limits.target_pack_bytes = self
            .local_limits
            .target_pack_bytes
            .min(u64::try_from(self.local_limits.max_batch_bytes).unwrap_or(u64::MAX))
            .max(1);
        let component_bytes = max_bytes
            .saturating_sub(
                u64::try_from(self.local_limits.queue_bytes_per_shard)
                    .unwrap_or(u64::MAX)
                    .saturating_mul(physical_shards),
            )
            .saturating_sub(resident.reserved_bytes(
                u16::try_from(self.store.tenant_partitions).unwrap_or(u16::MAX),
                u16::try_from(self.store.tenant_partitions).unwrap_or(u16::MAX),
            ))
            .saturating_sub(resident.materialization_reserve_bytes(physical_shards))
            .saturating_sub(self.query_fragment(max_bytes) * 3);
        let head_total = match self.memory_profile {
            EmbeddedMemoryProfile::Balanced => component_bytes.saturating_mul(2) / 3,
            EmbeddedMemoryProfile::Writer => component_bytes.saturating_mul(3) / 4,
            EmbeddedMemoryProfile::Reader => component_bytes / 2,
        };
        let head_per_stripe = head_total / stripes;
        let logs = match self.memory_profile {
            EmbeddedMemoryProfile::Balanced => (head_per_stripe / 8).max(1),
            _ => {
                let logs = (head_per_stripe / 3).max(1);
                self.object_tier.log_pack_work_bytes = Some(usize_from_u64(
                    logs / u64::from(self.store.tenant_partitions.max(1)),
                ));
                logs
            }
        };
        let traces = (head_per_stripe / 4).max(1);
        let metrics = head_per_stripe
            .saturating_sub(logs)
            .saturating_sub(traces)
            .max(1);
        self.local_limits.signals.logs.head_memory_bytes_per_stripe = usize_from_u64(logs);
        self.local_limits
            .signals
            .traces
            .head_memory_bytes_per_stripe = usize_from_u64(traces);
        self.local_limits
            .signals
            .metrics
            .head_memory_bytes_per_stripe = usize_from_u64(metrics);

        let dictionary_per_stripe = (component_bytes / 12 / stripes).max(1);
        self.store.stripe.dictionary_cache_bytes = usize_from_u64(dictionary_per_stripe);
        let charged_heads =
            stripes.saturating_mul(logs.saturating_add(traces).saturating_add(metrics));
        let charged_dictionaries = stripes.saturating_mul(dictionary_per_stripe);
        let cache_total = component_bytes
            .saturating_sub(charged_heads)
            .saturating_sub(charged_dictionaries);
        let control_total = cache_total / 4;
        self.local_limits.control_cache.memory_bytes = control_total.saturating_mul(3) / 4;
        self.local_limits.control_cache.parsed_memory_bytes = control_total / 4;
        self.local_limits.payload_cache.memory_bytes = cache_total.saturating_sub(control_total);
        self.local_limits.payload_cache.parsed_memory_bytes = 0;
        if let Some(resident) = &mut self.local_limits.native_resident {
            let decoded = resident
                .append_work
                .max_winner_bytes
                .min(usize_from_u64(traces.min(metrics)));
            resident.append_work.max_winner_bytes = decoded;
            resident.append_work.max_decoded_sidecar_bytes = decoded;
            let row = std::mem::size_of::<crate::DurableSpan>()
                .max(std::mem::size_of::<crate::DurableMetricPoint>())
                .max(1);
            let rows = (decoded / row).max(1);
            resident.append_work.max_decoded_records = rows;
            resident.append_work.max_winner_records = rows;
        }
        self
    }

    pub(crate) fn s3_publication_limits(
        &self,
    ) -> Result<Option<S3ObjectStorePublicationLimits>, LokiApiError> {
        let Some(total_bytes) = self
            .max_ram_bytes
            .filter(|_| self.store.s3_object_store.is_some())
        else {
            return Ok(None);
        };
        usize::try_from(total_bytes)
            .ok()
            .and_then(|bytes| {
                let reserve = match self.memory_profile {
                    EmbeddedMemoryProfile::Balanced => {
                        return S3ObjectStorePublicationLimits::for_ram_budget(bytes);
                    }
                    EmbeddedMemoryProfile::Writer => bytes / 5,
                    EmbeddedMemoryProfile::Reader => bytes / 12,
                };
                let window = S3ObjectStorePublicationLimits::MIN_UPLOAD_BYTES;
                let max_upload_bytes = reserve.max(window);
                (max_upload_bytes < bytes).then_some(S3ObjectStorePublicationLimits {
                    max_upload_bytes,
                    max_concurrent_uploads: max_upload_bytes / window,
                })
            })
            .map(Some)
            .ok_or_else(|| {
                LokiApiError::configuration(
                    "embedded max_ram_bytes cannot reserve S3 publication and local storage",
                )
            })
    }

    fn after_publication(&self, max_bytes: u64) -> Result<u64, LokiApiError> {
        if max_bytes > isize::MAX as u64 {
            return Err(LokiApiError::configuration(
                "embedded RAM exceeds the supported address space",
            ));
        }
        Ok(self
            .s3_publication_limits()?
            .map_or(max_bytes, |publication| {
                max_bytes
                    .saturating_sub(u64::try_from(publication.max_upload_bytes).unwrap_or(u64::MAX))
            }))
    }

    fn catalog_bytes(&self, max_bytes: u64) -> Result<u64, LokiApiError> {
        let available = self.after_publication(max_bytes)?;
        let catalog = match self.memory_profile {
            EmbeddedMemoryProfile::Balanced => return Ok(0),
            EmbeddedMemoryProfile::Writer => available / 8,
            EmbeddedMemoryProfile::Reader => available / 4,
        };
        let fixed = u64::from(self.store.shard_count)
            .saturating_mul(u64::from(self.store.tenant_partitions))
            .saturating_mul(3)
            .saturating_mul(
                (std::mem::size_of::<crate::TelemetryObjectTier<crate::SharedTelemetryObjectStore>>(
                ) + std::mem::size_of::<crate::CatalogRoot>()) as u64,
            );
        if catalog.saturating_sub(fixed) / 4 < 64 * 1024 {
            return Err(LokiApiError::configuration(
                "embedded RAM cannot reserve catalog recovery and control scratch",
            ));
        }
        Ok(catalog)
    }

    fn store_ram_bytes(&self, max_bytes: u64) -> Result<u64, LokiApiError> {
        Ok(self.after_publication(max_bytes)? - self.catalog_bytes(max_bytes)?)
    }

    /// Sets the steady-state local data budget and derives cache/group limits.
    ///
    /// Local-delete mode reserves three quarters for immutable payloads, one
    /// eighth for caches, one sixteenth for lifetime rollups, and the remainder
    /// for catalog/filesystem overhead. S3 mode assigns the remaining managed
    /// budget to local caches because authoritative immutable objects are remote.
    #[must_use]
    pub fn with_max_ssd_bytes(mut self, max_bytes: u64) -> Self {
        self.max_ssd_bytes = Some(max_bytes);
        let archive = self.store.s3_object_store.is_some();
        let rollup_bytes = (max_bytes / 16).max(1);
        self.local_limits.max_lifetime_rollup_bytes = rollup_bytes;
        let cache_and_objects = max_bytes.saturating_sub(rollup_bytes);
        let (control_bytes, payload_cache_bytes, object_bytes) = if archive {
            let control = (cache_and_objects / 8).max(1);
            (control, cache_and_objects.saturating_sub(control).max(1), 0)
        } else {
            let cache = (max_bytes / 16).max(1);
            (cache, cache, max_bytes.saturating_mul(3) / 4)
        };
        configure_cache_ssd(&mut self.local_limits.control_cache, control_bytes);
        configure_cache_ssd(&mut self.local_limits.payload_cache, payload_cache_bytes);
        if archive {
            self.local_limits.max_object_payload_bytes_per_partition = None;
        } else {
            let catalogs = u64::from(self.store.tenant_partitions).saturating_mul(3);
            let per_partition = (object_bytes / catalogs.max(1)).max(1);
            self.local_limits.max_object_payload_bytes_per_partition = Some(per_partition);
            self.object_tier.max_group_payload_bytes =
                self.object_tier.max_group_payload_bytes.min(per_partition);
            self.object_tier.target_group_payload_bytes = self
                .object_tier
                .target_group_payload_bytes
                .min((self.object_tier.max_group_payload_bytes / 2).max(1));
        }
        if let Some(resident) = &mut self.local_limits.native_resident {
            resident.clamp_partition_bytes(self.object_tier.max_group_payload_bytes);
            self.object_tier.target_group_payload_bytes = self
                .object_tier
                .target_group_payload_bytes
                .min(resident.publication_target_bytes());
        }
        self
    }

    /// Sets both embedded storage-state budgets.
    #[must_use]
    pub fn with_storage_budgets(self, max_ram_bytes: u64, max_ssd_bytes: u64) -> Self {
        self.with_max_ram_bytes(max_ram_bytes)
            .with_max_ssd_bytes(max_ssd_bytes)
    }

    /// Replaces the complete bounded local-storage policy.
    #[must_use]
    pub fn with_local_limits(mut self, limits: DurableTelemetryLimits) -> Self {
        self.local_limits = limits;
        self
    }

    /// Sets the hot in-memory head limit for logs, traces, and metrics on each
    /// physical stripe.
    #[must_use]
    pub fn with_head_memory_bytes_per_stripe(
        mut self,
        logs: usize,
        traces: usize,
        metrics: usize,
    ) -> Self {
        self.local_limits.signals.logs.head_memory_bytes_per_stripe = logs;
        self.local_limits
            .signals
            .traces
            .head_memory_bytes_per_stripe = traces;
        self.local_limits
            .signals
            .metrics
            .head_memory_bytes_per_stripe = metrics;
        self
    }

    /// Sets independent SSD-cache policies for metadata/index objects and
    /// compressed payload ranges.
    #[must_use]
    pub fn with_ssd_caches(
        mut self,
        control_cache: SsdCacheConfig,
        payload_cache: SsdCacheConfig,
    ) -> Self {
        self.local_limits.control_cache = control_cache;
        self.local_limits.payload_cache = payload_cache;
        self
    }

    /// Sets the bounded shutdown flush timeout.
    #[must_use]
    pub const fn with_shutdown_flush_timeout(mut self, timeout: Duration) -> Self {
        self.shutdown_flush_timeout = timeout;
        self
    }

    pub(super) fn validate(&self) -> Result<(), LokiApiError> {
        if self.shutdown_flush_timeout.is_zero() {
            return Err(LokiApiError::configuration(
                "embedded shutdown_flush_timeout must be nonzero",
            ));
        }
        if self.max_ram_bytes == Some(0) || self.max_ssd_bytes == Some(0) {
            return Err(LokiApiError::configuration(
                "embedded RAM and SSD budgets must be nonzero",
            ));
        }
        self.memory_plan()?;
        if let Some(max_bytes) = self.max_ssd_bytes {
            let caches = self
                .local_limits
                .control_cache
                .max_bytes
                .saturating_add(self.local_limits.payload_cache.max_bytes);
            let objects = self
                .local_limits
                .max_object_payload_bytes_per_partition
                .unwrap_or(0)
                .saturating_mul(u64::from(self.store.tenant_partitions).saturating_mul(3));
            let rollup = self
                .local_limits
                .max_lifetime_rollup_series
                .map_or(0, |_| self.local_limits.max_lifetime_rollup_bytes);
            if caches.saturating_add(objects).saturating_add(rollup) > max_bytes {
                return Err(LokiApiError::configuration(
                    "embedded component SSD limits exceed max_ssd_bytes",
                ));
            }
        }
        Ok(())
    }

    fn validate_store_ram_limits(
        &self,
        max_bytes: u64,
    ) -> Result<EmbeddedMemoryPlan, LokiApiError> {
        if self.store.object_store_directory.is_none() && self.store.s3_object_store.is_none() {
            return Err(LokiApiError::configuration(
                "bounded embedded RAM requires a local or S3 immutable object tier",
            ));
        }
        if self.local_limits.correlations != crate::CorrelationConfig::disabled() {
            return Err(LokiApiError::configuration(
                "bounded embedded RAM requires disabled retained correlation navigation",
            ));
        }
        let stripes = u64::from(
            self.store
                .shard_count
                .min(self.store.tenant_partitions)
                .max(1),
        );
        let work = self.local_limits.native_query_work.ok_or_else(|| {
            LokiApiError::configuration("bounded embedded RAM requires native query work ceilings")
        })?;
        let resident = self.local_limits.native_resident.ok_or_else(|| {
            LokiApiError::configuration("bounded embedded RAM requires native resident ceilings")
        })?;
        resident
            .validate()
            .map_err(|error| LokiApiError::configuration(error.to_string()))?;
        let trace_parts = u16::try_from(self.store.tenant_partitions).unwrap_or(u16::MAX);
        let owners = u64::from(self.store.shard_count.max(1));
        let resident_ceiling = crate::NativeResidentLimits::for_ram_budget(
            max_bytes,
            owners,
            trace_parts,
            trace_parts,
        );
        let actual = resident.append_work;
        let maximum = resident_ceiling.append_work;
        if resident.max_payload_bytes_per_partition
            > resident_ceiling.max_payload_bytes_per_partition
            || self.object_tier.max_group_payload_bytes < resident.max_payload_bytes_per_partition
            || actual.max_encoded_block_bytes > maximum.max_encoded_block_bytes
            || actual.max_decoded_sidecar_bytes > maximum.max_decoded_sidecar_bytes
            || actual.max_decoded_records > maximum.max_decoded_records
            || actual.max_winner_records > maximum.max_winner_records
            || actual.max_winner_bytes > maximum.max_winner_bytes
            || actual.max_winner_bytes
                > self
                    .local_limits
                    .signals
                    .traces
                    .head_memory_bytes_per_stripe
                    .min(
                        self.local_limits
                            .signals
                            .metrics
                            .head_memory_bytes_per_stripe,
                    )
        {
            return Err(LokiApiError::configuration(
                "native resident ceilings exceed the RAM policy",
            ));
        }
        work.validate()
            .map_err(|error| LokiApiError::configuration(error.to_string()))?;
        let ceiling = crate::NativeQueryWorkLimits::for_fragment(
            self.query_fragment(max_bytes),
            u64::from(self.store.shard_count.max(1)),
        );
        if work.max_encoded_block_bytes > ceiling.max_encoded_block_bytes
            || work.max_decoded_sidecar_bytes > ceiling.max_decoded_sidecar_bytes
            || work.max_decoded_records > ceiling.max_decoded_records
            || work.max_winner_records > ceiling.max_winner_records
            || work.max_winner_bytes > ceiling.max_winner_bytes
            || work.max_control_object_bytes > ceiling.max_control_object_bytes
            || self.local_limits.payload_cache.chunk_bytes
                > u64::try_from(work.max_encoded_block_bytes).unwrap_or(u64::MAX)
            || self.local_limits.control_cache.chunk_bytes
                > u64::try_from(work.max_control_object_bytes).unwrap_or(u64::MAX)
        {
            return Err(LokiApiError::configuration(
                "native query work ceilings exceed the per-stripe RAM policy",
            ));
        }
        let heads = [
            self.local_limits.signals.logs.head_memory_bytes_per_stripe,
            self.local_limits
                .signals
                .traces
                .head_memory_bytes_per_stripe,
            self.local_limits
                .signals
                .metrics
                .head_memory_bytes_per_stripe,
        ]
        .into_iter()
        .map(|bytes| u64::try_from(bytes).unwrap_or(u64::MAX))
        .fold(0_u64, u64::saturating_add)
        .saturating_mul(stripes);
        let caches = self
            .local_limits
            .control_cache
            .memory_bytes
            .saturating_add(self.local_limits.control_cache.parsed_memory_bytes)
            .saturating_add(self.local_limits.payload_cache.memory_bytes)
            .saturating_add(self.local_limits.payload_cache.parsed_memory_bytes);
        let dictionaries = u64::try_from(self.store.stripe.dictionary_cache_bytes)
            .unwrap_or(u64::MAX)
            .saturating_mul(stripes);
        let queues = u64::try_from(self.local_limits.queue_bytes_per_shard)
            .unwrap_or(u64::MAX)
            .saturating_mul(u64::from(self.store.shard_count.max(1)));
        let plan = EmbeddedMemoryPlan {
            catalog: 0,
            publication: 0,
            heads,
            dictionaries,
            caches,
            queues,
            resident: resident.reserved_bytes(trace_parts, trace_parts),
            append_work: resident.materialization_reserve_bytes(owners),
            query_work: self.query_fragment(max_bytes) * 3,
        };
        if plan.charged_bytes() > max_bytes {
            return Err(LokiApiError::configuration(
                "embedded component RAM limits exceed max_ram_bytes",
            ));
        }
        Ok(plan)
    }
}
