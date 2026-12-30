use super::*;
use shard_stream_engine::{DurableAppendSinkFactory, PartitionWatermarks};

// The stream opens only the requested shard directories and creates any
// missing ones. Check the existing layout under the directory lease first,
// before either a smaller mask can hide a shard or a larger one can add it.
fn check_writer_shards(config: &DurableTelemetryConfig) -> Result<(), LokiApiError> {
    let stream = config.data_directory.join("stream");
    let shards = stream.join("shards");
    let io = |error: std::io::Error| LokiApiError::internal(error.to_string());
    if !shards.try_exists().map_err(io)?
        && !stream.join("coordinator.ssj").try_exists().map_err(io)?
    {
        return Ok(());
    }
    let mut expected = (0..config.shard_count)
        .map(|id| std::ffi::OsString::from(format!("shard-{}", ShardId::new(id))))
        .collect::<BTreeSet<_>>();
    for entry in std::fs::read_dir(shards).map_err(io)? {
        let entry = entry.map_err(io)?;
        if !entry.file_type().map_err(io)?.is_dir() || !expected.remove(&entry.file_name()) {
            return Err(LokiApiError::configuration(
                "unexpected stream layout, reopen with the original writer shard count",
            ));
        }
    }
    if !expected.is_empty() {
        return Err(LokiApiError::configuration(
            "missing writer shards, reopen with the original layout",
        ));
    }
    Ok(())
}

#[derive(Debug, PartialEq, Eq)]
enum SourcePosition {
    Aligned,
    Replay,
    Detached,
}

// One placement can contain many records. The standalone sequencer reserves
// one batch ID per placement, so both cursors must agree independently.
fn source_position(
    checkpoint: DurableSinkCheckpoint,
    watermarks: PartitionWatermarks,
    next_batch: u128,
) -> SourcePosition {
    let end = watermarks.allocated_end;
    let offset = checkpoint.next_offset;
    let placement = u128::from(checkpoint.next_placement_sequence.get());
    if end != watermarks.contiguous_log_end
        || end != watermarks.last_stable_offset
        || offset < watermarks.log_start
        || offset > end
        || placement > next_batch
    {
        return SourcePosition::Detached;
    }
    match (end.get() - offset.get(), next_batch - placement) {
        (0, 0) => SourcePosition::Aligned,
        (rows, batches) if batches > 0 && batches <= u128::from(rows) => SourcePosition::Replay,
        _ => SourcePosition::Detached,
    }
}

fn resume_local_source(
    engine: &StreamEngine,
    factory: &TelemetrySinkFactory,
    partition_count: u32,
) -> Result<bool, LokiApiError> {
    let position = |checkpoint: DurableSinkCheckpoint| {
        let tp = checkpoint.topic_partition;
        Ok::<_, LokiApiError>(source_position(
            checkpoint,
            engine.watermarks(tp).map_err(engine_error)?,
            engine.replica_next_batch(tp).map_err(engine_error)?.get(),
        ))
    };
    let recovered = engine.recovered_partition_sources();
    let mut aligned = 0;
    // A cold reader may have no recovered WAL partitions at all. Inspect the
    // already loaded sink checkpoints before replaying any local partition.
    for tp in configured_partitions(partition_count) {
        let Some(checkpoint) = factory.load_checkpoint(tp).map_err(engine_error)? else {
            continue;
        };
        let has_source = recovered.binary_search(&tp).is_ok();
        match position(checkpoint)? {
            SourcePosition::Aligned => aligned += usize::from(has_source),
            SourcePosition::Replay if has_source => {}
            _ => return Ok(false),
        }
    }
    // Blocking replay validates the first retained batch and applies the tail.
    // A source with no previous checkpoint must also be caught up before use.
    engine
        .resume_durable_sink(recovered)
        .map_err(engine_error)?;
    // A fully drained restart has no replay work. Avoid a second coordinator
    // round trip per recovered partition when all cursors already matched.
    if aligned == recovered.len() {
        return Ok(true);
    }
    for &tp in recovered {
        let checkpoint = factory
            .load_checkpoint(tp)
            .map_err(engine_error)?
            .unwrap_or_else(|| DurableSinkCheckpoint::initial(tp));
        if position(checkpoint)? != SourcePosition::Aligned {
            return Ok(false);
        }
    }
    Ok(true)
}

impl DurableTelemetryStore {
    /// True when the local source cannot safely continue the recovered catalog.
    /// Host-attached engines have their own admission policy.
    #[must_use]
    pub const fn is_read_only(&self) -> bool {
        self.detached_source
    }

    pub(crate) fn require_writable_source(&self) -> Result<(), LokiApiError> {
        if self.detached_source {
            return Err(LokiApiError::configuration(
                "telemetry archive is read-only: restore the matching local source directory and reopen, or use a new empty archive",
            ));
        }
        Ok(())
    }

    /// Returns background S3 publisher usage, or None for a local-only store.
    #[must_use]
    pub fn publication_stats(&self) -> Option<crate::PublicationStats> {
        self.service.publication_stats()
    }

    /// Returns the maximum encoded STEL envelope accepted by this store.
    ///
    /// Each envelope must fit the engine's append ceiling. The complete set of
    /// envelopes in one normalized call must also fit the configured signal
    /// ingestion ceiling, measured using exact durable encoding sizes.
    #[must_use]
    pub fn maximum_append_bytes(&self) -> usize {
        self.engine
            .maximum_batch_bytes()
            .min(self.service.maximum_ingest_bytes())
    }

    pub(crate) fn bounded_ingest_bytes(&self) -> Option<usize> {
        self.service
            .bounded_ingest_bytes()
            .map(|_| self.maximum_append_bytes())
    }

    /// Returns the common logical partition count used by this local store.
    #[must_use]
    pub const fn telemetry_partition_count(&self) -> u32 {
        self.tenant_partitions
    }

    /// Runs partition-parallel ingest work on this store's bounded append pool.
    ///
    /// Transport adapters use this for envelope preparation so their Rayon
    /// work follows the same CPU budget as the subsequent durable append.
    pub(crate) fn install_append_parallelism<OP, R>(&self, operation: OP) -> R
    where
        OP: FnOnce() -> R + Send,
        R: Send,
    {
        self.append_submission_pool.install(operation)
    }

    /// Opens or recovers a standalone durable store.
    pub fn open(config: DurableTelemetryConfig) -> Result<Self, LokiApiError> {
        Self::open_with_local_limits(config, DurableTelemetryLimits::default())
    }

    /// Opens a store with explicit bounded local memory and SSD-cache limits.
    pub fn open_with_local_limits(
        config: DurableTelemetryConfig,
        limits: DurableTelemetryLimits,
    ) -> Result<Self, LokiApiError> {
        Self::open_with_object_tier_config_and_local_limits(
            config,
            ObjectTierConfig::default(),
            limits,
        )
    }

    /// Opens a store with explicit object publication and reader-lease bounds.
    pub fn open_with_object_tier_config(
        config: DurableTelemetryConfig,
        object_tier_config: ObjectTierConfig,
    ) -> Result<Self, LokiApiError> {
        Self::open_with_object_tier_config_and_local_limits(
            config,
            object_tier_config,
            DurableTelemetryLimits::default(),
        )
    }

    /// Opens a store with explicit object-tier policy and bounded local limits.
    pub fn open_with_object_tier_config_and_local_limits(
        config: DurableTelemetryConfig,
        object_tier_config: ObjectTierConfig,
        limits: DurableTelemetryLimits,
    ) -> Result<Self, LokiApiError> {
        Self::open_with_storage_limits(config, object_tier_config, limits, None)
    }

    /// Opens a store with local resource limits and an optional S3 publication reserve.
    pub fn open_with_storage_limits(
        config: DurableTelemetryConfig,
        object_tier_config: ObjectTierConfig,
        limits: DurableTelemetryLimits,
        s3_publication_limits: Option<crate::S3ObjectStorePublicationLimits>,
    ) -> Result<Self, LokiApiError> {
        Self::open_configured(
            config,
            object_tier_config,
            limits,
            s3_publication_limits,
            None,
            StoreStartup::STANDALONE,
        )
    }

    /// Opens an immutable tier with an aggregate catalog startup allowance.
    ///
    /// The allowance covers retained catalog allocations and the serialized
    /// and decoded working set used during catalog and metric recovery.
    pub fn open_with_catalog_recovery_limit(
        config: DurableTelemetryConfig,
        object_tier_config: ObjectTierConfig,
        limits: DurableTelemetryLimits,
        s3_publication_limits: Option<crate::S3ObjectStorePublicationLimits>,
        catalog_recovery_bytes: usize,
    ) -> Result<Self, LokiApiError> {
        Self::open_configured(
            config,
            object_tier_config,
            limits,
            s3_publication_limits,
            Some(catalog_recovery_bytes),
            StoreStartup::STANDALONE,
        )
    }

    pub(crate) fn open_configured(
        config: DurableTelemetryConfig,
        object_tier_config: ObjectTierConfig,
        limits: DurableTelemetryLimits,
        s3_publication_limits: Option<crate::S3ObjectStorePublicationLimits>,
        catalog_recovery_bytes: Option<usize>,
        startup: StoreStartup,
    ) -> Result<Self, LokiApiError> {
        config.validate()?;
        if catalog_recovery_bytes == Some(0)
            || (catalog_recovery_bytes.is_some()
                && config.object_store_directory.is_none()
                && config.s3_object_store.is_none())
        {
            return Err(LokiApiError::configuration(
                "catalog recovery requires a positive allowance and an immutable object tier",
            ));
        }
        if s3_publication_limits.is_some() && config.s3_object_store.is_none() {
            return Err(LokiApiError::configuration(
                "an S3 publication reserve requires an S3 object tier",
            ));
        }
        if limits.append_submission_threads == Some(0)
            || limits
                .append_submission_threads
                .is_some_and(|threads| threads > MAX_APPEND_SUBMISSION_THREADS)
            || limits.durable_sink_threads == Some(0)
            || limits
                .durable_sink_threads
                .is_some_and(|threads| threads > MAX_DURABLE_SINK_THREADS)
            || limits.object_store_threads == Some(0)
            || limits
                .object_store_threads
                .is_some_and(|threads| threads > 64)
            || limits.queue_slots_per_shard == 0
            || limits.queue_bytes_per_shard == 0
            || limits.target_pack_bytes == 0
            || limits.max_batch_bytes == 0
            || limits.max_fetch_bytes == 0
        {
            return Err(LokiApiError::configuration(
                "append worker count must be 1..=64, durable sink worker count must be 1..=256, S3 worker count must be 1..=64, and queue, pack, batch, and fetch limits must be nonzero",
            ));
        }
        let max_fetch_bytes = u32::try_from(limits.max_fetch_bytes).map_err(|_| {
            LokiApiError::configuration("max_fetch_bytes must fit the v1 u32 fetch limit")
        })?;
        let append_submission_pool =
            build_append_submission_pool(config.shard_count, limits.append_submission_threads)?;
        if let Some(plan) = &startup.writer {
            // Bind only this private pool. Neither the opening thread nor the
            // global Rayon pool should inherit an owner's restricted mask.
            for result in append_submission_pool.broadcast(|ctx| plan.bind(ctx.index())) {
                result.map_err(LokiApiError::configuration)?;
            }
        }
        object_tier_config
            .validate()
            .map_err(|error| LokiApiError::configuration(error.to_string()))?;
        let logical_partitions =
            NonZeroU16::new(u16::try_from(config.tenant_partitions).map_err(|_| {
                LokiApiError::configuration("tenant_partitions must fit the v1 u16 routing space")
            })?)
            .expect("configuration validation rejects zero partitions");
        let telemetry_router = crate::TelemetryRouter::new(logical_partitions);
        let physical_stripes = NonZeroU16::new(
            u16::try_from(config.shard_count.min(config.tenant_partitions)).map_err(|_| {
                LokiApiError::configuration("shard_count must fit the v1 u16 routing space")
            })?,
        )
        .expect("configuration validation rejects zero shards");
        if limits.max_lifetime_rollup_series == Some(0)
            || (limits.max_lifetime_rollup_series.is_some()
                && limits.max_lifetime_rollup_bytes == 0)
        {
            return Err(LokiApiError::configuration(
                "lifetime metric rollup series and byte limits must be nonzero when enabled",
            ));
        }
        let max_lifetime_rollup_series = limits.max_lifetime_rollup_series;
        if limits
            .max_object_payload_bytes_per_partition
            .is_some_and(|bytes| bytes == 0)
        {
            return Err(LokiApiError::configuration(
                "object payload bytes per partition must be nonzero when configured",
            ));
        }
        let max_object_payload_bytes_per_partition = limits.max_object_payload_bytes_per_partition;
        let mut signals = limits.signals;
        for signal in [&mut signals.logs, &mut signals.traces, &mut signals.metrics] {
            signal.logical_partitions = logical_partitions;
            signal.physical_stripes = physical_stripes;
            signal.retention = config.retention.or(signal.retention);
        }
        let signal_retention = [
            signals.logs.retention,
            signals.traces.retention,
            signals.metrics.retention,
        ];
        if signal_retention
            .iter()
            .any(|retention| retention.is_some_and(|window| window.is_zero()))
        {
            return Err(LokiApiError::configuration(
                "signal retention must be nonzero",
            ));
        }
        if signal_retention.iter().any(Option::is_some)
            && !config.recovery_journal
            && config.object_store_directory.is_none()
            && config.s3_object_store.is_none()
        {
            return Err(LokiApiError::configuration(
                "signal retention requires a recovery journal or immutable object tier",
            ));
        }
        let data_directory_lease = Arc::new(DataDirectoryLease::acquire(&config.data_directory)?);
        if startup.writer.is_some() {
            check_writer_shards(&config)?;
        }
        let lifetime_rollups = max_lifetime_rollup_series
            .map(|max_series| {
                MetricRollupCatalog::open(
                    config
                        .data_directory
                        .join("lifetime-metric-rollups-v1.msgpack"),
                    max_series,
                    limits.max_lifetime_rollup_bytes,
                )
                .map(Mutex::new)
            })
            .transpose()
            .map_err(|error| LokiApiError::internal(error.to_string()))?;
        let deletes = DeleteCatalog::open(config.data_directory.join("delete-catalog-v1.json"))?;
        let append_receipts = AppendReceiptCatalog::open(&config.data_directory)?;
        let engine_config = EngineConfig {
            data_dir: config.data_directory.join("stream"),
            // ShardTelemetry's compressed tier is authoritative after its
            // checkpoint publishes. Keeping shard-stream's raw object archive
            // as well would permanently duplicate every source byte.
            object_store_dir: None,
            shard_count: config.shard_count,
            virtual_lane_count: config.shard_count,
            replication_factor: 1,
            min_in_sync_replicas: 1,
            queue_slots_per_shard: limits.queue_slots_per_shard,
            queue_bytes_per_shard: limits.queue_bytes_per_shard,
            target_pack_bytes: limits.target_pack_bytes,
            max_pack_age: Duration::from_secs(1),
            max_batch_bytes: limits.max_batch_bytes,
            max_fetch_bytes: limits.max_fetch_bytes,
            append_linger: config.append_linger,
        };
        let archive_object_tier = config.s3_object_store.is_some();
        let mut background = None;
        let object_store = match (
            config.object_store_directory.as_ref(),
            config.s3_object_store.clone(),
        ) {
            (Some(directory), None) => Some(SharedTelemetryObjectStore::from(
                LocalObjectStore::open(directory)
                    .map_err(|error| LokiApiError::internal(error.to_string()))?,
            )),
            (None, Some(s3)) => {
                let publication = s3_publication_limits.unwrap_or_else(|| {
                    let workers = (config.shard_count as usize).clamp(1, 4);
                    crate::S3ObjectStorePublicationLimits {
                        max_upload_bytes: workers * 64 * 1024 * 1024,
                        max_concurrent_uploads: workers,
                    }
                });
                let workers = publication
                    .max_concurrent_uploads
                    .min(16)
                    .min(
                        publication.max_upload_bytes
                            / crate::S3ObjectStorePublicationLimits::MIN_UPLOAD_BYTES,
                    )
                    .min((config.tenant_partitions as usize).saturating_mul(3));
                let transfers = publication.max_upload_bytes / 2;
                // Keep the writer profile and existing sources on exact keys.
                // The directory lease is already held. A missing WAL directory
                // alone is insufficient: startup also needs a selected nonzero
                // remote checkpoint before it can prove this is a cold reader.
                let fresh_catalog = startup.warm_on_publish
                    && catalog_recovery_bytes.is_some()
                    && (S3ObjectStore::MIN_DISCOVERY_PARTITIONS..=u128::BITS)
                        .contains(&config.tenant_partitions)
                    && matches!(engine_config.data_dir.try_exists(), Ok(false));
                let mut store = S3ObjectStore::open_configured(
                    s3,
                    limits.object_store_threads,
                    None,
                    Some(publication),
                    if fresh_catalog {
                        startup.discovery
                    } else {
                        crate::s3_object_store::CatalogDiscovery::Exact
                    },
                )
                .map_err(|error| LokiApiError::internal(error.to_string()))?;
                store
                    .restrict_transfers(workers, transfers)
                    .map_err(|error| LokiApiError::internal(error.to_string()))?;
                background = Some((workers, publication.max_upload_bytes - transfers));
                Some(SharedTelemetryObjectStore::for_s3(store))
            }
            (None, None) => None,
            (Some(_), Some(_)) => unreachable!("configuration validation rejects two backends"),
        };
        let object_tier_enabled = object_store.is_some();
        let sink_object_tier = object_store
            .map(|store| {
                Ok::<_, crate::TelemetryError>(SinkObjectTierConfig {
                    store,
                    spool_directory: config.data_directory.join("tier-spool"),
                    control_cache_directory: config.data_directory.join("tier-control-cache"),
                    payload_cache_directory: config.data_directory.join("tier-payload-cache"),
                    partitions: object_tier_partitions(config.tenant_partitions),
                    tier: object_tier_config,
                    control_cache: limits.control_cache,
                    payload_cache: limits.payload_cache,
                    warm_local_cache_on_publish: archive_object_tier && startup.warm_on_publish,
                })
            })
            .transpose()
            .map_err(|error| LokiApiError::internal(error.to_string()))?;
        let mut sink_config = OtlpSinkConfig {
            stripe: config.stripe,
            signals,
            correlations: limits.correlations,
            native_query_work: limits.native_query_work,
            native_resident: limits.native_resident,
            state_directory: config
                .recovery_journal
                .then(|| config.data_directory.join("index-journal")),
            max_journal_bytes: limits.max_index_journal_bytes,
            journal_sync_each_append: signal_retention.iter().any(Option::is_some),
            object_tier: sink_object_tier,
            ..OtlpSinkConfig::default()
        };
        if limits.native_query_work.is_some() {
            sink_config.queue_slots = limits.queue_slots_per_shard;
        }
        let factory = match catalog_recovery_bytes {
            Some(max_bytes) => TelemetrySinkFactory::new_with_catalog_recovery_limit(
                engine_config.shard_ids(),
                sink_config,
                max_bytes,
                limits.max_batch_bytes,
            ),
            None => TelemetrySinkFactory::new(engine_config.shard_ids(), sink_config),
        }
        .map(|mut factory| {
            factory.writer = startup.writer.clone();
            factory
        })
        .and_then(|factory| match background {
            None => Ok(factory),
            Some((workers, budget)) => factory.with_background_publication(
                workers,
                budget,
                object_tier_config
                    .max_group_payload_bytes
                    .max(budget as u64),
                Some(Arc::clone(&data_directory_lease)),
            ),
        })
        .map(Arc::new)
        .map_err(|error| LokiApiError::internal(error.to_string()))?;
        let service = factory.service();
        let sink_options = DurableSinkOptions {
            worker_count: durable_sink_worker_count(
                config.shard_count,
                limits.durable_sink_threads,
            ),
            recovery_timeout: config.indexed_ack_timeout,
            ..DurableSinkOptions::default()
        };
        let engine = Arc::new(
            StreamEngine::open_with_all_components_and_durable_sink(
                engine_config,
                None,
                None,
                None,
                Some(DurableSinkConfig::new(factory.clone()).with_options(sink_options)),
            )
            .map_err(engine_error)?,
        );
        let mut source_affine_topics = BTreeSet::new();
        if startup.writer.is_some() {
            for topic in [
                LOKI_TOPIC_ID,
                crate::TRACES_TOPIC_ID,
                crate::METRICS_TOPIC_ID,
            ] {
                let recovered = engine.topic_partitions(topic);
                if !recovered.is_empty()
                    && (recovered.len() != config.tenant_partitions as usize
                        || recovered
                            .iter()
                            .any(|id| id.get() >= config.tenant_partitions))
                {
                    return Err(LokiApiError::configuration(
                        "writer partition count differs from the recovered stream",
                    ));
                }
            }
        }
        for topic_id in [
            LOKI_TOPIC_ID,
            crate::TRACES_TOPIC_ID,
            crate::METRICS_TOPIC_ID,
        ] {
            match engine.create_partition_affine_topic(TopicConfig {
                topic_id,
                partitions: config.tenant_partitions,
                shards: None,
            }) {
                Ok(()) => {
                    source_affine_topics.insert(topic_id);
                }
                // A legacy or reconfigured topic may span multiple owners.
                // One owner's selected checkpoint cannot cover its raw prefix.
                Err(EngineError::TopicAlreadyExists(_)) => {}
                Err(error) => return Err(engine_error(error)),
            }
        }
        let shard_count = std::num::NonZeroU32::new(config.shard_count)
            .ok_or_else(|| LokiApiError::internal("standalone shard count must be nonzero"))?;
        service
            .certify_checkpoint_affinity(shard_count, source_affine_topics.clone())
            .map_err(|error| LokiApiError::internal(error.to_string()))?;
        // Recovering a duplicate-only tail can fill the index journal. Its
        // checkpoint-only publication requires the source ownership proof above.
        let detached_source = !resume_local_source(&engine, &factory, config.tenant_partitions)?;
        let store = Self {
            refresh: Mutex::default(),
            detached_source,
            tenant_partitions: config.tenant_partitions,
            state: Arc::new(StoreState {
                _data_directory_lease: data_directory_lease,
                engine: engine.into(),
                service,
                append_durability: Durability::Leader,
                append_gate: None,
                physical_shard_count: Some(config.shard_count),
                scan_readers: loki::ScanReaders::new(
                    config.shard_count,
                    limits.object_store_threads,
                    limits.native_query_work,
                ),
                telemetry_router,
                ingest_stripes_per_tenant: config.shard_count.min(config.tenant_partitions),
                indexed_ack_timeout: config.indexed_ack_timeout,
                max_fetch_bytes,
                append_submission_pool,
                next_request_id: AtomicU64::new(1),
                append_receipts,
                lifetime_rollups,
                remote_write_append: new_remote_write_locks(),
                deletes,
                retention: signal_retention[0],
                signal_retention,
                retention_runs: AtomicU64::new(0),
                retention_advanced_offsets: AtomicU64::new(0),
                retention_failures: AtomicU64::new(0),
                object_tier_enabled,
                archive_object_tier,
                max_object_payload_bytes_per_partition,
                source_affine_topics,
                source_reclaimed_offsets: AtomicU64::new(0),
                source_reclaim_deferrals: AtomicU64::new(0),
                retired_object_groups: AtomicU64::new(0),
                retired_object_payload_bytes: AtomicU64::new(0),
                retired_object_keys: AtomicU64::new(0),
            }),
        };
        store.load_materialized_views()?;
        if startup.start_refresh {
            store.resume_refreshes()?;
        }
        Ok(store)
    }

    /// Attaches ShardTelemetry's Loki/query surface to a stream engine opened by an
    /// external HA host.
    ///
    /// The host must install the matching [`TelemetrySinkFactory`] as the
    /// engine's durable sink before recovery. This constructor never opens a
    /// second WAL and never changes the host's replication or fencing policy.
    pub fn attach(
        data_directory: PathBuf,
        engine: Arc<StreamEngine>,
        service: TelemetryService,
        tenant_partitions: u32,
        ingest_stripes_per_tenant: u32,
        indexed_ack_timeout: Duration,
        retention: Option<Duration>,
    ) -> Result<Self, LokiApiError> {
        Self::attach_with_durability(TelemetryHostAttachment {
            data_directory,
            engine,
            service,
            tenant_partitions,
            ingest_stripes_per_tenant,
            indexed_ack_timeout,
            retention,
            append_durability: TelemetryAppendDurability::Leader,
            append_gate: None,
        })
    }

    /// Attaches ShardTelemetry to an externally owned stream engine with the
    /// acknowledgement durability selected by that host.
    ///
    /// HA hosts must use [`TelemetryAppendDurability::Quorum`] and configure
    /// the supplied engine with their replicated transport, assignment
    /// provider, and write fence before calling this method. The store owns no
    /// WAL in this mode; it only creates the signal topics and query state on
    /// the supplied engine.
    pub fn attach_with_durability(
        attachment: TelemetryHostAttachment,
    ) -> Result<Self, LokiApiError> {
        Self::attach_with_engine_handle(attachment.into())
    }

    /// Attaches the query and ingestion store to the host's complete engine owner.
    ///
    /// This uses the same validation, topic creation and durability behavior as
    /// [`Self::attach_with_durability`]. It retains the supplied recovery wrapper
    /// for every store operation; it never extracts or opens another engine.
    /// The caller still owns startup deadlines, readiness and write permission.
    pub fn attach_with_engine_handle(
        attachment: TelemetryEngineAttachment,
    ) -> Result<Self, LokiApiError> {
        let TelemetryEngineAttachment {
            data_directory,
            engine,
            service,
            tenant_partitions,
            ingest_stripes_per_tenant,
            indexed_ack_timeout,
            retention,
            append_durability,
            append_gate,
        } = attachment;
        if tenant_partitions == 0 || ingest_stripes_per_tenant == 0 {
            return Err(LokiApiError::configuration(
                "tenant and ingest stripe counts must be nonzero",
            ));
        }
        if ingest_stripes_per_tenant > tenant_partitions {
            return Err(LokiApiError::configuration(
                "ingest stripe count cannot exceed tenant partitions",
            ));
        }
        if indexed_ack_timeout.is_zero() {
            return Err(LokiApiError::configuration(
                "indexed_ack_timeout must be nonzero",
            ));
        }
        if retention.is_some_and(|retention| retention.is_zero()) {
            return Err(LokiApiError::configuration(
                "retention must be nonzero when configured",
            ));
        }
        let logical_partitions =
            NonZeroU16::new(u16::try_from(tenant_partitions).map_err(|_| {
                LokiApiError::configuration("tenant_partitions must fit the v1 u16 routing space")
            })?)
            .ok_or_else(|| LokiApiError::configuration("tenant_partitions must be nonzero"))?;
        let append_submission_pool = build_append_submission_pool(ingest_stripes_per_tenant, None)?;
        let data_directory_lease = Arc::new(DataDirectoryLease::acquire(&data_directory)?);
        let deletes = DeleteCatalog::open(data_directory.join("delete-catalog-v1.json"))?;
        let append_receipts = AppendReceiptCatalog::open(&data_directory)?;
        for topic_id in [
            LOKI_TOPIC_ID,
            crate::TRACES_TOPIC_ID,
            crate::METRICS_TOPIC_ID,
        ] {
            match engine.create_topic(TopicConfig {
                topic_id,
                partitions: tenant_partitions,
                shards: None,
            }) {
                Ok(()) | Err(EngineError::TopicAlreadyExists(_)) => {}
                Err(error) => return Err(engine_error(error)),
            }
        }
        let object_tier_enabled = service.object_store_stats().is_some();
        Ok(Self {
            refresh: Mutex::default(),
            detached_source: false,
            tenant_partitions,
            state: Arc::new(StoreState {
                _data_directory_lease: data_directory_lease,
                engine,
                service,
                append_durability: append_durability.into(),
                append_gate,
                physical_shard_count: None,
                scan_readers: None,
                telemetry_router: crate::TelemetryRouter::new(logical_partitions),
                ingest_stripes_per_tenant,
                indexed_ack_timeout,
                max_fetch_bytes: 16 * 1024 * 1024,
                append_submission_pool,
                next_request_id: AtomicU64::new(1),
                append_receipts,
                lifetime_rollups: None,
                remote_write_append: new_remote_write_locks(),
                deletes,
                retention,
                signal_retention: [retention; 3],
                retention_runs: AtomicU64::new(0),
                retention_advanced_offsets: AtomicU64::new(0),
                retention_failures: AtomicU64::new(0),
                object_tier_enabled,
                archive_object_tier: false,
                max_object_payload_bytes_per_partition: None,
                source_affine_topics: BTreeSet::new(),
                source_reclaimed_offsets: AtomicU64::new(0),
                source_reclaim_deferrals: AtomicU64::new(0),
                retired_object_groups: AtomicU64::new(0),
                retired_object_payload_bytes: AtomicU64::new(0),
                retired_object_keys: AtomicU64::new(0),
            }),
        })
    }

    /// Atomically replaces one tenant's local delete view from replicated HA
    /// control state.
    ///
    /// The caller must supply only records which have already reached its
    /// cluster finality boundary. Query filtering observes the replacement
    /// only after the local catalog is durably synchronized.
    pub fn synchronize_delete_requests(
        &self,
        tenant: &str,
        requests: Vec<DeleteRequest>,
    ) -> Result<(), LokiApiError> {
        self.require_writable_source()?;
        self.deletes.replace_tenant(tenant, requests)
    }

    pub(super) fn tenant_partition_base(&self, tenant: &str) -> u32 {
        let hash = tenant
            .bytes()
            .fold(0xcbf2_9ce4_8422_2325_u64, |hash, byte| {
                (hash ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01b3)
            });
        let groups = self.tenant_partitions / self.ingest_stripes_per_tenant;
        ((hash % u64::from(groups.max(1))) as u32) * self.ingest_stripes_per_tenant
    }

    pub(super) fn write_partition(&self, tenant: &str, request_id: u64) -> TopicPartition {
        let partition = self.tenant_partition_base(tenant)
            + (request_id % u64::from(self.ingest_stripes_per_tenant)) as u32;
        TopicPartition::new(
            LOKI_TOPIC_ID,
            LogicalPartitionId::new(partition % self.tenant_partitions),
        )
    }

    pub(super) fn tenant_partitions(
        &self,
        tenant: &str,
    ) -> Result<Vec<TopicPartition>, LokiApiError> {
        self.log_partitions_in(tenant, None, None)
    }

    pub(super) fn log_partitions_in(
        &self,
        tenant: &str,
        start: Option<u64>,
        end: Option<u64>,
    ) -> Result<Vec<TopicPartition>, LokiApiError> {
        let Some(range) = crate::TierQueryRange::log_window(start, end) else {
            return Ok(Vec::new());
        };
        self.service
            .active_log_partitions(Arc::from(tenant), range)
            .map_err(|error| LokiApiError::internal(error.to_string()))
    }

    pub(super) fn retention_cutoff(&self) -> Option<u64> {
        self.signal_retention_cutoff(crate::TelemetrySignal::Logs)
    }

    pub(super) fn signal_retention_cutoff(&self, signal: crate::TelemetrySignal) -> Option<u64> {
        let index = match signal {
            crate::TelemetrySignal::Logs => 0,
            crate::TelemetrySignal::Traces => 1,
            crate::TelemetrySignal::Metrics => 2,
        };
        let retention = self.signal_retention[index]?;
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let cutoff = now.saturating_sub(retention.as_nanos());
        Some(u64::try_from(cutoff).unwrap_or(u64::MAX))
    }

    pub(super) fn retained_query_start(&self, requested: Option<u64>) -> Option<u64> {
        match (requested, self.retention_cutoff()) {
            (Some(requested), Some(cutoff)) => Some(requested.max(cutoff)),
            (None, Some(cutoff)) => Some(cutoff),
            (requested, None) => requested,
        }
    }

    /// Bind log retention before analytical selectors choose an optimized owner path.
    /// Other relations apply retention to their parent span or metric query so
    /// residual child timestamp filters keep their original meaning.
    pub(super) fn retained_analytics_request(
        &self,
        request: &AnalyticsScanRequest,
    ) -> AnalyticsScanRequest {
        let mut retained = request.clone();
        if request.relation == AnalyticsRelation::Logs
            && let Some(cutoff) = self.signal_retention_cutoff(crate::TelemetrySignal::Logs)
        {
            retained.start_timestamp_unix_nanos = Some(
                retained
                    .start_timestamp_unix_nanos
                    .map_or(cutoff, |start| start.max(cutoff)),
            );
        }
        retained
    }

    pub(super) fn standalone_owner_shard(&self, partition: TopicPartition) -> Option<ShardId> {
        self.physical_shard_count
            .map(|shard_count| ShardId::new(partition.partition_id.get() % shard_count))
    }

    pub(super) fn trace_query_owner_shard(&self, query: &crate::TraceQuery) -> Option<ShardId> {
        let partition = query.partition.or_else(|| {
            query
                .trace_id
                .map(|trace_id| self.telemetry_router.trace(&query.tenant, trace_id))
        })?;
        self.standalone_owner_shard(partition)
    }

    pub(super) fn metric_query_owner_shard(&self, query: &crate::MetricQuery) -> Option<ShardId> {
        let partition = query.partition.or_else(|| {
            query
                .series
                .map(|series| self.telemetry_router.metric(&query.tenant, series))
        })?;
        self.standalone_owner_shard(partition)
    }
}

#[test]
fn source_position_requires_both_cursors_and_a_complete_local_prefix() {
    use SourcePosition::{Aligned, Detached, Replay};

    let checkpoint = DurableSinkCheckpoint {
        topic_partition: TopicPartition::new(LOKI_TOPIC_ID, LogicalPartitionId::new(0)),
        next_placement_sequence: PlacementSequence::new(2),
        next_offset: LogicalOffset::new(9),
    };
    let at = |end| PartitionWatermarks {
        log_start: LogicalOffset::new(0),
        allocated_end: LogicalOffset::new(end),
        contiguous_log_end: LogicalOffset::new(end),
        replicated_high_watermark: LogicalOffset::new(end),
        last_stable_offset: LogicalOffset::new(end),
    };
    assert_eq!(source_position(checkpoint, at(9), 2), Aligned);
    assert_eq!(source_position(checkpoint, at(9), 1), Detached);
    assert_eq!(source_position(checkpoint, at(9), 3), Detached);
    assert_eq!(source_position(checkpoint, at(8), 2), Detached);
    assert_eq!(source_position(checkpoint, at(10), 2), Detached);
    assert_eq!(source_position(checkpoint, at(10), 4), Detached);
    assert_eq!(source_position(checkpoint, at(12), 3), Replay);
    let mut unstable = at(12);
    unstable.last_stable_offset = LogicalOffset::new(9);
    assert_eq!(source_position(checkpoint, unstable, 3), Detached);
    let mut truncated = at(12);
    truncated.log_start = LogicalOffset::new(10);
    assert_eq!(source_position(checkpoint, truncated, 3), Detached);
}
