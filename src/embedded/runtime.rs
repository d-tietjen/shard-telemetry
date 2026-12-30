use super::*;
use crate::s3_object_store::CatalogDiscovery;

mod batch;
pub use batch::EmbeddedWriterBatch;
mod materialized;
mod projections;

#[cfg(test)]
mod tests;

impl EmbeddedTelemetryRuntime {
    /// True when the recovered archive can be queried but its matching local
    /// source must be restored before ingestion. Independent of memory profile.
    #[must_use]
    pub fn is_read_only(&self) -> bool {
        self.store.is_read_only()
    }

    pub(crate) fn require_writable_source(&self) -> Result<(), LokiApiError> {
        self.store.require_writable_source()
    }

    /// Returns S3 queue occupancy and high-water marks across every shard.
    #[must_use]
    pub fn publication_stats(&self) -> Option<crate::PublicationStats> {
        self.store.publication_stats()
    }

    /// Returns the common logical signal partition count used for local routing.
    #[must_use]
    pub fn telemetry_partition_count(&self) -> u32 {
        self.store.telemetry_partition_count()
    }

    /// Returns the largest encoded durable envelope accepted by local ingestion.
    #[must_use]
    pub fn maximum_append_bytes(&self) -> usize {
        self.store.maximum_append_bytes()
    }

    /// Opens and recovers the local durable store. The data directory remains
    /// exclusively owned until this runtime and all store clones are dropped.
    pub fn open(config: EmbeddedTelemetryConfig) -> Result<Self, LokiApiError> {
        Self::open_inner(config, CatalogDiscovery::DefaultEndpoint, None)
    }

    /// Opens a runtime whose S3 endpoint guarantees strongly consistent listings.
    ///
    /// Use this only when the endpoint makes every completed publication visible
    /// to subsequent list requests. A stale listing can hide committed data.
    /// The ordinary [open](Self::open) uses exact probes for custom endpoints.
    /// Writers and existing local streams keep their normal recovery path.
    pub fn open_with_consistent_s3_listing(
        config: EmbeddedTelemetryConfig,
    ) -> Result<Self, LokiApiError> {
        Self::open_inner(config, CatalogDiscovery::ConsistentListing, None)
    }

    /// Verified writer placement and shared memory budget, when configured.
    #[must_use]
    pub fn writer_plan(&self) -> Option<&EmbeddedWriterPlan> {
        self.writer.as_deref()
    }

    pub(super) fn open_inner(
        config: EmbeddedTelemetryConfig,
        discovery: CatalogDiscovery,
        writer: Option<Arc<EmbeddedWriterPlan>>,
    ) -> Result<Self, LokiApiError> {
        config.validate()?;
        let s3_publication_limits = config.s3_publication_limits()?;
        let data_directory = config.store.data_directory.clone();
        let max_ssd_bytes = config.max_ssd_bytes;
        let max_lifetime_rollup_bytes = config.local_limits.max_lifetime_rollup_bytes;
        let plan = config.memory_plan()?;
        let catalog = plan.map_or(0, |plan| plan.catalog);
        let repack_limits = plan
            .zip(config.local_limits.native_query_work)
            .map(|(plan, work)| {
                (
                    work,
                    usize_from_u64(plan.append_work),
                    config.object_tier.retirement_grace,
                )
            });
        let store = DurableTelemetryStore::open_configured(
            config.store,
            config.object_tier,
            config.local_limits,
            s3_publication_limits,
            (catalog != 0).then(|| usize_from_u64(catalog)),
            crate::telemetry_store::StoreStartup {
                warm_on_publish: config.memory_profile != EmbeddedMemoryProfile::Writer,
                start_refresh: false,
                discovery,
                writer: writer.clone(),
            },
        )?;
        let runtime = Self {
            store: Arc::new(store),
            writer,
            data_directory,
            max_ssd_bytes,
            max_lifetime_rollup_bytes,
            shutdown_flush_timeout: config.shutdown_flush_timeout,
            last_successful_maintenance_unix_seconds: AtomicU64::new(0),
            maintenance_running: Arc::new(AtomicBool::new(false)),
            repack_limits,
            state: AtomicU8::new(EmbeddedTelemetryState::Recovering as u8),
            lifecycle_gate: Mutex::new(()),
            #[cfg(test)]
            successful_drain_flushes: AtomicU64::new(0),
            ingestion_gate: RwLock::new(()),
        };
        runtime.state.store(
            EmbeddedTelemetryState::AwaitingAttachment as u8,
            Ordering::Release,
        );
        Ok(runtime)
    }

    /// Runs an exporter-attachment operation while the runtime is not yet ready.
    ///
    /// A failed operation leaves the runtime unavailable, so callers cannot
    /// accidentally start a partially attached embedded node.
    pub fn attach<T>(
        &self,
        attach: impl FnOnce() -> Result<T, LokiApiError>,
    ) -> Result<T, LokiApiError> {
        let _transition = self
            .lifecycle_gate
            .lock()
            .map_err(|_| LokiApiError::internal("embedded telemetry lifecycle gate poisoned"))?;
        if self.state() != EmbeddedTelemetryState::AwaitingAttachment {
            return Err(LokiApiError::configuration(
                "embedded telemetry accepts exporter attachment only before readiness",
            ));
        }
        attach()
    }

    /// Marks the recovered, fully attached runtime ready for host traffic.
    pub fn mark_ready(&self) -> Result<(), LokiApiError> {
        let _transition = self
            .lifecycle_gate
            .lock()
            .map_err(|_| LokiApiError::internal("embedded telemetry lifecycle gate poisoned"))?;
        if self.state() == EmbeddedTelemetryState::AwaitingAttachment {
            self.store.resume_refreshes()?;
        }
        self.state
            .compare_exchange(
                EmbeddedTelemetryState::AwaitingAttachment as u8,
                EmbeddedTelemetryState::Ready as u8,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .map_err(|_| {
                LokiApiError::configuration("embedded telemetry is not awaiting attachment")
            })?;
        Ok(())
    }

    /// Returns the current lifecycle state.
    #[must_use]
    pub fn state(&self) -> EmbeddedTelemetryState {
        EmbeddedTelemetryState::from_u8(self.state.load(Ordering::Acquire))
    }

    /// Queries the recovered embedded log index without exposing a writable
    /// store handle that could bypass this runtime's drain gate.
    pub fn query_native(
        &self,
        query: &crate::NativeQuery,
    ) -> Result<Vec<crate::LokiEntry>, LokiApiError> {
        self.store.query_native(query)
    }

    /// Queries one log page within a strict returned-entry byte budget.
    pub fn query_native_page(
        &self,
        query: &crate::NativeLogPageQuery,
    ) -> Result<crate::NativeLogQueryPage, LokiApiError> {
        self.store.query_native_page(query)
    }

    /// Queries the recovered embedded trace index without exposing writable
    /// ingestion APIs outside the lifecycle gate.
    pub fn query_traces(
        &self,
        query: &crate::TraceQuery,
    ) -> Result<Vec<crate::DurableSpan>, LokiApiError> {
        self.store.query_traces(query)
    }

    /// Queries the recovered embedded metric index without exposing writable
    /// ingestion APIs outside the lifecycle gate.
    pub fn query_metrics(
        &self,
        query: &crate::MetricQuery,
    ) -> Result<Vec<DurableMetricPoint>, LokiApiError> {
        self.store.query_metrics(query)
    }

    /// Returns durable lifetime metric outcomes without reading evicted raw
    /// records or contacting the configured object tier.
    pub fn query_lifetime_metric_rollups(
        &self,
        tenant: &str,
        name: Option<&str>,
    ) -> Result<Vec<crate::LifetimeMetricRollup>, LokiApiError> {
        self.store.query_lifetime_metric_rollups(tenant, name)
    }

    /// Returns complete-directory, rollup, backlog, and maintenance health.
    ///
    /// Directory bytes include logical lengths and physical allocation for all
    /// regular files. Directory-entry metadata remains platform-specific; use
    /// [`crate::EmbeddedUsageLedger`] when a hard single-file product-usage
    /// quota is required.
    pub fn storage_health(&self) -> Result<EmbeddedStorageHealth, LokiApiError> {
        let (data_directory_bytes, allocated_data_directory_bytes) =
            directory_file_bytes(&self.data_directory)?;
        let accounted_data_directory_bytes =
            data_directory_bytes.max(allocated_data_directory_bytes);
        let (lifetime_rollup_series, lifetime_rollup_bytes) =
            self.store.lifetime_rollup_storage()?;
        let metrics = self.store.operational_metrics();
        let last_maintenance = self
            .last_successful_maintenance_unix_seconds
            .load(Ordering::Relaxed);
        Ok(EmbeddedStorageHealth {
            state: self.state(),
            data_directory_bytes,
            allocated_data_directory_bytes,
            max_ssd_bytes: self.max_ssd_bytes,
            ssd_headroom_bytes: self
                .max_ssd_bytes
                .map(|maximum| maximum.saturating_sub(accounted_data_directory_bytes)),
            ssd_budget_exceeded: self
                .max_ssd_bytes
                .is_some_and(|maximum| accounted_data_directory_bytes > maximum),
            lifetime_rollup_bytes,
            max_lifetime_rollup_bytes: self.max_lifetime_rollup_bytes,
            lifetime_rollup_series,
            backlog_items: metrics.pending_items,
            backlog_bytes: metrics.pending_bytes,
            retained_payload_bytes: metrics.retained_payload_bytes,
            retention_runs: metrics.retention_runs,
            retention_failures: metrics.retention_failures,
            last_successful_maintenance_unix_seconds: (last_maintenance != 0)
                .then_some(last_maintenance),
        })
    }

    /// Starts built-in periodic export-independent retention maintenance.
    ///
    /// The worker waits while the runtime is not ready and exits when its
    /// handle is dropped, explicitly shut down, or the runtime is dropped.
    pub fn spawn_maintenance(
        self: &Arc<Self>,
        interval: Duration,
    ) -> Result<EmbeddedMaintenanceWorker, LokiApiError> {
        self.require_writable_source()?;
        self.start_maintenance(interval, None)
    }

    pub(super) fn start_maintenance(
        self: &Arc<Self>,
        interval: Duration,
        repack: Option<Arc<crate::tier::repack::Queue>>,
    ) -> Result<EmbeddedMaintenanceWorker, LokiApiError> {
        if interval.is_zero() {
            return Err(LokiApiError::configuration(
                "embedded maintenance interval must be nonzero",
            ));
        }
        self.maintenance_running
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .map_err(|_| {
                LokiApiError::configuration("embedded maintenance worker is already running")
            })?;
        let runtime = Arc::downgrade(self);
        let running = Arc::clone(&self.maintenance_running);
        if let Some(queue) = &repack {
            self.store.log_repack_service().observe_repacks(queue);
        }
        let task = repack.clone();
        let (shutdown, receiver) = mpsc::channel();
        let thread = match std::thread::Builder::new()
            .name("shard-telemetry-maintenance".into())
            .spawn(move || {
                loop {
                    match receiver.recv_timeout(interval) {
                        Ok(()) | Err(RecvTimeoutError::Disconnected) => break,
                        Err(RecvTimeoutError::Timeout) => {}
                    }
                    let Some(runtime) = runtime.upgrade() else {
                        break;
                    };
                    if runtime.state() == EmbeddedTelemetryState::Ready {
                        if let Some(queue) = &task {
                            runtime.repack_one(queue);
                        } else {
                            let _ = runtime.compact_retention();
                        }
                    }
                }
            }) {
            Ok(thread) => thread,
            Err(error) => {
                running.store(false, Ordering::Release);
                return Err(LokiApiError::configuration(format!(
                    "failed to start embedded maintenance worker: {error}",
                )));
            }
        };
        Ok(EmbeddedMaintenanceWorker {
            shutdown: Some(shutdown),
            thread: Some(thread),
            running,
            repack,
        })
    }

    /// Directly appends normalized logs to this process's embedded store.
    ///
    /// This is an in-process fast path: it performs signal routing and the
    /// required WAL-envelope encoding, but does not create a native protocol
    /// frame, serialize a native batch, open a socket, or decode the same data
    /// again. Call it from a bounded exporter worker, not from an application
    /// logging call site.
    pub fn append_log_events(
        &self,
        tenant: &str,
        events: Vec<OtlpLogEvent>,
        wait_for_index: bool,
    ) -> Result<NativeTelemetryAppendAck, LokiApiError> {
        let _lease = self.begin_ingest()?;
        self.store.append_log_events(tenant, events, wait_for_index)
    }

    /// Synchronously settle one borrowed logger group on an exporter worker.
    /// The caller owns the fixed logger pool and keeps the input until the
    /// outcome is reconciled. The conversion allowance includes source and
    /// origin tables. Reuse an ID only for an identical retry. Partitions
    /// commit independently. This call does not acknowledge S3 publication.
    #[cfg(feature = "eden-logger")]
    pub fn append_eden_group(
        &self,
        config: &crate::EdenLoggerConfig,
        id: u128,
        group: crate::EdenLogGroup<'_>,
    ) -> crate::EdenLogAck {
        let _lease = match self.begin_ingest() {
            Ok(lease) => lease,
            Err(error) => return crate::EdenLogAck::Rejected(error),
        };
        self.store.append_eden_batch(config, id, group)
    }

    #[cfg(feature = "eden-logger")]
    pub(crate) fn start_logger_on<R: Send>(
        &self,
        index: usize,
        f: impl FnOnce() -> R + Send,
    ) -> Result<R, LokiApiError> {
        self.store.start_logger_on(index, f)
    }

    /// Reads retained, visible events from a single submitted batch in source
    /// order. Fails if more than `max_records` are present. An empty result
    /// does not establish whether an append reached the WAL.
    #[cfg(feature = "eden-logger")]
    pub fn query_eden_batch(
        &self,
        tenant: &str,
        id: u128,
        max_records: u32,
    ) -> Result<Vec<crate::EdenLogRecord>, LokiApiError> {
        self.store.query_eden_batch(tenant, id, max_records)
    }

    /// Directly appends normalized spans to this process's embedded store.
    ///
    /// The spans have already passed OTLP validation. This path routes them
    /// by trace identity and writes their durable envelopes without a local
    /// protocol round trip. Invoke it from a bounded exporter worker rather
    /// than an application tracing call site.
    pub fn append_trace_events(
        &self,
        events: Vec<OtlpSpanEvent>,
        wait_for_index: bool,
    ) -> Result<NativeTelemetryAppendAck, LokiApiError> {
        let _lease = self.begin_ingest()?;
        self.store.append_trace_events(events, wait_for_index)
    }

    /// Directly appends normalized metrics to this process's embedded store.
    ///
    /// The metric points retain their native labels, histograms, resource, and
    /// scope identity without an OTLP or native-protocol round trip. It is the
    /// intended target for periodic `fast-telemetry` snapshot export; counter
    /// and histogram updates themselves must remain independent of this call.
    pub fn append_metric_point(
        &self,
        point: DurableMetricPoint,
        wait_for_index: bool,
    ) -> Result<NativeTelemetryAppendAck, LokiApiError> {
        let _lease = self.begin_ingest()?;
        self.store.append_metric_point(point, wait_for_index)
    }

    /// Directly appends normalized metrics to this process's embedded store.
    ///
    /// The metric points retain their native labels, histograms, resource, and
    /// scope identity without an OTLP or native-protocol round trip. It is the
    /// intended target for periodic `fast-telemetry` snapshot export; counter
    /// and histogram updates themselves must remain independent of this call.
    pub fn append_metric_points(
        &self,
        points: Vec<DurableMetricPoint>,
        wait_for_index: bool,
    ) -> Result<NativeTelemetryAppendAck, LokiApiError> {
        let _lease = self.begin_ingest()?;
        self.store.append_metric_points(points, wait_for_index)
    }

    #[cfg(feature = "fast-telemetry")]
    pub(crate) fn append_metric_snapshot(
        &self,
        partitions: Vec<crate::NativePartitionAppend>,
        wait_for_index: bool,
    ) -> Result<NativeTelemetryAppendAck, LokiApiError> {
        let _lease = self.begin_ingest()?;
        self.store
            .append_prepared_telemetry_partitions(partitions, wait_for_index)
    }

    #[cfg(feature = "fast-telemetry")]
    pub(crate) fn append_writer_snapshot(
        &self,
        points: impl Iterator<Item = (DurableMetricPoint, crate::SeriesFingerprint)>,
        wait_for_index: bool,
    ) -> Result<usize, LokiApiError> {
        let _lease = self.begin_ingest()?;
        self.store.append_writer_snapshot(points, wait_for_index)
    }

    /// Flushes pending local blocks and reclaims complete WAL/object groups
    /// older than the configured retention window.
    ///
    /// Logical queries enforce the cutoff immediately. Hosts should call this
    /// periodically (for example, once per minute for a 5–60 minute window)
    /// so physical SSD usage tracks that logical window.
    pub fn compact_retention(&self) -> Result<RetentionReport, LokiApiError> {
        let _lease = self.begin_ingest()?;
        let report = self.store.compact_retention()?;
        self.last_successful_maintenance_unix_seconds
            .store(unix_seconds_now(), Ordering::Relaxed);
        Ok(report)
    }

    /// Stops new host work and flushes every current durable boundary.
    ///
    /// Concurrent calls wait for the current drain. After success, further
    /// calls leave the runtime stopped without flushing again. If a flush
    /// fails, ingestion stays closed and a later call retries the flush.
    ///
    /// The caller remains responsible for stopping its producers before this
    /// method, because producer ownership is intentionally outside this generic
    /// runtime.
    pub fn drain(&self) -> Result<(), LokiApiError> {
        let _transition = self
            .lifecycle_gate
            .lock()
            .map_err(|_| LokiApiError::internal("embedded telemetry lifecycle gate poisoned"))?;
        if self.state() == EmbeddedTelemetryState::Stopped {
            return Ok(());
        }
        self.state
            .store(EmbeddedTelemetryState::Draining as u8, Ordering::Release);
        let _ingestion = self
            .ingestion_gate
            .write()
            .map_err(|_| LokiApiError::internal("embedded telemetry ingestion gate poisoned"))?;
        self.store.stop_refreshes()?;
        LokiStore::flush(self.store.as_ref(), self.shutdown_flush_timeout)?;
        #[cfg(test)]
        self.successful_drain_flushes
            .fetch_add(1, Ordering::Relaxed);
        self.state
            .store(EmbeddedTelemetryState::Stopped as u8, Ordering::Release);
        Ok(())
    }

    fn begin_ingest(&self) -> Result<std::sync::RwLockReadGuard<'_, ()>, LokiApiError> {
        let lease = self
            .ingestion_gate
            .read()
            .map_err(|_| LokiApiError::internal("embedded telemetry ingestion gate poisoned"))?;
        if self.state() != EmbeddedTelemetryState::Ready {
            return Err(LokiApiError::configuration(
                "embedded telemetry is not ready to accept direct ingestion",
            ));
        }
        self.require_writable_source()?;
        Ok(lease)
    }
}
