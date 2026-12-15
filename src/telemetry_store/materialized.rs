//! DDL activation, bounded WAL catch-up and the native statement surface.

use super::*;
use crate::{MaterializedView, MaterializedViewStatus, NativePartitionAck, ViewStatement};

mod history;
mod refresh;
pub(super) use refresh::Worker;

const MAX_REPLAY_BLOCKS: usize = 128;

impl DurableTelemetryStore {
    pub(super) fn load_materialized_views(&self) -> Result<(), LokiApiError> {
        if !self.is_read_only()
            && let Some(storage) = &self.service.projections
        {
            storage.load_views(self.tenant_partitions as usize)?;
            for (tenant, name) in storage.views.temporary()? {
                self.attach_materialized_view(&tenant, &name, false)?;
            }
            if !storage.views.is_empty()? {
                // An unavailable input does not prevent opening the last
                // complete targets. The affected view records its position
                // and error for inspection and an explicit operator retry.
                let _ = self.retry_materialized_views();
            }
        }
        Ok(())
    }

    /// Register a tenant-local view at the stable end of every input partition.
    /// Returns false only for an existing view with IF NOT EXISTS.
    pub fn create_materialized_view<S: Clone + Into<crate::ViewSource>>(
        &self,
        tenant: &str,
        view: &MaterializedView<S>,
        if_not_exists: bool,
    ) -> Result<bool, LokiApiError> {
        self.projection_writer()?
            .create_view(tenant, view, if_not_exists, || {
                let topic = view
                    .source
                    .clone()
                    .into()
                    .topic()
                    .ok_or_else(|| LokiApiError::internal("expected a physical input"))?;
                self.materialized_positions(topic, false)
            })
    }

    /// Atomically combine all selected SummingMergeTree parts by ordering key.
    /// Retry if a concurrent append changes the target during the scan.
    pub fn optimize_materialized_view(
        &self,
        tenant: &str,
        name: &str,
    ) -> Result<crate::ProjectionVersion, LokiApiError> {
        self.projection_writer()?.optimize_view(tenant, name)
    }

    /// Remove a trigger and its owned alias. External projections survive.
    pub fn drop_materialized_view(
        &self,
        tenant: &str,
        name: &str,
        if_exists: bool,
    ) -> Result<bool, LokiApiError> {
        self.projection_writer()?.drop_view(tenant, name, if_exists)
    }

    /// List definitions, exclusive positions and any failures without probing a source.
    pub fn materialized_views(
        &self,
        tenant: &str,
    ) -> Result<Vec<MaterializedViewStatus>, LokiApiError> {
        self.projections()?.views.list(tenant)
    }

    /// Execute one native view DDL, inspection, bounded SELECT or log INSERT.
    pub fn execute_materialized_view_sql(
        &self,
        tenant: &str,
        sql: &str,
    ) -> Result<ViewStatement, LokiApiError> {
        crate::projection::sql::execute(self, tenant, sql)
    }

    /// Attempt at most 128 missing input blocks across all partitions. A
    /// failed view keeps its exact cursor while independent views catch up.
    /// Return the first failure after processing the other eligible blocks.
    pub fn retry_materialized_views(&self) -> Result<usize, LokiApiError> {
        let storage = self.projection_writer()?;
        let mut remaining = MAX_REPLAY_BLOCKS;
        let mut failure = None;
        // Reserve half the pass for WAL progress when a dependent projection
        // has a long backlog. Neither queue can starve the other.
        match storage.retry_chains(Some(self), MAX_REPLAY_BLOCKS / 2) {
            Ok(applied) => remaining -= applied,
            Err(error) => {
                failure = Some(error);
                remaining /= 2;
            }
        }
        let partitions = self.telemetry_partitions();
        let start = storage
            .views
            .replay_start
            .load(Ordering::Relaxed)
            .min(partitions.len());
        'partitions: for index in (start..partitions.len()).chain(0..start) {
            let partition = partitions[index];
            let dispatch = storage.dispatch(partition)?.with_store(self);
            let Some(mut next) = dispatch.next_from(0)? else {
                continue;
            };
            let Ok(watermarks) = self.engine.watermarks(partition) else {
                failure.get_or_insert(dispatch.unavailable(next, "source watermarks unavailable"));
                continue;
            };
            let end = watermarks.last_stable_offset.get();
            let mut pending = Vec::<FetchedTelemetryBatch>::new().into_iter();
            let mut attempt = |offset| {
                if offset < watermarks.log_start.get() || offset > end {
                    return Err(
                        dispatch.unavailable(offset, "exact source block unavailable or reclaimed")
                    );
                }
                // Keep contiguous fetches batched, but seek directly to a
                // later view's start when no view needs the intervening WAL.
                while pending
                    .as_slice()
                    .first()
                    .is_some_and(|batch| batch.first_offset.get() < offset)
                {
                    pending.next();
                }
                if pending.as_slice().is_empty() {
                    pending = self
                        .fetch_telemetry_batches(
                            partition,
                            LogicalOffset::new(offset),
                            self.max_fetch_bytes,
                        )
                        .map_err(|_| dispatch.unavailable(offset, "source WAL fetch failed"))?
                        .into_iter();
                }
                // A later view can still need this exact block when the
                // requested offset falls in a gap. Consume only older blocks.
                let batch = pending
                    .as_slice()
                    .first()
                    .ok_or_else(|| dispatch.unavailable(offset, "missing source WAL block"))?;
                let ack = NativePartitionAck {
                    topic_partition: partition,
                    first_offset: batch.first_offset.get(),
                    last_offset: batch.last_offset.get(),
                };
                if ack.first_offset != offset || ack.last_offset >= end {
                    return Err(dispatch.unavailable(offset, "noncontiguous source block"));
                }
                dispatch.replay(ack, &batch.envelope)
            };
            while next != end {
                if remaining == 0 {
                    let error =
                        dispatch.unavailable(next, "recovery limit reached, retry to continue");
                    failure.get_or_insert(error);
                    break 'partitions;
                }
                remaining -= 1;
                if remaining == 0 {
                    // Always give the next partition the first chance on
                    // retry, even when every attempt in this slice fails.
                    storage
                        .views
                        .replay_start
                        .store(index + 1, Ordering::Relaxed);
                }
                if let Err(error) = attempt(next) {
                    failure.get_or_insert(error);
                }
                // Only successful publications advanced their cursors.
                // Leave every failure behind until the next explicit retry.
                let Some(floor) = next.checked_add(1) else {
                    break;
                };
                let Some(later) = dispatch.next_from(floor)? else {
                    break;
                };
                next = later;
            }
        }
        failure.map_or(Ok(MAX_REPLAY_BLOCKS - remaining), Err)
    }
}

impl crate::InsertSettings {
    pub(super) fn resolve(self, error: LokiApiError) -> Result<NativePartitionAck, LokiApiError> {
        if self.materialized_views_ignore_errors
            && let Some(ack) = error.committed_source()
        {
            return Ok(ack);
        }
        Err(error)
    }
}
