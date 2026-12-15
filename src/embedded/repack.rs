//! Explicit opt-in on a detached reader. Ordinary opens, ingestion and writer
//! retention never start repacking or exchange messages with another node.
use super::*;
use crate::tier::repack::{LogRepackPolicy, Outcome, Queue};

#[cfg(test)]
mod tests;

impl EmbeddedTelemetryRuntime {
    /// Starts optional background repacking of repeatedly scanned log groups.
    ///
    /// Requires a bounded detached reader and nonzero retirement grace longer
    /// than the deployment's maximum snapshot lifetime. Choose a retention
    /// horizon longer than this grace. A memory profile alone grants no write
    /// permission. The returned worker owns the opt-in and stops on drop.
    ///
    /// Each tick tries at most one observed group. Samples are volatile and
    /// stale samples are discarded. This never enables ingestion or retention.
    pub fn spawn_log_repacking(
        self: &Arc<Self>,
        interval: Duration,
        policy: LogRepackPolicy,
    ) -> Result<EmbeddedMaintenanceWorker, LokiApiError> {
        if !self.is_read_only() {
            return Err(LokiApiError::configuration(
                "log repacking requires a detached reader",
            ));
        }
        let Some((work, allowance, grace)) = self.repack_limits else {
            return Err(LokiApiError::configuration(
                "log repacking requires bounded native work",
            ));
        };
        // No ingestion is possible on this source. Reuse its idle append
        // allowance, leaving query, catalog and transport reservations intact.
        let queue = Queue::new(policy, grace, work, allowance).ok_or_else(|| {
            LokiApiError::configuration("invalid log repacking costs, grace or work allowance")
        })?;
        self.start_maintenance(interval, Some(Arc::new(queue)))
    }

    pub(super) fn repack_one(&self, queue: &Queue) {
        let Ok(_lease) = self.ingestion_gate.read() else {
            return;
        };
        if self.state() != EmbeddedTelemetryState::Ready {
            return;
        }
        queue.tick(|candidate| {
            if self.store.has_repack_backlog()
                || self.max_ssd_bytes.is_some_and(|maximum| {
                    directory_file_bytes(&self.data_directory).map_or(true, |(size, allocated)| {
                        maximum.saturating_sub(size.max(allocated)) < queue.spool_limit()
                    })
                })
            {
                return Ok(Outcome::Deferred);
            }
            self.store
                .log_repack_service()
                .with_repack_tier(candidate.partition, |tier| {
                    tier.repack(candidate, queue, &self.data_directory)
                })
        });
    }
}
