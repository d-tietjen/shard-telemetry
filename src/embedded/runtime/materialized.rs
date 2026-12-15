//! Embedded entry points use the same durable store and ingestion lease.

use super::*;
mod history;
mod refresh;
use crate::{InsertSettings, MaterializedView, MaterializedViewStatus, ViewStatement};

impl EmbeddedTelemetryRuntime {
    /// Activate a view for future inserts at the current stable source positions.
    pub fn create_materialized_view<S: Clone + Into<crate::ViewSource>>(
        &self,
        tenant: &str,
        view: &MaterializedView<S>,
        if_not_exists: bool,
    ) -> Result<bool, LokiApiError> {
        let _lease = self.begin_ingest()?;
        self.store
            .create_materialized_view(tenant, view, if_not_exists)
    }

    /// Atomically combine all selected SummingMergeTree parts by ordering key.
    /// Retry if a concurrent append changes the target during the scan.
    pub fn optimize_materialized_view(
        &self,
        tenant: &str,
        name: &str,
    ) -> Result<crate::ProjectionVersion, LokiApiError> {
        let _lease = self.begin_ingest()?;
        self.store.optimize_materialized_view(tenant, name)
    }

    /// Remove one trigger and its owned target from discovery.
    pub fn drop_materialized_view(
        &self,
        tenant: &str,
        name: &str,
        if_exists: bool,
    ) -> Result<bool, LokiApiError> {
        let _lease = self.begin_ingest()?;
        self.store.drop_materialized_view(tenant, name, if_exists)
    }

    /// Return view definitions and their last complete source positions.
    pub fn materialized_views(
        &self,
        tenant: &str,
    ) -> Result<Vec<MaterializedViewStatus>, LokiApiError> {
        self.store.materialized_views(tenant)
    }

    /// Execute one native statement. Read-only archives support inspection and SELECT.
    pub fn execute_materialized_view_sql(
        &self,
        tenant: &str,
        sql: &str,
    ) -> Result<ViewStatement, LokiApiError> {
        let _lease = crate::projection::sql::mutating(sql)
            .then(|| self.begin_ingest())
            .transpose()?;
        self.store.execute_materialized_view_sql(tenant, sql)
    }

    /// Retry a bounded slice of missing blocks from the exact retained local WAL.
    pub fn retry_materialized_views(&self) -> Result<usize, LokiApiError> {
        let _lease = self.begin_ingest()?;
        self.store.retry_materialized_views()
    }

    /// Append real source logs with a per-insert view error policy.
    pub fn append_log_events_with_settings(
        &self,
        tenant: &str,
        events: Vec<OtlpLogEvent>,
        wait_for_index: bool,
        settings: InsertSettings,
    ) -> Result<NativeTelemetryAppendAck, LokiApiError> {
        let _lease = self.begin_ingest()?;
        self.store
            .append_log_events_with_settings(tenant, events, wait_for_index, settings)
    }

    /// Apply the per-insert view policy to a batch of any supported signal.
    pub fn append_telemetry_batch_with_settings(
        &self,
        batch: &crate::NativeTelemetryBatch,
        wait_for_index: bool,
        settings: InsertSettings,
    ) -> Result<NativeTelemetryAppendAck, LokiApiError> {
        let _lease = self.begin_ingest()?;
        self.store
            .append_telemetry_batch_with_settings(batch, wait_for_index, settings)
    }
}
