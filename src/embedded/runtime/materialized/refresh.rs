//! Scheduled refreshes obey the same readiness and drain fence as inserts.

use super::*;
use crate::{ProjectionVersion, RefreshSchedule, ViewSource};

impl EmbeddedTelemetryRuntime {
    /// Create an owned scheduled replacement or append history. The worker starts the
    /// first SELECT immediately unless the schedule specifies EMPTY.
    pub fn create_refreshable_view<S: Clone + Into<ViewSource>>(
        &self,
        tenant: &str,
        view: &MaterializedView<S>,
        schedule: &RefreshSchedule,
        if_not_exists: bool,
    ) -> Result<bool, LokiApiError> {
        let _lease = self.begin_ingest()?;
        self.store
            .create_refreshable_view(tenant, view, schedule, if_not_exists)
    }

    /// Queue one immediate full SELECT without waiting for publication.
    pub fn refresh_materialized_view(&self, tenant: &str, name: &str) -> Result<(), LokiApiError> {
        let _lease = self.begin_ingest()?;
        self.store.refresh_materialized_view(tenant, name)
    }

    /// Wait for queued work, reporting the most recent failure even when idle.
    pub fn wait_materialized_view(
        &self,
        tenant: &str,
        name: &str,
    ) -> Result<ProjectionVersion, LokiApiError> {
        let _lease = self.begin_ingest()?;
        self.store.wait_materialized_view(tenant, name)
    }

    /// Request cancellation of a running SELECT or upload before publication.
    pub fn cancel_materialized_view(&self, tenant: &str, name: &str) -> Result<bool, LokiApiError> {
        let _lease = self.begin_ingest()?;
        self.store.cancel_materialized_view(tenant, name)
    }
}
