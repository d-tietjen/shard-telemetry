//! Historical reads, visibility changes and compatible schema evolution.

use super::*;
use crate::{ProjectionColumn, ProjectionSelect, ProjectionValue, ProjectionVersion};

impl EmbeddedTelemetryRuntime {
    /// Create an owned view with historical rows. Inserts between the initial
    /// scan boundary and activation are outside both selections.
    pub fn populate_materialized_view<S: Clone + Into<crate::ViewSource>>(
        &self,
        tenant: &str,
        view: &MaterializedView<S>,
        if_not_exists: bool,
    ) -> Result<bool, LokiApiError> {
        let _lease = self.begin_ingest()?;
        self.store
            .populate_materialized_view(tenant, view, if_not_exists)
    }

    /// Append one retained SELECT by destination position. Omit the column list with an empty slice.
    pub fn insert_projection_select<S: Clone + Into<crate::ViewSource>>(
        &self,
        tenant: &str,
        name: &str,
        columns: &[String],
        query: ProjectionSelect<S>,
    ) -> Result<ProjectionVersion, LokiApiError> {
        let _lease = self.begin_ingest()?;
        self.store
            .insert_projection_select(tenant, name, columns, query)
    }

    /// Hide the definition and suspend its trigger. Temporary detaches end on owner restart.
    pub fn detach_materialized_view(
        &self,
        tenant: &str,
        name: &str,
        permanent: bool,
        if_exists: bool,
    ) -> Result<bool, LokiApiError> {
        let _lease = self.begin_ingest()?;
        self.store
            .detach_materialized_view(tenant, name, permanent, if_exists)
    }

    /// Resume at current source positions without replaying the detached interval.
    pub fn attach_materialized_view(
        &self,
        tenant: &str,
        name: &str,
        if_not_exists: bool,
    ) -> Result<bool, LokiApiError> {
        let _lease = self.begin_ingest()?;
        self.store
            .attach_materialized_view(tenant, name, if_not_exists)
    }

    /// Replace the SELECT for subsequent blocks. Preserve all stored rows.
    pub fn modify_materialized_view_query<S: Clone + Into<crate::ViewSource>>(
        &self,
        tenant: &str,
        name: &str,
        query: ProjectionSelect<S>,
    ) -> Result<(), LokiApiError> {
        let _lease = self.begin_ingest()?;
        self.store
            .modify_materialized_view_query(tenant, name, query)
    }

    /// Publish an additional typed field with a literal or type default. Detach all writers first.
    pub fn add_projection_column(
        &self,
        tenant: &str,
        name: &str,
        column: ProjectionColumn,
        default: Option<ProjectionValue>,
    ) -> Result<ProjectionVersion, LokiApiError> {
        let _lease = self.begin_ingest()?;
        self.store
            .add_projection_column(tenant, name, column, default)
    }
}
