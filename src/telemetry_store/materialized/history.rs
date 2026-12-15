//! Historical reads, visibility changes and compatible schema evolution.

use super::*;
use crate::{ProjectionColumn, ProjectionSelect, ProjectionValue, ProjectionVersion};

impl DurableTelemetryStore {
    pub(crate) fn materialized_positions(
        &self,
        topic: TopicId,
        require_index: bool,
    ) -> Result<Vec<u64>, LokiApiError> {
        self.signal_partitions(topic)
            .map(|partition| {
                let end = self
                    .engine
                    .watermarks(partition)
                    .map_err(engine_error)?
                    .last_stable_offset
                    .get();
                if require_index
                    && end != 0
                    && self
                        .engine
                        .durable_sink_checkpoint(partition)
                        .map_err(engine_error)?
                        .is_none_or(|checkpoint| checkpoint.next_offset.get() < end)
                {
                    return Err(LokiApiError::backend_unavailable(
                        "retained source scan is behind committed offsets, retry after indexing",
                    ));
                }
                Ok(end)
            })
            .collect()
    }

    /// Create an owned view with historical rows. Inserts between the initial
    /// scan boundary and activation are outside both selections.
    pub fn populate_materialized_view<S: Clone + Into<crate::ViewSource>>(
        &self,
        tenant: &str,
        view: &MaterializedView<S>,
        if_not_exists: bool,
    ) -> Result<bool, LokiApiError> {
        let storage = self.projection_writer()?;
        let Some(rows) = storage.prepare_population(self, tenant, view, if_not_exists)? else {
            return Ok(false);
        };
        storage.create_with_rows(
            tenant,
            view,
            if_not_exists,
            || {
                let topic = view
                    .source
                    .clone()
                    .into()
                    .topic()
                    .ok_or_else(|| LokiApiError::internal("expected a physical input"))?;
                self.materialized_positions(topic, false)
            },
            Some(rows),
        )
    }

    /// Append one retained SELECT by destination position. Omit the column list with an empty slice.
    pub fn insert_projection_select<S: Clone + Into<crate::ViewSource>>(
        &self,
        tenant: &str,
        name: &str,
        columns: &[String],
        query: ProjectionSelect<S>,
    ) -> Result<ProjectionVersion, LokiApiError> {
        self.projection_writer()?
            .backfill(self, tenant, name, columns, query)
    }

    /// Hide the definition and suspend its trigger. Temporary detaches end on owner restart.
    pub fn detach_materialized_view(
        &self,
        tenant: &str,
        name: &str,
        permanent: bool,
        if_exists: bool,
    ) -> Result<bool, LokiApiError> {
        self.projection_writer()?
            .detach_view(tenant, name, permanent, if_exists, |topic| {
                self.materialized_positions(topic, false)
            })
    }

    /// Resume at current source positions without replaying the detached interval.
    pub fn attach_materialized_view(
        &self,
        tenant: &str,
        name: &str,
        if_not_exists: bool,
    ) -> Result<bool, LokiApiError> {
        self.projection_writer()?
            .attach_view(tenant, name, if_not_exists, |topic| {
                self.materialized_positions(topic, false)
            })
    }

    /// Replace the SELECT for subsequent blocks. Preserve all stored rows.
    pub fn modify_materialized_view_query<S: Clone + Into<crate::ViewSource>>(
        &self,
        tenant: &str,
        name: &str,
        query: ProjectionSelect<S>,
    ) -> Result<(), LokiApiError> {
        self.projection_writer()?
            .modify_view(tenant, name, query, |topic| {
                self.materialized_positions(topic, false)
            })
    }

    /// Publish an additional typed field with a literal or type default. Detach all writers first.
    pub fn add_projection_column(
        &self,
        tenant: &str,
        name: &str,
        column: ProjectionColumn,
        default: Option<ProjectionValue>,
    ) -> Result<ProjectionVersion, LokiApiError> {
        self.projection_writer()?
            .add_column(tenant, name, column, default)
    }
}
