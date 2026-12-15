//! Named result sets share the embedded runtime's lifecycle and object tier.

use super::*;
use crate::{
    ObjectStoreStats, ProjectionBatch, ProjectionResult, ProjectionSchema, ProjectionSnapshot,
    ProjectionVersion,
};

impl EmbeddedTelemetryRuntime {
    /// Create a tenant-local named target. Repeating the same schema is safe.
    pub fn create_projection(
        &self,
        tenant: &str,
        schema: &ProjectionSchema,
    ) -> Result<(), LokiApiError> {
        let _lease = self.begin_ingest()?;
        self.store.create_projection(tenant, schema)
    }

    /// Publish one named batch, guarded by the last observed generation.
    pub fn append_projection(
        &self,
        tenant: &str,
        name: &str,
        expected_generation: u64,
        batch: &ProjectionBatch,
    ) -> Result<ProjectionVersion, LokiApiError> {
        let _lease = self.begin_ingest()?;
        self.store
            .append_projection(tenant, name, expected_generation, batch)
    }

    /// Open a stable snapshot for schema discovery and bounded typed queries.
    pub fn open_projection(
        &self,
        tenant: &str,
        name: &str,
    ) -> Result<ProjectionSnapshot<'_>, LokiApiError> {
        self.store.open_projection(tenant, name)
    }

    /// Run DESCRIBE or a bounded SELECT against one named target.
    pub fn query_projection_sql(
        &self,
        tenant: &str,
        sql: &str,
    ) -> Result<ProjectionResult, LokiApiError> {
        self.store.query_projection_sql(tenant, sql)
    }

    /// Requests for named targets alone, across the runtime.
    #[must_use]
    pub fn projection_object_stats(&self) -> Option<ObjectStoreStats> {
        self.store.projection_object_stats()
    }

    /// All requests through this runtime's shared object tier, including projections.
    #[must_use]
    pub fn object_store_stats(&self) -> Option<ObjectStoreStats> {
        self.store.object_store_stats()
    }
}
