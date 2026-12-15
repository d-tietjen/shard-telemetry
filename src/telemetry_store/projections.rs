//! Projection publication and read operations on the owned object tier.

use super::*;
use crate::projection::Storage;
use crate::{
    ObjectStoreStats, ProjectionBatch, ProjectionResult, ProjectionSchema, ProjectionSnapshot,
    ProjectionVersion,
};

impl DurableTelemetryStore {
    // Hand the caller a lazy discovery request. Inspection has a fixed
    // schema and can refuse invalid queries before opening an archive.
    pub(super) fn projection_reader(&self) -> Result<(&Storage, Option<usize>), LokiApiError> {
        let storage = self.service.projections.as_deref().ok_or_else(|| {
            LokiApiError::configuration("named projections require an object tier")
        })?;
        Ok((
            storage,
            self.is_read_only()
                .then_some(self.tenant_partitions as usize),
        ))
    }

    pub(super) fn projections(&self) -> Result<&Storage, LokiApiError> {
        let (storage, detached) = self.projection_reader()?;
        // Detached archives cannot dispatch source inserts. Defer optional
        // directory discovery until a caller actually names or lists a target.
        if let Some(partitions) = detached {
            storage.load_views(partitions)?;
        }
        Ok(storage)
    }

    pub(super) fn projection_writer(&self) -> Result<&Storage, LokiApiError> {
        self.require_writable_source()?;
        if self.append_gate.is_some() || self.physical_shard_count.is_none() {
            return Err(LokiApiError::configuration(
                "projection publication requires an owned standalone writer",
            ));
        }
        self.projections()
    }

    /// Create an empty, tenant-scoped projection or verify its immutable schema.
    pub fn create_projection(
        &self,
        tenant: &str,
        schema: &ProjectionSchema,
    ) -> Result<(), LokiApiError> {
        self.projection_writer()?.create(tenant, schema)
    }

    /// Publish a complete batch only if the expected generation is current.
    /// A failed or ambiguous write can be reconciled by reopening the target.
    pub fn append_projection(
        &self,
        tenant: &str,
        name: &str,
        expected_generation: u64,
        batch: &ProjectionBatch,
    ) -> Result<ProjectionVersion, LokiApiError> {
        self.projection_writer()?.append_with_store(
            Some(self),
            tenant,
            name,
            expected_generation,
            batch,
        )
    }

    /// Discover a target by exact name and pin its schema and generation.
    pub fn open_projection(
        &self,
        tenant: &str,
        name: &str,
    ) -> Result<ProjectionSnapshot<'_>, LokiApiError> {
        self.projections()?.open(tenant, name)
    }

    /// Run DESCRIBE or SELECT. Ungrouped row queries require an explicit LIMIT.
    pub fn query_projection_sql(
        &self,
        tenant: &str,
        sql: &str,
    ) -> Result<ProjectionResult, LokiApiError> {
        let (storage, detached) = self.projection_reader()?;
        storage.query_sql(tenant, sql, detached)
    }

    /// All operations on the shared object tier, including named projections.
    #[must_use]
    pub fn object_store_stats(&self) -> Option<ObjectStoreStats> {
        self.service.object_store_stats()
    }

    /// Object-tier requests for projections alone, across all tenants and targets.
    #[must_use]
    pub fn projection_object_stats(&self) -> Option<ObjectStoreStats> {
        self.service
            .projections
            .as_ref()
            .map(|storage| storage.stats())
    }
}
