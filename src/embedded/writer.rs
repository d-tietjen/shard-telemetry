//! Placement and admission are resolved once, before opening the stream.
mod placement;
#[cfg(test)]
mod tests;

use super::*;

/// How a writer chooses one hardware thread per physical core.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WriterPlacement {
    /// Select up to this many permitted cores in ascending CPU order.
    /// Use one unpinned shard when affinity is unavailable.
    Automatic {
        /// Maximum number of physical owners, from 1 to 64 inclusive.
        max_cores: usize,
    },
    /// Linux CPU numbers, in physical shard order. Siblings cannot be shared.
    Explicit(Vec<usize>),
}

/// One limit across all ingest buffers, storage, reads and publication.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EmbeddedWriterOptions {
    /// Total engine-managed bytes, including the producer and encoder reserves.
    pub max_ram_bytes: u64,
    /// Core selection at open.
    pub placement: WriterPlacement,
    /// Maximum data bytes of one slab. One additional slab is reserved for encoding.
    pub slab_bytes: usize,
    /// Total per owner, including filling, queued and in-flight buffers.
    pub slabs_per_owner: usize,
}

impl EmbeddedWriterOptions {
    pub(crate) fn object_owners(&self) -> Result<Box<[Option<usize>]>, LokiApiError> {
        placement::select(&self.placement, None)
    }

    /// Reserve four 256 KiB slots and one 256 KiB encoder workspace per shard.
    #[must_use]
    pub fn new(max_ram_bytes: u64, placement: WriterPlacement) -> Self {
        Self {
            max_ram_bytes,
            placement,
            slab_bytes: 256 << 10,
            slabs_per_owner: 4,
        }
    }
}

/// Immutable placement and memory accounting for one running writer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EmbeddedWriterPlan {
    /// Index is the physical shard. An unpinned fallback has one entry of `None`.
    pub owner_cpus: Box<[Option<usize>]>,
    /// Per-slot payload ceiling and separate encoder scratch size.
    pub slab_bytes: usize,
    /// Fixed number of slots sharing the three producer states per shard.
    pub slabs_per_owner: usize,
    /// Limits for the underlying store after the shard reserves are deducted.
    pub store: EmbeddedMemoryPlan,
}

impl EmbeddedWriterPlan {
    // The durable sink stripes a topic by mixing each partition with an
    // odd multiplier and XOR. A power of two preserves the distinct low
    // bits of the first partition on each owner. Three workers can collide
    // even for log partitions zero and one. Keep the one-owner S3 policy.
    pub(crate) fn dispatchers(owners: usize, s3: bool) -> usize {
        match (owners, s3) {
            (1, true) => 3,
            (2, true) => 4,
            _ => owners.next_power_of_two(),
        }
    }

    /// Aggregate producer and scratch allowance including outstanding work.
    #[must_use]
    pub fn owner_bytes(&self) -> u64 {
        (self.slab_bytes as u64)
            .saturating_mul((self.slabs_per_owner as u64).saturating_add(1))
            .saturating_mul(self.owner_cpus.len() as u64)
    }

    /// Total declared state. Allocator, OS and caller-owned memory remain separate.
    #[must_use]
    pub fn charged_bytes(&self) -> u64 {
        self.store
            .charged_bytes()
            .saturating_add(self.owner_bytes())
    }

    pub(crate) fn bind(&self, shard: usize) -> Result<(), String> {
        let cpu = self.owner_cpus.get(shard).ok_or("unknown writer shard")?;
        if let Some(cpu) = cpu {
            placement::pin(*cpu)?;
        }
        Ok(())
    }
}

/// A validated, core-local writer. The store layout is immutable after planning.
#[derive(Debug, Clone)]
pub struct EmbeddedWriterConfig {
    config: EmbeddedTelemetryConfig,
    plan: Arc<EmbeddedWriterPlan>,
}

impl EmbeddedWriterConfig {
    /// Use one logical partition per owner in a new embedded store.
    /// Reopening requires the same shard count. Use [Self::from_config] to
    /// specify a pre-existing layout independently of the host CPU count.
    pub fn bounded(
        data_directory: impl Into<PathBuf>,
        retention: Duration,
        eviction: EmbeddedEvictionPolicy,
        options: EmbeddedWriterOptions,
    ) -> Result<Self, LokiApiError> {
        let cpus = placement::select(&options.placement, None)?;
        let mut config = EmbeddedTelemetryConfig::bounded(data_directory, retention, eviction);
        config.store.shard_count = cpus.len() as u32;
        config.store.tenant_partitions = config.store.shard_count;
        Self::plan_for(config, options, cpus)
    }

    /// Preserve the configured number of partitions and shards. Sets the Writer
    /// profile and sizes both dispatch pools from the selected owners.
    pub fn from_config(
        config: EmbeddedTelemetryConfig,
        options: EmbeddedWriterOptions,
    ) -> Result<Self, LokiApiError> {
        let cpus = placement::select(&options.placement, Some(config.store.shard_count as usize))?;
        Self::plan_for(config, options, cpus)
    }

    fn plan_for(
        mut config: EmbeddedTelemetryConfig,
        options: EmbeddedWriterOptions,
        owner_cpus: Box<[Option<usize>]>,
    ) -> Result<Self, LokiApiError> {
        let EmbeddedWriterOptions {
            max_ram_bytes,
            slab_bytes,
            slabs_per_owner,
            ..
        } = options;
        if config.store.tenant_partitions < config.store.shard_count
            || config.store.tenant_partitions > u32::from(u16::MAX)
        {
            return Err(LokiApiError::configuration(
                "writer requires at least one logical partition per owner in the v1 routing space",
            ));
        }
        if max_ram_bytes > isize::MAX as u64
            || config.max_ram_bytes.is_some_and(|cap| cap < max_ram_bytes)
            || slab_bytes < crate::telemetry_store::MIN_WRITER_SLOT_BYTES
            || slabs_per_owner < 3
        {
            return Err(LokiApiError::configuration(
                "writer needs a valid RAM allowance and slots for filling, queued and outstanding data",
            ));
        }
        let owners = owner_cpus.len();
        let store_bytes = slabs_per_owner
            .checked_add(1)
            .and_then(|slots| slots.checked_mul(slab_bytes))
            .and_then(|bytes| bytes.checked_mul(owners))
            .and_then(|reserve| max_ram_bytes.checked_sub(reserve as u64))
            .filter(|bytes| *bytes > 0)
            .ok_or_else(|| {
                LokiApiError::configuration("writer slabs and scratch exceed the RAM limit")
            })?;
        config.local_limits.append_submission_threads = Some(owners);
        config.local_limits.durable_sink_threads = Some(EmbeddedWriterPlan::dispatchers(
            owners,
            config.store.s3_object_store.is_some(),
        ));
        config = config.with_memory_profile(EmbeddedMemoryProfile::Writer, store_bytes);
        if let Some(ssd) = config.max_ssd_bytes {
            config = config.with_max_ssd_bytes(ssd);
        }
        config.validate()?;
        let store = config
            .memory_plan()?
            .ok_or_else(|| LokiApiError::configuration("missing writer memory plan"))?;
        let limits = &config.local_limits;
        let append_ceiling = limits
            .max_batch_bytes
            .min(limits.signals.maximum_ingest_bytes(limits.native_resident));
        if slab_bytes > append_ceiling {
            return Err(LokiApiError::configuration(
                "writer slab exceeds the per-shard append limit",
            ));
        }
        let plan = Arc::new(EmbeddedWriterPlan {
            owner_cpus,
            slab_bytes,
            slabs_per_owner,
            store,
        });
        debug_assert!(plan.charged_bytes() <= max_ram_bytes);
        Ok(Self { config, plan })
    }

    /// Inspect admission and CPU choices before opening the directory.
    #[must_use]
    pub fn plan(&self) -> &EmbeddedWriterPlan {
        &self.plan
    }

    /// Open the planned writer. Use the usual attach, ready and drain lifecycle.
    pub fn open(self) -> Result<EmbeddedTelemetryRuntime, LokiApiError> {
        EmbeddedTelemetryRuntime::open_inner(
            self.config,
            crate::s3_object_store::CatalogDiscovery::DefaultEndpoint,
            Some(self.plan),
        )
    }
}
