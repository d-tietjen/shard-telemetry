//! Physical target isolation, immutable schema discovery and generation ownership.

use std::ops::Range;
use std::path::{Path, PathBuf};

use shard_stream_core::{LogicalPartitionId, ShardId, TopicId, TopicPartition};
use tokio::sync::Semaphore;

use super::*;
use crate::{
    NativeQueryWorkLimits, ObjectMetadata, ObjectStoreStats, ObjectTierConfig,
    SharedTelemetryObjectStore, SinkObjectTierConfig, SsdObjectCache, TelemetryObjectStore,
};

const FORMAT: u8 = 1;
const SHARD: ShardId = ShardId::new(0);

pub(super) struct LogicalView {
    pub(super) schema: ProjectionSchema,
    pub(super) summing: bool,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Definition {
    format: u8,
    tenant: String,
    schema: ProjectionSchema,
}

#[derive(Debug)]
pub(crate) struct Storage {
    pub(super) objects: SharedTelemetryObjectStore,
    pub(crate) views: materialized::Registry,
    pub(super) control: Arc<SsdObjectCache>,
    pub(super) payload: Arc<SsdObjectCache>,
    pub(super) spool: PathBuf,
    pub(super) config: ObjectTierConfig,
    pub(super) work: NativeQueryWorkLimits,
    snapshots: Semaphore,
    readers: Semaphore,
    writers: Semaphore,
}

impl Storage {
    pub(crate) fn new(
        tier: &SinkObjectTierConfig,
        control: Arc<SsdObjectCache>,
        payload: Arc<SsdObjectCache>,
        work: Option<NativeQueryWorkLimits>,
    ) -> Self {
        let work = work.unwrap_or_else(|| NativeQueryWorkLimits::for_ram_budget(64 << 20, 1));
        let mut config = tier.tier;
        config.max_control_object_bytes = config
            .max_control_object_bytes
            .min(work.max_control_object_bytes as u64);
        // Keep append-tail pages within even the minimum control budget.
        config.groups_per_page = config.groups_per_page.min(32);
        Self {
            views: materialized::Registry::default(),
            // The inner counters continue to include all tier operations. This
            // second counter set measures just this component's share.
            objects: SharedTelemetryObjectStore::new(Arc::new(tier.store.clone())),
            control,
            payload,
            spool: tier.spool_directory.join("projections"),
            config,
            work,
            snapshots: Semaphore::new(work.max_control_object_bytes.min(Semaphore::MAX_PERMITS)),
            readers: Semaphore::new(1),
            writers: Semaphore::new(1),
        }
    }

    pub(crate) fn stats(&self) -> ObjectStoreStats {
        self.objects.stats()
    }

    pub(super) fn reader(&self) -> Result<SemaphorePermit<'_>, LokiApiError> {
        self.readers
            .try_acquire()
            .map_err(|_| LokiApiError::too_many_requests("projection read capacity in use"))
    }

    pub(super) fn writer(&self) -> Result<SemaphorePermit<'_>, LokiApiError> {
        self.writers
            .try_acquire()
            .map_err(|_| LokiApiError::too_many_requests("projection publication in progress"))
    }

    pub(crate) fn create(
        &self,
        tenant: &str,
        schema: &ProjectionSchema,
    ) -> Result<(), LokiApiError> {
        let _catalog = self.views.check_target(tenant, &schema.name)?;
        let _slot = self.writer()?;
        self.create_physical(tenant, schema, false)
    }

    pub(super) fn create_physical(
        &self,
        tenant: &str,
        schema: &ProjectionSchema,
        owned: bool,
    ) -> Result<(), LokiApiError> {
        schema.validate().map_err(api_error)?;
        let target = self
            .target(tenant, &schema.name, owned)
            .map_err(api_error)?;
        let definition = Definition {
            format: FORMAT,
            tenant: tenant.into(),
            schema: schema.clone(),
        };
        // S3 HEAD exposes a version token, not a portable content digest.
        // Carry the schema's digest in the immutable object and every index.
        let body = serde_json::to_vec(&definition).map_err(|_| api_error(corrupt()))?;
        let mut bytes = Vec::from(*blake3::hash(&body).as_bytes());
        bytes.extend_from_slice(&body);
        if bytes.len() > MAX_SCHEMA {
            return Err(api_error(invalid("projection schema is too large")));
        }
        let key = target.schema_key();
        if target.head(&key).map_err(api_error)?.is_some() {
            let (existing, _) = target.definition(tenant, &schema.name).map_err(api_error)?;
            if existing != *schema {
                return Err(api_error(invalid(
                    "projection already exists with a different schema",
                )));
            }
            return Ok(());
        }
        target
            .put_bytes_if_absent(&key, &bytes)
            .map_err(api_error)?;
        Ok(())
    }

    pub(super) fn exists(&self, tenant: &str, name: &str) -> Result<bool, LokiApiError> {
        let target = self.target(tenant, name, false).map_err(api_error)?;
        Ok(target
            .head(&target.schema_key())
            .map_err(api_error)?
            .is_some())
    }

    fn target(&self, tenant: &str, name: &str, owned: bool) -> TelemetryResult<TargetStore<'_>> {
        self.config.validate()?;
        validate_name(name)?;
        if tenant.is_empty() || tenant.len() > 1024 {
            return Err(invalid("expected a tenant of 1 to 1024 bytes"));
        }
        // Keep raw names out of object paths, including tenant separators.
        // Reserve a domain distinct from the numeric signal topics.
        let mut hasher = blake3::Hasher::new_derive_key(if owned {
            "shard-telemetry owned projection namespace v1"
        } else {
            "shard-telemetry projection namespace v1"
        });
        hasher.update(&(tenant.len() as u64).to_le_bytes());
        hasher.update(tenant.as_bytes());
        hasher.update(name.as_bytes());
        let digest = hasher.finalize();
        let mut topic = [0u8; 16];
        topic[..4].copy_from_slice(b"PROJ");
        topic[4..].copy_from_slice(&digest.as_bytes()[..12]);
        let mut id = [0u8; 4];
        id.copy_from_slice(&digest.as_bytes()[12..16]);
        let partition = TopicPartition::new(
            TopicId::new(u128::from_be_bytes(topic)),
            LogicalPartitionId::new(u32::from_be_bytes(id)),
        );
        let prefix = format!("{}/", crate::tier::catalog_namespace(SHARD, partition));
        Ok(TargetStore {
            inner: &self.objects,
            prefix,
            partition,
        })
    }

    pub(crate) fn append(
        &self,
        tenant: &str,
        name: &str,
        expected_generation: u64,
        batch: &ProjectionBatch,
    ) -> Result<ProjectionVersion, LokiApiError> {
        let _catalog = self.views.check_target(tenant, name)?;
        let _slot = self.writer()?;
        self.publish(
            tenant,
            name,
            materialized::Intent::Manual(expected_generation, &batch.columns),
            &batch.rows,
        )
        .map_err(api_error)
    }

    pub(super) fn publish(
        &self,
        tenant: &str,
        name: &str,
        intent: materialized::Intent<'_>,
        rows: &[Vec<ProjectionValue>],
    ) -> TelemetryResult<ProjectionVersion> {
        let target = self.target(tenant, name, intent.owned())?;
        // A trigger holds the directory guard from source commit through
        // publication. Its validated schema cannot change in this interval.
        let manual;
        let layout = match &intent {
            materialized::Intent::View { view, .. } => &view.layout,
            materialized::Intent::Manual(_, columns) => {
                let (schema, digest) = target.definition(tenant, name)?;
                manual = pack::bind(schema, digest, columns)?;
                &manual
            }
        };
        let partition = target.partition;
        let (mut tier, _) = TelemetryObjectTier::open_bounded(
            target,
            SHARD,
            partition,
            self.config,
            self.work.max_control_object_bytes,
        )?;
        let previous = version(&tier)?;
        if !intent.advance(&mut tier.view_positions, previous)? {
            return Ok(previous);
        }
        if let materialized::Intent::View { view, .. } = &intent {
            tier.view_cleanup = view.cleanup();
        }
        let Some(staged) = pack::stage(self, layout, rows, previous, tier.root().next_block_id)?
        else {
            if matches!(intent, materialized::Intent::View { .. }) {
                tier.publish_view_positions()?;
            }
            return Ok(previous);
        };
        let (source, _files) = staged;
        // CURRENT is the commit point. Retirement can be retried by the next
        // writer. Never report a cleanup failure as a failed append.
        tier.publish_sealed_group(source, None)?;
        version(&tier)
    }

    pub(crate) fn open(
        &self,
        tenant: &str,
        name: &str,
    ) -> Result<ProjectionSnapshot<'_>, LokiApiError> {
        match self.views.resolve(tenant, name)? {
            Some((physical, owned, logical)) => {
                self.open_physical(tenant, &physical, owned, Some(logical))
            }
            None => self.open_physical(tenant, name, false, None),
        }
    }

    pub(super) fn open_physical(
        &self,
        tenant: &str,
        name: &str,
        owned: bool,
        logical: Option<LogicalView>,
    ) -> Result<ProjectionSnapshot<'_>, LokiApiError> {
        let _read = self.reader()?;
        let target = self.target(tenant, name, owned).map_err(api_error)?;
        let (schema, digest) = target.definition(tenant, name).map_err(api_error)?;
        let summing = logical.as_ref().is_some_and(|view| view.summing);
        let logical = logical.map(|view| view.schema);
        let pin = || -> TelemetryResult<_> {
            let (tier, retained) = TelemetryObjectTier::open_bounded(
                target.clone(),
                SHARD,
                target.partition,
                self.config,
                self.work.max_control_object_bytes,
            )?;
            let version = version(&tier)?;
            for page in &tier.root().pages {
                target.check(&page.page_key)?;
                self.work.control(page.page_bytes)?;
            }
            let tail = tier
                .root()
                .pages
                .last()
                .map(|page| tier.load_page_cached(page, &self.control))
                .transpose()?;
            let lease = if summing {
                tier.pin_summing(tail.as_ref())?
            } else {
                None
            };
            Ok((tier, version, tail, retained, lease))
        };
        // A concurrent publish can replace CURRENT between HEAD and GET, or
        // retire the last page during discovery. Retry that bounded step once.
        let (tier, version, tail, retained, lease) = pin().or_else(|_| pin()).map_err(api_error)?;
        // Charge pinned roots, tail groups and schema storage together across
        // live snapshots. Count shared decoded cache entries conservatively.
        let mut bytes = retained
            .saturating_add(size_of::<ProjectionSnapshot>())
            .saturating_add(lease.as_ref().map_or(0, crate::tier::SummingLease::charge))
            .saturating_add(target.prefix.capacity())
            .saturating_add(schema.name.capacity())
            .saturating_add(schema.columns.capacity() * size_of::<ProjectionColumn>());
        for column in &schema.columns {
            bytes = bytes.saturating_add(column.name.capacity());
        }
        if let Some(logical) = &logical {
            bytes = bytes
                .saturating_add(logical.name.capacity())
                .saturating_add(logical.columns.capacity() * size_of::<ProjectionColumn>());
            for column in &logical.columns {
                bytes = bytes.saturating_add(column.name.capacity());
            }
        }
        if let Some(page) = &tail {
            bytes = bytes
                .saturating_add(size_of::<CatalogPage>())
                .saturating_add(page.topic_id.capacity())
                .saturating_add(page.groups.capacity() * size_of::<crate::CatalogGroupEntry>());
            for entry in &page.groups {
                bytes = bytes
                    .saturating_add(entry.manifest_key.capacity())
                    .saturating_add(entry.manifest_checksum.capacity());
            }
        }
        let exhausted = || LokiApiError::too_many_requests("projection snapshot capacity in use");
        let slot = self
            .snapshots
            .try_acquire_many(u32::try_from(bytes).map_err(|_| exhausted())?)
            .map_err(|_| exhausted())?;
        Ok(ProjectionSnapshot {
            storage: self,
            logical,
            schema,
            digest,
            version,
            tier,
            tail,
            _summing: lease,
            _slot: slot,
        })
    }
}

fn version(tier: &TelemetryObjectTier<TargetStore<'_>>) -> TelemetryResult<ProjectionVersion> {
    let root = tier.root();
    match tier.durable_checkpoint() {
        None if root.pages.is_empty()
            && root.generation == tier.view_base_generation.unwrap_or_default() =>
        {
            Ok(ProjectionVersion {
                generation: root.generation,
                rows: 0,
            })
        }
        Some(checkpoint)
            if checkpoint.next_placement_sequence == root.generation
                && checkpoint.next_offset > 0
                && root.pages.first().is_some_and(|page| {
                    page.page_sequence == 0
                        && page.first_offset == 0
                        && page.first_group_sequence.checked_sub(1)
                            == Some(tier.view_base_generation.unwrap_or_default())
                })
                && root.pages.last().is_some_and(|page| {
                    page.last_group_sequence == root.generation
                        && page.last_offset.checked_add(1) == Some(checkpoint.next_offset)
                }) =>
        {
            Ok(ProjectionVersion {
                generation: root.generation,
                rows: checkpoint.next_offset,
            })
        }
        _ => Err(corrupt()),
    }
}

/// Fence even catalog-provided artifact and retirement keys to a single
/// target. In particular a corrupt reference cannot cause a source GET.
#[derive(Clone)]
pub(super) struct TargetStore<'a> {
    inner: &'a SharedTelemetryObjectStore,
    prefix: String,
    partition: TopicPartition,
}

impl TargetStore<'_> {
    pub(super) fn check(&self, key: &str) -> TelemetryResult<()> {
        crate::tier::validate_object_key(key)?;
        if !key.starts_with(&self.prefix) {
            return Err(corrupt());
        }
        Ok(())
    }

    fn schema_key(&self) -> String {
        format!("{}SCHEMA", self.prefix)
    }

    fn definition(
        &self,
        tenant: &str,
        name: &str,
    ) -> TelemetryResult<(ProjectionSchema, [u8; 32])> {
        let key = self.schema_key();
        let metadata = self
            .head(&key)?
            .ok_or_else(|| invalid("unknown named projection"))?;
        let bytes = self.get(&key, MAX_SCHEMA as u64)?;
        let (expected, body) = bytes.split_first_chunk::<32>().ok_or_else(corrupt)?;
        let digest = blake3::hash(body);
        if bytes.len() as u64 != metadata.bytes || digest.as_bytes() != expected {
            return Err(corrupt());
        }
        let definition: Definition = serde_json::from_slice(body).map_err(|_| corrupt())?;
        if definition.format != FORMAT
            || definition.tenant != tenant
            || definition.schema.name != name
        {
            return Err(corrupt());
        }
        definition.schema.validate().map_err(|_| corrupt())?;
        Ok((definition.schema, *digest.as_bytes()))
    }
}

impl TelemetryObjectStore for TargetStore<'_> {
    fn put_bytes_if_absent(&self, key: &str, bytes: &[u8]) -> TelemetryResult<ObjectMetadata> {
        self.check(key)?;
        self.inner.put_bytes_if_absent(key, bytes)
    }

    fn put_file_if_absent(&self, key: &str, path: &Path) -> TelemetryResult<ObjectMetadata> {
        self.check(key)?;
        self.inner.put_file_if_absent(key, path)
    }

    fn get(&self, key: &str, max: u64) -> TelemetryResult<Vec<u8>> {
        self.check(key)?;
        self.inner.get(key, max)
    }

    fn get_range(&self, key: &str, range: Range<u64>) -> TelemetryResult<Vec<u8>> {
        self.check(key)?;
        self.inner.get_range(key, range)
    }

    fn head(&self, key: &str) -> TelemetryResult<Option<ObjectMetadata>> {
        self.check(key)?;
        self.inner.head(key)
    }

    fn delete(&self, key: &str) -> TelemetryResult<()> {
        self.check(key)?;
        if key.ends_with("/SCHEMA") || key.ends_with("/CURRENT") {
            return Err(corrupt());
        }
        self.inner.delete(key)
    }

    fn compare_and_swap(
        &self,
        key: &str,
        expected: Option<&str>,
        bytes: &[u8],
    ) -> TelemetryResult<ObjectMetadata> {
        self.check(key)?;
        self.inner.compare_and_swap(key, expected, bytes)
    }
}
