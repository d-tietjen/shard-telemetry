//! Physical target isolation, immutable schema discovery and generation ownership.

use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

use shard_stream_core::{LogicalPartitionId, ShardId, TopicId, TopicPartition};
use tokio::sync::Semaphore;

use super::*;
use crate::{
    NativeQueryWorkLimits, ObjectMetadata, ObjectStoreStats, ObjectTierConfig,
    SharedTelemetryObjectStore, SinkObjectTierConfig, SsdObjectCache, TelemetryObjectStore,
};

mod alter;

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
    #[serde(default, skip_serializing_if = "ColumnDefaults::is_empty")]
    defaults: ColumnDefaults,
}

impl ProjectionSchema {
    // Pinned roots also retain their decoded schema and literal defaults.
    // Use the same charge when publishing a replacement and opening it.
    fn prepare_snapshot(
        &self,
        defaults: &ColumnDefaults,
        tier: &mut TelemetryObjectTier<TargetStore<'_>>,
    ) -> usize {
        let mut bytes = size_of::<ProjectionSnapshot>()
            .saturating_add(tier.object_store().prefix.capacity())
            .saturating_add(self.name.capacity())
            .saturating_add(self.columns.capacity() * size_of::<ProjectionColumn>());
        for column in &self.columns {
            bytes = bytes.saturating_add(column.name.capacity());
        }
        for (name, default) in defaults {
            bytes = bytes
                .saturating_add(name.capacity())
                .saturating_add(size_of::<(String, ProjectionValue)>() * 12);
            if let ProjectionValue::String(text) = default {
                bytes = bytes.saturating_add(text.capacity());
            }
        }
        let refresh = tier.object_store().opening.is_some();
        if tier.projection_schema_revision.is_some() || refresh {
            // A TO alias can expose every stored field. Its name and fields
            // are independent of the physical definition in the reader.
            let alias = self.columns.iter().fold(MAX_NAME, |size, column| {
                size.saturating_add(size_of::<ProjectionColumn>())
                    .saturating_add(column.name.len())
            });
            let lease = if refresh && self.name.starts_with("refresh_") {
                crate::tier::SummingLease::BYTES
            } else {
                0
            };
            tier.reserve_projection_snapshot(bytes.saturating_add(alias).saturating_add(lease));
        }
        bytes
    }
}

impl Definition {
    // S3 HEAD exposes a version token. Bind the content digest to each
    // immutable definition and packed index.
    fn encode(&self, limit: usize) -> Result<([u8; 32], Vec<u8>), LokiApiError> {
        let body = serde_json::to_vec(self).map_err(|_| api_error(corrupt()))?;
        if body.len().saturating_add(32) > MAX_SCHEMA.min(limit) {
            return Err(api_error(invalid("projection schema is too large")));
        }
        let digest = *blake3::hash(&body).as_bytes();
        let mut bytes = Vec::with_capacity(32 + body.len());
        bytes.extend_from_slice(&digest);
        bytes.extend_from_slice(&body);
        Ok((digest, bytes))
    }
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
            defaults: ColumnDefaults::default(),
        };
        let (_, bytes) = definition.encode(self.work.max_control_object_bytes)?;
        let key = target.schema_key();
        if target.head(&key).map_err(api_error)?.is_some() {
            let existing = self.open_physical(tenant, &schema.name, owned, None)?;
            if existing.schema() != schema {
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

    #[cfg(test)]
    pub(crate) fn transactions_for_test(
        &self,
        tenant: &str,
        name: &str,
    ) -> TelemetryResult<String> {
        Ok(format!(
            "{}transactions",
            self.target(tenant, name, false)?.prefix
        ))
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
            opening: (owned && name.starts_with("refresh_")).then(OnceLock::new),
            prefix,
            partition,
        })
    }

    // Read the selected root under the writer permit. Reconciliation needs
    // only the committed positions, never schema objects or payload pages.
    pub(super) fn publication_root(
        &self,
        tenant: &str,
        name: &str,
        owned: bool,
    ) -> TelemetryResult<(TelemetryObjectTier<TargetStore<'_>>, ProjectionVersion)> {
        let target = self.target(tenant, name, owned)?;
        let partition = target.partition;
        let (tier, _) = TelemetryObjectTier::open_bounded(
            target,
            SHARD,
            partition,
            self.config,
            self.work.max_control_object_bytes,
        )?;
        let previous = version(&tier, owned)?;
        Ok((tier, previous))
    }

    pub(super) fn publish(
        &self,
        tenant: &str,
        name: &str,
        intent: materialized::Intent<'_>,
        rows: &[Vec<ProjectionValue>],
    ) -> TelemetryResult<(ProjectionVersion, bool)> {
        let (mut tier, previous) = self.publication_root(tenant, name, intent.owned())?;
        // An attached trigger holds the catalog guard while publishing.
        // Its layout stays valid until a detach and subsequent attachment.
        let supplied;
        let supplied_defaults;
        let (layout, defaults) = match &intent {
            materialized::Intent::View { view, .. } | materialized::Intent::Populate(view) => {
                if tier
                    .projection_schema_revision
                    .is_some_and(|digest| digest != view.layout.digest)
                {
                    return Err(corrupt());
                }
                (&view.layout, &view.defaults)
            }
            materialized::Intent::Manual(_, columns)
            | materialized::Intent::Backfill(_, columns) => {
                let (definition, digest) = tier.object_store().definition(
                    tenant,
                    name,
                    tier.projection_schema_revision,
                )?;
                supplied = pack::bind(definition.schema, digest, columns)?;
                supplied_defaults = definition.defaults;
                (&supplied, &supplied_defaults)
            }
        };
        if !intent.advance(&mut tier.view_positions, previous)? {
            return Ok((previous, false));
        }
        if let materialized::Intent::View { view, .. } = &intent {
            tier.view_cleanup = view.cleanup();
        }
        if tier.projection_schema_revision.is_some() {
            layout.schema.prepare_snapshot(defaults, &mut tier);
        }
        let Some(staged) = pack::stage(self, layout, rows, previous, tier.root().next_block_id)?
        else {
            if matches!(
                intent,
                materialized::Intent::View { .. } | materialized::Intent::Populate(_)
            ) {
                tier.publish_view_positions()?;
            }
            return Ok((previous, false));
        };
        let (source, _files) = staged;
        // CURRENT is the commit point. Retirement can be retried by the next
        // writer. Never report a cleanup failure as a failed append.
        tier.publish_sealed_group(source, None)?;
        Ok((version(&tier, intent.owned())?, true))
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
        let summing = logical.as_ref().is_some_and(|view| view.summing);
        let _read = self.reader()?;
        self.pin_physical(
            tenant,
            name,
            owned,
            logical.map(|view| view.schema),
            summing,
        )
    }

    // The caller holds a foreground permit or the single refresh slot.
    // Both logical and physical scans charge the leases they retain.
    pub(super) fn pin_physical(
        &self,
        tenant: &str,
        name: &str,
        owned: bool,
        logical: Option<ProjectionSchema>,
        summing: bool,
    ) -> Result<ProjectionSnapshot<'_>, LokiApiError> {
        let mut target = self.target(tenant, name, owned).map_err(api_error)?;
        let replacement = target.opening.is_some();
        // The history owner confirms the exact opening bytes as well.
        // APPEND keeps all groups, so it never takes a replacement lease.
        if owned && logical.is_none() && name.starts_with("history_") {
            target.opening = Some(OnceLock::new());
        }
        let pin = || -> TelemetryResult<_> {
            let (tier, retained) = TelemetryObjectTier::open_bounded(
                target.clone(),
                SHARD,
                target.partition,
                self.config,
                self.work.max_control_object_bytes,
            )?;
            let version = version(&tier, owned)?;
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
            let (definition, digest) =
                target.definition(tenant, name, tier.projection_schema_revision)?;
            let lease = if replacement {
                tier.pin_refresh(tail.as_ref())?
            } else if summing {
                tier.pin_summing(tail.as_ref())?
            } else {
                None
            };
            Ok((tier, version, tail, retained, lease, definition, digest))
        };
        // A concurrent publish can replace CURRENT between HEAD and GET, or
        // retire the last page during discovery. Retry that bounded step once.
        let (mut tier, version, tail, retained, lease, definition, digest) =
            pin().or_else(|_| pin()).map_err(api_error)?;
        // Charge pinned roots, tail groups and schema storage together across
        // live snapshots. Count shared decoded cache entries conservatively.
        let mut bytes = retained
            .saturating_add(
                definition
                    .schema
                    .prepare_snapshot(&definition.defaults, &mut tier),
            )
            .saturating_add(lease.as_ref().map_or(0, crate::tier::SummingLease::charge));
        let Definition {
            schema, defaults, ..
        } = definition;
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
            defaults,
            digest,
            version,
            tier,
            tail,
            _summing: lease,
            _slot: slot,
        })
    }
}

fn version(
    tier: &TelemetryObjectTier<TargetStore<'_>>,
    owned: bool,
) -> TelemetryResult<ProjectionVersion> {
    // Only external schema changes and owned consolidations reset row offsets.
    // A missing schema pointer must never silently select the original layout.
    if tier.projection_schema_revision.is_some() != (!owned && tier.view_base_generation.is_some())
    {
        return Err(corrupt());
    }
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
    opening: Option<OnceLock<blake3::Hash>>,
    prefix: String,
    partition: TopicPartition,
}

impl TargetStore<'_> {
    pub(super) fn opening_digest(&self) -> Option<blake3::Hash> {
        self.opening.as_ref()?.get().copied()
    }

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

    fn revision_key(&self, digest: [u8; 32]) -> String {
        format!(
            "{}-{}",
            self.schema_key(),
            blake3::Hash::from_bytes(digest).to_hex()
        )
    }

    fn definition(
        &self,
        tenant: &str,
        name: &str,
        revision: Option<[u8; 32]>,
    ) -> TelemetryResult<(Definition, [u8; 32])> {
        let key = revision.map_or_else(|| self.schema_key(), |hash| self.revision_key(hash));
        let metadata = self
            .head(&key)?
            .ok_or_else(|| invalid("unknown named projection"))?;
        let bytes = self.get(&key, MAX_SCHEMA as u64)?;
        let (expected, body) = bytes.split_first_chunk::<32>().ok_or_else(corrupt)?;
        let digest = blake3::hash(body);
        if bytes.len() as u64 != metadata.bytes
            || digest.as_bytes() != expected
            || revision.is_some_and(|hash| &hash != expected)
        {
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
        for (name, value) in &definition.defaults {
            let i = definition.schema.index(name).map_err(|_| corrupt())?;
            if !value.valid_for(&definition.schema.columns[i]) {
                return Err(corrupt());
            }
        }
        Ok((definition, *digest.as_bytes()))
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
        let bytes = self.inner.get(key, max)?;
        // A fresh tier verifies these bytes during discovery. Keep its exact
        // selection for receipt checks, even across later CAS readbacks.
        if let Some(opening) = &self.opening
            && key.ends_with("/CURRENT")
        {
            opening.get_or_init(|| blake3::hash(&bytes));
        }
        Ok(bytes)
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
        if key.ends_with("/SCHEMA") || key.contains("/SCHEMA-") || key.ends_with("/CURRENT") {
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
