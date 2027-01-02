use std::sync::atomic::{AtomicBool, AtomicUsize};

use rayon::{ThreadPool, ThreadPoolBuilder, prelude::*};

use super::catalog_recovery_publication::{
    CatalogPublicationBudget, CatalogRecoveryReservation, RecoveryCharge,
};
use super::*;

const MAX_STARTUP_PROBES: usize = 16;
type OpenedCatalog = (
    TopicPartition,
    TelemetryObjectTier<SharedTelemetryObjectStore>,
);

/// Shares a bounded metadata reader across every stripe of one sink startup.
pub(crate) struct CatalogStartup {
    store: SharedTelemetryObjectStore,
    pool: Option<ThreadPool>,
    recovery: Option<CatalogRecoveryBudget>,
    publication_budget: Option<Arc<CatalogPublicationBudget>>,
    max_published_page_bytes: Option<u64>,
    requests: AtomicUsize,
    list_requests: AtomicUsize,
    remote_checkpoint: AtomicBool,
    listing_unavailable: AtomicBool,
    active: AtomicUsize,
    peak: AtomicUsize,
}

impl CatalogStartup {
    pub(crate) fn new(
        store: SharedTelemetryObjectStore,
        partitions: usize,
    ) -> TelemetryResult<Self> {
        let threads = partitions.min(MAX_STARTUP_PROBES);
        let pool = (threads > 1)
            .then(|| {
                ThreadPoolBuilder::new()
                    .num_threads(threads)
                    .thread_name(|index| format!("telemetry-catalog-open-{index}"))
                    .build()
                    .map_err(|error| {
                        TelemetryError::StorageIo(format!("start catalog readers: {error}"))
                    })
            })
            .transpose()?;
        Ok(Self {
            store,
            pool,
            recovery: None,
            publication_budget: None,
            max_published_page_bytes: None,
            requests: AtomicUsize::new(0),
            list_requests: AtomicUsize::new(0),
            remote_checkpoint: AtomicBool::new(false),
            listing_unavailable: AtomicBool::new(false),
            active: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
        })
    }

    /// Keeps new catalog pages within the owning reader's control-object limit.
    pub(crate) fn with_query_work_limits(
        mut self,
        work: Option<crate::NativeQueryWorkLimits>,
    ) -> Self {
        self.max_published_page_bytes =
            work.map(|limits| u64::try_from(limits.max_control_object_bytes).unwrap_or(u64::MAX));
        self
    }

    pub(crate) fn with_recovery_limit(
        mut self,
        max_bytes: usize,
        namespaces: usize,
    ) -> TelemetryResult<Self> {
        let recovery = CatalogRecoveryBudget::new(max_bytes, namespaces)?;
        self.publication_budget = Some(recovery.publication_budget());
        self.recovery = Some(recovery);
        Ok(self)
    }

    fn head(&self, key: &str) -> TelemetryResult<Option<ObjectMetadata>> {
        self.requests.fetch_add(1, Ordering::Relaxed);
        let active = self.active.fetch_add(1, Ordering::Relaxed) + 1;
        self.peak.fetch_max(active, Ordering::Relaxed);
        let result = self.store.head(key);
        self.active.fetch_sub(1, Ordering::Relaxed);
        result
    }

    pub(crate) fn report(&self) {
        // Serialized recovery can issue additional requests outside the probe pool.
        eprintln!(
            "catalog startup probes: requests={} peak_in_flight={} lists={}",
            self.requests.load(Ordering::Relaxed) + self.list_requests.load(Ordering::Relaxed),
            self.peak.load(Ordering::Relaxed),
            self.list_requests.load(Ordering::Relaxed),
        );
    }

    fn discover(
        &self,
        shard_id: ShardId,
        partitions: &[TopicPartition],
        max_control_bytes: u64,
    ) -> TelemetryResult<Option<u128>> {
        let (Some(store), Some(recovery), Some(&first)) = (
            self.store.fresh_catalog_reader(),
            &self.recovery,
            partitions.first(),
        ) else {
            return Ok(None);
        };
        if !self.remote_checkpoint.load(Ordering::Relaxed)
            || self.listing_unavailable.load(Ordering::Relaxed)
            || max_control_bytes.min(self.max_published_page_bytes.unwrap_or(u64::MAX))
                < crate::S3ObjectStore::DISCOVERY_PAGE_BYTES
            || partitions.len() < crate::S3ObjectStore::MIN_DISCOVERY_PARTITIONS as usize
            || partitions
                .iter()
                .any(|p| p.topic_id != first.topic_id || p.partition_id.get() >= u128::BITS)
            || recovery
                .check(crate::S3ObjectStore::DISCOVERY_SCRATCH, "catalog listing")
                .is_err()
        {
            return Ok(None);
        }
        let namespace = catalog_namespace(shard_id, first);
        let Some((topic, _)) = namespace.rsplit_once('/') else {
            return Ok(None);
        };
        let (requests, mask) = store.catalog_partitions(topic)?;
        self.list_requests.fetch_add(requests, Ordering::Relaxed);
        if mask.is_none() {
            // Avoid repeating a failed discovery on every remaining topic.
            self.listing_unavailable.store(true, Ordering::Relaxed);
        }
        Ok(mask)
    }

    pub(crate) fn open<'a>(
        &'a self,
        shard_id: ShardId,
        partitions: &'a [TopicPartition],
        config: ObjectTierConfig,
    ) -> TelemetryResult<impl Iterator<Item = TelemetryResult<OpenedCatalog>> + 'a> {
        config.validate()?;
        let discovered = self.discover(shard_id, partitions, config.max_control_object_bytes)?;
        // Source attachment comes later. Validate one root and transaction at
        // a time, leaving all object-store mutations to the admitted writer.
        Ok(partitions
            .chunks(MAX_STARTUP_PROBES)
            .flat_map(move |chunk| {
                let probe = |partition: TopicPartition| {
                    let namespace = catalog_namespace(shard_id, partition);
                    let head = match discovered {
                        Some(mask) if mask & (1u128 << partition.partition_id.get()) == 0 => {
                            CatalogHead::Unpublished { pending: None }
                        }
                        Some(_) => CatalogHead::read_discovered(&namespace, |key| self.head(key))?,
                        None => CatalogHead::read(&namespace, |key| self.head(key))?,
                    };
                    Ok::<_, TelemetryError>((partition, namespace, head))
                };
                match &self.pool {
                    // No network operations to dispatch in a completely empty topic.
                    Some(pool) if discovered != Some(0) => {
                        pool.install(|| chunk.par_iter().copied().map(probe).collect())
                    }
                    _ => chunk.iter().copied().map(probe).collect::<Vec<_>>(),
                }
            })
            .map(move |probe| {
                let (partition, namespace, head) = probe?;
                let before = self
                    .recovery
                    .as_ref()
                    .map(CatalogRecoveryBudget::begin_catalog);
                let (mut tier, pending) = TelemetryObjectTier::open_from_head(
                    self.store.clone(),
                    shard_id,
                    partition,
                    config,
                    namespace,
                    head,
                    self.recovery.as_ref(),
                )?;
                if let Some(metadata) = pending {
                    // A selected signal root is sufficient for a reader. The
                    // publisher can still own or replace PENDING while discovery
                    // runs. Only a writer needs its current body.
                    if tier.signal_partition() && tier.current_root_key.is_some() {
                        tier.validate_pending_metadata(&metadata)?;
                    } else {
                        tier.recover_pending_from_head(
                            &tier.pending_key(),
                            Some(metadata),
                            self.recovery.as_ref(),
                            PendingAction::Inspect,
                        )?;
                    }
                    tier.pending_on_open = true;
                }
                if let (Some(recovery), Some(budget), Some(before)) =
                    (&self.recovery, &self.publication_budget, before)
                {
                    tier.recovery_reservation = Some(CatalogRecoveryReservation::new(
                        Arc::clone(budget),
                        recovery.catalog_charge(before),
                    )?);
                }
                tier.max_published_page_bytes = self.max_published_page_bytes;
                if tier.durable_checkpoint().is_some_and(|c| c.next_offset > 0) {
                    self.remote_checkpoint.store(true, Ordering::Relaxed);
                }
                Ok((partition, tier))
            }))
    }

    pub(crate) fn metric_recovery_state(
        &self,
        tier: &mut TelemetryObjectTier<SharedTelemetryObjectStore>,
        cache: &SsdObjectCache,
    ) -> TelemetryResult<Option<Vec<u8>>> {
        let Some(recovery) = &self.recovery else {
            let Some(entry) = tier.latest_group_cached(cache)? else {
                return Ok(None);
            };
            let manifest = tier.load_group_cached(&entry, cache)?;
            let artifact = manifest
                .artifact(TierArtifactKind::QueryIndex)
                .ok_or_else(missing_metric_recovery_index)?;
            let bytes =
                tier.read_artifact_cached(artifact, tier.config.max_group_payload_bytes, cache)?;
            return decode_signal_recovery_state(&bytes, TelemetrySignal::Metrics).map(Some);
        };
        Self::bounded_metric_state(tier, recovery)
    }

    pub(super) fn bounded_metric_state(
        tier: &mut TelemetryObjectTier<SharedTelemetryObjectStore>,
        recovery: &CatalogRecoveryBudget,
    ) -> TelemetryResult<Option<Vec<u8>>> {
        let Some(reference) = tier.root.pages.last() else {
            return Ok(None);
        };
        let before = recovery.begin_catalog();
        let entry = {
            let bytes = recovery.read_control(
                &tier.store,
                &reference.page_key,
                reference.page_bytes,
                tier.config.max_control_object_bytes,
                "catalog page",
            )?;
            recovery.check_json(&bytes, "catalog page")?;
            tier.decode_page(reference, &bytes)?.groups.pop()
        };
        let Some(entry) = entry else {
            return Ok(None);
        };
        let artifact = {
            let bytes = recovery.read_control(
                &tier.store,
                &entry.manifest_key,
                entry.manifest_bytes,
                tier.config.max_control_object_bytes,
                "group manifest",
            )?;
            let manifest = if entry.has_compact_manifest() {
                verify_expected_object(
                    &bytes,
                    entry.manifest_bytes,
                    &entry.manifest_checksum,
                    "group manifest",
                )?;
                let charge = compact_manifest::recovery_scratch(&entry, &bytes)?
                    .saturating_add(bytes.capacity().saturating_sub(bytes.len()));
                recovery.check(charge, "group manifest")?;
                compact_manifest::load(tier, &entry, &bytes, false)?
            } else {
                recovery.check_json(&bytes, "group manifest")?;
                tier.decode_group(&entry, &bytes)?
            };
            manifest
                .artifacts
                .into_iter()
                .find(|artifact| artifact.kind == TierArtifactKind::QueryIndex)
                .ok_or_else(missing_metric_recovery_index)?
        };
        let bytes = recovery.read_control(
            &tier.store,
            &artifact.object_key,
            artifact.bytes,
            tier.config.max_control_object_bytes,
            "metric recovery index",
        )?;
        verify_expected_object(&bytes, artifact.bytes, &artifact.checksum, "group artifact")?;
        let state = decode_signal_recovery_state(&bytes, TelemetrySignal::Metrics)?;
        drop(bytes);
        recovery.retain_metric_accumulators(&state)?;
        if let Some(reservation) = &mut tier.recovery_reservation {
            reservation.set_opened_metric(recovery.catalog_charge(before))?;
        }
        Ok(Some(state))
    }
}

fn missing_metric_recovery_index() -> TelemetryError {
    TelemetryError::CorruptTier("metric group has no recovery index".into())
}

enum CatalogHead {
    Published(ObjectMetadata),
    // Dynamic discovery needs only the selected generation. A writer
    // checks the live transaction separately before publishing.
    SelectedOnly(ObjectMetadata),
    Unpublished { pending: Option<ObjectMetadata> },
}

enum PendingAction<'a> {
    /// Check the transaction and lease without modifying the archive.
    Inspect,
    /// Recover the exact keys while holding writer ownership.
    Recover,
    /// Replace an already selected marker with a conditional write.
    Replace(Option<&'a mut RefreshReceipt>),
    /// A detached maintainer may only replace an already settled marker.
    Maintenance,
}

impl CatalogHead {
    fn read_discovered(
        namespace: &str,
        head: impl Fn(&str) -> TelemetryResult<Option<ObjectMetadata>>,
    ) -> TelemetryResult<Self> {
        let observed = Self::read(namespace, &head)?;
        // The prefix could have contained only PENDING when listed. If a
        // writer selects CURRENT and removes PENDING between the probes,
        // do not report this known namespace as empty.
        if matches!(observed, Self::Unpublished { .. })
            && let Some(current) = head(&format!("{namespace}/CURRENT"))?
        {
            return Ok(Self::Published(current));
        }
        Ok(observed)
    }

    fn read(
        namespace: &str,
        head: impl Fn(&str) -> TelemetryResult<Option<ObjectMetadata>>,
    ) -> TelemetryResult<Self> {
        match head(&format!("{namespace}/CURRENT"))? {
            Some(current) => Ok(Self::Published(current)),
            None => Ok(Self::Unpublished {
                pending: head(&format!("{namespace}/PENDING"))?,
            }),
        }
    }
}

impl<S: TelemetryObjectStore> TelemetryObjectTier<S> {
    /// Opens the current partition catalog without listing object storage.
    ///
    /// This low-level writer open recovers `PENDING` and reclaims expired
    /// objects. Embedded and standalone discovery defer that work until a
    /// writer is attached. Pages, manifests and payloads are checked lazily.
    pub fn open(
        store: S,
        shard_id: ShardId,
        partition: TopicPartition,
        config: ObjectTierConfig,
    ) -> TelemetryResult<Self> {
        config.validate()?;
        let namespace = catalog_namespace(shard_id, partition);
        let head = CatalogHead::read(&namespace, |key| store.head(key))?;
        let (mut tier, pending) =
            Self::open_from_head(store, shard_id, partition, config, namespace, head, None)?;
        if let Some(metadata) = pending {
            tier.recover_pending_from_head(
                &tier.pending_key(),
                Some(metadata),
                None,
                PendingAction::Recover,
            )?;
        }
        tier.reclaim_retired_objects()?;
        Ok(tier)
    }

    /// Discover a dynamic namespace under the same catalog budget as startup.
    /// Readers may observe CURRENT while a concurrent writer owns PENDING.
    /// Only publication recovers that marker and reclaims retired objects.
    pub(crate) fn open_bounded(
        store: S,
        shard_id: ShardId,
        partition: TopicPartition,
        config: ObjectTierConfig,
        max_bytes: usize,
    ) -> TelemetryResult<(Self, usize)> {
        config.validate()?;
        let recovery = CatalogRecoveryBudget::new(max_bytes, 1)?;
        let budget = recovery.publication_budget();
        let before = recovery.begin_catalog();
        let namespace = catalog_namespace(shard_id, partition);
        let head = match store.head(&format!("{namespace}/CURRENT"))? {
            Some(current) => CatalogHead::SelectedOnly(current),
            None => CatalogHead::Unpublished { pending: None },
        };
        let (mut tier, _) = Self::open_from_head(
            store,
            shard_id,
            partition,
            config,
            namespace,
            head,
            Some(&recovery),
        )?;
        let charge = recovery.catalog_charge(before);
        tier.recovery_reservation = Some(CatalogRecoveryReservation::new(budget, charge)?);
        tier.max_published_page_bytes = Some(config.max_control_object_bytes);
        Ok((tier, before.saturating_add(charge.retained)))
    }

    fn open_from_head(
        store: S,
        shard_id: ShardId,
        partition: TopicPartition,
        config: ObjectTierConfig,
        namespace: String,
        head: CatalogHead,
        recovery: Option<&CatalogRecoveryBudget>,
    ) -> TelemetryResult<(Self, Option<ObjectMetadata>)> {
        let (current_metadata, probe_pending) = match head {
            CatalogHead::Published(current) => (current, true),
            CatalogHead::SelectedOnly(current) => (current, false),
            CatalogHead::Unpublished { pending } => {
                let tier = Self {
                    store,
                    shard_id,
                    partition,
                    namespace,
                    config,
                    max_published_page_bytes: None,
                    legacy_manifest_writes: false,
                    pending_on_open: false,
                    committed_marker: None,
                    object_writer: None,
                    root: Arc::new(CatalogRoot::empty(shard_id, partition)),
                    current_root_key: None,
                    current_version: None,
                    checkpoint_override: None,
                    view_positions: None,
                    view_base_generation: None,
                    view_rewrite_generation: None,
                    projection_schema_revision: None,
                    retired_leases: HashMap::new(),
                    view_cleanup: None,
                    deferred_selection: None,
                    sealed_retry: None,
                    owned_stage: None,
                    unsettled_stages: 0,
                    delayed_uploads: Default::default(),
                    recovery_reservation: None,
                };
                if let Some(recovery) = recovery {
                    recovery.retain_root(&tier)?;
                }
                return Ok((tier, pending));
            }
        };
        let current_key = format!("{namespace}/CURRENT");
        if current_metadata.bytes > POINTER_READ_LIMIT {
            return Err(TelemetryError::CorruptTier(
                "catalog CURRENT pointer exceeds its read limit".into(),
            ));
        }
        let pointer_bytes = match recovery {
            Some(recovery) => recovery.read_control(
                &store,
                &current_key,
                current_metadata.bytes,
                POINTER_READ_LIMIT,
                "catalog CURRENT",
            )?,
            None => store.get(&current_key, POINTER_READ_LIMIT)?,
        };
        verify_bytes_metadata(&pointer_bytes, &current_metadata, "catalog CURRENT")?;
        if let Some(recovery) = recovery {
            recovery.check_json(&pointer_bytes, "catalog CURRENT")?;
        }
        let selection: CatalogSelection = decode_json(&pointer_bytes, "catalog CURRENT")?;
        drop(pointer_bytes);
        let root =
            Self::read_catalog_root(&store, shard_id, partition, config, &selection, recovery)?;
        let current_root_key = selection
            .selected_root_key()
            .is_some()
            .then_some(selection.pointer.root_key);
        let tier = Self {
            store,
            shard_id,
            partition,
            namespace,
            config,
            max_published_page_bytes: None,
            legacy_manifest_writes: false,
            pending_on_open: false,
            committed_marker: None,
            object_writer: None,
            root: Arc::new(root),
            current_root_key,
            current_version: Some(current_metadata.version_token),
            checkpoint_override: selection.checkpoint_override,
            view_positions: selection.view_positions,
            view_base_generation: selection.view_base_generation,
            view_rewrite_generation: selection.view_rewrite_generation,
            projection_schema_revision: selection.projection_schema_revision,
            retired_leases: HashMap::new(),
            view_cleanup: None,
            deferred_selection: None,
            sealed_retry: None,
            owned_stage: None,
            unsettled_stages: 0,
            delayed_uploads: Default::default(),
            recovery_reservation: None,
        };
        if let Some(recovery) = recovery {
            recovery.retain_root(&tier)?;
        }
        // Root decode and retention already account for the retired keys.
        // Discovery never builds a second list. The writer filters it in place.
        let pending = if probe_pending {
            tier.store.head(&tier.pending_key())?
        } else {
            None
        };
        Ok((tier, pending))
    }

    pub(super) fn read_catalog_root(
        store: &S,
        shard_id: ShardId,
        partition: TopicPartition,
        config: ObjectTierConfig,
        selection: &CatalogSelection,
        recovery: Option<&CatalogRecoveryBudget>,
    ) -> TelemetryResult<CatalogRoot> {
        let pointer = &selection.pointer;
        if let Some(fence) = &selection.fence {
            let projection = selection.selected_projection(partition);
            if (!projection && !CatalogSelection::signal_partition(partition))
                || fence.len() != 32
                || !fence.bytes().all(|byte| byte.is_ascii_hexdigit())
            {
                return Err(TelemetryError::CorruptTier("invalid catalog fence".into()));
            }
            if pointer.generation == 0 {
                let (mut expected, _) =
                    CatalogSelection::empty_fence(shard_id, partition, fence.clone())?;
                if projection {
                    expected
                        .view_positions
                        .clone_from(&selection.view_positions);
                }
                if selection != &expected {
                    return Err(TelemetryError::CorruptTier(
                        "invalid empty catalog fence".into(),
                    ));
                }
            }
        }
        pointer.validate()?;
        let root_bytes = match recovery {
            Some(recovery) => recovery.read_control(
                store,
                &pointer.root_key,
                pointer.root_bytes,
                config.max_control_object_bytes,
                "catalog root",
            )?,
            None => store.get(&pointer.root_key, config.max_control_object_bytes)?,
        };
        verify_expected_object(
            &root_bytes,
            pointer.root_bytes,
            &pointer.root_checksum,
            "catalog root",
        )?;
        if let Some(recovery) = recovery {
            recovery.check_json(&root_bytes, "catalog root")?;
        }
        let mut root: CatalogRoot = decode_json(&root_bytes, "catalog root")?;
        root.confirm_owned_retirements(&root_bytes)?;
        drop(root_bytes);
        root.validate(shard_id, partition)?;
        if root.generation != pointer.generation {
            return Err(TelemetryError::CorruptTier(
                "catalog CURRENT and root generations disagree".into(),
            ));
        }
        selection.validate_checkpoint(&root)?;
        if root.retired_objects.len() > config.max_retired_objects {
            return Err(TelemetryError::CorruptTier(
                "catalog root exceeds the retired-object ownership bound".into(),
            ));
        }
        Ok(root)
    }

    /// Returns the currently selected immutable root.
    #[must_use]
    pub fn root(&self) -> &CatalogRoot {
        &self.root
    }

    /// Returns the durable sink frontier selected by the current catalog.
    ///
    /// Payload-free progress may put this frontier ahead of the final
    /// immutable group's checkpoint.
    #[must_use]
    pub fn durable_checkpoint(&self) -> Option<TierCheckpoint> {
        self.checkpoint_override.or(self.root.latest_checkpoint)
    }

    /// Select progress for an input block that produced no target rows. Keep
    /// the generation and target checkpoint unchanged. A deterministic empty
    /// root is the anchor until the first payload-bearing append.
    pub(crate) fn publish_view_positions(&mut self) -> TelemetryResult<()> {
        self.publish_positions(None)
    }

    /// A zero-row APPEND advances the refresh serial on the same immutable root.
    pub(crate) fn publish_positions(
        &mut self,
        before_select: Option<refresh::BeforeSelect<'_>>,
    ) -> TelemetryResult<()> {
        let _ = self.recover_pending_transaction()?;
        let pointer = if let Some(metadata) = self.checked_current_metadata()? {
            let key = format!("{}/CURRENT", self.namespace);
            let current = self.store.get(&key, POINTER_READ_LIMIT)?;
            verify_bytes_metadata(&current, &metadata, "catalog CURRENT")?;
            let selected: CatalogSelection = decode_json(&current, "catalog CURRENT")?;
            if selected.selected_root_key() != self.current_root_key.as_deref()
                || selected.pointer.generation != self.root.generation
            {
                return Err(TelemetryError::CorruptTier(
                    "view position base changed".into(),
                ));
            }
            selected.pointer
        } else {
            let root = encode_json(&self.root, "empty projection root")?;
            let root_key = format!("{}/EMPTY", self.namespace);
            let metadata = self.store.put_bytes_if_absent(&root_key, &root)?;
            verify_bytes_metadata(&root, &metadata, "empty projection root")?;
            CatalogPointer {
                format_version: TIER_FORMAT_VERSION,
                generation: 0,
                root_key,
                root_bytes: metadata.bytes,
                root_checksum: checksum_bytes(&root),
            }
        };
        self.check_projection_snapshot(&self.root, &pointer)?;
        let selection = CatalogSelection {
            object_writer: None,
            pointer,
            checkpoint_override: self.checkpoint_override,
            repacked: false,
            fence: None,
            view_positions: self.view_positions.clone(),
            view_base_generation: self.view_base_generation,
            view_rewrite_generation: self.view_rewrite_generation,
            projection_schema_revision: self.projection_schema_revision,
        };
        let candidate = selection.encode()?;
        if let Some(reservation) = &mut self.recovery_reservation {
            reservation.reserve_checkpoint(&candidate)?;
        }
        if let Some(check) = before_select {
            check(self.refresh_receipt(&candidate))?;
        }
        let current = self.select_current(&selection, &candidate)?;
        self.current_version = Some(current.version_token);
        self.current_root_key = Some(selection.pointer.root_key);
        Ok(())
    }

    /// Advances a fully applied boundary that needs no new immutable payload.
    ///
    /// The caller has verified that the selected catalog already represents
    /// every effect before this boundary. There must be a selected root to
    /// anchor the watermark.
    pub(crate) fn advance_checkpoint_only(
        &mut self,
        checkpoint: TierCheckpoint,
    ) -> TelemetryResult<()> {
        if self.signal_partition() && self.sealed_retry.is_none() {
            self.reconcile_deferred_selection()?;
            let _ = self.current_write_base()?;
        }
        let _ = self.recover_pending_transaction()?;
        let metadata = self
            .current_write_base()?
            .ok_or(TelemetryError::InvalidConfig(
                "checkpoint-only publication requires a selected catalog root",
            ))?;
        let previous = self.durable_checkpoint().ok_or_else(|| {
            TelemetryError::CorruptTier("selected catalog has no durable checkpoint anchor".into())
        })?;
        if previous.covers(checkpoint) {
            return Ok(());
        }
        if checkpoint.next_placement_sequence <= previous.next_placement_sequence
            || checkpoint.next_offset <= previous.next_offset
        {
            return Err(TelemetryError::InvalidConfig(
                "checkpoint-only publication must advance both durable coordinates",
            ));
        }

        let key = format!("{}/CURRENT", self.namespace);
        ensure_control_size(
            usize::try_from(metadata.bytes).unwrap_or(usize::MAX),
            POINTER_READ_LIMIT,
            "catalog CURRENT",
        )?;
        let current = self.store.get(&key, metadata.bytes)?;
        verify_bytes_metadata(&current, &metadata, "catalog CURRENT")?;
        let mut selection: CatalogSelection = decode_json(&current, "catalog CURRENT")?;
        selection.pointer.validate()?;
        selection.validate_checkpoint(&self.root)?;
        if Some(selection.pointer.root_key.as_str()) != self.current_root_key.as_deref()
            || selection.pointer.generation != self.root.generation
            || selection.checkpoint_override != self.checkpoint_override
        {
            return Err(TelemetryError::CorruptTier(
                "catalog CURRENT checkpoint base disagrees with the selected snapshot".into(),
            ));
        }
        selection.checkpoint_override = Some(checkpoint);
        selection.repacked = false;
        let candidate = selection.encode()?;
        if let Some(reservation) = &mut self.recovery_reservation {
            reservation.reserve_checkpoint(&candidate)?;
        }
        let current = self.select_current(&selection, &candidate)?;
        self.current_version = Some(current.version_token);
        self.checkpoint_override = selection.checkpoint_override;
        self.view_positions = selection.view_positions.clone();
        self.view_base_generation = selection.view_base_generation;
        self.view_rewrite_generation = selection.view_rewrite_generation;
        self.projection_schema_revision = selection.projection_schema_revision;
        Ok(())
    }

    /// Leave readers on the old root and transfer the only writable handle.
    /// Even a failed transaction must return that handle to preserve any
    /// deferred selection and the recovery reservation for the next attempt.
    pub(crate) fn take_writer(&mut self) -> Self
    where
        S: Clone,
    {
        let mut snapshot = self.read_snapshot();
        snapshot.checkpoint_override = self.checkpoint_override;
        std::mem::replace(self, snapshot)
    }

    /// Share just the selected immutable generation with a reader. Do not
    /// transfer publication state, retirement queues or recovery reservations.
    pub(crate) fn read_snapshot(&self) -> Self
    where
        S: Clone,
    {
        Self {
            store: self.store.clone(),
            shard_id: self.shard_id,
            partition: self.partition,
            namespace: self.namespace.clone(),
            config: self.config,
            max_published_page_bytes: self.max_published_page_bytes,
            legacy_manifest_writes: self.legacy_manifest_writes,
            pending_on_open: false,
            committed_marker: None,
            object_writer: None,
            root: Arc::clone(&self.root),
            current_root_key: None,
            current_version: None,
            checkpoint_override: None,
            view_positions: self.view_positions.clone(),
            view_base_generation: self.view_base_generation,
            view_rewrite_generation: self.view_rewrite_generation,
            projection_schema_revision: self.projection_schema_revision,
            retired_leases: HashMap::new(),
            view_cleanup: None,
            deferred_selection: None,
            sealed_retry: None,
            owned_stage: None,
            unsettled_stages: 0,
            delayed_uploads: Default::default(),
            recovery_reservation: None,
        }
    }

    /// Acquires an immutable generation lease for a query or background read.
    #[must_use]
    pub fn catalog_lease(&self) -> CatalogLease {
        CatalogLease {
            root: Arc::clone(&self.root),
        }
    }

    /// Returns the object-store adapter.
    #[must_use]
    pub fn object_store(&self) -> &S {
        &self.store
    }

    /// Returns exact retired keys still waiting for an in-process reader lease.
    #[must_use]
    pub fn pending_retired_objects(&self) -> usize {
        self.root.retired_objects.len()
    }

    pub(crate) fn reclaim_retired_objects(&mut self) -> TelemetryResult<()> {
        // A deferred selection owns its marker until the writer settles it.
        if self.deferred_selection.is_some() {
            return Ok(());
        }
        if self.pending_on_open {
            if self.signal_partition() {
                let _ = self.current_write_base()?;
            }
            let key = self.pending_key();
            let pending = self.store.head(&key)?;
            self.recover_pending_from_head(&key, pending, None, PendingAction::Recover)?;
            self.pending_on_open = false;
        }
        if self.root.retired_objects.is_empty() {
            return Ok(());
        }
        // Never copy-on-write a root that a reader still leases. Its Arc
        // identity is what keeps a replaced page alive after the next CAS.
        let Some(root) = Arc::get_mut(&mut self.root) else {
            return Ok(());
        };
        let mut retired = std::mem::take(&mut root.retired_objects);
        let result = self.reclaim_keys(&mut retired);
        Arc::get_mut(&mut self.root)
            .expect("exclusive catalog")
            .retired_objects = retired;
        result
    }

    pub(super) fn reclaim_keys(&mut self, retired: &mut Vec<RetiredObject>) -> TelemetryResult<()> {
        let mut first_error = None;
        let now = unix_time_millis();
        let mut completed = match (&self.view_cleanup, &self.current_root_key) {
            (Some(cleanup), Some(key)) => match cleanup.begin(key, retired.len()) {
                Some(progress) => Some(progress),
                None => return Ok(()),
            },
            _ => None,
        };
        let summing = self.summing_pins(retired)?;
        let mut next = 0;
        retired.retain(|retired_object| {
            let index = next;
            next += 1;
            if completed
                .as_ref()
                .is_some_and(|progress| progress.deleted(index))
            {
                return false;
            }
            let key = &retired_object.object_key;
            let leased = self
                .retired_leases
                .get(key)
                .and_then(Weak::upgrade)
                .is_some();
            if leased
                || now < retired_object.delete_after_unix_millis
                || summing
                    .as_ref()
                    .is_some_and(|pins| pins.protects(&self.namespace, key))
            {
                return true;
            }
            match self.store.delete(key) {
                Ok(()) => {
                    if let Some(progress) = &mut completed {
                        progress.record(index);
                    }
                    self.retired_leases.remove(key);
                    false
                }
                Err(error) => {
                    if first_error.is_none() {
                        first_error = Some(error);
                    }
                    true
                }
            }
        });
        if retired.is_empty()
            && let Some(mut progress) = completed
        {
            progress.complete();
        }
        if let Some(error) = first_error {
            return Err(error);
        }
        Ok(())
    }

    pub(super) fn verify_current_pointer(&self) -> TelemetryResult<()> {
        self.checked_current_metadata().map(|_| ())
    }

    /// An edge writer may have sealed a prefix against an older physical
    /// layout. Only a verified replacement of that exact logical frontier
    /// permits rebasing. A concurrent writer or retention still fences it.
    pub(super) fn current_write_base(&mut self) -> TelemetryResult<Option<ObjectMetadata>> {
        match self.checked_current_metadata() {
            Err(error @ TelemetryError::StaleCatalog { .. })
                if self.signal_partition() && self.deferred_selection.is_none() =>
            {
                self.adopt_signal_selection()?.map(Some).ok_or(error)
            }
            result => result,
        }
    }

    pub(super) fn checked_current_metadata(&self) -> TelemetryResult<Option<ObjectMetadata>> {
        let current_key = format!("{}/CURRENT", self.namespace);
        let observed = self.store.head(&current_key)?;
        let observed_version = observed
            .as_ref()
            .map(|metadata| metadata.version_token.as_str());
        if observed_version != self.current_version.as_deref() {
            return Err(TelemetryError::StaleCatalog {
                expected: self.current_version.clone(),
                observed: observed.map(|metadata| metadata.version_token),
            });
        }
        Ok(observed)
    }

    pub(super) fn select_current(
        &mut self,
        selection: &CatalogSelection,
        candidate: &[u8],
    ) -> TelemetryResult<ObjectMetadata> {
        let key = format!("{}/CURRENT", self.namespace);
        let result = self
            .store
            .compare_and_swap(&key, self.current_version.as_deref(), candidate)
            .and_then(|metadata| {
                if metadata.version_token.is_empty() {
                    return Err(TelemetryError::CorruptTier(
                        "catalog CURRENT has no version token".into(),
                    ));
                }
                verify_bytes_metadata(candidate, &metadata, "catalog CURRENT")?;
                Ok(metadata)
            });
        let metadata = match result {
            Ok(metadata) => metadata,
            Err(error) => {
                // The provider may have installed CURRENT before losing the response.
                // Preserve the candidate and its restart allowance until selection is proven.
                match self.read_selected_candidate(&key, candidate) {
                    Ok(Some(metadata)) => metadata,
                    _ => {
                        self.deferred_selection = Some(Box::new(selection.clone()));
                        return Err(error);
                    }
                }
            }
        };
        if let Some(reservation) = &mut self.recovery_reservation
            && let Err(error) = reservation.settle(true)
        {
            self.deferred_selection = Some(Box::new(selection.clone()));
            return Err(error);
        }
        Ok(metadata)
    }

    pub(crate) fn sealed_retry_checkpoint(&self) -> Option<TierCheckpoint> {
        self.sealed_retry.map(|retry| retry.checkpoint)
    }

    /// A successful readback of our exact CURRENT owns the prefix immediately.
    /// Do not make a subsequent PENDING read part of the acknowledgement.
    pub(super) fn resume_sealed_selection(
        &mut self,
        retry: SealedRetry,
        sequence: u64,
        checkpoint: TierCheckpoint,
    ) -> TelemetryResult<bool> {
        if retry.sequence != sequence || retry.checkpoint != checkpoint {
            return Err(TelemetryError::CorruptTier(
                "sealed group retry changed its boundary".into(),
            ));
        }
        self.reconcile_deferred_selection()?;
        if let Some(selection) = self.deferred_selection.as_deref() {
            // A request can also fail before the store installs CURRENT.
            // Retry only the identical compare while our immutable objects
            // are still covered by the transaction we staged.
            self.verify_current_pointer()?;
            if self.object_writer.is_some() {
                // The claim and its immutable keys still belong to CURRENT.
                // Expiry cannot cancel a request that has already left the host.
                if unix_time_millis() >= retry.reclaim_after {
                    return Err(TelemetryError::ObjectStoreUnavailable(
                        "object selection remains uncertain after lease expiry".into(),
                    ));
                }
            } else {
                let key = self.pending_key();
                let metadata = self.store.head(&key)?;
                let Some(metadata) = metadata else {
                    if self.owned_stage.is_some() {
                        return Err(TelemetryError::ObjectStoreUnavailable(
                            "owned selection lost its marker".into(),
                        ));
                    }
                    return self.restage_expired_selection(retry);
                };
                self.validate_pending_metadata(&metadata)?;
                let transaction = self.read_transaction(&key, &metadata, None)?;
                if transaction.target_root_key != selection.pointer.root_key
                    || transaction.target_generation != selection.pointer.generation
                    || retry.reclaim_after != transaction.reclaim_after_unix_millis
                {
                    return Err(TelemetryError::ObjectStoreUnavailable(
                        "sealed group no longer owns the pending transaction".into(),
                    ));
                }
                if unix_time_millis() >= retry.reclaim_after {
                    // The lease can expire during the PENDING read. Only the
                    // owner knows if this journal already consumed its slot.
                    if self.owned_stage.is_some() {
                        return self.recheck_owned_selection(sequence, checkpoint);
                    }
                    // Recovery must fence an outstanding compare before cleanup.
                    self.recover_pending_from_head(
                        &key,
                        Some(metadata),
                        None,
                        PendingAction::Recover,
                    )?;
                    return self.restage_expired_selection(retry);
                }
            }
            let selection = selection.clone();
            self.select_current(&selection, &selection.encode()?)?;
            self.reconcile_deferred_selection()?;
            if self.deferred_selection.is_some() {
                return Err(TelemetryError::ObjectStoreUnavailable(
                    "sealed catalog selection is not confirmed".into(),
                ));
            }
        }
        self.sealed_retry = None;
        // An expired transaction may have been fenced back to its original
        // base. Only the exact selected prefix can acknowledge this resident.
        Ok(!self.signal_partition() || self.durable_checkpoint() == Some(retry.checkpoint))
    }

    fn restage_expired_selection(&mut self, retry: SealedRetry) -> TelemetryResult<bool> {
        if unix_time_millis() < retry.reclaim_after {
            return Err(TelemetryError::ObjectStoreUnavailable(
                "unconfirmed sealed group has no active transaction".into(),
            ));
        }
        // A missing marker cannot prove that a dispatched compare lost.
        // Recovery with a present marker already installed a fence.
        if self.signal_partition() && self.deferred_selection.is_some() {
            self.fence_expired_signal()?;
        } else {
            self.verify_current_pointer()?;
        }
        if let Some(reservation) = &mut self.recovery_reservation {
            reservation.settle(false)?;
        }
        self.deferred_selection = None;
        self.sealed_retry = None;
        Ok(false)
    }

    pub(super) fn reconcile_deferred_selection(&mut self) -> TelemetryResult<()> {
        let Some(selection) = self.deferred_selection.as_deref() else {
            return Ok(());
        };
        let key = format!("{}/CURRENT", self.namespace);
        let candidate = selection.encode()?;
        let observed = self.read_selected_candidate(&key, &candidate)?;
        if observed.is_none() && self.signal_partition() && self.adopt_signal_selection()?.is_some()
        {
            return Ok(());
        }
        let selection = self
            .deferred_selection
            .as_deref()
            .expect("still unresolved");
        let pointer = &selection.pointer;
        if selection.checkpoint_override.is_some()
            && self.current_root_key.as_deref() == Some(pointer.root_key.as_str())
            && self.root.generation == pointer.generation
        {
            // A checkpoint-only update has no PENDING transaction or immutable
            // objects. If the expected version still wins, retry only the exact
            // candidate from the original CAS. Either attempt can select it.
            let selection = selection.clone();
            let metadata = if let Some(observed) = observed {
                if let Some(reservation) = &mut self.recovery_reservation {
                    reservation.settle(true)?;
                }
                observed
            } else {
                self.verify_current_pointer()?;
                self.select_current(&selection, &candidate)?
            };
            self.current_version = Some(metadata.version_token);
            self.checkpoint_override = selection.checkpoint_override;
            self.view_positions = selection.view_positions.clone();
            self.view_base_generation = selection.view_base_generation;
            self.view_rewrite_generation = selection.view_rewrite_generation;
            self.projection_schema_revision = selection.projection_schema_revision;
            self.deferred_selection = None;
            return Ok(());
        }
        let Some(observed) = observed else {
            return Ok(());
        };
        let root = Self::read_catalog_root(
            &self.store,
            self.shard_id,
            self.partition,
            self.config,
            selection,
            self.control_budget()?.as_ref(),
        )?;
        if self.store.head(&key)?.as_ref() != Some(&observed) {
            return Ok(());
        }
        if let Some(reservation) = &mut self.recovery_reservation {
            reservation.settle(true)?;
        }
        let retired_lease = Arc::downgrade(&self.root);
        for retired in &root.retired_objects {
            self.retired_leases
                .entry(retired.object_key.clone())
                .or_insert_with(|| Weak::clone(&retired_lease));
        }
        self.root = Arc::new(root);
        self.current_root_key = Some(pointer.root_key.clone());
        self.current_version = Some(observed.version_token);
        self.checkpoint_override = selection.checkpoint_override;
        self.view_positions = selection.view_positions.clone();
        self.view_base_generation = selection.view_base_generation;
        self.view_rewrite_generation = selection.view_rewrite_generation;
        self.projection_schema_revision = selection.projection_schema_revision;
        self.deferred_selection = None;
        Ok(())
    }

    fn read_selected_candidate(
        &self,
        key: &str,
        candidate: &[u8],
    ) -> TelemetryResult<Option<ObjectMetadata>> {
        let Some(before) = self.store.head(key)? else {
            return Ok(None);
        };
        if before.version_token.is_empty()
            || u64::try_from(candidate.len()).ok() != Some(before.bytes)
        {
            return Ok(None);
        }
        let selected = self.store.get(key, before.bytes)?;
        if selected.as_slice() != candidate {
            return Ok(None);
        }
        verify_bytes_metadata(&selected, &before, "catalog CURRENT readback")?;
        // GET supplies bytes only. Bracket it with matching metadata so the
        // version adopted for future writes belongs to these exact bytes.
        let after = self.store.head(key)?;
        Ok(after.filter(|metadata| metadata == &before))
    }

    pub(super) fn pending_key(&self) -> String {
        format!("{}/PENDING", self.namespace)
    }

    pub(super) fn max_transaction_objects(&self) -> usize {
        self.config.max_retired_objects.saturating_add(4)
    }

    pub(super) fn transaction_id(&self, generation: u64) -> String {
        let sequence = TRANSACTION_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let timestamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let identity = format!(
            "{}:{}:{}:{}:{}:{}:{}",
            std::process::id(),
            timestamp,
            sequence,
            self.shard_id.get(),
            self.partition.topic_id.get(),
            self.partition.partition_id.get(),
            generation
        );
        checksum_bytes(identity.as_bytes())[..32].to_owned()
    }

    pub(super) fn recover_pending_transaction(&mut self) -> TelemetryResult<Option<String>> {
        self.recover_pending_with_receipt(None)
    }

    pub(super) fn recover_pending_with_receipt(
        &mut self,
        receipt: Option<&mut RefreshReceipt>,
    ) -> TelemetryResult<Option<String>> {
        if self.sealed_retry.is_some() {
            return Err(TelemetryError::ObjectStoreUnavailable(
                "the sealed group must reconcile its pending catalog selection first".into(),
            ));
        }
        self.reconcile_deferred_selection()?;
        let pending_key = self.pending_key();
        let metadata = self.store.head(&pending_key)?;
        let committed_version = self.recover_pending_from_head(
            &pending_key,
            metadata,
            None,
            PendingAction::Replace(receipt),
        )?;
        if committed_version.is_none() || self.signal_partition() {
            self.pending_on_open = false;
            if self.deferred_selection.is_some() {
                // Another opener may have removed PENDING after observing a
                // late commit. Absence of PENDING cannot settle CURRENT.
                self.reconcile_deferred_selection()?;
                if self.deferred_selection.is_some() {
                    self.verify_current_pointer()?;
                    return Err(TelemetryError::ObjectStoreUnavailable(
                        "catalog CURRENT selection remains unconfirmed".into(),
                    ));
                }
            }
            if let Some(reservation) = &mut self.recovery_reservation {
                reservation.settle(false)?;
            }
        }
        Ok(committed_version)
    }

    pub(super) fn validate_pending_metadata(
        &self,
        metadata: &ObjectMetadata,
    ) -> TelemetryResult<()> {
        if metadata.bytes > self.config.max_control_object_bytes {
            return Err(TelemetryError::CorruptTier(
                "catalog PENDING transaction exceeds its read limit".into(),
            ));
        }
        if self.signal_partition() && metadata.version_token.is_empty() {
            return Err(TelemetryError::CorruptTier(
                "catalog PENDING has no version token".into(),
            ));
        }
        Ok(())
    }

    /// Keep competing transaction recovery and its exact-key deletes off a
    /// maintenance trial's I/O budget. Only the original writer can reclaim.
    pub(super) fn maintenance_marker(
        &mut self,
        metadata: ObjectMetadata,
    ) -> TelemetryResult<Option<String>> {
        self.recover_pending_from_head(
            &self.pending_key(),
            Some(metadata),
            None,
            PendingAction::Maintenance,
        )
    }

    pub(super) fn read_transaction(
        &self,
        pending_key: &str,
        metadata: &ObjectMetadata,
        recovery: Option<&CatalogRecoveryBudget>,
    ) -> TelemetryResult<CatalogTransaction> {
        let allowance = if recovery.is_none() {
            self.control_budget()?
        } else {
            None
        };
        let recovery = recovery.or(allowance.as_ref());
        let bytes = match recovery {
            Some(recovery) => recovery.read_control(
                &self.store,
                pending_key,
                metadata.bytes,
                self.config.max_control_object_bytes,
                "catalog PENDING transaction",
            )?,
            None if self.signal_partition() => self.store.get(pending_key, metadata.bytes)?,
            None => self
                .store
                .get(pending_key, self.config.max_control_object_bytes)?,
        };
        verify_bytes_metadata(&bytes, metadata, "catalog PENDING transaction")?;
        if let Some(recovery) = recovery {
            recovery.check_json(&bytes, "catalog PENDING transaction")?;
        }
        let transaction: CatalogTransaction = decode_json(&bytes, "catalog PENDING transaction")?;
        drop(bytes);
        transaction.validate(&self.namespace, self.max_transaction_objects())?;

        if (transaction.owned_uploads || transaction.owned_settled)
            && (!self.signal_partition() || metadata.bytes > OWNED_STAGE_BYTES as u64)
        {
            return Err(TelemetryError::CorruptTier(
                "invalid owned upload marker".into(),
            ));
        }
        if transaction.released && !self.signal_partition() {
            return Err(TelemetryError::CorruptTier(
                "released PENDING outside a signal catalog".into(),
            ));
        }
        Ok(transaction)
    }

    fn recover_pending_from_head(
        &mut self,
        pending_key: &str,
        metadata: Option<ObjectMetadata>,
        recovery: Option<&CatalogRecoveryBudget>,
        action: PendingAction<'_>,
    ) -> TelemetryResult<Option<String>> {
        let Some(metadata) = metadata else {
            return Ok(None);
        };
        self.validate_pending_metadata(&metadata)?;
        let digest = blake3::hash(metadata.version_token.as_bytes());
        if self.committed_marker == Some(digest) {
            return Ok(Some(metadata.version_token));
        }
        let transaction = self.read_transaction(pending_key, &metadata, recovery)?;
        let committed = self.current_root_key.as_deref()
            == Some(transaction.target_root_key.as_str())
            && self.root.generation == transaction.target_generation;
        if self.signal_partition() && (committed || transaction.released) {
            // The selected marker is already safe to replace. No DELETE
            // can race the next PENDING compare-and-swap on this partition.
            self.committed_marker = Some(digest);
            return Ok(Some(metadata.version_token));
        }
        if matches!(action, PendingAction::Maintenance) {
            return Ok(None);
        }
        if committed && matches!(action, PendingAction::Replace(_)) {
            // A later writer may already own PENDING. Replace only the version
            // that was observed for this committed transaction.
            if metadata.version_token.is_empty() {
                return Err(TelemetryError::CorruptTier(
                    "catalog PENDING has no version token".into(),
                ));
            }
            return Ok(Some(metadata.version_token));
        }
        if matches!(action, PendingAction::Inspect)
            && (transaction.owned_uploads || transaction.owned_settled)
        {
            // An interrupted first upload cannot hide other signals from a
            // reader. A writer still has to acquire this marker before use.
            return Ok(None);
        }
        let base = if !committed {
            if unix_time_millis() < transaction.reclaim_after_unix_millis {
                return Err(TelemetryError::ObjectStoreUnavailable(format!(
                    "catalog transaction {} is still owned by an active writer lease",
                    transaction.transaction_id
                )));
            }
            // A prefetched CURRENT can predate the commit of this transaction.
            // Recheck the selected generation before deleting its objects.
            self.checked_current_metadata()?
        } else {
            None
        };
        if matches!(action, PendingAction::Inspect) {
            return Ok(None);
        }
        if !committed {
            if self.signal_partition() {
                if self.store.head(pending_key)?.as_ref() != Some(&metadata) {
                    return Err(TelemetryError::ObjectStoreUnavailable(
                        "signal transaction changed during recovery".into(),
                    ));
                }
                self.fence_expired_signal()?;
            } else if CatalogSelection::projection_partition(self.partition) {
                if self.store.head(pending_key)?.as_ref() != Some(&metadata) {
                    return Err(TelemetryError::ObjectStoreUnavailable(
                        "projection transaction changed during recovery".into(),
                    ));
                }
                let receipt = match action {
                    PendingAction::Replace(receipt) => receipt,
                    _ => None,
                };
                self.fence_expired_projection(base.as_ref(), receipt)?;
            }
            if transaction.owned_uploads {
                self.preserve_uploads(&transaction)?;
            } else {
                for key in &transaction.owned_objects {
                    self.store.delete(key)?;
                }
            }
            let released = self.release_transaction(&transaction, &metadata.version_token)?;
            if transaction.owned_uploads {
                self.unsettled_stages += 1;
            }
            return Ok(released);
        }
        self.store.delete(pending_key)?;
        Ok(None)
    }

    pub(super) fn begin_transaction(
        &mut self,
        transaction: &CatalogTransaction,
        recovery: Option<(RecoveryCharge, Option<RecoveryCharge>)>,
        signal_marker: Option<String>,
    ) -> TelemetryResult<String> {
        if transaction.owned_uploads {
            self.reap_one_upload();
        }
        if transaction.owned_uploads && self.unsettled_limit_reached() {
            return Err(TelemetryError::ObjectStoreUnavailable(
                "unsettled upload ownership limit reached".into(),
            ));
        }
        let signal = self.signal_partition();
        let committed_version = if signal {
            // Claim exactly the inspected version. If a repacker or edge
            // writer won meanwhile, CAS fails before any immutable PUT.
            signal_marker
        } else {
            let version = self.recover_pending_transaction()?;
            self.verify_current_pointer()?;
            version
        };
        transaction.validate(&self.namespace, self.max_transaction_objects())?;
        let bytes = encode_json(transaction, "catalog PENDING transaction")?;
        ensure_control_size(
            bytes.len(),
            self.config.max_control_object_bytes,
            "catalog PENDING transaction",
        )?;
        if let (Some(reservation), Some((root, metric))) =
            (&mut self.recovery_reservation, recovery)
        {
            reservation.reserve(root.with_control_bytes(&bytes)?, metric)?;
        }
        self.committed_marker = None;
        if transaction.owned_uploads {
            self.remember_claim(transaction, committed_version.as_deref())?;
        }
        let marker = self.store.compare_and_swap(
            &self.pending_key(),
            committed_version.as_deref(),
            &bytes,
        )?;
        if marker.version_token.is_empty() {
            return Err(TelemetryError::CorruptTier(
                "missing PENDING version".into(),
            ));
        }
        verify_bytes_metadata(&bytes, &marker, "catalog PENDING transaction")?;
        // A maintenance reader and edge writer can each have observed an
        // absent marker. Check the base under exclusive ownership, closing
        // the gap in which a complete publication could otherwise intervene.
        if signal && let Err(error) = self.verify_current_pointer() {
            if transaction.owned_uploads {
                return Err(error);
            }
            return Err(self.abort_transaction(transaction, &marker.version_token, error));
        }
        Ok(marker.version_token)
    }

    pub(super) fn abort_transaction(
        &mut self,
        transaction: &CatalogTransaction,
        marker: &str,
        primary: TelemetryError,
    ) -> TelemetryError {
        let mut cleanup_error = None;
        for key in &transaction.owned_objects {
            if let Err(error) = self.store.delete(key)
                && cleanup_error.is_none()
            {
                cleanup_error = Some(error);
            }
        }
        if cleanup_error.is_none()
            && let Err(error) = self.release_transaction(transaction, marker)
        {
            cleanup_error = Some(error);
        }
        if cleanup_error.is_none()
            && let Some(reservation) = &mut self.recovery_reservation
            && let Err(error) = reservation.settle(false)
        {
            cleanup_error = Some(error);
        }
        if let Some(cleanup) = cleanup_error {
            let retryable = matches!(&primary, TelemetryError::ObjectStoreUnavailable(_))
                && matches!(&cleanup, TelemetryError::ObjectStoreUnavailable(_));
            let message = format!(
                "{primary}; exact-key transaction cleanup will retry from PENDING: {cleanup}"
            );
            if retryable {
                TelemetryError::ObjectStoreUnavailable(message)
            } else {
                TelemetryError::ObjectStore(message)
            }
        } else {
            primary
        }
    }

    pub(super) fn complete_transaction(&mut self, marker: &str) {
        if self.signal_partition() {
            // A selected signal transaction needs no further mutation. Its
            // successor replaces this exact marker under a version check.
            self.committed_marker = Some(blake3::hash(marker.as_bytes()));
            return;
        }
        // `CURRENT` already makes the target root authoritative. If this
        // idempotent cleanup fails, startup observes that target and removes
        // only PENDING, preserving every selected object.
        let _ = self.store.delete(&self.pending_key());
    }
}
