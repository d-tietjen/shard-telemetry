use super::catalog_recovery_publication::{RecoveryCharge, published_root_charge};
use super::repack::Replacement;
use super::*;
use std::borrow::Cow;

/// Only freshly selected groups have buffers eligible for write-through.
/// A replay keeps the original binding and performs no optional readback.
pub(crate) struct SelectedGroup {
    manifest: TierGroupManifest,
    fresh: Option<FreshObjects>,
}

struct FreshObjects {
    entry: CatalogGroupEntry,
    manifest_bytes: Vec<u8>,
    page: CatalogPageRef,
    page_bytes: Vec<u8>,
    artifacts: Vec<(String, PathBuf, ObjectMetadata)>,
}

impl SelectedGroup {
    pub(super) fn group_bytes(&self) -> u64 {
        let fresh = self.fresh.as_ref().expect("a replacement is always fresh");
        fresh.entry.manifest_bytes + self.manifest.artifacts.iter().map(|a| a.bytes).sum::<u64>()
    }

    pub(crate) fn warm(
        self,
        control: &SsdObjectCache,
        payload: &SsdObjectCache,
        spare: impl Fn() -> usize,
    ) -> TelemetryResult<()> {
        let Some(fresh) = self.fresh else {
            return Ok(());
        };
        // Consume the exact serializations whose checksums CURRENT selected.
        control.warm_bytes(
            &fresh.page.page_key,
            &fresh.page.page_checksum,
            &fresh.page_bytes,
            &spare,
        )?;
        control.warm_bytes(
            &fresh.entry.manifest_key,
            &fresh.entry.manifest_checksum,
            &fresh.manifest_bytes,
            &spare,
        )?;
        drop((fresh.page_bytes, fresh.manifest_bytes));
        let mut scratch = Vec::new();
        for (artifact, (_, path, _)) in self.manifest.artifacts.iter().zip(fresh.artifacts) {
            let cache = match artifact.kind {
                TierArtifactKind::PayloadPack => payload,
                TierArtifactKind::QueryIndex => control,
                TierArtifactKind::Dictionary | TierArtifactKind::DictionaryCatalog => continue,
            };
            cache.warm_file(artifact, &path, &mut scratch, &spare)?;
        }
        Ok(())
    }
}

impl<S: TelemetryObjectStore> TelemetryObjectTier<S> {
    /// Write the original JSON group manifest while older readers remain.
    ///
    /// This affects future publications on this handle only. Reapply on open
    /// during a rolling upgrade. Existing immutable groups are never rewritten.
    /// The default is the compact format. Other objects retain their own versions.
    pub fn set_legacy_group_manifest_writes(&mut self, enabled: bool) {
        self.legacy_manifest_writes = enabled;
    }

    /// Publishes a complete immutable group and conditionally advances `CURRENT`.
    ///
    /// A fixed `PENDING` marker or object-writer `CURRENT` claim is selected
    /// before any immutable object is created. A crash or stale writer can
    /// therefore account for every exact transaction key without listing.
    pub fn publish_group(&mut self, source: TierGroupSource) -> TelemetryResult<TierGroupManifest> {
        let manifest = self
            .publish_transaction(source, None, false, None, Vec::new())?
            .expect("append is mandatory")
            .manifest;
        self.reclaim_retired_objects()?;
        Ok(manifest)
    }

    /// For a resident prefix CURRENT is the point of no return. A later
    /// cleanup error leaves exact keys on the selected root for flush or
    /// recovery. The owner must retire the prefix rather than replay it.
    pub(crate) fn publish_sealed_group(
        &mut self,
        source: impl Into<StagedGroup>,
        metric_state: Option<&SignalRecovery>,
    ) -> TelemetryResult<Option<SelectedGroup>> {
        let staged = source.into();
        if let Some(retry) = self.sealed_retry
            && self.resume_sealed_selection(
                retry,
                staged.source.group_sequence,
                staged.source.checkpoint,
            )?
        {
            // The prior attempt already staged and verified its manifest.
            // Omit optional cache warming rather than fetching it again.
            return Ok(None);
        }
        let manifest = self
            .publish_with_selection(staged, metric_state, true, None, Vec::new(), None)?
            .expect("append is mandatory");
        self.reclaim_after_selection();
        Ok(Some(manifest))
    }

    // Reconcile a lost reply using only the already staged selection. Do not
    // rebuild the pack, choose a different boundary or reload a local index.
    pub(crate) fn resolve_owned_selection(
        &mut self,
        sequence: u64,
        checkpoint: TierCheckpoint,
    ) -> TelemetryResult<bool> {
        let retry = self.sealed_retry.ok_or_else(|| {
            TelemetryError::ObjectStoreUnavailable("missing sealed selection receipt".into())
        })?;
        // False is reserved for a proven fence of the unselected candidate.
        // The caller verifies the exact durable range before confirming it.
        if self.owned_stage.is_some() && unix_time_millis() >= retry.reclaim_after {
            return self.recheck_owned_selection(sequence, checkpoint);
        }
        let selected = self.resume_sealed_selection(retry, sequence, checkpoint)?;
        self.owned_stage = None;
        Ok(selected)
    }

    /// The first receipt is already terminal. A later seal may observe its
    /// exact winner or fence the comparison, but must never submit it again.
    pub(crate) fn recheck_owned_selection(
        &mut self,
        sequence: u64,
        checkpoint: TierCheckpoint,
    ) -> TelemetryResult<bool> {
        if !self
            .sealed_retry
            .is_some_and(|prior| prior.sequence == sequence && prior.checkpoint == checkpoint)
        {
            return Err(TelemetryError::CorruptTier(
                "missing deferred selection boundary".into(),
            ));
        }
        self.reconcile_deferred_selection()?;
        if self.deferred_selection.is_some() {
            // This compare must use the old CURRENT version. A late selection
            // that wins the race leaves all state intact for the next probe.
            self.fence_expired_signal()?;
        }
        let selected = self.durable_checkpoint() == Some(checkpoint);
        if selected {
            self.owned_stage = None;
        } else {
            // The fence may have succeeded during an earlier probe before a
            // failed handoff or lost release reply. Complete only that work.
            self.reconcile_owned_stage()?;
        }
        self.sealed_retry = None;
        Ok(selected)
    }

    /// Each APPEND block has its own conditional publication. Only previous
    /// root and page metadata can retire. All old groups remain selected.
    pub(crate) fn append_refresh_block(
        &mut self,
        source: TierGroupSource,
        before_select: refresh::BeforeSelect<'_>,
    ) -> TelemetryResult<()> {
        self.publish_with_selection(
            source.into(),
            None,
            false,
            None,
            Vec::new(),
            Some(before_select),
        )?
        .expect("append is mandatory");
        Ok(())
    }

    pub(crate) fn reclaim_after_selection(&mut self) {
        if let Err(error) = self.reclaim_retired_objects() {
            eprintln!("selected group has deferred retirement work: {error}");
        }
    }

    /// A replacement may decline its trial after sizing the exact transaction.
    /// Ordinary publications and retries always return a selected group.
    pub(super) fn publish_transaction(
        &mut self,
        source: TierGroupSource,
        metric_state: Option<&SignalRecovery>,
        sealed: bool,
        replacement: Option<Replacement<'_>>,
        retired: Vec<String>,
    ) -> TelemetryResult<Option<SelectedGroup>> {
        self.publish_with_selection(
            source.into(),
            metric_state,
            sealed,
            replacement,
            retired,
            None,
        )
    }

    pub(super) fn publish_with_selection(
        &mut self,
        staged: StagedGroup,
        metric_state: Option<&SignalRecovery>,
        sealed: bool,
        mut replacement: Option<Replacement<'_>>,
        retired: Vec<String>,
        before_select: Option<refresh::BeforeSelect<'_>>,
    ) -> TelemetryResult<Option<SelectedGroup>> {
        if self.owned_stage.is_some() && self.sealed_retry.is_some() {
            return Err(TelemetryError::ObjectStoreUnavailable(
                "a prior owned selection is still unresolved".into(),
            ));
        }
        self.reconcile_owned_stage()?;
        let mut object_base = None;
        let append_marker = if replacement.is_none() {
            if before_select.is_none() {
                self.reclaim_retired_objects()?;
            }
            self.reconcile_deferred_selection()?;
            let base = self.current_write_base()?;
            if let Some(writer) = &self.object_writer {
                object_base = Some(self.object_base(base.as_ref(), writer)?);
                None
            } else {
                self.recover_pending_transaction()?
            }
        } else {
            None
        };
        let StagedGroup {
            source,
            mut payload,
            index,
        } = staged;
        if let Some(bytes) = &index {
            if payload.is_none() || bytes.is_empty() {
                return Err(TelemetryError::InvalidConfig(
                    "missing in-memory group artifact",
                ));
            }
            ensure_control_size(
                bytes.len(),
                self.config.max_control_object_bytes,
                "query index",
            )?;
        }
        validate_source(&source)?;
        // Only the fixed payload/index pair can carry a direct payload.
        // Its first entry is the one whose bytes we own through selection.
        if payload.is_some() {
            source.staged_pair()?;
        }
        let next_generation =
            self.root.generation.checked_add(1).ok_or_else(|| {
                TelemetryError::ObjectStore("catalog generation exhausted".into())
            })?;
        let transaction_id = self.transaction_id(next_generation);
        let path = format!(
            "{}/transactions/{}/groups/{:020}",
            self.namespace, transaction_id, source.group_sequence
        );
        let mut artifacts = Vec::with_capacity(source.artifacts.len());
        let mut artifact_objects = Vec::with_capacity(source.artifacts.len());
        for artifact_source in source.artifacts {
            let source_metadata = match &payload {
                Some(pack) if artifact_source.kind == TierArtifactKind::PayloadPack => {
                    pack.metadata()?
                }
                _ if artifact_source.kind == TierArtifactKind::QueryIndex && index.is_some() => {
                    metadata_for_bytes(index.as_deref().expect("checked owned index"))
                }
                _ => hash_file(&artifact_source.path)?,
            };
            let object_key = format!(
                "{path}/{}-{}-{}",
                artifact_source.kind.key_name(),
                artifact_source.name,
                source_metadata.content_digest
            );
            artifacts.push(TierArtifact {
                kind: artifact_source.kind,
                name: artifact_source.name,
                object_key: object_key.clone(),
                bytes: source_metadata.bytes,
                checksum_algorithm: CHECKSUM_ALGORITHM.into(),
                checksum: source_metadata.content_digest.clone(),
            });
            artifact_objects.push((object_key, artifact_source.path, source_metadata));
        }
        let manifest = TierGroupManifest {
            format_version: TIER_FORMAT_VERSION,
            group_sequence: source.group_sequence,
            checkpoint: source.checkpoint,
            shard_id: self.shard_id.get(),
            topic_id: self.partition.topic_id.get().to_string(),
            partition_id: self.partition.partition_id.get(),
            blocks: source.blocks,
            artifacts,
        };
        manifest.validate(
            self.shard_id,
            self.partition,
            self.config.max_blocks_per_group,
            self.config.max_group_payload_bytes,
        )?;
        let last_page = if replacement.is_none() {
            self.root
                .pages
                .last()
                .map(|reference| self.load_page(reference))
                .transpose()?
        } else {
            None
        };
        if let Some(last_page) = &last_page {
            let last_group = last_page
                .groups
                .last()
                .expect("validated catalog pages are nonempty");
            if source.group_sequence == last_group.group_sequence {
                let existing = self.load_group(last_group)?;
                if !same_group_contents(&existing, &manifest) {
                    return Err(TelemetryError::CorruptTier(
                        "group sequence was retried with different contents".into(),
                    ));
                }
                return Ok(Some(SelectedGroup {
                    manifest: existing,
                    fresh: None,
                }));
            }
            if source.group_sequence < last_group.group_sequence {
                return Err(TelemetryError::ObjectStore(
                    "group sequences must be published in increasing order".into(),
                ));
            }
            if !source.checkpoint.covers(last_group.checkpoint) {
                return Err(TelemetryError::ObjectStore(
                    "group checkpoints must advance monotonically".into(),
                ));
            }
        }

        if replacement.is_none()
            && self.checkpoint_override.is_some_and(|checkpoint| {
                !source.checkpoint.covers(checkpoint)
                    || manifest
                        .blocks
                        .iter()
                        .any(|block| block.first_offset < checkpoint.next_offset)
            })
        {
            return Err(TelemetryError::ObjectStore(
                "new group overlaps the durable checkpoint-only prefix".into(),
            ));
        }

        // Retries bind the selected object, including during a rolling upgrade.
        // Only a new group needs to fit the writer's current encoding.
        let compact = if self.legacy_manifest_writes {
            None
        } else {
            compact_manifest::encode(&manifest, &path, self.config.max_control_object_bytes)?
        };
        let (manifest_bytes, extension) = match compact {
            Some(bytes) => (bytes, "bin"),
            None => (encode_json(&manifest, "group manifest")?, "json"),
        };
        ensure_control_size(
            manifest_bytes.len(),
            self.config.max_control_object_bytes,
            "group manifest",
        )?;
        let manifest_checksum = checksum_bytes(&manifest_bytes);
        let manifest_key = format!("{path}/manifest-{manifest_checksum}.{extension}");
        let manifest_metadata = ObjectMetadata {
            bytes: u64::try_from(manifest_bytes.len()).unwrap_or(u64::MAX),
            version_token: String::new(),
            content_digest: manifest_checksum,
        };
        let entry = CatalogGroupEntry::from_manifest(&manifest, manifest_key, &manifest_metadata)?;

        let (page, page_bytes, replace) = if let Some(trial) = &mut replacement {
            trial.replace_entry(&entry)?;
            let page = &trial.page;
            page.validate(self.shard_id, self.partition, self.config.groups_per_page)?;
            let bytes = encode_json(page, "catalog page")?;
            let limit = self
                .max_published_page_bytes
                .unwrap_or(u64::MAX)
                .min(self.config.max_control_object_bytes);
            if bytes.len() as u64 > limit {
                return Ok(None);
            }
            (Cow::Borrowed(page), bytes, Some(trial.page_index))
        } else {
            let (page, bytes, replace_last) = self.prepare_catalog_page(last_page, &entry)?;
            (
                Cow::Owned(page),
                bytes,
                replace_last.then(|| self.root.pages.len() - 1),
            )
        };
        let page_checksum = checksum_bytes(&page_bytes);
        let page_key = format!(
            "{}/transactions/{}/pages/page-{:020}-{}.json",
            self.namespace, transaction_id, page.page_sequence, page_checksum
        );
        let page_metadata = ObjectMetadata {
            bytes: u64::try_from(page_bytes.len()).unwrap_or(u64::MAX),
            version_token: String::new(),
            content_digest: page_checksum,
        };
        let page_ref = CatalogPageRef::from_page(&page, page_key, &page_metadata)?;
        drop(page);

        let mut next_root = (*self.root).clone();
        // The owner may be serving reads from the current root. Reclaim
        // already retired keys on the candidate, leaving the old Arc intact.
        if replacement.is_none()
            && Arc::strong_count(&self.root) > 1
            && !next_root.retired_objects.is_empty()
        {
            self.reclaim_keys(&mut next_root.retired_objects)?;
        }
        next_root.generation = next_generation;
        if replacement.is_none() {
            next_root.latest_checkpoint = Some(source.checkpoint);
            let first_block_id = manifest
                .blocks
                .first()
                .expect("validated group has blocks")
                .block_id;
            if first_block_id < self.root.next_block_id {
                return Err(TelemetryError::ObjectStore(
                    "group block identifiers overlap an older group".into(),
                ));
            }
            next_root.next_block_id = manifest
                .blocks
                .last()
                .expect("validated group has blocks")
                .block_id
                .checked_add(1)
                .ok_or_else(|| TelemetryError::ObjectStore("block identifier exhausted".into()))?;
        }
        if let Some(index) = replace {
            next_root.pages[index] = page_ref.clone();
        } else {
            next_root.pages.push(page_ref.clone());
        }
        let mut newly_retired = Vec::with_capacity(2 + retired.len());
        // Other processes can still acquire the original snapshot during
        // staging. Protect its full grace even if uploads use the lease.
        let lease = u64::try_from(self.config.transaction_lease.as_millis()).unwrap_or(u64::MAX);
        // A first refresh and a replacement of an empty result can have
        // no old groups. Both must still finish uploading within the lease.
        let view_rewrite = before_select.is_some() || !retired.is_empty();
        // The immutable candidate must not carry a running retirement
        // clock while an object-only CURRENT compare can still arrive.
        let owned_grace = (index.is_some() && self.current_root_key.is_some()).then(|| {
            u64::try_from(self.config.retirement_grace.as_nanos().div_ceil(1_000_000))
                .unwrap_or(u64::MAX)
        });
        let (deadline, delete_after_unix_millis) = if owned_grace.is_some() {
            (None, u64::MAX)
        } else if view_rewrite {
            let (until, after) = self.config.view_retirement_window();
            (Some(until), after)
        } else {
            let until = replacement
                .as_ref()
                .map(|_| unix_time_millis().saturating_add(lease));
            let after = until.unwrap_or_else(unix_time_millis).saturating_add(
                u64::try_from(self.config.retirement_grace.as_millis()).unwrap_or(u64::MAX),
            );
            (until, after)
        };
        newly_retired.extend(retired.into_iter().map(|object_key| RetiredObject {
            object_key,
            delete_after_unix_millis,
        }));
        if let Some(root_key) = &self.current_root_key {
            newly_retired.push(RetiredObject {
                object_key: root_key.clone(),
                delete_after_unix_millis,
            });
        }
        if let Some(index) = replace {
            newly_retired.push(RetiredObject {
                object_key: self.root.pages[index].page_key.clone(),
                delete_after_unix_millis,
            });
        }
        if let Some(trial) = &mut replacement {
            newly_retired.extend(trial.old_keys.drain(..).map(|object_key| RetiredObject {
                object_key,
                delete_after_unix_millis,
            }));
        }
        if let Some(base) = &object_base {
            base.carry_staged(&mut next_root);
        }
        next_root
            .retired_objects
            .extend(newly_retired.iter().cloned());
        next_root
            .retired_objects
            .sort_unstable_by(|left, right| left.object_key.cmp(&right.object_key));
        next_root
            .retired_objects
            .dedup_by(|left, right| left.object_key == right.object_key);
        if next_root.retired_objects.len() > self.config.max_retired_objects {
            return Err(TelemetryError::ObjectStore(
                "catalog generation exhausted its exact retired-object ownership bound".into(),
            ));
        }
        next_root.validate(self.shard_id, self.partition)?;
        let root_bytes = next_root.encode_candidate(owned_grace)?;
        ensure_control_size(
            root_bytes.len(),
            self.config.max_control_object_bytes,
            "catalog root",
        )?;
        let root_checksum = checksum_bytes(&root_bytes);
        let root_key = format!(
            "{}/transactions/{}/roots/root-{:020}-{}.json",
            self.namespace, transaction_id, next_root.generation, root_checksum
        );
        let root_metadata = ObjectMetadata {
            bytes: u64::try_from(root_bytes.len()).unwrap_or(u64::MAX),
            version_token: String::new(),
            content_digest: root_checksum,
        };
        let mut selection = CatalogSelection {
            object_writer: self.object_writer.clone(),
            pointer: CatalogPointer {
                format_version: TIER_FORMAT_VERSION,
                generation: next_root.generation,
                root_key: root_key.clone(),
                root_bytes: root_metadata.bytes,
                root_checksum: root_metadata.content_digest.clone(),
            },
            checkpoint_override: if replacement.is_some() {
                self.checkpoint_override
            } else {
                None
            },
            repacked: replacement.is_some(),
            fence: None,
            view_positions: self.view_positions.clone(),
            view_base_generation: self.view_base_generation,
            view_rewrite_generation: self.view_rewrite_generation,
            projection_schema_revision: self.projection_schema_revision,
        };
        if let Some(base) = &object_base {
            let prior = base.object_writer.as_deref().ok_or_else(|| {
                TelemetryError::CorruptTier("object writer claim has no cursor".into())
            })?;
            let writer = selection.object_writer.as_deref_mut().ok_or_else(|| {
                TelemetryError::CorruptTier("object writer candidate has no cursor".into())
            })?;
            writer.reserve_journal(prior, &transaction_id, self.unsettled_limit())?;
        }
        if let Some(writer) = &mut selection.object_writer {
            writer.seal(&selection.pointer)?;
        }
        let pointer = &selection.pointer;
        self.check_projection_snapshot(&next_root, pointer)?;
        let mut pointer_bytes = selection.encode()?;
        let mut owned_objects = artifact_objects
            .iter()
            .map(|(key, _, _)| key.clone())
            .collect::<Vec<_>>();
        owned_objects.extend([
            entry.manifest_key.clone(),
            page_ref.page_key.clone(),
            root_key,
        ]);
        let mut transaction = CatalogTransaction {
            format_version: TIER_FORMAT_VERSION,
            transaction_id,
            target_generation: next_generation,
            target_root_key: pointer.root_key.clone(),
            reclaim_after_unix_millis: deadline
                .unwrap_or_else(|| unix_time_millis().saturating_add(lease)),
            owned_objects,
            owned_uploads: index.is_some() && object_base.is_none(),
            owned_settled: false,
            released: false,
        };
        let committed_version = if let Some(trial) = &replacement {
            let index = manifest.artifact(TierArtifactKind::QueryIndex).ok_or(
                TelemetryError::InvalidConfig("log replacement lacks a query index"),
            )?;
            let pending = encode_json(&transaction, "catalog PENDING transaction")?;
            let metadata = [
                page_bytes.len(),
                root_bytes.len(),
                pointer_bytes.len(),
                pending.len(),
            ]
            .map(|bytes| bytes as u64);
            let old_page = self.root.pages[trial.page_index].page_bytes;
            let prior = self.store.head(&self.pending_key())?;
            let old_pending = prior.as_ref().map_or(0, |marker| marker.bytes);
            if trial.busy()
                || old_pending > trial.control_limit()
                || trial
                    .savings(
                        &entry,
                        index.bytes,
                        metadata,
                        [old_page, old_pending],
                        self.config
                            .retirement_grace
                            .saturating_add(self.config.transaction_lease),
                    )
                    .is_none()
            {
                return Ok(None);
            }
            // Discard a stale trial before even attempting to acquire PENDING.
            self.verify_current_pointer()?;
            if let Some(prior) = prior {
                let Some(version) = self.maintenance_marker(prior)? else {
                    return Ok(None);
                };
                Some(version)
            } else {
                None
            }
        } else {
            append_marker
        };
        let recovery = if self.recovery_reservation.is_some() {
            let metric = if self.partition.topic_id == TelemetrySignal::Metrics.topic_id() {
                let state = metric_state.ok_or_else(|| {
                    TelemetryError::CorruptTier("metric publication has no recovery state".into())
                })?;
                let index = manifest
                    .artifact(TierArtifactKind::QueryIndex)
                    .ok_or_else(|| {
                        TelemetryError::CorruptTier(
                            "metric publication has no recovery index".into(),
                        )
                    })?;
                if index.bytes > self.config.max_control_object_bytes {
                    return Err(TelemetryError::ObjectStoreUnavailable(
                        "metric recovery index exceeds the configured catalog object limit".into(),
                    ));
                }
                Some(RecoveryCharge::metric(
                    &page_bytes,
                    &entry,
                    &manifest_bytes,
                    index.bytes,
                    state,
                )?)
            } else {
                None
            };
            let root = published_root_charge(
                self.namespace.capacity(),
                &next_root,
                pointer,
                &pointer_bytes,
                &root_bytes,
            )?;
            Some((root, metric))
        } else {
            None
        };
        if replacement.as_ref().is_some_and(Replacement::busy) {
            return Ok(None);
        }
        let owned = transaction.owned_uploads;
        let object_owned = object_base.is_some();
        let expires = transaction.reclaim_after_unix_millis;
        if owned {
            transaction.reclaim_after_unix_millis = u64::MAX;
        }
        let marker = if let Some(base) = object_base {
            // The diskless writer retains every staged key in CURRENT. It
            // must not leave a PENDING marker that would block restart.
            self.reap_one_upload();
            if self.unsettled_limit_reached() {
                return Err(TelemetryError::ObjectStoreUnavailable(
                    "unsettled upload ownership limit reached".into(),
                ));
            }
            self.remember_claim(&transaction, None)?;
            let claim = self.claim_object_group(
                base,
                &transaction,
                recovery,
                next_root.retired_objects.len(),
            );
            if claim.is_err() {
                self.owned_stage = None;
            }
            claim?;
            self.start_uploads();
            None
        } else {
            let marker = self.begin_transaction(&transaction, recovery, committed_version)?;
            self.start_uploads();
            Some(marker)
        };

        let mut uploads = owned_stage::Uploads::Settled;
        let staged = (|| -> TelemetryResult<()> {
            for (ordinal, (key, path, expected)) in artifact_objects.iter().enumerate() {
                let stored =
                    uploads.put(owned || object_owned, ordinal, expected, || {
                        match payload.take() {
                            Some(pack) => pack.upload(key, expected),
                            None => match index.as_deref() {
                                Some(bytes) => self.store.put_bytes_if_absent(key, bytes),
                                None => self.store.put_file_if_absent(key, path),
                            },
                        }
                    })?;
                verify_object_metadata(&stored, expected, "group artifact")?;
            }
            let stored_manifest =
                uploads.put(owned || object_owned, 2, &manifest_metadata, || {
                    self.store
                        .put_bytes_if_absent(&entry.manifest_key, &manifest_bytes)
                })?;
            verify_object_metadata(&stored_manifest, &manifest_metadata, "group manifest")?;
            let stored_page = uploads.put(owned || object_owned, 3, &page_metadata, || {
                self.store
                    .put_bytes_if_absent(&page_ref.page_key, &page_bytes)
            })?;
            verify_object_metadata(&stored_page, &page_metadata, "catalog page")?;
            let stored_root = uploads.put(owned || object_owned, 4, &root_metadata, || {
                self.store
                    .put_bytes_if_absent(&pointer.root_key, &root_bytes)
            })?;
            verify_object_metadata(&stored_root, &root_metadata, "catalog root")?;
            if let Some(check) = before_select {
                check(self.refresh_receipt(&pointer_bytes))?;
            }
            Ok(())
        })();
        if object_owned
            && staged.is_ok()
            && !matches!(uploads, owned_stage::Uploads::Settled)
            && let Err(error) = self.reserve_claim_journal(&transaction.transaction_id)
        {
            self.owned_stage = None;
            return Err(self.abandon_object_group(error));
        }
        let finished = self.finish_uploads(&mut transaction, uploads, staged.is_ok());
        if object_owned {
            // CURRENT owns failed uploads. Successful uncertain uploads have
            // a durable UNSETTLED journal, so no PENDING reconciliation runs.
            self.owned_stage = None;
        }
        if let Err(error) = finished {
            return Err(if object_owned {
                self.abandon_object_group(error)
            } else {
                error
            });
        }
        if object_owned && matches!(uploads, owned_stage::Uploads::Settled) {
            let writer = selection.object_writer.as_deref_mut().ok_or_else(|| {
                TelemetryError::CorruptTier("object writer candidate has no cursor".into())
            })?;
            writer.settle_journal(&transaction.transaction_id)?;
            writer.seal(&selection.pointer)?;
            pointer_bytes = selection.encode()?;
        }
        if let Err(error) = staged {
            if owned {
                return Err(error);
            }
            return Err(match &marker {
                Some(version) => self.abort_transaction(&transaction, version, error),
                None => self.abandon_object_group(error),
            });
        }
        transaction.reclaim_after_unix_millis = expires;
        let marker = marker
            .map(|marker| self.arm_selection(&transaction, marker))
            .transpose()?;
        if (self.signal_partition() || view_rewrite)
            && unix_time_millis() >= transaction.reclaim_after_unix_millis
        {
            // No selection has been attempted. Preserve uncertain uploads
            // and release only our version, never another publisher's marker.
            let error = TelemetryError::ObjectStoreUnavailable(
                if view_rewrite {
                    "view rewrite lease expired before catalog selection"
                } else {
                    "signal publication lease expired before catalog selection"
                }
                .into(),
            );
            if owned {
                self.reconcile_owned_stage()?;
                return Err(error);
            }
            return Err(match &marker {
                Some(version) => self.abort_transaction(&transaction, version, error),
                None => self.abandon_object_group(error),
            });
        }
        // From this point on, only selection recovery can decide the outcome.
        let current_metadata = self
            .select_current(&selection, &pointer_bytes)
            .inspect_err(|_| {
                if sealed {
                    self.sealed_retry = Some(SealedRetry {
                        sequence: manifest.group_sequence,
                        checkpoint: manifest.checkpoint,
                        reclaim_after: transaction.reclaim_after_unix_millis,
                    });
                }
            })?;
        self.owned_stage = None;
        if let Some(grace) = owned_grace {
            next_root.start_retirement_grace(grace);
        }
        let retired_root = Arc::clone(&self.root);
        self.root = Arc::new(next_root);
        self.current_root_key = Some(selection.pointer.root_key);
        self.current_version = Some(current_metadata.version_token);
        if object_owned {
            self.object_writer = selection.object_writer;
        }
        self.checkpoint_override = selection.checkpoint_override;
        let retired_lease = Arc::downgrade(&retired_root);
        for retired in newly_retired {
            self.retired_leases
                .insert(retired.object_key, Weak::clone(&retired_lease));
        }
        drop(retired_root);
        if let Some(marker) = marker {
            self.complete_transaction(&marker);
        }
        Ok(Some(SelectedGroup {
            manifest,
            fresh: index.is_none().then_some(FreshObjects {
                entry,
                manifest_bytes,
                page: page_ref,
                page_bytes,
                artifacts: artifact_objects,
            }),
        }))
    }

    fn prepare_catalog_page(
        &self,
        last: Option<CatalogPage>,
        entry: &CatalogGroupEntry,
    ) -> TelemetryResult<(CatalogPage, Vec<u8>, bool)> {
        let global_limit = self.config.max_control_object_bytes;
        let byte_limit = self
            .max_published_page_bytes
            .map(|limit| limit.min(global_limit));
        let previous_sequence = last.as_ref().map(|page| page.page_sequence);
        if let Some(mut page) = last
            && page.groups.len() < self.config.groups_per_page
            && byte_limit.is_none_or(|limit| {
                self.root
                    .pages
                    .last()
                    .is_some_and(|reference| reference.page_bytes < limit)
            })
        {
            page.groups.push(entry.clone());
            page.validate(self.shard_id, self.partition, self.config.groups_per_page)?;
            // Serialized keys and group summaries can vary even when entry counts match.
            let bytes = encode_json(&page, "catalog page")?;
            if byte_limit
                .is_none_or(|limit| u64::try_from(bytes.len()).unwrap_or(u64::MAX) <= limit)
            {
                ensure_control_size(bytes.len(), global_limit, "catalog page")?;
                return Ok((page, bytes, true));
            }
        }
        let page_sequence = match previous_sequence {
            None => 0,
            Some(sequence) => sequence.checked_add(1).ok_or_else(|| {
                TelemetryError::ObjectStore("catalog page sequence exhausted".into())
            })?,
        };
        let page = CatalogPage {
            format_version: TIER_FORMAT_VERSION,
            page_sequence,
            shard_id: self.shard_id.get(),
            topic_id: self.partition.topic_id.get().to_string(),
            partition_id: self.partition.partition_id.get(),
            groups: vec![entry.clone()],
        };
        page.validate(self.shard_id, self.partition, self.config.groups_per_page)?;
        let bytes = encode_json(&page, "catalog page")?;
        ensure_control_size(
            bytes.len(),
            byte_limit.unwrap_or(global_limit),
            "catalog page",
        )?;
        Ok((page, bytes, false))
    }
}
