use super::catalog_recovery_publication::published_root_charge;
use super::*;

impl ObjectTierConfig {
    /// A remote reader can still pin the previous generation while the
    /// replacement uploads. Keep a full grace window after the latest
    /// permitted start of selection. Zero grace keeps local cleanup immediate.
    pub(super) fn view_retirement_window(&self) -> (u64, u64) {
        let now = unix_time_millis();
        let lease = u64::try_from(self.transaction_lease.as_millis()).unwrap_or(u64::MAX);
        let deadline = now.saturating_add(lease);
        let grace =
            u64::try_from(self.retirement_grace.as_nanos().div_ceil(1_000_000)).unwrap_or(u64::MAX);
        let delete_after = if grace == 0 {
            now
        } else {
            deadline.saturating_add(grace)
        };
        (deadline, delete_after)
    }
}

impl<S: TelemetryObjectStore> TelemetryObjectTier<S> {
    /// Removes complete groups older than `cutoff_timestamp_unix_nanos`.
    ///
    /// The transaction is bounded by `max_retired_objects`, rewrites only pages
    /// that actually lose groups, and records every relinquished key in the new
    /// root before `CURRENT` advances. The newest group remains as the durable
    /// recovery checkpoint anchor. No object listing or reachability scan occurs.
    pub fn retain_since_timestamp(
        &mut self,
        cutoff_timestamp_unix_nanos: u64,
    ) -> TelemetryResult<TierRetentionReport> {
        self.retain_selected(cutoff_timestamp_unix_nanos, None)
    }

    fn retain_selected(
        &mut self,
        cutoff_timestamp_unix_nanos: u64,
        sized_generation: Option<u64>,
    ) -> TelemetryResult<TierRetentionReport> {
        self.reclaim_retired_objects()?;
        let signal_marker = if self.signal_partition() && self.sealed_retry.is_none() {
            self.reconcile_deferred_selection()?;
            let _ = self.current_write_base()?;
            self.recover_pending_transaction()?
        } else {
            let _ = self.recover_pending_transaction()?;
            let _ = self.current_write_base()?;
            None
        };
        // Byte retention must never apply a cutoff computed for a larger
        // physical layout to a concurrently repacked, smaller selection.
        if sized_generation.is_some_and(|generation| generation != self.root.generation) {
            return Ok(TierRetentionReport::default());
        }
        let Some(final_group_sequence) =
            self.root.pages.last().map(|page| page.last_group_sequence)
        else {
            return Ok(TierRetentionReport::default());
        };
        let available_retirements = self
            .config
            .max_retired_objects
            .saturating_sub(self.root.retired_objects.len())
            .saturating_sub(1);
        if available_retirements < 3 {
            return Ok(TierRetentionReport::default());
        }
        let next_generation =
            self.root.generation.checked_add(1).ok_or_else(|| {
                TelemetryError::ObjectStore("catalog generation exhausted".into())
            })?;
        let transaction_id = self.transaction_id(next_generation);

        let mut next_pages = Vec::with_capacity(self.root.pages.len());
        let mut replacement_objects = Vec::new();
        let mut retired_keys = Vec::new();
        let mut report = TierRetentionReport::default();
        for page_ref in &self.root.pages {
            let page = self.load_page(page_ref)?;
            let mut retained_groups = Vec::with_capacity(page.groups.len());
            let mut page_changed = false;
            for group in page.groups {
                if group.group_sequence == final_group_sequence
                    || group.max_timestamp_unix_nanos >= cutoff_timestamp_unix_nanos
                {
                    retained_groups.push(group);
                    continue;
                }
                let manifest = self.load_group(&group)?;
                let required = 1usize.saturating_add(manifest.artifacts.len());
                let page_key_cost = usize::from(!page_changed);
                if retired_keys
                    .len()
                    .saturating_add(required)
                    .saturating_add(page_key_cost)
                    > available_retirements
                {
                    retained_groups.push(group);
                    continue;
                }
                if !page_changed {
                    retired_keys.push(page_ref.page_key.clone());
                    page_changed = true;
                }
                retired_keys.push(group.manifest_key.clone());
                retired_keys.extend(
                    manifest
                        .artifacts
                        .iter()
                        .map(|artifact| artifact.object_key.clone()),
                );
                report.retired_groups = report.retired_groups.saturating_add(1);
                report.retired_payload_bytes = report
                    .retired_payload_bytes
                    .saturating_add(group.payload_bytes);
            }
            if !page_changed {
                next_pages.push(page_ref.clone());
                continue;
            }
            if retained_groups.is_empty() {
                continue;
            }
            let replacement = CatalogPage {
                format_version: TIER_FORMAT_VERSION,
                page_sequence: page.page_sequence,
                shard_id: page.shard_id,
                topic_id: page.topic_id,
                partition_id: page.partition_id,
                groups: retained_groups,
            };
            replacement.validate(self.shard_id, self.partition, self.config.groups_per_page)?;
            let bytes = encode_json(&replacement, "retained catalog page")?;
            ensure_control_size(
                bytes.len(),
                self.config.max_control_object_bytes,
                "retained catalog page",
            )?;
            let checksum = checksum_bytes(&bytes);
            let key = format!(
                "{}/transactions/{}/pages/page-{:020}-{}.json",
                self.namespace, transaction_id, replacement.page_sequence, checksum
            );
            let metadata = ObjectMetadata {
                bytes: u64::try_from(bytes.len()).unwrap_or(u64::MAX),
                version_token: String::new(),
                content_digest: checksum,
            };
            next_pages.push(CatalogPageRef::from_page(
                &replacement,
                key.clone(),
                &metadata,
            )?);
            replacement_objects.push((key, bytes, metadata));
        }
        if report.retired_groups == 0 {
            return Ok(report);
        }

        report.retired_objects = self.install_pages(
            (next_generation, transaction_id),
            next_pages,
            replacement_objects,
            retired_keys,
            signal_marker,
            None,
        )?;
        self.reclaim_retired_objects()?;
        Ok(report)
    }

    pub(crate) fn pending_view_cleanup(&self) -> bool {
        let count = self.pending_retired_objects();
        count != 0
            && !matches!((&self.view_cleanup, &self.current_root_key),
            (Some(cleanup), Some(key)) if cleanup.settled(key, count))
    }

    pub(crate) fn confirm_empty_view(&mut self) -> TelemetryResult<()> {
        let _ = self.recover_pending_transaction()?;
        self.verify_current_pointer()
    }

    /// Select a view consolidation or schema rewrite under the original CURRENT precondition.
    /// A consumed staging handle cannot expose the transient empty root.
    /// Existing snapshot owners can still follow their immutable pages.
    pub(crate) fn replace_view_rows(
        self,
        source: Option<TierGroupSource>,
        retired: Vec<String>,
    ) -> TelemetryResult<Self> {
        self.replace_rows(source, retired, None)
    }

    pub(crate) fn replace_refresh_rows(
        self,
        source: Option<TierGroupSource>,
        retired: Vec<String>,
        before_select: refresh::BeforeSelect<'_>,
    ) -> TelemetryResult<Self> {
        if self
            .view_positions
            .as_ref()
            .is_none_or(|map| map.len() != 1)
            || self.projection_schema_revision.is_some()
        {
            return Err(TelemetryError::CorruptTier(
                "missing refresh position".into(),
            ));
        }
        self.replace_rows(source, retired, Some(before_select))
    }

    fn replace_rows(
        mut self,
        source: Option<TierGroupSource>,
        retired: Vec<String>,
        before_select: Option<refresh::BeforeSelect<'_>>,
    ) -> TelemetryResult<Self> {
        if (before_select.is_none()
            && self.projection_schema_revision.is_none()
            && (self
                .view_positions
                .as_ref()
                .is_none_or(|map| map.is_empty())
                || self.root.pages.is_empty()))
            || self.checkpoint_override.is_some()
        {
            return Err(TelemetryError::CorruptTier(
                "missing view consolidation anchor".into(),
            ));
        }
        let generation = self.root.generation;
        let next = generation
            .checked_add(1)
            .ok_or_else(|| TelemetryError::ObjectStore("view generation exhausted".into()))?;
        if let Some(source) = source {
            if source.group_sequence != next
                || source.checkpoint.next_placement_sequence != next
                || source
                    .blocks
                    .first()
                    .is_none_or(|block| block.first_offset != 0)
            {
                return Err(TelemetryError::CorruptTier(
                    "invalid view consolidation position".into(),
                ));
            }
            let root = Arc::make_mut(&mut self.root);
            root.pages.clear();
            root.latest_checkpoint = None;
            if generation != 0 {
                self.view_base_generation = Some(generation);
                self.view_rewrite_generation = Some(next);
            }
            self.publish_with_selection(
                source.into(),
                None,
                before_select.is_none(),
                None,
                retired,
                before_select,
            )?
            .expect("view consolidation is mandatory");
        } else {
            // No rows remain. Publish an empty generation with
            // the same source cursors using the page transaction path.
            if before_select.is_none() {
                self.reclaim_retired_objects()?;
            }
            let _ = self.recover_pending_transaction()?;
            self.verify_current_pointer()?;
            self.view_base_generation = Some(next);
            self.view_rewrite_generation = Some(next);
            self.install_pages(
                (next, self.transaction_id(next)),
                Vec::new(),
                Vec::new(),
                retired,
                None,
                before_select,
            )?;
        }
        // The caller can now release the publication permit before deleting
        // old parts. CURRENT owns every remaining key, even after a crash.
        Ok(self)
    }

    fn install_pages(
        &mut self,
        (next_generation, transaction_id): (u64, String),
        next_pages: Vec<CatalogPageRef>,
        replacement_objects: Vec<(String, Vec<u8>, ObjectMetadata)>,
        mut retired_keys: Vec<String>,
        signal_marker: Option<String>,
        before_select: Option<refresh::BeforeSelect<'_>>,
    ) -> TelemetryResult<u64> {
        if let Some(key) = &self.current_root_key {
            retired_keys.push(key.clone());
        } else if self.root.generation != 0
            || (before_select.is_none() && self.projection_schema_revision.is_none())
        {
            return Err(TelemetryError::CorruptTier(
                "nonempty catalog has no selected root key".into(),
            ));
        }
        retired_keys.sort_unstable();
        retired_keys.dedup();
        let window = (self.view_base_generation == Some(next_generation))
            .then(|| self.config.view_retirement_window());
        let delete_after_unix_millis = window.map(|(_, after)| after).unwrap_or_else(|| {
            unix_time_millis().saturating_add(
                u64::try_from(self.config.retirement_grace.as_millis()).unwrap_or(u64::MAX),
            )
        });
        let newly_retired = retired_keys
            .into_iter()
            .map(|object_key| RetiredObject {
                object_key,
                delete_after_unix_millis,
            })
            .collect::<Vec<_>>();
        let retired_count = u64::try_from(newly_retired.len()).unwrap_or(u64::MAX);

        let mut next_root = (*self.root).clone();
        next_root.generation = next_generation;
        next_root.latest_checkpoint = next_pages.last().map(|page| page.last_checkpoint);
        next_root.pages = next_pages;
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
                "retention exhausted the exact retired-object ownership bound".into(),
            ));
        }
        next_root.validate(self.shard_id, self.partition)?;
        let root_bytes = encode_json(&next_root, "retained catalog root")?;
        ensure_control_size(
            root_bytes.len(),
            self.config.max_control_object_bytes,
            "retained catalog root",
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
        let selection = CatalogSelection {
            object_writer: None,
            repacked: false,
            fence: None,
            pointer: CatalogPointer {
                format_version: TIER_FORMAT_VERSION,
                generation: next_root.generation,
                root_key: root_key.clone(),
                root_bytes: root_metadata.bytes,
                root_checksum: root_metadata.content_digest.clone(),
            },
            checkpoint_override: self.checkpoint_override,
            view_positions: self.view_positions.clone(),
            view_base_generation: self.view_base_generation,
            view_rewrite_generation: self.view_rewrite_generation,
            projection_schema_revision: self.projection_schema_revision,
        };
        let pointer = &selection.pointer;
        self.check_projection_snapshot(&next_root, pointer)?;
        let pointer_bytes = selection.encode()?;
        let mut owned_objects = replacement_objects
            .iter()
            .map(|(key, _, _)| key.clone())
            .collect::<Vec<_>>();
        owned_objects.push(root_key);
        let transaction = CatalogTransaction {
            format_version: TIER_FORMAT_VERSION,
            transaction_id,
            target_generation: next_generation,
            target_root_key: pointer.root_key.clone(),
            reclaim_after_unix_millis: window.map(|(lease, _)| lease).unwrap_or_else(|| {
                unix_time_millis().saturating_add(
                    u64::try_from(self.config.transaction_lease.as_millis()).unwrap_or(u64::MAX),
                )
            }),
            owned_objects,
            owned_uploads: false,
            owned_settled: false,
            released: false,
        };
        let recovery = if self.recovery_reservation.is_some() {
            let root = published_root_charge(
                self.namespace.capacity(),
                &next_root,
                pointer,
                &pointer_bytes,
                &root_bytes,
            )?;
            // Retention preserves the newest metric snapshot and can only shrink
            // its page. Keep the recovery charge of the selected metric anchor.
            Some((root, None))
        } else {
            None
        };
        let marker = self.begin_transaction(&transaction, recovery, signal_marker)?;
        let staged = (|| -> TelemetryResult<()> {
            for (key, bytes, expected) in &replacement_objects {
                let stored = self.store.put_bytes_if_absent(key, bytes)?;
                verify_object_metadata(&stored, expected, "retained catalog page")?;
            }
            let stored_root = self
                .store
                .put_bytes_if_absent(&pointer.root_key, &root_bytes)?;
            verify_object_metadata(&stored_root, &root_metadata, "retained catalog root")?;
            if let Some(check) = before_select {
                check(self.refresh_receipt(&pointer_bytes))?;
            }
            Ok(())
        })();
        if let Err(error) = staged {
            return Err(self.abort_transaction(&transaction, &marker, error));
        }
        if (self.signal_partition() || window.is_some())
            && unix_time_millis() >= transaction.reclaim_after_unix_millis
        {
            let error = TelemetryError::ObjectStoreUnavailable(
                if window.is_some() {
                    "view rewrite lease expired before catalog selection"
                } else {
                    "signal retention lease expired before catalog selection"
                }
                .into(),
            );
            return Err(self.abort_transaction(&transaction, &marker, error));
        }
        let current_metadata = self.select_current(&selection, &pointer_bytes)?;
        let retired_root = Arc::clone(&self.root);
        self.root = Arc::new(next_root);
        self.current_root_key = Some(selection.pointer.root_key);
        self.current_version = Some(current_metadata.version_token);
        self.checkpoint_override = selection.checkpoint_override;
        let retired_lease = Arc::downgrade(&retired_root);
        for retired in newly_retired {
            self.retired_leases
                .insert(retired.object_key, Weak::clone(&retired_lease));
        }
        drop(retired_root);
        self.complete_transaction(&marker);
        Ok(retired_count)
    }

    /// Removes the oldest complete groups until selected compressed payloads
    /// fit `max_payload_bytes`.
    ///
    /// The newest group remains as the recovery anchor even when it alone is
    /// larger than the configured budget. Callers should therefore configure
    /// a budget at least as large as one maximum group payload.
    pub fn retain_to_payload_bytes(
        &mut self,
        max_payload_bytes: u64,
    ) -> TelemetryResult<TierRetentionReport> {
        if max_payload_bytes == 0 {
            return Err(TelemetryError::InvalidConfig(
                "object-tier payload budget must be nonzero",
            ));
        }
        if self.signal_partition() && self.sealed_retry.is_none() {
            self.reconcile_deferred_selection()?;
            let _ = self.current_write_base()?;
        } else if self.deferred_selection.is_some() {
            let _ = self.recover_pending_transaction()?;
            self.verify_current_pointer()?;
        }
        let Some(final_group_sequence) =
            self.root.pages.last().map(|page| page.last_group_sequence)
        else {
            return Ok(TierRetentionReport::default());
        };
        let mut total = 0_u64;
        let mut candidates = Vec::new();
        for page_ref in &self.root.pages {
            let page = self.load_page(page_ref)?;
            for group in &page.groups {
                total = total.saturating_add(group.payload_bytes);
                if group.group_sequence != final_group_sequence {
                    candidates.push((
                        group.max_timestamp_unix_nanos,
                        group.group_sequence,
                        group.payload_bytes,
                    ));
                }
            }
        }
        if total <= max_payload_bytes {
            return Ok(TierRetentionReport::default());
        }
        candidates.sort_unstable();
        let mut cutoff = None;
        for (timestamp, _, bytes) in candidates {
            if total <= max_payload_bytes {
                break;
            }
            total = total.saturating_sub(bytes);
            cutoff = Some(timestamp.saturating_add(1));
        }
        cutoff.map_or(Ok(TierRetentionReport::default()), |cutoff| {
            self.retain_selected(cutoff, Some(self.root.generation))
        })
    }
}
