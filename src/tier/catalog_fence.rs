//! A detached log repacker and the edge owner can publish concurrently. Only
//! CURRENT can fence an already dispatched selection. Signal PENDING changes
//! by versioned replacement, including reclamation of an abandoned attempt.
//! A view writer can also leave a CURRENT compare in flight after a timeout.
use super::catalog_recovery_publication::{CatalogRecoveryReservation, published_root_charge};
use super::*;

impl CatalogSelection {
    /// The namespace owns at most one immutable EMPTY control. Its canonical
    /// key and bytes survive concurrent recovery, including a crash before
    /// the conditional create. Legacy readers see a normal generation-zero
    /// root even if the first publisher never returns.
    pub(super) fn empty_fence(
        shard_id: ShardId,
        partition: TopicPartition,
        nonce: String,
    ) -> TelemetryResult<(Self, Vec<u8>)> {
        let bytes = encode_json(
            &CatalogRoot::empty(shard_id, partition),
            "empty catalog root",
        )?;
        let namespace = catalog_namespace(shard_id, partition);
        let selection = Self {
            object_writer: None,
            pointer: CatalogPointer {
                format_version: TIER_FORMAT_VERSION,
                generation: 0,
                root_key: format!("{namespace}/EMPTY"),
                root_bytes: bytes.len() as u64,
                root_checksum: checksum_bytes(&bytes),
            },
            checkpoint_override: None,
            repacked: false,
            fence: Some(nonce),
            view_positions: None,
            view_base_generation: None,
            view_rewrite_generation: None,
            projection_schema_revision: None,
        };
        Ok((selection, bytes))
    }

    pub(super) fn signal_partition(partition: TopicPartition) -> bool {
        [
            TelemetrySignal::Logs,
            TelemetrySignal::Traces,
            TelemetrySignal::Metrics,
        ]
        .iter()
        .any(|signal| signal.topic_id() == partition.topic_id)
    }

    pub(super) fn projection_partition(partition: TopicPartition) -> bool {
        partition.topic_id.get().to_be_bytes().starts_with(b"PROJ")
    }

    pub(super) fn selected_projection(&self, partition: TopicPartition) -> bool {
        Self::projection_partition(partition)
            && !self.repacked
            && self.checkpoint_override.is_none()
            && self
                .view_positions
                .as_ref()
                .is_none_or(|map| !map.is_empty())
    }

    /// A first fence can create a synthetic EMPTY anchor. A view's existing
    /// generation-zero root instead owns its selected input positions.
    pub(super) fn selected_root_key(&self) -> Option<&str> {
        ((self.fence.is_none() && self.object_writer.is_none())
            || self.pointer.generation != 0
            || self.view_positions.is_some())
        .then_some(self.pointer.root_key.as_str())
    }
}

fn same_coverage(old: &CatalogRoot, new: &CatalogRoot) -> bool {
    old.latest_checkpoint == new.latest_checkpoint
        && old.next_block_id == new.next_block_id
        && old.pages.len() == new.pages.len()
        && old.pages.iter().zip(&new.pages).all(|(old, new)| {
            old.page_sequence == new.page_sequence
                && old.first_group_sequence == new.first_group_sequence
                && old.last_group_sequence == new.last_group_sequence
                && old.last_checkpoint == new.last_checkpoint
                && old.group_count == new.group_count
                && old.first_offset == new.first_offset
                && old.last_offset == new.last_offset
                && old.min_timestamp_unix_nanos == new.min_timestamp_unix_nanos
                && old.max_timestamp_unix_nanos == new.max_timestamp_unix_nanos
                && old.min_signal_identity == new.min_signal_identity
                && old.max_signal_identity == new.max_signal_identity
                && old.correlation_filter == new.correlation_filter
        })
}

impl<S: TelemetryObjectStore> TelemetryObjectTier<S> {
    pub(super) fn signal_partition(&self) -> bool {
        CatalogSelection::signal_partition(self.partition)
    }

    pub(super) fn control_budget(&self) -> TelemetryResult<Option<CatalogRecoveryBudget>> {
        if !self.signal_partition() && self.object_writer.is_none() {
            return Ok(None);
        }
        self.recovery_reservation
            .as_ref()
            .map(CatalogRecoveryReservation::read_budget)
            .transpose()
    }

    pub(super) fn read_selection(
        &self,
        key: &str,
        metadata: &ObjectMetadata,
        budget: Option<&CatalogRecoveryBudget>,
    ) -> TelemetryResult<(CatalogSelection, Vec<u8>)> {
        if metadata.bytes > POINTER_READ_LIMIT || metadata.version_token.is_empty() {
            return Err(TelemetryError::CorruptTier(
                "invalid catalog CURRENT metadata".into(),
            ));
        }
        let bytes = if let Some(budget) = budget {
            let bytes = budget.read_control(
                &self.store,
                key,
                metadata.bytes,
                POINTER_READ_LIMIT,
                "catalog CURRENT",
            )?;
            budget.check_json(&bytes, "catalog CURRENT")?;
            bytes
        } else {
            self.store.get(key, metadata.bytes)?
        };
        verify_bytes_metadata(&bytes, metadata, "catalog CURRENT")?;
        Ok((decode_json(&bytes, "catalog CURRENT")?, bytes))
    }

    /// Reissue the verified selection with a different body *before* deleting
    /// any staged keys. A competing selection can win or be fenced, never both.
    pub(super) fn fence_expired_signal(&mut self) -> TelemetryResult<()> {
        let base = self.checked_current_metadata()?;
        self.fence_signal_or_empty(base.as_ref(), true)
    }

    pub(super) fn fence_log_or_empty(
        &mut self,
        base: Option<&ObjectMetadata>,
    ) -> TelemetryResult<()> {
        self.fence_signal_or_empty(base, false)
    }

    fn fence_signal_or_empty(
        &mut self,
        base: Option<&ObjectMetadata>,
        restore_unselected_writer: bool,
    ) -> TelemetryResult<()> {
        let key = format!("{}/CURRENT", self.namespace);
        let nonce = self.transaction_id(self.root.generation);
        let (mut selection, empty_root) = if let Some(metadata) = base {
            let (mut current, _) =
                self.read_selection(&key, metadata, self.control_budget()?.as_ref())?;
            if current.pointer.generation != self.root.generation
                || current.selected_root_key() != self.current_root_key.as_deref()
                || current.checkpoint_override != self.checkpoint_override
                || current.fence.as_ref() == Some(&nonce)
            {
                return Err(TelemetryError::CorruptTier(
                    "catalog fence base changed".into(),
                ));
            }
            current.fence = Some(nonce);
            (current, None)
        } else {
            let (selection, empty) =
                CatalogSelection::empty_fence(self.shard_id, self.partition, nonce)?;
            (selection, Some(empty))
        };
        let mut restored_writer = None;
        if let Some(writer) = &self.object_writer {
            // Older readers allow the top-level fence only on logs and
            // projections. Keep our nonce inside the optional writer state.
            if restore_unselected_writer {
                restored_writer = Some(super::object_writer::Cursor::rotate_unselected(
                    &mut selection,
                    writer,
                    &self.namespace,
                )?);
            } else {
                writer.rotate(&mut selection)?;
            }
        }
        let bytes = selection.encode()?;
        if let Some(reservation) = &mut self.recovery_reservation {
            reservation.reserve_fence(published_root_charge(
                self.namespace.capacity(),
                &self.root,
                &selection.pointer,
                &bytes,
                &encode_json(self.root.as_ref(), "catalog root")?,
            )?)?;
        }
        if let Some(empty) = empty_root {
            ensure_control_size(
                empty.len(),
                self.config.max_control_object_bytes,
                "empty catalog root",
            )?;
            let metadata = self
                .store
                .put_bytes_if_absent(&selection.pointer.root_key, &empty)?;
            verify_bytes_metadata(&empty, &metadata, "empty catalog root")?;
        }
        self.install_fence(&key, &bytes)?;
        if let Some(writer) = restored_writer {
            self.object_writer = Some(Box::new(writer));
        }
        if let Some(reservation) = &mut self.recovery_reservation {
            reservation.settle(false)?;
        }
        Ok(())
    }

    /// The retry may have advanced its in-memory cursor or prepared a
    /// replacement root. Fence the durable selection exactly as we found it.
    pub(super) fn fence_expired_projection(
        &mut self,
        base: Option<&ObjectMetadata>,
        receipt: Option<&mut RefreshReceipt>,
    ) -> TelemetryResult<()> {
        let Some(metadata) = base else {
            if self.root.generation != 0
                || self.current_root_key.is_some()
                || self.current_version.is_some()
            {
                return Err(TelemetryError::CorruptTier(
                    "missing projection fence base".into(),
                ));
            }
            // Never select the retry's provisional schema or cursor. Only a
            // conditional create of the canonical EMPTY root can win here.
            return self.fence_signal_or_empty(None, false);
        };
        let key = format!("{}/CURRENT", self.namespace);
        let budget = self
            .recovery_reservation
            .as_ref()
            .map(CatalogRecoveryReservation::read_budget)
            .transpose()?;
        let (mut current, _) = self.read_selection(&key, metadata, budget.as_ref())?;
        let nonce = match &receipt {
            Some(receipt) => receipt.fence_nonce(&metadata.version_token),
            None => self.transaction_id(self.root.generation),
        };
        if !current.selected_projection(self.partition)
            || current.pointer.generation != self.root.generation
            || current.selected_root_key() != self.current_root_key.as_deref()
            || current.fence.as_ref() == Some(&nonce)
        {
            return Err(TelemetryError::CorruptTier(
                "projection fence base changed".into(),
            ));
        }
        current.fence = Some(nonce);
        let bytes = current.encode()?;
        if let Some(reservation) = &mut self.recovery_reservation {
            reservation.reserve_checkpoint(&bytes)?;
        }
        if let Some(receipt) = receipt {
            receipt.remember_fence(&bytes);
        }
        self.install_fence(&key, &bytes)?;
        if let Some(reservation) = &mut self.recovery_reservation {
            reservation.settle(true)?;
        }
        Ok(())
    }

    pub(super) fn install_fence(&mut self, key: &str, bytes: &[u8]) -> TelemetryResult<()> {
        let metadata = self
            .store
            .compare_and_swap(key, self.current_version.as_deref(), bytes)?;
        verify_bytes_metadata(bytes, &metadata, "catalog CURRENT fence")?;
        if metadata.version_token.is_empty()
            || self.current_version.as_ref() == Some(&metadata.version_token)
        {
            return Err(TelemetryError::ObjectStoreUnavailable(
                "catalog fence did not advance its version".into(),
            ));
        }
        self.current_version = Some(metadata.version_token);
        self.deferred_selection = None;
        Ok(())
    }

    /// Recognize a fence or a physical rewrite of either the base we hold, or
    /// the exact root whose acknowledgement was lost. A matching checkpoint
    /// alone cannot identify a selected append from a different publisher.
    pub(super) fn adopt_signal_selection(&mut self) -> TelemetryResult<Option<ObjectMetadata>> {
        if self.object_writer.is_some() {
            // A generation change is a takeover even when coverage is unchanged.
            return Ok(None);
        }
        let key = format!("{}/CURRENT", self.namespace);
        let Some(metadata) = self.store.head(&key)? else {
            return Ok(None);
        };
        if self.current_version.as_ref() == Some(&metadata.version_token) {
            return Ok(None);
        }
        let budget = self.control_budget()?;
        let (selection, bytes) = self.read_selection(&key, &metadata, budget.as_ref())?;
        if (selection.repacked && self.partition.topic_id != TelemetrySignal::Logs.topic_id())
            || (!selection.repacked && selection.fence.is_none())
        {
            return Ok(None);
        }
        let pointer = &selection.pointer;
        let read = |candidate| {
            Self::read_catalog_root(
                &self.store,
                self.shard_id,
                self.partition,
                self.config,
                candidate,
                budget.as_ref(),
            )
        };
        let root = read(&selection)?;
        let ancestor = |generation, name: &str| {
            selection.repacked
                && pointer.generation > generation
                && root
                    .retired_objects
                    .iter()
                    .any(|retired| retired.object_key == name)
        };
        let same_root = pointer.generation == self.root.generation
            && selection.selected_root_key() == self.current_root_key.as_deref();
        let base = selection.checkpoint_override == self.checkpoint_override
            && (same_root
                || self
                    .current_root_key
                    .as_deref()
                    .is_some_and(|name| ancestor(self.root.generation, name)))
            && same_coverage(&self.root, &root);
        let charge = self
            .recovery_reservation
            .as_ref()
            .map(|_| {
                published_root_charge(
                    self.namespace.capacity(),
                    &root,
                    pointer,
                    &bytes,
                    &encode_json(&root, "catalog root")?,
                )
            })
            .transpose()?;
        if !base {
            let Some(candidate) = self.deferred_selection.as_deref() else {
                return Ok(None);
            };
            if candidate.checkpoint_override != selection.checkpoint_override {
                return Ok(None);
            }
            if candidate.pointer != *pointer {
                if !ancestor(candidate.pointer.generation, &candidate.pointer.root_key) {
                    return Ok(None);
                }
                if let (Some(budget), Some(charge)) = (&budget, charge) {
                    budget.retain(charge.retained, "repacked catalog")?;
                }
                if !same_coverage(&read(candidate)?, &root) {
                    return Ok(None);
                }
            }
        }
        if self.store.head(&key)?.as_ref() != Some(&metadata) {
            return Ok(None);
        }
        if let (Some(reservation), Some(charge)) = (&mut self.recovery_reservation, charge) {
            reservation.reserve_adopted_root(charge, !base)?;
            reservation.settle(true)?;
        }
        if !same_root {
            let lease = Arc::downgrade(&self.root);
            for retired in &root.retired_objects {
                self.retired_leases
                    .entry(retired.object_key.clone())
                    .or_insert_with(|| lease.clone());
            }
            self.current_root_key = Some(selection.pointer.root_key);
            self.root = Arc::new(root);
        }
        self.current_version = Some(metadata.version_token.clone());
        self.checkpoint_override = selection.checkpoint_override;
        self.committed_marker = None;
        self.deferred_selection = None;
        Ok(Some(metadata))
    }

    /// A failed signal transaction leaves a small versioned release record.
    /// A delayed release must lose if a new publisher already owns PENDING.
    pub(super) fn release_transaction(
        &self,
        transaction: &CatalogTransaction,
        token: &str,
    ) -> TelemetryResult<Option<String>> {
        let key = self.pending_key();
        if !self.signal_partition() {
            self.store.delete(&key)?;
            return Ok(None);
        }
        self.release_marker(transaction, Some(token)).map(Some)
    }

    pub(super) fn release_marker(
        &self,
        transaction: &CatalogTransaction,
        token: Option<&str>,
    ) -> TelemetryResult<String> {
        let key = self.pending_key();
        let released = CatalogTransaction {
            format_version: transaction.format_version,
            transaction_id: transaction.transaction_id.clone(),
            target_generation: transaction.target_generation,
            target_root_key: transaction.target_root_key.clone(),
            reclaim_after_unix_millis: 1,
            owned_objects: vec![transaction.target_root_key.clone()],
            owned_uploads: false,
            owned_settled: false,
            released: true,
        };
        let bytes = encode_json(&released, "released catalog PENDING")?;
        ensure_control_size(
            bytes.len(),
            self.config.max_control_object_bytes,
            "released catalog PENDING",
        )?;
        let result = self.store.compare_and_swap(&key, token, &bytes)?;
        verify_bytes_metadata(&bytes, &result, "released catalog PENDING")?;
        if result.version_token.is_empty() || Some(result.version_token.as_str()) == token {
            return Err(TelemetryError::ObjectStoreUnavailable(
                "released signal marker did not advance its version".into(),
            ));
        }
        Ok(result.version_token)
    }
}
