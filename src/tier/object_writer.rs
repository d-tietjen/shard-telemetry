//! Diskless writer ownership lives on the same conditional CURRENT that
//! selects the data. A second object used as a lease could not stop a delayed
//! compare from an exporter whose request already left the process.
use super::*;

#[cfg(test)]
mod tests;

const VERSION: u8 = 1;
const SOURCES: usize = 3;

// Three live cursors, a rollback copy and the transaction/selection
// candidates for one active lane. Each owns at most two 32-byte tokens.
pub(crate) const REPLAY_BYTES_PER_OWNER: usize =
    6 * (size_of::<Cursor>() + 64) + size_of::<History>() + size_of::<[Option<Key>; SOURCES]>();

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Source {
    Batch,
    #[cfg(feature = "eden-logger")]
    Logger = 1,
    #[cfg(feature = "fast-telemetry")]
    Snapshot = 2,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Key {
    // Use network order so comparisons retain the full u128 order in JSON.
    pub id: [u8; 16],
    pub digest: [u8; 32],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Claim {
    pub source: Source,
    pub key: Key,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Selected {
    pub sequence: u64,
    pub first: u64,
    pub next: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Entry {
    key: Key,
    // A transaction left before selection binds its ID but owns no offsets.
    selected: Option<Selected>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Cursor {
    version: u8,
    archive: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) fence: Option<String>,
    owners: u16,
    generation: u64,
    position: Option<TierCheckpoint>,
    entries: [Option<Entry>; SOURCES],
}

fn uncertain() -> TelemetryError {
    TelemetryError::CorruptTier("unproven object writer position or generation".into())
}

impl Cursor {
    fn same_archive(&self, other: &Self) -> bool {
        self.archive == other.archive
            && self.owners == other.owners
            && self.version == other.version
    }

    fn validate(&self, root: &CatalogRoot, owners: u16) -> TelemetryResult<()> {
        if self.owners != owners
            || self.version != VERSION
            || self.archive.len() != 32
            || !self.archive.bytes().all(|b| b.is_ascii_hexdigit())
            || self
                .fence
                .as_ref()
                .is_some_and(|s| s.len() != 32 || !s.bytes().all(|b| b.is_ascii_hexdigit()))
            || self.generation == 0
            || self.position != root.latest_checkpoint
        {
            return Err(uncertain());
        }
        // The object-only append stream starts at zero. A retention gap,
        // compaction boundary or uncertain page cannot establish a resume.
        let (mut sequence, mut offset) = (0, 0);
        for page in &root.pages {
            let next = page.last_checkpoint;
            if page.first_group_sequence != sequence
                || page.first_offset != offset
                || sequence.checked_add(u64::from(page.group_count))
                    != Some(next.next_placement_sequence)
                || page.last_group_sequence.checked_add(1) != Some(next.next_placement_sequence)
                || page.last_offset.checked_add(1) != Some(next.next_offset)
            {
                return Err(uncertain());
            }
            sequence = next.next_placement_sequence;
            offset = next.next_offset;
        }
        if sequence != root.generation
            || root.next_block_id < sequence
            || root.next_block_id > offset
        {
            return Err(uncertain());
        }
        self.check_ranges(sequence, offset)
    }

    fn check_ranges(&self, sequence: u64, offset: u64) -> TelemetryResult<()> {
        for selected in self.entries.iter().flatten().filter_map(|e| e.selected) {
            if selected.first >= selected.next
                || selected.next > offset
                || selected.sequence >= sequence
            {
                return Err(uncertain());
            }
        }
        Ok(())
    }

    fn bind_unselected(&mut self, pending: &Self) -> TelemetryResult<()> {
        for (slot, candidate) in self.entries.iter_mut().zip(pending.entries) {
            if let Some(entry) = candidate {
                if slot.is_some_and(|old| old.key.id == entry.key.id && old.key != entry.key) {
                    return Err(uncertain());
                }
                if slot.is_none_or(|old| old.key.id < entry.key.id) {
                    *slot = Some(Entry {
                        key: entry.key,
                        selected: None,
                    });
                }
            }
        }
        Ok(())
    }
}

/// All owner and signal lanes share the same high-water mark per input API.
/// Comparing the whole submission before dispatch also catches a changed
/// payload whose new routing no longer touches any original partition.
#[derive(Default)]
pub(crate) struct History([Option<Key>; SOURCES]);

impl History {
    pub fn admit(&mut self, claim: Claim) -> Result<(), &'static str> {
        let slot = &mut self.0[claim.source as usize];
        if let Some(old) = slot {
            if old.id > claim.key.id {
                return Err("object batch ID is outside the retry window");
            }
            if old.id == claim.key.id && old.digest != claim.key.digest {
                return Err("object batch ID reused with different contents");
            }
        }
        *slot = Some(claim.key);
        Ok(())
    }

    fn observe(&mut self, cursor: &Cursor) -> TelemetryResult<()> {
        for (latest, entry) in self.0.iter_mut().zip(cursor.entries) {
            if let Some(entry) = entry {
                if latest.is_some_and(|old| old.id == entry.key.id && old != entry.key) {
                    return Err(uncertain());
                }
                if latest.is_none_or(|old| old.id < entry.key.id) {
                    *latest = Some(entry.key);
                }
            }
        }
        Ok(())
    }
}

type Tier = TelemetryObjectTier<SharedTelemetryObjectStore>;

/// Validate every input before changing a single remote version. A restart
/// following a partial rotation can encounter several fencing generations
/// for the same archive. Advance beyond all of them.
pub(crate) struct Recovery {
    owners: u16,
    resume: bool,
    archive: Option<String>,
    pub generation: u64,
    pub history: History,
}

impl Recovery {
    pub fn new(owners: u16, resume: bool) -> Self {
        Self {
            owners,
            resume,
            archive: None,
            generation: 1,
            history: History::default(),
        }
    }

    pub fn discover(&mut self, tier: &mut Tier) -> TelemetryResult<Vec<u8>> {
        let budget = tier
            .recovery_reservation
            .as_ref()
            .ok_or_else(uncertain)?
            .read_budget()?;
        let current = tier.checked_current_metadata()?;
        let pending_key = tier.pending_key();
        let pending = tier.store.head(&pending_key)?;
        let mut cursor = match (self.resume, current) {
            (false, None) if pending.is_none() => Box::new(Cursor {
                version: VERSION,
                archive: self
                    .archive
                    .get_or_insert_with(|| tier.transaction_id(0))
                    .clone(),
                fence: None,
                owners: self.owners,
                generation: 1,
                position: None,
                entries: [None; SOURCES],
            }),
            (false, _) => {
                return Err(TelemetryError::InvalidConfig(
                    "object writer requires a fresh archive",
                ));
            }
            (true, None) => return Err(uncertain()),
            (true, Some(metadata)) => {
                let (selection, _) = tier.read_selection(
                    &format!("{}/CURRENT", tier.namespace),
                    &metadata,
                    Some(&budget),
                )?;
                if selection.selected_root_key() != tier.current_root_key.as_deref()
                    || selection.pointer.generation != tier.root.generation
                    || selection.checkpoint_override.is_some()
                    || selection.repacked
                    || selection.fence.is_some()
                {
                    return Err(uncertain());
                }
                if selection.pointer.generation == 0 {
                    let (canonical, _) = CatalogSelection::empty_fence(
                        tier.shard_id,
                        tier.partition,
                        String::new(),
                    )?;
                    if selection.pointer != canonical.pointer {
                        return Err(uncertain());
                    }
                }
                let mut cursor = selection.object_writer.ok_or_else(uncertain)?;
                cursor.validate(&tier.root, self.owners)?;
                if cursor.fence.take().is_none() && tier.root.generation == 0 {
                    return Err(uncertain());
                }
                if self.archive.get_or_insert_with(|| cursor.archive.clone()) != &cursor.archive {
                    return Err(uncertain());
                }
                self.generation = self
                    .generation
                    .max(cursor.generation.checked_add(1).ok_or_else(uncertain)?);
                cursor
            }
        };
        if pending.is_none()
            && (cursor.position.is_some() || cursor.entries.iter().any(Option::is_some))
        {
            return Err(uncertain());
        }
        if let Some(metadata) = pending {
            if metadata.version_token.is_empty() {
                return Err(uncertain());
            }
            tier.validate_pending_metadata(&metadata)?;
            let transaction = tier.read_transaction(&pending_key, &metadata, Some(&budget))?;
            let candidate = transaction.object_writer.as_deref().ok_or_else(uncertain)?;
            if !cursor.same_archive(candidate)
                || candidate.fence.is_some()
                || candidate.generation == 0
                || candidate.generation > cursor.generation
            {
                return Err(uncertain());
            }
            if tier.current_root_key.as_deref() == Some(transaction.target_root_key.as_str()) {
                if transaction.released
                    || transaction.target_generation != tier.root.generation
                    || candidate.position != cursor.position
                    || candidate.entries != cursor.entries
                {
                    return Err(uncertain());
                }
            } else {
                let next = candidate.position.ok_or_else(uncertain)?;
                if tier.root.generation.checked_add(1) != Some(transaction.target_generation)
                    || next.next_placement_sequence != transaction.target_generation
                    || next.next_offset <= cursor.position.map_or(0, |p| p.next_offset)
                {
                    return Err(uncertain());
                }
                candidate.check_ranges(next.next_placement_sequence, next.next_offset)?;
                cursor.bind_unselected(candidate)?;
            }
        }
        self.history.observe(&cursor)?;
        tier.object_writer = Some(cursor);
        if tier.partition.topic_id == TelemetrySignal::Metrics.topic_id()
            && tier.root.latest_checkpoint.is_some()
        {
            CatalogStartup::bounded_metric_state(tier, &budget)?.ok_or_else(uncertain)
        } else {
            Ok(Vec::new())
        }
    }
}

impl<S: TelemetryObjectStore> TelemetryObjectTier<S> {
    pub(crate) fn fence_object_writer(&mut self, generation: u64) -> TelemetryResult<()> {
        let base = self.checked_current_metadata()?;
        self.object_writer
            .as_mut()
            .ok_or_else(uncertain)?
            .generation = generation;
        self.fence_log_or_empty(base.as_ref())
    }

    pub(crate) fn check_object_writer(&self) -> TelemetryResult<()> {
        self.verify_current_pointer()
    }

    // A superseded compare can no longer win. Recover only the exact keys
    // of its unreachable transaction, using versioned marker replacement.
    pub(super) fn fenced_object_transaction(
        &self,
        tx: &CatalogTransaction,
    ) -> TelemetryResult<bool> {
        let Some(active) = self.object_writer.as_deref() else {
            return Ok(false);
        };
        let prior = tx.object_writer.as_deref().ok_or_else(uncertain)?;
        if !active.same_archive(prior)
            || prior.generation > active.generation
            || self.root.generation.checked_add(1) != Some(tx.target_generation)
        {
            return Err(uncertain());
        }
        Ok(prior.generation < active.generation)
    }

    pub(crate) fn replay_object(&self, claim: Claim) -> TelemetryResult<Option<Selected>> {
        let cursor = self.object_writer.as_deref().ok_or_else(uncertain)?;
        if let Some(entry) = cursor.entries[claim.source as usize] {
            if entry.key.id > claim.key.id
                || (entry.key.id == claim.key.id && entry.key != claim.key)
            {
                return Err(uncertain());
            }
            if entry.key == claim.key && entry.selected.is_some() {
                self.verify_current_pointer()?;
                return Ok(entry.selected);
            }
        }
        Ok(None)
    }

    pub(crate) fn select_object_group(
        &mut self,
        group: StagedGroup,
        recovery: Option<&SignalRecovery>,
        checkpoint: TierCheckpoint,
        entries: impl Iterator<Item = (Claim, Selected)>,
    ) -> TelemetryResult<()> {
        let cursor = self.object_writer.as_mut().ok_or_else(uncertain)?;
        let mut previous = cursor.clone();
        cursor.position = Some(checkpoint);
        for (claim, range) in entries {
            cursor.entries[claim.source as usize] = Some(Entry {
                key: claim.key,
                selected: Some(range),
            });
        }
        match self.publish_sealed_group(group, recovery) {
            Ok(_) => Ok(()),
            Err(error) => {
                if self.sealed_retry_checkpoint().is_none() {
                    // Preserve a refused ID through a later unrelated append.
                    // It has no selected interval until an exact retry succeeds.
                    previous
                        .bind_unselected(self.object_writer.as_deref().ok_or_else(uncertain)?)?;
                    self.object_writer = Some(previous);
                }
                Err(error)
            }
        }
    }
}
