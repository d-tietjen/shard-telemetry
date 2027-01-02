//! Diskless writer ownership lives on the same conditional CURRENT that
//! selects the data. A second object used as a lease could not stop a delayed
//! compare from an exporter whose request already left the process.
use super::catalog_recovery_publication::RecoveryCharge;
use super::*;

#[cfg(test)]
mod tests;

const VERSION: u8 = 2;
// The standard in-memory group consists of a payload, index, manifest, page
// and root. An interrupted group never acquires a sixth key.
const STAGED_KEYS: usize = 5;
// A takeover may add a 32-byte fence and widen generation and proof fields.
// Leave room for this while the entire claim is still retained.
const ROTATION_SLACK: usize = 256;
const SOURCES: usize = 3;

// Three live cursors, rollback, proposed selection, the remote claim and
// its readback. Also reserve the decoded base claim retained while preparing
// the next page. The catalog allowance covers encoding and decoding scratch.
pub(crate) const REPLAY_BYTES_PER_OWNER: usize = 7 * (size_of::<Cursor>() + 64)
    // Two live cursor copies can each retain a bounded journal-ID vector.
    + 4 * POINTER_READ_LIMIT as usize
    + size_of::<History>()
    + size_of::<[Option<Key>; SOURCES]>();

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
    // The first owner/logs CURRENT stays provisional until every lane exists.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    initializing: bool,
    position: Option<TierCheckpoint>,
    entries: [Option<Entry>; SOURCES],
    // Only serialized claims retain these keys. A live cursor never owns
    // an extra in-memory copy after opening the selected generation.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    staged: Vec<CatalogTransaction>,
    // Exact journals for successful retries that may still have a PUT in flight.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    unsettled: Vec<String>,
    #[serde(default)]
    proof: [u8; 32],
}

fn uncertain() -> TelemetryError {
    TelemetryError::CorruptTier("unproven object writer position or generation".into())
}

impl Cursor {
    pub(super) fn initial(archive: String, owners: u16) -> Self {
        Self {
            version: VERSION,
            archive,
            owners,
            generation: 1,
            initializing: false,
            position: None,
            fence: None,
            entries: [None; SOURCES],
            staged: Vec::new(),
            unsettled: Vec::new(),
            proof: [0; 32],
        }
    }

    // Transport checksums identify the received body. Bind the cursor and
    // every inherited receipt separately to this exact immutable selection.
    fn commitment(&self, pointer: &CatalogPointer) -> TelemetryResult<[u8; 32]> {
        let mut digest = blake3::Hasher::new();
        let fields = (
            pointer,
            self.version,
            &self.archive,
            self.owners,
            self.generation,
            &self.fence,
            self.position,
            self.entries,
            &self.staged,
        );
        // Completed cursors keep their original proof format.
        if !self.unsettled.is_empty() {
            serde_json::to_writer(&mut digest, &(fields, &self.unsettled))
        } else if self.initializing {
            serde_json::to_writer(&mut digest, &(fields, true))
        } else {
            serde_json::to_writer(&mut digest, &fields)
        }
        .map_err(|_| uncertain())?;
        Ok(*digest.finalize().as_bytes())
    }

    pub(super) fn seal(&mut self, pointer: &CatalogPointer) -> TelemetryResult<()> {
        self.proof = self.commitment(pointer)?;
        Ok(())
    }

    fn verify(&self, pointer: &CatalogPointer, namespace: &str) -> TelemetryResult<()> {
        if self.proof != self.commitment(pointer)?
            || (pointer.generation == 0 && self.fence.is_none() && self.staged.is_empty())
        {
            return Err(uncertain());
        }
        self.validate_staged(pointer, namespace)
    }

    fn validate_staged(&self, pointer: &CatalogPointer, namespace: &str) -> TelemetryResult<()> {
        for (i, id) in self.unsettled.iter().enumerate() {
            if id.len() != 32
                || !id.bytes().all(|byte| byte.is_ascii_hexdigit())
                || self.unsettled[..i].iter().any(|prior| prior == id)
            {
                return Err(uncertain());
            }
        }
        for (i, tx) in self.staged.iter().enumerate() {
            tx.validate(namespace, STAGED_KEYS)?;
            if tx.released
                || tx.owned_objects.len() != STAGED_KEYS
                || pointer.generation.checked_add(1) != Some(tx.target_generation)
                || pointer
                    .root_key
                    .starts_with(&format!("{namespace}/transactions/{}/", tx.transaction_id))
                || self.staged[..i]
                    .iter()
                    .any(|old| old.transaction_id == tx.transaction_id)
            {
                return Err(uncertain());
            }
        }
        Ok(())
    }

    pub(super) fn reserve_journal(
        &mut self,
        prior: &Self,
        id: &str,
        limit: u64,
    ) -> TelemetryResult<()> {
        self.unsettled.clone_from(&prior.unsettled);
        if self.unsettled.len() as u64 >= limit {
            return Err(TelemetryError::ObjectStoreUnavailable(
                "unsettled upload ownership limit reached".into(),
            ));
        }
        if self.unsettled.iter().any(|old| old == id) {
            return Err(uncertain());
        }
        self.unsettled.push(id.to_owned());
        Ok(())
    }

    pub(super) fn settle_journal(&mut self, id: &str) -> TelemetryResult<()> {
        if self.unsettled.last().is_none_or(|last| last != id) {
            return Err(uncertain());
        }
        self.unsettled.pop();
        Ok(())
    }

    pub(super) fn rotate(&self, selection: &mut CatalogSelection) -> TelemetryResult<()> {
        let mut cursor = self.clone();
        cursor.fence = selection.fence.take();
        if let Some(prior) = selection.object_writer.take() {
            cursor.staged = prior.staged;
            cursor.unsettled = prior.unsettled;
        }
        cursor.seal(&selection.pointer)?;
        selection.object_writer = Some(Box::new(cursor));
        Ok(())
    }

    /// Fence a lost selection using the cursor actually bound to CURRENT.
    /// The proposed keys stay replayable, but acquire no selected ranges.
    pub(super) fn rotate_unselected(
        selection: &mut CatalogSelection,
        proposed: &Self,
        namespace: &str,
    ) -> TelemetryResult<Self> {
        let mut durable = selection
            .object_writer
            .as_deref()
            .ok_or_else(uncertain)?
            .clone();
        durable.verify(&selection.pointer, namespace)?;
        durable.bind_unselected(proposed)?;
        let mut active = durable.clone();
        active.fence = None;
        active.staged.clear();
        durable.rotate(selection)?;
        Ok(active)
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
        self.check_ranges(&root.pages)
    }

    fn check_ranges(&self, pages: &[CatalogPageRef]) -> TelemetryResult<()> {
        for selected in self.entries.iter().flatten().filter_map(|e| e.selected) {
            let page = pages
                .iter()
                .find(|page| {
                    page.first_group_sequence <= selected.sequence
                        && selected.sequence <= page.last_group_sequence
                })
                .ok_or_else(uncertain)?;
            // Every group in the page has at least one row, so groups before
            // and after this sequence reserve that many offsets respectively.
            let earliest = page
                .first_offset
                .checked_add(selected.sequence - page.first_group_sequence)
                .ok_or_else(uncertain)?;
            let latest = page
                .last_offset
                .checked_add(1)
                .and_then(|end| end.checked_sub(page.last_group_sequence - selected.sequence))
                .ok_or_else(uncertain)?;
            if selected.first >= selected.next
                || selected.first < earliest
                || selected.next > latest
            {
                return Err(uncertain());
            }
        }
        for (index, entry) in self.entries.iter().enumerate() {
            let Some(first) = entry.and_then(|entry| entry.selected) else {
                continue;
            };
            for second in self.entries[index + 1..]
                .iter()
                .flatten()
                .filter_map(|entry| entry.selected)
            {
                let conflict = match first.sequence.cmp(&second.sequence) {
                    std::cmp::Ordering::Less => first.next > second.first,
                    std::cmp::Ordering::Greater => second.next > first.first,
                    std::cmp::Ordering::Equal => {
                        first.first < second.next && second.first < first.next
                    }
                };
                if conflict {
                    return Err(uncertain());
                }
            }
        }
        Ok(())
    }

    fn pristine<S: TelemetryObjectStore>(&self, tier: &TelemetryObjectTier<S>) -> bool {
        *tier.root == CatalogRoot::empty(tier.shard_id, tier.partition)
            && self.position.is_none()
            && self.entries.iter().all(Option::is_none)
            && self.staged.is_empty()
            && self.unsettled.is_empty()
    }

    fn bind_unselected(&mut self, pending: &Self) -> TelemetryResult<()> {
        for (slot, candidate) in self.entries.iter_mut().zip(pending.entries) {
            if let Some(old) = slot {
                let entry = candidate.ok_or_else(uncertain)?;
                if old.key.id > entry.key.id
                    || (old.key.id == entry.key.id
                        && (old.key != entry.key
                            || (old.selected.is_some() && old.selected != entry.selected)))
                {
                    return Err(uncertain());
                }
            }
            if let Some(entry) = candidate
                && slot.is_none_or(|old| old.key.id < entry.key.id)
            {
                *slot = Some(Entry {
                    key: entry.key,
                    selected: None,
                });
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
    anchor_seen: bool,
    initializing: bool,
    pub generation: u64,
    pub history: History,
}

impl Recovery {
    pub fn new(owners: u16, resume: bool) -> Self {
        Self {
            owners,
            resume,
            archive: None,
            anchor_seen: false,
            initializing: false,
            generation: 1,
            history: History::default(),
        }
    }

    pub fn discover(&mut self, tier: &mut Tier) -> TelemetryResult<Vec<u8>> {
        let anchor = tier.shard_id.get() == 0
            && tier.partition.partition_id.get() == 0
            && tier.partition.topic_id == TelemetrySignal::Logs.topic_id();
        if self.anchor_seen == anchor {
            // Startup must discover the anchor first and exactly once.
            return Err(uncertain());
        }
        self.anchor_seen = true;
        let budget = tier
            .recovery_reservation
            .as_ref()
            .ok_or_else(uncertain)?
            .read_budget()?;
        let current = tier.checked_current_metadata()?;
        // Never adopt another publisher's pending transaction.
        if tier.store.head(&tier.pending_key())?.is_some() {
            return Err(uncertain());
        }
        let cursor = match current {
            None if self.initializing || (!self.resume && anchor) => {
                let mut cursor = Cursor::initial(
                    self.archive
                        .get_or_insert_with(|| tier.transaction_id(0))
                        .clone(),
                    self.owners,
                );
                cursor.initializing = anchor;
                if anchor {
                    self.initializing = true;
                }
                Box::new(cursor)
            }
            None => return Err(uncertain()),
            Some(_) if !self.resume && !self.initializing && !anchor => {
                return Err(TelemetryError::InvalidConfig(
                    "object writer requires a fresh archive",
                ));
            }
            Some(metadata) => {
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
                cursor.verify(&selection.pointer, &tier.namespace)?;
                if cursor.unsettled.len() as u64 > tier.unsettled_limit() {
                    return Err(uncertain());
                }
                tier.unsettled_stages = tier.unsettled_stages.max(cursor.unsettled.len() as u64);
                if anchor {
                    if cursor.initializing {
                        if selection.pointer.generation != 0 || !cursor.pristine(tier) {
                            return Err(uncertain());
                        }
                        self.initializing = true;
                    } else if !self.resume {
                        return Err(TelemetryError::InvalidConfig(
                            "object writer requires a fresh archive",
                        ));
                    }
                } else if self.initializing {
                    if cursor.initializing
                        || selection.pointer.generation != 0
                        || !cursor.pristine(tier)
                    {
                        return Err(uncertain());
                    }
                } else if cursor.initializing {
                    return Err(uncertain());
                }
                cursor.staged = Vec::new();
                cursor.fence = None;
                if self.archive.get_or_insert_with(|| cursor.archive.clone()) != &cursor.archive {
                    return Err(uncertain());
                }
                self.generation = self
                    .generation
                    .max(cursor.generation.checked_add(1).ok_or_else(uncertain)?);
                cursor
            }
        };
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

impl CatalogSelection {
    // Only the final CAS retires the preceding claim. Before it wins, the
    // old root and every inherited key remain protected by the live claim.
    pub(super) fn carry_staged(&self, next: &mut CatalogRoot) {
        if let Some(writer) = &self.object_writer {
            for tx in &writer.staged {
                next.retired_objects
                    .extend(tx.owned_objects.iter().map(|key| RetiredObject {
                        object_key: key.clone(),
                        delete_after_unix_millis: UNCONFIRMED_RETIREMENT,
                    }));
            }
        }
    }
}

impl<S: TelemetryObjectStore> TelemetryObjectTier<S> {
    /// Commit the first-open anchor only after every signal and owner lane
    /// has installed and verified its CURRENT. This CAS also fences an older
    /// startup whose delayed request has not returned yet.
    pub(crate) fn activate_object_writer(&mut self) -> TelemetryResult<()> {
        if self.shard_id.get() != 0
            || self.partition.partition_id.get() != 0
            || self.partition.topic_id != TelemetrySignal::Logs.topic_id()
        {
            return Err(uncertain());
        }
        let metadata = self.checked_current_metadata()?.ok_or_else(uncertain)?;
        let budget = self
            .recovery_reservation
            .as_ref()
            .ok_or_else(uncertain)?
            .read_budget()?;
        let key = format!("{}/CURRENT", self.namespace);
        let (mut selection, _) = self.read_selection(&key, &metadata, Some(&budget))?;
        let stored = selection.object_writer.as_deref().ok_or_else(uncertain)?;
        let mut active = self.object_writer.as_deref().ok_or_else(uncertain)?.clone();
        stored.verify(&selection.pointer, &self.namespace)?;
        if !stored.initializing && !active.initializing {
            return Ok(());
        }
        if !stored.initializing
            || !active.initializing
            || selection.pointer.generation != 0
            || selection.selected_root_key().is_some()
            || selection.checkpoint_override.is_some()
            || selection.repacked
            || selection.fence.is_some()
            || stored.generation != active.generation
            || stored.archive != active.archive
            || stored.owners != active.owners
            || stored.fence.is_none()
            || !stored.pristine(self)
            || !active.pristine(self)
        {
            return Err(uncertain());
        }
        // Preserve the already committed fence nonce. A generation-zero
        // writer cursor must carry a fence even after activation.
        active.fence = stored.fence.clone();
        active.initializing = false;
        active.seal(&selection.pointer)?;
        selection.object_writer = Some(Box::new(active.clone()));
        let bytes = selection.encode()?;
        self.recovery_reservation
            .as_mut()
            .ok_or_else(uncertain)?
            .reserve_checkpoint(&bytes)?;
        self.install_fence(&key, &bytes)?;
        self.recovery_reservation
            .as_mut()
            .ok_or_else(uncertain)?
            .settle(true)?;
        active.fence = None;
        self.object_writer = Some(Box::new(active));
        Ok(())
    }

    pub(crate) fn fence_object_writer(&mut self, generation: u64) -> TelemetryResult<()> {
        let base = self.checked_current_metadata()?;
        self.object_writer
            .as_mut()
            .ok_or_else(uncertain)?
            .generation = generation;
        self.fence_log_or_empty(base.as_ref())?;
        // Absence is not evidence of cancellation. Only a later takeover
        // probes abandoned keys. Never scan or fetch historical payloads.
        let root = Arc::get_mut(&mut self.root).ok_or_else(uncertain)?;
        for retired in &mut root.retired_objects {
            if retired.delete_after_unix_millis == UNCONFIRMED_RETIREMENT
                && self.store.head(&retired.object_key)?.is_some()
            {
                retired.delete_after_unix_millis = unix_time_millis();
            }
        }
        Ok(())
    }

    pub(crate) fn check_object_writer(&self) -> TelemetryResult<()> {
        self.verify_current_pointer()
    }

    pub(super) fn object_base(
        &self,
        metadata: Option<&ObjectMetadata>,
        active: &Cursor,
    ) -> TelemetryResult<CatalogSelection> {
        let (base, _) = self.read_selection(
            &format!("{}/CURRENT", self.namespace),
            metadata.ok_or_else(uncertain)?,
            self.control_budget()?.as_ref(),
        )?;
        let prior = base.object_writer.as_deref().ok_or_else(uncertain)?;
        prior.verify(&base.pointer, &self.namespace)?;
        if prior.generation != active.generation
            || prior.archive != active.archive
            || prior.owners != active.owners
            || prior.position != self.root.latest_checkpoint
            || base.selected_root_key() != self.current_root_key.as_deref()
        {
            return Err(uncertain());
        }
        Ok(base)
    }

    // The claim changes the very token required by the final selection.
    // A delayed claim cannot become authoritative after another host's fence.
    pub(super) fn claim_object_group(
        &mut self,
        mut base: CatalogSelection,
        tx: &CatalogTransaction,
        recovery: Option<(RecoveryCharge, Option<RecoveryCharge>)>,
        retired: usize,
    ) -> TelemetryResult<()> {
        let writer = base.object_writer.as_deref_mut().ok_or_else(uncertain)?;
        if retired.saturating_add(STAGED_KEYS) > self.config.max_retired_objects {
            return Err(TelemetryError::ObjectStore(
                "object writer cannot retain another interrupted group".into(),
            ));
        }
        writer.bind_unselected(self.object_writer.as_deref().ok_or_else(uncertain)?)?;
        writer.fence = None;
        writer.staged.push(tx.clone());
        writer.validate_staged(&base.pointer, &self.namespace)?;
        writer.seal(&base.pointer)?;
        let bytes = base.encode()?;
        if bytes.len().saturating_add(ROTATION_SLACK) > POINTER_READ_LIMIT as usize {
            return Err(TelemetryError::ObjectStore(
                "object writer has exhausted its bounded claim space".into(),
            ));
        }
        if let (Some(reservation), Some((root, metric))) =
            (&mut self.recovery_reservation, recovery)
        {
            // If an immutable upload fails, the claim survives on the old
            // root. Reserve that side too, including the next rotation.
            let mut claim = RecoveryCharge::default().with_control_bytes(&bytes)?;
            claim.scratch = claim.scratch.saturating_add(5 * ROTATION_SLACK);
            reservation.reserve_fence(claim)?;
            reservation.reserve(root, metric)?;
        }
        self.install_fence(&format!("{}/CURRENT", self.namespace), &bytes)
    }

    // Reserve the journal ID on the durable claim before sending UNSETTLED.
    // A lost journal acknowledgement may still commit after this call fails.
    pub(super) fn reserve_claim_journal(&mut self, id: &str) -> TelemetryResult<()> {
        let key = format!("{}/CURRENT", self.namespace);
        let metadata = self.checked_current_metadata()?.ok_or_else(uncertain)?;
        let (mut selection, _) =
            self.read_selection(&key, &metadata, self.control_budget()?.as_ref())?;
        let writer = selection
            .object_writer
            .as_deref_mut()
            .ok_or_else(uncertain)?;
        writer.verify(&selection.pointer, &self.namespace)?;
        if !writer.staged.iter().any(|tx| tx.transaction_id == id)
            || writer.unsettled.iter().any(|prior| prior == id)
            || writer.unsettled.len() as u64 >= self.unsettled_limit()
        {
            return Err(uncertain());
        }
        writer.unsettled.push(id.to_owned());
        writer.seal(&selection.pointer)?;
        let bytes = selection.encode()?;
        if bytes.len().saturating_add(ROTATION_SLACK) > POINTER_READ_LIMIT as usize {
            return Err(TelemetryError::ObjectStoreUnavailable(
                "object writer has exhausted its bounded claim space".into(),
            ));
        }
        if let Some(reservation) = &mut self.recovery_reservation {
            let mut claim = RecoveryCharge::default().with_control_bytes(&bytes)?;
            claim.scratch = claim.scratch.saturating_add(5 * ROTATION_SLACK);
            reservation.reserve_fence(claim)?;
        }
        self.install_fence(&key, &bytes)
    }

    pub(super) fn abandon_object_group(&mut self, error: TelemetryError) -> TelemetryError {
        // Even a failed immutable PUT can still reach the store. Keep all
        // keys on CURRENT until another conditional update transfers them.
        if let Some(reservation) = &mut self.recovery_reservation
            && let Err(settle) = reservation.settle(false)
        {
            return settle;
        }
        error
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
