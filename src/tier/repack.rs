//! Detached log maintenance. Foreground work is one counter per selected
//! frame and a nonblocking update of a fixed-size, process-local sample.
use super::*;
use crate::NativeQueryWorkLimits;
use std::sync::atomic::{AtomicBool, AtomicUsize};
use std::time::{Duration, Instant};

mod encode;
#[cfg(test)]
mod tests;

const SLOTS: usize = 32;
const MAX_SCANS: u32 = 64;
const REQUESTS: u128 = 24;

/// Economic assumptions for an explicitly enabled log repacking worker.
///
/// Model the next window like the previous one, up to 64 observed scans.
/// Prices use equivalent bytes of scan work. Supply deployment-specific
/// values including request fees, compute and the expected time to eviction.
#[derive(Debug, Clone, Copy)]
pub struct LogRepackPolicy {
    /// Full or partial payload scans required per group, between 2 and 64.
    pub minimum_scans: u32,
    /// Conservative cost of one object operation in equivalent scan bytes.
    pub request_cost_bytes: u64,
    /// Storage-class minimum for each separate object, in bytes. Defaults
    /// to zero. This does not inflate observed payload or transfer bytes.
    pub minimum_billable_object_bytes: u64,
    /// Expected remaining lifetime, also the maximum observation age.
    pub retention_horizon: Duration,
}

impl Default for LogRepackPolicy {
    fn default() -> Self {
        Self {
            minimum_scans: 12,
            request_cost_bytes: 16 * 1024,
            minimum_billable_object_bytes: 0,
            retention_horizon: Duration::from_secs(24 * 3600),
        }
    }
}

impl LogRepackPolicy {
    fn billable<const N: usize>(&self, objects: [u64; N]) -> u128 {
        objects
            .into_iter()
            .map(|bytes| u128::from(bytes.max(self.minimum_billable_object_bytes)))
            .sum()
    }
}

/// Process-local outcomes for one background log repacking worker.
#[derive(Default, Debug, Clone, Copy, PartialEq, Eq)]
pub struct LogRepackStats {
    /// Distinct waiting groups. At most 32 samples and one active trial exist.
    pub queued: usize,
    /// Samples dropped because the sample array or its lock was busy.
    pub dropped: u64,
    /// Trials delayed by foreground activity or limited local space.
    pub deferred: u64,
    /// Samples superseded before conditional selection.
    pub stale: u64,
    /// Ineligible groups and trials whose savings could not pay for the rewrite.
    pub skipped: u64,
    /// Failed maintenance attempts. Queries continue to use the selected root.
    pub failures: u64,
    /// Replacements whose CURRENT publication was confirmed.
    pub published: u64,
    /// Reduction in selected payload, query index and manifest bytes.
    /// Retired copies can continue to occupy storage through their grace period.
    pub group_bytes_saved: u64,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Candidate {
    pub(crate) partition: TopicPartition,
    generation: u64,
    sequence: u64,
    payload: u64,
    scanned: u64,
    scans: u32,
    first_seen: Instant,
}

#[cfg(test)]
type TrialPause = (
    std::sync::mpsc::SyncSender<()>,
    std::sync::mpsc::Receiver<()>,
);

#[derive(Debug)]
pub(crate) struct Queue {
    #[cfg(test)]
    pub(crate) pause: Mutex<Option<TrialPause>>,
    policy: LogRepackPolicy,
    work: NativeQueryWorkLimits,
    bytes: usize,
    active: AtomicUsize,
    stopping: AtomicBool,
    dropped: AtomicU64,
    pending: Mutex<Vec<Candidate>>,
    totals: Mutex<LogRepackStats>,
}

/// Counts scans throughout payload traversal. A failed or pruned group does
/// not contribute projected savings, even if its metadata was fetched.
pub(crate) struct Scan(Arc<Queue>);

impl Scan {
    pub(crate) fn new(queue: Arc<Queue>) -> Self {
        queue.active.fetch_add(1, Ordering::AcqRel);
        Self(queue)
    }

    pub(crate) fn record(
        &self,
        tier: &TelemetryObjectTier<SharedTelemetryObjectStore>,
        sequence: u64,
        payload: u64,
        scanned: u64,
    ) {
        self.0.observe(Candidate {
            partition: tier.partition,
            generation: tier.root.generation,
            sequence,
            payload,
            scanned,
            scans: 1,
            first_seen: Instant::now(),
        });
    }
}

impl Drop for Scan {
    fn drop(&mut self) {
        self.0.active.fetch_sub(1, Ordering::Release);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Outcome {
    Skipped,
    Stale,
    Deferred,
    Interrupted,
    Published(u64),
}

impl Queue {
    pub(crate) fn new(
        policy: LogRepackPolicy,
        grace: Duration,
        work: NativeQueryWorkLimits,
        allowance: usize,
    ) -> Option<Self> {
        if !(2..=MAX_SCANS).contains(&policy.minimum_scans)
            || policy.request_cost_bytes == 0
            || grace.as_millis() == 0
            || policy.retention_horizon <= grace
        {
            return None;
        }
        let pending = Vec::with_capacity(SLOTS);
        let bytes = allowance.checked_sub(
            size_of::<Self>() + pending.capacity() * size_of::<Candidate>() + COPY_BUFFER_BYTES,
        )?;
        (bytes >= 1 << 20).then_some(Self {
            #[cfg(test)]
            pause: Mutex::default(),
            policy,
            work,
            bytes,
            pending: Mutex::new(pending),
            totals: Mutex::default(),
            active: AtomicUsize::new(0),
            stopping: AtomicBool::new(false),
            dropped: AtomicU64::new(0),
        })
    }

    fn observe(&self, incoming: Candidate) {
        let Ok(mut pending) = self.pending.try_lock() else {
            self.dropped.fetch_add(1, Ordering::Relaxed);
            return;
        };
        for item in pending.iter_mut() {
            if item.partition == incoming.partition && item.sequence == incoming.sequence {
                if item.generation < incoming.generation
                    || item.first_seen.elapsed() >= self.policy.retention_horizon
                {
                    *item = incoming;
                } else if item.generation == incoming.generation
                    && incoming.scans <= MAX_SCANS - item.scans
                {
                    // A deferred batch can race a new observation of the
                    // same group. Its byte total and scan count stay paired.
                    item.first_seen = item.first_seen.min(incoming.first_seen);
                    item.scans += incoming.scans;
                    item.scanned = item.scanned.saturating_add(incoming.scanned);
                }
                return;
            }
        }
        if pending.len() == SLOTS {
            self.dropped.fetch_add(1, Ordering::Relaxed);
            return;
        }
        pending.push(incoming);
    }

    pub(crate) fn stats(&self) -> LogRepackStats {
        let mut totals = *self.totals.lock().unwrap_or_else(|err| err.into_inner());
        totals.dropped = self.dropped.load(Ordering::Relaxed);
        totals.queued = self
            .pending
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .len();
        totals
    }

    fn busy(&self) -> bool {
        self.stopping.load(Ordering::Acquire) || self.active.load(Ordering::Acquire) != 0
    }

    pub(crate) fn stop(&self) {
        self.stopping.store(true, Ordering::Release);
    }

    pub(crate) fn spool_limit(&self) -> u64 {
        self.bytes as u64
    }

    /// Never hold the sampler lock during a filesystem or object-store call.
    pub(crate) fn tick(&self, trial: impl FnOnce(Candidate) -> TelemetryResult<Outcome>) {
        let item = {
            let mut pending = self.pending.lock().unwrap_or_else(|err| err.into_inner());
            pending.retain(|item| item.first_seen.elapsed() < self.policy.retention_horizon);
            let Some(index) = pending
                .iter()
                .position(|item| item.scans >= self.policy.minimum_scans)
            else {
                return;
            };
            pending.remove(index)
        };
        let outcome = if self.busy() {
            Ok(Outcome::Deferred)
        } else if u128::from(item.scanned) <= u128::from(item.payload) + self.request_cost() {
            // Even a zero-byte replacement cannot repay the initial reads.
            Ok(Outcome::Skipped)
        } else {
            trial(item)
        };
        let mut totals = self.totals.lock().unwrap_or_else(|err| err.into_inner());
        match outcome {
            Ok(Outcome::Deferred) => {
                totals.deferred += 1;
                self.observe(item);
            }
            // Once a trial spent reads, require fresh observations before
            // funding another one, even if an active scan cut it short.
            Ok(Outcome::Interrupted) => totals.deferred += 1,
            Ok(Outcome::Stale) | Err(TelemetryError::StaleCatalog { .. }) => totals.stale += 1,
            Ok(Outcome::Skipped)
            | Err(TelemetryError::InvalidQuery(_) | TelemetryError::RecordTooLarge) => {
                totals.skipped += 1
            }
            Ok(Outcome::Published(saved)) => {
                totals.published += 1;
                totals.group_bytes_saved = totals.group_bytes_saved.saturating_add(saved);
            }
            Err(_) => totals.failures += 1,
        }
    }

    fn request_cost(&self) -> u128 {
        // Page, manifest, index, payload, metadata checks, both CAS calls,
        // five immutable puts, marker inspection and eventual exact-key deletes.
        REQUESTS * u128::from(self.policy.request_cost_bytes)
    }
}

/// Everything needed to replace a single group inside the observed page.
/// No mutable publication state or key list is retained on the query path.
pub(super) struct Replacement<'a> {
    pub(super) page: CatalogPage,
    pub(super) page_index: usize,
    pub(super) group_index: usize,
    pub(super) old_keys: Vec<String>,
    old_bytes: u64,
    old_billable: u128,
    item: Candidate,
    queue: &'a Queue,
}

impl Replacement<'_> {
    pub(super) fn control_limit(&self) -> u64 {
        self.queue
            .work
            .max_control_object_bytes
            .min(self.queue.bytes / 32) as u64
    }

    pub(super) fn replace_entry(&mut self, entry: &CatalogGroupEntry) -> TelemetryResult<()> {
        let old = &mut self.page.groups[self.group_index];
        if entry.group_sequence != old.group_sequence
            || entry.checkpoint != old.checkpoint
            || entry.first_offset != old.first_offset
            || entry.last_offset != old.last_offset
            || entry.min_timestamp_unix_nanos != old.min_timestamp_unix_nanos
            || entry.max_timestamp_unix_nanos != old.max_timestamp_unix_nanos
            || entry.min_signal_identity != old.min_signal_identity
            || entry.max_signal_identity != old.max_signal_identity
            || entry.correlation_filter != old.correlation_filter
        {
            return Err(TelemetryError::CorruptTier(
                "repacking changed log coverage".into(),
            ));
        }
        *old = entry.clone();
        Ok(())
    }

    pub(super) fn savings(
        &self,
        entry: &CatalogGroupEntry,
        index_bytes: u64,
        controls: [u64; 4],
        [old_page, old_pending]: [u64; 2],
        grace: Duration,
    ) -> Option<u64> {
        let new_bytes = entry
            .manifest_bytes
            .checked_add(entry.payload_bytes)?
            .checked_add(index_bytes)?;
        let saved = self.old_bytes.checked_sub(new_bytes)?;
        // Charge a whole replacement payload on every future scan, even
        // where the original filter needed only a fraction of the old pack.
        let scan_savings = u128::from(self.item.scanned)
            .checked_sub(u128::from(self.item.scans) * u128::from(entry.payload_bytes))?;
        // The new root contains every old retirement plus this trial's
        // exact keys. Include all generated controls as an upper estimate
        // for the additional root and pointer retained during grace.
        let remaining = self
            .queue
            .policy
            .retention_horizon
            .checked_sub(self.item.first_seen.elapsed())?;
        if remaining.as_millis() == 0 {
            return None;
        }
        let policy = self.queue.policy;
        let new_billable =
            policy.billable([entry.manifest_bytes, entry.payload_bytes, index_bytes]);
        let metadata = controls.into_iter().map(u128::from).sum::<u128>();
        let controls_billable = policy.billable(controls);
        let overlap = (self.old_billable + policy.billable([old_page]) + controls_billable)
            .saturating_mul(grace.as_millis())
            .div_ceil(remaining.as_millis());
        let transfer = u128::from(self.old_bytes)
            + u128::from(old_page)
            + u128::from(old_pending)
            + u128::from(new_bytes)
            + metadata;
        // Price each newly written object at least at its own billing floor.
        // Only the shortfall is additional to the physical write charge.
        let minimum_charge =
            (new_billable - u128::from(new_bytes)) + (controls_billable - metadata);
        let cost = transfer + minimum_charge + self.queue.request_cost();
        #[cfg(test)]
        eprintln!(
            "repack trial old_group_bytes={} new_group_bytes={new_bytes} metadata_bytes={metadata} transfer_bytes={transfer} old_billable={} new_billable={new_billable} minimum_charge={minimum_charge} scan_savings_bytes={scan_savings} total_before_grace={cost} grace_cost={overlap}",
            self.old_bytes, self.old_billable
        );
        (saved != 0 && scan_savings > cost.saturating_add(overlap)).then_some(saved)
    }

    pub(super) fn busy(&self) -> bool {
        self.queue.busy()
    }
}
