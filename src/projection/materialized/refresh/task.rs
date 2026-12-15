//! A task has at most one active SELECT and one coalesced manual request.
//! Acyclic scheduling edges are validated before a directory can be opened.
//! The worker never polls a blocked child while waiting for its parent.

use super::*;
use std::sync::{
    Condvar,
    atomic::{AtomicBool, AtomicU64, Ordering},
};

mod control;
mod inspect;

#[derive(Debug)]
pub(in crate::projection::materialized) struct Task {
    state: Mutex<State>,
    completion: Condvar,
    cancelled: AtomicBool,
    read_rows: AtomicU64,
    read_bytes: AtomicU64,
}

// A lost reply must preserve whether this selection could finish the
// refresh. A prefix still has a cancellable SELECT or more blocks ahead.
#[derive(Clone, Copy, Debug)]
struct PendingSelection {
    receipt: crate::tier::RefreshReceipt,
    partial: bool,
}

#[derive(Debug)]
struct State {
    upcoming: Upcoming,
    manual: bool,
    requested: bool,
    waiting: bool,
    disabled: bool,
    running: Option<u64>,
    attempts: u64,
    pending: Option<PendingSelection>,
    closed: Option<&'static str>,
    target: ProjectionVersion,
    outcome: Outcome,
    // A restored selection has an authoritative start but its duration
    // may be unavailable. Never treat a partial APPEND as a success.
    success: Option<(u64, Option<u64>)>,
    last_attempt: Option<u64>,
    total_rows: Option<u64>,
    written_rows: u64,
    written_bytes: u64,
}

impl Task {
    pub(super) fn new(
        upcoming: Option<Upcoming>,
        now: u64,
        target: ProjectionVersion,
        position: Position,
        outcome: Outcome,
        last_attempt: Option<u64>,
    ) -> Arc<Self> {
        let success = (position.serial > 0 && !position.partial).then_some((position.start, None));
        Arc::new(Self {
            state: Mutex::new(State {
                upcoming: upcoming.unwrap_or_default(),
                manual: false,
                requested: upcoming.is_some_and(|next| next.due <= now),
                waiting: false,
                disabled: false,
                running: None,
                attempts: 0,
                pending: None,
                closed: upcoming.is_none().then_some(DEADLINE_ERROR),
                target,
                outcome,
                success,
                last_attempt,
                total_rows: None,
                written_rows: 0,
                written_bytes: 0,
            }),
            completion: Condvar::new(),
            cancelled: AtomicBool::new(false),
            read_rows: AtomicU64::new(0),
            read_bytes: AtomicU64::new(0),
        })
    }

    // Compare nominal slots, never a parent's jittered wake-up or backoff.
    // Retries and interrupted APPEND prefixes cannot release dependants.
    fn covers(&self, slot: u64) -> Result<bool, LokiApiError> {
        let state = self.state.lock().map_err(poisoned)?;
        Ok(state.closed.is_none()
            && state.running.is_none()
            && state.success.is_some()
            && state.outcome.error.is_none()
            && state.upcoming.slot > slot)
    }

    pub(super) fn start(
        &self,
        at: u64,
        catalog: &Catalog,
        tenant: &str,
        schedule: &RefreshSchedule,
    ) -> Result<Poll, LokiApiError> {
        let mut state = self.state.lock().map_err(poisoned)?;
        if state.running.is_some() || state.closed.is_some() || state.disabled {
            return Ok(Poll::Busy);
        }
        if !state.requested && state.upcoming.due > at {
            return Ok(Poll::Due(state.upcoming.due));
        }
        if !state.manual && !schedule.depends_on.is_empty() {
            let slot = if state.upcoming.slot == 0 {
                at
            } else {
                // A retry can carry the previous attempt's late start.
                // Compare periods, keeping an early jittered slot ahead
                // of the clock and advancing across missed boundaries.
                schedule
                    .current_slot(at.max(state.upcoming.slot))
                    .map_err(api_error)?
            };
            for parent in &schedule.depends_on {
                let task = catalog
                    .find(tenant, parent)
                    .and_then(|v| v.task.as_deref())
                    .ok_or_else(|| api_error(corrupt()))?;
                if !task.covers(slot)? {
                    state.waiting = true;
                    state.requested = false;
                    self.completion.notify_all();
                    return Ok(Poll::Busy);
                }
            }
        }
        // A forced run bypasses dependencies without consuming a blocked
        // first selection if that forced run fails.
        let manual = state.manual && (state.upcoming.slot != 0 || !schedule.depends_on.is_empty());
        let attempt = Attempt {
            at,
            anchor: if manual {
                at
            } else {
                at.max(state.upcoming.slot)
            },
            failures: state.upcoming.failures,
            manual_slot: manual.then_some(state.upcoming.slot),
            manual_due: state.upcoming.due,
            manual_origin: manual
                .then(|| state.outcome.origin(schedule, state.upcoming.failures > 0)),
        };
        state.requested = false;
        state.manual = false;
        state.waiting = false;
        state.running = Some(at);
        state.total_rows = None;
        state.written_rows = 0;
        state.written_bytes = 0;
        self.read_rows.store(0, Ordering::Relaxed);
        self.read_bytes.store(0, Ordering::Relaxed);
        self.cancelled.store(false, Ordering::Release);
        Ok(Poll::Ready(attempt))
    }

    pub(super) fn pending(&self) -> Result<Option<crate::tier::RefreshReceipt>, LokiApiError> {
        let state = self.state.lock().map_err(poisoned)?;
        Ok(state.pending.map(|selection| selection.receipt))
    }

    pub(super) fn retain_pending(
        &self,
        receipt: crate::tier::RefreshReceipt,
    ) -> Result<(), LokiApiError> {
        // Keep the block kind when a recovery fence updates the receipt.
        let mut state = self.state.lock().map_err(poisoned)?;
        let pending = state.pending.as_mut().ok_or_else(|| api_error(corrupt()))?;
        pending.receipt = receipt;
        Ok(())
    }

    pub(super) fn clear_pending(&self) -> Result<(), LokiApiError> {
        self.state.lock().map_err(poisoned)?.pending = None;
        Ok(())
    }

    pub(super) fn selecting(
        &self,
        stop: &AtomicBool,
        receipt: crate::tier::RefreshReceipt,
        partial: bool,
    ) -> TelemetryResult<()> {
        let mut state = self.state.lock().map_err(|_| corrupt())?;
        self.check(stop)?;
        state.pending = Some(PendingSelection { receipt, partial });
        Ok(())
    }

    pub(super) fn check(&self, stop: &AtomicBool) -> TelemetryResult<()> {
        if self.cancelled.load(Ordering::Acquire) || stop.load(Ordering::Acquire) {
            return Err(TelemetryError::ObjectStoreUnavailable(
                "view refresh cancelled".into(),
            ));
        }
        Ok(())
    }

    pub(super) fn read_row(&self, bytes: u64) {
        self.read_bytes.fetch_add(bytes, Ordering::Relaxed);
        self.read_rows.fetch_add(1, Ordering::Relaxed);
    }

    pub(super) fn scanned(&self) -> Result<(), LokiApiError> {
        self.state.lock().map_err(poisoned)?.total_rows =
            Some(self.read_rows.load(Ordering::Relaxed));
        Ok(())
    }

    pub(super) fn published(&self, rows: u64, bytes: u64) -> Result<(), LokiApiError> {
        let mut state = self.state.lock().map_err(poisoned)?;
        state.written_rows = state.written_rows.saturating_add(rows);
        state.written_bytes = state.written_bytes.saturating_add(bytes);
        Ok(())
    }

    pub(super) fn finish(
        &self,
        upcoming: Option<Upcoming>,
        outcome: Outcome,
        target: ProjectionVersion,
    ) -> Result<(), LokiApiError> {
        let mut state = self.state.lock().map_err(poisoned)?;
        let start = state.running.take().ok_or_else(|| api_error(corrupt()))?;
        state.attempts = state.attempts.wrapping_add(1);
        if outcome.error.is_none() {
            state.pending = None;
            state.success = Some((start / 1000, Some(outcome.completed.saturating_sub(start))));
        }
        state.last_attempt = Some(outcome.completed / 1000);
        state.target = target;
        state.outcome = outcome;
        if let Some(next) = upcoming {
            state.upcoming = next;
        } else {
            // Wake even callers queued behind this attempt. No further poll
            // can safely advance this view, including a manual request.
            state.closed = Some(DEADLINE_ERROR);
        }
        self.completion.notify_all();
        Ok(())
    }

    pub(in crate::projection::materialized) fn close(&self, reason: &'static str) {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .closed = Some(reason);
        self.completion.notify_all();
    }
}
