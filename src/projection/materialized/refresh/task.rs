//! Per-view coordination. At most one active attempt and one coalesced
//! request can exist. WAIT never holds a directory lock while asleep.

use super::*;
use std::sync::{
    Condvar,
    atomic::{AtomicBool, Ordering},
};

#[derive(Debug)]
pub(in crate::projection::materialized) struct Task {
    state: Mutex<State>,
    completion: Condvar,
    cancelled: AtomicBool,
}

#[derive(Debug)]
struct State {
    upcoming: Upcoming,
    manual: bool,
    requested: bool,
    running: bool,
    attempts: u64,
    selecting: bool,
    pending: Option<crate::tier::RefreshReceipt>,
    closed: Option<&'static str>,
    result: Result<ProjectionVersion, String>,
}

impl Task {
    pub(super) fn new(
        upcoming: Option<Upcoming>,
        now: u64,
        result: Result<ProjectionVersion, String>,
    ) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(State {
                upcoming: upcoming.unwrap_or_default(),
                manual: false,
                requested: upcoming.is_some_and(|next| next.due <= now),
                running: false,
                attempts: 0,
                selecting: false,
                pending: None,
                closed: upcoming.is_none().then_some(DEADLINE_ERROR),
                result,
            }),
            completion: Condvar::new(),
            cancelled: AtomicBool::new(false),
        })
    }

    pub(super) fn start(&self, at: u64) -> Result<Poll, LokiApiError> {
        let mut state = self.state.lock().map_err(poisoned)?;
        if state.running || state.closed.is_some() {
            return Ok(Poll::Busy);
        }
        if !state.requested && state.upcoming.due > at {
            return Ok(Poll::Due(state.upcoming.due));
        }
        let manual = state.manual && state.upcoming.slot != 0;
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
        };
        state.requested = false;
        state.manual = false;
        state.running = true;
        state.selecting = state.pending.is_some();
        self.cancelled.store(false, Ordering::Release);
        Ok(Poll::Ready(attempt))
    }

    pub(super) fn pending(&self) -> Result<Option<crate::tier::RefreshReceipt>, LokiApiError> {
        Ok(self.state.lock().map_err(poisoned)?.pending)
    }

    pub(super) fn retain_pending(
        &self,
        receipt: crate::tier::RefreshReceipt,
    ) -> Result<(), LokiApiError> {
        self.state.lock().map_err(poisoned)?.pending = Some(receipt);
        Ok(())
    }

    pub(super) fn clear_pending(&self) -> Result<(), LokiApiError> {
        let mut state = self.state.lock().map_err(poisoned)?;
        state.pending = None;
        state.selecting = false;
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
        // An in-flight prefix may commit, but cancellation can still
        // prevent all subsequent blocks.
        state.selecting = !partial;
        state.pending = Some(receipt);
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

    pub(super) fn finish(
        &self,
        upcoming: Option<Upcoming>,
        result: Result<ProjectionVersion, String>,
    ) -> Result<(), LokiApiError> {
        let mut state = self.state.lock().map_err(poisoned)?;
        state.running = false;
        state.attempts = state.attempts.wrapping_add(1);
        state.selecting = false;
        if result.is_ok() {
            state.pending = None;
        }
        state.result = result;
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

impl Registry {
    pub(crate) fn close_refreshes(&self) {
        let catalog = self
            .catalog
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for task in catalog
            .views
            .iter()
            .chain(catalog.pending_creation())
            .filter_map(|view| view.task.as_ref())
        {
            task.close("refresh scheduler stopped, reopen the writer");
        }
    }

    fn refresh_task(&self, tenant: &str, name: &str) -> Result<Arc<Task>, LokiApiError> {
        self.read()?
            .find(tenant, name)
            .and_then(|view| view.task.clone())
            .ok_or_else(|| api_error(invalid("expected a refreshable materialized view")))
    }

    pub(crate) fn has_refreshes(&self) -> Result<bool, LokiApiError> {
        Ok(self.read()?.views.iter().any(|view| view.task.is_some()))
    }

    pub(crate) fn request_refresh(&self, tenant: &str, name: &str) -> Result<(), LokiApiError> {
        let task = self.refresh_task(tenant, name)?;
        let mut state = task.state.lock().map_err(poisoned)?;
        if let Some(reason) = state.closed {
            return Err(LokiApiError::backend_unavailable(reason));
        }
        state.requested = true;
        state.manual = true;
        Ok(())
    }

    pub(crate) fn wait_refresh(
        &self,
        tenant: &str,
        name: &str,
    ) -> Result<ProjectionVersion, LokiApiError> {
        let task = self.refresh_task(tenant, name)?;
        let state = task.state.lock().map_err(poisoned)?;
        // Include a manual request already queued behind an active attempt.
        // An overdue automatic slot can start before we reacquire the mutex.
        // Waiting for complete idleness would then starve under slow storage.
        let start = state.attempts;
        let pending = u64::from(state.requested) + u64::from(state.running);
        let state = task
            .completion
            .wait_while(state, |s| {
                s.closed.is_none() && s.attempts.wrapping_sub(start) < pending
            })
            .map_err(poisoned)?;
        if let Some(reason) = state.closed {
            return Err(LokiApiError::backend_unavailable(reason));
        }
        state
            .result
            .clone()
            .map_err(LokiApiError::backend_unavailable)
    }

    pub(crate) fn cancel_refresh(&self, tenant: &str, name: &str) -> Result<bool, LokiApiError> {
        let task = self.refresh_task(tenant, name)?;
        let state = task.state.lock().map_err(poisoned)?;
        if !state.running || state.selecting {
            return Ok(false);
        }
        Ok(!task.cancelled.swap(true, Ordering::AcqRel))
    }
}
