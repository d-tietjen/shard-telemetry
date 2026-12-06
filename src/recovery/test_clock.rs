//! A scoped clock for recovery fixtures with an observer-driven deadline.

use std::cell::Cell;
use std::marker::PhantomData;
use std::rc::Rc;
use std::time::{Duration, Instant};

#[derive(Clone, Copy)]
struct ClockState {
    expiry: Instant,
    now: Instant,
}

thread_local! {
    static CLOCK: Cell<Option<ClockState>> = const { Cell::new(None) };
}

/// Freezes the calling thread's ledger clock for one original deadline.
/// Dropping the guard restores elapsed time on that thread, including during
/// unwind. Only one fixture clock may be active on a thread.
#[must_use]
pub(crate) struct FixtureClock {
    expiry: Instant,
    _thread_bound: PhantomData<Rc<()>>,
}

impl FixtureClock {
    /// Starts a frozen clock with a finite interval before the saved deadline.
    /// The deadline has already been reached in elapsed time so fixture setup
    /// verifies that the ledger uses the scoped clock.
    pub(crate) fn start(interval: Duration) -> Self {
        assert!(!interval.is_zero());
        let expiry = Instant::now();
        let now = expiry - interval;
        assert!(CLOCK.get().is_none(), "fixture clock scopes cannot overlap");
        CLOCK.set(Some(ClockState { expiry, now }));
        Self {
            expiry,
            _thread_bound: PhantomData,
        }
    }

    /// Returns the original deadline to pass to the fixture's ledger.
    pub(crate) fn expiry(&self) -> Instant {
        self.expiry
    }
}

impl Drop for FixtureClock {
    fn drop(&mut self) {
        CLOCK.set(None);
    }
}

/// Reads the clock for the matching fixture on this thread, or elapsed time.
pub(super) fn now(expiry: Instant) -> Instant {
    CLOCK
        .get()
        .filter(|clock| clock.expiry == expiry)
        .map_or_else(Instant::now, |clock| clock.now)
}

/// Advances the matching fixture clock to its original deadline.
/// Returns whether this thread has a fixture clock for that deadline.
pub(crate) fn advance_to_expiry(expiry: Instant) -> bool {
    let Some(mut clock) = CLOCK.get().filter(|clock| clock.expiry == expiry) else {
        return false;
    };
    clock.now = expiry;
    CLOCK.set(Some(clock));
    true
}
