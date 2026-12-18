//! Propagates physical read ownership from synchronous query dispatch to stripe owners.

use std::cell::RefCell;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use tokio::sync::watch;

use super::ReadAdmission;

thread_local! {
    static CURRENT_READ: RefCell<Option<Arc<ReadAdmission>>> = const { RefCell::new(None) };
    static SCAN_STOP: RefCell<Option<watch::Receiver<()>>> = const { RefCell::new(None) };
}

struct RestoreRead {
    previous: Option<Arc<ReadAdmission>>,
    #[cfg(feature = "s3-read-observations")]
    _profile: crate::read_profile::Scope,
}

impl Drop for RestoreRead {
    fn drop(&mut self) {
        CURRENT_READ.with(|current| {
            current.replace(self.previous.take());
        });
    }
}

impl ReadAdmission {
    /// A scan's sender lives on the consuming thread. Closing it wakes both
    /// the decoder and any pending S3 operation, including metadata reads.
    pub(crate) fn with_scan_stop<T>(stop: watch::Receiver<()>, work: impl FnOnce() -> T) -> T {
        struct Restore(Option<watch::Receiver<()>>);
        impl Drop for Restore {
            fn drop(&mut self) {
                SCAN_STOP.set(self.0.take());
            }
        }
        let _restore = Restore(SCAN_STOP.replace(Some(stop)));
        work()
    }

    pub(crate) fn scan_stop() -> Option<watch::Receiver<()>> {
        SCAN_STOP.with_borrow(Clone::clone)
    }

    /// Notify all pending transports. A local scan can also stop independently
    /// (for example, when a ranked reader no longer needs its other workers).
    pub(crate) fn cancel(&self) {
        self.cancelled.store(true, Ordering::Release);
        self.cancellation.notify_waiters();
    }

    pub(crate) fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    pub(crate) async fn cancelled(&self) {
        // Notify::notify_waiters covers futures created before the signal,
        // even before their first poll. Check the latched state afterwards.
        let wake = self.cancellation.notified();
        if !self.is_cancelled() {
            wake.await;
        }
    }

    pub(crate) fn scan_stopped() -> bool {
        CURRENT_READ.with_borrow(|read| read.as_deref().is_some_and(Self::is_cancelled))
            || SCAN_STOP
                .with_borrow(|stop| stop.as_ref().is_some_and(|rx| rx.has_changed().is_err()))
    }

    /// Inspect the current deadline without taking another permit reference.
    pub(crate) fn current_deadline() -> Option<std::time::Instant> {
        CURRENT_READ.with_borrow(|read| read.as_deref().map(Self::deadline))
    }

    pub(crate) fn with_current<T>(
        admission: Option<&Arc<Self>>,
        operation: impl FnOnce() -> T,
    ) -> T {
        let _restore = Self::enter(admission);
        operation()
    }

    pub(crate) fn enter(admission: Option<&Arc<Self>>) -> impl Drop {
        let previous = CURRENT_READ.with(|current| current.replace(admission.cloned()));
        RestoreRead {
            previous,
            #[cfg(feature = "s3-read-observations")]
            _profile: crate::read_profile::enter(admission.and_then(|a| a.profile.get())),
        }
    }

    pub(crate) fn current() -> Option<Arc<Self>> {
        CURRENT_READ.with(|current| current.borrow().clone())
    }
}

#[cfg(test)]
mod tests {
    use std::panic::{AssertUnwindSafe, catch_unwind};

    use tokio::sync::Semaphore;

    use super::*;

    #[test]
    fn nested_scope_restores_read_admission_on_unwind() {
        let semaphore = Arc::new(Semaphore::new(2));
        let admission = Arc::new(ReadAdmission {
            _query: Arc::clone(&semaphore)
                .try_acquire_owned()
                .expect("query permit"),
            _bytes: Arc::clone(&semaphore)
                .try_acquire_owned()
                .expect("memory permit"),
            deadline: std::time::Instant::now(),
            response_deadline_task: Default::default(),
            cancelled: Default::default(),
            cancellation: Default::default(),
            #[cfg(feature = "s3-read-observations")]
            profile: Default::default(),
        });
        assert!(ReadAdmission::current().is_none());
        ReadAdmission::with_current(Some(&admission), || {
            let result = catch_unwind(AssertUnwindSafe(|| {
                ReadAdmission::with_current(None, || {
                    assert!(ReadAdmission::current().is_none());
                    panic!("query failure");
                });
            }));
            assert!(result.is_err());
            assert!(Arc::ptr_eq(
                &ReadAdmission::current().expect("outer scope restored"),
                &admission
            ));
        });
        assert!(ReadAdmission::current().is_none());
    }
}
