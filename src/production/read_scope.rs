//! Propagates physical read ownership from synchronous query dispatch to stripe owners.

use std::cell::RefCell;
use std::sync::Arc;

use super::ReadAdmission;

thread_local! {
    static CURRENT_READ: RefCell<Option<Arc<ReadAdmission>>> = const { RefCell::new(None) };
}

struct RestoreRead(Option<Arc<ReadAdmission>>);

impl Drop for RestoreRead {
    fn drop(&mut self) {
        CURRENT_READ.with(|current| {
            current.replace(self.0.take());
        });
    }
}

impl ReadAdmission {
    pub(crate) fn with_current<T>(
        admission: Option<&Arc<Self>>,
        operation: impl FnOnce() -> T,
    ) -> T {
        let _restore = Self::enter(admission);
        operation()
    }

    pub(crate) fn enter(admission: Option<&Arc<Self>>) -> impl Drop {
        let previous = CURRENT_READ.with(|current| current.replace(admission.cloned()));
        RestoreRead(previous)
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
