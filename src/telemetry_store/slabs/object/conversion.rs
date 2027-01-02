//! Temporary routing and logger projection space. The accounting is
//! independent of the slot pool. Each fill holds one shared reservation.
use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;

pub(super) struct Pool {
    available: AtomicUsize,
    #[cfg(feature = "eden-logger")]
    capacity: usize,
}

impl Pool {
    pub(super) fn new(slots: usize) -> Self {
        Self {
            available: AtomicUsize::new(slots),
            #[cfg(feature = "eden-logger")]
            capacity: slots,
        }
    }

    pub(super) fn reserve(&self, bytes: usize, keep: usize) -> Result<Grant<'_>, LokiApiError> {
        // Include a minimum charge even for tiny configured batches.
        let bytes = bytes.max(MIN_WRITER_SLOT_BYTES);
        self.available
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
                left.checked_sub(bytes).filter(|&rest| rest >= keep)
            })
            .map_err(|_| LokiApiError::unavailable("object writer projection budget in use"))?;
        Ok(Grant { pool: self, bytes })
    }

    #[cfg(feature = "eden-logger")]
    pub(super) fn logger(&self) -> Grant<'_> {
        Grant {
            pool: self,
            bytes: 0,
        }
    }
}

pub(super) struct Grant<'a> {
    pool: &'a Pool,
    bytes: usize,
}

#[cfg(feature = "eden-logger")]
impl Grant<'_> {
    // Grow before allocation. A small increment amortizes atomic updates
    // across fields. At the boundary take only what remains, and return
    // sort scratch and spare bytes before owners start encoding.
    pub(super) fn resize(
        &mut self,
        needed: usize,
        failure: &mut Option<Pressure>,
    ) -> Result<usize, LokiApiError> {
        let needed = needed.max(MIN_WRITER_SLOT_BYTES);
        if needed > self.pool.capacity {
            *failure = Some(Pressure::LoggerHeapLimit);
            return Err(LokiApiError::bad_request(
                "logger exceeds writer projection pool",
            ));
        }
        if needed <= self.bytes {
            self.pool
                .available
                .fetch_add(self.bytes - needed, Ordering::Relaxed);
            self.bytes = needed;
        } else {
            let required = needed - self.bytes;
            let increment = required.max(MIN_WRITER_SLOT_BYTES);
            let before = self
                .pool
                .available
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
                    (left >= required).then_some(left.saturating_sub(increment))
                })
                .map_err(|_| {
                    *failure = Some(Pressure::Projection);
                    LokiApiError::unavailable("writer projection space in use")
                })?;
            self.bytes += before.min(increment);
        }
        Ok(self.bytes)
    }
}

impl Drop for Grant<'_> {
    fn drop(&mut self) {
        self.pool.available.fetch_add(self.bytes, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn concurrent_projections_share_one_allowance() {
        let pool = Pool::new(2 * MIN_WRITER_SLOT_BYTES);
        let first = pool
            .reserve(1, MIN_WRITER_SLOT_BYTES)
            .expect("minimum charge");
        std::thread::scope(|scope| {
            scope.spawn(|| {
                assert!(pool.reserve(1, MIN_WRITER_SLOT_BYTES).is_err());
                let second = pool
                    .reserve(MIN_WRITER_SLOT_BYTES, 0)
                    .expect("remaining bytes");
                assert!(pool.reserve(1, 0).is_err());
                drop(second);
            });
        });
        assert!(pool.reserve(2 * MIN_WRITER_SLOT_BYTES, 0).is_err());
        drop(first);
        assert!(pool.reserve(2 * MIN_WRITER_SLOT_BYTES, 0).is_ok());
    }

    #[cfg(feature = "eden-logger")]
    #[test]
    fn logger_topups_distinguish_competing_holds_and_return_scratch() {
        let unit = MIN_WRITER_SLOT_BYTES;
        let capacity = 3 * unit + 127;
        let pool = Pool::new(capacity);
        let held = pool.reserve(unit, 0).expect("other fill");
        let mut group = pool.logger();
        let mut cause = None;
        assert_eq!(group.resize(1, &mut cause).expect("initial grant"), unit);
        let needed = capacity - unit + 1;
        assert!(
            group
                .resize(needed, &mut cause)
                .expect_err("held byte")
                .is_backend_unavailable()
        );
        assert!(matches!(cause, Some(Pressure::Projection)));
        assert!(
            group
                .resize(capacity + 1, &mut cause)
                .expect_err("above pool")
                .is_bad_request()
        );
        assert!(matches!(cause, Some(Pressure::LoggerHeapLimit)));
        drop(held);
        cause = None;
        assert_eq!(group.resize(needed, &mut cause).expect("released"), needed);
        assert!(group.resize(capacity, &mut cause).is_ok());
        assert!(pool.reserve(1, 0).is_err());
        assert_eq!(group.resize(1, &mut cause).expect("trim scratch"), unit);
        assert!(pool.reserve(capacity - unit, 0).is_ok());
        assert!(cause.is_none());
        drop(group);
        assert!(pool.reserve(capacity, 0).is_ok());
    }
}
