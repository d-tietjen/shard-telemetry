//! Temporary routing and logger projection space. One reservation per fill,
//! never one per row. The accounting is independent of the slot pool.
use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;

// A projection charges every row, field, argument and message. Four times
// that charge covers a first Vec allocation of four rows, spare capacity
// during growth, or the scratch copy used to sort and fingerprint keys.
pub(super) const EXPANSION: usize = 4;

pub(super) struct Pool(AtomicUsize);

impl Pool {
    pub(super) fn new(slots: usize) -> Self {
        Self(AtomicUsize::new(slots))
    }

    pub(super) fn reserve(&self, bytes: usize) -> Result<Grant<'_>, LokiApiError> {
        // Include a minimum charge even for tiny configured batches.
        let bytes = bytes.max(MIN_WRITER_SLOT_BYTES);
        self.0
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
                left.checked_sub(bytes)
            })
            .map_err(|_| LokiApiError::unavailable("object writer projection budget in use"))?;
        Ok(Grant { pool: self, bytes })
    }
}

pub(super) struct Grant<'a> {
    pool: &'a Pool,
    bytes: usize,
}

impl Drop for Grant<'_> {
    fn drop(&mut self) {
        self.pool.0.fetch_add(self.bytes, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn concurrent_projections_share_one_allowance() {
        let pool = Pool::new(2 * MIN_WRITER_SLOT_BYTES);
        let first = pool.reserve(1).expect("minimum charge");
        std::thread::scope(|scope| {
            scope.spawn(|| {
                let second = pool
                    .reserve(MIN_WRITER_SLOT_BYTES)
                    .expect("remaining bytes");
                assert!(pool.reserve(1).is_err());
                drop(second);
            });
        });
        assert!(pool.reserve(2 * MIN_WRITER_SLOT_BYTES).is_err());
        drop(first);
        assert!(pool.reserve(2 * MIN_WRITER_SLOT_BYTES).is_ok());
    }
}
