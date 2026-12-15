//! Successful deletes are specific to the ordered retirement list of one
//! immutable root. A new handle on the same writer can reuse that progress.
//! After restart the durable list remains the complete recovery authority.

use std::sync::{Arc, Mutex, MutexGuard};

#[derive(Clone, Debug, Default)]
pub(crate) struct ViewCleanup(Arc<Mutex<Progress>>);

#[derive(Debug, Default)]
pub(super) struct Progress {
    selected: Option<(blake3::Hash, usize)>,
    done: bool,
    // One bit per key through the default 4,096-entry retirement limit.
    // Larger custom lists still remember a fully completed pass.
    deleted: Vec<u64>,
}

impl ViewCleanup {
    pub(super) fn settled(&self, key: &str, count: usize) -> bool {
        self.0.try_lock().is_ok_and(|progress| {
            progress.done && progress.selected == Some((blake3::hash(key.as_bytes()), count))
        })
    }

    pub(super) fn begin(&self, key: &str, count: usize) -> Option<MutexGuard<'_, Progress>> {
        // An earlier pass may still be deleting after releasing the writer.
        // Keep its keys on the next root rather than block the next insert.
        let mut progress = self.0.try_lock().ok()?;
        let selected = Some((blake3::hash(key.as_bytes()), count));
        if progress.selected != selected {
            progress.selected = selected;
            progress.done = false;
            progress.deleted.clear();
            let words = count.div_ceil(64).min(64);
            if progress.deleted.try_reserve_exact(words).is_ok() {
                progress.deleted.resize(words, 0);
            }
        }
        Some(progress)
    }
}

impl Progress {
    pub(super) fn deleted(&self, index: usize) -> bool {
        self.done
            || self
                .deleted
                .get(index / 64)
                .is_some_and(|word| word & (1 << (index % 64)) != 0)
    }

    pub(super) fn record(&mut self, index: usize) {
        if let Some(word) = self.deleted.get_mut(index / 64) {
            *word |= 1 << (index % 64);
        }
    }

    pub(super) fn complete(&mut self) {
        self.done = true;
    }
}
