//! Admission for the catalog shapes that a bounded writer can leave on disk.

use std::collections::BTreeMap;

use super::catalog_startup_budget::{
    array_allocation, encoded_json_scratch, metric_accumulator_charge,
};
use super::*;

#[derive(Clone, Copy, Debug, Default)]
pub(super) struct RecoveryCharge {
    pub(super) retained: usize,
    pub(super) scratch: usize,
}

impl RecoveryCharge {
    pub(super) fn with_control_bytes(mut self, bytes: &[u8]) -> TelemetryResult<Self> {
        self.scratch = self.scratch.max(encoded_json_scratch(bytes)?);
        Ok(self)
    }

    fn serial(self, other: Self) -> Self {
        Self {
            retained: self.retained.saturating_add(other.retained),
            scratch: self.scratch.max(other.scratch),
        }
    }

    fn either(self, other: Self) -> Self {
        Self {
            retained: self.retained.max(other.retained),
            scratch: self.scratch.max(other.scratch),
        }
    }

    pub(super) fn metric(
        page: &[u8],
        entry: &CatalogGroupEntry,
        manifest: &[u8],
        index_bytes: u64,
        state: &SignalRecovery,
    ) -> TelemetryResult<Self> {
        let charge = match state {
            SignalRecovery::Inline(bytes) => metric_accumulator_charge(bytes)?,
            SignalRecovery::Staged { entries, bytes } => {
                super::catalog_startup_budget::metric_shape_charge(*entries, *bytes)?
            }
        };
        let index_scratch = usize::try_from(index_bytes)
            .unwrap_or(usize::MAX)
            .saturating_mul(3);
        Ok(Self {
            retained: charge.retained,
            scratch: charge
                .scratch
                .max(index_scratch)
                .max(encoded_json_scratch(page)?)
                .max(compact_manifest::recovery_scratch(entry, manifest)?),
        })
    }
}

#[derive(Debug)]
pub(super) struct CatalogPublicationBudget {
    max_bytes: usize,
    charges: Mutex<RecoveryTotals>,
}

#[derive(Debug)]
struct RecoveryTotals {
    retained: usize,
    scratch: BTreeMap<usize, usize>,
}

impl CatalogPublicationBudget {
    pub(super) fn new(max_bytes: usize, fixed_bytes: usize) -> Self {
        Self {
            max_bytes,
            charges: Mutex::new(RecoveryTotals {
                retained: fixed_bytes,
                scratch: BTreeMap::new(),
            }),
        }
    }

    fn replace(
        &self,
        previous: Option<RecoveryCharge>,
        next: RecoveryCharge,
        enforce: bool,
    ) -> TelemetryResult<()> {
        let mut total = self.charges.lock().map_err(|_| {
            TelemetryError::StorageIo("catalog recovery admission is unavailable".into())
        })?;
        let retained = total
            .retained
            .saturating_sub(previous.map_or(0, |old| old.retained))
            .saturating_add(next.retained);
        let others = total
            .scratch
            .iter()
            .rev()
            .find(|&(bytes, count)| previous.is_none_or(|old| old.scratch != *bytes || *count > 1))
            .map_or(0, |(bytes, _)| *bytes);
        if enforce && retained.saturating_add(next.scratch.max(others)) > self.max_bytes {
            return Err(TelemetryError::ObjectStoreUnavailable(format!(
                "catalog growth would exceed the configured {} byte restart allowance",
                self.max_bytes
            )));
        }
        if let Some(old) = previous {
            total
                .scratch
                .entry(old.scratch)
                .and_modify(|count| *count -= 1);
            if total.scratch.get(&old.scratch) == Some(&0) {
                total.scratch.remove(&old.scratch);
            }
        }
        *total.scratch.entry(next.scratch).or_default() += 1;
        total.retained = retained;
        Ok(())
    }
}

/// Keep the immutable selected shape charged through retirement cleanup. While
/// CURRENT is uncertain, either the old or new shape must remain restartable.
#[derive(Debug)]
pub(super) struct CatalogRecoveryReservation {
    budget: Arc<CatalogPublicationBudget>,
    selected: RecoveryCharge,
    metric: RecoveryCharge,
    candidate: Option<(RecoveryCharge, RecoveryCharge)>,
    projection_bytes: Option<usize>,
}

impl CatalogRecoveryReservation {
    /// Bound a remotely replaced control before allocating its body or arrays.
    /// Every partition's resident charge remains live while we inspect it.
    pub(super) fn read_budget(&self) -> TelemetryResult<CatalogRecoveryBudget> {
        let total = self.budget.charges.lock().map_err(|_| {
            TelemetryError::StorageIo("catalog recovery admission is unavailable".into())
        })?;
        CatalogRecoveryBudget::new(self.budget.max_bytes.saturating_sub(total.retained), 0)
    }

    pub(super) fn new(
        budget: Arc<CatalogPublicationBudget>,
        selected: RecoveryCharge,
    ) -> TelemetryResult<Self> {
        budget.replace(None, selected, false)?;
        Ok(Self {
            budget,
            selected,
            metric: RecoveryCharge::default(),
            candidate: None,
            projection_bytes: None,
        })
    }

    pub(super) fn set_opened_metric(&mut self, metric: RecoveryCharge) -> TelemetryResult<()> {
        self.budget
            .replace(Some(self.selected), self.selected.serial(metric), false)?;
        self.metric = metric;
        Ok(())
    }

    pub(super) fn reserve(
        &mut self,
        root: RecoveryCharge,
        metric: Option<RecoveryCharge>,
    ) -> TelemetryResult<()> {
        let metric = metric.unwrap_or(self.metric);
        let selected_or_next = self
            .selected
            .serial(self.metric)
            .either(root.serial(metric));
        self.budget
            .replace(Some(self.selectable()), selected_or_next, true)?;
        self.candidate = Some((root, metric));
        Ok(())
    }

    // A fence can confirm a previously uncertain metric publication. Keep
    // its selected accumulator allowance when adopting the fenced pointer.
    pub(super) fn reserve_adopted_root(
        &mut self,
        root: RecoveryCharge,
        candidate: bool,
    ) -> TelemetryResult<()> {
        let metric = if candidate {
            self.candidate.map(|(_, metric)| metric)
        } else {
            None
        };
        self.reserve(root, metric)
    }

    pub(super) fn reserve_checkpoint(&mut self, pointer: &[u8]) -> TelemetryResult<()> {
        let selected = self.selected.with_control_bytes(pointer)?;
        self.reserve(selected, None)
    }

    /// A dispatched selection can beat a fence or lose its reply. Widen the
    /// base charge without releasing that candidate until either CAS wins.
    pub(super) fn reserve_fence(&mut self, charge: RecoveryCharge) -> TelemetryResult<()> {
        let selected = self.selected.either(charge);
        let selectable = self.selectable().either(selected.serial(self.metric));
        self.budget
            .replace(Some(self.selectable()), selectable, true)?;
        self.selected = selected;
        Ok(())
    }

    fn selectable(&self) -> RecoveryCharge {
        let selected = self.selected.serial(self.metric);
        self.candidate.map_or(selected, |(root, metric)| {
            selected.either(root.serial(metric))
        })
    }

    pub(super) fn settle(&mut self, selected_candidate: bool) -> TelemetryResult<()> {
        let Some((root, metric)) = self.candidate else {
            return Ok(());
        };
        let (root, metric) = if selected_candidate {
            (root, metric)
        } else {
            (self.selected, self.metric)
        };
        self.budget
            .replace(Some(self.selectable()), root.serial(metric), false)?;
        self.selected = root;
        self.metric = metric;
        self.candidate = None;
        Ok(())
    }
}

impl<S> TelemetryObjectTier<S> {
    /// Register the decoded definition held by a fresh projection snapshot.
    /// This tier has one independent budget per physical target.
    pub(crate) fn reserve_projection_snapshot(&mut self, bytes: usize) {
        if let Some(reservation) = &mut self.recovery_reservation {
            reservation.projection_bytes = Some(bytes);
        }
    }

    // Check one new reader in isolation. Earlier pinned readers keep their
    // own permits and can finish after the new generation becomes visible.
    pub(super) fn check_projection_snapshot(
        &self,
        root: &CatalogRoot,
        pointer: &CatalogPointer,
    ) -> TelemetryResult<()> {
        let Some(reservation) = &self.recovery_reservation else {
            return Ok(());
        };
        let Some(bytes) = reservation.projection_bytes else {
            return Ok(());
        };
        let mut bytes = bytes
            .saturating_add(catalog_startup_budget::NAMESPACE_BYTES)
            .saturating_add(root_retained(
                self.namespace.capacity(),
                root,
                pointer,
                usize::try_from(pointer.root_bytes).unwrap_or(usize::MAX),
            ))
            .saturating_add(self.view_position_bytes(true));
        if let Some(tail) = root.pages.last() {
            // The serialized extent covers the strings in the decoded page.
            bytes = bytes
                .saturating_add(size_of::<CatalogPage>())
                .saturating_add(usize::try_from(tail.page_bytes).unwrap_or(usize::MAX))
                .saturating_add(array_allocation::<CatalogGroupEntry>(
                    tail.group_count as usize,
                ));
        }
        if bytes > reservation.budget.max_bytes {
            return Err(TelemetryError::InvalidQuery(
                "projection revision exceeds fresh snapshot capacity".into(),
            ));
        }
        Ok(())
    }
}

fn root_retained(
    namespace_bytes: usize,
    root: &CatalogRoot,
    pointer: &CatalogPointer,
    encoded_bytes: usize,
) -> usize {
    // Standard S3 supplies an ETag and version ID. Reserve the version token
    // before the replacement version is known, including its JSON encoding.
    const VERSION_TOKEN_BYTES: usize = 8 * 1024;
    namespace_bytes
        .saturating_add(pointer.root_key.len())
        .saturating_add(VERSION_TOKEN_BYTES)
        .saturating_add(encoded_bytes)
        .saturating_add(array_allocation::<CatalogPageRef>(root.pages.len()))
        .saturating_add(array_allocation::<RetiredObject>(
            root.retired_objects.len(),
        ))
}

pub(super) fn published_root_charge(
    namespace_bytes: usize,
    root: &CatalogRoot,
    pointer: &CatalogPointer,
    pointer_bytes: &[u8],
    root_bytes: &[u8],
) -> TelemetryResult<RecoveryCharge> {
    let retired = array_allocation::<RetiredObject>(root.retired_objects.len());
    // Adoption can re-encode a shorter root once it resolves retirement
    // deadlines. Charge the full immutable representation during recovery.
    let stored = usize::try_from(pointer.root_bytes).unwrap_or(usize::MAX);
    let extra = stored.saturating_sub(root_bytes.len());
    Ok(RecoveryCharge {
        retained: root_retained(namespace_bytes, root, pointer, root_bytes.len().max(stored)),
        scratch: encoded_json_scratch(pointer_bytes)?
            .max(encoded_json_scratch(root_bytes)?.saturating_add(extra.saturating_mul(5)))
            .max(retired),
    })
}
