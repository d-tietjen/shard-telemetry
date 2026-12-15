//! Retain at most LIMIT rows. Keep hidden sort keys only while comparing
//! winners, and charge them against the same byte limit as visible fields.

use std::cmp::Ordering;
use std::collections::BinaryHeap;

use super::*;

pub(super) struct Winners<'a> {
    plan: &'a Plan<'a>,
    heap: BinaryHeap<Winner<'a>>,
    bytes: usize,
    maximum: usize,
}

struct Winner<'a> {
    order: &'a [(usize, &'a ProjectionOrder)],
    row: Vec<ProjectionValue>,
    offset: u64,
    charge: usize,
}

impl Winner<'_> {
    fn compare<'a>(&self, offset: u64, cell: impl Fn(usize) -> Cell<'a>) -> Ordering {
        for &(i, order) in self.order {
            let cmp = self.row[i].cell().compare(cell(i), order);
            if cmp != Ordering::Equal {
                return cmp;
            }
        }
        self.offset.cmp(&offset)
    }
}

impl PartialEq for Winner<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for Winner<'_> {}

impl PartialOrd for Winner<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Winner<'_> {
    fn cmp(&self, other: &Self) -> Ordering {
        self.compare(other.offset, |i| other.row[i].cell())
    }
}

impl<'a> Winners<'a> {
    pub(super) fn new(plan: &'a Plan<'a>, maximum: usize) -> Self {
        Self {
            plan,
            heap: BinaryHeap::new(),
            bytes: 0,
            maximum,
        }
    }

    /// The first row can borrow a couple of vacant heap slots from the
    /// same allowance. Do not promise those bytes to another allocation.
    fn remaining_bytes(&self) -> usize {
        let extra_slots = self
            .heap
            .capacity()
            .saturating_sub(self.heap.len().saturating_mul(2));
        self.maximum
            .saturating_sub(self.bytes)
            .saturating_sub(extra_slots.saturating_mul(size_of::<Winner>()))
    }

    /// Keys retained alongside the winners reduce the space for subsequent
    /// rows, including any replacements that need wider string buffers.
    pub(super) fn retain_key(&mut self, bytes: usize) -> TelemetryResult<()> {
        if bytes > self.remaining_bytes() {
            return Err(invalid("DISTINCT exceeds view capacity"));
        }
        self.maximum -= bytes;
        Ok(())
    }

    /// Return true once an append-ordered page is complete.
    pub(super) fn offer(&mut self, offset: u64, cells: &[Cell<'_>]) -> TelemetryResult<bool> {
        let plan = self.plan;
        if !plan
            .filters
            .iter()
            .all(|&(column, filter)| cells[column].matches(filter))
        {
            return Ok(false);
        }
        self.offer_matching(offset, cells)
    }

    /// Materialization filters before DISTINCT. Reuse those checks.
    pub(super) fn offer_matching(
        &mut self,
        offset: u64,
        cells: &[Cell<'_>],
    ) -> TelemetryResult<bool> {
        let plan = self.plan;
        let fields = &plan.retained;
        let previous = if self.heap.len() == plan.limit {
            let worst = self.heap.peek().ok_or_else(corrupt)?;
            if worst.compare(offset, |i| cells[fields[i]]) != Ordering::Greater {
                return Ok(false);
            }
            Some(worst.charge)
        } else {
            None
        };
        let charge = fields.iter().fold(
            2 * size_of::<Winner>() + size_of::<Vec<ProjectionValue>>(),
            |total, &field| total.saturating_add(cells[field].bytes()),
        );
        let bytes = (self.bytes - previous.unwrap_or(0)).saturating_add(charge);
        if bytes > self.maximum {
            return Err(invalid("projection winner byte capacity exceeded"));
        }
        self.bytes = bytes;
        if previous.is_some() {
            // Reuse the losing row. First release any variable-width storage
            // that does not fit the new charge, including hidden sort keys.
            let mut worst = self.heap.peek_mut().ok_or_else(corrupt)?;
            for (slot, &field) in worst.row.iter_mut().zip(fields) {
                if let (ProjectionValue::State(held), Cell::State(next)) =
                    (&mut *slot, cells[field])
                    && held.overwrite_long(next)
                {
                    continue;
                }
                if let (ProjectionValue::String(text), Cell::String(next)) =
                    (&mut *slot, cells[field])
                    && text.capacity() == next.len()
                {
                    text.clear();
                    text.push_str(next);
                } else {
                    *slot = ProjectionValue::Null;
                }
            }
            for (slot, &field) in worst.row.iter_mut().zip(fields) {
                if matches!(slot, ProjectionValue::Null) {
                    *slot = cells[field].owned();
                }
            }
            worst.offset = offset;
            worst.charge = charge;
            // Dropping PeekMut restores the heap with a single sift.
            return Ok(false);
        }
        // Start with up to four slots so small pages need no growth. The
        // first row pays for two slots. Borrow only unused budget for the
        // others until the second row's charge covers them.
        if self.heap.is_empty() {
            let spare = (self.maximum - bytes) / size_of::<Winner>();
            self.heap.reserve_exact(plan.limit.min(2 + spare.min(2)));
        }
        self.heap.push(Winner {
            order: &plan.order,
            row: fields.iter().map(|&i| cells[i].owned()).collect(),
            offset,
            charge,
        });
        Ok(plan.order.is_empty() && self.heap.len() == plan.limit)
    }

    pub(super) fn finish(self) -> Vec<Vec<ProjectionValue>> {
        self.heap
            .into_sorted_vec()
            .into_iter()
            .map(|mut winner| {
                winner.row.truncate(self.plan.width);
                winner.row
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn small_pages_use_one_reservation_within_the_available_budget() {
        let plan = Plan {
            width: 1,
            retained: vec![0],
            needed: vec![0],
            filters: Vec::new(),
            order: Vec::new(),
            limit: 3,
        };
        let mut winners = Winners::new(&plan, 1024);
        let row = [Cell::UInt64(1)];
        assert!(!winners.offer(0, &row).expect("first"));
        let one = winners.bytes;
        let capacity = winners.heap.capacity();
        assert_eq!(capacity, plan.limit);
        let left = 1024 - one - size_of::<Winner>();
        assert_eq!(winners.remaining_bytes(), left);
        assert!(winners.retain_key(left + 1).is_err());
        assert_eq!(winners.remaining_bytes(), left);
        assert!(!winners.offer(1, &row).expect("second"));
        assert!(winners.offer(2, &row).expect("third"));
        assert_eq!(winners.heap.capacity(), capacity);

        let mut tight = Winners::new(&plan, one);
        assert!(!tight.offer(0, &row).expect("fits exactly"));
        assert!(tight.heap.capacity() <= 2);
        assert!(tight.offer(1, &row).is_err());
        assert_eq!(tight.bytes, one);
        assert_eq!(tight.heap.len(), 1);
        assert!(tight.retain_key(1).is_err());
    }

    #[test]
    fn a_ranked_partial_reuses_equal_width_buffers_and_releases_a_long_loser() {
        let order = ProjectionOrder {
            column: "rank".into(),
            descending: true,
            nulls_first: false,
        };
        let plan = Plan {
            width: 1,
            retained: vec![0, 1],
            needed: vec![0, 1],
            filters: Vec::new(),
            order: vec![(1, &order)],
            limit: 1,
        };
        let mut winners = Winners::new(&plan, 1024);
        let mut bytes = vec![1, 4, 7, 0, 1, 0, 0, 0, 0, 0, 0, 0];
        bytes.extend_from_slice(b"a long text partial");
        let pointer = |winners: &Winners<'_>| {
            let ProjectionValue::State(state) = &winners.heap.peek().expect("winner").row[0] else {
                panic!("expected state")
            };
            state.as_bytes().as_ptr()
        };
        winners
            .offer(0, &[Cell::State(&bytes), Cell::UInt64(0)])
            .expect("first");
        let held = pointer(&winners);
        let exact = winners.bytes;
        winners.maximum = exact;
        bytes[12] = b'b';
        winners
            .offer(1, &[Cell::State(&bytes), Cell::UInt64(1)])
            .expect("replace");
        assert_eq!(pointer(&winners), held);
        assert!(winners.heap.peek().expect("winner").row[0].cell() == Cell::State(&bytes));
        bytes.push(b'!');
        assert!(
            winners
                .offer(2, &[Cell::State(&bytes), Cell::UInt64(2)])
                .is_err()
        );
        assert_eq!(pointer(&winners), held);
        assert_eq!(winners.bytes, exact);
        winners
            .offer(3, &[Cell::State(&bytes[..12]), Cell::UInt64(3)])
            .expect("small");
        assert_eq!(winners.bytes, exact - (bytes.len() - 1));
        assert_eq!(
            winners.finish()[0][0],
            ProjectionValue::State(ProjectionState::from_bytes(&bytes[..12]))
        );
    }

    #[test]
    fn a_full_ordered_page_reuses_the_row_and_charges_new_string_widths() {
        let order = ProjectionOrder {
            column: "rank".into(),
            descending: true,
            nulls_first: false,
        };
        let plan = Plan {
            width: 1,
            retained: vec![0, 1],
            needed: vec![0, 1],
            filters: Vec::new(),
            order: vec![(1, &order)],
            limit: 1,
        };
        let mut winners = Winners::new(&plan, 1024);
        let put = |winners: &mut Winners<'_>, i, text| {
            winners
                .offer(i, &[Cell::String(text), Cell::UInt64(i)])
                .expect("rank")
        };
        assert!(!put(&mut winners, 0, "0000"));
        assert!(winners.heap.capacity() <= 2);
        let buffers = |winners: &Winners<'_>| {
            let top = winners.heap.peek().expect("winner");
            let ProjectionValue::String(text) = &top.row[0] else {
                panic!("missing text");
            };
            (top.row.as_ptr(), text.as_ptr())
        };
        let before = buffers(&winners);
        let exact = winners.bytes;
        winners.maximum = exact;
        for i in 1..=1024 {
            assert!(!put(
                &mut winners,
                i,
                if i & 1 == 0 { "even" } else { "odd!" }
            ));
            assert_eq!(buffers(&winners), before);
            assert_eq!(winners.bytes, exact);
        }
        assert_eq!(
            winners.heap.peek().expect("last row").row,
            vec![
                ProjectionValue::String("even".into()),
                ProjectionValue::UInt64(1024)
            ]
        );
        assert!(
            winners
                .offer(1025, &[Cell::String("larger"), Cell::UInt64(1025)])
                .is_err()
        );
        assert_eq!(winners.bytes, exact);
        assert_eq!(buffers(&winners), before);
        assert!(!put(&mut winners, 1026, "x"));
        assert_eq!(winners.bytes, exact - 3);
        assert_eq!(
            winners.finish(),
            vec![vec![ProjectionValue::String("x".into())]]
        );
    }
}
