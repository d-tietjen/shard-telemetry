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
        let fields = &plan.retained;
        if self.heap.len() == plan.limit {
            let worst = self.heap.peek().ok_or_else(corrupt)?;
            if worst.compare(offset, |i| cells[fields[i]]) != Ordering::Greater {
                return Ok(false);
            }
            self.bytes -= worst.charge;
            self.heap.pop();
        }
        let charge = fields.iter().fold(
            2 * size_of::<Winner>() + size_of::<Vec<ProjectionValue>>(),
            |total, &field| total.saturating_add(cells[field].bytes()),
        );
        self.bytes = self.bytes.saturating_add(charge);
        if self.bytes > self.maximum {
            return Err(invalid("projection winner byte capacity exceeded"));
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
