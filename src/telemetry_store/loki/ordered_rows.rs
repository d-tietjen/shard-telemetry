use std::cmp::{Ordering, Reverse};
use std::collections::BinaryHeap;
use std::mem::size_of;

use crate::analytics::DEFAULT_SCAN_BATCH_ROWS;
use crate::production::ReadAdmission;
use crate::{AnalyticsRow, LokiApiError};

/// Keeps only the requested ordered winners while scanning sparse or deleted log rows.
pub(super) struct OrderedLogRows {
    rows: BinaryHeap<OrderedRow>,
    limit: usize,
    newest_first: bool,
    max_bytes: Option<usize>,
    retained_bytes: usize,
}

impl OrderedLogRows {
    pub(super) fn new(newest_first: bool, limit: usize) -> Self {
        Self {
            rows: BinaryHeap::new(),
            limit,
            newest_first,
            // Leave the rest of the read reservation for owner scans and response encoding.
            max_bytes: ReadAdmission::current().map(|read| read.reserved_bytes() / 4),
            retained_bytes: 0,
        }
    }

    pub(super) fn offer(&mut self, row: AnalyticsRow) -> Result<(), LokiApiError> {
        let position = (row.timestamp_unix_nanos, row.partition, row.offset);
        let position = if self.newest_first {
            SortPosition::NewestFirst(Reverse(position))
        } else {
            SortPosition::OldestFirst(position)
        };
        let full = self.rows.len() == self.limit;
        let replaced_bytes = if full {
            let Some(worst) = self.rows.peek().filter(|worst| position < worst.position) else {
                return Ok(());
            };
            worst.bytes
        } else {
            0
        };
        let bytes = self.max_bytes.map_or(0, |_| ordered_log_row_bytes(&row));
        let retained = self
            .retained_bytes
            .saturating_sub(replaced_bytes)
            .saturating_add(bytes);
        if self.max_bytes.is_some_and(|maximum| retained > maximum) {
            return Err(capacity_error());
        }
        if full {
            self.rows.pop();
        } else if self.rows.len() == self.rows.capacity() {
            let additional = self.rows.len().max(1).min(self.limit - self.rows.len());
            self.rows
                .try_reserve_exact(additional)
                .map_err(|_| capacity_error())?;
        }
        self.rows.push(OrderedRow {
            position,
            bytes,
            row,
        });
        self.retained_bytes = retained;
        Ok(())
    }

    pub(super) fn emit(
        self,
        emit: &mut dyn FnMut(&[AnalyticsRow]) -> Result<(), LokiApiError>,
    ) -> Result<(), LokiApiError> {
        let batch_limit = self.rows.len().min(DEFAULT_SCAN_BATCH_ROWS);
        let mut batch = Vec::new();
        batch
            .try_reserve_exact(batch_limit)
            .map_err(|_| capacity_error())?;
        for winner in self.rows.into_sorted_vec() {
            batch.push(winner.row);
            if batch.len() == batch_limit {
                emit(&batch)?;
                batch.clear();
            }
        }
        if !batch.is_empty() {
            emit(&batch)?;
        }
        Ok(())
    }
}

type LogPosition = (i64, u32, u64);

#[derive(PartialEq, Eq, PartialOrd, Ord)]
enum SortPosition {
    OldestFirst(LogPosition),
    NewestFirst(Reverse<LogPosition>),
}

struct OrderedRow {
    position: SortPosition,
    bytes: usize,
    row: AnalyticsRow,
}

impl PartialEq for OrderedRow {
    fn eq(&self, other: &Self) -> bool {
        self.position == other.position
    }
}

impl Eq for OrderedRow {}

impl PartialOrd for OrderedRow {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for OrderedRow {
    fn cmp(&self, other: &Self) -> Ordering {
        self.position.cmp(&other.position)
    }
}

pub(super) fn ordered_log_row_bytes(row: &AnalyticsRow) -> usize {
    // Charge the populated heap slots, spare capacity, and the old heap buffer
    // during growth or the output batch during emission. Count shared strings
    // again so admission does not depend on whether the source still holds them.
    let mut bytes = 3 * size_of::<OrderedRow>();
    for text in [
        Some(row.tenant.as_ref()),
        Some(row.signal.as_ref()),
        row.resource_id.as_deref(),
        row.scope_id.as_deref(),
        row.trace_id.as_deref(),
        row.span_id.as_deref(),
        row.message.as_deref(),
        row.body_json.as_deref(),
        row.event_name.as_deref(),
        row.severity_text.as_deref(),
        row.attributes_json.as_deref(),
        row.resource_attributes_json.as_deref(),
        row.scope_attributes_json.as_deref(),
    ]
    .into_iter()
    .flatten()
    {
        bytes = bytes
            .saturating_add(2 * size_of::<usize>())
            .saturating_add(text.len());
    }
    // Account for spare B-tree node slots and for owned string allocations.
    const MAP_ROOT_BYTES: usize = 12 * size_of::<(String, String)>() + 16 * size_of::<usize>();
    const MAP_PAIR_BYTES: usize = 3 * size_of::<(String, String)>() + 4 * size_of::<usize>();
    for map in [
        &row.labels,
        &row.metadata,
        &row.attributes,
        &row.resource_attributes,
        &row.scope_attributes,
        &row.attribute_ids,
        &row.resource_attribute_ids,
        &row.scope_attribute_ids,
    ] {
        if !map.is_empty() {
            bytes = bytes.saturating_add(MAP_ROOT_BYTES);
        }
        for (key, value) in map {
            bytes = bytes
                .saturating_add(MAP_PAIR_BYTES)
                .saturating_add(key.capacity())
                .saturating_add(value.capacity());
        }
    }
    bytes
}

fn capacity_error() -> LokiApiError {
    LokiApiError::too_many_requests("ordered log result exceeds the read allowance")
}
