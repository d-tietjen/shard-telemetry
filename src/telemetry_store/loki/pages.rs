//! One request-wide page. The reader and the row consumer run on the same
//! thread. A rejected row never changes the cutoff seen by later reads.

use super::ordered_rows::NewestPosition;
use super::*;
use crate::stripe::LogScan;
use std::cell::Cell;

pub(super) enum Page {
    Unordered,
    Newest(Cell<Option<NewestPosition>>),
}

impl Page {
    pub(super) fn for_request(request: &AnalyticsScanRequest) -> Option<Self> {
        request.limit?;
        match request.order {
            None => Some(Self::Unordered),
            Some(AnalyticsScanOrder::TimestampDescending) => Some(Self::Newest(Cell::new(None))),
            _ => None,
        }
    }

    /// Bounds may come from different rows. Their tuple is still an upper
    /// bound. Unknown or unrepresentable times must take the full path.
    pub(super) fn competitive(&self, timestamp: u64, offset: u64, partition: u32) -> bool {
        let Self::Newest(cutoff) = self else {
            return true;
        };
        let (Some(worst), Ok(time)) = (cutoff.get(), i64::try_from(timestamp)) else {
            return true;
        };
        (time, offset, partition) > worst
    }

    pub(super) fn visit(
        &self,
        scan: LogScan,
        query: &LogQuery,
        typed: bool,
        fields: bool,
        emit: &mut dyn FnMut(LogMatch) -> crate::TelemetryResult<()>,
    ) -> crate::TelemetryResult<()> {
        if matches!(self, Self::Unordered) {
            return scan.visit_page(query, typed, fields, None, emit);
        }
        let partition = query.topic_partition.partition_id.get();
        let competitive = |timestamp, offset| self.competitive(timestamp, offset, partition);
        let (time, offset) = scan.newest_bound();
        if !competitive(time, offset) {
            return Ok(());
        }
        scan.visit_page(query, typed, fields, Some(&competitive), emit)
    }
}
