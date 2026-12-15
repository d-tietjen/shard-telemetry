//! Exact trace intersections share one set across all partition owners.

use super::*;
use crate::stripe::query_core::insert_bounded_trace_id;

impl LogScan {
    /// Both passes borrow the same catalog roots and visible offsets. A trace
    /// may straddle owners, so finish collecting every outer ID before probing
    /// the first service partition. No partition-local results need merging.
    pub(crate) fn count_trace_id_intersection(
        scans: Vec<Self>,
        mut outer: LogQuery,
        mut inner: LogQuery,
        accept_outer: impl Fn(LogMatch) -> TelemetryResult<bool>,
        accept_service: impl Fn(LogMatch) -> TelemetryResult<bool>,
    ) -> TelemetryResult<u64> {
        let Some(first) = scans.first() else {
            return Ok(0);
        };
        let mut work = first.work;
        if let Some(read) = ReadAdmission::current() {
            work.max_winner_bytes = work.max_winner_bytes.min(read.reserved_bytes() / 4);
        }
        let mut pending = HashSet::new();
        let mut payload = Vec::new();
        for scan in &scans {
            outer.topic_partition = scan.partition;
            scan.visit_trace_ids(&outer, &mut payload, &mut |id, row| {
                if !accept_outer(row)? {
                    return Ok(());
                }
                insert_bounded_trace_id(&mut pending, id, work)
            })?;
        }
        let initial = pending.len();
        if initial == 0 {
            return Ok(0);
        }
        for scan in scans {
            inner.topic_partition = scan.partition;
            let result = scan.visit_trace_ids(&inner, &mut payload, &mut |id, row| {
                if pending.contains(&id) && accept_service(row)? {
                    pending.remove(&id);
                }
                if pending.is_empty() {
                    // End the current payload visit as soon as every ID has
                    // matched. The empty set distinguishes this from a failure.
                    return Err(TelemetryError::InvalidQuery("trace join complete".into()));
                }
                Ok(())
            });
            if pending.is_empty() {
                break;
            }
            result?;
        }
        u64::try_from(initial - pending.len()).map_err(|_| TelemetryError::RecordTooLarge)
    }

    fn visit_trace_ids(
        &self,
        query: &LogQuery,
        payload: &mut Vec<u8>,
        visit: &mut dyn FnMut(TraceId, LogMatch) -> TelemetryResult<()>,
    ) -> TelemetryResult<()> {
        // Membership needs neither an append reorder buffer nor a score.
        self.visit_inner(
            query,
            true,
            false,
            None,
            ProjectedRead::Membership(payload),
            &mut |matched, _| {
                if let Some(id) = matched.record.trace_id {
                    visit(id, matched)?;
                }
                Ok(())
            },
        )
    }
}

#[cfg(test)]
#[test]
fn trace_join_reuses_one_frontier_and_releases_the_reader_on_completion() {
    use shard_stream_core::LogicalPartitionId;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let partition = TopicPartition::new(crate::LOGS_TOPIC_ID, LogicalPartitionId::new(0));
    let owner = ShardId::new(0);
    let record = move |offset, message: &'static str| {
        let mut row = DurableLog::new(
            owner,
            partition,
            LogicalOffset::new(offset),
            10,
            message,
            CompressionCohortId::new(1),
        );
        row.trace_id = Some(TraceId::from_bytes([1; 16]).expect("trace"));
        row
    };
    let mut stripe = LogStripe::new(owner, StripeConfig::default()).expect("stripe");
    stripe.apply_durable(record(0, "checkout")).expect("outer");
    let stripe = Arc::new(Mutex::new(stripe));
    let pulls = Arc::new(AtomicUsize::new(0));
    for expected in [0, 1] {
        let reader = Arc::clone(&stripe);
        let passes = Arc::clone(&pulls);
        let scan = LogScan::open(partition, owner, None, move |request| {
            let mut reader = reader.lock().expect("reader");
            if matches!(request, ScanRequest::Records(_, 0, _))
                && passes.fetch_add(1, Ordering::Relaxed) == 1
            {
                // The service row arrives between the two passes, behind
                // the pinned end offset. Only the next join may count it.
                reader.apply_durable(record(1, "payments"))?;
            }
            reader.scan_window(request)
        })
        .expect("snapshot");
        let count = LogScan::count_trace_id_intersection(
            vec![scan],
            LogQuery::new(partition).with_term("checkout"),
            LogQuery::new(partition).with_term("payments"),
            |_| Ok(true),
            |_| Ok(true),
        )
        .expect("join");
        assert_eq!(count, expected);
        assert_eq!(Arc::strong_count(&stripe), 1);
        assert_eq!(pulls.load(Ordering::Relaxed), 2 * (expected as usize + 1));
    }
}
