//! Exact projected ranking. Workers share one admitted winner heap. Scratch
//! and the last verified cutoff are private to each worker.

use super::*;
use crate::analytics::RelevanceScorer;
use crate::production::ReadAdmission;
use crate::stripe::{LogScan, RankedCandidates};
use std::cell::Cell;
use tokio::sync::watch;

pub(super) struct Ranking<'a> {
    pub request: &'a AnalyticsScanRequest,
    pub scorer: &'a RelevanceScorer,
    pub deletes: &'a LogicalDeleteFilter,
    pub post_filter: bool,
    pub typed: bool,
    pub fields: bool,
    pub limit: usize,
}

impl Ranking<'_> {
    pub(super) fn collect(
        &self,
        scans: Vec<LogScan>,
        queries: &[LogQuery],
        readers: Option<&ScanReaders>,
    ) -> Result<OrderedLogRows, LokiApiError> {
        let mut top = OrderedLogRows::ranked(self.limit, scans[0].batch_limits());
        // Published scans own independent catalogs. Keep resident tails on
        // the caller to avoid contending for an owner's single pull slot.
        let permit = if scans.len() > 1
            && scans
                .iter()
                .all(|s| s.published() && s.pull_owner().is_none())
            && ReadAdmission::scan_stop().is_none()
            && let Some(readers) = readers
        {
            readers.admit(scans.len())?
        } else {
            None
        };
        let jobs = scans.into_iter().zip(queries);
        let Some(depth) = permit.as_ref().map(|p| p.num_permits()).filter(|&n| n > 1) else {
            self.worker(jobs, |matched, score| self.offer(&mut top, matched, score))?;
            return Ok(top);
        };

        // One lock per partition handoff. Only contenders need the heap
        // lock. No lock spans a payload read, a fetch from an owner, or an
        // output callback. Dropping the sender wakes all pending reads.
        let jobs = Mutex::new(jobs);
        let heap = Mutex::new(&mut top);
        let (alive, stop) = watch::channel(());
        let status = Mutex::new(Ok(alive));
        let cancel = |error| {
            let mut status = status.lock().expect("ranking status");
            if status.is_ok() {
                *status = Err(error);
            }
        };
        let read = ReadAdmission::current();
        let run = || {
            ReadAdmission::with_current(read.as_ref(), || {
                ReadAdmission::with_scan_stop(stop.clone(), || {
                    let jobs = std::iter::from_fn(|| {
                        if ReadAdmission::scan_stopped() {
                            return None;
                        }
                        jobs.lock().expect("ranking jobs").next()
                    });
                    if let Err(error) = self.worker(jobs, |matched, score| {
                        let mut top = heap.lock().expect("ranking winners");
                        self.offer(&mut top, matched, score)
                    }) {
                        cancel(error);
                    }
                });
            });
        };
        std::thread::scope(|scope| {
            // The admitted caller handles one share of the work.
            for _ in 1..depth {
                if let Err(error) = std::thread::Builder::new()
                    .name("shard-telemetry-ranking".into())
                    .spawn_scoped(scope, run)
                {
                    cancel(LokiApiError::internal(error.to_string()));
                    return;
                }
            }
            run();
        });
        status.into_inner().expect("ranking status")?;
        Ok(top)
    }

    fn offer(
        &self,
        top: &mut OrderedLogRows,
        matched: LogMatch,
        score: f64,
    ) -> Result<Option<RelevanceKey>, LokiApiError> {
        top.offer_ranked(matched, score, |matched| {
            if !self.post_filter {
                return crate::analytics::projected_log_row(
                    &self.request.tenant,
                    &matched.record,
                    &self.request.columns,
                )
                .map(Some);
            }
            let row = if self.deletes.is_empty() {
                analytics_row_from_match(&self.request.tenant, &matched)?
            } else {
                let (row, entry) = analytics_row_and_entry(&self.request.tenant, &matched)?;
                if self.deletes.matches(&entry) {
                    return Ok(None);
                }
                row
            };
            Ok(
                crate::analytics::row_matches_with_log(&row, self.request, Some(&matched.record))
                    .then_some(row),
            )
        })?;
        Ok(top.ranked_cutoff())
    }

    fn worker<'a>(
        &self,
        jobs: impl Iterator<Item = (LogScan, &'a LogQuery)>,
        mut offer: impl FnMut(LogMatch, f64) -> Result<Option<RelevanceKey>, LokiApiError>,
    ) -> Result<(), LokiApiError> {
        let cutoff = Cell::new(None::<RelevanceKey>);
        let mut scratch = Vec::new();
        let mut fallback = Vec::new();
        for (scan, query) in jobs {
            let partition = Reverse(query.topic_partition.partition_id.get());
            // A stale cutoff can admit extra work. The heap always checks
            // the current cutoff before projecting the row.
            let evaluate = |message: &str, timestamp: u64, offset: u64, buffer: &mut Vec<u32>| {
                let score = self.scorer.score_with_scratch(message, buffer);
                if let (Some(worst), Ok(timestamp_unix_nanos)) =
                    (cutoff.get(), i64::try_from(timestamp))
                    && (RelevanceKey {
                        score,
                        timestamp_unix_nanos,
                        offset,
                        partition,
                    }) <= worst
                {
                    return None;
                }
                Some(score)
            };
            let mut failure = None;
            let result = scan.visit_unordered(
                query,
                self.typed,
                self.fields,
                RankedCandidates {
                    window_limit: if self.post_filter {
                        usize::MAX
                    } else {
                        self.limit
                    },
                    score: &mut |message, timestamp, offset| {
                        evaluate(message, timestamp, offset, &mut scratch)
                    },
                },
                &mut |matched, score| {
                    // Direct rows and predicates that need fields arrive here
                    // without a score. Never rescore a decoded message.
                    let Some(score) = score.or_else(|| {
                        let record = &matched.record;
                        evaluate(
                            &record.message,
                            record.timestamp_unix_nanos,
                            record.record_ref.offset.get(),
                            &mut fallback,
                        )
                    }) else {
                        return Ok(());
                    };
                    let next = offer(matched, score).map_err(|error| {
                        failure = Some(error);
                        crate::TelemetryError::InvalidQuery("ranked scan stopped".into())
                    })?;
                    cutoff.set(next);
                    Ok(())
                },
            );
            if let Some(error) = failure {
                return Err(error);
            }
            result.map_err(|e| LokiApiError::internal(e.to_string()))?;
        }
        Ok(())
    }
}
