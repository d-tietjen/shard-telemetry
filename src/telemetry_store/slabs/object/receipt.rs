use super::*;

/// Row counters for one writer lifetime. A successful fill is still caller
/// owned until submission. A rejected fill invalidates and counts its prefix.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ObjectWriterStats {
    /// Admitted records still in memory, including uploads and retries.
    pub pending: u64,
    /// Records covered by an acknowledged catalog selection.
    pub confirmed: u64,
    /// Records refused before selection or proven unselected by a fence.
    pub refused: u64,
    /// Records for which selection could not be resolved. Never blindly replay.
    pub unknown: u64,
    /// Selected packs, counting a shared pack once across all receipts.
    pub packs: u64,
    /// Queued best-effort rows refused at capacity before export to let
    /// priority work proceed. A subset of `refused`, separate from admission.
    pub best_effort_preempted: u64,
}

/// Rows rejected after queue admission for one signal and priority.
/// Each counter corresponds to one receipt reason.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ObjectExportRefusals {
    /// Queued best-effort rows displaced by priority work at capacity.
    pub preempted: u64,
    /// The exporter could not accept a queued job.
    pub unavailable: u64,
    /// A prior selection on this partition was still unresolved.
    pub previous_unresolved: u64,
    /// The partition could not assign the next offset or sequence.
    pub offset_exhausted: u64,
    /// The transport could not accept an owned payload.
    pub transport_unavailable: u64,
    /// A pack or index exceeded its allowance.
    pub pack_limit: u64,
    /// The seal contained invalid or conflicting records.
    pub invalid_batch: u64,
    /// The writer reached its limit on unsettled uploads.
    pub unsettled_limit: u64,
    /// Publication failed before catalog selection.
    pub publication_failed: u64,
    /// A fence proved this publication was never selected.
    pub fenced: u64,
}

// The typed outcome selects the counter and receipt text together. Keep
// failed deliveries distinct from uncertain selections, even without a reader.
#[derive(Clone, Copy)]
pub(super) enum Publication {
    Selected {
        group_sequence: u64,
        first_offset: u64,
    },
    Refused(Refusal),
    Unknown,
}

#[derive(Clone, Copy)]
pub(super) enum Refusal {
    Preempted,
    Unavailable,
    PreviousUnresolved,
    OffsetExhausted,
    TransportUnavailable,
    PackLimit,
    InvalidBatch,
    UnsettledLimit,
    PublicationFailed,
    Fenced,
}

impl ObjectExportRefusals {
    fn record(&mut self, reason: Refusal, rows: u64) -> &'static str {
        let (counter, message) = match reason {
            Refusal::Preempted => (
                &mut self.preempted,
                "best-effort partition preempted at capacity",
            ),
            Refusal::Unavailable => (&mut self.unavailable, "object exporter unavailable"),
            Refusal::PreviousUnresolved => (
                &mut self.previous_unresolved,
                "previous selection unresolved",
            ),
            Refusal::OffsetExhausted => (&mut self.offset_exhausted, "offset space exhausted"),
            Refusal::TransportUnavailable => (
                &mut self.transport_unavailable,
                "owned payload transport unavailable",
            ),
            Refusal::PackLimit => (&mut self.pack_limit, "pack or index exceeds its allowance"),
            Refusal::InvalidBatch => (&mut self.invalid_batch, "invalid signal batch"),
            Refusal::UnsettledLimit => (
                &mut self.unsettled_limit,
                "unsettled upload ownership limit reached",
            ),
            Refusal::PublicationFailed => (
                &mut self.publication_failed,
                "publication failed before selection",
            ),
            Refusal::Fenced => (&mut self.fenced, "catalog selection was fenced"),
        };
        *counter = counter.saturating_add(rows);
        message
    }
}

/// Disjoint lifetime losses for one signal. All fields except the two
/// `dropped_*` counters contribute to [ObjectWriterStats::refused].
/// Metric snapshots and logger groups always use priority admission.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ObjectLossStats {
    /// Pressure on this signal, including its share of any rejected prefix.
    pub admission: ObjectAdmissionStats,
    /// Invalid priority input, including tenant mismatches.
    pub priority_input: u64,
    /// Invalid best-effort input, including tenant mismatches.
    pub best_effort_input: u64,
    /// Other priority fill failures, such as an unavailable slot pool.
    pub priority_internal: u64,
    /// Other best-effort fill failures, such as an unavailable slot pool.
    pub best_effort_internal: u64,
    /// Priority rows refused after admission.
    pub priority_export: ObjectExportRefusals,
    /// Best-effort rows refused after admission, including preemption.
    pub best_effort_export: ObjectExportRefusals,
    /// Priority points filtered by the point cap on a failed snapshot.
    pub refused_point_limit: u64,
    /// Priority points filtered by the series cap on a failed snapshot.
    pub refused_series_limit: u64,
    /// Priority points reported as dropped at the point cap on successful ticks.
    pub dropped_point_limit: u64,
    /// Priority points reported as dropped at the series cap on successful ticks.
    pub dropped_series_limit: u64,
}

pub(super) struct Stats(Mutex<Counters>);

impl Default for Stats {
    fn default() -> Self {
        let stats = Self(Mutex::new(Counters::default()));
        // On macOS the first lock allocates native mutex storage. Initialize
        // it here so the first producer can record a refusal without allocating.
        drop(stats.lock());
        stats
    }
}

#[derive(Default)]
struct Counters {
    totals: ObjectWriterStats,
    admission: ObjectAdmissionStats,
    losses: [ObjectLossStats; SIGNALS.len()],
}

impl ObjectWriter {
    /// Read admission pressure by class and cause. These counts are disjoint
    /// subsets of the `refused` total in [ObjectWriterStats].
    pub fn admission_stats(&self) -> ObjectAdmissionStats {
        self.stats.lock().admission
    }

    /// Read lifetime refusals and snapshot drops for one signal. No receipt
    /// is needed, including for fills that failed before submission.
    pub fn loss_stats(&self, signal: TelemetrySignal) -> ObjectLossStats {
        self.stats.losses(signal)
    }
}

impl Stats {
    pub fn snapshot(&self) -> ObjectWriterStats {
        self.lock().totals
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Counters> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(super) fn losses(&self, signal: TelemetrySignal) -> ObjectLossStats {
        self.lock().losses[signal_index(signal)]
    }

    #[cfg(feature = "fast-telemetry")]
    pub(super) fn dropped(&self, filtered: Filtered) {
        if filtered.total() != 0 {
            let metrics = &mut self.lock().losses[signal_index(TelemetrySignal::Metrics)];
            metrics.dropped_point_limit =
                metrics.dropped_point_limit.saturating_add(filtered.points);
            metrics.dropped_series_limit =
                metrics.dropped_series_limit.saturating_add(filtered.series);
        }
    }

    pub(super) fn refuse(
        &self,
        rows: [u64; SIGNALS.len()],
        filtered: Filtered,
        admission: Admission,
        error: &LokiApiError,
    ) {
        // An error returns no snapshot report. Include filtered points in
        // the total, but only the submitted rows faced admission pressure.
        let mut counters = self.lock();
        let total = rows.into_iter().sum::<u64>();
        counters.totals.refused = counters
            .totals
            .refused
            .saturating_add(total)
            .saturating_add(filtered.total());
        let metrics = &mut counters.losses[signal_index(TelemetrySignal::Metrics)];
        metrics.refused_point_limit = metrics.refused_point_limit.saturating_add(filtered.points);
        metrics.refused_series_limit = metrics.refused_series_limit.saturating_add(filtered.series);
        Self::pressure(&mut counters.admission, admission, total);
        for (loss, count) in counters.losses.iter_mut().zip(rows) {
            if count == 0 {
                continue;
            }
            if admission.pressure.is_some() {
                Self::pressure(&mut loss.admission, admission, count);
            } else {
                let counter = match (admission.best_effort, error.is_bad_request()) {
                    (false, true) => &mut loss.priority_input,
                    (true, true) => &mut loss.best_effort_input,
                    (false, false) => &mut loss.priority_internal,
                    (true, false) => &mut loss.best_effort_internal,
                };
                *counter = counter.saturating_add(count);
            }
        }
    }

    fn pressure(stats: &mut ObjectAdmissionStats, admission: Admission, rows: u64) {
        let counter = match (admission.best_effort, admission.pressure) {
            (_, None) => return,
            (_, Some(Pressure::Reserved)) => &mut stats.best_effort_reserved,
            (true, Some(Pressure::Full)) => &mut stats.best_effort_full,
            (false, Some(Pressure::Full)) => &mut stats.priority_full,
            (true, Some(Pressure::Projection)) => &mut stats.best_effort_projection,
            (false, Some(Pressure::Projection)) => &mut stats.priority_projection,
            #[cfg(feature = "eden-logger")]
            (_, Some(Pressure::LoggerBatchLimit)) => &mut stats.priority_logger_batch_limit,
            #[cfg(feature = "eden-logger")]
            (_, Some(Pressure::LoggerHeapLimit)) => &mut stats.priority_logger_heap_limit,
            (true, Some(Pressure::Nesting)) => &mut stats.best_effort_nesting,
            (false, Some(Pressure::Nesting)) => &mut stats.priority_nesting,
            (true, Some(Pressure::SlotBytes)) => &mut stats.best_effort_slot_bytes,
            (false, Some(Pressure::SlotBytes)) => &mut stats.priority_slot_bytes,
            #[cfg(feature = "eden-logger")]
            (_, Some(Pressure::LoggerFormat)) => &mut stats.priority_format_limit,
        };
        *counter = counter.saturating_add(rows);
    }

    pub fn admit(&self, rows: u64) {
        let stats = &mut self.lock().totals;
        stats.pending += rows;
    }

    pub fn pack(&self) {
        let stats = &mut self.lock().totals;
        stats.packs = stats.packs.saturating_add(1);
    }

    pub(super) fn finish(
        &self,
        i: usize,
        best_effort: bool,
        rows: u64,
        outcome: Publication,
    ) -> ObjectDisposition {
        let mut counters = self.lock();
        counters.totals.pending -= rows;
        match outcome {
            Publication::Selected {
                group_sequence,
                first_offset,
            } => {
                counters.totals.confirmed = counters.totals.confirmed.saturating_add(rows);
                ObjectDisposition::Selected {
                    group_sequence,
                    first_offset,
                    next_offset: first_offset + rows,
                }
            }
            Publication::Refused(reason) => {
                counters.totals.refused = counters.totals.refused.saturating_add(rows);
                if matches!(reason, Refusal::Preempted) {
                    let total = &mut counters.totals.best_effort_preempted;
                    *total = total.saturating_add(rows);
                }
                let loss = &mut counters.losses[i];
                let export = if best_effort {
                    &mut loss.best_effort_export
                } else {
                    &mut loss.priority_export
                };
                ObjectDisposition::Refused(export.record(reason, rows))
            }
            Publication::Unknown => {
                counters.totals.unknown = counters.totals.unknown.saturating_add(rows);
                ObjectDisposition::Unknown
            }
        }
    }
}

#[derive(Clone, Copy, Default)]
pub(super) struct Filtered {
    points: u64,
    series: u64,
}

impl Filtered {
    #[cfg(feature = "fast-telemetry")]
    pub(super) fn snapshot(report: &crate::FastTelemetryExportReport) -> Self {
        Self {
            points: (report.dropped_points - report.dropped_cardinality_points) as u64,
            series: report.dropped_cardinality_points as u64,
        }
    }

    fn total(self) -> u64 {
        self.points.saturating_add(self.series)
    }
}

/// Terminal outcome of one partition in a submission.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ObjectDisposition {
    /// The immutable payload, index and exact range are covered by CURRENT.
    Selected {
        /// Sequence relative to this partition.
        group_sequence: u64,
        /// First logical offset of this submission in the group.
        first_offset: u64,
        /// Exclusive end offset of this submission in the group.
        next_offset: u64,
    },
    /// These rows were never selected, including a compare that lost to a fence.
    Refused(&'static str),
    /// Selection was uncertain at delivery. Never replay these rows automatically.
    Unknown,
}

/// Result for the subset routed to one partition. Partitions commit independently.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ObjectPartitionResult {
    /// Signal and logical partition used for the archive.
    pub partition: TopicPartition,
    /// Number of submitted rows for this partition.
    pub rows: u64,
    /// Durable selection or a separately reported failure.
    pub outcome: ObjectDisposition,
}

/// Caller-owned handle for an admitted, volatile submission. Dropping the
/// handle leaves publication running. Waiting never polls S3.
#[must_use = "queue admission is volatile. Check the partition results for durability"]
pub struct ObjectReceipt {
    pub(super) rx: mpsc::Receiver<ObjectPartitionResult>,
    pub(super) rows: u64,
}

impl ObjectReceipt {
    /// Number of rows pending when this submission was queued.
    pub fn rows(&self) -> u64 {
        self.rows
    }

    /// Poll one available result. An empty queue is not a confirmation.
    pub fn try_next(&self) -> Result<ObjectPartitionResult, mpsc::TryRecvError> {
        self.rx.try_recv()
    }

    /// Consume the remaining outcomes, blocking until the last owner finishes.
    /// A nonblocking caller can instead use [Self::try_next] until disconnection.
    pub fn wait(self) -> Vec<ObjectPartitionResult> {
        self.rx.into_iter().collect()
    }
}
