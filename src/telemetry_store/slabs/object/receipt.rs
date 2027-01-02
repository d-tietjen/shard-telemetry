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

#[derive(Default)]
pub(super) struct Stats(Mutex<Counters>);

#[derive(Default)]
struct Counters {
    totals: ObjectWriterStats,
    admission: ObjectAdmissionStats,
}

impl ObjectWriter {
    /// Read admission pressure by class and cause. These counts are disjoint
    /// subsets of the `refused` total in [ObjectWriterStats].
    pub fn admission_stats(&self) -> ObjectAdmissionStats {
        self.stats.lock().admission
    }
}

impl Stats {
    pub fn snapshot(&self) -> ObjectWriterStats {
        self.lock().totals
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Counters> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn refuse(&self, rows: u64, filtered: u64, admission: Admission) {
        // An error returns no snapshot report. Include filtered points in
        // the total, but only the submitted rows faced admission pressure.
        let total = rows.saturating_add(filtered);
        let mut counters = self.lock();
        counters.totals.refused = counters.totals.refused.saturating_add(total);
        let stats = &mut counters.admission;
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

    pub fn finish(&self, report: &ObjectPartitionResult, preempted: bool) {
        let stats = &mut self.lock().totals;
        stats.pending -= report.rows;
        if preempted {
            stats.best_effort_preempted = stats.best_effort_preempted.saturating_add(report.rows);
        }
        let counter = match report.outcome {
            ObjectDisposition::Selected { .. } => &mut stats.confirmed,
            ObjectDisposition::Refused(_) => &mut stats.refused,
            ObjectDisposition::Unknown => &mut stats.unknown,
        };
        *counter = counter.saturating_add(report.rows);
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
