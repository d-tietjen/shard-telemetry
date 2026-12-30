use super::*;

/// Row counters for one writer lifetime. A successful fill is still caller
/// owned until submission. A rejected fill invalidates and counts its prefix.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ObjectWriterStats {
    /// Admitted records still in memory, including uploads and retries.
    pub pending: u64,
    /// Records covered by an acknowledged catalog selection.
    pub confirmed: u64,
    /// Records refused before the writer attempted catalog selection.
    pub refused: u64,
    /// Records for which selection could not be resolved. Never blindly replay.
    pub unknown: u64,
    /// Selected packs, counting a shared pack once across all receipts.
    pub packs: u64,
}

#[derive(Default)]
pub(super) struct Stats(Mutex<ObjectWriterStats>);

impl Stats {
    pub fn snapshot(&self) -> ObjectWriterStats {
        *self.lock()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, ObjectWriterStats> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn refuse(&self, rows: u64) {
        let mut stats = self.lock();
        stats.refused = stats.refused.saturating_add(rows);
    }

    pub fn admit(&self, rows: u64) {
        let mut stats = self.lock();
        stats.pending += rows;
    }

    pub fn pack(&self) {
        let mut stats = self.lock();
        stats.packs = stats.packs.saturating_add(1);
    }

    pub fn finish(&self, report: &ObjectPartitionResult) {
        let mut stats = self.lock();
        stats.pending -= report.rows;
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
    /// No selection was attempted for these rows.
    Refused(&'static str),
    /// A publication may have reached storage. Stop using the affected partition.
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
