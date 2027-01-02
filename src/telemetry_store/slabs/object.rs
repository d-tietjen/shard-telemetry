//! Object-only submission. One partition for each signal on each physical owner.
//! The sender transfers the existing typed slot. A dedicated exporter owns
//! the transport and catalog so a stalled endpoint cannot occupy a producer.
use super::*;
use crate::{
    EmbeddedWriterOptions, EmbeddedWriterPlan, ObjectWriterStartupFailure,
    S3ObjectStorePublicationLimits, S3ObjectStoreTransportLimits, TelemetryError,
    TelemetryObjectTier, TelemetryResult, TelemetryRouter, TelemetrySignal, TierCheckpoint,
};
use std::sync::mpsc;

use crate::tier::object_writer::{
    Claim, History, Key, Recovery, Selected as SelectedRange, Source,
};

mod batch;
mod conversion;
mod identity;
mod lifecycle;
mod pack;
mod plan;
mod publish;
mod receipt;
mod schedule;
#[cfg(test)]
mod tests;

pub use batch::ObjectWriterBatch;
pub use lifecycle::{ObjectWriterCapacity, ObjectWriterShutdown};
use plan::Budget;
pub use plan::ObjectWriterConfig;
use receipt::{Filtered, Publication, Refusal, Stats};
pub use receipt::{
    ObjectDisposition, ObjectExportRefusals, ObjectLossStats, ObjectPartitionResult, ObjectReceipt,
    ObjectWriterStats,
};

const SIGNALS: [TelemetrySignal; 3] = [
    TelemetrySignal::Logs,
    TelemetrySignal::Traces,
    TelemetrySignal::Metrics,
];

fn signal_index(signal: TelemetrySignal) -> usize {
    SIGNALS
        .iter()
        .position(|&s| s == signal)
        .expect("writer signal")
}

type Tier = TelemetryObjectTier<SharedTelemetryObjectStore>;

fn startup_preflight(error: TelemetryError) -> LokiApiError {
    use ObjectWriterStartupFailure::{
        InvalidConfiguration, ReconcileOwnership, RetryablePreflight,
    };
    let failure = match &error {
        TelemetryError::InvalidConfig(_) | TelemetryError::InvalidConfiguration(_) => {
            InvalidConfiguration
        }
        TelemetryError::ObjectStore(_) | TelemetryError::ObjectStoreUnavailable(_) => {
            RetryablePreflight
        }
        // Corrupt or conflicting catalog state cannot establish a safe takeover.
        _ => ReconcileOwnership,
    };
    LokiApiError::object_writer_startup(error.to_string(), failure)
}

fn startup_reconcile(error: impl std::fmt::Display) -> LokiApiError {
    LokiApiError::object_writer_startup(
        error.to_string(),
        ObjectWriterStartupFailure::ReconcileOwnership,
    )
}

/// Experimental S3-only embedded writer. Producers never wait for network I/O.
/// Dropping the writer closes its lanes without waiting for publication.
/// Call [Self::shutdown] to observe when the accepted work has finished.
/// Process loss can discard any row without a selected catalog receipt.
pub struct ObjectWriter {
    plan: EmbeddedWriterPlan,
    pool: Arc<Submissions>,
    router: TelemetryRouter,
    lanes: Vec<mpsc::SyncSender<Command>>,
    stats: Arc<Stats>,
    flush: Mutex<()>,
    history: Mutex<History>,
    generation: u64,
    conversion: conversion::Pool,
    reservation: Arc<lifecycle::Reservation>,
}

enum Command {
    Slot(Job),
    Flush(mpsc::SyncSender<()>),
}

struct Job {
    claim: Option<Claim>,
    admitted: Instant,
    best_effort: bool,
    tenant: Arc<str>,
    owner: usize,
    pool: Arc<Submissions>,
    slot: Slab,
    remaining: [u64; SIGNALS.len()],
    results: mpsc::SyncSender<ObjectPartitionResult>,
    stats: Arc<Stats>,
}

fn partition(owner: usize, signal: TelemetrySignal) -> TopicPartition {
    TopicPartition::new(signal.topic_id(), LogicalPartitionId::new(owner as u32))
}

impl Job {
    fn preempt(&mut self, i: usize) {
        debug_assert!(self.best_effort);
        self.finish(i, Publication::Refused(Refusal::Preempted));
    }

    fn finish(&mut self, i: usize, outcome: Publication) {
        let rows = std::mem::take(&mut self.remaining[i]);
        if rows == 0 {
            return;
        }
        let report = ObjectPartitionResult {
            partition: partition(self.owner, SIGNALS[i]),
            rows,
            outcome: self.stats.finish(i, self.best_effort, rows, outcome),
        };
        // The receiver may have been dropped. It has one entry per touched
        // signal and owner, and is never part of the durability decision.
        let _ = self.results.try_send(report);
    }

    fn refuse(&mut self, reason: Refusal) {
        for i in 0..SIGNALS.len() {
            self.finish(i, Publication::Refused(reason));
        }
    }
}

impl Drop for Job {
    fn drop(&mut self) {
        // A worker failure must not turn an incomplete receipt into success.
        for i in 0..SIGNALS.len() {
            self.finish(i, Publication::Unknown);
        }
        if let Submissions::Local(owners) = &*self.pool {
            owners[self.owner].recycle(std::mem::take(&mut self.slot));
        }
    }
}

impl ObjectWriter {
    fn start(
        plan: EmbeddedWriterPlan,
        budget: Budget,
        store: SharedTelemetryObjectStore,
        resume: bool,
        reservation: Arc<lifecycle::Reservation>,
    ) -> Result<Self, LokiApiError> {
        let count = plan.owner_cpus.len();
        let partitions = NonZeroU16::new(count as u16).ok_or_else(|| {
            LokiApiError::object_writer_startup(
                "missing object writer owner",
                ObjectWriterStartupFailure::InvalidConfiguration,
            )
        })?;
        let pool = Arc::new(
            Submissions::local_with_guard(&plan, Some(reservation.clone())).map_err(|error| {
                LokiApiError::object_writer_startup(
                    error.to_string(),
                    ObjectWriterStartupFailure::RetryablePreflight,
                )
            })?,
        );
        let mut recovery = Recovery::new(partitions.get(), resume);
        let mut publishers = (0..count)
            .map(|owner| publish::Publisher::open(owner, budget, &store, &mut recovery))
            .collect::<TelemetryResult<Vec<_>>>()
            .map_err(startup_preflight)?;
        for publisher in &mut publishers {
            publisher
                .fence(recovery.generation)
                .map_err(startup_reconcile)?;
        }
        for publisher in &publishers {
            publisher.verify().map_err(startup_reconcile)?;
        }
        publishers[0].activate().map_err(startup_reconcile)?;
        let mut writer = Self {
            generation: recovery.generation,
            history: Mutex::new(recovery.history),
            router: TelemetryRouter::new(partitions),
            lanes: Vec::with_capacity(count),
            conversion: conversion::Pool::new(plan.slab_bytes * count),
            flush: Mutex::new(()),
            stats: Arc::new(Stats::default()),
            pool,
            plan,
            reservation,
        };
        for (owner, publisher) in publishers.into_iter().enumerate() {
            // At most one flush marker can be in each inbox. It has a
            // reserved position and cannot take a producer's last slot.
            let slots = writer.plan.slabs_per_owner;
            let (tx, rx) = mpsc::sync_channel(slots + 1);
            let pool = Arc::clone(&writer.pool);
            let worker = writer.reservation.worker();
            std::thread::Builder::new()
                .name(format!("shard-telemetry-object-{owner}"))
                .spawn(move || {
                    let _worker = worker;
                    let owner_pool = pool;
                    let Submissions::Local(owners) = &*owner_pool else {
                        unreachable!()
                    };
                    publisher.run(rx, &owners[owner].worker, slots);
                })
                .map_err(startup_reconcile)?;
            writer.lanes.push(tx);
        }
        Ok(writer)
    }

    /// Fencing generation installed on every signal and partition at open.
    pub fn generation(&self) -> u64 {
        self.generation
    }

    /// CPU ownership and byte limits, shared with the local writer planner.
    pub fn plan(&self) -> &EmbeddedWriterPlan {
        &self.plan
    }

    /// Read counters without opening a reader or contacting storage.
    pub fn stats(&self) -> ObjectWriterStats {
        self.stats.snapshot()
    }

    /// Explicit blocking barrier. Seal partial batches and wait for all
    /// earlier commands, including transport retries.
    /// Check the counters or individual receipts for publication failures.
    pub fn flush(&self) -> Result<ObjectWriterStats, LokiApiError> {
        let stopped = || LokiApiError::unavailable("object exporter stopped");
        let _guard = self.flush.lock().map_err(|_| stopped())?;
        let (tx, rx) = mpsc::sync_channel(self.lanes.len());
        for lane in &self.lanes {
            lane.send(Command::Flush(tx.clone()))
                .map_err(|_| stopped())?;
        }
        drop(tx);
        for _ in &self.lanes {
            rx.recv().map_err(|_| stopped())?;
        }
        Ok(self.stats())
    }

    /// Stop admission and return immediately. Closing the senders wakes the
    /// existing exporters to seal and drain all admitted work. Dropping the
    /// writer has the same effect without returning a completion handle.
    pub fn shutdown(self) -> ObjectWriterShutdown {
        self.reservation.observe(&self.stats)
    }
}
