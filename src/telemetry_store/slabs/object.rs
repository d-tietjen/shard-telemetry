//! Object-only submission. One partition for each signal on each physical owner.
//! The sender transfers the existing typed slot. A dedicated exporter owns
//! the transport and catalog so a stalled endpoint cannot occupy a producer.
use super::*;
use crate::{
    EmbeddedWriterOptions, EmbeddedWriterPlan, S3ObjectStorePublicationLimits,
    S3ObjectStoreTransportLimits, TelemetryError, TelemetryObjectTier, TelemetryResult,
    TelemetryRouter, TelemetrySignal, TierCheckpoint,
};
use std::sync::mpsc;
use std::thread::JoinHandle;

use crate::tier::object_writer::{
    Claim, History, Key, Recovery, Selected as SelectedRange, Source,
};

mod batch;
mod conversion;
mod identity;
mod pack;
mod plan;
mod publish;
mod receipt;
#[cfg(test)]
mod tests;

pub use batch::ObjectWriterBatch;
use plan::Budget;
pub use plan::ObjectWriterConfig;
use receipt::Stats;
pub use receipt::{ObjectDisposition, ObjectPartitionResult, ObjectReceipt, ObjectWriterStats};

const SIGNALS: [TelemetrySignal; 3] = [
    TelemetrySignal::Logs,
    TelemetrySignal::Traces,
    TelemetrySignal::Metrics,
];
type Tier = TelemetryObjectTier<SharedTelemetryObjectStore>;

/// Experimental S3-only embedded writer. Producers never wait for network I/O.
/// Call [Self::shutdown] to finish admitted submissions before process exit.
/// Process loss can discard any row without a selected catalog receipt.
pub struct ObjectWriter {
    plan: EmbeddedWriterPlan,
    pool: Arc<Submissions>,
    router: TelemetryRouter,
    lanes: Vec<mpsc::SyncSender<Command>>,
    handles: Vec<JoinHandle<()>>,
    stats: Arc<Stats>,
    flush: Mutex<()>,
    history: Mutex<History>,
    generation: u64,
    conversion: conversion::Pool,
}

enum Command {
    Slot(Job),
    Flush(mpsc::SyncSender<()>),
}

struct Job {
    claim: Option<Claim>,
    admitted: Instant,
    tenant: Arc<str>,
    owner: usize,
    pool: Arc<Submissions>,
    slot: Slab,
    remaining: [u64; 3],
    results: mpsc::SyncSender<ObjectPartitionResult>,
    stats: Arc<Stats>,
}

fn partition(owner: usize, signal: TelemetrySignal) -> TopicPartition {
    TopicPartition::new(signal.topic_id(), LogicalPartitionId::new(owner as u32))
}

impl Job {
    fn finish(&mut self, i: usize, outcome: ObjectDisposition) {
        let rows = std::mem::take(&mut self.remaining[i]);
        if rows == 0 {
            return;
        }
        let report = ObjectPartitionResult {
            partition: partition(self.owner, SIGNALS[i]),
            rows,
            outcome,
        };
        self.stats.finish(&report);
        // The receiver may have been dropped. It has one entry per touched
        // signal and owner, and is never part of the durability decision.
        let _ = self.results.try_send(report);
    }

    fn refuse(&mut self, reason: &'static str) {
        for i in 0..SIGNALS.len() {
            self.finish(i, ObjectDisposition::Refused(reason));
        }
    }
}

impl Drop for Job {
    fn drop(&mut self) {
        // A worker failure must not turn an incomplete receipt into success.
        for i in 0..SIGNALS.len() {
            self.finish(i, ObjectDisposition::Unknown);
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
    ) -> Result<Self, LokiApiError> {
        let count = plan.owner_cpus.len();
        let partitions = NonZeroU16::new(count as u16)
            .ok_or_else(|| LokiApiError::configuration("missing object writer owner"))?;
        let pool = Arc::new(Submissions::local(&plan)?);
        let mut recovery = Recovery::new(partitions.get(), resume);
        let mut publishers = (0..count)
            .map(|owner| publish::Publisher::open(owner, budget, &store, &mut recovery))
            .collect::<TelemetryResult<Vec<_>>>()
            .map_err(invalid)?;
        for publisher in &mut publishers {
            publisher.fence(recovery.generation).map_err(invalid)?;
        }
        for publisher in &publishers {
            publisher.verify().map_err(invalid)?;
        }
        let mut writer = Self {
            generation: recovery.generation,
            history: Mutex::new(recovery.history),
            router: TelemetryRouter::new(partitions),
            lanes: Vec::with_capacity(count),
            handles: Vec::with_capacity(count),
            conversion: conversion::Pool::new(plan.slab_bytes * count),
            flush: Mutex::new(()),
            stats: Arc::new(Stats::default()),
            pool,
            plan,
        };
        for (owner, publisher) in publishers.into_iter().enumerate() {
            // At most one flush marker can be in each inbox. It has a
            // reserved position and cannot take a producer's last slot.
            let slots = writer.plan.slabs_per_owner;
            let (tx, rx) = mpsc::sync_channel(slots + 1);
            let pool = Arc::clone(&writer.pool);
            let handle = std::thread::Builder::new()
                .name(format!("shard-telemetry-object-{owner}"))
                .spawn(move || {
                    let Submissions::Local(owners) = &*pool else {
                        unreachable!()
                    };
                    publisher.run(rx, &owners[owner].worker, slots);
                })
                .map_err(|e| LokiApiError::configuration(e.to_string()))?;
            writer.lanes.push(tx);
            writer.handles.push(handle);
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

    /// Seal queued partial batches and wait for every earlier command.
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

    fn stop(&mut self) -> Result<ObjectWriterStats, LokiApiError> {
        self.lanes.clear();
        let mut failed = false;
        for worker in self.handles.drain(..) {
            failed |= worker.join().is_err();
        }
        if failed {
            return Err(LokiApiError::internal(
                "object exporter failed during shutdown",
            ));
        }
        Ok(self.stats())
    }

    /// Stop admission, flush every partial batch and wait for all exporters.
    /// This blocks through the configured transport retry window.
    pub fn shutdown(mut self) -> Result<ObjectWriterStats, LokiApiError> {
        self.stop()
    }
}

impl Drop for ObjectWriter {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}
