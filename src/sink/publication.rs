//! Publish sealed groups without lending mutable stripe state to an uploader.
//! A permit covers the complete trip, including queueing, retry and retirement.

use super::*;
use std::sync::{Condvar, PoisonError};

/// Occupancy across all shards sharing an embedded S3 writer. Payload counts
/// refer to existing resident bytes. Only the handles and scratch are additional.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PublicationStats {
    /// Number of threads doing staging and remote writes.
    pub workers: usize,
    /// Maximum number of queued, running and completed but unretired jobs.
    pub max_jobs: usize,
    /// Upper bound for resident bytes referenced by these jobs.
    pub max_payload_bytes: u64,
    /// Byte allowance for all jobs' handles and metric checkpoint data.
    pub max_handoff_bytes: usize,
    /// Number of jobs holding permits now.
    pub jobs: usize,
    /// Highest simultaneous number of admitted jobs.
    pub peak_jobs: usize,
    /// Resident bytes awaiting retirement.
    pub payload_bytes: u64,
    /// Maximum simultaneous resident bytes awaiting retirement.
    pub peak_payload_bytes: u64,
    /// Estimated bytes held by the publication handoffs.
    pub handoff_bytes: usize,
    /// Peak bytes reserved for handoffs.
    pub peak_handoff_bytes: usize,
    /// Admissions refused while the queue was full.
    pub backpressure: u64,
    /// Groups whose selected roots have been installed on their owner.
    pub published_groups: u64,
    /// Attempts returning errors, including failures after a partial commit.
    pub failures: u64,
}

#[derive(Debug)]
struct Admission {
    usage: Mutex<PublicationStats>,
    released: Condvar,
}

impl Admission {
    fn spare_scratch(&self) -> usize {
        self.usage
            .try_lock()
            .ok()
            .filter(|usage| usage.jobs <= usage.workers)
            .map_or(0, |usage| usage.max_handoff_bytes / usage.workers)
    }

    fn reserve(
        self: &Arc<Self>,
        bytes: u64,
        extra: usize,
        barrier: bool,
    ) -> TelemetryResult<Permit> {
        // Covers the fixed envelope, paths and channel bookkeeping. No frame
        // payloads are cloned. Signal handles and recovery are charged separately.
        let handoff = extra.saturating_add(8192);
        let mut usage = self.usage.lock().unwrap_or_else(PoisonError::into_inner);
        if bytes > usage.max_payload_bytes || handoff > usage.max_handoff_bytes {
            return Err(TelemetryError::ObjectStore(
                "publication exceeds the S3 handoff budget".into(),
            ));
        }
        while usage.jobs >= usage.max_jobs
            || bytes > usage.max_payload_bytes - usage.payload_bytes
            || handoff > usage.max_handoff_bytes - usage.handoff_bytes
        {
            if !barrier {
                usage.backpressure = usage.backpressure.saturating_add(1);
                return Err(TelemetryError::ObjectStoreUnavailable(
                    "S3 publisher at capacity".into(),
                ));
            }
            // Barriers are entered only after this stripe has retired *all*
            // outstanding jobs, so waiting cannot strand its own permits.
            usage = self
                .released
                .wait(usage)
                .unwrap_or_else(PoisonError::into_inner);
        }
        usage.jobs += 1;
        usage.payload_bytes += bytes;
        usage.handoff_bytes += handoff;
        usage.peak_jobs = usage.peak_jobs.max(usage.jobs);
        usage.peak_payload_bytes = usage.peak_payload_bytes.max(usage.payload_bytes);
        usage.peak_handoff_bytes = usage.peak_handoff_bytes.max(usage.handoff_bytes);
        Ok(Permit {
            admission: Arc::clone(self),
            bytes,
            handoff,
        })
    }
}

struct Permit {
    admission: Arc<Admission>,
    bytes: u64,
    handoff: usize,
}

impl Drop for Permit {
    fn drop(&mut self) {
        let mut usage = self
            .admission
            .usage
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        usage.jobs -= 1;
        usage.payload_bytes -= self.bytes;
        usage.handoff_bytes -= self.handoff;
        drop(usage);
        self.admission.released.notify_all();
    }
}

enum Publication {
    Logs(crate::stripe::LogPublication),
    Signal(SignalPublication),
}

impl Publication {
    fn run(&mut self, permit: &Permit) -> TelemetryResult<usize> {
        // Yield optional SSD work as soon as an export is waiting. The worker
        // reuses its staging allowance only after the upload has finished.
        let spare = || permit.admission.spare_scratch();
        match self {
            Self::Logs(logs) => logs.publish(spare),
            Self::Signal(signal) => signal.publish(spare),
        }
    }

    fn install(self, stripe: &mut TelemetryStripeState) {
        match self {
            Self::Logs(logs) => stripe.logs.install_publication(logs),
            Self::Signal(signal) => signal.install(stripe),
        }
    }
}

pub(super) struct Transfer {
    publication: Publication,
    permit: Permit,
    pub(super) partition: TopicPartition,
}

pub(super) type Finished = (Box<Transfer>, TelemetryResult<usize>);

impl Transfer {
    pub(super) fn install(
        stripe: &mut TelemetryStripeState,
        (job, result): Finished,
    ) -> TelemetryResult<usize> {
        job.publication.install(stripe);
        let mut usage = job
            .permit
            .admission
            .usage
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        match &result {
            Ok(groups) => {
                usage.published_groups = usage.published_groups.saturating_add(*groups as u64)
            }
            Err(_) => usage.failures = usage.failures.saturating_add(1),
        }
        drop(usage);
        result
    }
}

enum Destination {
    Owner(CompletionQueue),
    Barrier(SyncSender<Finished>),
}

type Request = (Box<Transfer>, Destination);

#[derive(Debug)]
pub(super) struct Publisher {
    admission: Arc<Admission>,
    scratch: usize,
    sender: Option<SyncSender<Request>>,
    workers: Vec<JoinHandle<()>>,
    // A detached durable dispatcher may outlive its public store. Keep the
    // directory locked through the last physical upload and owner shutdown.
    _lease: Option<Arc<crate::storage_format::DataDirectoryLease>>,
}

impl Publisher {
    pub(super) fn new(
        workers: usize,
        budget: usize,
        payload_limit: u64,
        lease: Option<Arc<crate::storage_format::DataDirectoryLease>>,
    ) -> TelemetryResult<Self> {
        if workers == 0 || workers > 16 || budget / workers < 1024 * 1024 || payload_limit == 0 {
            return Err(TelemetryError::InvalidConfig(
                "invalid background publication limits",
            ));
        }
        let max_jobs = 2 * workers;
        let (sender, receiver) = sync_channel::<Request>(max_jobs);
        let receiver = Arc::new(Mutex::new(receiver));
        let mut pool = Self {
            admission: Arc::new(Admission {
                usage: Mutex::new(PublicationStats {
                    workers,
                    max_jobs,
                    max_payload_bytes: payload_limit,
                    max_handoff_bytes: budget / 2,
                    ..Default::default()
                }),
                released: Condvar::new(),
            }),
            scratch: budget / 2 / workers,
            sender: Some(sender),
            workers: Vec::with_capacity(workers),
            _lease: lease,
        };
        for index in 0..workers {
            let work = Arc::clone(&receiver);
            pool.workers.push(
                thread::Builder::new()
                    .name(format!("shard-telemetry-publish-{index}"))
                    .spawn(move || {
                        loop {
                            // Never hold the dequeue lock while packing or writing.
                            let item = work.lock().unwrap_or_else(PoisonError::into_inner).recv();
                            let Ok((mut job, destination)) = item else {
                                break;
                            };
                            let result =
                                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                                    job.publication.run(&job.permit)
                                }))
                                .unwrap_or_else(|_| {
                                    Err(TelemetryError::ObjectStoreUnavailable(
                                        "publisher panicked".into(),
                                    ))
                                });
                            match destination {
                                Destination::Owner(queue) => queue.finish((job, result)),
                                Destination::Barrier(reply) => {
                                    let _ = reply.send((job, result));
                                }
                            }
                        }
                    })
                    .map_err(|error| {
                        TelemetryError::StorageIo(format!("start S3 publisher: {error}"))
                    })?,
            );
        }
        Ok(pool)
    }

    pub(super) fn stats(&self) -> PublicationStats {
        *self
            .admission
            .usage
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn prepare(
        &self,
        stripe: &mut TelemetryStripeState,
        partition: TopicPartition,
        checkpoint: Option<DurableSinkCheckpoint>,
        force: bool,
        barrier: bool,
    ) -> TelemetryResult<Option<Box<Transfer>>> {
        let (permit, publication) = if partition.topic_id == crate::LOGS_TOPIC_ID {
            let Some(plan) = stripe.logs.log_plan(partition, force)? else {
                return Ok(None);
            };
            let permit = self
                .admission
                .reserve(plan.bytes, plan.split_bytes, barrier)?;
            let job = stripe
                .logs
                .prepare_publication(partition, plan, self.scratch)?;
            (permit, Publication::Logs(job))
        } else {
            let checkpoint = checkpoint.ok_or(TelemetryError::InvalidConfig(
                "signal publication requires a checkpoint",
            ))?;
            let Some(plan) = signal_plan(stripe, partition, checkpoint, force)? else {
                return Ok(None);
            };
            let permit = self
                .admission
                .reserve(plan.bytes, plan.work_bytes(), barrier)?;
            (permit, Publication::Signal(plan.prepare(stripe)?))
        };
        Ok(Some(Box::new(Transfer {
            publication,
            permit,
            partition,
        })))
    }

    fn submit(
        &self,
        stripe: &mut TelemetryStripeState,
        job: Box<Transfer>,
        destination: Destination,
    ) -> TelemetryResult<()> {
        // Every queued job already owns a slot, including the one being sent.
        if let Err(error) = self
            .sender
            .as_ref()
            .expect("live publisher")
            .try_send((job, destination))
        {
            let (job, _) = match error {
                std::sync::mpsc::TrySendError::Disconnected(item)
                | std::sync::mpsc::TrySendError::Full(item) => item,
            };
            job.publication.install(stripe);
            return Err(TelemetryError::ObjectStoreUnavailable(
                "S3 publisher is unavailable".into(),
            ));
        }
        Ok(())
    }

    pub(super) fn schedule(
        &self,
        stripe: &mut TelemetryStripeState,
        partition: TopicPartition,
        checkpoint: Option<DurableSinkCheckpoint>,
        queue: &CompletionQueue,
    ) -> TelemetryResult<bool> {
        let Some(job) = self.prepare(stripe, partition, checkpoint, checkpoint.is_none(), false)?
        else {
            return Ok(false);
        };
        self.submit(stripe, job, Destination::Owner(queue.clone()))?;
        Ok(true)
    }

    pub(super) fn flush(
        &self,
        stripe: &mut TelemetryStripeState,
        partition: TopicPartition,
        checkpoint: Option<DurableSinkCheckpoint>,
    ) -> TelemetryResult<usize> {
        let Some(job) = self.prepare(stripe, partition, checkpoint, true, true)? else {
            return Ok(0);
        };
        let (sender, receiver) = sync_channel(1);
        self.submit(stripe, job, Destination::Barrier(sender))?;
        Transfer::install(
            stripe,
            receiver
                .recv()
                .map_err(|_| TelemetryError::ObjectStoreUnavailable("S3 flush abandoned".into()))?,
        )
    }
}

impl Drop for Publisher {
    fn drop(&mut self) {
        self.sender.take();
        for worker in self.workers.drain(..) {
            let _ = worker.join();
        }
    }
}
