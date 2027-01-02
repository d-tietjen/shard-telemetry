//! Bounded submission for an explicitly placed embedded writer.
//!
//! The producer owns one lease per touched owner. Dispatch borrows the lease
//! exclusively until that owner's operation returns. No task can outlive a
//! borrowed logger batch, a caller's ingestion guard or a store shutdown.
use super::*;
use crate::{
    DurableMetricPoint, NativeTelemetryAppendAck, OtlpLogEvent, OtlpSpanEvent, SeriesFingerprint,
};

mod buffer;
mod encode;
pub(crate) mod object;
use buffer::{Rows, Slab};
use encode::Encoded;

#[cfg(test)]
mod tests;

// A slot includes the pool entry, the typed vector headers and the backing
// allocations. Even a configuration with millions of tiny slots must fit.
pub(crate) const MIN_WRITER_SLOT_BYTES: usize = 1024;

pub(super) enum Submissions {
    Shared(ThreadPool),
    Local(Box<[Owner]>),
}

pub(super) struct Owner {
    worker: ThreadPool,
    free: Mutex<Vec<Slab>>,
    bytes: usize,
}

impl Submissions {
    pub(super) fn local(plan: &crate::EmbeddedWriterPlan) -> Result<Self, LokiApiError> {
        Self::local_with_guard(plan, None)
    }

    fn local_with_guard(
        plan: &crate::EmbeddedWriterPlan,
        lifetime: Option<Arc<dyn Send + Sync>>,
    ) -> Result<Self, LokiApiError> {
        let mut lanes = Vec::with_capacity(plan.owner_cpus.len());
        for index in 0..plan.owner_cpus.len() {
            // One registry per CPU. Work stealing across owners would break
            // both first-touch locality and progress behind a paused shard.
            let mut builder = ThreadPoolBuilder::new()
                .num_threads(1)
                .thread_name(move |_| format!("shard-telemetry-append-{index}"));
            if let Some(guard) = lifetime.clone() {
                // A Rayon pool may outlive its handle. Keep the reservation
                // in its registry until the owner thread actually exits.
                builder = builder.exit_handler(move |_| {
                    let _keep_alive = &guard;
                });
            }
            let worker = builder
                .build()
                .map_err(|e| LokiApiError::configuration(e.to_string()))?;
            let free = worker.install(|| {
                plan.bind(index).map_err(LokiApiError::configuration)?;
                let mut slots = Vec::new();
                slots
                    .try_reserve_exact(plan.slabs_per_owner)
                    .map_err(|_| LokiApiError::configuration("cannot reserve writer slots"))?;
                slots.resize_with(plan.slabs_per_owner, Slab::default);
                Ok::<_, LokiApiError>(Mutex::new(slots))
            })?;
            lanes.push(Owner {
                worker,
                free,
                bytes: plan.slab_bytes,
            });
        }
        Ok(Self::Local(lanes.into_boxed_slice()))
    }

    pub(super) fn current_num_threads(&self) -> usize {
        match self {
            Self::Shared(pool) => pool.current_num_threads(),
            Self::Local(owners) => owners.len(),
        }
    }

    // The standalone, wire-protocol and attached-store paths keep their
    // existing pool. Non-routed internal work still needs a bounded executor.
    pub(super) fn install<F: FnOnce() -> R + Send, R: Send>(&self, f: F) -> R {
        match self {
            Self::Shared(pool) => pool.install(f),
            Self::Local(owners) => owners[0].worker.install(f),
        }
    }

    #[cfg(feature = "eden-logger")]
    pub(super) fn on_partition<R: Send>(
        &self,
        topic: TopicPartition,
        f: impl FnOnce() -> R + Send,
    ) -> R {
        match self {
            Self::Shared(_) => f(),
            Self::Local(owners) => owners[topic.partition_id.get() as usize % owners.len()]
                .worker
                .install(f),
        }
    }

    pub(super) fn batch(&self) -> Option<Batch<'_>> {
        match self {
            Self::Shared(_) => None,
            Self::Local(owners) => Some(Batch {
                owners,
                admission: Admission::default(),
                positions: [u8::MAX; MAX_APPEND_SUBMISSION_THREADS],
                first: None,
                rest: Vec::new(),
            }),
        }
    }
}

struct Lease<'a> {
    owner: Option<&'a Owner>,
    slab: Slab,
    outcome: Result<(), WorkerError>,
}

// Keep the cause on the same lease as the failed operation. Different
// owners can fail independently, but only the returned failure counts for
// the rejected fill. A bad-request status alone cannot distinguish them.
#[derive(Debug)]
enum WorkerError {
    SlotBytes(LokiApiError),
    #[cfg(feature = "eden-logger")]
    LoggerFormat,
    Other(LokiApiError),
}

impl From<LokiApiError> for WorkerError {
    fn from(error: LokiApiError) -> Self {
        Self::Other(error)
    }
}

#[cfg(feature = "eden-logger")]
impl From<crate::encoding_work::EncodeError> for WorkerError {
    fn from(error: crate::encoding_work::EncodeError) -> Self {
        use crate::encoding_work::EncodeError;
        match error {
            EncodeError::Capacity => Self::SlotBytes(LokiApiError::bad_request(
                "logger group exceeds available encoding space",
            )),
            EncodeError::FormatLimit => Self::LoggerFormat,
            EncodeError::Other(error) => Self::Other(invalid(error)),
        }
    }
}

impl Drop for Lease<'_> {
    fn drop(&mut self) {
        if let Some(owner) = self.owner {
            owner.recycle(std::mem::take(&mut self.slab));
        }
    }
}

impl Owner {
    fn recycle(&self, mut slab: Slab) {
        // Keep typed vector capacities on their originating owner. Reset first
        // so releasing the previous events cannot hold up a checkout.
        slab.reset();
        if let Ok(mut free) = self.free.lock() {
            free.push(slab);
        }
    }
}

impl DurableTelemetryStore {
    pub(crate) fn writer_batch(&self) -> Result<(crate::TelemetryRouter, Batch<'_>), LokiApiError> {
        let batch = self.append_submission_pool.batch().ok_or_else(|| {
            LokiApiError::configuration("direct fills require an embedded writer plan")
        })?;
        Ok((self.telemetry_router, batch))
    }
}

#[derive(Clone, Copy)]
enum Pressure {
    Reserved,
    Full,
    Projection,
    #[cfg(feature = "eden-logger")]
    LoggerBatchLimit,
    #[cfg(feature = "eden-logger")]
    LoggerHeapLimit,
    SlotBytes,
    Nesting,
    #[cfg(feature = "eden-logger")]
    LoggerFormat,
}

#[derive(Clone, Copy, Default)]
struct Admission {
    best_effort: bool,
    pressure: Option<Pressure>,
}

pub(crate) struct Batch<'a> {
    owners: &'a [Owner],
    admission: Admission,
    positions: [u8; MAX_APPEND_SUBMISSION_THREADS],
    first: Option<Lease<'a>>,
    rest: Vec<Lease<'a>>,
}

impl Batch<'_> {
    // A one-owner batch needs no heap-allocated routing or dispatch table.
    // For a mixed batch only touched owners get a lease.
    fn checkout(&mut self, topic: TopicPartition) -> Result<&mut Slab, LokiApiError> {
        let index = topic.partition_id.get() as usize % self.owners.len();
        let position = &mut self.positions[index];
        if *position == u8::MAX {
            let owner = &self.owners[index];
            let mut slab = {
                let mut free = owner
                    .free
                    .lock()
                    .map_err(|_| LokiApiError::internal("writer slot pool poisoned"))?;
                // Check and take under the same lock. Only best-effort object
                // fills leave the final slot free on each touched owner.
                if self.admission.best_effort && free.len() == 1 {
                    self.admission.pressure = Some(Pressure::Reserved);
                    return Err(LokiApiError::unavailable(
                        "last writer slot reserved for higher priority",
                    ));
                }
                // Keep a warm typed vector on the common alternating-signal path.
                let first = free.len().saturating_sub(3);
                let same = free[first..]
                    .iter()
                    .rposition(|s| s.same_signal(topic))
                    .or_else(|| free[first..].iter().rposition(Slab::unused));
                match same {
                    Some(i) => free.swap_remove(i + first),
                    None => free.pop().ok_or_else(|| {
                        self.admission.pressure = Some(Pressure::Full);
                        LokiApiError::unavailable("writer owner has no free slots")
                    })?,
                }
            };
            slab.begin(owner.bytes);
            let lease = Lease {
                owner: Some(owner),
                slab,
                outcome: Ok(()),
            };
            if self.first.is_none() {
                self.first = Some(lease);
                *position = 0;
            } else {
                // Reserve one routing handle per additional charged owner.
                self.rest.try_reserve_exact(1).map_err(|_| full())?;
                self.rest.push(lease);
                *position = self.rest.len() as u8;
            }
        }
        Ok(if *position == 0 {
            &mut self.first.as_mut().expect("active lease").slab
        } else {
            &mut self.rest[*position as usize - 1].slab
        })
    }

    fn leases(&self) -> impl Iterator<Item = &Lease<'_>> + Clone {
        self.first.iter().chain(&self.rest)
    }

    pub(crate) fn logs(
        &mut self,
        router: crate::TelemetryRouter,
        events: impl IntoIterator<Item = OtlpLogEvent>,
        tenant: &str,
    ) -> Result<(), LokiApiError> {
        self.logs_with_scratch(router, events, tenant, usize::MAX)
    }

    fn logs_with_scratch(
        &mut self,
        router: crate::TelemetryRouter,
        events: impl IntoIterator<Item = OtlpLogEvent>,
        tenant: &str,
        scratch: usize,
    ) -> Result<(), LokiApiError> {
        for event in events {
            let heap = encode::log_heap(&event, tenant);
            if heap.saturating_add(size_of::<OtlpLogEvent>()) > self.owners[0].bytes {
                self.admission.pressure = Some(Pressure::SlotBytes);
                return Err(full());
            }
            let partition = match event.trace_id {
                Some(id) => router.log(tenant, Some(id), &[]),
                None if router.logical_partition_count(crate::TelemetrySignal::Logs) == 1 => {
                    router.log(tenant, None, &[])
                }
                None => {
                    let resource = event.resource.try_id(scratch).ok_or_else(|| {
                        self.admission.pressure = Some(Pressure::Projection);
                        LokiApiError::bad_request("resource sort keys exceed routing space")
                    })?;
                    router.log(tenant, None, &resource.get().to_le_bytes())
                }
            };
            self.checkout(partition)?
                .log(partition, event, heap)
                .inspect_err(|_| self.admission.pressure = Some(Pressure::SlotBytes))?;
        }
        Ok(())
    }

    pub(crate) fn spans(
        &mut self,
        router: crate::TelemetryRouter,
        events: impl IntoIterator<Item = OtlpSpanEvent>,
    ) -> Result<(), LokiApiError> {
        for event in events {
            let partition = router.trace(event.tenant(), event.trace_id());
            self.checkout(partition)?
                .span(partition, event)
                .inspect_err(|_| self.admission.pressure = Some(Pressure::SlotBytes))?;
        }
        Ok(())
    }

    pub(crate) fn point(
        &mut self,
        router: crate::TelemetryRouter,
        point: DurableMetricPoint,
        fingerprint: Option<SeriesFingerprint>,
    ) -> Result<(), LokiApiError> {
        let size = point.estimated_head_bytes();
        if size > self.owners[0].bytes {
            self.admission.pressure = Some(Pressure::SlotBytes);
            return Err(full());
        }
        let event = crate::OtlpMetricEvent::from_snapshot(point, fingerprint).map_err(invalid)?;
        let partition = router.metric(event.tenant(), event.series_fingerprint());
        self.checkout(partition)?
            .point(
                partition,
                event,
                size.saturating_sub(size_of::<DurableMetricPoint>()),
            )
            .inspect_err(|_| self.admission.pressure = Some(Pressure::SlotBytes))
    }

    fn run(
        &mut self,
        f: impl Fn(&mut Slab) -> Result<(), WorkerError> + Sync,
    ) -> Result<(), LokiApiError> {
        // Each in-place scope submits to its own registry and keeps entering
        // the others on the calling thread. No worker waits for a sibling.
        fn dispatch<'a>(
            lease: &mut Lease<'a>,
            rest: &mut [Lease<'a>],
            f: &(impl Fn(&mut Slab) -> Result<(), WorkerError> + Sync),
        ) {
            let worker = &lease.owner.expect("attached during dispatch").worker;
            let mut work = || {
                lease.outcome = f(&mut lease.slab);
            };
            if let Some((next, remaining)) = rest.split_first_mut() {
                worker.in_place_scope(|scope| {
                    scope.spawn(move |_| work());
                    dispatch(next, remaining, f);
                });
            } else {
                worker.install(work);
            }
        }
        if let Some(first) = &mut self.first {
            dispatch(first, &mut self.rest, &f);
        }
        for lane in self.first.iter_mut().chain(&mut self.rest) {
            match std::mem::replace(&mut lane.outcome, Ok(())) {
                Ok(()) => {}
                Err(WorkerError::SlotBytes(error)) => {
                    self.admission.pressure = Some(Pressure::SlotBytes);
                    return Err(error);
                }
                #[cfg(feature = "eden-logger")]
                Err(WorkerError::LoggerFormat) => {
                    self.admission.pressure = Some(Pressure::LoggerFormat);
                    return Err(LokiApiError::bad_request(
                        "logger group exceeds a fixed encoding format limit",
                    ));
                }
                Err(WorkerError::Other(error)) => return Err(error),
            }
        }
        Ok(())
    }

    #[cfg(feature = "eden-logger")]
    pub(super) fn logger(
        &mut self,
        store: &DurableTelemetryStore,
        config: &crate::EdenLoggerConfig,
        id: u128,
        input: crate::EdenLogGroup<'_>,
    ) -> Result<Vec<eden_logger::Frame>, LokiApiError> {
        let mut config = config.clone();
        // The borrowed projection is built under the logger's conversion
        // allowance, additionally capped by the maximum possible slot total.
        config.max_batch_bytes = config
            .max_batch_bytes
            .min(self.owners.len() * self.owners[0].bytes);
        crate::eden_logger::with_rows(
            store.telemetry_router,
            &config,
            id,
            input,
            |cohort, routed| {
                for (&topic, projection) in &routed {
                    self.checkout(topic)?.borrowed(
                        topic,
                        projection.rows.len(),
                        projection.retained(),
                    )?;
                }
                self.run(|slot| {
                    slot.encode(true, |topic, rows, limit| {
                        let Rows::Borrowed(count) = rows else {
                            unreachable!()
                        };
                        let view = &routed[&topic].rows;
                        Encoded::build(
                            crate::TelemetrySignal::Logs,
                            &config.tenant,
                            *count,
                            &[],
                            |out| {
                                crate::ingest_pack::append_single_cohort_ingest_pack(
                                    out, view, cohort, limit,
                                )
                            },
                        )
                    })
                })?;
                self.validate(store)?;
                let mut frames: Vec<_> = self
                    .first
                    .iter_mut()
                    .chain(&mut self.rest)
                    .flat_map(|lane| lane.slab.take_frames())
                    .map(|(topic, frame)| eden_logger::Frame {
                        topic,
                        count: frame.count,
                        payload: frame.payload,
                        context: frame.context,
                    })
                    .collect();
                // The batch retry identity covers all partitions in logical order,
                // even when multiple logical partitions share a physical worker.
                frames.sort_unstable_by_key(|frame| frame.topic);
                Ok(frames)
            },
        )
    }

    fn validate(&self, store: &DurableTelemetryStore) -> Result<(), LokiApiError> {
        let frames = self.leases().flat_map(|lane| lane.slab.frames());
        store.check_append_encoded_sizes(frames.clone().map(|(_, frame)| frame.payload.len()))?;
        if store.append_gate.is_some() {
            for (topic, frame) in frames {
                store.check_append_partition_encoded(
                    topic,
                    frame.count,
                    &frame.payload,
                    frame.context.as_deref(),
                    true,
                )?;
            }
        }
        Ok(())
    }

    pub(super) fn native(
        mut self,
        store: &DurableTelemetryStore,
        batch: &crate::NativeTelemetryBatch,
        wait: bool,
        settings: crate::InsertSettings,
    ) -> Result<NativeTelemetryAppendAck, LokiApiError> {
        for (index, partition) in batch.partitions.iter().enumerate() {
            let topic = partition.topic_partition;
            let bytes = partition
                .envelope
                .encoded_len()
                .map_err(invalid)?
                .saturating_add(partition.transient_context.as_ref().map_or(0, |b| b.len()));
            self.checkout(topic)?.borrowed(topic, index, bytes)?;
        }
        self.run(|slot| {
            slot.encode(false, |_, rows, _| {
                let Rows::Borrowed(index) = rows else {
                    unreachable!()
                };
                Encoded::native(&batch.partitions[*index])
            })
        })?;
        let mut ack = self.commit(store, wait, settings)?;
        // Wire batches require the caller's order and unique topics.
        ack.partitions.sort_by_cached_key(|a| {
            batch
                .partitions
                .iter()
                .position(|p| p.topic_partition == a.topic_partition)
                .expect("routed partition")
        });
        Ok(ack)
    }

    pub(crate) fn submit(
        mut self,
        store: &DurableTelemetryStore,
        tenant: &str,
        wait: bool,
        settings: crate::InsertSettings,
    ) -> Result<NativeTelemetryAppendAck, LokiApiError> {
        // Validate every partition before any worker enters the WAL. After
        // that point failures have the same per-partition semantics as before.
        self.run(|slot| {
            slot.encode(false, |topic, rows, limit| {
                rows.encode(topic, tenant, limit)
            })
        })?;
        self.commit(store, wait, settings)
    }

    fn commit(
        &mut self,
        store: &DurableTelemetryStore,
        wait: bool,
        settings: crate::InsertSettings,
    ) -> Result<NativeTelemetryAppendAck, LokiApiError> {
        self.validate(store)?;
        self.run(|slot| {
            slot.commit(store, wait, settings)
                .map_err(WorkerError::Other)
        })?;
        let mut partitions: Vec<_> = self.leases().flat_map(|lane| lane.slab.acks()).collect();
        partitions.sort_by_key(|ack| ack.topic_partition);
        Ok(NativeTelemetryAppendAck { partitions })
    }
}

#[cfg(feature = "fast-telemetry")]
impl DurableTelemetryStore {
    pub(crate) fn append_writer_snapshot(
        &self,
        points: impl Iterator<Item = (DurableMetricPoint, SeriesFingerprint)>,
        wait: bool,
    ) -> Result<usize, LokiApiError> {
        let mut batch = self
            .append_submission_pool
            .batch()
            .ok_or_else(|| LokiApiError::configuration("missing writer owner pool"))?;
        for (point, series) in points {
            batch.point(self.telemetry_router, point, Some(series))?;
        }
        Ok(batch
            .submit(self, "", wait, crate::InsertSettings::default())?
            .partitions
            .len())
    }
}

#[cfg(feature = "eden-logger")]
impl DurableTelemetryStore {
    pub(crate) fn start_logger_on<R: Send>(
        &self,
        index: usize,
        f: impl FnOnce() -> R + Send,
    ) -> Result<R, LokiApiError> {
        let Submissions::Local(owners) = &self.append_submission_pool else {
            return Err(LokiApiError::configuration(
                "logger owners require a placed writer",
            ));
        };
        owners
            .get(index)
            .map(|owner| owner.worker.install(f))
            .ok_or_else(|| LokiApiError::configuration("unknown logger owner"))
    }
}

fn invalid(error: crate::TelemetryError) -> LokiApiError {
    LokiApiError::bad_request(error.to_string())
}

fn full() -> LokiApiError {
    LokiApiError::bad_request("typed batch exceeds the writer slot byte limit")
}
