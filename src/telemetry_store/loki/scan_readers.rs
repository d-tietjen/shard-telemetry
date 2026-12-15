//! Concurrent projections over already leased partitions. One reader owns
//! one payload cursor, one decoder and one output batch until the consumer
//! returns it. The consumer alone advances the published partition order.

use super::*;
use crate::production::ReadAdmission;
use crate::stripe::LogScan;
use std::collections::VecDeque;
use std::sync::mpsc::{Receiver, SyncSender, sync_channel};
use std::thread;
use tokio::sync::{Semaphore, SemaphorePermit, watch};

pub(in crate::telemetry_store) struct ScanReaders {
    slots: Semaphore,
    bytes_per_slot: usize,
}

impl ScanReaders {
    pub(in crate::telemetry_store) fn new(
        owners: u32,
        threads: Option<usize>,
        limits: Option<crate::NativeQueryWorkLimits>,
    ) -> Option<Self> {
        let work = limits?;
        // The store reserves three fragments per physical owner independently
        // of cache and write reserves. A concurrent reader must also have room
        // for an append being reordered and an outstanding projected batch.
        let bytes_per_slot = work
            .max_encoded_block_bytes
            .saturating_add(work.max_control_object_bytes)
            .saturating_add(work.max_decoded_sidecar_bytes)
            .saturating_add(work.max_winner_bytes.saturating_mul(2));
        let fragment = work
            .max_encoded_block_bytes
            .min(work.max_control_object_bytes)
            .min(work.max_decoded_sidecar_bytes);
        let available = fragment.saturating_mul(3).saturating_mul(owners as usize);
        let slots = (available / bytes_per_slot.max(1))
            .min(threads.unwrap_or(4))
            .min(thread::available_parallelism().map_or(1, usize::from))
            .min(4);
        (slots > 1).then(|| Self {
            slots: Semaphore::new(slots),
            bytes_per_slot,
        })
    }

    pub(super) fn admit(&self, count: usize) -> Result<Option<SemaphorePermit<'_>>, LokiApiError> {
        let requested = ReadAdmission::current().map_or(count, |read| {
            count.min(read.reserved_bytes() / self.bytes_per_slot)
        });
        if requested < 2 {
            return Ok(None);
        }
        // This permit stays on the consuming thread until all reads, decoded
        // batches and cancelled workers have actually settled.
        let slots = requested.min(self.slots.available_permits()).max(1);
        self.slots
            .try_acquire_many(slots as u32)
            .map(Some)
            .map_err(|_| LokiApiError::too_many_requests("log scan capacity is in use"))
    }

    #[cfg(test)]
    pub(in crate::telemetry_store) fn available(&self) -> usize {
        self.slots.available_permits()
    }
}

type Rows = Vec<AnalyticsRow>;
type Consumer<'a> = dyn FnMut(&[AnalyticsRow]) -> Result<(), LokiApiError> + 'a;

/// The normal row charge covers three descriptors during growth. A buffer
/// reused after a narrow batch may have more spare slots than this, even
/// with just one large row in the next batch.
fn row_fits(rows: &Rows, charge: usize, remaining: usize) -> bool {
    let extra_slots = rows.capacity().saturating_sub(3 * (rows.len() + 1));
    charge <= remaining && extra_slots * size_of::<AnalyticsRow>() <= remaining - charge
}

fn reserve_row(
    rows: &mut Rows,
    charge: usize,
    max_bytes: usize,
    max_rows: usize,
) -> Result<(), LokiApiError> {
    if rows.is_empty() && !row_fits(rows, charge, max_bytes) {
        *rows = Vec::new();
    }
    if rows.len() == rows.capacity() {
        let more = rows.len().max(1).min(max_rows - rows.len());
        rows.try_reserve_exact(more)
            .map_err(|_| LokiApiError::too_many_requests("cannot reserve a log output batch"))?;
    }
    Ok(())
}

#[test]
fn dense_scan_reuses_output_only_within_the_next_batch_budget() {
    let mut rows = Rows::with_capacity(128);
    let allocation = rows.as_ptr();
    let slot = size_of::<AnalyticsRow>();
    let max_bytes = 384 * slot;
    reserve_row(&mut rows, 3 * slot, max_bytes, 128).expect("narrow");
    assert_eq!(rows.as_ptr(), allocation);
    assert!(!row_fits(&rows, max_bytes, max_bytes));
    reserve_row(&mut rows, max_bytes, max_bytes, 128).expect("wide");
    assert!(rows.capacity() <= 3);
    assert!(row_fits(&rows, max_bytes, max_bytes));
}

type Job = (TopicPartition, LogScan);
type Batch = Result<Option<Rows>, LokiApiError>;

struct Reader {
    owner: Option<ShardId>,
    work: SyncSender<Job>,
    ready: Receiver<Batch>,
    recycle: SyncSender<Rows>,
}

impl Reader {
    fn spawn<'scope, 'env: 'scope>(
        scope: &'scope thread::Scope<'scope, 'env>,
        stop: watch::Receiver<()>,
        request: &'scope AnalyticsScanRequest,
        typed: bool,
        fields: bool,
    ) -> Result<Self, LokiApiError> {
        let admission = ReadAdmission::current();
        let (work, jobs) = sync_channel::<Job>(0);
        let (output, ready) = sync_channel(0);
        let (recycle, buffers) = sync_channel(0);
        thread::Builder::new()
            .name("shard-telemetry-log-scan".into())
            .spawn_scoped(scope, move || {
                ReadAdmission::with_current(admission.as_ref(), || {
                    ReadAdmission::with_scan_stop(stop, || {
                        let mut batch = Output::new(usize::MAX, typed, fields);
                        for (partition, scan) in jobs {
                            let mut query = LogQuery::new(partition)
                                .with_field(TENANT_FIELD, request.tenant.as_ref());
                            query.start_timestamp_unix_nanos = request.start_timestamp_unix_nanos;
                            query.end_timestamp_unix_nanos = request.end_timestamp_unix_nanos;
                            let project = |matched: LogMatch| {
                                crate::analytics::projected_log_row(
                                    &request.tenant,
                                    &matched.record,
                                    &request.columns,
                                )
                                .map(Some)
                            };
                            let result = batch.visit(scan, &query, None, project, |rows| {
                                output
                                    .send(Ok(Some(std::mem::take(rows))))
                                    .map_err(|_| stopped())?;
                                *rows = buffers.recv().map_err(|_| stopped())?;
                                Ok(())
                            });
                            // A partition is completely drained before the coordinator
                            // assigns another one to this worker and its buffers.
                            let failed = result.is_err();
                            if output.send(result.map(|_| None)).is_err() || failed {
                                break;
                            }
                        }
                    });
                });
            })
            .map_err(|e| LokiApiError::internal(e.to_string()))?;
        Ok(Self {
            owner: None,
            work,
            ready,
            recycle,
        })
    }

    fn drain(&self, emit: &mut Consumer<'_>) -> Result<(), LokiApiError> {
        while let Some(mut rows) = self.ready.recv().map_err(|_| stopped())?? {
            emit(&rows)?;
            rows.clear();
            self.recycle.send(rows).map_err(|_| stopped())?;
        }
        Ok(())
    }
}

fn stopped() -> LokiApiError {
    LokiApiError::internal("log scan reader stopped")
}

pub(super) fn project(
    permit: SemaphorePermit<'_>,
    scans: Vec<(TopicPartition, LogScan)>,
    request: &AnalyticsScanRequest,
    typed: bool,
    fields: bool,
    emit: &mut Consumer<'_>,
) -> Result<(), LokiApiError> {
    let depth = permit.num_permits();
    thread::scope(|scope| {
        // Dropping the channels on error wakes blocked handoffs. Closing the
        // watch also interrupts pending S3 requests before the scope joins.
        let (_alive, stop) = watch::channel(());
        // The idle prefix holds reusable workers. Drain busy workers from
        // the front in partition order. Two resident pulls in this scan
        // must never compete for the same owner's one read slot.
        let mut readers = VecDeque::<Reader>::with_capacity(depth);
        let mut idle = 0;
        for job in scans {
            let owner = job.1.pull_owner();
            while (idle == 0 && readers.len() == depth)
                || (owner.is_some() && readers.iter().skip(idle).any(|r| r.owner == owner))
            {
                readers[idle].drain(emit)?;
                idle += 1;
            }
            let mut reader = if idle > 0 {
                idle -= 1;
                readers.pop_front().expect("idle reader")
            } else {
                Reader::spawn(scope, stop.clone(), request, typed, fields)?
            };
            reader.owner = owner;
            reader.work.send(job).map_err(|_| stopped())?;
            readers.push_back(reader);
        }
        for reader in readers.into_iter().skip(idle) {
            reader.drain(emit)?;
        }
        Ok(())
    })
}

#[test]
fn dense_scan_overlaps_independent_pulls_and_orders_same_owner_tails() {
    use crate::stripe::ScanRequest;
    use crate::{CompressionCohortId, DurableLog, LogStripe};

    let (started, wait) = sync_channel(1);
    let mut wait = Some(wait);
    let consumed = Arc::new(AtomicU64::new(0));
    let mut scans = Vec::new();
    for id in [0, 1, 4, 5, 6, 8] {
        let partition = TopicPartition::new(crate::LOGS_TOPIC_ID, LogicalPartitionId::new(id));
        let owner = ShardId::new(id % 4);
        let mut stripe = LogStripe::new(owner, StripeConfig::default()).expect("stripe");
        stripe
            .apply_durable(
                DurableLog::new(
                    owner,
                    partition,
                    LogicalOffset::new(0),
                    100,
                    "resident",
                    CompressionCohortId::new(0),
                )
                .with_field(TENANT_FIELD, "scan"),
            )
            .expect("direct record");
        let wait = wait.take();
        let started = started.clone();
        let consumed = Arc::clone(&consumed);
        let scan = LogScan::open(partition, owner, None, move |request| {
            if matches!(request, ScanRequest::Records(..)) {
                if let Some(wait) = &wait {
                    wait.recv_timeout(Duration::from_secs(5))
                        .expect("independent owner can start");
                } else if id == 1 {
                    started.send(()).expect("notify first owner");
                }
                if matches!(id, 4 | 5 | 8) {
                    assert_ne!(
                        consumed.load(Ordering::Acquire) & (1 << (id - 4)),
                        0,
                        "the earlier partition on this owner must be drained"
                    );
                }
            }
            stripe.scan_window(request)
        })
        .expect("snapshot");
        scans.push((partition, scan));
    }
    let slots = Semaphore::new(3);
    let mut ids = Vec::new();
    project(
        slots.try_acquire_many(3).expect("permit"),
        scans,
        &AnalyticsScanRequest::new("scan"),
        false,
        false,
        &mut |rows| {
            for row in rows {
                consumed.fetch_or(1 << row.partition, Ordering::Release);
                ids.push(row.partition);
            }
            Ok(())
        },
    )
    .expect("parallel projection");
    assert_eq!(ids, [0, 1, 4, 5, 6, 8]);
    assert_eq!(slots.available_permits(), 3);
}

/// The serial and concurrent paths use the same per-row accounting, output
/// bounds and error propagation. A worker returns the drained allocation to
/// the decoder before requesting another row.
pub(super) struct Output {
    rows: Rows,
    payload: Vec<u8>,
    remaining: usize,
    typed: bool,
    fields: bool,
}

impl Output {
    pub(super) fn new(remaining: usize, typed: bool, fields: bool) -> Self {
        Self {
            rows: Vec::new(),
            payload: Vec::new(),
            remaining,
            typed,
            fields,
        }
    }

    pub(super) fn visit(
        &mut self,
        scan: LogScan,
        query: &LogQuery,
        page: Option<&Page>,
        mut project: impl FnMut(LogMatch) -> Result<Option<AnalyticsRow>, LokiApiError>,
        mut send: impl FnMut(&mut Rows) -> Result<(), LokiApiError>,
    ) -> Result<bool, LokiApiError> {
        let (max_rows, max_bytes) = scan.batch_limits();
        let max_rows = max_rows.min(crate::analytics::DEFAULT_SCAN_BATCH_ROWS);
        let max_bytes = ReadAdmission::current()
            .map_or(max_bytes, |read| max_bytes.min(read.reserved_bytes() / 4));
        let mut batch_bytes = 0;
        let mut consume = |matched| {
            let Some(row) = project(matched)? else {
                return Ok(true);
            };
            let charge = ordered_rows::ordered_log_row_bytes(&row);
            if charge > max_bytes {
                return Err(LokiApiError::too_many_requests(
                    "log row exceeds the read allowance",
                ));
            }
            if !self.rows.is_empty() && !row_fits(&self.rows, charge, max_bytes - batch_bytes) {
                send(&mut self.rows)?;
                batch_bytes = 0;
            }
            reserve_row(&mut self.rows, charge, max_bytes, max_rows)?;
            batch_bytes += charge;
            self.rows.push(row);
            self.remaining -= 1;
            if self.rows.len() == max_rows || self.remaining == 0 {
                send(&mut self.rows)?;
                batch_bytes = 0;
            }
            Ok(self.remaining > 0)
        };
        let mut stopped = None;
        let mut receiver = |matched| {
            match consume(matched) {
                Ok(true) => Ok(()),
                outcome => {
                    // Preserve the consumer's status across the object visitor.
                    stopped = Some(outcome);
                    Err(crate::TelemetryError::InvalidQuery(
                        "scan consumer finished".into(),
                    ))
                }
            }
        };
        let result = if let Some(page) = page {
            page.visit(scan, query, self.typed, self.fields, &mut receiver)
        } else {
            scan.visit(
                query,
                self.typed,
                self.fields,
                &mut self.payload,
                &mut receiver,
            )
        };
        if let Some(outcome) = stopped {
            return outcome;
        }
        result.map_err(|error| LokiApiError::internal(error.to_string()))?;
        if !self.rows.is_empty() {
            send(&mut self.rows)?;
        }
        Ok(true)
    }
}
