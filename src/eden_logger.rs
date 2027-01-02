//! Bounded direct ingestion from Eden Logger into the embedded runtime.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;

use ::eden_logger::declared::{
    Batch, Context, Error, Limits, Outcome, Record, Registered, Sink, Source, Template, Value,
};
use ::eden_logger::{EdenLog, LogAudience, LogLevel, RequestFields};

use crate::{EmbeddedTelemetryRuntime, LokiApiError, NativeTelemetryAppendAck};

mod encoding;
mod model;
#[cfg(test)]
mod tests;

pub(crate) use encoding::{RoutedLogs, prepare, with_bounded_rows, with_rows};
pub(crate) use model::recover;
pub use model::{EdenLogParameter, EdenLogRecord, EdenLogTemplate, EdenLogValue};

pub(crate) const BATCH_FIELD: &str = "eden.logger.batch";
const ORDINAL: &str = "eden.logger.ordinal";
const AUDIENCE: &str = "eden.logger.audience";
const TRACE: &str = "eden.logger.trace";
const SPAN: &str = "eden.logger.span";

/// Original severity of an imported event. This does not participate in
/// logger filtering. An empty label or the number zero is an explicit value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EdenLogSeverity<'a> {
    /// OTLP severity number, from 0 (unspecified) through 24.
    pub number: i32,
    /// Exact source spelling, including case.
    pub text: &'a str,
}

/// One entry per staged record, in the order returned by [`Batch::records`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EdenLogOrigin<'a> {
    /// Zero-based index into this group's resource and scope table.
    pub source: u32,
    /// Omit to use the record's usual logger severity.
    pub severity: Option<EdenLogSeverity<'a>>,
}

/// Borrow an existing logger batch for one exporter operation. The producer
/// owns the records, dictionary and row references until settlement, so a retry
/// can reuse the exact input. No source table is copied on the recording path.
#[derive(Debug, Clone, Copy)]
pub struct EdenLogGroup<'a> {
    batch: &'a Batch,
    sources: &'a [Source<'a>],
    origins: &'a [EdenLogOrigin<'a>],
}

impl<'a> EdenLogGroup<'a> {
    /// Pair a nonempty batch staged with `Source::default()` with a source
    /// table. Add an origin only for [`Outcome::Staged`]. An origin applies
    /// equally to ordinary and declared rows. Reject competing source data,
    /// missing references and unsupported severities before any append.
    pub fn new(
        batch: &'a Batch,
        sources: &'a [Source<'a>],
        origins: &'a [EdenLogOrigin<'a>],
    ) -> Result<Self, Error> {
        if origins.is_empty()
            || origins.len() != batch.records().len()
            || origins.len() > u32::MAX as usize
            || batch.resource().len() != 0
            || batch.scope().len() != 0
            || !batch.resource_schema_url().is_empty()
            || !batch.scope_name().is_empty()
            || !batch.scope_version().is_empty()
            || !batch.scope_schema_url().is_empty()
            || origins.iter().any(|row| {
                row.source as usize >= sources.len()
                    || row.severity.is_some_and(|s| !(0..=24).contains(&s.number))
            })
        {
            return Err(Error::InvalidArguments);
        }
        Ok(Self {
            batch,
            sources,
            origins,
        })
    }

    pub(crate) fn record_count(self) -> usize {
        self.batch.records().len()
    }

    // Separate invalid input from conversion pressure before taking a grant.
    pub(crate) fn validate_projection(self, config: &EdenLoggerConfig) -> Result<(), LokiApiError> {
        let count = self.record_count();
        if count == 0
            || count > config.limits.records
            || count > u32::MAX as usize
            || !config.valid()
        {
            return Err(LokiApiError::bad_request(
                "invalid logger batch or buffer budget",
            ));
        }
        Ok(())
    }
}

impl<'a> From<&'a Batch> for EdenLogGroup<'a> {
    /// Keep the original single-source representation and logger levels.
    fn from(batch: &'a Batch) -> Self {
        Self {
            batch,
            sources: &[],
            origins: &[],
        }
    }
}

/// Caller-managed limits in addition to the embedded engine's memory plan.
#[derive(Debug, Clone)]
pub struct EdenLoggerConfig {
    /// Tenant for every submitted batch.
    pub tenant: Arc<str>,
    /// Preallocated declarations, batches and per-batch capacities.
    pub limits: Limits,
    /// Fixed pool and ticket storage allowed across all producers and the worker.
    pub max_buffer_bytes: usize,
    /// Maximum logical input to the encoder, including expanded messages, context
    /// and declarations. Limits exceptionally large static literals and formats.
    /// Object writers charge conversion allocations separately to their shared
    /// projection pool. Heap usage may be larger than this logical size.
    pub max_batch_bytes: usize,
    /// Request visibility in the local index before reporting success.
    pub wait_for_index: bool,
}

impl EdenLoggerConfig {
    fn valid(&self) -> bool {
        !self.tenant.is_empty()
            && self.max_batch_bytes > 0
            && self.limits.batches > 0
            && Self::buffer_bytes(self.limits).is_some_and(|bytes| bytes <= self.max_buffer_bytes)
    }

    /// Combined storage for [EdenLogger::start_per_owner], including a
    /// separate template registry per queue and one ID per batch.
    #[must_use]
    pub fn owner_buffer_bytes(limits: Limits, owners: usize) -> Option<usize> {
        if owners == 0 || owners > limits.batches {
            return None;
        }
        let registries = Limits {
            templates: limits.templates.checked_mul(owners)?,
            ..limits
        };
        Self::buffer_bytes(registries)
    }

    /// Fixed backing bytes for the logger pool and ordered submission IDs.
    /// Excludes handles, synchronization, static declarations, allocator overhead
    /// and the single worker's conversion and codec scratch space.
    #[must_use]
    pub fn buffer_bytes(limits: Limits) -> Option<usize> {
        limits
            .storage_bytes()?
            .checked_add(limits.batches.checked_mul(size_of::<u128>())?)
    }
}

/// Settlement of one submitted batch. No variant acknowledges object publication.
#[derive(Debug)]
pub enum EdenLogAck {
    /// Every partition reached the local durable WAL.
    Wal(NativeTelemetryAppendAck),
    /// Every partition reached the local durable WAL and index.
    Indexed(NativeTelemetryAppendAck),
    /// Failed before any append in this attempt.
    Rejected(LokiApiError),
    /// A storage attempt failed. The indicated partition can already be durable.
    /// Reconcile before resubmitting if its receipt could not be persisted.
    Uncertain {
        /// Partitions confirmed at the requested boundary before the failure.
        confirmed: NativeTelemetryAppendAck,
        /// Partition for which acknowledgement could not be established.
        partition: shard_stream_core::TopicPartition,
        /// Storage failure.
        error: LokiApiError,
    },
}

type Tickets = Mutex<VecDeque<u128>>;

/// A fixed pool shared by producers and a single FIFO storage worker.
///
/// Share this handle via `Arc`. Submit partial batches explicitly. Stop producers,
/// call [`Self::shutdown`], then drain the runtime to publish the remaining tail.
pub struct EdenLogger {
    sink: Sink,
    tickets: Arc<Tickets>,
    worker: Option<JoinHandle<()>>,
}

impl EdenLogger {
    /// Starts the adapter. The callback runs on the worker once per submitted
    /// batch, with its stable ID and borrowed input still available. Returning
    /// releases the buffers. Keep this callback bounded and do not panic.
    ///
    /// The runtime may be awaiting attachment at setup. It must be ready by
    /// the time the worker attempts the first append.
    pub fn start(
        runtime: Arc<EmbeddedTelemetryRuntime>,
        config: EdenLoggerConfig,
        mut settled: impl FnMut(u128, &Batch, EdenLogAck) + Send + 'static,
    ) -> Result<Self, LokiApiError> {
        runtime.require_writable_source()?;
        if !matches!(
            runtime.state(),
            crate::EmbeddedTelemetryState::AwaitingAttachment
                | crate::EmbeddedTelemetryState::Ready
        ) {
            return Err(LokiApiError::configuration(
                "cannot attach to a draining or stopped runtime",
            ));
        }
        if !config.valid() {
            return Err(LokiApiError::configuration(
                "invalid Eden Logger tenant or buffer budget",
            ));
        }
        let (sink, receiver) = Sink::new(config.limits)
            .map_err(|error| LokiApiError::configuration(error.to_string()))?;
        let mut queue = VecDeque::new();
        queue
            .try_reserve_exact(config.limits.batches)
            .map_err(|_| LokiApiError::configuration("cannot reserve Eden Logger batch IDs"))?;
        let tickets = Arc::new(Mutex::new(queue));
        let pending = Arc::clone(&tickets);
        let worker = std::thread::Builder::new()
            .name("eden-log-export".into())
            .spawn(move || {
                while let Ok(batch) = receiver.recv() {
                    let id = pending
                        .lock()
                        .expect("batch ID lock poisoned")
                        .pop_front()
                        .expect("each submitted batch has one ID");
                    let ack = runtime.append_eden_group(&config, id, (&batch).into());
                    settled(id, &batch, ack);
                    // Batch::drop returns the storage only after settlement.
                }
            })
            .map_err(|error| LokiApiError::configuration(error.to_string()))?;
        Ok(Self {
            sink,
            tickets,
            worker: Some(worker),
        })
    }

    /// Create one independent FIFO per producer core in a placed writer.
    /// The callback can run concurrently across queues. Its first argument is
    /// the producer index. Register templates on each returned handle and use
    /// unique IDs across all queues for a tenant. A trace still routes to its
    /// original storage partition regardless of which producer emitted it.
    ///
    /// The total number of batches and the combined buffer allowance are
    /// shared across all queues. The conversion limit remains per batch.
    pub fn start_per_owner(
        runtime: Arc<EmbeddedTelemetryRuntime>,
        config: EdenLoggerConfig,
        settled: impl Fn(usize, u128, &Batch, EdenLogAck) + Send + Sync + 'static,
    ) -> Result<Vec<Self>, LokiApiError> {
        let owners = runtime
            .writer_plan()
            .ok_or_else(|| {
                LokiApiError::configuration("per-owner logger queues require a placed writer")
            })?
            .owner_cpus
            .len();
        let required =
            EdenLoggerConfig::owner_buffer_bytes(config.limits, owners).ok_or_else(|| {
                LokiApiError::configuration("insufficient logger batches for all owners")
            })?;
        if required > config.max_buffer_bytes {
            return Err(LokiApiError::configuration(
                "combined logger pool exceeds buffer budget",
            ));
        }
        let settled = Arc::new(settled);
        (0..owners)
            .map(|index| {
                let mut local = config.clone();
                local.limits.batches = config.limits.batches / owners
                    + usize::from(index < config.limits.batches % owners);
                let callback = Arc::clone(&settled);
                let host = Arc::clone(&runtime);
                // First-touch the storage and start the FIFO receiver on the
                // selected thread. On Linux the receiver inherits its CPU mask.
                runtime.start_logger_on(index, move || {
                    Self::start(host, local, move |id, batch, ack| {
                        callback(index, id, batch, ack)
                    })
                })?
            })
            .collect()
    }

    /// Binds a static definition once. An ID cannot be redefined in this pool.
    pub fn register(&self, template: &'static Template) -> Result<Registered, Error> {
        self.sink.register(template)
    }

    /// Checks out producer-local storage without waiting for a worker. Use a
    /// unique application ID per tenant, reusing it only for identical retries.
    pub fn batch(&self, id: u128, source: Source<'_>) -> Result<EdenLogBatch<'_>, Error> {
        Ok(EdenLogBatch {
            id,
            batch: self.sink.batch(source)?,
            tickets: &self.tickets,
        })
    }

    /// Stops checkout and submission. Already queued work will finish.
    pub fn close(&self) {
        self.sink.shutdown();
    }

    /// Closes submission, joins the worker and reports a worker or callback panic.
    /// Per-batch outcomes are delivered through the callback.
    pub fn shutdown(mut self) -> Result<(), LokiApiError> {
        self.stop()
    }

    fn stop(&mut self) -> Result<(), LokiApiError> {
        self.close();
        if let Some(worker) = self.worker.take() {
            worker
                .join()
                .map_err(|_| LokiApiError::internal("Eden Logger worker panicked"))?;
        }
        Ok(())
    }
}

impl Drop for EdenLogger {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}

/// Exclusive producer lease. Dropping an unsubmitted lease discards its data.
#[derive(Debug)]
pub struct EdenLogBatch<'a> {
    id: u128,
    batch: Batch,
    tickets: &'a Tickets,
}

impl EdenLogBatch<'_> {
    /// Stages one typed event subject to the application's logger filters.
    pub fn push(
        &mut self,
        template: &Registered,
        context: Context<'_>,
        arguments: &[Value<'_>],
    ) -> Result<Outcome, Error> {
        self.batch.push(template, context, arguments)
    }

    /// Stages ordinary text with explicit clocks and context.
    pub fn push_raw(
        &mut self,
        level: LogLevel,
        audience: LogAudience,
        context: Context<'_>,
        text: &str,
    ) -> Result<Outcome, Error> {
        self.batch.push_raw(level, audience, context, text)
    }

    /// Copies an already emitted structured log, including its request fields.
    pub fn push_log<R: RequestFields>(
        &mut self,
        log: &EdenLog<R>,
        observed_timestamp_unix_nanos: u64,
    ) -> Result<(), Error> {
        self.batch.push_log(log, observed_timestamp_unix_nanos)
    }

    /// Inspects staged records without transferring ownership.
    pub fn records(&self) -> impl ExactSizeIterator<Item = Record<'_>> {
        self.batch.records()
    }

    /// Queues a nonempty batch in memory. Failure returns the intact lease.
    pub fn submit(self) -> Result<(), (Error, Self)> {
        if self.batch.records().len() == 0 {
            return Err((Error::InvalidArguments, self));
        }
        // Serialize the ticket and logger FIFO operations together. A checked
        // out buffer guarantees a free ticket. No encoding or I/O in this lock.
        let mut queue = self.tickets.lock().expect("batch ID lock poisoned");
        match self.batch.submit() {
            Ok(()) => {
                queue.push_back(self.id);
                Ok(())
            }
            Err((error, batch)) => Err((error, Self { batch, ..self })),
        }
    }
}
