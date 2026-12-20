# Embedded logs from Eden Logger

Enable the `eden-logger` feature to attach a separate bounded destination.
Other logger outputs, filters and ordinary ShardTelemetry callers keep their
current behavior. The producer stages borrowed values in reusable storage.
One worker handles text indexing, encoding, durable appends and callbacks.
It sends the declared slots directly to the structural encoder. Events skip
JSON serialization, OTLP translation and native protocol framing.

## Source dependencies

For an application beside a ShardTelemetry checkout, use the same logger
source as the checkout and select your application's levels and audiences.
The adapter itself requests only `declared`. Use `cargo tree -i eden_logger`
to check that the application and adapter share one crate identity.

~~~toml
[dependencies]
shard-telemetry = { path = "../shard-telemetry", features = ["eden-logger"] }
eden_logger = { git = "https://github.com/eden-dev-inc/eden-logger.git", rev = "3a125a70b3474d45690d21a2a36de5c94d15944b", version = "=0.2.0", default-features = false, features = ["declared", "log-info", "log-internal"] }
~~~

## One submission

This example uses a new local store and one caller-supplied batch identity.
A long-running host keeps the logger and registration, submits partial
batches when its own latency limit expires, and handles results continuously.

~~~rust
use std::sync::{Arc, mpsc};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use eden_logger::{LogAudience, LogLevel};
use eden_logger::declared::{Context, Kind, Limits, Outcome, Parameter, Render, Source, Template, Value};
use shard_telemetry::{
    EdenLogAck, EdenLogger, EdenLoggerConfig, EmbeddedTelemetryConfig, EmbeddedTelemetryRuntime,
};

static READ: Template = Template {
    id: "read.v1",
    level: LogLevel::Info,
    audience: LogAudience::Internal,
    literals: &["read ", " bytes"],
    parameters: &[Parameter {
        name: "size", kind: Kind::U64, unit: Some("By"), missing: None, render: Render::Display,
    }],
};

fn run(directory: &std::path::Path, id: u128) -> Result<(), Box<dyn std::error::Error>> {
    let db = Arc::new(EmbeddedTelemetryRuntime::open(
        EmbeddedTelemetryConfig::bounded_local(directory, Duration::from_secs(3600)),
    )?);
    let limits = Limits { templates: 8, batches: 2, records: 64, values: 256, bytes: 8192 };
    let options = EdenLoggerConfig {
        tenant: "example".into(),
        limits,
        max_buffer_bytes: 128 * 1024,
        max_batch_bytes: 256 * 1024,
        wait_for_index: true,
    };
    let (tx, rx) = mpsc::sync_channel(1);
    let logger = db.attach(|| EdenLogger::start(Arc::clone(&db), options, move |key, _, ack| {
        let _ = tx.send((key, ack));
    }))?;
    let read = logger.register(&READ)?;
    db.mark_ready()?;
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos() as u64;
    let context = Context {
        timestamp_unix_nanos: now,
        observed_timestamp_unix_nanos: now,
        ..Context::default()
    };
    let mut batch = logger.batch(id, Source::default())?;
    assert_eq!(batch.push(&read, context, &[Value::U64(4096)])?, Outcome::Staged);
    assert_eq!(batch.push_raw(LogLevel::Info, LogAudience::Internal, context, "done")?,
               Outcome::Staged);
    batch.submit().map_err(|(error, _batch)| error)?;
    let (key, ack) = rx.recv()?;
    assert_eq!(key, id);
    logger.shutdown()?;
    db.drain()?;
    match ack {
        EdenLogAck::Indexed(_) => {
            let rows = db.query_eden_batch("example", id, 64)?;
            assert_eq!(rows[0].log.message.as_ref(), "read 4096 bytes");
            assert_eq!(rows[1].log.message.as_ref(), "done");
        }
        other => return Err(format!("inspect submission {key} before retrying: {other:?}").into()),
    }
    Ok(())
}
~~~

## Capacity and settlement

- `EdenLoggerConfig::buffer_bytes(limits)` counts the preallocated producer
  pool, ready queue and ordered batch IDs. Set `max_buffer_bytes` at or above
  this figure. Checkout returns `Error::Full` immediately while all buffers
  are held. Each batch has its own record, value and variable byte limits.
  Rejected pushes preserve earlier rows. A filtered push adds nothing.
- `max_batch_bytes` limits the worker's logical input to the encoder,
  including formatting expansion from static literals and arguments. A
  conversion failure rejects the batch before storage. Account separately
  for handles, thread stacks, codec scratch, allocator overhead, application
  callbacks, query results and the [engine memory plan](embedded-runtime.md).
  The engine also enforces its encoded envelope and ingest limits.
- `push_log` accepts an existing `EdenLog` with its original event time and
  caller-supplied observation time. `push_raw` stages ordinary text. Supply
  IDs and timestamps once and preserve them on retries. Use a new template
  ID when changing the declaration.
- `submit` transfers a nonempty batch into memory. A failed submission
  returns the lease. The callback borrows the submitted batch until it
  returns, then the worker recycles the storage. Keep the callback bounded
  and handle every outcome. A blocked callback backpressures producers.
- `Rejected` signals pre-append failure for this attempt. `Wal` confirms local
  durable offsets. `Indexed` also confirms the local index. `Uncertain`
  exposes the partitions already confirmed and the attempted partition
  whose outcome needs reconciliation. Partitions commit independently.
  Preserve the source on ambiguous failure, including a failed receipt
  write. A missing read result cannot rule out a durable append.
- Use one unique `u128` per tenant and logical batch. A retry with the
  identical ordered records, clocks, context, routing and acknowledgement
  setting can recover the original offsets from the writer's local receipt
  catalog across restart. It retains up to 65,536 partition receipts for
  up to 24 hours. Reusing a retained ID with different content is rejected.
  After eviction or loss of the writer directory, recover the source and
  reconcile existing events before attempting delivery again.

## Interleaved sources on an exporter worker

Use `EmbeddedTelemetryRuntime::append_eden_group` when an existing worker
collects several resources or instrumentation scopes in one input batch.
Keep the records in arrival order. Stage them in one ordinary
`eden_logger::declared::Sink` lease with an empty batch source. Reuse a
source table and add one `EdenLogOrigin` for each `Outcome::Staged`.
Filtered events consume no slot. Both `push` and `push_raw` keep their
normal logging gates.

~~~rust
use eden_logger::declared::{Context, Outcome, Sink, Source, Value};
use eden_logger::{LogAudience, LogLevel};
use shard_telemetry::{
    EdenLogAck, EdenLogGroup, EdenLogOrigin, EdenLogSeverity, EdenLoggerConfig,
    EmbeddedTelemetryRuntime,
};

fn export(
    db: &EmbeddedTelemetryRuntime,
    sink: &Sink,
    config: &EdenLoggerConfig,
    id: u128,
    events: &[(u32, Context<'_>, &str, EdenLogSeverity<'_>)],
) -> Result<Option<EdenLogAck>, eden_logger::declared::Error> {
    let sources = [
        Source { resource: &[("service.name", Value::Text("api"))], ..Source::default() },
        Source { resource: &[("service.name", Value::Text("jobs"))], ..Source::default() },
    ];
    let mut batch = sink.batch(Source::default())?;
    let mut origins = Vec::with_capacity(events.len().min(config.limits.records));
    for &(source, context, message, original) in events {
        if batch.push_raw(LogLevel::Info, LogAudience::Internal, context, message)?
            == Outcome::Staged
        {
            origins.push(EdenLogOrigin { source, severity: Some(original) });
        }
    }
    if origins.is_empty() {
        return Ok(None);
    }
    let group = EdenLogGroup::new(&batch, &sources, &origins)?;
    Ok(Some(db.append_eden_group(config, id, group)))
}
~~~

Create the sink with `config.limits` and retain its receiver. This synchronous
call borrows the lease directly. Do not also submit it to the sink. Keep the
original input until settlement and reconcile any `Uncertain` outcome before
reusing the ID. The example borrows a bounded input slice. Long-running workers
can reuse the origin buffer and source table across calls.

The conversion limit covers the supplied source and origin slices, each
converted source, original severity strings and rendered rows. Reserve the
producer's own memory separately. Each source is converted once per batch.
The writer routes by trace ID or the row's resource, then appends once per
occupied partition. Changing source does not trigger a flush. The group uses
the existing structural context dictionary and keeps the original ordinals.

An explicit severity preserves the exact label and a number from 0 through
24, including an empty label or zero. With `None`, the stored value follows
the logger level as before. An invalid index, count mismatch, conflicting
batch source or unsupported number fails before the first write.

## Reading and shutdown

`query_eden_batch(tenant, id, max_records)` returns retained rows in source
order across trace partitions. Pass the original record limit or larger.
The result contains exact typed arguments, labels and context, plus a
`DurableLog` with its clocks, flags, searchable text and binary IDs.
The original ID strings survive even when no canonical binary ID exists.
The shared typed-body dictionary carries the declaration once per distinct
definition in a frame. Ordered argument columns preserve missing values,
all unsigned bits, signed values, binary data and exact floating-point bits.
Ordinary logs retain their original text. Existing text queries still
return timestamp-ordered results. A `service.name` resource is searchable
as `resource.service.name` and `service.name`, including in trace joins.
Both fields use the batch's original service value without adding a label.
The encoder borrows declared argument ranges and reuses repeated label names
within a batch. Changing the order of labels, adding a key or repeating a key
preserves the order and values supplied on that record.

A queued or indexed record may still be awaiting publication. Submitted
partial batches follow the existing `log_seal_interval` even on a quiet
shard. An independent S3 reader sees the selected catalog. Stop producers,
submit the last partial batches, finish the worker with `shutdown()` and
follow the [runtime drain and recovery procedure](embedded-runtime.md#what-a-successful-write-means).
Retry failed publication through the writer with its original directory.
Keep the receipt and the original batch identity when checking delivery.

## Packing declared logs for object storage

With 0.30.0 or later, upgrade every reader first. Then enable both
`eden-logger` and `declared-log-packs` on the embedded publisher to try
[declared log pages](../architecture/compression.md#declared-log-pages).
Continue using the same declarations, batch limits and submission calls.
The storage worker can omit duplicate rendered arguments after checking
their spelling. It keeps the previous representation when the candidate
does not save space. Readers require no extra feature to decode a pack.
Use `eden-logger` for the typed batch API.

## Sending a declared batch to a remote writer

When a separate writer is needed, use the same `eden-logger` feature and
borrow an `eden_logger::declared::Batch` directly from the producer sink.
The embedded adapter remains independent of the network. Install a
[compatible native listener](../protocols/native.md#negotiated-log-columns)
and use loopback or a local encrypted tunnel.

~~~rust
use eden_logger::declared::Batch;
use shard_telemetry::{
    NativeLogTransferConfig, NativeLogTransferError, NativeLogTransferReport,
    ShardTelemetryClient,
};

async fn forward(
    client: &ShardTelemetryClient,
    batch: &Batch,
    id: u128,
) -> Result<NativeLogTransferReport, NativeLogTransferError> {
    let mut limits = NativeLogTransferConfig::new("example");
    limits.max_sender_bytes = 32 << 20;
    limits.max_frame_bytes = 256 << 10;
    limits.max_rows = 512;
    limits.max_latency = std::time::Duration::from_secs(5);
    client.append_eden_batch(id, batch, &limits).await
}
~~~

For interleaved resources or original severity, build the same borrowed
[group](#interleaved-sources-on-an-exporter-worker) as the embedded writer.
Pass it to `client.append_eden_group(id, group, &limits).await`. The routing
table uses the trace ID when present and each event's resource otherwise.
Both native formats carry the selected contexts and severity in the frame.
The next group can assign different sources to the same table slots.

The sender charges the source table and row references once against
`max_sender_bytes`, including unreferenced entries. Only the current slice
needs conversion space. Keep the producer lease, source table and origins
alive and unchanged until you have reconciled the outcome.

The sender uses the first connection slot exclusively for the submission.
It starts immediately, groups records by partition and preserves their
original ordinals. Each frame has its own durable receipt. A smaller sender
budget, row cap or receiver allowance can split a partition across frames.
On older peers set the complete frame limit to the known receiver ceiling,
including the header. The report distinguishes columns from the negotiated
ordinary envelope fallback and counts typed pages and retries.

With column-capable peers, the sender defaults to `prefer_typed_pages = true`.
It measures the expanded typed section and the rest of the indexed frame.
If the result exceeds the 512 KiB storage page limit, it tries a smaller
slice and reuses the successful size within that partition. A single large
row can still use the ordinary frame if it fits the negotiated limits.
Set `prefer_typed_pages = false` when fewer durable round trips matter more
than wire size. Larger slices can then fall back to ordinary compression.
Keep this setting unchanged on retry.

Reserve the producer pool separately. The sender charges the route and
receipt directories, bounded control replies, conversion including rendered
values, codec buffers and one complete outstanding frame. These logical
limits exclude allocator overhead, thread stacks, internal codec contexts
and kernel buffers. A source batch must fit the routing and receipt directory
even if its records need several frames. Choose smaller source batches when
necessary. The receipt budget covers one acknowledgement per record, but
the sender initially allocates for the observed slice size when it has room
to grow. Retries reuse the outstanding frame without repeating conversion.
The latency deadline includes connection wait, negotiation,
conversion, sends and retry. It prevents additional sends after expiry.
An individual synchronous conversion can finish after the deadline.

Keep the borrowed batch until settlement. `Setup` precedes any append.
`RowTooLarge` identifies the original ordinal that cannot fit by itself.
An `Interrupted` result with an attempted ID can mean the writer already
committed the slice. Both partial outcomes return the confirmed ranges.
Cancellation can also leave a committed prefix. Preserve the tenant, batch
ID, source data, routing, encoder version and limits on retry. One lost
exchange reconnects, checks the same offer and resends the original frame
once. Each request ID binds the tenant, producer batch ID, partition and
starting source ordinal. The retained receipt rejects different bytes for
the same ID. After receipt expiry, loss of the writer directory, or a change
of routing or limits, reconcile existing rows before resubmitting.
