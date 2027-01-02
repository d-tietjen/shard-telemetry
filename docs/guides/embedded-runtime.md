# Embedded telemetry runtime

## Deployment model

An application can own its telemetry directly. Start with the
[three-signal Rust example](../skills/shard-telemetry/references/embedded.md)
for a local store. To try direct S3 publication, use a new, empty directory
and an unused prefix in a test bucket. Set `TELEMETRY_BUCKET`,
`TELEMETRY_PREFIX` and `AWS_REGION` in the host environment. In the
[example source](../skills/shard-telemetry/references/embedded-example.rs),
replace only the `let config = |profile| { ... };` block with this code.

~~~rust
use shard_telemetry::{EmbeddedEvictionPolicy, S3ObjectStoreConfig};

let archive = S3ObjectStoreConfig {
    bucket: std::env::var("TELEMETRY_BUCKET")?,
    prefix: std::env::var("TELEMETRY_PREFIX")?,
    region: Some(std::env::var("AWS_REGION")?),
    endpoint: None,
    allow_http: false,
    virtual_hosted_style: false,
};
let config = |profile| {
    EmbeddedTelemetryConfig::bounded(
        &directory,
        Duration::from_secs(15 * 60),
        EmbeddedEvictionPolicy::OffloadToS3(archive.clone()),
    )
    .with_memory_profile(profile, 256 * MIB)
    .with_max_ssd_bytes(1024 * MIB)
};
~~~

The example drains the writer and reopens the same directory with the Reader
profile. Keep the writer directory on persistent storage in your application.
Give each independent writer a dedicated prefix. A separate reader can use
the same archive with a different local directory and the Reader profile. Check
`is_read_only()` before attaching a writer. The memory profile alone does
not control write access. See [writer recovery](#resuming-an-archived-writer).

### What a successful write means

An append acknowledges the local write-ahead log. Passing `true` also waits
for the local index. An independent reader sees a group once S3 publication
and catalog selection succeed. On shutdown, stop producers, finish pending
exports and shut down maintenance before calling `drain()`. Check its result
before releasing the directory. If publication fails, preserve the local
state and retry the drain after restoring access. Do not resubmit accepted
records just because a remote reader cannot see them yet.

If a standalone server owns the archive, send records to that service or
forward the local WAL using `UpstreamOffloader`. Only the server publishes
to its catalog prefix.

Production deployments require an authenticated service configuration and a
durable object backend. Keep the native listener on loopback or behind
transport encryption, use a dedicated object-store prefix, and follow the
object-storage and recovery guidance in [Security](../../SECURITY.md) and
[Tiered storage](../architecture/tiered-storage.md).

## Writing directly to S3 without local storage

Use the experimental `ObjectWriter` on a device that can buffer telemetry in
memory and lose unconfirmed work on a crash. Initialize a dedicated S3 prefix
with `ObjectWriterConfig::open()` once. Keep one writer and a stable owner
count per prefix. [Resume the writer](#resuming-a-writer) explicitly after a
restart. `open()` is for a fresh prefix and refuses an active archive or a
pending transaction. If the first opening is interrupted, use `resume()` to
recover it. A missing partition is accepted only when the anchor proves that
initialization has not activated; a missing partition in an active archive
fails closed.
Keep the previous host stopped during recovery. Automatic failover and S3 high
availability are not qualified.

The writer takes no filesystem path. It keeps typed rows in per-core slots
until an exporter seals them by size, age, flush or shutdown. The exporter
uses the existing compressed frames, query indexes and catalog. It writes
no WAL, record files, checkpoint files, or temporary packs on the device.
Use `EmbeddedWriterConfig` when collecting through a restart requires a local
journal.

```rust
use shard_telemetry::{
    EmbeddedWriterOptions, ObjectDisposition, ObjectWriterConfig, OtlpLogEvent,
    S3ObjectStoreConfig, WriterPlacement,
};

fn publish(destination: S3ObjectStoreConfig, log: &OtlpLogEvent)
    -> Result<(), Box<dyn std::error::Error>>
{
    let buffers = EmbeddedWriterOptions::new(
        64 << 20,
        WriterPlacement::Automatic { max_cores: 1 },
    );
    let writer = ObjectWriterConfig::new(destination, buffers).open()?;
    let mut batch = writer.batch("demo")?;
    batch.push_log(log)?;
    let receipt = batch.submit()?;

    // This one-shot example chooses to block until all workers finish.
    let status = writer.shutdown().wait()?;
    let reports = receipt.wait();
    if reports.len() != 1
        || !matches!(reports[0].outcome, ObjectDisposition::Selected { .. })
        || status.confirmed != 1
    {
        return Err("object selection was not confirmed".into());
    }
    Ok(())
}
```

Calls to `push_log(&log)`, `push_metric(&point)` and
`push_span(OtlpSpanEvent::from_durable(&span)?)` can share a batch.
The experimental writer borrows unvalidated records and keeps shared
handles to accepted fields. Producers keep ownership of their input and
can release valid records after each call. Native spans need no OTLP
round trip. The writer preserves the typed fields and trace identity and
assigns a new shard, partition and offset. A failed push
invalidates the complete fill and releases its slots. With `eden-logger`,
`submit_logger` borrows an `EdenLogGroup` only through encoding. With
`fast-telemetry`, initialize `FastTelemetryObjectSource::new(runtime, &config)`
and call `submit_at` from the host's export timer. The caller owns its
metric registry and descriptor cache. Use the source's series and point
limits to bound this separate cost.
For each successful submission, `observed_points` equals `queued_points` plus
`dropped_points`. The latter counts points excluded by the snapshot limits.
Check the receipt for the fate of the queued points. If admission fails,
`submit_at` returns an error and the writer counts **all** observed points as
refused. Only points that reached the writer count toward admission pressure.
For the lifetime counts, read `writer.loss_stats(TelemetrySignal::Metrics)`.
On failed ticks, `refused_point_limit` and `refused_series_limit` count
filtered points within `refused`. On successful ticks, `dropped_point_limit`
and `dropped_series_limit` count the drops in the returned report separately.
All four counters are priority metric points. Each point counts once.

An object snapshot checks the shared resource against the current writer's
slot size on every tick. New series borrow one slot's worth of projection
space while sorting their keys. A competing fill can make this unavailable.
If conversion fails, the source continues counting observations and point
limit exclusions without building more samples. Series exclusions already
identified remain filtered. It cannot determine the identity of a series
whose fingerprint failed. The next tick collects a fresh snapshot.

### Interrupted publications

Use the same release for readers and writers. Before upgrading a writer,
upgrade all readers that access its prefix. Older readers can reject a
versioned transaction marker or a fenced selection.

The object-only writer claims five exact immutable keys with a conditional
`CURRENT` update before uploading a group. A failed upload leaves the claim
with the last selected root. A later selection or takeover carries those keys
into bounded retirement. A delayed PUT can still arrive after a failed reply,
so a missing object does not release its ownership. If a provider retry may
still complete after an apparently successful upload, the writer preserves
the exact keys in `transactions/<id>/UNSETTLED` before allowing selection.
The selected `CURRENT` also carries that journal ID, so a resumed owner counts
the same unresolved upload without listing objects. Successful ambiguous
journals are not automatically reclaimed; their slots remain charged across
resume because a successful retry alone does not settle the earlier attempt.
The writer reserves that ID on its conditional `CURRENT` claim before sending
the journal, so a lost journal reply cannot erase its restart accounting.
The per-partition limit is the smaller of one slot per 4 KiB of configured
control-object space and one slot per five retired-object entries. If those
slots are full, later publications are refused before uploading while the
selected prefix remains readable. An interrupted pre-selection claim keeps
its exact keys in `CURRENT` and does not consume a second journal slot.

A lost `CURRENT` selection reply requires verification of the exact selected
range or a successful conditional update that fences the old compare. Until
then, the partition refuses later rows. Lease expiry alone does not establish
the outcome. If ownership bounds remain exhausted after safe reconciliation,
preserve the prefix for reads and start a new archive on a dedicated prefix.
Do not delete owned keys without proving that selected or leased generations
and outstanding provider requests no longer need them.

`PENDING` belongs to the WAL-backed and legacy publication paths. An
interrupted publication can leave a pinned `PENDING`;
readers can still open its selected data. The object-only writer refuses to
resume through another publisher's `PENDING` marker. Preserve that marker
and its objects until its owner can reconcile the handoff.

### Resuming a writer

Stop the old host, then call `ObjectWriterConfig::resume()` with the original
bucket, prefix and owner count. Physical CPU labels may change. The writer
recovers the next offsets and bounded retry records from each selected
catalog. It reads the last metric page, manifest and accumulator index when
present. It does not list the prefix or scan payloads. The writer starts
exporters only after conditional updates fence all partitions, including
ones with no data. `generation()` reports the resulting writer generation.

A new archive needs two setup PUTs per signal per owner, for the empty root
and its conditional `CURRENT` pointer, plus one conditional activation of the
anchor after every partition is verified. Restart replaces the three pointers
per owner without rewriting payloads. If rotation fails partway through,
readers retain the same selected data. `open()` and `resume()` return
`LokiApiError` with `object_writer_startup_failure()` set to one of three
`ObjectWriterStartupFailure` values:

- `InvalidConfiguration`: `is_bad_request()` is true. Correct the settings or
  choose a fresh destination. This includes `open()` on an active archive.
- `RetryablePreflight`: `is_backend_unavailable()` is true. This attempt did
  not reach an ownership mutation. Retry after the local capacity or remote
  availability problem clears. An earlier attempt may still need recovery.
- `ReconcileOwnership`: the state is invalid, uncertain or may be partially
  changed. Keep the old host stopped, verify the selected pointers and
  ownership state, then use `resume()` only when that state permits it. If
  verification cannot establish a safe takeover, preserve the prefix for
  reads and use a new dedicated prefix.

The startup classification applies only to these two methods. Other APIs
return `None`. A generation can skip ahead following an interrupted rotation.

Every group first claims the current pointer with a conditional PUT. The
claim binds new retry IDs and all five immutable object keys while keeping
the last selected root visible. A second conditional PUT selects the new
root. Both compare against the same pointer that a takeover changes. Readers
can open and drain the old selection even during a stalled upload. They
never need to recover a writer claim. Expiry alone cannot prove that a late
selection failed.

An interrupted upload can leave five exact keys per group. The next
selection carries them into the root's retirement queue. Only takeover
probes those keys with HEAD. An object that has arrived can be reclaimed
on the next append. An absent one retains its slot because a delayed PUT
may still arrive. The catalog permits up to 4,096 retired objects per
partition, including replaced roots and pages. The 64 KiB pointer and
configured recovery budget also bound unselected claims. If the next group
cannot fit, publication is refused before upload. The previous selection
remains readable. Stop the old writer and resume to reconcile any newly
arrived keys. If capacity remains exhausted, preserve that prefix for reads
and initialize a separate archive.

After activation, an absent pointer, missing ownership data or an uncertain
checkpoint prevents resume. Before first activation, a missing partition can
be initialized only when the anchor proves that opening was interrupted.
Never silently fall back to creating a fresh writer. For archives
created before 0.34.0, keep the existing reader on its original prefix and
initialize a new dedicated prefix. To roll back, stop and drain the new
writer and use a separate prefix for the previous writer. Never mix a
WAL-backed writer, repacker or second publisher into an active archive.

### Replaying an uncertain batch

Use `batch.submit_with_id(id)` with increasing `u128` IDs. Keep each ID and
its exact input until every partition confirms selection. If the reply is
lost, resume and submit the same batch with its original ID before sending a
newer one. Each already selected partition returns its original group and
offset interval. Only missing partitions need to upload. A retry counts as a
confirmed submission in the new receipt statistics. It adds no second copy
of a selected pack.

The writer keeps the latest ID per API for the entire archive, across tenants
and owners. Older IDs and changed content under a retained ID are refused.
Once a newer ID is admitted, retry of a previous one is no longer guaranteed.
IDs become recoverable once a remote transaction has recorded them. A crash
while data exists only in RAM can lose both the ID and the batch. Callers
that require replay must retain their own exact inputs.

Eden Logger uses its existing batch ID. Fast Telemetry uses the supplied
snapshot timestamp. Keep each sequence increasing, including across
restarts. Retrying a snapshot requires the original timestamp, descriptors
and values. If a counter has changed, resampling it is a different operation.
The original `batch.submit()` remains available for unkeyed traffic.

### Reading receipts

Admission is volatile. Only `Selected` confirms that the partition's exact
range is in the selected catalog. A batch touching multiple partitions can
have different outcomes. Read every result. `Refused` means this writer
did not select those rows. `Unknown` means selection may have succeeded.
The affected partition cannot publish fresh rows until it verifies that exact
selection or fences the old compare. A later seal may make that check; while
the result is unresolved, later rows on the partition are refused. Preserve
the original receipt and follow the [retry procedure](#replaying-an-uncertain-batch)
for keyed batches. Its reported outcome and counters do not change. Inspect
the archive before replaying unkeyed data; a blind retry can duplicate records.
`flush()` waits for earlier submissions. Check `confirmed`, `refused`,
`unknown` and `pending` on the returned snapshot. Cumulative counters
also include refusals at fill time.

### Stopping a writer

Dropping the writer or calling `shutdown()` closes admission immediately.
The existing exporters finish accepted work in the background. Retain each
receipt and poll `try_next()` through disconnection. The shutdown handle
also offers `stats()` during the drain and `try_finish()` for final counters.
Keep the handle to read `loss_stats(signal)` after `wait()` returns, including
any refusals during the drain.
Dropping either handle leaves publication running. Process exit can lose
unconfirmed work. Keep synchronous startup, `flush()` and both `wait()`
methods off host threads that cannot wait for storage.

Clones of `ObjectWriterConfig` share capacity for one live writer by default.
Keep the config or a clone of its `capacity` when rotating prefixes.
`capacity.charged_bytes()` includes the entire plan from startup until the
exporters, core-local workers and S3 runtime retire. For multiple writers,
create one `ObjectWriterCapacity::new(total_bytes)` and assign a clone to
each config's `capacity` field. Each writer still has its own buffer limit.
Creating fresh configs creates independent budgets. Hosts must bound their
combined use, including worker stacks, provider overhead and retained receipts.

If one writer's plan exceeds the entire shared budget, `plan()` and `open()`
return a configuration error. Reduce the plan or raise the budget. If other
writers hold the required capacity or the destination is still in use,
`open()` returns a retryable availability error. Both checks happen before
contacting S3. The duplicate check compares the exact endpoint, bucket and
prefix within this process. Hosts still own exclusive access across endpoint
aliases and processes.

### Encoding without local storage

The object writer uses standard Zstandard raw blocks, single-bin Pco number
pages and the existing direct-value log and metric layouts. This avoids
reserving native compressor workspaces on top of the configured buffers.
Expect larger objects. The log index can return more candidate rows and
signal correlation queries check the original records. All readers use the
ordinary formats. Local WAL writers keep their existing compression choices.

Each owner encodes one logger group at a time within its extra slab. At
publication the owner uses its pack allowance for retained payloads and its
append-work allowance for sorting, block descriptors, encoding and indexes.
A partition that cannot fit is refused before upload and consumes no offsets.
A metric seal checks every timestamp for duplicates in that series, even
across slots and chunk boundaries. A conflict refuses the metric partition.
The writer updates cumulative sums in submission order.

### Interpreting selected ranges

A receipt identifies a **physical offset range**. Within a single seal,
duplicate spans with the same tenant, trace ID and span ID cause the trace
partition to be refused, including when they arrive in separate slots.
The native reader returns signed nanosecond timestamps. A timestamp above
`i64::MAX` or conflicting typed and promoted log IDs cause the log partition
to be refused. This also applies to records submitted through `eden-logger`.
The uncompressed typed metadata for one log frame must fit within 64 MiB,
including the encoded fields and dictionaries. A larger writer budget
cannot raise this format limit. Reduce the batch size if a frame is too
large. Other partitions report their own outcomes. Refused rows consume no
offsets.

A later seal can publish a correction. The ordinary reader returns the
highest matching offset for a span identity or a gauge series and timestamp.
Use distinct identities for distinct events. A confirmed earlier version
can be superseded in those queries even though its physical range was stored.

Use `plan()` to inspect the memory split. The budget covers the slots,
sealing and catalog work, retained upload bodies and configured transfer
windows across all owners. Caller data, completed receipts, thread stacks,
the allocator and provider internals require additional host memory.
`max_age` defaults to five seconds and measures the oldest admission.
An outstanding upload or retry can delay selection. When the owner runs out
of slots, producers get an error without waiting for S3. There is no spill.

Use `best_effort_batch()` for lower-priority logs, spans and metrics. Keep
important rows in a separate `batch()`. The caller chooses the priority of
the entire fill. Best-effort fills leave one slot per owner and one slab of
shared routing space for ordinary batches, logger groups and metric snapshots.
On a single owner, best-effort metric routing sorts canonical attribute keys
in the remaining slot space. Logger groups can borrow up to the currently
available projection space. A small group can fit even when its configured
maximum exceeds the available bytes. The configured budget stays fixed.
For object submissions the logger checks the requested heap layouts of
the routing table, rows, declarations and context data before allocating.
It counts rendered bytes before reserving strings and reuses the remaining
space for temporary identity keys. `max_batch_bytes` limits logical input.
The heap reservation can grow beyond that size within the fixed projection
pool. The writer releases spare space after conversion and keeps the
remaining reservation while owners borrow the rows. Structural encoding also
uses dictionary buffers and compression workspace that can consume
additional host memory.

The exporter seals the two classes separately. A malformed best-effort batch
cannot invalidate a priority seal. Each partition keeps submission order
so a delayed gauge or span cannot overwrite its correction. Among ready
partitions, each owner favors priority work for up to three competing seals,
enough for one submission with all three signals. The oldest eligible
best-effort partition then gets a turn. Failed attempts count toward this
limit. Neither class can pass a flush marker.

When submitted work occupies every owner slot, including a finishing upload,
a priority turn can refuse older queued best-effort rows on the same
partition before sealing. Check each receipt for `Refused`. These rows take
no offsets. Other partitions in the same submission keep their own outcomes.
`writer.stats().best_effort_preempted` counts these rows within `refused`,
separately from fill-time refusals. An upload in progress cannot be preempted.
Both classes share storage, catalog limits and selection recovery. Priority
cannot guarantee delivery or a time bound.

Check `writer.admission_stats()` for row counts by priority and cause.
`best_effort_reserved` counts rows refused to protect the last slot.
`best_effort_full` and `priority_full` count refusals when no slot remained.
`best_effort_projection` and `priority_projection` count refusals for lack of
temporary routing or projection space. When another fill holds space
needed by a logger group, the error's `is_backend_unavailable()` method
returns true. The caller can retry that group after the competing fill
releases its reservation.

`priority_logger_batch_limit` counts logger rows rejected at the configured
logical limit. `priority_logger_heap_limit` counts rows whose conversion
would exceed the entire projection pool. In either case, the error's
`is_bad_request()` method returns true.
Reduce the group or adjust the corresponding limit before retrying.

`best_effort_slot_bytes` and
`priority_slot_bytes` count rows refused for lack of slot space. The
priority count also includes logger groups that exhaust encoder space or
cannot fit both the projection and its encoded frame in the slot.

`priority_format_limit` counts logger rows refused at a fixed encoding limit,
including the 64 MiB ceiling on uncompressed typed metadata. A larger slot
cannot raise a format limit. Split the group or reduce the oversized row.
When a limit rejects a fill, the first reported cause counts every row in
that fill, including the invalidated prefix. These counts are subsets of
`writer.stats().refused`.

Use `writer.loss_stats(signal)` to break down losses by signal, priority
and reason. For example, if a span takes a slot and a log in the same
priority fill reaches a full owner, both `TelemetrySignal::Traces` and
`TelemetrySignal::Logs` gain one `admission.priority_full` row.
A failed push counts once. Further calls on that rejected fill and
discarded caller-owned fills add no rows.

Invalid input, such as a tenant mismatch, counts under `priority_input`
or `best_effort_input`. Other failures outside admission pressure use
`priority_internal` or `best_effort_internal`. After enqueue, check
`priority_export` and `best_effort_export` for each receipt reason.
For example, `best_effort_export.preempted` counts displaced rows for
that signal even when the caller drops the receipt. Pending, confirmed
and unknown rows stay outside these counters.

Typed log and metric inputs follow the typed span limit of 64 nested
arrays or maps per value. This includes the log body, all record, resource
and scope attributes, metric metadata and filtered exemplar attributes.
The outer attribute list does not count. A deeper value rejects the whole
fill before size accounting or fingerprinting and consumes no offsets.
`priority_nesting` and `best_effort_nesting` include any rejected prefix.
The snapshot source checks its resource attributes at construction,
before it can observe or count points.

Repeated references count once per occurrence in the encoded record and
in slot accounting. Before routing, the writer checks whether even the
element storage and string bytes can fit. The check includes resource
entity references and every identifying and descriptive key, even when
entities share their key lists. It uses the largest potentially available
slot, deducting heaps retained by earlier rows. Direct log and metric
fills check retained capacity before reserving routing space or hashing.
An oversized log without a trace ID therefore returns a bad request
even when other fills hold every projection grant. The slot byte counter
includes the rejected fill. A log that fits can still receive a retryable
availability error until a grant is released. Final admission checks
the actual owner and its other charges.

The typed span and snapshot constructors run before a slot is known.
They check a lower bound on the expanded MessagePack size against the
uncompressed sidecar ceilings of 256 MiB for spans and 64 MiB for metrics.
A constructor refusal has no associated writer or row counter.

Check the depth while constructing native values, before wrapping another
array or map. The writer borrows these inputs so it can refuse an invalid
tree without dropping it. Rust drops the producer's original tree
recursively, including a temporary passed by reference. For an already
constructed, excessively deep tree, the producer needs a nonrecursive
release path for its representation. Normal drop can overflow its stack.

The limit bounds recursion in size accounting, routing and serialization on
the producer and reader stacks. A byte limit alone permits long chains of
small containers. The separate MessagePack decoder limit rejects the
1,024th nested sequence. A map value adds a sequence for its entries and
another for each nested attribute on the path. The surrounding record also
uses sequences, so the wire limit varies by field. Increasing a slot size
cannot make an excessively deep value readable.

Batch rows within the latency budget. Frequent small flushes create more
catalog versions per row. While old readers can still use those versions,
their metadata can exhaust the writer's catalog allowance even when slots
are free. Monitor refusals before using a sustained high flush rate.

Open a separate reader on a fresh path with the same shard and logical
partition counts. The `Reader` profile controls memory use.
[`is_read_only()`](#resuming-an-archived-writer) reports whether the local
source must stay read-only to preserve selected checkpoints. A newly initialized
archive has no rows, so its zero offsets match an empty local source and
the flag can be `false`. Once any partition has selected data, a fresh source
is behind the archive and the flag becomes `true`. In both cases keep the
reader dedicated to queries and leave producers and retention maintenance
disabled. The [loopback test](../../tests/object_writer.rs) starts the reader
after the writer exits and checks logs, spans and metric points.

### Checking a signed publication on Amazon S3

The [opt-in Linux tests](../../tests/object_writer/live_s3.rs) make billable
HTTPS requests. Use an exclusive, disposable general-purpose bucket with a
dot-free name, public access blocked, encryption at rest and versioning never
enabled. Set `SHARD_TELEMETRY_S3_TEST_BUCKET` and
`SHARD_TELEMETRY_S3_TEST_REGION` explicitly. Remove endpoint, proxy and
other client overrides, including container credential settings. Leave
`ST_S3_PUBLISH_TIME` and `ST_S3_VERIFY_TIME` unset. Use short-lived AWS
environment credentials, web identity or an instance role with permission
to check bucket versioning, list multipart uploads and list, get, put and
delete objects under the run prefix. Keep the prefix private and unique.

```sh
export SHARD_TELEMETRY_S3_TEST_DISPOSABLE=1
export SHARD_TELEMETRY_S3_TEST_PREFIX="object-writer/$(tr -d - </proc/sys/kernel/random/uuid)"
cargo test --locked --all-features --test object_writer -- \
  --ignored --exact live_s3::signed_roundtrip --nocapture --test-threads=1
```

The writer has unwritable working, home and temporary directories. A fresh
reader uses its own temporary directory after the writer exits. The test
checks one selected group per signal with retries disabled on the writer.
It verifies each log's partition, offset, timestamp, message and trace and
span IDs, plus the complete span and gauge.
It does not simulate an outage or measure throughput.

To check restart and replay, keep the same disposable bucket settings and
generate a **new prefix** for the [recovery test](../../tests/object_writer/live_s3/recovery.rs).

```sh
export SHARD_TELEMETRY_S3_TEST_PREFIX="object-writer/$(tr -d - </proc/sys/kernel/random/uuid)"
cargo test --locked --all-features --test object_writer -- \
  --ignored --exact live_s3::signed_recovery --nocapture --test-threads=1
```

The test verifies the selected objects in S3, then kills the writer before
the application consumes its receipt. Two fresh processes resume in sequence.
The latest owner rejects a changed batch and replays the original ID without
creating new packs. The previous owner must refuse a stale submission. An
independent reader checks all ten rows. Interrupted uploads and lost HTTP
responses are separate fault cases covered by the loopback suite.

Only a verified run with an exact inventory of settled transactions can
start conditional deletion. The test deletes ownership markers last.
A failure can leave objects behind. Preserve
the prefix for reconciliation under [Interrupted publications](#interrupted-publications)
and use a new run ID for any retry. The test never deletes the bucket.

## Bounded embedded recent history

The optional [Eden Logger adapter](eden-logger.md) accepts producer-local
batches with declared arguments and ordinary logs. It uses one bounded
worker and reports local WAL or indexed delivery per submission.

An embedded runtime can retain an exact recent window for local decisions while
the central telemetry service continues to receive the normal durable stream.
Enable the crate's `fast-telemetry` feature for the direct snapshot bridge.
Both the local and S3-only writers take a `fast-telemetry` 0.11.0 runtime.
New distribution points use upper-inclusive scale-zero buckets. A value
of 1 maps to index −1, 2 to index 0, and 3 and 4 to index 1. The source
provides bucket bounds, so the bridge leaves the observed minimum and
maximum unset.

On upgrade, distributions start new series with the scope attribute
`fast_telemetry.distribution.layout=otlp-scale-0-v1`. This keeps old and new
bucket definitions in separate lifetime rollups. Both histories are queryable.
Allow space for one additional lifetime series per existing distribution.
Keep the two layouts separate when aggregating by bucket. Counters, gauges
and explicit histograms keep their existing series identities. The local
policy has independent RAM, SSD and time bounds.

~~~rust
use std::sync::Arc;
use std::time::Duration;
use fast_telemetry::{Runtime, RuntimeConfig};
use shard_telemetry::{
    EmbeddedEvictionPolicy, EmbeddedTelemetryConfig, EmbeddedTelemetryRuntime,
    FastTelemetryConfig, FastTelemetryExporter,
};

let embedded = Arc::new(EmbeddedTelemetryRuntime::open(
    EmbeddedTelemetryConfig::bounded(
        "/var/lib/my-app/telemetry",
        Duration::from_secs(15 * 60),
        EmbeddedEvictionPolicy::Delete,
    )
    .with_storage_budgets(256 * 1024 * 1024, 8 * 1024 * 1024 * 1024),
)?);
let metrics = Runtime::new(RuntimeConfig::default());
let exporter = embedded.attach(|| FastTelemetryExporter::new(
    metrics,
    Arc::clone(&embedded),
    FastTelemetryConfig::new("device", "my-app").with_max_series(10_000),
))?;
embedded.mark_ready()?;
let maintenance = embedded.spawn_maintenance(Duration::from_secs(60))?;
~~~

Drive `exporter.export_once()` at `exporter.interval()` and retain the built-in
maintenance handle until shutdown. Alternatively, call
`embedded.compact_retention()` from a host scheduler. Queries against the
embedded runtime are immediately clipped to the configured recent window.
Complete groups beyond the time or local payload budget are removed
oldest-first. `embedded.storage_health()` reports complete logical and
allocated directory bytes, rollup bytes and series, WAL payload bytes, index
backlog, retention failures, quota headroom, and the last successful
maintenance time.

Stop producers and the maintenance worker before calling `embedded.drain()`.
It waits for admitted writes and flushes the store. After a successful drain,
the runtime stays in `Stopped`. Concurrent and later calls return successfully
without another flush. If the flush fails, the runtime stays in `Draining`
and refuses new writes. Resolve the error and call `drain()` again.

### Snapshot sizing

Keep the exporter on a background thread. Applications still update their
original fast-telemetry handles. The exporter refreshes its scope list when
the registry grows and checks each descriptor against the current scope,
label names and values, instrument kind, unit and help text before reuse.
Concurrent export attempts return a report with `skipped_busy`.

Set `with_max_points_per_export` to bound a single visit and `with_max_series` to
bound distinct identities over the exporter's lifetime. A rejected series
does not build its histogram buckets. The exporter keeps its typed vector
capacity and descriptors for the next snapshot, and clears sampled values on
success and error. A subsequent export reads fresh cumulative values. Use the
same explicit timestamp only when retrying the same observation. Budget the
host registry, exporter and labels separately from the embedded store.

## Retention and correlation

The durable store preserves separate log, trace, and raw metric retention
windows when `DurableTelemetryConfig.retention` is `None`. An explicit global
window overrides all three signal windows. Reads enforce these windows before
optimized owner queries; trace retention uses the span end time, including
spans that begin before the cutoff. Events and links follow their parent span,
and exemplars follow their parent metric point. Maintenance removes complete
expired signal groups and safely checkpoints their WAL offsets; restart keeps
the same windows. Retention requires a recovery journal or immutable object
tier. Lifetime metric rollups keep their separate aggregate semantics.
When lifetime rollups are enabled, both object-backed WAL reclamation and
time-based physical retention keep metric source batches until their rollup
checkpoint is persisted. An indexed append arriving after a flush's rollup
snapshot remains available for the next checkpoint, including after restart.

Correlation lookups enforce the requested tenant in both navigation indexes
and cold log reads, including when tenants share a partition, trace ID, or label.
Correlation event-time bounds are inclusive for every signal, including logs
that carry only compatibility fields.

An embedded RAM budget disables the optional retained correlation navigation
postings and identity caches. Correlation lookups then match exact typed signal
records in the resident indexes and object tier, including logs, span links and
metric exemplars. This retains query results while trading additional lookup
and decoding work for lower retained memory. Stores without a RAM budget keep
the default navigation policy; `DurableTelemetryLimits.correlations` can select
an explicit policy or disable navigation independently.

## Embedded memory profiles

Choose the eviction destination and partition counts first. For an embedded
device sending data to S3, use `config.with_memory_profile(EmbeddedMemoryProfile::Writer, 256 << 20)`.
For a service that primarily reads the archive, choose `EmbeddedMemoryProfile::Reader`.
Call `config.memory_plan()?` before opening to inspect the aggregate byte limits.
Both profiles keep separate write capacity when queries reach their limits.

| Component | Writer | Reader |
| --- | ---: | ---: |
| S3 buffers, when enabled | 1/5 of total | 1/12 of total |
| Catalog recovery and publication | 1/8 after S3 | 1/4 after S3 |
| Write queues | 1/12 of store | 1/24 of store |
| Three query work areas together | 1/8 of store | 1/4 of store |
| Signal heads | 3/4 of remaining component budget | 1/2 of remaining component budget |

S3 requires at least one 24 MiB window. A retry that shares a request body
keeps its original charge until the final owner drops the bytes. The store
allowance is what remains after publication and catalog reservations. The
component budget also excludes the queues, native resident data, append
scratch and query work. Dictionaries and caches use the remaining space.
The plan measures declared engine charges. Keep separate process headroom
for the allocator, thread stacks, transport internals and caller-owned data.
The default `Balanced` profile retains the prior split and leaves startup
sizing to the host.

## Core-local writers

Use the writer entry point to assign one physical core per index owner. The
following example admits up to four cores and 256 MiB of managed data in total.
Use a fresh directory, or keep the original shard and partition counts.

```rust
use shard_telemetry::{
    EmbeddedEvictionPolicy, EmbeddedWriterConfig, EmbeddedWriterOptions, WriterPlacement,
};
use std::time::Duration;

fn main() -> Result<(), shard_telemetry::LokiApiError> {
    let options = EmbeddedWriterOptions::new(
        256 << 20,
        WriterPlacement::Automatic { max_cores: 4 },
    );
    let config = EmbeddedWriterConfig::bounded(
        "telemetry",
        Duration::from_secs(3600),
        EmbeddedEvictionPolicy::Delete,
        options,
    )?;
    let plan = config.plan();
    println!("owners {:?}, managed bytes {}", plan.owner_cpus, plan.charged_bytes());
    let runtime = config.open()?;
    runtime.mark_ready()?;
    // Use the normal embedded append methods here.
    runtime.drain()?;
    Ok(())
}
```

Use `EmbeddedEvictionPolicy::OffloadToS3(s3)` to publish immutable groups.
The acknowledgement still covers the WAL and, when requested, local indexing.
S3 publication runs independently. The standard embedded constructors keep
their existing behavior.

On Linux, automatic selection takes the lowest permitted CPU in each
physical core, up to the requested limit of 1 to 64. With no verified
topology it falls back to one core. Without affinity support it uses a single
unpinned owner. To select specific logical CPUs use
`WriterPlacement::Explicit(vec![2, 5])` on a host where those CPUs are
permitted and belong to different cores. The list follows shard order. Each
index worker and its corresponding submission worker run on the selected
CPU. A worker processes only its own partitions. The application's own
threads and the shared WAL and network dispatchers keep their placement.

The default reserve per owner is five times 256 KiB. Four slots cover filling,
queued and outstanding data together. The fifth allowance covers encoder
scratch. Four owners reserve 5 MiB, leaving 251 MiB for the Writer profile
above, including its S3 buffers. These are budget reservations. Opening a
writer does not preallocate 256 MiB. Check `writer_plan()` on the runtime
for the applied limits. A single slab must fit the smallest of the WAL batch,
signal request and encoded block limits after RAM and SSD sizing. Reduce
`slab_bytes` if any of those limits is smaller than 256 KiB.

### Submitting typed batches

Call the same embedded append methods from your exporter. A call checks out
one reusable slot on each owner it touches. Each slot holds the owner's
partition groups, typed rows and, once encoded, their WAL buffers. Logs keep
their trace or resource route, spans stay grouped by tenant and metrics
stay grouped by series. Each group preserves input order. A partial batch
is submitted immediately, even when all other cores are quiet.

To fill a slot directly, start with `let mut batch = runtime.writer_batch("demo")?;`
and pass owned records to `batch.push_log(event)?`, `batch.push_span(span)?`
or `batch.push_metric(point)?`. Call `batch.submit(true)?` for an indexed
local acknowledgement. This avoids a separate input vector. Pushes use the
same tenant and a failed push discards the whole unsubmitted fill. Submit
the tail before shutdown. Dropping a batch never writes it.

A busy owner with no free slots returns an availability error before any
partition in the call is written. A batch exceeding an owner's byte ceiling
must be split by the producer. Allow room for the typed vectors, their
referenced data and the encoded frame with its live index sidecar. Reused
vector capacity counts toward the ceiling. The encoder also checks the
space for layout tables, intermediate binary metadata and compression
output. A record that fits as a string can still exceed this allowance when
split into terms or expanded into a binary representation. Each slot
must be at least 1 KiB. Larger slots may be required by the signal codec.
Stop producers and join exporters before calling `drain()`.
The usual per-partition durability and failure rules apply after admission.

When using the `eden-logger` feature, `EdenLogger::start_per_owner` returns
one queue per selected CPU. Give each producer its corresponding handle and
register its templates on that handle. Use
`EdenLoggerConfig::owner_buffer_bytes(limits, owners)` for the combined
caller-owned pool. It divides the batch count among queues and includes all
template registries. Keep tenant-wide batch IDs unique. Settlement is FIFO
within a queue and callbacks can overlap across queues. Use
`EdenLogger::start` if the application needs one ordered callback.

With `fast-telemetry`, attach one exporter to the source runtime. It visits
each scope once and routes the collected points with cached series identities.
The recording path stays independent of storage and the number of owners.

Ownership transfer keeps the original string, byte and typed vector
allocations across dispatch. Normalization can add metadata. The typed
codecs append new bytes directly to the WAL frame. The owner fills in its
length and checksum in place and passes the buffer to the WAL. The live
index context moves separately. S3 upload happens after local
ingestion and has its own queue and memory budget.

For an existing layout use `EmbeddedWriterConfig::from_config(config, options)`
with the original shard and tenant partition counts. CPU IDs can change on
restart. Changing the partition count would change routing. A host with
insufficient cores must use the ordinary runtime with the original topology
or restore capacity. The core-local writer refuses a mismatch before it
accepts data.

## Reading published logs

For an unlimited log projection across multiple partitions, the store can
overlap reads and decoding on up to four workers. Timestamp bounds still
prune frames before the reader joins adjacent ranges. A single available
thread or an insufficient query allowance keeps the scan serial.
Partitions with unpublished data on the same shard take turns using its
read slot. Fully published partitions can overlap even on one shard.

Both memory profiles fund these workers from query work alone. Each active
worker reserves capacity for encoded data, control data, decoding,
restoring append order and one output batch. Shared cache limits and the
publication reserve stay unchanged. A slow callback holds its batch until
it returns. A second parallel scan can receive a capacity error when all
workers are busy. Returning an error cancels the scan and releases its
workers before control returns to the caller.

Partition discovery, total counts, filtered counts and grouped counts
wait for every stripe that accepted the request. If one stripe fails, a
slow sibling can delay the error. An immediate retry can reuse the slots
from the failed request. Stripes that rejected the request owe no reply.
Bounded writers skip the tenant discovery cache. Legacy readers release
the cache lock before dispatch and discard a cache fill if an append
invalidates it during discovery.

## Log publication

The shard owner seals a complete append prefix at the byte target, at
the frame limit, or when the next append would exceed either hard limit.
An append that cannot fit by itself fails before the WAL write. Profiled
stores also reserve half of each partition's log work allowance for incoming
data. The charge covers encoded bytes, structural data, index work and
descriptors. The other half triggers publication as it fills.
If the unpublished recovery journal exceeds a newly reduced work limit,
opening the store fails before decoding the next frame. Reopen with the
previous allowance and drain the store before reducing the limit.

`ObjectTierConfig::log_seal_interval` defaults to 30 seconds. The first pending
append sets a deadline. Later traffic cannot extend it. The owner checks
deadlines between commands and wakes when idle. An active storage operation
can delay a seal. A failed timed publication retains the pending prefix and
schedules a retry after one second. Explicit flush and runtime drain also
seal partial packs. Indexed acknowledgement retains its original meaning.
Use a successful drain to confirm publication of the tail before shutdown.

During a background upload, later writes to that partition wait in their
existing queue slots. The owner can serve reads and apply writes to other
partitions until the next flush, retention pass or offset snapshot. Completed
uploads wake the owner even when the write queue is full. A healthy upload
does not count as a failed delivery. Full queues still apply backpressure,
and an actual publication failure remains visible in the publication stats.

### Small log appends

A bounded writer can combine consecutive small appends at publication.
Each run stays in one partition and tenant with contiguous offsets. For a
single cohort the writer combines up to 256 rows and 64 KiB of matching
structural input. When submissions interleave cohorts, even one event at a
time, the writer can combine up to 1,024 rows and 256 KiB of input into one
frame per cohort. The complete run must fit the reader's reorder window.
The planner charges the expanded records, including each occurrence of a
repeated field. A smaller on-disk dictionary cannot increase that allowance.
It also checks the encoded and expanded sizes of the complete query index.

The writer checks every original offset and preserves each event's resource,
scope, field types and cohort. The WAL and selected checkpoint are unchanged.
The owner retains the source frames until publication succeeds. It keeps the
old representation when a candidate exceeds the work budget or fails the
size comparison. Large source frames keep their original boundaries.
If a flush combines appends during a scan, the next pull skips offsets the
scan has already returned and excludes events written after it opened.

### Upgrading readers and writers

Install 0.27.0 or later on readers, recovery hosts and repacking workers
before enabling 0.27.0 writers or repacking existing groups. A writer or
repacker can publish [mixed log summaries](../architecture/compression.md#exact-log-aggregates)
in a `SLTQIX5` index. Older readers will reject that index. Updated readers
can use all five index versions together. No migration is required. After
the first mixed index is published, keep a compatible reader during a
rollback or restore a separate snapshot and reconcile subsequent writes.

Install 0.11.0 or later on readers and recovery hosts before starting a
0.11.0 writer. The writer can add [exact log aggregates](../architecture/compression.md#exact-log-aggregates)
to a `SLTQIX4` index. This reader also opens earlier indexes without a
rewrite. Earlier readers cannot open the new indexes. A rollback needs
a compatible reader or a separate snapshot and reconciliation of later writes.

Install 0.10.0 or later on all readers and recovery hosts before starting a
0.10.0 writer. Older readers cannot interpret a `SLTQIX3` log pack. New
readers accept earlier packs alongside [typed pages](../architecture/compression.md#typed-log-pages)
in the same catalog. No rewrite or external dictionary is needed. Keep a
compatible reader or restore a separate pre-upgrade snapshot and reconcile
subsequent writes before rolling back.

Install 0.7.0 or later on every reader and recovery host before upgrading
an embedded writer to 0.7.0. The writer publishes [compact group manifests](../architecture/tiered-storage.md#compact-group-manifests)
for all signals. Readers can open earlier JSON groups in the same catalog.

Since 0.6.0, bounded owners can share log template literals across frames
in the existing query index. New readers handle both `SLTQIX1` and `SLTQIX2`,
including a mix of packed and original frames after restart. The WAL,
acknowledgement boundary and object count are unchanged.

A pre-0.6.0 reader cannot open a pack that uses `SLTQIX2`.
See the [format and limits](../architecture/compression.md#pack-local-log-templates).

## Query work limits

RAM-budget mode also supplies `DurableTelemetryLimits.native_query_work`.
Its `NativeQueryWorkLimits` declare per-owner ceilings for encoded blocks,
decoded sidecar/variable-value bytes and rows, control objects, distinct winners, and cumulative
winner materialization. By default each byte fragment is derived from one sixteenth of
the store's RAM allowance divided across configured physical owner stripes; adding
logical partitions does not multiply that allowance. Cache chunks/read bounds
follow these ceilings. Cold native queries visit one catalog page, manifest and
block at a time. Correlation pages retain the smallest exact references across
all candidates, including later-published groups with earlier offsets.
Checked log queries also traverse groups and frames lazily, keeping an admitted
top result set in the requested offset or timestamp order. They preflight
compressed query-index expansion, structural rows and typed metadata expansion,
and avoid retaining parsed log frames or posting caches. Exact typed correlation
filters continue across bounded pages, so a string identity cannot consume the
limit for an integer identity. Compatibility-field lookups propagate the same
capacity errors.
Native tenant-partition discovery follows the same lazy control admission and
does not retain tenant-partition caches under the work policy. Its aggregate
counts remain exact and independent of a response page's winner limit.

Winner accounting streams MessagePack into a byte counter rather than creating
another encoded payload. It charges serialized deep payloads and concrete
row/key headers before insertion, including replacing older logical versions;
shared payloads are deliberately charged repeatedly. The merged owner results
have an aggregate ceiling derived from the owner count. These are conservative
work/materialization limits, not allocator measurements or a process RSS quota.
A block, sidecar, winner set or result that exceeds its declared ceiling fails
with a query-capacity error instead of returning an incomplete successful page.
Bounded decoding also rejects sidecar frames whose content size cannot be
verified. Stores with no work policy preserve their existing decoding and query
behavior. An explicit work policy requires disabled retained correlation
navigation. Additional scan latency, startup/publication state, allocator
overhead and process memory still require operational qualification.

`with_max_ram_bytes` requires a local or S3 immutable object tier. A recovery
journal alone cannot release sealed trace and metric payloads from resident
storage. Configurations that omit the RAM budget preserve their existing
journal-only or memory-only choices.

With an S3 tier, `with_max_ram_bytes` first reserves publication capacity for
at least one 24 MiB worker window. The remaining allowance determines the store's
resident, append, and query limits. An embedded runtime refuses a budget that
cannot fund both publication and local storage before opening the store.

## Background S3 publication

An embedded S3 writer sends sealed groups to one pool shared by every shard.
With `EmbeddedWriterConfig`, the selected core's index worker combines
adjacent compatible log frames, compresses columns and seals the payload.
The exporter sends the ordered slices of a log, metric or trace pack as
one request body. Original frames share their resident storage. Newly
compressed frames transfer ownership of the encoder allocation. A pack
that fits skips the local payload file, its checksum read and its upload
read. The index and any recovery files are still staged on disk.

The writer reserves space for the chunk handles and any retained encoder
capacity before handing off a pack. If the next frame exceeds the grant,
it writes the existing prefix and all remaining frames to the usual file
in order. The same file path serves cache warming and custom stores.
Writers without placement continue to stage on the uploader. These paths
use the same wire format, checksums and catalog selection.

When a partial log group comes due, the placed owner may process up to
four ready apply commands first per timer turn. Each command can contain
multiple appends. The owner leaves a blocked partition in its queue slot
and never passes a flush barrier. It can seal one follow-up group per
completion turn. Explicit flush and shutdown drain the remaining work.
While a pack is in flight the stripe can answer queries using the previous
catalog and the same resident bytes. Other partitions can make progress. The stripe installs
each new catalog root before releasing its resident prefix. Only one job
per partition can be outstanding on that stripe. Embedded S3 writers default
to at least three durable sink dispatchers so a single shard can serve
independent signals. With placement and multiple owners, the writer uses
a power-of-two dispatcher count covering the selected cores (at least four
for S3). This keeps the first partition of each owner on a distinct
dispatcher within each signal. Additional partitions and different signals
can still share a dispatcher. An explicit dispatcher count takes precedence
for writers without placement.

With a RAM limit, the pool uses the existing S3 reservation. Half pays for
request bodies, one quarter for handoff bookkeeping, staged descriptors,
retained compression output and metric checkpoints, and one quarter for
packing scratch. Each uploader
gets one transfer lane. Placed owners divide scratch by the maximum number
of admitted jobs so all can seal concurrently within the same reservation.
Other writers divide it by worker count. The worker count is limited by 24 MiB per
worker, the partition count across signals and a ceiling of 16. Without a
RAM limit the runtime defaults to 64 MiB per physical shard for up to four
workers. The host must still budget for the rest of the process.

- At startup, a placed writer checks that the handoff budget can cover
  one full group of block descriptors, handles and a metric checkpoint.
  If it cannot, lower `max_blocks_per_group` or increase the RAM limit.
  Each job may use the rest of its share for the in-memory payload. It
  releases any unused allowance when sealing finishes.
- The shared queue admits up to two jobs per worker, including running jobs
  and completions waiting for their owner. Payloads stay charged to resident
  storage. A second cap limits the bytes referenced by those jobs to the
  larger of the maximum group size and half the S3 reservation.
- A payload fitting its transfer lane (up to 56 MiB) uses one create-only
  PUT. Larger payloads use 8 MiB parts and a possibly shorter final part.
  A part boundary may split a frame into two views of the same allocation.
  The worker waits for the provider to release the request body, including
  retry handles, before reusing its capacity. A partially failed attempt
  retains the indexed boundary. Encoding, the WAL and network transport
  each still have their own work and memory costs.
- When capacity runs out the sink returns backpressure. The durable source
  retains the pending transaction. Once storage recovers the sink retries
  the same boundary without indexing it twice. A quiet log partition retries
  its timed seal after one second. If a response is lost after catalog
  selection, the retry confirms the original group before retiring its
  rows. Later appends stay separate. Cleanup failures after selection
  leave exact object keys for the next cleanup pass.
- The owner snapshots metric accumulators as part of sealing. Beyond
  1,024 series per partition it uses a spool file and sorts at most
  16,384 series keys at a time. The extra scans and local file I/O trade
  CPU time for bounded snapshot memory. The restart budget and index
  size limits still apply.

A successful local WAL append can precede remote visibility. A caller using
`wait_for_index` also waits for any publication triggered by that boundary.
Small partial groups can still be resident. Use `drain()` for a confirmed
flush of the tail. `runtime.publication_stats()` returns the current and peak
job count, referenced payload bytes, handoff charges, backpressure count,
published groups and failed attempts. A local-only store returns `None`.

## S3 request limits

Standalone S3 callers can opt into `S3ObjectStore::open_with_limits` with
`S3ObjectStoreTransportLimits` to set HTTP request/connect timeouts and provider
retry count/window. Existing config struct literals and constructors retain their
environment behavior; the opt-in policy preserves other proxy/TLS/client settings.
These per-request controls do not bound credential refresh, queue waits or an
entire upload. Retain ownership until each synchronous call actually returns. See
[the transport contract](../architecture/evidence-dataset.md#explicit-s3-transport-policy) for
retry, credential and late-success boundaries.

## Append and resident limits

RAM-budget mode supplies `DurableTelemetryLimits.native_resident` as well.
For store allowance `R` and the sum `N` of logical trace and metric partitions,
`NativeResidentLimits` reserves `R/4` for sealed payloads: each uniquely owned
partition has ceiling `G = R/(4*N)`. The native publication target and encoded
append ceiling are at most `G/4`; later group/request overrides cannot enlarge
these effective ceilings. Each completed bounded append seals its partition
before evaluating the publication threshold. Actual encoded sealing checks
the ceiling before removing heads. A failed publication keeps its indexed
boundary for an identical retry, so retries do not add another sealed copy.
Other partitions have independent finite allowances.

Decoded append work is derived from `R/(16*physical_owners)` and capped by the
native head allowances. Record counts, declared decompressed sidecars and log
structural bytes, and cumulative serialized record/header charges are checked
before WAL admission. This owner allowance lets ordinary multi-source metric
metadata use more than a tiny fraction of one logical partition's encoded
allowance; compressed expansion that exceeds it fails admission. The builder
reserves separate preflight, owner decode and decoded validation-cache charges,
in addition to query work and queues, before allocating heads/dictionaries/caches.
These are finite declared encoded/materialization charges. Allocator/RSS,
startup metadata and transport concurrency still require measured qualification.
Unbudgeted configurations retain their existing append, sealing and group policy.
Enabling a resident policy does not rewrite existing WAL or immutable blocks.
An over-budget persisted input fails closed when bounded reopen/replay or query
decoding reads it; existing data must be qualified against the new ceilings.

Normalized in-process calls reject oversized input with `LokiApiError::is_bad_request()`
before dispatching any partition or reserving a retry identity. Each exact encoded
STEL envelope must fit the engine's append ceiling, and their combined bytes must
fit `signals.max_otlp_request_bytes`. This normalized-data ceiling is separate
from the original decompressed OTLP transport body. With a resident policy,
HTTP body/gzip limits and OTLP/gRPC decoding also clamp to the effective native
input ceiling before protocol decoding. Store and embedded runtime
`maximum_append_bytes()` expose the conservative single-envelope ceiling; native
transport adapters must also enforce their own complete encoded-frame ceiling.

## Offload and rollups

Use `EmbeddedEvictionPolicy::OffloadToS3` to preserve full raw history.
Give each writer its own S3 catalog prefix. A group becomes authoritative
when the writer confirms its catalog selection. Cache fills never trigger a
remote read or change the outcome of that commit.

### Resuming an archived writer

Keep the writer's local data directory and its archive together. Stop the old
writer before restarting with the same directory, prefix and partition layout.
Opening a store compares the local next offset and batch number with the selected
checkpoints for logs, spans and metrics. A valid local tail replays before the
store accepts new data. These checks use recovered metadata and add no S3
requests to ingestion.

Call `runtime.is_read_only()` after opening and before attaching exporters.
If even one partition is ahead of the local source, the entire store opens for
queries only. You can mark it ready, query published records and drain it.
Appends, Fast Telemetry exporter creation and retention maintenance return a
recovery error. Lifetime rollup queries use only the saved local summary, which
can be older than the archive or empty. This applies to all memory profiles.
The Reader profile can still write when the original source is intact.
Catalog discovery leaves pending transactions intact. A detached reader
can open a selected log catalog while a publisher stages its next version.
Expired root and page references require no extra requests on a detached
reader. A writable store retries exact-key cleanup on flush, publication or
retention. Use the original writer to finish cleanup after an interruption.
The standalone server also
keeps detached readers available with retention enabled. Queries respect the
time window while scheduled flush and physical retention tasks stay off.

Restore the matching local directory and reopen to resume writes. If it is
lost, keep the old archive for reads and start a separate writer with a new
directory and unused prefix. Never reuse an unrelated directory with matching
offsets. These counters cannot identify the original writer or coordinate
multiple writers on one prefix.

### Optional log repacking on a detached reader

Upgrade the edge writer and all readers to a release supporting repacking,
and check [log index compatibility](#upgrading-readers-and-writers) on
every recovery host. Leave repacking disabled on ordinary readers. For one
maintenance reader, use an independent data directory, a bounded memory
profile, and an archive adapter with conditional writes. Configure
`object_tier.retirement_grace` on all publishers to exceed the longest
time any other process keeps a catalog snapshot, including idle time.
Reopen those readers within the grace window. A local store defaults to
zero grace and requires an explicit positive value for this operation.

With a ready `Arc<EmbeddedTelemetryRuntime>` named `reader`, start one
worker and keep its handle until shutdown. These example prices are
deployment assumptions. Set the request charge to cover your highest
logical object operation, including multipart transfers, retries and
encoding overhead, in equivalent bytes of scan work.
Choose a conservative estimate of the remaining useful lifetime. Set
`minimum_billable_object_bytes` to the storage class minimum for each object,
such as `128 * 1024` for a 128 KiB floor. Its default of zero uses actual sizes.

~~~rust
use shard_telemetry::LogRepackPolicy;
use std::time::Duration;

let worker = reader.spawn_log_repacking(
    Duration::from_secs(60),
    LogRepackPolicy {
        minimum_scans: 12,
        request_cost_bytes: 16 * 1024,
        minimum_billable_object_bytes: 0,
        retention_horizon: Duration::from_secs(24 * 3600),
    },
)?;
// Serve queries and sample worker.log_repack_stats() during operation.
worker.shutdown()?;
reader.drain()?;
~~~

The worker uses the detached reader's idle append allowance. It samples
up to 32 groups from successful multi-frame payload reads. Queries add
no object requests or encoding. A tick tries at most one group and defers
under scan, backlog or disk pressure. An interrupted trial that already
read the group needs fresh observations to justify another attempt. Shutdown
signals the worker to skip unclaimed trials and waits for any publication
already in progress. The worker drops samples on restart,
rejects stale generations and leaves ingestion and retention disabled.
Only this worker needs mutation access on a detached reader. Check
`log_repack_stats()` for skipped trials, failures, successful publications
and physical group bytes saved. Old copies occupy space until the writer
reclaims their exact keys after grace. See the
[repacking protocol](../architecture/tiered-storage.md#log-repacking)
for the cost model and publication checks.

### Upgrade and rollback

Before changing a pre-1.0 release, stop producers, drain and preserve the
old binary, configuration and a consistent backup of the local directory
and archive. Rehearse the candidate on an isolated copy with a separate
prefix. Verify known logs, metric values and trace IDs after two restarts
and check write continuity with the restored writer directory.

An older binary may be unable to read newer packs. To roll back, restore
the matching pre-upgrade state to an isolated location and reconcile any
writes accepted since the backup before switching traffic. A cold reader
with only S3 data cannot replace the writer's local recovery state.

### Cache warming and local rollups

The Writer memory profile skips optional SSD warming. Reader and Balanced
profiles can reuse the encoded page, manifest and verified local staging
files when space and uploader time permit. A queued export takes precedence.
A skipped fill means the first query may read S3. See the
[SSD cache guide](../architecture/tiered-storage.md#ssd-tier) for limits.

`query_lifetime_metric_rollups` returns a crash-safe, bounded-cardinality local
summary without reading S3 or expired raw records. Monotonic cumulative
counters and histograms are reset-aware lifetime totals; gauges retain their
latest value and lifetime minimum/maximum. Rollup persistence precedes reclamation,
so a rollup failure leaves the raw WAL in place. The configured byte limits
bound storage-engine state and steady-state local data; transient request/query
allocations, filesystem metadata, and one in-flight WAL/spool group require
operational headroom.
