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
restart.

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

fn publish(destination: S3ObjectStoreConfig, log: OtlpLogEvent)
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

    // In a service, return the receipt to an exporter and keep collecting.
    let status = writer.shutdown()?;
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

`push_span` and `push_metric` can share the same batch. Native producers can
pass a `DurableSpan` through `OtlpSpanEvent::from_durable` without encoding
an OTLP request. The writer preserves the typed fields and trace identity and
assigns a new shard, partition and offset. A failed push
invalidates the complete fill and releases its slots. With `eden-logger`,
`submit_logger` borrows an `EdenLogGroup` only through encoding. With
`fast-telemetry`, call `FastTelemetryObjectSource::submit_at` from the
host's export timer. The caller owns its metric registry and descriptor
cache. Use the source's series and point limits to bound this separate cost.

### Resuming a writer

Stop the old host, then call `ObjectWriterConfig::resume()` with the original
bucket, prefix and owner count. Physical CPU labels may change. The writer
recovers the next offsets and bounded retry records from each selected
catalog. It reads the last metric page, manifest and accumulator index when
present. It does not list the prefix or scan payloads. The writer starts
exporters only after conditional updates fence all partitions, including
ones with no data. `generation()` reports the resulting writer generation.

A new archive needs two setup PUTs per signal per owner, for the empty root
and its conditional `CURRENT` pointer. Restart replaces the three pointers
per owner without rewriting payloads. If rotation fails partway through,
readers retain the same selected data. Keep the old host stopped and retry
`resume()`. A generation can skip ahead following an interrupted rotation.

An absent pointer, missing ownership data or an uncertain checkpoint prevents
resume. Never silently fall back to creating a fresh writer. For archives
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
The affected lane stops publishing. Preserve its receipt and follow the
[retry procedure](#replaying-an-uncertain-batch) for keyed batches.
Blind retries of unkeyed data can duplicate records.
`flush()` waits for earlier submissions. Check `confirmed`, `refused`,
`unknown` and `pending` on the returned snapshot. Cumulative counters
also include refusals at fill time.

Use `plan()` to inspect the memory split. The budget covers the slots,
sealing and catalog work, retained upload bodies and configured transfer
windows across all owners. Caller data, completed receipts, thread stacks,
the allocator and provider internals require additional host memory.
`max_age` defaults to five seconds and measures the oldest admission.
An outstanding upload or retry can delay selection. When the owner runs out
of slots, producers get an error without waiting for S3. There is no spill.

Open a separate reader on a fresh path with the same shard and logical
partition counts. The `Reader` profile controls memory use.
[`is_read_only()`](#resuming-an-archived-writer) reports whether the local
source must stay read-only to preserve selected checkpoints. A newly initialized
archive has no rows, so its zero offsets match an empty local source and
the flag can be `false`. Once any partition has selected data, a fresh source
is behind the archive and the flag becomes `true`. In both cases keep the
reader dedicated to queries and leave producers and retention maintenance
disabled. The [loopback test](../../tests/object_writer.rs) verifies logs,
spans and metric points after restart.

## Bounded embedded recent history

The optional [Eden Logger adapter](eden-logger.md) accepts producer-local
batches with declared arguments and ordinary logs. It uses one bounded
worker and reports local WAL or indexed delivery per submission.

An embedded runtime can retain an exact recent window for local decisions while
the central telemetry service continues to receive the normal durable stream.
Enable the crate's `fast-telemetry` feature for the direct snapshot bridge. The
local policy has independent RAM, SSD, and time bounds:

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
