# Changelog

All notable changes to ShardTelemetry will be documented here. The project follows
Semantic Versioning after `1.0.0`; pre-1.0 releases may change unstable storage
and protocol interfaces when called out in release notes.

## [0.34.0] - Unreleased

The [S3-only writer](docs/guides/embedded-runtime.md#resuming-a-writer)
can resume on an empty device, fence earlier exporters and return the selected
offsets for a repeated batch. Readers keep the last selected generation during
interrupted uploads. Recovery reads bounded remote metadata. Use a
fresh archive when upgrading from the earlier experimental writer. Existing
archives remain readable and local WAL behavior is unchanged.

## [0.33.0] - Unreleased

Added an [experimental S3-only writer](docs/guides/embedded-runtime.md#writing-directly-to-s3-without-local-storage)
for logs, spans and metric snapshots. It uses bounded memory and reports
catalog selection per partition. Each writer needs a new archive prefix.
Dropping the writer or calling `shutdown()` starts a background drain.
Use `shutdown().wait()` for final counters and
share `ObjectWriterCapacity` to bound concurrent and draining writers.
When updating an experimental writer, pass `&log` to `push_log`, `&point`
to `push_metric`, `&span` to `OtlpSpanEvent::from_durable` and `&config` to
`FastTelemetryObjectSource::new`. The caller retains inputs on refusal.
Enforce the 64-container limit when constructing native values so the
producer can safely release them.
Local WAL configurations and immutable group formats are unchanged.
Upgrade readers before writers. Trace and metric catalogs can now use
versioned release markers and conditional selection fences. Interrupted
object uploads can retain [unsettled keys](docs/guides/embedded-runtime.md#interrupted-publications).

Use `best_effort_batch()` to leave capacity for important telemetry. Exporters
seal the classes separately and favor important batches. At capacity, queued
best-effort rows blocking priority work can receive a refusal before export.
Check the partition receipts and the `best_effort_preempted` row count.
Use `loss_stats(signal)` on the writer or shutdown handle for refusals and
snapshot drops by signal, priority and reason. The shutdown handle's
`wait()` now borrows the handle so final counts remain available.

The optional snapshot bridge now takes a `fast-telemetry` 0.11.0 runtime.
Update applications that pass a runtime to either writer to the same version.
New snapshots preserve the upper-inclusive histogram buckets and leave
unobserved distribution extrema unset. Distributions start separate series
so earlier bucket definitions remain readable without mixing lifetime totals.
Counters, gauges and explicit histograms keep their existing identities. ([#159](https://github.com/d-tietjen/shard-telemetry/pull/159))

## [0.32.6] - Unreleased

The [reader benchmarks](docs/benchmarks.md#reader-benchmarks) measure archive
startup, query processing, cache use and delivery under pressure. They check
each result against generated events and measure concurrent writer progress. ([#157](https://github.com/d-tietjen/shard-telemetry/pull/157))

## [0.32.5] - Unreleased

The [durability benchmarks](docs/benchmarks.md#durability-benchmarks) separate
local acknowledgements, restart, maintenance and archive visibility. They use
generated logs, temporary directories and a bounded local object store. ([#156](https://github.com/d-tietjen/shard-telemetry/pull/156))

## [0.32.4] - Unreleased

The [producer benchmarks](docs/benchmarks.md#producer-benchmarks) measure recording,
routing and encoding for logs, metrics and spans. They use generated inputs and
check the decoded results. Storage formats and runtime defaults are unchanged. ([#155](https://github.com/d-tietjen/shard-telemetry/pull/155))

## [0.32.3] - Unreleased

- The original SearchBench OTLP sender can report HTTP and body byte counts
  for each local request and reply. An offline check combines these counts
  with independent S3 observations before cost accounting.

## [0.32.2] - Unreleased

- Placed embedded S3 writers can send compressed log, metric and trace chunks directly from memory. The exporter keeps each allocation through retries and spills to the existing file format when the handoff budget fills.

## [0.32.1] - Unreleased

- Writers with core placement compact and stage groups on their owning
  shard before upload. Bounded write priority keeps quiet partitions moving.
  The existing WAL, acknowledgements and object layouts are unchanged.

## [0.32.0] - Unreleased

- Core-local writers now hand typed batches to dedicated submission workers
  through bounded reusable slots. Eden Logger can start a separate producer
  queue per selected core. Fast telemetry keeps one snapshot across all
  owners. Existing WAL, retry receipts and reader formats are unchanged.

## [0.31.0] - Unreleased

- Embedded writers can select physical cores under one memory limit and pin
  each index owner and its corresponding submission thread on Linux. The new
  writer entry point checks the recovered layout before accepting writes.
  The existing constructors, WAL and object formats remain compatible.

## [0.30.1] - 2026-12-28

This release includes the changes listed under 0.26.3 through 0.30.0.
Cold S3 readers can skip empty catalog partitions, and S3 counts can
overlap reads with decoding.

### Upgrading from 0.26.2

Upgrade readers, recovery hosts and repacking workers to 0.30.1 before
starting new writers or repacking data. Mixed log summaries can use
`SLTQIX5` indexes. Writers can also use `SLTQIX6` when you enable
[`declared-log-packs`](docs/architecture/compression.md#declared-log-pages),
which is off by default. Readers on 0.26.2 cannot open either format.

Keep the previous binary and a verified backup until the second successful
restart. To [roll back](docs/guides/embedded-runtime.md#upgrading-readers-and-writers)
after publishing either format, keep a compatible reader or restore a
separate pre-upgrade snapshot and reconcile later writes.

### Fixed

- [ShardStream 0.4.5](https://github.com/d-tietjen/shard-stream/pull/14)
  lets durable sinks resume replay after an aborted transaction and reach
  later commits. Ordinary reads still skip aborted records. The storage
  format is unchanged.

## [0.30.0] - Unreleased

### Added

- [Declared log pages](docs/architecture/compression.md#declared-log-pages)
  can share typed arguments with exact message reconstruction. Bounded
  publishers can opt in with `declared-log-packs`. The writer compares
  complete pack costs before publishing and retains the previous encoding
  on ties.

Upgrade all object readers before enabling the writer. Earlier versions
cannot open an index tagged `SLTQIX6`. The WAL and native transfer protocol
are unchanged.

## [0.29.0] - Unreleased

### Added

- [Bounded S3 counts](docs/architecture/query.md#planning-s3-counts) can
  overlap transfers and decoding. Each stripe chooses payload ranges from
  measured request and transfer times, within its existing read budget.
  Message-only counts reuse one reconstruction buffer. Existing archives
  and the order of returned rows are unchanged.

### Changed

- Cold reads publish [SSD cache entries](docs/architecture/tiered-storage.md#ssd-tier)
  without waiting for a file and directory sync per chunk. After a crash the
  reader may fetch those ranges again. Durable writes are unchanged.

## [0.28.1] - Unreleased

### Fixed

- [Bounded analytical scans](docs/architecture/query.md#disconnected-readers)
  stop pending S3 reads when the client disconnects. Read capacity remains
  charged until the workers and response buffers have settled.
  [#141](https://github.com/d-tietjen/shard-telemetry/pull/141)

## [0.28.0] - Unreleased

### Added

- Optional [S3 reader observations](https://github.com/d-tietjen/shard-telemetry/blob/main/scripts/searchbench-shardtelemetry/read-profile.md)
  separate startup, individual scans, abandoned work and shutdown. Each request
  can report transport timing, frame selection and Linux worker CPU without
  recording object names or query contents. The storage format is unchanged.

## [0.27.0] - Unreleased

### Added

- Counts and grouped log queries can use [template summaries](docs/architecture/compression.md#exact-log-aggregates)
  when an immutable frame also contains raw messages. Only unresolved
  layouts need exact row checks. A fully resolved frame needs no payload read.
- [Upgrade readers and recovery hosts first](docs/guides/embedded-runtime.md#upgrading-readers-and-writers).
  Mixed summaries use the new `SLTQIX5` query index. Existing archives can
  still be read without a rewrite.

## [0.26.5] - Unreleased

### Changed

- Fresh S3 readers can skip empty catalog partitions using bounded
  [catalog discovery](docs/architecture/tiered-storage.md#cold-reader-discovery).
  Custom endpoints use exact keys by default. Embedded callers can opt in
  when the provider guarantees consistent listing. The SearchBench adapter
  records listing pages separately from object reads.

## [0.26.4] - Unreleased

### Fixed

- The upstream offload integration test now checks both log and metric
  checkpoints after delivery and restart. It also checks that retransmitting
  a previously selected metric leaves one durable sample.

## [0.26.3] - Unreleased

### Changed

- Indexed writes now wake the ShardStream 0.4.4 worker that owns their
  partition. An available checkpoint can complete before the background
  batching timer expires. Asynchronous writes retain their batching window
  and retries retain their backoff. WAL durability, index visibility and
  S3 publication remain separate. Storage formats and public APIs are unchanged.

## [0.26.2] - 2026-12-17

Upgrading from 0.9.5 also brings the previously unreleased changes listed
under 0.9.6 through 0.26.1. Writers now stay ready when an in-flight append
delays source reclamation [#136](https://github.com/d-tietjen/shard-telemetry/pull/136).

### Fixed

- Narrow log queries now skip unrelated catalog pages and groups during
  partition discovery. A cold reader can find a tenant without counting its
  entire archive. Log counts and storage formats are unchanged.
  [#135](https://github.com/d-tietjen/shard-telemetry/pull/135)

## [0.26.1] - Unreleased

### Fixed

- Keep the writer ready when an in-flight append prevents reclaiming a
  published source prefix. ShardStream 0.4.3 leaves that checkpoint unchanged.
  The next flush retries the partition, while other partitions can advance.
  Track deferred attempts with `shard_telemetry_source_reclaim_deferrals_total`.
  Storage errors still fail the flush. No storage format or acknowledgement
  changes are required.

## [0.26.0] - Unreleased

### Added

- Compare embedded, native and OTLP ingestion with the
  [streaming SearchBench loader](https://github.com/d-tietjen/shard-telemetry/blob/c6931beaa00f992d8121d734b37bf5970abfe8d1/scripts/searchbench-shardtelemetry/rust/README.md).
  Verify typed results from a fresh reader and reconcile transfer and storage
  observations before comparing query pairs. Optionally start a fresh
  read-only server per pair and record startup and shutdown separately.
- Opt in to redacted native frame counts and S3 client attempt measurements
  with the `native-client-observations` and `s3-client-observations` features.
  See how many bytes a range read fetched beyond the selected intervals
  and which reads have incomplete measurements.
  [#129](https://github.com/d-tietjen/shard-telemetry/pull/129)

## [0.25.1] - Unreleased

### Fixed

- Reduce writer stalls during one-row log queries. Bounded readers compare
  timestamps and offsets before decoding fields and skip published payloads
  that cannot improve a newest-first result.
  [#133](https://github.com/d-tietjen/shard-telemetry/pull/133)

## [0.25.0] - Unreleased

### Added

- Send mixed-source logger batches through the native client. Ordinary and
  declared rows retain their own resource, scope and original severity across
  frame splits, reconnects and the existing envelope fallback.
  [#132](https://github.com/d-tietjen/shard-telemetry/pull/132)

## [0.24.0] - Unreleased

### Added

- Submit interleaved resources and scopes in one embedded logger batch.
  The optional original severity survives independently of the logger's
  filtering level for both declared messages and ordinary text.
  [#131](https://github.com/d-tietjen/shard-telemetry/pull/131)

## [0.23.1] - Unreleased

### Fixed

- Numeric severity searches now include raw and declared logger records in
  existing archives, even when the query selects only timestamps and messages.
  [#130](https://github.com/d-tietjen/shard-telemetry/pull/130)

## [0.23.0] - Unreleased

### Added

- Coordinate dependent view refreshes, change schedules, stop or cancel work
  and inspect progress with `system.view_refreshes`.
  [#128](https://github.com/d-tietjen/shard-telemetry/pull/128)

## [0.22.0] - Unreleased

### Added

- Schedule view refreshes after completion, offset or randomize their start,
  and use `APPEND` to keep snapshots from successive refreshes.
  [#127](https://github.com/d-tietjen/shard-telemetry/pull/127)

## [0.21.0] - Unreleased

### Added

- Refresh a materialized view on a UTC schedule or on demand. Readers keep
  the prior result until the writer publishes the complete replacement.
  [#126](https://github.com/d-tietjen/shard-telemetry/pull/126)

## [0.20.0] - Unreleased

### Added

- Join bounded dimensions when the left input receives a block, and
  pass selected blocks to downstream views with restart-safe progress.
  [#125](https://github.com/d-tietjen/shard-telemetry/pull/125)

## [0.19.0] - Unreleased

### Added

- Support POPULATE, explicit backfill, detach and attach, and compatible
  schema changes for persistent materialized views.
  [#124](https://github.com/d-tietjen/shard-telemetry/pull/124)

## [0.18.0] - Unreleased

### Added

- Store count, sum, minimum, maximum and average states, and merge them
  across uneven batches with bounded grouping and ordered results.
  [#123](https://github.com/d-tietjen/shard-telemetry/pull/123)

## [0.17.0] - Unreleased

### Added

- Add time buckets, count and sum to materialized views. Consolidate
  SummingMergeTree targets without changing totals or older snapshots.
  [#122](https://github.com/d-tietjen/shard-telemetry/pull/122)

## [0.16.0] - Unreleased

### Added

- Apply incremental materialized views to newly inserted blocks. Store
  the input position with each selected target, support owned and external
  targets and recover interrupted publication.
  [#121](https://github.com/d-tietjen/shard-telemetry/pull/121)

## [0.15.0] - Unreleased

### Added

- Add typed, tenant-scoped projections with conditional appends and bounded
  Rust and SQL queries. A detached reader can open a complete generation
  without fetching source payloads or the writer's staging marker.
  [#120](https://github.com/d-tietjen/shard-telemetry/pull/120)

## [0.14.0] - Unreleased

### Added

- Allow an opt-in maintenance reader to repack frequently scanned log groups
  when the measured savings cover the rewrite. Preserve selected generations,
  durable offsets and writer receipts during concurrent publication.
  [#119](https://github.com/d-tietjen/shard-telemetry/pull/119)

## [0.13.0] - Unreleased

### Added

- Negotiate compact native log transfers with bounded frames, typed columns,
  partition receipts and a compatible fallback for existing writers.
  [#118](https://github.com/d-tietjen/shard-telemetry/pull/118)

## [0.12.0] - Unreleased

### Added

- Accept declared templates, typed arguments and ordinary text from Eden Logger
  through an optional bounded worker. Read original batches in source order
  after publication, with explicit local durability and retry outcomes.
  [#117](https://github.com/d-tietjen/shard-telemetry/pull/117)

## [0.11.4] - Unreleased

### Fixed

- Count distinct trace joins across log partitions using one bounded set
  and one snapshot per partition. Apply logical deletes and typed filters
  before accepting service labels or OTLP resources.
  [#116](https://github.com/d-tietjen/shard-telemetry/pull/116)

## [0.11.3] - Unreleased

### Changed

- Stop limited log scans once the requested page is complete. Unordered
  reads stop at the limit. Newest-first reads skip only ranges whose
  timestamp and offset bounds rule out a better result. Reuse each
  partition snapshot across partial batches.
  [#115](https://github.com/d-tietjen/shard-telemetry/pull/115)

## [0.11.2] - Unreleased

### Changed

- Score typed log matches once and select competitive row positions before
  expanding output fields. Independent published partitions share one
  bounded result heap and the existing read allowance.
  [#114](https://github.com/d-tietjen/shard-telemetry/pull/114)

## [0.11.1] - Unreleased

### Changed

- Skip cold log frames when the existing index proves a search cannot match.
  Preserve durable order and check Unicode and underscore tokens against
  the original message before reusing positions for a count. Respect
  continuation cursors, offset bounds and every part of a cached filter.
  [#113](https://github.com/d-tietjen/shard-telemetry/pull/113)

## [0.11.0] - Unreleased

### Added

- Answer proven log counts and grouped searches from optional
  [template summaries](docs/architecture/compression.md#exact-log-aggregates)
  in the pack index. Pending and published rows contribute once.
  [#112](https://github.com/d-tietjen/shard-telemetry/pull/112)

### Upgrading

Upgrade every reader and recovery host before enabling a 0.11.0 writer.
This version reads existing packs alongside `SLTQIX4`. Earlier versions
cannot read the new query indexes. Payload formats, the WAL and the
acknowledgement boundary stay the same.

## [0.10.1] - Unreleased

### Changed

- Overlap independent log projections and reuse bounded buffers for dense
  object ranges while preserving partition order. Discovery, count and
  group queries settle admitted stripes before retry.
  [#104](https://github.com/d-tietjen/shard-telemetry/pull/104)

## [0.10.0] - Unreleased

### Added

- Bounded log writers can combine small submissions across interleaved
  cohorts and store typed log, resource and scope attributes in compressed
  columns. Search fields reuse reversible typed values. Each
  [log page](docs/architecture/compression.md#typed-log-pages) can be read
  from its pack without a separate dictionary object. See
  [#103](https://github.com/d-tietjen/shard-telemetry/pull/103).

### Fixed

- Preserve the original offset window when a flush combines appends
  between scan pulls. Check expanded row and index costs before choosing
  a combined layout. [#103](https://github.com/d-tietjen/shard-telemetry/pull/103)

### Upgrading

Upgrade readers and recovery hosts before starting a 0.10.0 writer.
Readers accept existing packs and new `SLTQIX3` packs together. Earlier
versions cannot read the new format. The WAL and acknowledgement
boundary are unchanged.

## [0.9.8] - Unreleased

### Fixed

- Keep pending writes ordered in the bounded shard queue during background
  publication. Independent partitions can progress without turning normal
  upload latency into delivery retries. [#111](https://github.com/d-tietjen/shard-telemetry/pull/111)

## [0.9.7] - Unreleased

### Fixed

- Keep embedded and standalone archive discovery read-only after retirement
  grace expires. Writers recover interrupted cleanup at their next flush,
  publication or retention pass. [#110](https://github.com/d-tietjen/shard-telemetry/pull/110)

## [0.9.6] - Unreleased

### Changed

- Reduce SearchBench client CPU by reusing strings within Arrow batches and
  building log attributes directly in the OTLP request. Allow larger opt-in
  row and Arrow input limits while keeping the OTLP ceiling at 16 MiB or a
  lower configured receiver limit.
  ([#90](https://github.com/d-tietjen/shard-telemetry/pull/90))

### Added

- Verify SearchBench Parquet input against streamed, typed log rows from a
  separate reader. Support bounded reads for large Arrow batches and report
  the maximum read size and client CPU time on POSIX. Parallel row checks
  share one stream at a time.
  ([#90](https://github.com/d-tietjen/shard-telemetry/pull/90))

### Fixed

- Honor the local SearchBench RAM budget with a directory-backed object
  tier. ([#90](https://github.com/d-tietjen/shard-telemetry/pull/90))
- Identify SearchBench runs by executable SHA-256 when a released server
  lacks `--version`. ([#90](https://github.com/d-tietjen/shard-telemetry/pull/90))
- Preserve typed log fields in the SearchBench adapter and report ingestion
  acceptance, S3 settlement, and local and S3 storage separately.
  ([#90](https://github.com/d-tietjen/shard-telemetry/pull/90))
- Wait for a successful local flush before running SearchBench queries so
  pending rows are searchable. ([#90](https://github.com/d-tietjen/shard-telemetry/pull/90))
- Match complete tokens in SearchBench regular expressions so a search for
  `ord.*` excludes `word`. ([#90](https://github.com/d-tietjen/shard-telemetry/pull/90))
- Bound SearchBench batches and report per-batch acceptance latency separately
  from the final flush. ([#90](https://github.com/d-tietjen/shard-telemetry/pull/90))
- Use the configured Python interpreter for SearchBench corpus preparation and
  honor longer query cutoffs in the adapter. ([#90](https://github.com/d-tietjen/shard-telemetry/pull/90))

## [0.9.5] - 2026-12-14

### Fixed

- Ranked log queries with projected fields now retain at most the requested
  number of results across partitions. A query can scan more matches than
  the result limit allows. The reader uses the original message for scoring
  and can skip decoding typed fields for rows below the cutoff. If the
  winners exceed the read budget, the query fails before emitting rows.
- Bounded log scans and counts now combine nearby reads from the same
  object. A time filter or tenant selection could previously cause a
  separate request for every matching frame. See the
  [cache limits](docs/architecture/tiered-storage.md#ssd-tier).

This release includes the changes from the unpublished 0.9.4 build.
Existing 0.9.3 archives and query interfaces are unchanged.

## [0.9.3] - 2026-12-14

### Changed

- Pin the three ShardStream dependencies to the
  [0.4.2 release](https://github.com/d-tietjen/shard-stream/tree/v0.4.2)
  for source and registry builds.
- Run the [embedded Rust example](docs/skills/shard-telemetry/references/embedded.md)
  with Cargo. It verifies logs, metrics and spans after reopening and includes
  an optional Fast Telemetry counter.

### Upgrading from 0.4.0

Upgrade readers before writers to support shared log templates and binary
manifests. Keep a verified copy of the writer directory and its matching
archive. Review the [recovery and rollback steps](docs/guides/embedded-runtime.md#resuming-an-archived-writer)
and the intervening API and storage changes below. An append acknowledges
local storage. Confirm a successful drain before retiring writer state.

## [0.9.2] - Unreleased

### Fixed

- Repeated and concurrent calls to `EmbeddedTelemetryRuntime::drain()` now
  keep a successfully stopped runtime in `Stopped` without flushing again.
  A failed flush can still be retried with ingestion closed.

## [0.9.1] - Unreleased

### Fixed

- Prevent a missing or stale local source from acknowledging offsets already
  present in an archive. Check `is_read_only()` before attaching a writer.
  [Recovery instructions](docs/guides/embedded-runtime.md#resuming-an-archived-writer).

## [0.9.0] - Unreleased

### Changed

- Reuse the selected manifest and catalog page for optional SSD warming.
  Embedded Writer mode skips warming. Queued exports and demand reads take
  precedence over optional cache fills.
- Coalesce overlapping and nearby object reads. The public batched
  `SsdObjectCache` methods now bound the sum of result lengths and the
  number of ranges per call. Split larger requests as described in the
  [SSD cache guide](docs/architecture/tiered-storage.md#ssd-tier).
  Native log queries split large selections automatically. Use
  `read_range_batch_with_metadata` to borrow dense results together
  without copying every slice.
- A local cache from an earlier version starts cold. The new format binds
  each cached interval to the object version and absolute byte bounds.
  Durable objects, checkpoints and wire formats are unchanged.

## [0.8.0] - Unreleased

### Changed

- Embedded S3 stores publish sealed groups on a bounded pool shared across
  shards. Independent partitions can progress while an upload is pending.
  Use `publication_stats()` to inspect occupancy and backpressure. The
  WAL and indexed acknowledgement boundaries are unchanged.
- Create small immutable files in a single conditional PUT. A bounded
  embedded uploader recycles the same buffer across multipart transfers (#96).

## [0.7.0] - Unreleased

### Changed

- Store group metadata in a single compact binary manifest. Bounded readers
  can scan one block descriptor at a time. Upgrade readers first. JSON
  groups remain readable alongside new groups.
  ([#95](https://github.com/d-tietjen/shard-telemetry/pull/95))

## [0.6.0] - Unreleased

### Changed

- Bounded writers share immutable log templates within a pack and store
  ordered message variables in typed columns when this saves space.
  Upgrade all readers before writing new packs. Existing packs remain
  readable. ([#94](https://github.com/d-tietjen/shard-telemetry/pull/94))

## [0.5.1] - Unreleased

### Changed

- Bounded stores group compatible small log appends when that reduces the
  encoded payload. The WAL and existing structural format are unchanged.
- Reuse typed snapshot storage, scope discovery and stable metric descriptors
  in the optional fast-telemetry exporter. ([#93](https://github.com/d-tietjen/shard-telemetry/pull/93))

## [0.5.0] - Unreleased

### Added

- Choose Writer or Reader memory profiles for embedded stores. Inspect the
  byte split with `memory_plan()` before opening the store. ([#92](https://github.com/d-tietjen/shard-telemetry/pull/92))

### Changed

- Seal log packs on frame, payload, memory and age limits. The writer borrows
  the selected frames until publication succeeds. ShardStream 0.4.1 supplies
  checkpoint-driven WAL reclamation for shared partitions.
- Struct literal migration requires `memory_profile` on
  `EmbeddedTelemetryConfig`, and `log_seal_interval` and `log_pack_work_bytes`
  on `ObjectTierConfig`. Builders and tier defaults supply these fields.
  Existing data and acknowledgement modes are unchanged.

## [0.4.1] - Unreleased

### Fixed

- Stream analytical log pages from one set of partition watermarks. Read
  published frames outside ingestion workers and release the generation when
  the reader finishes or disconnects. ([#91](https://github.com/d-tietjen/shard-telemetry/pull/91))

## [0.4.0] - 2026-12-12

### Added

- Configure an embedded or standalone memory budget that reserves capacity for
  ingestion and S3 publication under read pressure. ([#88](https://github.com/d-tietjen/shard-telemetry/pull/88))

### Fixed

- Bound catalog and journal recovery separately in the standalone memory plan.
  When a journal reaches its recovery allowance, publish already-indexed data
  to free room for subsequent appends. ([#88](https://github.com/d-tietjen/shard-telemetry/pull/88))
- Enforce query deadlines during bounded analytics streaming and limit the
  retained rows in ordered scans. ([#88](https://github.com/d-tietjen/shard-telemetry/pull/88))

## [0.3.8] - Unreleased

### Fixed

- Overlap independent S3 catalog metadata reads during startup while preserving
  validation and recovery order within each catalog. ([#87](https://github.com/d-tietjen/shard-telemetry/pull/87))

## [0.3.7] - Unreleased

### Added

- Add a public ShardTelemetry usage skill with versioned embedded and standalone
  examples for logs, metrics, and traces. ([#86](https://github.com/d-tietjen/shard-telemetry/pull/86))

## [0.3.6] - Unreleased

### Changed

- Organize repository documentation under `docs/` and include the guides in
  release archives. ([#84](https://github.com/d-tietjen/shard-telemetry/pull/84))

## [0.3.5] - Unreleased

### Fixed

- Update the locked Serde packages to 1.0.230 after 1.0.229 was yanked.
  ([CI failure](https://github.com/d-tietjen/shard-telemetry/actions/runs/48660417462/job/149559508027))

## [0.3.4] - Unreleased

### Fixed

- Update the locked PromQL parser to 0.11.1 for its non-recursive lexer.
  ([#80](https://github.com/d-tietjen/shard-telemetry/pull/80))

## [0.3.3] - Unreleased

### Fixed

- Update the locked `serde_json` to 1.0.157 for JSON deserialization fixes.
  ([#83](https://github.com/d-tietjen/shard-telemetry/pull/83))

## [0.3.2] - Unreleased

### Added

- Let S3 object-store callers set request and connection timeouts and bound
  provider retries. Existing configurations retain their defaults. (#73)

## [0.3.1] - Unreleased

### Fixed

- Make the recovery deadline fixtures exercise expiry at the intended parser
  phase regardless of setup time. ([#77](https://github.com/d-tietjen/shard-telemetry/pull/77))

## [0.3.0] - Unreleased

### Added

- Bounded, explicitly admitted immutable STEL evidence publication using existing
  object storage, original source identities and a manifest-last commit. Service
  admission, durable export/retention lifecycle and central querying remain host
  integration requirements; existing telemetry modes are unchanged.

### Changed

- Pin source builds to shard-stream `0.3.0` release commit
  `107727c3a3d2fec8f6cd21670f9405a57a9eaf96` for bounded recovery, query lineage and
  origin progress. Exact registry dependency requirements are `=0.3.0`;
  registry publication and release qualification remain pending.
- Updated the PromQL parser to 0.11.0 for ShardTelemetry 0.2.2, with an exact
  maintenance allowance for its locked bincode dependency. ([#56](https://github.com/d-tietjen/shard-telemetry/pull/56))

### Compatibility

- The exhaustive public `NativeOpcode` enum adds `AppendUntracked`,
  `QueryLogsPage` and `ProviderStatus`; downstream exhaustive matches must
  handle them.
- `DurableTelemetryLimits` and `OtlpSinkConfig` add public capacity and recovery
  configuration fields. Existing complete struct literals need those fields.
  These Rust API changes use the new `0.3` dependency line.

### Fixed

- Preserve every requested identity in correlation intersections with three or
  more keys, including scope and typed attributes, before applying retention,
  cursors, and result limits.
- Updated locked dependencies for the public release checks on Rust 1.93.
- Run the pinned ClickHouse compatibility image by its immutable repository
  digest across Docker image stores. ([#76](https://github.com/d-tietjen/shard-telemetry/pull/76))

## [0.2.0] - 2026-09-07

### Added

- Bounded embedded recent-history retention with independent RAM, SSD, and
  time limits, oldest-first eviction, delete or S3 offload policies, and
  crash-safe lifetime metric rollups.
- An optional fast-telemetry snapshot bridge for exporting application metrics
  directly into the embedded runtime without changing its recording hot path.
- A fixed-registry embedded usage ledger with exact lifetime and monthly
  counters, two-generation crash recovery, compression, checksums, and a hard
  preallocated file quota.
- Embedded storage-health snapshots, built-in retention maintenance, bounded
  append workers/queues, and lifetime exporter cardinality admission.
- Rust-native S3/S3-compatible durable object storage with workload
  credentials, conditional catalog publication, streaming multipart uploads,
  and BLAKE3 verification.
- Physical all-signal retention, exact-key object-store metrics, and automatic
  shard-stream source-pack reclamation after compressed catalog checkpoints.
- Production backup/restore, upgrade/rollback, S3 lifecycle, and monitoring
  runbooks.

### Changed

- Updated the lockfile from yanked `chacha20` 0.10.1 to 0.10.2.
- Embedded stores now derive append-submission and durable-sink dispatcher
  workers from their physical shard count, preserving multi-shard parallelism.
- Object publication and retention now use bounded, crash-replayable ownership
  records, immutable catalog leases, and exact-key reclamation. No bucket
  listing or tracing garbage collector is required.
- shard-stream is pinned to the public 0.2.0 crates.io release candidate
  `fef8695b1724e04e10aa26e500e68b8b535efa13`.

## [0.1.0] - 2026-08-03

### Added

- Apache License 2.0 distribution files and public contribution policies.
- Automated formatting, lint, test, supply-chain, package, and release checks.
- Append-aligned immutable payload/query-index publication, cold range reads,
  bounded SSD caching, and catalog-checkpoint recovery.
- Loki POST form compatibility, parser/formatting pipelines, unwrapped range
  functions, vector aggregation, binary operators, and vector matching.
- Required third-party notices, SPDX SBOM generation, provenance attestation,
  and immutable GitHub Actions dependencies.

### Removed

- GPL/AGPL codec dependencies from the public build and codec benchmark.

- Initial public release of the single-tenant ShardTelemetry storage engine.
