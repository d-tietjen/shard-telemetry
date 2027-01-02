# Benchmarking ShardTelemetry

This repository contains benchmark programs and harnesses, not a portable
performance claim. Results depend on the input corpus, physical CPU topology,
storage medium, operating-system settings, build revision, and the comparison
configuration. Run the relevant harness against an immutable corpus and retain
the result directory before drawing conclusions.

The old retained-machine history is deliberately not published here: it could
not be independently reproduced from this repository and included
machine-specific paths. Public benchmark evidence must be generated from a
commit and include the provenance described below.

## Principles

1. Compare identical accepted input, not merely files with a similar name.
2. Pin or record the input hash, byte count, container image digest, product
   revision, toolchain, kernel, and physical CPU allocation.
3. Use a new result directory for every run. Harnesses refuse to overwrite an
   existing run.
4. State whether the result measures ingest, warm query, cold query, storage
   bytes, or a combination; these are different properties.
5. Do not compare a locally built candidate to a packaged competitor unless
   the build, configuration, and CPU allocation are disclosed.
6. Treat benchmark output as review evidence, not as a compatibility or
   availability guarantee.

Benchmark outputs default to benchmark-results beneath the checkout. That
directory is ignored by Git so results and local corpora are not accidentally
committed.

## Producer benchmarks

Use the [producer driver](../scripts/bench-producers.py) from a clean checkout on
Linux with Python 3.10 or newer and the pinned Rust toolchain. Select distinct
physical cores and a memory allowance before running. The driver builds two
release executables. The first times the work. The second measures allocations
on the same workers. Neither needs a running server or an object store.

~~~sh
# One operation, fixed input per worker, increasing batch sizes
python3 scripts/bench-producers.py --output benchmark-results/columns \
  --stage log-encode-declared --rows 4099 --batch-rows 32,128,512,2048,4096

# Hold rows fixed, vary the input byte limit
python3 scripts/bench-producers.py --output benchmark-results/bytes \
  --stage log-encode --stage log-encode-declared --stage log-encode-by-route --batch-rows 4096 \
  --batch-bytes 16384,65536,262144,1048576

# Two physical cores, one stage at a time
python3 scripts/bench-producers.py --output benchmark-results/scaling \
  --batch-rows 512 --workers 1,2 --memory-mib 2048 --repeats 31

# Compare the same spans before and after OTLP conversion
python3 scripts/bench-producers.py --output benchmark-results/spans \
  --stage span-protobuf --stage span-build --stage span-prepared-encode \
  --stage span-build-encode --rows 8191 --batch-rows 1024,4096,8192 \
  --batch-bytes 8388608 --warmup 3 --repeats 23

# Short correctness check used by the all-target test suite
cargo test --locked --all-features --bench producers --bench producer-allocations
~~~

Omit `--stage` for every stage. Repeat it to choose a subset. Sweep only one
axis per command. For managed builds, pass `--binary` and `--allocation-binary`
with the two release executables from this checkout. Build both with
`cargo build --locked --release --bench producers --bench producer-allocations --features fast-telemetry,eden-logger,declared-log-packs`.
Record the compiler and flags used for prebuilt artifacts separately.

### What each stage covers

| Stage names | One unit of work and its check |
| --- | --- |
| `fast-record-hot` | One increment on a worker-owned counter. Swap verifies the exact total. |
| `fast-series[-record]-{stable,churn}` | Resolve a dynamic counter handle, optionally increment it. Stable uses a registered label. Churn creates distinct series from an empty registry every pass. A reversible update checks each handle against its label. |
| `fast-record`, `fast-visit`, `fast-record-visit` | Increment, visit or do both for one series per row. The scoped runtime visits a reusable sink that checks metadata, labels, order and totals. |
| `metric-fingerprint`, `metric-cached`, `metric-route`, `metric-fingerprint-route` | Append `-stable` or `-churn`. Compare canonical identity construction with reading the event's cached fingerprint and routing by it. |
| `metric-point`, `metric-chunk`, `metric-point-chunk` | Append `-stable`, `-explicit` or `-sparse`. Construct typed gauge or histogram points, encode one series per chunk or do both. Read back the entire ordered chunk. |
| `log-register`, `log-raw`, `log-format-raw`, `log-declared`, `log-declared-handoff` | Resolve an existing template, stage preformatted text, render and stage text, stage typed parameters or stage and submit. The receiver checks arguments, timestamp, level, audience and rendered text. |
| `log-route` | Route by tenant and stream identity and compare the ordered partition sequence. |
| `log-columns`, `log-zstd`, `log-encode` | Build structural columns and their index, compress a prepared block, or combine construction and Zstd level 1. Decode and compare all fields including typed attributes. Output includes the embedded index. |
| `span-protobuf`, `span-build` | Parse the protobuf request alone or parse and convert it into typed events. Re-encode the parsed request for byte equality and compare typed events with independent single-span requests. |
| `span-route`, `span-encode` | Partition typed events or encode trace blocks using already partitioned records. Check partition order, fields, offsets and block sort keys. |
| `span-prepared-encode`, `span-build-encode` | Route owned events, encode blocks and frame the native envelopes. The second stage also parses and converts OTLP. Decode every envelope, including its metadata, and compare all spans. |

Add `-skewed` to any span stage to route seven of every eight complete traces
to one partition. The prepared comparison moves construction of the typed
events outside the clock. It estimates the cost remaining for an application
that already owns such events. It does not measure the cost of creating them.
Both envelope paths consume the same logical spans. The short correctness
check compares their input order and encoded sizes at each batch limit.

Each case uses generated data. Checkout requests reuse the routes and status
codes in the signal benchmark. Log request IDs are distinct and deterministic.
For `log-columns` and `log-encode`, the default infers slots. Add `-declared`
to pass route, status and request ID as parameters to one template. Add
`-by-route` to use four templates with the route as literal text and the other
two parameters unchanged. The message and searchable attributes stay identical.
Traces have eight spans each with tied and out-of-order timestamps. The byte
limit counts compact JSON plus one newline per logical input row. It excludes
shared protocol envelopes. Encoded byte counts describe the selected stage.
Dividing these two numbers does not yield a settled storage compression ratio.

### Reading the results

- `manifest.json` records the revision, executable digests, workload and
  visible cgroup v2 limits from the process to the mount root. Parent groups
  may share capacity with other tasks. Record the resource grant separately.
  Each worker takes a distinct core from the allowed CPU set and
  prepares an independent stream. Increasing workers increases total demand.
- `samples.jsonl` contains the two passes per cell, CPU IDs, batch and tail
  counts, ordered BLAKE3 digests and raw samples. Every worker stops timing
  before decoding begins. The driver checks the same worker's input and
  digest across batch boundaries. Every timing and allocation pair must
  also agree on output sizes. Unencoded stages emit zero wire bytes.
- `summary.json` reports results per verified stream. Throughput divides
  verified rows by the interval from first start to last finish. Per-core
  rates divide that result by worker count. Latency percentiles use nearest
  ranks of **whole-stream** durations. Use many repeats to study tails.
  CPU time sums per-thread clocks. Allocation totals cover Rust allocations
  in the measured worker code. Peak net allocation is the largest increase
  on one thread. Peak RSS includes setup, native libraries and verification.
- A plateau requires three different batch counts or worker counts. The
  best median rate in the whole sweep must be within 5% of the slowest of
  those three rates. Each cell needs a rate coefficient of variation at
  most 10% and median start skew at most 5% of elapsed time.
  A sweep limit leaves peak throughput unknown. A failed cell stops the run,
  records `incomplete.json` with unknown delivery counts and produces no
  summary. Use a fresh directory for every invocation.
- Each worker holds up to 16,384 rows, 512 batches and 16 MiB of canonical
  input. Each batch holds up to 8,192 rows and 8 MiB. The process address
  space cap includes resident code and allocator reservations. Configure
  a cgroup for a hard physical memory budget covering the entire run.
  Reduce the row count when testing very small batches.

These tests measure in-memory components. Independent workers do not contend
for one shared registry. Metric descriptor admission, native pack assembly,
WAL sync, background compaction, object publication and query execution are
outside the measurements. Trace and metric encoders include their internal
compression. The log structural encoder includes index construction. Treat
combined stages as separate measurements and avoid adding overlapping times.

## Durability benchmarks

Run the [durability driver](../scripts/bench-durability.py) on Linux with
Python 3.10 or newer. Each sample uses the first permitted CPU, a new
process and new files beneath the output directory. Select the filesystem
and CPU before running. Use a fresh directory per invocation.

```sh
# Run the small, offline correctness cases in both executables.
cargo test --locked --all-features --bench durability --bench durability-allocations

# Vary the batch size for all cases. Compare the same input with larger slots.
python3 scripts/bench-durability.py --output benchmark-results/baseline \
  --rows 513 --batch-rows 8,16,32,48,64
python3 scripts/bench-durability.py --output benchmark-results/room \
  --slab-kib 512 --rows 513 --batch-rows 32,64,96,128

# Hold the same writer allowance while sweeping requests up to 1,024 rows.
python3 scripts/bench-durability.py --output benchmark-results/large \
  --case local --case indexed --case archive --case wal \
  --slab-kib 4096 --rows 8192 --batch-rows 64,128,256,512,1024

# Find where a filled slab can no longer be encoded. Verify the prior prefix.
python3 scripts/bench-durability.py --output benchmark-results/capacity \
  --case capacity --rows 513 --batch-rows 32,64,65,66,67,68,80,96,128

# Increase work at constant batch size. Delay only the first payload.
python3 scripts/bench-durability.py --output benchmark-results/publication \
  --case archive --case serial --case overlap --case local-overlap --case delayed --case retry \
  --batch-rows 64 --rows 257,513,1025,2049,4097,8192 --delay-ms 30
```

The driver builds the `durability` and `durability-allocations` release
executables with the producer feature set. Alternatively, supply that pair
via `--binary` and `--allocation-binary`. Each invocation sweeps one axis
with up to 16 values. Use 2–8,192 rows, batches of 1–1,024 rows and at most
512 nominal batches. Pressure can stop a sweep earlier. The common source
digest covers the producer suite's checkout events in order. The store
receives their timestamps and rendered messages as ordinary logs. These
measurements do not cover typed templates, metrics or spans.

### What is timed

| Case | Measurement and independent check |
| --- | --- |
| `wal` | Prepare envelopes, write and sync a dirty file, then append the same bytes to the stream with leader durability. Check contiguous offsets and fetch the exact batches after reopening. File sync is a separate baseline. |
| `pack` | Apply durable records to a log stripe, seal at batch boundaries and write the staged frames to one file. Check every extent, byte and reconstructed row. |
| `local`, `indexed` | Fill an owner slab, submit with or without an index wait, drain and reopen. Check all acknowledgements and read the exact rows in order. The drain includes outstanding work and checkpointing. |
| `pressure` | Hold up to four fills. Reject later batches at their first push. Separately invalidate a fill after one valid row. Reopen and verify only the acknowledged prefix. |
| `capacity` | Commit a prefix in batches of up to 64. Fill the last batch with up to the requested batch size. Record whether encoding accepts it. Only an explicit size refusal before commitment is expected. Check the retained rows before and after restart. |
| `interrupt` | Exit the writer process with one unsubmitted row and no final drain. Time recovery, check the acknowledged prefix, submit only the tail and verify the entire stream on a second open. |
| `retention` | Check a sealed, expired stream, append live rows, run retention and require physical reclamation. Reopen with time filtering relaxed so hidden stale rows would fail verification. |
| `archive` | Check the writer after draining the publisher. Open a read-only store in an empty directory and check every selected row. Separately time a copy, a digest, an immutable upload and a conditional pointer write with the actual selected bodies on disposable keys. |
| `delayed`, `retry` | Delay the first payload, or return one temporary failure and require the same key and bytes on retry. Verify the selected archive again. |
| `local-overlap` | Write the suffix during publication. Wait only for the WAL on the suffix. Check local index visibility after the final drain and read every archived row independently. |
| `serial`, `overlap` | Publish the first half with a delay. Start the remaining writes after selection or during the blocked upload. Require the observed order, confirm both selections and read back the combined stream. |

### How to interpret the measurements

- Use the [producer report conventions](#reading-the-results) for percentiles,
  repeated runs and plateau detection. A stage sample sums its calls in one
  trial. A plateau needs three different stage call counts when changing
  batch size, or three different stage row counts when changing demand.
  Rates count the rows that stage covered. `calls` is the actual
  invocation count. `batches` is the nominal input count. A prefix, tail or
  midpoint split can change the actual count. Input and encoded sizes are
  whole-case values. A local-only case without a payload measurement records
  a null encoded size.
- `delivery.json` distinguishes verified rows, refused demand and pending
  archive work. Refused fills and variable capacity probes are excluded
  from throughput. The raw records retain their timings. A local
  acknowledgement establishes no archive visibility. `to_last_ack_ns`
  includes event preparation. `post_ack_wait_ns` includes any remaining
  maintenance join and the pre-drain selection probe. `drain_to_selection_ns`
  ends when the backend accepts the final pointer. `to_selection_ns`
  includes these three intervals. Both readbacks follow the drain.
  `local_check_ns` measures the writer query. Its requests and response
  bytes are separate from publication and independent reader traffic.
- Worker, store and loopback threads share a CPU. Process CPU time includes
  background work. The report also gives the invoking thread's CPU time.
  Overlap and isolated baselines must not be added together. Allocation
  counts cover only Rust calls on the invoking thread in a separate pass.
  Peak call bytes are the largest net increase within one call. RSS is the
  maximum process high-water mark including setup and checks. The address
  space cap applies per process. Use a cgroup to bound the whole run.
- The placed writer has a 256 MiB managed allowance, including four slots
  and one encoder workspace of the selected size. Larger slots reduce the
  budget available to the rest of the store. For 2 or 4 MiB slots the
  fixture raises the per-shard batch and fetch ceilings to the slot size.
  The default runtime configuration stays unchanged. Encoding work depends on
  token and field counts as well as raw bytes. A fill can fit and its
  encoding can still exceed the available workspace.
- The S3 client uses an isolated loopback service with 8 request permits,
  an 8 MiB request body limit and 32 MiB of retained bodies. Writer counters
  separate useful payloads, attempted PUT bodies including retries, and
  GET response bodies. They exclude headers. Reader traffic and separate
  probes have their own counters. These are local measurements. Measure
  live S3 separately with an explicitly selected disposable fixture.

### Matched loopback publication

Run the two cases directly in separate processes on the same CPU and
filesystem. Each emits one JSON record. Check that `source_digest`, `cpu_ids`,
the build and the input dimensions agree before comparing samples.

~~~sh
cargo bench --locked --bench durability -- --case wal-publish --rows 4096 --batch-rows 64 --slab-kib 256
cargo bench --locked --bench durability -- --case object-publish --rows 4096 --batch-rows 64 --slab-kib 256
~~~

Both writers use one owner, four slots and a 256 MiB managed allowance.
They publish every three batches, leaving one slot free, then drain the
last group. The example produces 22 selections and drains 64 rows.
`wal-publish` checks each local WAL acknowledgement without an index wait
and runs retention maintenance between groups. `object-publish` checks
volatile admission, flushes between groups and requires a selected range
for every receipt. Both verify the entire stream from a fresh reader.

Compare `details.selected_rows_per_second` from first event preparation
through the final loopback `CURRENT` update. This includes earlier barriers.
`drain_to_selection_ns` covers just the final barrier through selection.
The `publish-drain` stage measures the full WAL drain or object shutdown
including its worker wait. `publication_requests`, `publication_put_bytes`
and `publication_get_bytes` exclude startup and reader traffic. The byte
counts cover bodies only. `encoded_bytes` counts successful payload bodies.
The writers use different encoders. `writer_process_peak_bytes` is process
peak RSS before reader startup, including the fixture and allocator.
`plan_bytes` reports the managed charge. These cases measure ordinary logs
on a bounded loopback service. Live S3 needs a separate run.

## Reader benchmarks

Run the [reader driver](../scripts/bench-readers.py) on Linux with Python 3.10+
and a Rust release build. The benchmark generates checkout events, publishes
them through the S3 adapter to a loopback server, and runs each trial in a fresh
process. It needs no cloud account or external corpus. Use a new output path.

~~~sh
# Short correctness checks, including refusal and cancellation.
cargo test --locked --all-features --bench readers --bench reader-allocations

# One core, two query slots. Sweep through the first refused request.
python3 scripts/bench-readers.py --output benchmark-results/reads \
  --rows 1025 --clients 1,2,3,4 --slots 2 --cores 1 --profile

# Change the core count on a host with at least two physical cores available.
python3 scripts/bench-readers.py --output benchmark-results/pressure \
  --rows 8192 --clients 1,2,4,5,8,16 --slots 4 --cores 2 \
  --case dense --case sparse --case mixed --repeats 11
~~~

The driver builds both executables with `--locked --release` and features
`fast-telemetry,eden-logger,declared-log-packs,s3-read-observations`.
To reuse that build, pass both `--binary` and `--allocation-binary`. The
measured process has a 2 GiB virtual address cap by default (`--memory-mib`).
Each process, including the local server and transport, runs on 1–4 distinct
physical cores chosen from its allowed CPUs. A parent cgroup can impose tighter
limits. The embedded profile uses a 256 MiB plan. The router reserves 48 MiB
per concurrent query with 1–4 slots. These are accounting limits inside the
process. They do not cap the loopback fixture, allocator or process RSS.

### Reader scenarios

The seed contains 128–8,192 logs with unique timestamps. The writer publishes
every 1,024 rows and at the end. A detached reader opens the pinned catalog
in a new local directory. `catalog-open` includes creating the store and
loading metadata. The next two requests share that reader. A fresh process
can still benefit from host page caches.

| Case | Work measured |
| --- | --- |
| `dense`, `sparse`, `window` | Match every message, every 1,024th message starting with the first, or the last eighth by time. Read timestamps and messages as Arrow IPC. |
| `count`, `group` | Return the cardinality projection for payment events, or group all messages by severity and read JSON lines. |
| `view` | Open a materialized projection of elevated severity events and read it twice. View creation and population precede measurement. |
| `cache` | Read 1 KiB from the largest payload by direct GET, then through a local cache, RAM and a reopened disk cache. Verify the bytes and require an exact 1 KiB fetch on the cache miss. |
| `index` | Decode a separate compressed query index. Time candidate blocks, postings, Zstd inflation, structural decoding and exact filtering on the same generated messages in 128-row blocks. |
| `cancel` | Pause one GET, drop the consumer, release the GET and check that all leases drain. A subsequent query must return the complete result. |
| `writer`, `mixed` | Append an indexed suffix alone and with dense reads holding leases. Then publish, reopen and verify the entire stream. Selecting `mixed` includes the writer baseline. |

### Reading the reader report

`samples.jsonl` separates warmups, uninstrumented timing and allocation passes.
`metadata.json` records the workload, environment and hashes. Each cell of
`summary.json` gives the source digest, exact row count, process peak RSS and
per-stage statistics. Failed runs exit nonzero. Treat a partial file without
a summary as incomplete. Tails use nearest ranks. Three to five repeats are
useful for smoke checks. Use at least 100 for a meaningful p99.

- A wave submits 1–16 requests in process and holds all accepted responses
  until every admission decision is known. A 429 counts as a refusal. A full
  stripe read queue can also end a response after the router has sent a 200.
  `stripe_busy_total` counts these incomplete reads separately. The benchmark
  discards their bytes and verifies a serial retry outside the timed pair.
  A busy stripe can release its lease before the last client arrives.
  `completed_s` and `completed_s_core` count only fully delivered responses.
  `cpu_ns_completed` charges the full wave to those completions, including
  writer work in a mixed wave. Each response must match the full result, checked
  against a scan outside timing. `headers_ns` ends at the last header.
  `delivery_ns` measures draining the bodies. `latency_ns` measures individual
  completion from the start of the wave. Times include local scheduling.
- `first` and `repeat` include admission and delivery. For request waves,
  `units_s` counts all offered queries.
  Stage `unit` identifies
  the denominator for `units_s` and allocation rates. Direct calls time a
  separate synchronous scan to include its allocations on the calling thread.
  Never add those times or the isolated index costs to the route time.
- CPU is process-wide. Caller CPU and off-CPU time help separate computing
  from waiting and descheduling. Allocations count only the measured thread.
  `io` contains object operation counts and body bytes over an interval.
  Peak RSS includes setup and verification. The first observed refusal marks
  an admission limit. It does not establish a CPU throughput plateau.
- `writer_rate_ratio` compares median indexed rows per second against the
  writer-only run. A value of 0.85 means 15% less throughput. The client holds
  one response frame per completed query through the append. The harness
  checks leases before and after the append. A worker can finish computing
  before the insert starts. `delivery_overlap_ns` records only wall time
  shared with draining replies. `overlapping_waves` counts nonzero overlaps.
  `writer-indexed` is nested in `writer-wave`. Publication is outside both.
- `--profile` runs separate single-client pairs for detached scans and
  cancellation. Each profile joins the client ledger with the read trace,
  including time to first byte, transfer, pruning and measured worker CPU.
  Exact evaluation includes predicate checks. The ranking removes that overlap.
  Loopback results exclude real S3 latency, pricing and service variability.

## Component benchmarks

Build the release binaries first:

~~~text
cargo build --release --locked --bins
~~~

For a quick compression measurement on a local input:

~~~text
cargo run --release --locked --bin shard-telemetry-compress-bench -- /path/to/input.log
~~~

The structural benchmark creates durable worker packs and verifies sampled
reconstruction:

~~~text
cargo run --release --locked --bin shard-telemetry-structural-bench -- \
  /path/to/docker-json.log \
  --limit-bytes 1GiB \
  --workers 1 \
  --locality disabled \
  --output-dir benchmark-results/structural \
  --report benchmark-results/structural-report.txt
~~~

Use a fresh output directory. The codec and locality programs are also useful
for focused investigations:

~~~text
cargo run --release --locked --bin shard-telemetry-codec-bench -- /path/to/input.log --limit-bytes 1GiB
cargo run --release --locked --bin shard-telemetry-locality-bench
cargo run --release --locked --bin shard-telemetry-offload-bench -- --partitions 4 --batches-per-partition 64
~~~

The embedded/server qualification matrix compares append throughput, storage
bytes, restart recovery, and warm resource-query latency. It runs embedded
storage by default; add `RUN_NETWORK=1` to include native and Loki HTTP server
ingest with native query latency. The matrix records both recovery-journal
modes so the startup-throughput tradeoff is visible:

~~~text
./scripts/run-perf-matrix.sh
RUN_NETWORK=1 ./scripts/run-perf-matrix.sh
~~~

Set `RECORDS`, `SHARDS`, `WRITERS`, `LOOKUP_ITERATIONS`, and `SCAN_ITERATIONS`
for a smaller smoke run or a larger qualification. On macOS, resident-set
size is unavailable in managed shells and is reported as zero; run the same
matrix on Linux when RSS is required.

Native load runs can exercise one or several logical partitions per request.
`--partitions-per-request N` uses the untracked append path and exposes whether
the physical owner stripes improve a multi-partition batch:

~~~text
target/release/shard-telemetry-loki-load /path/to/docker-json.log \
  --protocol native --workers 4 --partitions 256 \
  --partitions-per-request 4
~~~

The durable Loki range benchmark measures indexed selector queries and
selector-plus-line-filter queries across four storage shards. It reports the
candidate lines and bytes inspected so a lower latency result can be checked
against actual pruning work:

~~~text
cargo run --release --locked --bin shard-telemetry-loki-query-bench
LOKI_BENCH_RECORDS=100000 LOKI_BENCH_ITERATIONS=500 \
  cargo run --release --locked --bin shard-telemetry-loki-query-bench
~~~

For Linux runtime and topology audits, build the optional dial9 integration
with frame pointers and Tokio's instrumentation hooks:

~~~text
RUSTFLAGS='--cfg tokio_unstable -C force-frame-pointers=yes' \
  cargo build --release --locked --features dial9 --bin shard-telemetry-server

DIAL9_ENABLED=true \
DIAL9_TRACE_DIR=/path/to/dial9-traces \
DIAL9_CPU_PROFILE_ENABLED=true \
DIAL9_PROCESS_RESOURCE_USAGE_ENABLED=true \
target/release/shard-telemetry-server --shards 16
~~~

The server sizes its Tokio and append-submission workers from the shard count
by default, capped by host parallelism. Use `--runtime-worker-threads N` when
the host has a separate CPU budget for shard-stream's owner, sync, coordinator,
durable-sink dispatcher workers. Append submission follows that budget up to 64
workers, while the durable dispatcher follows it up to 256 workers. The default
Tokio blocking pool is four workers per runtime worker, capped at 64, and is
reserved for CPU-heavy protocol work plus blocking storage calls. The dispatcher
budget is separate from the per-shard durable sinks and index workers, so it can
be reduced when shard count is a topology choice rather than a CPU budget.
When S3 archival is enabled, its separate async I/O runtime follows the same
runtime budget, clamped to 4..=64 workers; standalone `S3ObjectStore` callers
retain a four-worker default.

The physical shard count is a storage and routing topology choice. Each
shard-stream shard owns its shard and sync workers plus a coordinator and a
replica-append worker, and its coordinator and durable-sink admission pools are
also separate. ShardTelemetry adds one index worker for that shard plus its
durable-sink dispatcher pool. Tokio, append-submission, and blocking workers are
additional pools. This is a bounded multi-pool architecture rather than strict
one-thread-per-core pinning; reserve CPUs for the complete set when comparing
shard counts. A run with sixteen physical shards can require substantially more
runnable threads than sixteen even when Tokio is capped at sixteen workers.
`EmbeddedTelemetryConfig::new` uses the same shard-derived append and durable
sink dispatcher budget, so embedded multi-shard runs exercise owner
parallelism instead of silently collapsing onto one submission thread.

CPU-heavy OTLP, Loki, and Prometheus wire decoding runs on the bounded blocking
pool. Partition-parallel envelope preparation and durable appends share the
configured append pool. Trace, metric, ingest-pack, and typed-log-metadata zstd
contexts are reused per worker, and trace/metric head admission uses a
structural resident-byte estimate instead of serializing each record just to
measure its memory cost. Pre-WAL trace/metric validation hands decoded records
to the owner stripe through a bounded checksum-keyed cache with independent lock
shards, avoiding a second live-path decode. Loki and native log ingestion also
carry the live frame-index sidecar, so the owner stripe does not decompress a
newly written ingest pack just to publish its index. Contiguous Loki streams reuse
their label-derived compression cohort instead of hashing labels once per record.
Native tenant queries route each logical partition directly to its deterministic
owner stripe. Each owner retains only its requested timestamp top-k before the
bounded global merge, avoiding a full fan-out scan and unbounded result sort.
Known trace-ID, metric-series, and partition-affine queries use the same owner
selection in attached stores, while unordered analytics queries skip idle
workers entirely. Ordered multi-partition scans retain their global merge path
so tiered frame pruning can still stop at the correct page boundary.
The durable sink passes trace and metric records by reference through conflict
admission, so duplicate and obsolete retries do not allocate record clones.
Remote Write conflict checks use deterministic series lock shards, allowing
unrelated series to proceed concurrently while retaining same-series
serialization. Its request-local duplicate table is hash-based and preserves
first-seen order, so conflict admission is linear in the number of samples. A
request probes each partition and series with one exact timestamp query rather
than issuing one owner-worker query per sample.
OTLP and embedded partition fan-out use the same unordered grouping strategy,
while query workers share immutable query slices and a cached ordered worker
snapshot instead of rebuilding those structures for every shard.

Run the server and load generator on separate recorded CPU sets. Compare the
same corpus with one, four, and sixteen shards while retaining the dial9 trace
segments. On Linux, enable schedule profiling only when the host permits the
required perf events; otherwise the trace still provides Tokio worker,
process-resource, and userspace CPU evidence but cannot explain kernel
off-CPU movement.

The load generator assigns each worker a distinct stream/resource identity so
native and Loki requests spread across logical partitions. Reusing one identity
for every worker collapses a multi-worker run onto one route and invalidates
shard-scaling conclusions. Native load runs use the normal `AppendUntracked`
path by default. Add `--retryable` when measuring replay-safe request receipts;
that mode intentionally persists and syncs one idempotency receipt per request
and must be compared separately from the untracked throughput path.

## Head-to-head harnesses

The heavyweight scripts run on Linux and require Docker, a requested number of
physical CPU cores, and the platform tools checked by each script. They use
pinned container image digests. They never download or provide a benchmark
corpus.

Set SOURCE to an immutable Docker json-file input. Set EXPECTED_SHA256 and
EXPECTED_FILE_BYTES when comparing runs; the scripts accept empty values for
exploratory local work, but public evidence should always set both.

~~~text
SOURCE=/data/telemetry/docker-json.log \
EXPECTED_SHA256=replace-with-the-corpus-sha256 \
EXPECTED_FILE_BYTES=replace-with-the-corpus-byte-count \
scripts/run-head-to-head.sh
~~~

The available harnesses are:

| Script | Purpose | Additional input |
| --- | --- | --- |
| scripts/run-head-to-head.sh | Structural-storage comparison with ClickHouse | SOURCE |
| scripts/run-loki-benchmark.sh | Loki wire-ingest comparison | SOURCE |
| scripts/run-clickhouse-head-to-head.sh | Server ingest and query comparison with ClickHouse | SOURCE and locally built server/load binaries |
| scripts/run-signal-clickhouse-head-to-head.sh | Synthetic trace and metric storage/query comparison | Locally built binaries; no external corpus |
| scripts/run-query-head-to-head.sh | Pack-query comparison | SOURCE, a source archive for provenance, and a compatible shard-stream checkout |
| scripts/run-cold-query-head-to-head.sh | Cold-query comparison from retained artifacts | A completed baseline run, compatible shard-stream checkout, deterministic-simulation checkout, and source archive |

For the two scripts that need a companion checkout, pass SHARD_STREAM_SOURCE
explicitly. The query and cold-query scripts record its revision and source
tree hash. Cold-query runs also require a previously generated baseline and
therefore are not a first-run benchmark.

## Publishing a result

Attach the result directory or a durable artifact to the pull request or
release candidate. Include:

- the Git commit and a clean/dirty worktree status;
- command line and relevant environment variables;
- corpus origin, SHA-256, and byte count;
- host model, kernel, storage type, and physical CPU set;
- Rust toolchain and competitor image or binary digest;
- configuration values that affect ingestion, compaction, cache state, or
  query iterations;
- verification results, including accepted record counts and exact-query
  comparisons where the harness provides them; and
- a clear statement of the measured metric and its units.

Do not publish production logs, credentials, private host names, or
machine-specific paths. Use synthetic or otherwise redistributable corpora
when results must be shared publicly.

## Continuous validation

The release gate verifies format, lint, tests, documentation, release build,
and supply-chain checks:

~~~text
scripts/release-gate.sh
~~~

For a workload-specific benchmark, use the matching compatibility guide
and the [competitive harness](https://github.com/d-tietjen/shard-telemetry/blob/main/competitive/README.md).
See [ClickHouse](compatibility/clickhouse.md), [Loki](compatibility/loki.md),
and [telemetry interfaces](compatibility/telemetry.md).
