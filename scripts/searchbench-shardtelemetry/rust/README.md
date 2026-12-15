# Compare the public log ingestion paths

Run from `scripts/searchbench-shardtelemetry` in a source checkout.
The loader is a separate, non-published package. Its [lockfile](Cargo.lock)
pins the [public mapper](https://github.com/eden-dev-inc/eden-logger/blob/3a125a70b3474d45690d21a2a36de5c94d15944b/crates/eden_logger_export/src/mapper.rs)
and declared logger at one revision. The path dependency uses the engine
in this checkout. Refresh the tool lock when that path package changes
version or dependency requirements. Keep the exporter out of the engine.

## Offline correctness

These checks use literal rows and synthetic receipts. They require Rust
1.93 and Python 3.10 or newer. After Cargo has cached the locked dependencies,
add `--offline` to its test and lint commands. No listener, corpus, bucket or
credentials are needed.

~~~bash
cargo fmt --manifest-path rust/Cargo.toml --all -- --check
cargo clippy --manifest-path rust/Cargo.toml --locked --all-targets -- -D warnings
cargo test --manifest-path rust/Cargo.toml --locked --all-targets
python3 -B -m unittest -v test_loader.py
~~~

## Prepare a comparison

Use the [same adapter settings](../README.md) and pinned
[SearchBench input](https://github.com/javisantana/searchbench/tree/1c980fe76da93132c3010d974e5746df7d276b10).
Keep the hardware, region, complete physical cores, affinity, RAM cap,
tenant, logical partitions, shard count and query definitions fixed. Save
the server and loader executable hashes, both repository revisions, toolchain
and dependency locks. Use the same release build for every comparison.

~~~bash
set -euo pipefail
export ST_PRODUCT_ROOT="$(git rev-parse --show-toplevel)"
export ST_ADAPTER_DIR="$PWD"
export ST_REVISION="$(git rev-parse HEAD)"
export ST_QUERY_FILE="$SEARCHBENCH_ROOT/serenedb/queries.sql"
export ST_BINARY="$ST_PRODUCT_ROOT/target/release/shard-telemetry-server"
export ST_TENANT=benchmark ST_HTTP_PORT=32100 ST_OTLP_PORT=34318 ST_NATIVE_PORT=32101
export ST_LOAD_BATCH_ROWS=4096 ST_LOAD_ARROW_MIB=16 ST_LOAD_MAX_REQUEST_BYTES=16777216
export ST_LOAD_WORKERS=1 ST_FLUSH_TIMEOUT_SECONDS=600
cargo build --manifest-path "$ST_PRODUCT_ROOT/Cargo.toml" --release --locked \
  --features eden-logger --bin shard-telemetry-server
cargo build --manifest-path rust/Cargo.toml --locked --release
loader="$PWD/rust/target/release/shard-telemetry-loader"
sha256sum "$loader" "$ST_BINARY" rust/Cargo.lock "$ST_PRODUCT_ROOT/Cargo.lock"
~~~

The example assumes the default Cargo target directories. Supply
`ST_PYTHON` with PyArrow 22.0.0, blake3 1.0.8 and the original OTLP
adapter dependencies. Set `ST_SHARDS`, `ST_RUNTIME_WORKERS`,
`ST_TENANT_PARTITIONS`, `ST_MAX_RAM_BYTES`, `ST_CPU_SET` and
`PHYSICAL_CORES` for the allocated host. Use separate process and memory
accounting for the producer and standalone server. Bind the processes to
the assigned cores and apply the host memory cap externally. The engine
memory plan excludes loader buffers and process overhead.

For each scale, set `corpus` to a staged directory of `part_*.parquet`
and `rows` to its independently verified row count. Use 100,000 first
and then 100,000,000. Keep the 1B qualification separate. A pin contains
part names, order, byte sizes, SHA-256, an order-sensitive BLAKE3 digest
over framed input and an independent typed multiset reference. It also
binds the query file and client request limit. Regenerate older pins once
and reuse the exact file for all arms. Keep the reference pass outside
delivery timing.
For the original OTLP sender, set `SEARCHBENCH_DATASET` to
`otel_logs_100k` or `otel_logs_100m` and `SEARCHBENCH_DATA_DIR` to the
same corpus directory.

~~~bash
"$ST_PYTHON" stream.py pin "$corpus" --expected-rows "$rows" \
  --queries "$ST_QUERY_FILE" --max-request-bytes "$ST_LOAD_MAX_REQUEST_BYTES" \
  --batch-rows "$ST_LOAD_BATCH_ROWS" --arrow-mib "$ST_LOAD_ARROW_MIB" > pin.json
~~~

The neutral producer reads one Parquet file and one decoded Arrow batch
at a time. The Arrow limit applies after decoding. Reserve memory for
decoder scratch, Python columns, the output frame, Rust-owned strings,
logger buffers and codec work. Each batch starts with one JSON header,
followed by one compact UTF-8 JSON array per row in the original sixteen
columns' order. Maps are ordered lists of pairs. Event time is in ns and
observation time is in ms. The final line binds row count, source ID and
producer counters. The consumer checks the exact ordered input digest
before marking a run complete. Truncation, missing frames and trailing data
fail. A failed stream can have committed a prefix. Retain the receipts and
use a fresh destination for a new comparison.

Limits are 4,096 parts, 1 MiB per line or manifest, 65,536 rows,
262,144 attribute pairs and 64 MiB of neutral input per batch.
Use smaller batches if any allowance is exceeded. The producer rejects
missing, duplicate or extra columns and requires the original UTC timestamps.
It checks the number of map pairs before converting Arrow maps to Python.
A null or non-string map value, unsupported timestamp, mismatched service
or noncanonical ID fails the run. Empty trace and span strings encode
absence. Source null IDs have the same OTLP meaning. The pin reports
their counts separately in `null_ids_as_absent`. A present ID must be
nonzero lowercase hex.

## Run one isolated arm

Give each invocation a unique `ST_RUN_ID`, new `ST_ENGINE_DATA_DIR`
and dedicated, empty `ST_S3_PREFIX`. Set `ST_S3_BUCKET` and `ST_S3_REGION`
for S3. The embedded process uses the normal provider credential chain.
Keep tokens outside command lines and results. The two remote Rust arms
use authenticated loopback endpoints. Use the adapter's `install` and
`start` hooks with `ST_TOKEN` and a private `ST_TOKEN_FILE` for those
arms and the original control. For embedded arms create only the parent
`ST_ENGINE_DATA_DIR`, leaving its `data` child absent.

| Path | Invocation | Delivery boundary |
| --- | --- | --- |
| Original OTLP | Existing `./load` with `SEARCHBENCH_DATA_DIR="$corpus"` | Existing OTLP acceptance followed by server flush |
| Public logger OTLP | `--arm logger-otlp` | Exact `EdenLogOtlpMapper` output in OTLP/HTTP, validated acceptance, then server flush |
| Direct declared batches | `--arm declared` | `EdenLogger` indexed durable callback, then worker shutdown and runtime drain |
| Negotiated native | `--arm native` | `append_eden_batch` per-slice indexed durable receipts, then server flush |
| Lossless control | `--arm embedded` | `append_log_events` on typed Rust events, indexed durable receipt, then runtime drain |

Keep the original sender and its output intact. Use one sending worker
when comparing source order. The legacy sender groups records by context
within a request. The Rust integrations keep only adjacent equal contexts
together and preserve the original iteration order. Native partition
routing may change durable arrival order. The verifier checks multiplicity
without assuming a global storage order.

~~~bash
# Run this pipeline once for the chosen Rust arm in its own run directory.
taskset -c "$ST_CPU_SET" "$ST_PYTHON" stream.py emit "$corpus" pin.json |
  taskset -c "$ST_CPU_SET" "$loader" --cores "$PHYSICAL_CORES" --profile writer \
  load --arm "$arm" --manifest pin.json > receipt.json
~~~

The two declared arms stage the same original text, exact typed string
attributes, resource, scope, both clocks, flags and IDs. Source text carries
no declaration, so both use `push_raw`. Internal batch identity, ordinal
and audience fields remain separate from source attributes. The direct
control preserves all original severities. The logger has five levels.
The public OTLP mapper adds `eden.audience`, collapses duplicate record
keys and clears flags. It can convert an unpaired span ID to an attribute.
These differences appear under `mapping.transformed_fields`. The default
refuses a changed batch. Use `--allow-mapped` only for a diagnostic run.
A transformed run and a negotiated envelope fallback are ineligible for
a lossless comparison. Preserve errors, warnings and unsupported rows.
Never add missing source fields to make an arm pass.

The first and last stages record opening, attachment or negotiation,
producer shutdown and final settlement separately. The input stage includes
waiting for the producer's file hashes, Parquet decoding and backpressure.
Producer counters overlap with delivery. Producer setup includes imports,
source hashing, manifest checks and file metadata. Producer CPU includes
that setup. The conversion stage covers
mapping, staging and OTLP construction. ACK time includes the native
client's negotiation, encoding, bounded retries and durable response,
or the embedded worker's routing and index wait. OTLP acceptance alone
does not prove durable offsets. A flush success still requires independent
cold verification. Record the full pipeline wall time, standalone startup,
recovery and final shutdown in addition to the loader's counters.

The reported per-core denominator is the supplied physical core count.
Latency buckets use the ceiling of log2(ns). The final bucket includes
all larger values. Stage allocation counts are successful process-wide
System allocations and reallocations. Requested traffic counts initial
sizes and positive growth. Peak live bytes use requested sizes, excluding
allocator internals and non-Rust allocations. CPU and heap observations
include concurrent background work. Linux RSS and high-water RSS come
from `/proc/self/status`. Keep the separate server and producer CPU,
allocations, peak memory and cgroup observations with the result.

Run the embedded paths under both `--profile reader` and
`--profile writer`. Repeat on fresh destinations with
`--read-interval-ms 100` to start a separate one-row, 64 KiB reader.
Inspect successful nonempty reads, failures and reads spanning an ACK.
Admission requires a nonempty read that began before the last ACK and
finished after at least one ACK. Any read failure disqualifies the run.
On remote paths the server chooses its memory policy. A loader profile
argument cannot change it. Account for the server configuration separately.
The probe is independent of the 92 query pairs.

The standalone launch hook enables its recovery journal by default and
uses the balanced server memory policy. The embedded paths disable the
journal and use their selected memory profile. Count journal storage,
write traffic and recovery in the applicable arm. The original hook starts
its load clock after file metadata checks and includes protobuf construction
in each acceptance sample. Rust starts the delivery clock while waiting
for neutral input and samples acknowledgements after conversion. Use the
[comparison check](../verification.md#compare-admitted-runs) to disclose
these policy and timing differences.

## Fast Telemetry control

Run two separate processes with S3 **unset**, distinct local data directories
and the same count. Both record into the same type of registered counter.
Only the enabled process attaches the exporter and checks its single
durable point. Keep both reports outside corpus results.

~~~bash
"$loader" --cores "$PHYSICAL_CORES" --profile writer bridge --count "$count"
# Select a fresh ST_ENGINE_DATA_DIR and ST_RUN_ID before this command.
"$loader" --cores "$PHYSICAL_CORES" --profile writer bridge --count "$count" --enabled
~~~

See [readback and cost accounting](../verification.md) before running or
scoring queries.
