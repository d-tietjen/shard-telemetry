# Compare the public log ingestion paths

Run from `scripts/searchbench-shardtelemetry` in a source checkout.
The loader is a separate, non-published package. Its [lockfile](Cargo.lock)
pins the [public mapper](https://github.com/eden-dev-inc/eden-logger/blob/3a125a70b3474d45690d21a2a36de5c94d15944b/crates/eden_logger_export/src/mapper.rs)
and declared logger at one revision. The path dependency uses the engine
in this checkout. Refresh the tool lock when that path package changes
version or dependency requirements. Keep the exporter out of the engine.

## Offline correctness

The tests use literal rows and synthetic receipts. A temporary embedded
store exercises reads between appends, during ingestion and after the last
ACK under both memory profiles. Two tests open ephemeral loopback listeners
to count native and HTTP bytes independently.
They require Rust 1.93 and Python 3.10 or newer. After Cargo has cached the
locked dependencies, add `--offline` to its test and lint commands. They
need no external service, corpus, bucket or credentials.

~~~bash
cargo fmt --manifest-path rust/Cargo.toml --all -- --check
cargo clippy --manifest-path rust/Cargo.toml --locked --all-targets -- -D warnings
cargo test --manifest-path rust/Cargo.toml --locked --all-targets
cargo test --manifest-path ../../Cargo.toml --locked --lib --features s3-client-observations -- s3_object_store::
python3 -B -m unittest -v test_inventory.py test_loader.py test_pairs.py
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
  --features eden-logger,s3-client-observations --bin shard-telemetry-server
cargo build --manifest-path rust/Cargo.toml --locked --release
loader="$PWD/rust/target/release/shard-telemetry-loader"
sha256sum "$loader" "$ST_BINARY" rust/Cargo.lock "$ST_PRODUCT_ROOT/Cargo.lock"
~~~

The example assumes the default Cargo target directories. Supply
`ST_PYTHON` with PyArrow 22.0.0, blake3 1.0.8 and the original OTLP
adapter dependencies. Set `ST_SHARDS`, `ST_RUNTIME_WORKERS`,
`ST_TENANT_PARTITIONS`, `ST_MAX_RAM_BYTES`, `ST_CPU_SET` and
`PHYSICAL_CORES` for the allocated host. Apply one external memory cap
of `ST_MAX_RAM_BYTES` across all participating processes together. Bind
them to the assigned cores and keep separate process observations too.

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

## Reserve loader memory

Use the same pin, byte limits and headroom across all ingestion arms.
Run the plan after setting the destination environment for the arm.
This command opens no store or network connection.

~~~bash
"$loader" --cores "$PHYSICAL_CORES" --profile writer \
  memory-plan --manifest pin.json > memory.json
engine_bytes=$("$ST_PYTHON" -c 'import json; print(json.load(open("memory.json"))["engine_bytes"])')
~~~

The pinned request allowance must match `ST_LOAD_MAX_REQUEST_BYTES`.
The planner subtracts `loader_bytes` from the host cap before opening
the embedded runtime. It reserves the Arrow batch, neutral input and
decoded rows, then the larger of the two conversion allowances.

* `logger_bytes` covers one reusable batch, registration handles, the
  source index, borrowed attribute views, one origin and up to one source
  entry per row, plus a 32 MiB sender window. Only one submission can be
  outstanding. The pool lease ends after its last receipt or error.
* `projection_bytes` allows for owned events, metadata projections, the
  direct producer's source index and a serialized request. The index uses
  1,024 slots (24 KiB on a 64-bit target) and resets on every input batch.
  Each slot points to a previously converted event. Only a full match of
  the resource, scope, schema URLs and ordered attributes permits reuse.
  A collision rebuilds the projection. Record order and batch boundaries
  stay unchanged.

The plan adds `observation_bytes` of 512 KiB on every arm, including the
controls. This covers the sender's 64 KiB file buffer, record scratch,
HTTP/1 connection buffers and bounded response under the same host cap.

`ST_LOAD_HEADROOM_BYTES` adds 128 MiB by default for process overhead,
Python materialization, codec scratch and other untracked allocations.
Include [S3 client recording](../verification.md#record-s3-client-attempts)
in this allowance for every arm. Each observed store has a 64 KiB writer,
one fixed-size pending record per active provider operation and a response
body wrapper per open reply. Include client setup in the measured peak.
Set it from measured peaks for the intended deployment. This split is a
planning allowance. Only the external cap enforces aggregate memory.
Record actual peak memory and the applied limits independently. A plan
with no remaining engine allowance fails before opening a destination.
The runtime also validates its own plan against the selected topology.

The load receipt repeats the split under `memory`. Preserve the total
host cap in `settings.ram` and the launch witness. Include the smaller
`engine_bytes` in that witness, including for the original OTLP control.
Apply it to each standalone writer, fresh reader and
[pair collector](../pairs.md#run-after-admission), keeping the shell's
total cap unchanged. Confirm the actual launch settings from the server.
The Rust client cannot inspect its memory cap.

~~~bash
# Run only for a standalone server, after its install step.
ST_MAX_RAM_BYTES="$engine_bytes" ./start
~~~

## Stream input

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

The producer materializes up to 1,024 rows at a time inside the same frame.
It reuses strings within each slice, including attribute keys and values,
and walks map offsets in order to preserve duplicate keys and empty maps.
Temporary dictionaries skip vectors larger than 1 MiB or 65,536 entries.
Bodies and trace and span IDs pass through directly.
The emitter checks the three attribute maps once per batch when all maps,
keys and values are non-null and both child vectors contain UTF-8 strings.
Otherwise it validates each pair as it does during pinning. Scalar fields
and IDs are always checked per row. Pinning and independent readback use
the original Arrow conversion. The ordered digest covers the
same uncompressed stream bytes regardless of the internal slice boundaries.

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
| Direct logger batches | `--arm declared` | `EmbeddedTelemetryRuntime::append_eden_group` indexed durable receipt, then runtime drain |
| Negotiated native | `--arm native` | `ShardTelemetryClient::append_eden_group` per-slice indexed durable receipts, then server flush |
| Lossless control | `--arm embedded` | `append_log_events` on typed Rust events, indexed durable receipt, then runtime drain |

Keep the original sender and its output intact. Use one sending worker
when comparing source order. The legacy sender groups records by context
within a request. Each Rust arm makes one submission per input batch.
The public OTLP mapper shares envelopes for adjacent equal contexts.
Both logger arms borrow a table of resources and scopes and reference
it in original row order. The same 1,024-slot index as the direct
control checks the complete context before reuse. A hash collision
can add a table entry. The count across batches appears under
`transfers.source_entries`. Native partition routing can split one
submission across frames and change durable arrival order. The verifier
checks multiplicity without assuming a global storage order.

~~~bash
# Run this pipeline once for the chosen Rust arm in its own run directory.
taskset -c "$ST_CPU_SET" "$ST_PYTHON" stream.py emit "$corpus" pin.json |
  taskset -c "$ST_CPU_SET" "$loader" --cores "$PHYSICAL_CORES" --profile writer \
  load --arm "$arm" --manifest pin.json > receipt.json
~~~

For S3 client diagnostics, set `ST_S3_CLIENT_OBSERVATIONS` to a fresh
file outside the data directory on the process that opens the store.
Use `./start` for either OTLP arm or native, and the loader for embedded.
Choose another fresh file for every reader or restart.
See [record S3 client attempts](../verification.md#record-s3-client-attempts).

For an observed `native` or `logger-otlp` run, add
`--wire-observations sender.jsonl` to the load command. Choose a fresh
file outside the data directory. The loader uses the public native client
with a frame observer and a dedicated Hyper HTTP/1 client for observed
HTTP exchanges. The mapped arm still sends the same mapper output with
one request in flight, validates the OTLP response and flushes separately.
Without capture, the Rust loader keeps its reqwest client. The original
OTLP hook stays separate. Label observed runs by `wire_capture.client`
and include the file and [independent evidence](../verification.md#join-a-sender-fragment)
in the run record.

With `--read-interval-ms`, the same file also records the independent
native probe as `active_reads`. Recording is synchronous. Setup, ACK,
reads and settlement include observation work in each stage.
The process counters also include a final file flush
after settlement. Record the file's disk usage separately. A capture
failure invalidates the run and never triggers a resubmission.

The two logger destinations use `push_raw` for the original text control.
Each preserves the input string attributes, resource, scope, both clocks,
flags and IDs. To measure declared columns, use a fresh directory and
object prefix and repeat either arm with `--declared-templates`.

~~~bash
taskset -c "$ST_CPU_SET" "$ST_PYTHON" stream.py emit "$corpus" pin.json |
  taskset -c "$ST_CPU_SET" "$loader" --cores "$PHYSICAL_CORES" --profile writer \
  load --arm "$arm" --declared-templates --manifest pin.json > receipt.json
~~~

Set `arm` to `declared` or `native`. Keep every input, context boundary
and source digest the same. Pass `--declared-templates` to the independent
cold readback too. A declared row stores its definition as the typed body
and its arguments ahead of the original attributes. The reader must check
the full definition, render its typed arguments back to the exact message
and compare the remaining attributes against the source. Keep the raw
control results separate.

### Static logger declarations

The loader uses the same five application formats for every scale. Each
has one immutable declaration per logger level, registered once when the
destination opens. The registry has no corpus-derived literals or learned
statistics. A row matches at most one declaration.

| Format | Example | Unsigned columns |
| --- | --- | --- |
| `access` | `edge - - [date] "GET /a HTTP/1.1" 200 81` | `status`, `bytes` |
| `json-uint` | `{"count":81}` | `value` |
| `json-spaced-uint` | `{"count": 81}` | `value` |
| `kv-uint` | `job=upload count=81` | `value` |
| `words-uint` | `read 81 records` | `value` |

A line starting with a brace after leading whitespace uses the first
recognized numeric field. The matcher preserves the original JSON text
around that field and performs no JSON normalization. An access line
separates origin, date, method, target, version and trailing fields into
text slots. The status must be three digits from 100 to 999. Lines with
an equals sign use the first matching name and decimal token. Other
lines can match an interior decimal word between two spaces. Text slots
borrow slices of the body until the producer copies them into its batch.

Only canonical decimal `u64` values can fill the numeric slots. No sign,
exponent, leading zeros or rounding is permitted. Unrecognized messages
remain raw. A full producer buffer or a filtered row fails the run. The
262,144 value slots in a batch include record attributes and declared
arguments. Source fields live in the borrowed table. Reduce the pinned
batch size across every arm if these slots or the sender limit are
insufficient.

The `template_input` receipt reports the registry (`log-body-v1`, or null
for the raw control), registered templates, rows by template ID, raw and
declared row counts, original UTF-8 bytes in each group, and argument
values. These are staged counts. On a completed run they must cover all
acknowledged rows. Producer pool and registration handle bytes are
separate from static declarations, allocator overhead, conversion
scratch, encoded frames and storage. The startup measurement includes
registration. Conversion includes matching and staging. Count actual
wire bytes, stored definitions and indexes in the
[physical observations](../verification.md#attribute-storage-and-transfer).
Report coverage even when no rows match. The pinned source carries no
original declarations, so this arm measures the stated formats only.

### Mapping and timing

Internal batch identity, ordinal and audience fields remain separate from
source attributes. The direct control and both logger arms preserve the
original severity number and label, including zero and empty strings.
Logger declarations use one of five filtering levels. The public OTLP
mapper exports that level, adds `eden.audience`, collapses duplicate record
keys and clears flags. It can convert an unpaired span ID to an attribute.
These differences appear under `mapping.transformed_fields`. The default
refuses a changed batch. Use `--allow-mapped` only for a diagnostic run.
A transformed run and a negotiated envelope fallback are ineligible for
a lossless comparison. Preserve errors, warnings and unsupported rows.
Never add missing source fields to make an arm pass.

The first and last stages record opening, pool release and final
settlement separately. The input stage includes
waiting for the producer's file hashes, Parquet decoding and backpressure.
Producer counters overlap with delivery. Producer setup includes imports,
source hashing, manifest checks and file metadata. Producer CPU includes
that setup. The conversion stage covers
mapping, staging and OTLP construction. Logger conversion samples
separate staging and indexing, source views and group validation.
ACK time includes the native client's negotiation, encoding, bounded
retries and durable response,
or the embedded writer's routing and index wait. OTLP acceptance alone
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
Admission requires a successful nonempty page whose call interval overlaps
an ingestion call for a positive duration. A page can finish entirely
inside a call before its ACK. Reads in gaps between submissions or after
the final ACK cannot establish overlap. Any read failure disqualifies the
run. Keep the [probe counters](../verification.md#concurrent-reads)
with the receipt. The unchanged legacy OTLP hook has no reader.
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

The offline regression invokes the compiled loader in two child processes
with 17 updates each. It checks the recording, export and flush stages.
After each process exits it reopens the local store in a separate runtime
and checks the stored point and lifetime rollup. The enabled bridge must
persist one series with the expected identity and a cumulative value of
17. The disabled store must contain zero series. This readback takes place
outside the measured stages.

~~~bash
cargo test --manifest-path rust/Cargo.toml --locked --test bridge -- --nocapture
~~~

For separate control receipts, run each mode in a fresh local directory.

~~~bash
"$loader" --cores "$PHYSICAL_CORES" --profile writer bridge --count "$count"
# Select a fresh ST_ENGINE_DATA_DIR and ST_RUN_ID before this command.
"$loader" --cores "$PHYSICAL_CORES" --profile writer bridge --count "$count" --enabled
~~~

See [readback and cost accounting](../verification.md) before running or
scoring queries.
