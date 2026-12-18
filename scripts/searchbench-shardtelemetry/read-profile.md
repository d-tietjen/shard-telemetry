# Profile a bounded S3 reader

For a diagnostic run build the server with the `s3-read-observations` feature.
It includes the existing `s3-client-observations` feature. The normal build
omits both recorders. No stored object or wire format changes.

```sh
cargo build --locked --release --features eden-logger,s3-read-observations \
  --bin shard-telemetry-server
```

Use a fresh, memory-bounded read-only server for each [query pair](pairs.md).
With `collect_pairs.py --fresh-readers`, export `SEARCHBENCH_READ_PROFILE=1`.
Leave the two file names to the collector. It writes `Q01.s3.jsonl`,
`Q01.reads.jsonl` and, after shutdown, `Q01.profile.json` for the first
pair, and similarly for later pairs. The initial full readback is separate.
Keep the two capture digests in the report with your run evidence.

For a standalone diagnostic on one first request and at most one repeat,
set `ST_S3_CLIENT_OBSERVATIONS` and `ST_S3_READ_OBSERVATIONS` on the reader
process to **different new files** in a private directory.
Wait for normal shutdown. Each file must end with a count matching the
number of client attempts. A failed write makes the observations incomplete.
An observation failure cannot trigger another storage operation.

The second file contains timing and counters. Its attempt index joins to the
unchanged client file. Times in nanoseconds use a monotonic origin established
when the observer opens. HTTP query numbers begin at 1 for that process.
On a fresh pair, 1 is the first attempt and 2 is its repeat. Each bounded
worker retains the original number until settlement even after an abandoned
response. A refused request has its own HTTP status. Number 0 denotes work
outside a tracked scan, including open, maintenance and shutdown.

The observer uses fixed counters per synchronous owner and an additional
64 KiB buffered file per enabled store. Capture files grow with attempts
and completed work scopes. Provide disk headroom for the run. No object
paths, request arguments or payloads are recorded.

## Verify a capture offline

From this directory, supply the recorded digests for the same pair.

```sh
python3 -B read_profile.py Q01.s3.jsonl Q01.reads.jsonl \
  --client-sha256 "$CLIENT_SHA256" --trace-sha256 "$TRACE_SHA256"
```

The reducer checks both complete streams, their digests, timing order and
the shared attempt sequence. It accepts at most 100,000 attempts per pair.
Percentiles use nearest ranks over observed GET milestones. Counts for
logical reads exclude retries. Each attempted transfer contributes to actual
bytes, including incomplete bodies. Requested payload bytes and gap bytes
are known only for complete, unambiguous GETs. Unresolved transfers have
their own counter. A valid trace never turns a timeout into a passing answer.

## Interpreting measurements

Dispatch to runtime start measures queueing. HTTP issue to response headers
includes client work, network and service latency. First data measures the
first nonempty body chunk visible to the SDK. Body transfer ends when the
last chunk or stream terminator is observed. Empty responses have no first
data sample. A failed or interrupted response contributes only observed
milestones. Concurrent GETs count active HTTP attempts through SDK settlement.
Protocol version alone cannot prove connection reuse.

Linux worker CPU uses the thread clock. Index decoding, frame selection,
payload verification and decompression use frame or group boundaries.
For bounded aggregates the exact pass includes candidate reconstruction,
predicate evaluation and aggregation. Predicate CPU is a subset of that pass.
Clock reads themselves have a cost. Always compare an ordinary build with
the same workload and report failures at the original client deadline.

Frame coverage concerns in-scope descriptors the reader visited. A partially
resolved frame can require all its compressed bytes. Encoding counts apply
only to data actually decompressed. This observer never fetches skipped
frames. An abandoned scan describes its visited prefix only.

## Comparing range plans

Build with `s3-read-observations`. Set `ST_S3_READ_PLAN` before starting
a new reader for each trial. The default `adaptive` uses measured response
times. The `gap-1m` control joins gaps through 1 MiB within the same
window and uses the same prefetch depth. The `legacy` control uses the
previous serial range selection with the current decoder. A previous
release binary is needed to compare decoder costs. The ordinary build
always uses the adaptive plan.

Use a fresh cache for each first request and repeat it on the same process.
Hold the archive, queries, concurrency, service deadlines and memory limits
constant. Compare exact answers before quoting times. Include payload and
control GETs, bridged bytes, maximum request depth and worker CPU. Keep
timeouts and refused queries in the results.
