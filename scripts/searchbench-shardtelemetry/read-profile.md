# Profile a bounded S3 reader

For a diagnostic run build the server with the `s3-read-observations` feature.
It includes the existing `s3-client-observations` feature. The normal build
omits both recorders. No stored object or wire format changes.

```sh
cargo build --locked --release --features eden-logger,s3-read-observations \
  --bin shard-telemetry-server
```

Use a fresh, memory-bounded read-only server for each [query pair](pairs.md).
Set both `ST_S3_CLIENT_OBSERVATIONS` and `ST_S3_READ_OBSERVATIONS` to **different
new files** in a private directory. Set these on the reader process only.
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
