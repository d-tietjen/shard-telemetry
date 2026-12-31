# ShardTelemetry SearchBench adapter

The [Rust loader](rust/README.md) adds the public logger mapper, declared
embedded batches, negotiated native transfer and a lossless typed control.
It shares this adapter's Parquet reference and independent Arrow verifier.
The original OTLP hook keeps its default output and can optionally
[measure HTTP exchanges](verification.md#measure-the-original-otlp-sender).
Query definitions remain unchanged.

Run the adapter from this directory with a pinned [SearchBench checkout](https://github.com/javisantana/searchbench)
and the standalone release binary. The Python environment needs `pyarrow`,
`opentelemetry-proto`, and the corpus fetcher's `requests`.

For an S3 run, set these variables before invoking the harness.

| Variable | Value |
| --- | --- |
| `SEARCHBENCH_ROOT`, `ST_PRODUCT_ROOT` | Absolute SearchBench and ShardTelemetry checkout paths |
| `ST_BINARY`, `ST_PYTHON` | Exact standalone executable and benchmark Python interpreter |
| `SEARCHBENCH_DATA_DIR`, `SEARCHBENCH_DATASET` | Corpus parent directory and one of `otel_logs_100k`, `otel_logs_100m`, or `otel_logs_1b` |
| `ST_ENGINE_DATA_DIR` | New directory for this run's server data and log |
| `ST_S3_BUCKET`, `ST_S3_REGION`, `ST_S3_PREFIX` | Same-region object storage and an empty prefix unique to this run |
| `ST_TOKEN` | Per-run token for the loopback server |
| `ST_CPU_SET`, `ST_SHARDS`, `ST_RUNTIME_WORKERS`, `ST_MAX_RAM_BYTES` | Recorded CPU affinity, server topology and memory budget |
| `ST_LOAD_WORKERS`, `ST_LOAD_BATCH_ROWS` | Concurrent requests (1–4 for S3, 1–16 locally) and rows per batch (1–65,536) |
| `ST_LOAD_ARROW_MIB` | Decoded Arrow limit per batch. Accepts 16 (default), 32 or 64 MiB |
| `ST_LOAD_MAX_REQUEST_BYTES` | Client limit on each serialized OTLP body, 1–16,777,216 bytes. Defaults to 16 MiB |
| `ST_OTLP_OBSERVATIONS` | Optional new private file for original HTTP counts. Requires one loopback sender, `ST_RUN_ID` and a dedicated S3 scope |
| `SEARCHBENCH_QUERY_TIMEOUT`, `SEARCHBENCH_COLD_TIMEOUT`, `ST_FLUSH_TIMEOUT_SECONDS` | Warm and cold harness cutoffs and final flush deadline in seconds |

Run `./benchmark.sh --index` for ingestion and queries. If the server omits
`--version` (as in 0.4.0), the result records its executable SHA-256 digest
using `sha256sum`. Compare it with the extracted server file when reproducing a run.

The upstream corpus fetcher
uses `ST_PYTHON` unless you set `SEARCHBENCH_PYTHON`. Verify the corpus file
digests and set `SEARCHBENCH_SKIP_DOWNLOAD=yes` when using a pre-staged corpus.
The adapter verifies the declared S3 scale against the Parquet row count. The
small and 100M slices contain the first logical rows of the original 1B-row object.

The adapter sends the source attribute maps, resource and scope schema URLs,
scope name and version, trace fields, severity, and body through OTLP. The
corpus's nanosecond `Timestamp` is the event time. Its separate millisecond
`TimestampTime` is preserved in the OTLP observed-time field. The other
published engine configurations may omit that redundant input column.
`ServiceName` must agree with the resource's original `service.name` value.

The adapter checks file metadata before ingest and reads one Parquet file at
a time. It defaults to 4,096 rows per request for S3 and 8,192 locally. To
compare batch sizes, keep the input, worker count and server settings fixed
and use a fresh data directory and object prefix per run. A larger Arrow
window allows more decoded input while the serialized body stays capped at
16 MiB. Set `ST_LOAD_MAX_REQUEST_BYTES` to a smaller receiver limit when
needed. None of these switches changes the server's memory budget.

The loader checks decoded sizes before OTLP conversion and encoded sizes
before sending. An oversize batch fails the trial without silently splitting
the requested batch size. Reduce `ST_LOAD_BATCH_ROWS` if either limit is
exceeded. The final batch may be shorter. Responses are limited to 64 KiB.
Successful loads report all three batch limits.

Allow memory for the separate Python loader. It keeps up to two batches
per worker outstanding. The Arrow check uses the decoded batch's logical
byte size after Parquet decoding. Process memory also includes decoder
buffers, Python objects, protobuf messages and serialized bodies. Record
peak client and server memory separately and reduce concurrency on small
machines.

The Python loader decodes repeated attribute strings once per map column
in each non-null record batch. It preserves the order of the original pairs,
including duplicate keys. Dictionaries live only during batch conversion.
The independent verifier reads the Parquet values directly with Arrow.
Record client CPU and peak memory separately from the server when comparing
runs. The loader includes Parquet decoding and protobuf construction.

An OTLP response with no rejected rows records acceptance. The adapter
reports p50, p95 and p99 upper bounds in nanoseconds from a fixed-size
histogram. Each sample spans one batch's OTLP preparation through validated
response, excluding queue time and final flush. Both local and S3 runs wait
for a successful server flush before starting queries. The loader reports
elapsed time through that flush separately from acceptance. The size hook
reports current S3 object bytes and separately prints the local allocated bytes.
The caller should collect both sets of data before cleaning the benchmark
prefix. Process-level object store metrics count logical requests.

To reproduce the 2 GiB local control, omit `ST_S3_BUCKET` and use a new
`ST_ENGINE_DATA_DIR` with the same `ST_TOKEN` and `ST_CPU_SET` requirements
as the S3 run. Set the following variables before starting the benchmark.

```bash
export ST_MAX_RAM_BYTES=2147483648 ST_SHARDS=1 ST_RUNTIME_WORKERS=1
export ST_TENANT_PARTITIONS=4 ST_LOAD_WORKERS=4 ST_LOAD_BATCH_ROWS=1024
export SEARCHBENCH_DATASET=otel_logs_100k
./benchmark.sh --index
```

The server stores local state in `data/server` and immutable objects in
`data/objects`. The local size hook counts the apparent bytes in both.
Without an S3 bucket or a memory budget the adapter uses the original
development server. Only use a disposable data directory for that mode,
as indexing clears existing development data. The installer refuses to clear a
bounded run even if the memory setting is omitted.

For S3 and bounded local runs, the server query deadline is five seconds longer than the larger harness
cutoff. The query socket timeout covers that deadline and is at least 180 seconds.
Set `ST_READER_GRACE_SECONDS` above the server deadline for longer cuts.
The default local development router in 0.4.0 limits the pending writes wait
during `/flush` to 30 seconds. A longer client timeout cannot extend that wait.

## Check a settled corpus

Use [verify_readback.py](verify_readback.py) to check a running reader before
scoring. It reads local Parquet files and queries the reader's Arrow endpoint.
For independent S3 evidence, stop the writer and open a reader with a fresh
local directory, the same tenant, topology and S3 prefix. Keep the reader's
`ST_HTTP_PORT`, `ST_TENANT` and `ST_TOKEN` in the verifier's environment.
Collect the server's object-store counters before and after verification.
Reopen on another empty directory for the first timed cold query.

The following commands use the 100M slice and the dependencies used for
the 0.4.0 verification. Run them from the adapter directory in a separate
Python environment.

```bash
"$ST_PYTHON" -m pip install pyarrow==22.0.0 blake3==1.0.8
"$ST_PYTHON" verify_readback.py "$SEARCHBENCH_DATA_DIR/otel_logs_100m" \
  --expected-rows 100000000 --window-ns 200000000 \
  --source-workers 4 --arrow-workers 4 --arrow-read-mib 32 > readback.json
```

Pass the exact Parquet file or the directory containing `part_*.parquet`.
The verifier checks the row count, timestamp range and sum of BLAKE3-512
row hashes modulo 2^512. Duplicates count and arrival order is ignored.
It independently derives resource and scope IDs from the source fields,
compares typed attributes and checks the displayed message against its
typed body. A missing stream terminator, wrong schema or mismatched digest
fails the command. Inspect the exit code as well as the JSON result.

Only one time window is requested at a time. The first and last have open
outer bounds to detect extra rows. Both worker counts default to one.
Additional workers parallelize hashing and decoding on the client. They keep
one HTTP scan open at a time. With a RAM budget, the 0.9.5 standalone server
reserves enough query memory for one complete scan. Overlapping requests
can receive HTTP 429 even with spare CPU capacity. The verifier reports a
refusal as a failed run. It never retries a refused window for the score.

On POSIX systems, `arrow_client_cpu_seconds` includes the parent and its
workers during Arrow verification. The separate elapsed time includes
server processing, transfer and verification. Neither interval includes
the Parquet reference pass.

The default PyArrow read limit is 16 MiB. The 100M slice includes a request for
16,929,472 bytes, so the example allows 32 MiB. Use `--arrow-read-mib`
to select 16, 32 or 64 MiB within the client budget. Larger bodies fill
one contiguous buffer in chunks of at most 16 MiB. A request over the
selected limit fails before allocation. The JSON report includes the
limit and largest request in bytes. The verifier queues up to one serialized
batch of at most 8 MiB per worker and decodes larger batches inline.
Standalone verification converts up to 4,096 rows at once within the
selected byte limit. For a [pinned loader run](verification.md#check-the-cold-reader),
pass `--manifest pin.json` to apply the source pin's row and byte limits
to both Parquet and result conversions independently of the IPC read limit.
Allow additional client memory for Python objects, Arrow and Parquet buffers.
The server cap excludes those processes. For the first 100,000 rows, use `--expected-rows 100000`
and `--window-ns 20000000` to exercise ten windows.

Run all adapter and verifier tests with the dependencies above plus
`opentelemetry-proto` installed.

```bash
"$ST_PYTHON" -B -m unittest discover -v -p 'test_*.py'
```

## Compare results

Keep server restarts, OS cache settings, and independent S3 readback evidence
with the results. A fresh process can reuse local data. Record an S3 cold result
only when the selected reader actually fetched the required objects. Compare
result values and projections before ranking timings. The adapter anchors
regular expressions at both token boundaries to match the
[pinned ClickHouse queries](https://github.com/javisantana/searchbench/blob/1c980fe76da93132c3010d974e5746df7d276b10/clickhouse/queries.sql#L39-L46).
For example, Q18 accepts `connection` and excludes `disconnect`. Keep results
from unanchored adapters separate for Q16–Q19, Q46, Q58, Q74, Q82 and Q87.
Fuzzy predicates use Levenshtein distance. A transposition can cost two edits
where a Damerau–Levenshtein implementation charges one. Native relevance
scores omit corpus inverse document frequency. Compare top-K membership,
sort keys and ties separately, and label differences in scoring or ordering.
