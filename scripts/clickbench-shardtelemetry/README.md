# ClickBench projection adapter

This experimental adapter measures partial coverage. It has no qualified
full-corpus result or score. It uses the [pinned ClickBench workload](https://github.com/ClickHouse/ClickBench/tree/f5ce0b18c97a87d4aa82efa76186237fb5a4e396)
and the existing SearchBench loader's Rust lockfile. No SQL engine runs
inside a measured query or the load.

## Layout and checks

The [public API](../../docs/guides/named-projections.md) allows 64 columns
per projection. One hit occupies two physical rows, with 57 source fields in
`hits` and 48 in `hits_extra`. Both store the same UInt64 file position.
The first also stores a constant UInt32 key for grouped counts. The loader
validates signed SmallInt before widening to Int32 and stores Integer and
BigInt as Int32 and Int64. The original Parquet encodes EventDate as epoch
days and EventTime, ClientEventTime and LocalEventTime as epoch seconds.
The writer preserves the signed days and checks that scaling each timestamp
to nanoseconds fits Int64. Invalid UTF-8 and nulls fail the load.

Both conditional appends must advance by exactly one generation and the
submitted row count. They are separate publications. Keep a failed writer
directory and prefix for inspection. Start a different run with a fresh pair.
All load and storage figures include both projections, their added fields,
indexes, controls and local files. Unclassified files count under `unknown`.
PUT traffic is separate from stored bytes.

After drain and writer exit a new embedded Reader opens the S3 archive.
It checks both schemas, generations and row counts and reconstructs all 105
cells in source order. A separate DuckDB Parquet scan checks every position,
type and value, including duplicates. It uses the pinned DuckDB load
conversions and [streams batches](https://duckdb.org/docs/stable/guides/python/export_arrow)
from the single source file. A forward cursor per projection reads up to
4,096 rows at a time on its original snapshot. Checking 99,997,497 hits
requires reading both copies of the row number across 199,994,994 physical
rows and 24,414 pages per projection. The report includes the combined
readback and comparison time. Full-scale duration and cost remain unverified.

The adapter attempts 28 queries (1–3, 5–8, 13, 15–18, 20, 25–27, 30–39
and 42–43). Queries 5 and 6 require the entire distinct set to fit the
native group budget. Inside timing, Rust finishes averages and offsets,
derives all 90 sums in query 30 from the native width sum and row count,
and computes query 36's checked differences from each grouped ClientIP.
Independent SQL resolves ties by first file position before applying limits
and offsets. Every answer must match in order on all three trials. The 15
unsupported queries, capacity limits, timeouts, failures and mismatches get
null times. A final input checksum failure invalidates all verified times.

Each triplet uses a fresh reader. Startup runs from process launch through
opening both snapshots. Trials run from request through response. The OS
page cache remains intact. Treat the first observation as
`no-cold`, followed by two warm observations. Do not compare with true cold
runs or publish an overall score.

## Reproduce

Run the offline checks from this directory with Rust 1.93.0 and Python 3.11+.
The physical Parquet test also requires PyArrow and DuckDB with
`to_arrow_reader`. It skips when either dependency is missing.

~~~sh
manifest=../searchbench-shardtelemetry/rust/Cargo.toml
cargo test --locked --manifest-path "$manifest" --example clickbench
python3 -B -m unittest -v test_adapter.py
~~~

For a separate authorized full run, use an isolated Linux host supporting
pidfds and child subreaping, with PyArrow, DuckDB and boto3. Provision a
dedicated empty S3 prefix with object version
listing, sufficient reader cache space and a new output directory name.
On rented infrastructure verify an independent scheduled stop before
starting and confirm shutdown on every exit. Supply `ST_S3_BUCKET`,
`ST_S3_REGION`, `ST_S3_PREFIX`, `ST_TENANT` and positive per-store
`ST_MAX_RAM_BYTES` and `ST_MAX_SSD_BYTES`. Set an external memory limit and
filesystem quota for the complete job. Allow for the input, retained writer,
one temporary reader at a time, SQL spill and filesystem overhead. Each
process needs address space for libraries and buffers beyond engine limits.
Use a clean build checkout and an independently recorded SHA-256 for
[the original input](https://datasets.clickhouse.com/hits_compatible/hits.parquet).
Point `CLICKBENCH` at the pinned upstream checkout. Keep reports and stderr
private until reviewed.

~~~sh
export ST_REVISION="$(git rev-parse HEAD)"
cargo build --release --locked --manifest-path "$manifest" --example clickbench
python3 -B adapter.py --binary ../searchbench-shardtelemetry/rust/target/release/examples/clickbench \
  --upstream "$CLICKBENCH" --input "$HITS_PARQUET" --sha256 "$HITS_SHA256" \
  --output "$NEW_RUN" --timeout "$QUERY_SECONDS" --wall-timeout "$WALL_SECONDS" \
  --process-address-space-mib "$PROCESS_MIB" --reference-memory-mib "$SQL_MIB" \
  --reference-spill-mib "$SPILL_MIB"
~~~

The per-query timeout covers reader startup and all three trials together.
The wall timeout covers hashing, ingest, S3 verification and SQL. The
guardian stops the worker's private process group on expiry, interruption,
worker exit or loss of the supervisor. It reaps orphaned children before
exiting. Keep the external job limit active through cleanup. Each run needs
a new directory. Only the supervisor publishes `report.json`, after the
worker exits cleanly and every child has settled. A failed run can leave
`failure.json` for diagnosis, temporary directories and a partial archive.
Do not use a failed run for comparisons. Keep the build revision, binary
digest, environment, allocation, rerun command and
`report.json` together. The driver and child CPU/RSS totals include
verification. Per-trial CPU and peak process RSS refer to the Rust reader.
