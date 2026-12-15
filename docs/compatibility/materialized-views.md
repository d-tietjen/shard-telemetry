# Native materialized view compatibility

The native writer and reader provide the bounded subset below. The
[stock ClickHouse bridge](clickhouse.md) remains available for full SQL on
URL relations. A URL scan does not deliver insert blocks to a native view.
The comparison target is [ClickHouse 26.3.17.56 LTS](https://github.com/ClickHouse/ClickHouse/blob/v26.3.17.56-lts/docs/en/sql-reference/statements/create/view.md).
External engines and replicated deployments have additional behavior.

## Clause matrix

| Area | Incremental | Refreshable |
| --- | --- | --- |
| `CREATE MATERIALIZED VIEW [IF NOT EXISTS]` | Starts at stable signal offsets or the named input's current generation. Each new block runs the SELECT. | `REFRESH EVERY` or `REFRESH AFTER`. The first complete SELECT starts on creation unless `EMPTY` or a dependency prevents it. |
| `TO` and `ENGINE` | Existing named projection or an owned engine from the [incremental guide](../guides/materialized-views.md#native-compatibility), including MergeTree, SummingMergeTree and [AggregatingMergeTree](../guides/aggregate-states.md). | Owned MergeTree with `ORDER BY` only. No TO or other target engines. |
| Columns and defaults | Match aliases by name and require exact scalar types or aggregate state signatures. A TO destination can supply defaults. | A self-read requires declared output columns. SQL declarations accept scalar types and must match the inferred names, types, nullability and order. |
| Direct writes | Independent named projections accept `INSERT VALUES`. Signal inserts use explicit log columns or typed ingestion. | Write to the inputs and refresh the view. |
| Input | Six [signal relations](clickhouse.md#rust-analytical-source), named projections and incremental aliases. Only the left input fires. A refreshable result cannot drive an insert chain. | Each attempt reads retained signals and selected generations of named inputs, including other scheduled views. A self-read sees the previous selection. |
| `SELECT` expressions | Scalar fields, aliases, [UTC buckets, count and integer sum](../guides/hourly-totals.md), and supported [State and Merge expressions](../guides/aggregate-states.md#compatibility). | Same bounded expressions, over the full retained selection. Arbitrary functions, unions and windows are unsupported. |
| `WHERE`, `DISTINCT`, `ORDER BY`, `LIMIT` | Conjunctive scalar predicates and NULL tests. Duplicate elimination, ordering and limits apply per block. | The clauses apply once per complete SELECT, before writing its result. |
| `JOIN` and subqueries | [One INNER or LEFT equality join](../guides/materialized-view-joins.md#supported-sql-and-limits). Each side can project and filter fields in a FROM subquery. New dimension rows alone never fire the view. | Same bounded joins and FROM subqueries. Changes in either input become visible at refresh. Neither family supports scalar expression subqueries or correlated subqueries. |
| `POPULATE`, `INSERT SELECT` | [Owned population and explicit backfill](../guides/materialized-view-history.md). TO with POPULATE is rejected. INSERT SELECT appends by position without advancing trigger offsets. | No population, direct insertion or backfill into a scheduled result. Use an initial or manual refresh. |
| Activation and schema | `DETACH`, `ATTACH` and compatible `MODIFY QUERY`. A named projection accepts scalar `ADD COLUMN` when no active view reads or writes it. | `ALTER TABLE ... MODIFY REFRESH` replaces the scheduling policy. No DETACH, query or target schema changes. |
| `OFFSET`, `RANDOMIZE FOR` | Unsupported. | Offset only with EVERY. UTC calendar or fixed periods. A centered window uses reproducible per-definition and per-slot jitter. |
| `DEPENDS ON` | Insert chains follow the physical source. No scheduling dependencies. | Same-tenant scheduled parents only. EVERY waits for completed parent slots. Unresolved names, mixed cycles and chains deeper than eight stages fail validation. |
| `APPEND` | Each nonempty output appends. A filtered block can advance the source position without writing rows. | Explicit APPEND retains equal snapshots. An empty append records the attempt without adding a generation. Default replacement selects all rows atomically, including an empty result. |
| `SETTINGS` | `materialized_views_ignore_errors` on INSERT. Other insert settings are unsupported. | `refresh_retries`, `refresh_retry_initial_backoff_ms` and `refresh_retry_max_backoff_ms`. No arbitrary SELECT settings. |
| Controls | `retry_materialized_views()` for retained input. `OPTIMIZE TABLE ... FINAL` for supported mergeable targets. | Single-view `SYSTEM STOP`, `START`, `CANCEL`, `REFRESH` and `WAIT VIEW`. No PAUSE, all-view controls or coordination through Keeper. |
| Inspection | `materialized_views` includes positions, target row count and last error. | Same API plus [system.view_refreshes](../guides/refreshable-views.md#inspect-systemview_refreshes). The 17 fields follow the [pinned source](https://github.com/ClickHouse/ClickHouse/blob/v26.3.17.56-lts/src/Storages/System/StorageSystemViewRefreshes.cpp#L25-L47). No `last_refresh_result` column. |
| Names and lifecycle | Tenant-local identifiers, `SHOW TABLES`, `SHOW CREATE`, `DROP`. An external target survives DROP. | Same discovery. Remove dependents before dropping a parent. Dropping an owned view removes its public alias. |
| Excluded for both | No SQL CREATE TABLE, user management, replication, cluster DDL, SECURITY, DEFINER, COMMENT, arbitrary engine settings or cross-tenant references. | Same exclusions. A detached reader cannot mutate a definition, insert or control the owner's worker. |

The [pinned parser](https://github.com/ClickHouse/ClickHouse/blob/v26.3.17.56-lts/src/Parsers/ParserRefreshStrategy.cpp#L72-L77)
rejects AFTER with DEPENDS ON. The [pinned task](https://github.com/ClickHouse/ClickHouse/blob/v26.3.17.56-lts/src/Storages/MaterializedView/RefreshTask.cpp#L316-L325)
also rejects adding or removing APPEND in an ALTER. Repeat APPEND to keep
it. These two executable rules differ from the prose examples. The native
writer rejects invalid dependency names before selection. Stock ClickHouse
can leave such a view waiting indefinitely.

The scheduler compares nominal slots as in the
[dependency check](https://github.com/ClickHouse/ClickHouse/blob/v26.3.17.56-lts/src/Storages/MaterializedView/RefreshTask.cpp#L1034-L1057).
A faster child can run again while the parent's next nominal slot is
later than the child's. The native worker also requires an actual successful
selection and checks the latest covered period when overdue. Manual REFRESH
bypasses these gates. Inspect the predecessor before forcing a dependent.

## Recovery and data loss

* **Incremental inserts** commit the source independently. Failure can
  leave only some destinations advanced. Inspect `committed_source()` and
  the view positions. Ignoring errors preserves the source acknowledgement,
  while a new INSERT identity can duplicate source rows. Retry needs the
  exact retained input or published parent group. Missing input is an
  explicit gap. Restore it or rebuild the affected result. No replay can
  recover original data deleted from every copy.
* **Population and attachment** can miss concurrent inserts. Pause input
  or use a [fixed-cutoff backfill](../guides/materialized-view-history.md).
  Source deletion, correction or expiration does not retract previously
  inserted rows.
* **Replacement** discards the previous selection only on a complete
  commit. A failed scan or cancelled upload keeps the old result. A
  successful refresh over a shortened retention window can remove old
  results, including all rows. Configure [reader grace](../guides/refreshable-views.md#reading-across-a-replacement)
  to cover independent reader lifetimes.
* **APPEND** publishes at most 1,024 output rows per block. A failure or
  cancellation can leave an exact visible prefix. Retry selects all
  retained input again, so values in the prefix can reappear. History
  consumes space for every snapshot and is outside replacement retirement.
* **Directory changes** use a conditional update. If the reply and the
  confirmation read both fail, the owner resolves the pending edit before
  using cached definitions again. Check the visible definition before
  retrying a change. Temporary detaches reactivate at owner restart.
  Reopen independent readers after DDL. Upgrade readers and writers before
  publishing new clauses or metadata.

## Memory, storage and visibility

A slow source scan leaves the projection writer available. Staging and
publishing a refresh group use the store's single projection writer slot.
APPEND releases the slot between groups. A competing direct projection
append can return `projection publication in progress` before writing.
Retry it with the same expected generation once the slot is free.

A signal insert can report the same error **after** committing its source
block. Under the default policy, inspect `LokiApiError::committed_source()`.
If it contains a receipt, preserve the offsets and use
[`retry_materialized_views()`](../guides/materialized-views.md#source-delivery-failures-and-retries)
to advance the view. Submitting a new insert can duplicate the source rows.
CANCEL and STOP release the slot when the active attempt exits.

Both families share the same bounded projection reader. A target query
never reconstructs missing data from the source. The directory admits up
to 64 views across tenants and 256 KiB, subject to the configured control
limit. A query must also fit the scan, retained row and byte limits. A
small LIMIT can bound returned rows while a join or grouping still needs
more memory than the available allowance.

Count retained row slots, string buffers and separately allocated
[aggregate states](../guides/aggregate-states.md#bounds-and-recovery)
when sizing a result. On 64-bit targets a state of up to 28 encoded bytes
fits in the slot. The [refresh counters](../guides/refreshable-views.md#inspect-systemview_refreshes)
count the full encoded state, including inline bytes, plus one presence
byte and a four-byte length. Object requests and transferred bytes are
measured separately.

Replacement and explicit consolidation can temporarily require the old
and new generations at once. Size the retirement allowance for outstanding
pins, staging leases and reader grace. Keep [cross-process reader grace](../guides/refreshable-views.md#reading-across-a-replacement)
long enough for remote reads and clock skew. When a staged write expires,
the writer conditionally updates the selected pointer before deleting
staged objects, so a delayed request cannot select discarded data.
APPEND retains the history itself.

## Reproduce the comparisons

Run the focused contract and instrumented local object-tier cases from the
repository root.

~~~sh
cargo test --locked --lib --test s3_object_store --all-features -- projection materialized summing aggregating populate backfill join chain refresh tier::tests:: repack embedded::runtime::tests:: --nocapture --test-threads=1
~~~

The [shared SQL](../../tests/data/refresh-controls/control.sql) and
[expected ordered rows](../../tests/data/refresh-controls/expected.jsonl)
compare an incremental alias, dependent replacement and append history.
The [rejections](../../tests/data/refresh-controls/invalid.sql) check the
two version-specific errors above. The hosted oracle invokes
`scripts/run-clickhouse-compatibility.sh` with the pinned binary and
the configured [fixture server](clickhouse.md#differential-gates).
To check only this control with a matching local binary, use

~~~sh
fixture=tests/data/refresh-controls
clickhouse local --version
set -o pipefail
sed '/^SELECT /s/;$/ FORMAT JSONCompactEachRow;/' "$fixture/control.sql" |
    clickhouse local --multiquery --output_format_json_quote_64bit_integers=0 |
    sed -E 's/("([^"\\]|\\.)*"|,)[[:blank:]]*/\1/g' |
    diff -u "$fixture/expected.jsonl" -
~~~

For S3 or MinIO, use credentials scoped to a disposable test bucket and
prefix. Set `SHARD_TELEMETRY_S3_TEST_BUCKET`, `SHARD_TELEMETRY_S3_TEST_PREFIX`
and the applicable `SHARD_TELEMETRY_S3_TEST_REGION` or
`SHARD_TELEMETRY_S3_TEST_ENDPOINT`. The test creates a unique child prefix.
Teardown lists and deletes test objects in that prefix.

~~~sh
cargo test --locked --test s3_object_store --all-features -- --ignored --exact embedded::refresh_controls::dependent_refresh_controls_s3 --nocapture --test-threads=1
~~~

Check that the named test ran and passed. Use the same revision, build
profile and storage endpoint for any comparison. The local object-tier
case exercises the same contract without a network service.

## Interpret the measurements

The [combined case](../../tests/s3_object_store/refresh_controls.rs) opens
independent directories with the Reader and Writer memory profiles, each
at 256 MiB. Both use the published log and view data and report read-only
access before `mark_ready()`. Each profile observes a different input
size because the owner inserts another block while previous results are
pinned. This tests visibility during writes. Use identical inputs for a
direct performance comparison.

* **Reader checks** start after runtime open. An oversized typed or SQL
  status query must leave all request counters unchanged before catalog
  discovery. Discovery includes opening the two pins. Cold SQL and warm
  typed measurements each cover the incremental and replacement queries
  together. Warm reads must add no object requests. The reader checks
  for zero source reads and zero writes in every measured phase.
* **Publication** reports source and target requests separately. The
  automatic release case creates an empty parent and a waiting child in
  another tenant. Only the parent receives a manual request. Its cost
  includes setup, insertion and publication of both results.
* **Fresh disk** follows a graceful shutdown in the same process. A new
  reader checks the exact ordered incremental, replacement and append
  values and the automatically released child's first result.

The [measurement helper](../../tests/s3_object_store/measure.rs) prints
full GET, range GET and HEAD counts followed by full and range bytes on
reads. In the replacement and history cases, the query after insertion
but before manual refresh has its own timing and request counters.
The latest-result measurement starts after the old pin has been checked.
Publication combines the two read byte counts. PUT counts and uploaded
bytes cover immutable writes. Conditional pointer updates have a separate
CAS count and their bytes are excluded. Returned buffer capacities and
the Linux process high-water mark describe different memory costs.
The counters exclude startup and test teardown. They cannot establish
per-query allocator traffic, network overhead or provider charges.
