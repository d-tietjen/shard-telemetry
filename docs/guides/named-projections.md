# Named projection targets

Store a typed result set per tenant and read it from an independent process.
The application supplies complete batches. A successful nonempty append
publishes one generation in the configured object tier. A reader needs the
tenant, exact target name and access to that same tier. Reading results never
opens a log, trace or metric stripe. To populate one of these targets from
incoming telemetry, use [incremental materialized views](materialized-views.md).
For historical INSERT SELECT and ADD COLUMN, use the
[view statement interface](materialized-view-history.md).

## Publish and read

Use an [embedded runtime](embedded-runtime.md) with an object tier and call
`mark_ready()` before writing. The same operations are available on
`DurableTelemetryStore`. Use one owned writer for a prefix. A detached source
or a host-managed append gate prevents projection writes.

This example assumes a new target in an already running writer. The input
names determine the destination columns, so their order can differ from
the schema.

~~~rust
use shard_telemetry::{
    EmbeddedTelemetryRuntime, LokiApiError, ProjectionBatch, ProjectionColumn,
    ProjectionFilter, ProjectionOp, ProjectionQuery, ProjectionSchema,
    ProjectionType, ProjectionValue as V,
};

fn publish(writer: &EmbeddedTelemetryRuntime) -> Result<(), LokiApiError> {
    let schema = ProjectionSchema {
        name: "Counts".into(),
        columns: vec![
            ProjectionColumn {
                name: "service".into(), kind: ProjectionType::String, nullable: true,
            },
            ProjectionColumn {
                name: "hits".into(), kind: ProjectionType::UInt64, nullable: false,
            },
        ],
    };
    writer.create_projection("demo", &schema)?;
    let batch = |hits, service| ProjectionBatch {
        columns: vec!["hits".into(), "service".into()],
        rows: vec![vec![V::UInt64(hits), service]],
    };
    let first = writer.append_projection(
        "demo", "Counts", 0, &batch(4, V::String("api".into())),
    )?;
    let old = writer.open_projection("demo", "Counts")?;
    writer.append_projection(
        "demo", "Counts", first.generation, &batch(8, V::Null),
    )?;
    assert_eq!(old.version().rows, 1);
    Ok(())
}

fn read(reader: &EmbeddedTelemetryRuntime) -> Result<(), LokiApiError> {
    let snapshot = reader.open_projection("demo", "Counts")?;
    assert_eq!(snapshot.schema().columns[0].name, "service");
    assert_eq!(snapshot.version().generation, 2);
    let query = ProjectionQuery {
        columns: vec!["service".into()],
        filters: vec![ProjectionFilter {
            column: "hits".into(), op: ProjectionOp::Ge, value: V::UInt64(8),
        }],
        limit: 10,
        ..Default::default()
    };
    let result = snapshot.select(&query)?;
    assert_eq!(result.rows, vec![vec![V::Null]]);
    assert_eq!(
        snapshot.select_sql("SELECT service FROM Counts WHERE hits >= 8 LIMIT 10")?,
        result
    );
    Ok(())
}
~~~

For S3, open the reader with the same bucket and prefix, a new empty data
directory and the Reader memory profile. For a local test, point both
`config.store.object_store_directory` values at one directory outside the two
data directories. Each runtime owns its own control and payload caches.

`open_projection` pins the selected root and the appendable final catalog page.
Drop the handle to release its share of the snapshot byte allowance. Call
`query_projection_sql("demo", sql)` to discover the latest complete generation
for a single statement. `select_sql` on an existing snapshot only accepts that
snapshot's name. Both paths return the same typed columns, rows and target
position.

### Read a snapshot in append order

For a full export, keep the snapshot open and read one page at a time.
The cursor uses published row offsets to skip earlier catalog pages,
groups and column frames.

~~~rust
let mut cursor = snapshot.cursor(0)?;
while let Some(page) = cursor.next_page(256)? {
    consume(page)?;
}
~~~

The start is a zero-based row position within this snapshot. Starting at
the row count returns `None`. A later position or a zero page size fails.
Each page contains all visible columns in schema order and identifies the
pinned generation. Equal rows occupy separate positions. Gaps and overlapping
ranges are invalid in a named projection.

Each call acquires the normal reader slot and obeys the query row, byte and
decoding limits. Failure leaves `position()` unchanged. Retry a capacity error
with a smaller page if the individual row fits. A cursor holds no read slot or
decoded rows between calls. The caller owns returned pages. Release a page
before requesting the next one to limit memory. Only reuse a position on
the same pinned snapshot, since a rewrite can change row positions.

~~~sql
DESCRIBE TABLE Counts;
SELECT service, hits FROM Counts ORDER BY hits DESC LIMIT 20;
SELECT service AS name FROM Counts WHERE hits >= 8 AND service IS NULL LIMIT 10;
~~~

## Semantics and limits

| Feature | Supported behavior |
| --- | --- |
| Destination | One case-sensitive identifier per tenant. Tenant strings occupy 1–1024 bytes. Names match `[A-Za-z_][A-Za-z0-9_]{0,127}`, including when quoted with backticks or double quotes. |
| Schema | 1–64 unique fields. `Bool`, `Int32`, `UInt32`, `Int64`, `UInt64`, finite `Float64` and UTF-8 `String`, each optionally nullable. [Aggregate states](aggregate-states.md) have a non-nullable signature. `DESCRIBE [TABLE] name` returns `name` and `type`. |
| Publication | Create and append through Rust. Each batch supplies every field by exact name. Duplicate, missing, unknown, non-finite and mistyped values fail. Repeating an identical creation is safe. Empty batches keep the same generation. |
| Projection | `SELECT *` or distinct stored column names with optional `AS` output names, followed by `FROM name`. Name and output collisions are rejected. Refer to stored names in predicates and sort keys. |
| Filtering | Conjunctions with `AND`. Compare a field to a typed literal using `=`, `!=`, `<>`, `<`, `<=`, `>` or `>=`. `IS NULL` and `IS NOT NULL` test presence. Comparisons involving NULL never match. Integer comparison preserves all 64 bits. Double a single quote inside a string. |
| Ordering | `ORDER BY` stored fields, per-key `ASC` or `DESC`, and `NULLS FIRST` or `NULLS LAST`. Defaults are ascending and NULLs last. Text uses byte order. Equal keys and omitted ordering preserve batch and row order. |
| Bounds | One statement up to 16 KiB with at most 64 filters and 64 order terms. `LIMIT` is required for non-aggregate SELECT. Zero returns only the output schema. The configured winner count and byte limits include hidden order keys. |
| Grouping | [Grouped SELECT](hourly-totals.md) and `ProjectionSnapshot::aggregate` support UTC buckets, count and integer sum. [State and Merge](aggregate-states.md) also support keyless reductions. Use scalar fields for group keys, filters and ordering. |
| Unsupported | SQL writes, DDL, other expressions, casts, joins, `OR`, offsets, settings and engine clauses fail on this interface. The [stock ClickHouse bridge](../compatibility/clickhouse.md) continues to support full SQL on its existing relations. |

A batch is staged under the writer's spool and published as one immutable
payload pack and query index. Each row group spans up to 1,024 rows and
256 KiB of encoded input before compression, subject to the runtime's smaller
frame and cache limits. Target group bytes, block counts and catalog controls
also apply. Split oversized batches before retrying. The scanner fetches the
columns needed for output, predicates and ordering. The shared range reader
can combine adjacent extents. A query without ordering stops at a complete
page. Sorting scans the matching groups with at most `LIMIT` retained rows.
A read fails if a bound is exceeded. Caller-owned batches and returned
results remain the application's responsibility.

Use the last observed generation on append. Publication stages all immutable
objects before conditionally selecting `CURRENT`. A failed upload leaves the
previous generation readable. Named readers use the schema and `CURRENT`
without probing the writer's `PENDING` marker. A target with a schema and
no selected generation is empty. Writers still check `PENDING` before
publishing a new generation. If the acknowledgement is uncertain, reopen
the target, check its position and reconcile the batch with the single
writer before retrying. A stale generation fails. Source acknowledgement
and projection publication are independent. A source append alone leaves
a named target unchanged.

## Check the contract

Run `cargo test --locked --test s3_object_store -- projection_local_reader --nocapture`.
The same contract runs as `projection_s3_reader` in the disposable MinIO job.
It publishes two batches, opens a fresh reader, and reports discovery and
cold and warm reads separately. The total tier traffic delta must equal
the projection-only traffic delta, with no source GETs or reader writes.
The [shared control](../../tests/data/named-projections/control.sql) runs
against stock ClickHouse in the compatibility job. Its SELECTs use explicit
tie keys so their output can be compared exactly.
