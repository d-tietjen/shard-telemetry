# Incremental materialized views

Register a SELECT on an owned standalone writer backed by an object tier.
By default the view starts at the current stable end of each source partition.
For earlier rows, see [history and view changes](materialized-view-history.md). Every subsequent durable input block contributes a fresh
SELECT result to a [named projection](named-projections.md). An application
can read the result from an empty local directory using the same object prefix.
A query opens the target catalog and packed columns without reading source rows.

For dimension lookups and dependent targets, see
[joins and chains](materialized-view-joins.md).

For per-insert aggregation and consolidation, see [hourly totals](hourly-totals.md)
and [mergeable aggregate states](aggregate-states.md).

## Run a view

Call `mark_ready()` on the [embedded runtime](embedded-runtime.md) before
writing. Both `EmbeddedTelemetryRuntime` and `DurableTelemetryStore` expose the
same operations. Pass one statement at a time to `execute_materialized_view_sql`.
The first insert in this example precedes activation.

~~~sql
INSERT INTO logs (message, severity_number) VALUES ('before', 20);
CREATE MATERIALIZED VIEW IF NOT EXISTS Alerts ENGINE = MergeTree ORDER BY tuple() AS SELECT DISTINCT message AS label, severity_number AS level FROM logs WHERE severity_number >= 3 ORDER BY level DESC, label ASC LIMIT 2;
INSERT INTO logs (message, severity_number) VALUES ('a', 5), ('a', 5), ('b', 4), ('c', 3);
INSERT INTO logs (message, severity_number) VALUES ('a', 5), ('late', 7);
SHOW TABLES;
SHOW CREATE TABLE Alerts;
DESCRIBE TABLE Alerts;
SELECT label, level FROM Alerts ORDER BY level DESC, label ASC LIMIT 10;
~~~

The four rows are `('late', 7)`, `('a', 5)`, `('a', 5)` and `('b', 4)`.
DISTINCT and LIMIT start over with the second block. An empty append skips
dispatch. A nonempty block whose rows all fail WHERE advances the source
cursor without creating a target generation for this SELECT. A keyless
State reduction produces one empty partial in that case.

For an independent destination, use `create_projection` to define its schema.
The following example uses a destination whose field order differs from that
of the SELECT. The extra field receives its typed default.

~~~rust
use shard_telemetry::{
    AnalyticsRelation, EmbeddedTelemetryRuntime, LokiApiError, MaterializedView,
    OtlpLogEvent, ProjectionColumn, ProjectionSchema, ProjectionType,
    ProjectionValue as V, ViewColumn, ViewTarget,
};

fn publish(writer: &EmbeddedTelemetryRuntime) -> Result<(), LokiApiError> {
    let schema = ProjectionSchema {
        name: "destination".into(),
        columns: [("level", ProjectionType::Int32), ("label", ProjectionType::String),
                  ("missing", ProjectionType::UInt32)]
            .map(|(name, kind)| ProjectionColumn { name: name.into(), kind, nullable: false })
            .to_vec(),
    };
    writer.create_projection("demo", &schema)?;
    let view = MaterializedView {
        name: "reported".into(),
        target: ViewTarget::To("destination".into()),
        source: AnalyticsRelation::Logs,
        columns: [("message", "label"), ("severity_number", "level")]
            .map(|(source, name)| ViewColumn { source: source.into(), name: name.into() })
            .to_vec(),
        filters: vec![],
        distinct: false,
        order_by: vec![],
        limit: None,
    };
    writer.create_materialized_view("demo", &view, false)?;
    writer.append_log_events("demo", vec![OtlpLogEvent {
        timestamp_unix_nanos: 2_000_000_000_000_000_000,
        message: "api".into(),
        severity_number: 4,
        ..Default::default()
    }], true)?;
    let snapshot = writer.open_projection("demo", "reported")?;
    writer.drop_materialized_view("demo", "reported", false)?;
    let rows = writer.query_projection_sql("demo", "SELECT * FROM destination LIMIT 1")?;
    assert_eq!(rows.rows, vec![vec![V::Int32(4), V::String("api".into()), V::UInt32(0)]]);
    assert_eq!(snapshot.select_sql("SELECT * FROM reported LIMIT 1")?.rows[0].len(), 2);
    Ok(())
}
~~~

The equivalent view statement is
`CREATE MATERIALIZED VIEW reported TO destination AS SELECT message AS label, severity_number AS level FROM logs`.
Selecting through the view exposes the declared fields. Reading the target
directly also exposes fields filled with defaults and other appends to that target.
An owned target has a separate identity. `DROP VIEW Alerts` removes its
discovery entry and trigger. Recreating the view starts with a new empty target.
Previously pinned readers keep their immutable objects. DROP leaves those
objects in the archive, so account for retained space when cycling definitions.

## Source delivery, failures and retries

If CREATE or DROP loses its response and the directory cannot be read, the
writer reports an error. It resolves the change before the next source
append, view lookup or definition change. Retry on that writer once storage
recovers. A delayed request can still succeed. Check the selected definition
or use `IF NOT EXISTS` or `IF EXISTS` when retrying. The writer keeps existing
view cursors and errors and checks the directory only on recovery or DDL.

A block is one routed signal envelope in one physical source partition. A
producer batch can span several blocks. Logs, OTLP, native and in-process
producers use the same durable append path. An incoming span version contributes
a new row. Physical source retention and logical deletions do not retract
previous results. Filters, DISTINCT, ordering and the optional LIMIT operate
inside each block in that sequence. Output rows are matched by name, regardless
of the order of destination fields. The writer binds those names to physical
columns and validates the target schema when it loads the view. Inserts reuse
that mapping without fetching the schema again. Reopening validates it anew.

The source commits first. The view publishes its result and exclusive source
position through the same conditional target pointer update. A block already
covered by that position is skipped. Independent targets can publish different
prefixes when a later write fails. Inspect `materialized_views("demo")` for each
definition, fixed `activation_offsets`, current `next_offsets` by logical partition, last observed target version
and `last_error`. Under the default policy an insert reports a view failure.
`LokiApiError::committed_source()` returns the affected committed range. Preserve
that receipt. A fresh insert identity appends another source block.

~~~sql
INSERT INTO logs (message, severity_number) SETTINGS materialized_views_ignore_errors=1 VALUES ('warn', 4);
~~~

The setting returns the source acknowledgement while keeping view failures
visible. Rust callers can use `append_log_events_with_settings` or `append_telemetry_batch_with_settings` with
`InsertSettings`. A native retry with the original retry ID and identical
payload reuses the original offsets. A writer restart or
`retry_materialized_views()` attempts at most 128 missing blocks per call
across all partitions. A failing view keeps its position. Other views,
including those for other tenants on the same partition, can advance from
their own positions. Each call reports the first failure after that work.
When the allowance runs out, the next retry on this writer starts with the
following partition. A restart uses the same published offsets.
The normal retention path holds the required WAL prefix. Missing, reclaimed
or noncontiguous blocks leave the last complete position and an explicit
error for views that need them. Restore the matching source before retrying.
A detached reader never runs catch-up. It loads definitions and status at
first use. Reopen it after remote DDL to discover new definitions. A fresh
snapshot of a known view selects the latest published target generation.

## Native compatibility

The [view compatibility matrix](../compatibility/materialized-views.md) covers
both view families, operational controls and recovery after failed publication.

The reference is [ClickHouse 26.3.17.56 LTS incremental views](https://github.com/ClickHouse/ClickHouse/blob/v26.3.17.56-lts/docs/en/sql-reference/statements/create/view.md#materialized-view).
The [stock bridge](../compatibility/clickhouse.md) remains available for full
SQL. Reading a URL relation does not deliver an inserted block.

| Clause or feature | Native behavior |
| --- | --- |
| CREATE | `CREATE MATERIALIZED VIEW [IF NOT EXISTS] name` followed by exactly one destination and `AS SELECT`. Names are case-sensitive tenant-local identifiers. |
| TO | One existing named projection. Exact scalar types or state signatures, aliases by name. Omitted fields and required NULL fields use literal or type defaults. Nullable fields retain explicit NULL. No casts. |
| ENGINE | Owned `MergeTree`, [SummingMergeTree](hourly-totals.md) or [AggregatingMergeTree](aggregate-states.md) with optional empty parentheses. `ORDER BY tuple()`, one key or a parenthesized identifier list. Stable ascending order within each selected output part. Other engines, partition keys and engine settings are unsupported. |
| FROM | `logs`, `spans`, `span_events`, `span_links`, `metric_points`, `metric_exemplars`. Timestamp fields use signed Unix nanoseconds. Map fields and query-dependent relevance scores are unsupported. |
| SELECT | Explicit unique scalar fields with optional `AS` aliases. `DISTINCT`, conjunctive typed WHERE predicates, `ORDER BY` input fields or aliases, ASC/DESC, NULLS FIRST/LAST, optional LIMIT. [Grouped SELECT](hourly-totals.md) supports UTC buckets, count and integer sum. [State expressions](aggregate-states.md) also support keyless reductions. |
| Joins | [Join one dimension or chain targets](materialized-view-joins.md) with named projections, active views, qualified fields, filtered derived tables and INNER or LEFT equality joins. The left input drives inserts. |
| Lifecycle | `SHOW TABLES` lists this tenant's materialized views. `SHOW CREATE TABLE`, `SHOW CREATE VIEW`, `DROP VIEW [IF EXISTS]` and `DROP TABLE [IF EXISTS]` operate on view names. [History and changes](materialized-view-history.md) covers POPULATE, DETACH, ATTACH and supported ALTER. See [scheduled views](refreshable-views.md) for REFRESH EVERY, AFTER and APPEND history. Replication, ON CLUSTER, COMMENT, DEFINER and SQL SECURITY remain unsupported. |
| INSERT | Explicit `INSERT INTO logs (columns) [SETTINGS materialized_views_ignore_errors=0\|1] VALUES ...` accepts message, timestamp, observed_timestamp, severity_number, severity_text, event_name and flags. Other signals use typed ingestion. Named targets also accept direct VALUES inserts with all fields. [INSERT SELECT](materialized-view-history.md) backfills a target. Other settings and SQL CREATE TABLE are unsupported. |
| Reads | [Named projection SQL](named-projections.md) requires LIMIT on non-aggregate result queries. Aggregations enforce both distinct row and byte limits. Rust and SQL share the same bounded scanner. No fallback to the telemetry source. |

Writers probe the optional directory on startup so triggers are active before
the first insert. Detached readers defer this lookup to the first projection
or view operation. An absent directory adds one metadata request and no
payload reads. Subsequent lookups use the cached result. The parser accepts one statement up to 16 KiB. The directory covers up
to 64 definitions across all tenants and at most 256 KiB, subject to the
configured control-object limit. Activation reserves enough pointer space for
full-width offsets across all views sharing a target. Input decoding, retained rows, DISTINCT
tuples, packed output and reader snapshots are bounded by the embedded
runtime's work limits. The pack writer measures column widths while validating
each row group and reuses its staging buffers across columns. Reader scratch
growth stops at the smaller of the configured decode limit and 256 KiB.
DISTINCT keys, their scratch buffer and the output rows share one winner
byte limit. External target defaults and retained strings count against
that limit too. Exceeding a bound reports an error. An omitted
view LIMIT never silently truncates an output block. The recorder performs
no view work. With no matching definition, direct appends skip payload cloning,
decoding and object requests for views.

## Reproduce the contract

~~~sh
cargo test --locked --lib --test s3_object_store --all-features -- projection materialized --nocapture --test-threads=1
~~~

The [shared SQL control](../../tests/data/materialized/control.sql) runs
pre-existing rows, two view definitions, a filtered block, a block containing
duplicates and a late block. It checks ordered multiplicities and external
target survival after DROP. The [failure control](../../tests/data/materialized/failure.sql)
uses a stock destination CHECK constraint and a native staging fault.
Both distinguish a failed INSERT from a successful insert with ignored view
errors. The hosted pinned oracle runs these controls via
`scripts/run-clickhouse-compatibility.sh`. The object-store contract also
runs against disposable MinIO. Use the reported profile, request counts,
transferred bytes, retained result buffers, process high-water memory and
writer progress as fixture observations. They do not measure total allocator
traffic or establish throughput guarantees.
