# Load history and change a materialized view

Use `execute_materialized_view_sql("demo", sql)` on an owned
[embedded writer](embedded-runtime.md). Pass one statement at a time.
[Incremental views](materialized-views.md) apply their SELECT to each
newly committed block. A historical SELECT runs once across the retained
rows in that selection. Both paths use the same typed filters, grouping,
DISTINCT, ordering, winner limits and packed target reader.

## Choose the history boundary

For a quiet source, an owned target can load existing rows during creation.

~~~sql
CREATE MATERIALIZED VIEW collected
ENGINE = MergeTree ORDER BY tuple() POPULATE
AS SELECT message AS label, severity_number AS level FROM logs;

SELECT label, level FROM collected ORDER BY label LIMIT 20;
~~~

**An insert committed during POPULATE can be missed.** The writer captures
exclusive input offsets, scans below them, then installs the trigger at the
current stable ends. Inserts between the scan boundary and activation have
no entry in this target. Retrying the trigger after a restart keeps this
gap. To obtain a complete result, pause ingestion through creation or use
a separate backfill with a fixed boundary. `TO` and `POPULATE` together
are rejected. `SHOW CREATE` describes the ongoing trigger and omits the
one-time population step.

### Safe cutoff with live log traffic

Create the trigger first, without population. Its first offsets stay fixed
even when the current processing position advances. Use the actual
`activation_offsets` from `materialized_views("demo")`, one exclusive cutoff
per logical partition. The following example assumes partition 0 had three
records at activation.

~~~sql
CREATE MATERIALIZED VIEW archive
ENGINE = MergeTree ORDER BY tuple()
AS SELECT message, partition, offset FROM logs;

INSERT INTO archive (partition, offset, message)
SELECT partition, offset, message FROM logs
WHERE partition = 0 AND offset < 3;

SELECT partition, offset, message FROM archive ORDER BY partition, offset LIMIT 20;
~~~

An event with an older timestamp and offset 3 goes through the live trigger.
Using a timestamp cutoff instead requires a guarantee that future arrivals
cannot cross it. Repeat the historical statement once per nonempty partition,
using that partition's own cutoff. Keep source retention and deletes stable
until the backfill finishes. Preserve the same view definition throughout.
For a grouped target that sums contributions, combine partial groups on
read. DISTINCT, ORDER BY and LIMIT apply independently per statement.
Separate selections do not reproduce a global top K.

The Rust API can derive a positional SELECT from the registered definition.
Run this example once for a **new** `archive` immediately after the CREATE
above, in place of the example SQL backfill.

~~~rust
use shard_telemetry::{
    EmbeddedTelemetryRuntime, LokiApiError, ProjectionFilter,
    ProjectionOp, ProjectionSelect, ProjectionValue,
};

fn backfill(writer: &EmbeddedTelemetryRuntime) -> Result<(), LokiApiError> {
    let view = writer.materialized_views("demo")?.into_iter()
        .find(|v| v.definition.name == "archive").expect("created archive");
    for (partition, end) in view.activation_offsets.iter().copied().enumerate() {
        if end == 0 {
            continue;
        }
        let mut select = ProjectionSelect::from(&view.definition);
        select.filters.extend([
            ProjectionFilter {
                column: "partition".into(), op: ProjectionOp::Eq,
                value: ProjectionValue::UInt32(partition as u32),
            },
            ProjectionFilter {
                column: "offset".into(), op: ProjectionOp::Lt,
                value: ProjectionValue::UInt64(end),
            },
        ]);
        writer.insert_projection_select("demo", "archive", &[], select)?;
    }
    Ok(())
}
~~~

Each `INSERT SELECT` appends one selection. It leaves trigger offsets
unchanged. Repeating a successful statement appends its rows again. Save the
chosen boundaries and reconcile an ambiguous response by inspecting the
target's generation and source identities before retrying. Split large
histories into disjoint bounded ranges. For exact totals with a concurrent
writer, use additive aggregates and verify progress in `next_offsets` and
`last_error`.

## Evolve a destination

Create an external projection named `destination` with one required string
field `label` through [create_projection](named-projections.md). The
following statements leave the destination readable throughout.

~~~sql
CREATE MATERIALIZED VIEW copied TO destination AS SELECT message AS label FROM logs;
DETACH TABLE copied SYNC;
ALTER TABLE destination ADD COLUMN level Int32 DEFAULT 9;
ALTER TABLE destination ADD COLUMN detail Nullable(String);
ATTACH TABLE copied;
ALTER TABLE copied MODIFY QUERY
SELECT message AS label, severity_number AS level FROM logs WHERE severity_number >= 3;
SELECT label, level, detail FROM destination ORDER BY label LIMIT 20;
~~~

While detached, the trigger and its alias disappear from the directory
listing. The destination and pinned snapshots remain readable. ATTACH
resumes at the then-current partition ends and skips the detached interval.
If a partition ends before its last saved offset, ATTACH refuses to move
backwards. Other triggers writing to the same destination preserve that
offset until the view is dropped.
For temporary detaches, the directory reserves space for full-width
partition offsets at restart. DETACH or a later directory change fails
before publication if it would consume that space.
Pause input or explicitly backfill the interval if needed. Before changing
a trigger, finish outstanding recovery with `retry_materialized_views()`.

If a directory write and its confirmation both lose their responses, the
writer resolves the selected definition before admitting another source
block, lookup or edit. This also covers MODIFY QUERY and both detach modes.
ATTACH first saves the new source offsets while the trigger is hidden.
Only a selected ATTACH makes them active. A failed ATTACH leaves the
trigger detached and the next attempt captures a fresh cutoff. A recovery
write reserves the same space for temporary reactivation as ordinary DDL.
After an uncertain result, check the visible definition and activation
offsets before retrying.

Earlier rows gain `9` and `NULL`. Until MODIFY QUERY, new trigger rows also
use those defaults. The replacement SELECT supplies `level` for subsequent
matching blocks. Earlier rows keep their values even if they fail the new
predicate. A TO view exposes the replacement SELECT's fields according to
the pinned [ALTER implementation](https://github.com/ClickHouse/ClickHouse/blob/v26.3.17.56-lts/src/Storages/AlterCommands.cpp#L879-L907).
An owned view keeps its physical columns and order. Pinned snapshots
retain their original schema and rows.

## Compatibility and limits

The reference is [ClickHouse 26.3.17.56 LTS](https://github.com/ClickHouse/ClickHouse/blob/v26.3.17.56-lts/docs/en/sql-reference/statements/create/view.md#materialized-view).
The native interface supports this subset.

| Operation | Native contract |
| --- | --- |
| `POPULATE` | Owned engines only. No partial result is visible before activation. `IF NOT EXISTS` skips an existing view. |
| `INSERT INTO target [(columns)] SELECT ...` | Named projections or active view names. Exact types by position. An omitted destination list uses visible columns in schema order. Omitted fields receive their defaults. The SELECT can use [one equality join and filtered inputs](materialized-view-joins.md). Insert settings, casts and scalar expression subqueries are unsupported. |
| Source visibility | Logs honor retention and logical deletes. Spans and raw metric points use winning versions. Events, links and exemplars come from those winners. A changed versioned input during the scan requires retry. Use a quiet source for these relations. A committed prefix awaiting indexing requires retry after indexing. |
| Later changes | Source replacement, retention and deletion never retract previously inserted rows. DROP and recreate an owned view to build a separate result, or backfill a new destination. |
| `DETACH TABLE\|VIEW [IF EXISTS] name [PERMANENTLY] [SYNC]` | Hides the view, reserves the name and preserves its stored rows. Temporary detaches end on owner restart. `PERMANENTLY` requires explicit attachment. The operation is synchronous. |
| `ATTACH TABLE [IF NOT EXISTS] name` | Revalidate a stored definition and start a new activation interval. No file, path or schema import. |
| `ALTER TABLE view MODIFY QUERY SELECT ...` | Keep the same input and target. Detach active views that read this view by name before changing its query. A TO view can write existing destination fields. An owned view must supply every original field with the same name, type and nullability. No automatic historical replay. |
| `ALTER TABLE target ADD COLUMN name Type [DEFAULT literal]` | External projection. First detach all active views that read from or write to the projection. One appended scalar or `Nullable(Type)` column per statement. No expressions, arbitrary engine changes, reordering, type mutation, dropping or renaming columns. Explicit NULL stays NULL in nullable fields. Required fields use a configured literal or the type default. |
| Other SQL | The [stock bridge](../compatibility/clickhouse.md) handles broader SQL. Reading the bridge supplies no trigger input. |

Use `populate_materialized_view`, `insert_projection_select`,
`detach_materialized_view`, `attach_materialized_view`,
`modify_materialized_view_query` and `add_projection_column` from Rust.
The embedded runtime and durable store use the same implementation.

An ADD COLUMN rewrites the complete selected destination within the normal
single-result and packed-batch budgets. Before adding defaults, the writer
checks the complete batch, including unused row slots, retained text and
each copy of a default. Empty and other inline aggregate states fit in
the cell slot. Longer states also count their separate buffers.
A row, byte, frame or control limit
failure leaves the prior generation selected. An immutable schema digest
and the new rows become current together. Publishing a revised schema or
appending to it checks that one fresh reader can retain the definition,
literal defaults, selected root, trigger positions and final page within
the control budget. This check includes room for a full-width view alias
and the object store's version token. Concurrent pins still share their
normal reader allowance. Existing targets without a schema
revision retain their original layout. Upgrade all readers and writers
before using revised schemas or detached definitions. Reopen a detached
reader after DDL to refresh its cached view directory. Old immutable schema,
page and pack objects can remain in the archive for pinned readers. An
interrupted creation can also leave an unreferenced hidden result.

After a timed-out write, readers continue using the selected schema and
rows. Once the transaction lease expires, the next writer conditionally
rewrites the selected pointer before removing staged objects. For a first
publication it selects an empty catalog with no input offsets. This prevents
a late request from selecting a discarded revision or advancing its cursor.

## Reproduce

~~~sh
cargo test --locked --lib --test s3_object_store --all-features -- projection materialized summing aggregating populate backfill tier::tests:: repack --nocapture --test-threads=1
~~~

The [shared SQL control](../../tests/data/history/control.sql) includes
preexisting duplicates, explicit inserts, detach and resume, added columns,
a replacement SELECT, a repaired gap and two legitimate late inserts.
The [negative controls](../../tests/data/history/invalid.sql) require
the corresponding rejection categories from the pinned executable via
`scripts/run-clickhouse-compatibility.sh`. The embedded test runs with a
local object tier and the hosted S3-compatible contract. It reports
catalog discovery, cold and warm SELECT requests and timings, retained
result buffers, process high-water memory and concurrent writer progress
under both memory profiles. These are fixture measurements. Buffer counts
exclude temporary allocator traffic.
