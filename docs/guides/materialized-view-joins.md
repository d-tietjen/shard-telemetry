# Join dimensions and chain incremental views

Each insert into the **left input** evaluates the view over that block.
The right input supplies one current snapshot. A change to the right input
alone leaves the destination unchanged. A second view on the destination
receives each newly selected insert block. It can run a different filter,
join, sort, limit or aggregation.

## Run the two stages

Use an owned standalone writer with an object tier. Create the independent
tables with `create_projection`, then send one statement at a time to
`execute_materialized_view_sql("demo", sql)`. The
[shared control](../../tests/data/joins/control.sql) uses the same field
names, types and input order in ClickHouse. For a portable chain, direct
the first view to a named table with `TO` and read that table in the second
view. The [nested signal example](../../tests/data/joins/nested.sql) uses
this pattern for span versions, events, links, metric points and exemplars.

~~~rust
use shard_telemetry::{
    EmbeddedTelemetryRuntime, LokiApiError, ProjectionColumn,
    ProjectionSchema, ProjectionType,
};

fn setup(writer: &EmbeddedTelemetryRuntime) -> Result<(), LokiApiError> {
    for (name, text) in [("dimensions", "label"), ("enriched", "tag")] {
        writer.create_projection("demo", &ProjectionSchema {
            name: name.into(),
            columns: [("id", ProjectionType::UInt32), (text, ProjectionType::String)]
                .map(|(name, kind)| ProjectionColumn {
                    name: name.into(), kind, nullable: false,
                })
                .to_vec(),
        })?;
    }
    Ok(())
}
~~~

~~~sql
INSERT INTO dimensions VALUES (1, 'A');

CREATE MATERIALIZED VIEW enrich TO enriched AS
SELECT e.id AS id, d.label AS tag
FROM (SELECT flags AS id FROM logs WHERE message != 'skip') AS e
INNER JOIN (SELECT id, label FROM dimensions WHERE label != 'hide') AS d
ON d.id = e.id;

CREATE MATERIALIZED VIEW copies ENGINE = MergeTree ORDER BY tuple()
AS SELECT tag FROM enriched;

INSERT INTO logs (flags, message) VALUES (1, 'first'), (1, 'first'), (2, 'first');
SELECT tag FROM copies ORDER BY tag LIMIT 20;

INSERT INTO dimensions VALUES (1, 'B'), (2, 'C'), (1, 'hide');
SELECT tag FROM copies ORDER BY tag LIMIT 20;

INSERT INTO logs (flags, message) VALUES (1, 'second'), (1, 'second'), (2, 'second');
SELECT tag FROM copies ORDER BY tag LIMIT 20;
~~~

Both early reads return two copies of `A`. The final read returns four
`A`, two `B` and one `C`. Each of the two new rows with key 1 matches
both visible dimension entries. The projection on the right discards
`hide` before matching. Reusing a native retry ID with identical bytes
preserves the earlier source acknowledgement and result multiplicities.

In Rust use `MaterializedView<ViewSource>` with `ViewSource::Tables`.
`ViewTable::named("enriched")` exposes every visible field. For a joined
source, set `join` to `Some(Box::new(ViewJoin { kind: ViewJoinKind::Inner,
right: ViewTable::named("dimensions"), keys: vec![("flags".into(), "id".into())] }))`
on a left table named `logs`. Each key pair names the left and right fields
after subquery projection. The original `MaterializedView` and
`ProjectionSelect` literals still accept an `AnalyticsRelation` directly.
The status definition now has a `ViewSource` so it can represent either
form. `ProjectionSelect::from(&status.definition)` keeps the typed inputs.

## Processing and recovery

- A telemetry input uses physical inserted rows, including replacements,
  events, links, points and exemplars. A telemetry dimension uses the
  retained analytical scan with deletion and version resolution. A named
  dimension reads its pinned generation and only the needed scalar fields.
- When a child reads a named destination, it reuses the schema already
  checked by its active parent in that tenant. Reading through the parent's
  alias exposes only the selected columns. Both paths pin current data
  separately from schema binding.
- A named left input starts at its current generation. Direct
  `append_projection`, named `INSERT VALUES`, historical `INSERT SELECT` and
  other views can all supply blocks. A view alias exposes its selected fields
  on the same physical target. Outputs include target defaults. A filtered
  empty result advances its own input cursor and emits no child group.
- Each stage selects its rows and cursor in one conditional publication.
  The source and earlier stages stay committed if a later publication fails.
  The default response reports the error and preserves the source receipt.
  A log insert with `materialized_views_ignore_errors=1` returns that receipt
  while recording the failure. Inspect `last_error` and `next_offsets` in
  `materialized_views("demo")`. A named input uses one generation cursor.
- Retry a telemetry receipt with the same ID and payload. A writer restart
  or `retry_materialized_views()` also catches up pending stages. A child
  reads the exact missing parent group even after the telemetry WAL is
  reclaimed. If a publication response and its confirmation were both lost,
  retry checks the committed cursor before evaluating the join again. A
  busy parent lookup returns an error to the caller and preserves the
  child’s previous delivery status. Only a stage that never committed can
  consult a newer dimension on retry. For a direct target insert, inspect
  the selected generation before repeating an ambiguous request.
- Consolidation requires caught-up children. The new generation identifies
  a rewrite, so recovery skips it and delivers each later insert group even
  when the child missed the rewrite checkpoint. Existing snapshot handles
  keep their prior rows. A historical scan of a summing or aggregating
  input retains its selected parts through the last row, even when a
  concurrent consolidation replaces them. Detach active dependents before
  changing input storage. Remove dependents before dropping their alias.

## Supported SQL and limits

| Feature | Behavior |
| --- | --- |
| Inputs | Typed signals, named targets and active view aliases in the same tenant. Each side can use one derived table that projects and filters scalar columns. Use aliases for qualification. |
| Matches | `JOIN`, `INNER JOIN` or `LEFT [OUTER] JOIN` with `ON a.k = b.k`, additional equalities joined by `AND`, or `USING (k, ...)`. Keys must have identical scalar types. Aggregate states cannot serve as keys. Any NULL key prevents a match. All matching right rows contribute. Unmatched LEFT fields receive type defaults, including NULL for nullable fields. |
| Selection | Explicit fields, aliases, WHERE, DISTINCT, grouped aggregates, [state and merge expressions](aggregate-states.md), ORDER BY and LIMIT use the [incremental view rules](materialized-views.md). POPULATE and INSERT SELECT apply to one historical selection. |
| Rejected | Ambiguous fields, cycles including shared destinations, non-equality joins, more than one join per stage, arbitrary nested or correlated subqueries, casts, scalar expression subqueries, RIGHT, FULL, CROSS, ANY and ASOF joins, and join settings. Standalone projection reads remain single-target queries. |
| Capacity | At most 64 visible fields across both inputs and eight dependency stages. Project fewer fields inside a subquery for wide sources. The runtime bounds scanned rows per inserted block, expanded matches, retained dimension keys, values and result rows. The byte allowance includes parent batches retained during live propagation. A capacity failure leaves the affected stage behind. A live dispatch permits up to 128 downstream blocks. Catch-up reserves room for source work and can be repeated. |

Each matching dimension row is charged even when its key repeats.
Retained dimension rows, DISTINCT keys and selected rows share the byte
allowance. A single text key borrows the current row during lookup. Small
tuples fit on the stack. Larger tuples reuse one buffer charged to the
dimension before growth. A probe wider than every stored key is a miss
and cannot grow that buffer. Only LEFT joins reserve a default row.
A live parent reserves row and string capacities until the
downstream stage finishes. Short aggregate states fit in their row slots.
Each retained copy of a longer state also reserves its heap buffer. Direct
batches reserve their column names. View inserts reuse the bound target layout.
A retry can read the committed group without retaining the original
producer's spare capacity.

Creating a join hashes its definition as a stream. The writer serializes the
directory directly into a single bounded buffer. Both inputs, filter literals,
the checksum and space for temporary triggers to reattach must fit the control
object limit. An oversized definition is rejected before publication.

The [pinned reference](https://github.com/ClickHouse/ClickHouse/blob/v26.3.17.56-lts/docs/en/sql-reference/statements/create/view.md#materialized-view)
defines incremental insert behavior. The durable group cursor and explicit
retry API are native recovery facilities. The
[child failure](../../tests/data/joins/failure.sql) and
[nested scalar rows](../../tests/data/joins/nested.sql) controls compare
the same selected rows on the hosted stock binary. The native nested test
obtains those rows from real trace and metric inserts.

~~~sh
cargo test --locked --lib --test s3_object_store --all-features -- projection materialized summing aggregating populate backfill join chain tier::tests:: repack --nocapture --test-threads=1
~~~

The local and disposable MinIO contracts report cold and warm object traffic,
target output capacity, process high-water memory and concurrent writer
progress under both resource profiles. The measurements describe this
fixture only.
