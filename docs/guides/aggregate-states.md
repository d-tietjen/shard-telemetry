# Mergeable aggregate states

Use `AggregatingMergeTree` to keep per-block counts, totals, extrema and
averages in an [incremental view](materialized-views.md). A State expression
builds one partial for each group in a block. Its matching Merge expression
combines the published partials into a scalar. Queries read the named target
at a single generation, even when inserts continue.

## Uneven blocks

Pass each statement to `execute_materialized_view_sql("demo", sql)` on a
ready writer.

~~~sql
CREATE MATERIALIZED VIEW levels ENGINE = AggregatingMergeTree ORDER BY tenant
AS SELECT tenant, countState() AS records, sumState(severity_number) AS total,
          minState(severity_number) AS low, maxState(severity_number) AS high,
          avgState(severity_number) AS mean
FROM logs GROUP BY tenant;

INSERT INTO logs (message, severity_number) VALUES ('first', 1), ('next', 2), ('last', 4);
INSERT INTO logs (message, severity_number) VALUES ('late', 12);

SELECT tenant, countMerge(records) AS n, sumMerge(total) AS s,
       minMerge(low) AS lo, maxMerge(high) AS hi, avgMerge(mean) AS average
FROM levels GROUP BY tenant;

OPTIMIZE TABLE levels FINAL;
SELECT avgMerge(mean) AS average FROM levels;
~~~

The grouped result is `("demo", 4, 19, 1, 12, 4.75)`. Each average state
keeps a total and the number of present values. The finalizer divides 19 by
4 once. Reopening the writer and consolidating the two parts leave that
answer unchanged. The last SELECT computes the average across every key.

Use `ProjectionSnapshot::aggregate` to request the same values from Rust.

~~~rust
use shard_telemetry::{
    LokiApiError, ProjectionAggregate, ProjectionFunction as F,
    ProjectionResult, ProjectionSnapshot, ViewColumn,
};

fn levels(snapshot: &ProjectionSnapshot<'_>) -> Result<ProjectionResult, LokiApiError> {
    snapshot.aggregate(&ProjectionAggregate {
        columns: vec![
            ViewColumn::key("tenant"),
            ViewColumn::merge(F::Count, "records", "n"),
            ViewColumn::merge(F::Sum, "total", "s"),
            ViewColumn::merge(F::Min, "low", "lo"),
            ViewColumn::merge(F::Max, "high", "hi"),
            ViewColumn::merge(F::Avg, "mean", "average"),
        ],
        ..Default::default()
    })
}
~~~

In a Rust definition use `ViewTarget::AggregatingMergeTree`,
`ViewColumn::count_state("records")` and
`ViewColumn::state(F::Avg, "severity_number", "mean")` for example.
`DESCRIBE TABLE levels` shows the function and input type, including
`AggregateFunction(avg, Nullable(Int32))`. A state column is always
non-nullable. Its input can be nullable.

## Compatibility

The reference is ClickHouse 26.3.17.56 LTS for
[incremental views](https://github.com/ClickHouse/ClickHouse/blob/v26.3.17.56-lts/docs/en/sql-reference/statements/create/view.md#materialized-view),
[AggregatingMergeTree](https://github.com/ClickHouse/ClickHouse/blob/v26.3.17.56-lts/docs/en/engines/table-engines/mergetree-family/aggregatingmergetree.md)
and [State and Merge](https://github.com/ClickHouse/ClickHouse/blob/v26.3.17.56-lts/docs/en/sql-reference/aggregate-functions/combinators.md).

| Pair | Inputs | Final result |
| --- | --- | --- |
| `countState`, `countMerge` | Empty parentheses count every row. One scalar argument counts present values. | UInt64, including zero |
| `sumState`, `sumMerge` | Int32, UInt32, Int64, UInt64, finite Float64 | Int64, UInt64 or Float64 according to the input family |
| `minState`, `minMerge` and `maxState`, `maxMerge` | Any supported scalar, including Bool and UTF-8 String | Original type, with strings compared in byte order |
| `avgState`, `avgMerge` | Same inputs as sumState | Float64, weighted by the present sample count |

All pairs skip NULL inputs. A group containing only NULLs survives
consolidation. Its count of present values is zero and its other nullable
results are NULL. A filtered grouped SELECT with no matches returns no rows.
With no keys, State or Merge produces one global result, including on empty
input. Non-nullable empty reductions return zero for count and sum, the type
default for min and max, and NaN for avg. A matching source block with no
qualifying rows can therefore contribute an empty global state. `LIMIT 0`
always returns just the schema.

When ordering merged averages, `ASC` and `DESC` change the order of ordinary
numbers. By default or with `NULLS LAST`, NaN follows the numbers and NULL
comes last. With `NULLS FIRST`, NULL precedes NaN and both precede the numbers.
Positive and negative zero compare equal. See the
[ClickHouse ordering rules](https://github.com/ClickHouse/ClickHouse/blob/v26.3.17.56-lts/docs/en/sql-reference/statements/select/order-by.md#sorting-of-special-values)
and the [shared ordering queries](../../tests/data/aggregating/order.sql).

Native integer totals use checked 128-bit arithmetic through consolidation.
An out-of-range finalized sum fails instead of wrapping. Average conversion
to Float64 can round large integers. Floating-point accumulation can vary
with merge order and rejects non-finite totals. These bounds differ from
ClickHouse on overflow. Stored scalar doubles must be finite.

- Give each function an explicit `AS` alias. Choose exactly the non-nullable
  grouping keys in the engine's `ORDER BY`, in any order. Use `ORDER BY tuple()`
  and omit `GROUP BY` for a global state view. Every measure in
  `AggregatingMergeTree` must be a State expression.
- An ordinary `MergeTree` can keep states without consolidation. An independent
  `TO` destination needs an exact matching signature, constructed in Rust with
  `ProjectionType::AggregateFunction(ProjectionStateType::new(function, input)?)`.
  Extra destination state fields receive empty states.
- Retrieve opaque `ProjectionValue::State` values through a bounded projection,
  or merge them using the exact function. A mismatched signature fails.
  Predicates, ordering and group keys require scalars. The native versioned
  state encoding is engine-specific. Compare finalized values across engines.
- The existing [count and integer sum](hourly-totals.md) expressions still
  require grouping keys. Other aggregate functions, nested states,
  `SimpleAggregateFunction`, `MergeState`, `FINAL` on SELECT and background
  merge scheduling are outside this interface.

## Bounds and recovery

The scanner charges each distinct group, typed keys, counters, output buffers
and retained text extrema to the configured winner row and byte limits.
On 64-bit targets the result slot holds fixed-width states and up to 16
bytes of text after the 12-byte state header. Longer text uses a separate
allocation. This in-memory choice leaves the stored bytes unchanged.
Text extrema reuse their existing allocation when the next winner fits.
Spare capacity counts toward the limit, and a scalar Merge result takes
ownership of the winning string.

A global reduction needs one group without a key index. Grouped queries
release the lookup keys before converting partials into typed results.
Every group must fit before ordering and `LIMIT`. Only the selected rows
retain output slots. An independent `TO` target also needs room for the
allocated state and text buffers and any missing columns' defaults.
There is no spill or partial answer.
Consolidation also has to fit the [packed target limits](named-projections.md).
A failed publication leaves the prior generation and its source offsets
selected. A source acknowledgement can still be durable. Restore adequate
capacity before retrying the missing block or reopening the writer.

`OPTIMIZE TABLE name FINAL` scans the pinned states and conditionally selects
a replacement with matching signatures. If an insert advances the generation
during that scan, retry OPTIMIZE. The same [retirement rules](hourly-totals.md)
protect raw states and Merge queries. A nonempty snapshot confirms CURRENT
with one extra HEAD and keeps its parts across local store handles until
release. Set `retirement_grace` to cover readers in other processes. Later
writes or OPTIMIZE retry deferred deletes by key. Allow archive space for
the overlap. Upgrade readers before publishing these definitions.

## Reproduce

~~~sh
cargo test --locked --lib --test s3_object_store --all-features -- projection materialized summing aggregating tier::tests:: --nocapture --test-threads=1
~~~

The [shared control](../../tests/data/aggregating/control.sql) and
[expected scalar rows](../../tests/data/aggregating/expected.jsonl) also
run in the pinned ClickHouse compatibility job. The stock JSON output encodes
64-bit integers as strings and non-finite results as null. The native test
checks the typed values independently, including NaN. The local and hosted
object-store tests use fresh directories with 256 MiB Reader and Writer
profiles. They record target requests, bytes, elapsed time, result capacity,
process high-water memory and concurrent writer progress.
