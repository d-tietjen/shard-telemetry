# Hourly totals across inserted blocks

Use a [materialized view](materialized-views.md) to count events by tenant and
UTC hour. Submit each SQL statement separately with
`execute_materialized_view_sql("demo", sql)` on the owned writer. Use
`query_projection_sql("demo", sql)` for a SELECT on either the writer or a
detached reader.

~~~sql
CREATE MATERIALIZED VIEW hourly_logs
ENGINE = SummingMergeTree ORDER BY (tenant, hour)
AS SELECT tenant, toStartOfHour(timestamp) AS hour, count() AS records
FROM logs GROUP BY tenant, hour;

INSERT INTO logs (timestamp) VALUES (1735691400000000000), (1735691400000000001);
INSERT INTO logs (timestamp) VALUES (1735689600000000001);

SELECT tenant, hour, sum(records) AS records
FROM hourly_logs GROUP BY tenant, hour ORDER BY tenant, hour;

OPTIMIZE TABLE hourly_logs FINAL;
~~~

The first block stores a count of two and the late block stores one. The
grouped SELECT returns `demo`, `1735689600000000000` and `3` before and after
OPTIMIZE. A plain SELECT exposes the actual stored parts. Always sum partial
counts when asking for an event total. Counting stored rows would change from
two to one during this consolidation.

## Typed Rust

Every selected field outside an aggregate is a grouping key. This example
uses the same definition, names and output types as the SQL above. Run
`create` before inserting any data.

~~~rust
use shard_telemetry::{
    AnalyticsRelation, EmbeddedTelemetryRuntime, LokiApiError, MaterializedView,
    ProjectionAggregate, ProjectionBucket, ProjectionOrder, ProjectionResult,
    ViewColumn, ViewTarget,
};

fn create(writer: &EmbeddedTelemetryRuntime) -> Result<bool, LokiApiError> {
    writer.create_materialized_view("demo", &MaterializedView {
        name: "hourly_logs".into(),
        target: ViewTarget::SummingMergeTree {
            order_by: vec!["tenant".into(), "hour".into()],
        },
        source: AnalyticsRelation::Logs,
        columns: vec![
            ViewColumn::key("tenant"),
            ViewColumn::bucket(ProjectionBucket::Hour, "timestamp", "hour"),
            ViewColumn::count("records"),
        ],
        filters: vec![], distinct: false, order_by: vec![], limit: None,
    }, false)
}

fn read(runtime: &EmbeddedTelemetryRuntime) -> Result<ProjectionResult, LokiApiError> {
    let pin = runtime.open_projection("demo", "hourly_logs")?;
    pin.aggregate(&ProjectionAggregate {
        columns: vec![
            ViewColumn::key("tenant"),
            ViewColumn::key("hour"),
            ViewColumn::sum("records", "records"),
        ],
        order_by: ["tenant", "hour"].map(|name| ProjectionOrder {
            column: name.into(), descending: false, nulls_first: false,
        }).to_vec(),
        ..Default::default()
    })
}
~~~

## Limits and compatibility

The pinned reference describes [per-insert aggregation](https://github.com/ClickHouse/ClickHouse/blob/v26.3.17.56-lts/docs/en/sql-reference/statements/create/view.md#materialized-view)
and [SummingMergeTree](https://github.com/ClickHouse/ClickHouse/blob/v26.3.17.56-lts/docs/en/engines/table-engines/mergetree-family/summingmergetree.md).

| Clause | Native behavior |
| --- | --- |
| SELECT | Choose at least one key and one measure. Give each function a unique `AS` name. Use the original field name again for `sum(records) AS records` if desired. |
| GROUP BY | Name every selected key exactly once using its output alias or bare source identifier. NULL groups separately from zero and empty text. Hidden keys, totals, rollup and grouping sets are unsupported. Global reductions require [State or Merge](aggregate-states.md). |
| Buckets | `toStartOfMinute`, `toStartOfHour` and `toStartOfDay` floor signed Int64 Unix nanoseconds to UTC and preserve NULL. A result below the Int64 minimum fails. No custom intervals or timezone overrides. |
| Measures | `count()` and `count(*)` count every row. `count(field)` skips NULL. Counts return UInt64. `sum(field)` widens Int32 or Int64 to Int64 and UInt32 or UInt64 to UInt64. A nullable sum skips missing values and returns NULL if all were missing. Floating-point, Boolean and nonnumeric sums are unsupported. |
| Overflow | A 128-bit accumulator permits intermediate cancellation. A final result outside its 64-bit range fails explicitly. Native overflow is stricter than ClickHouse wrapping arithmetic. |
| WHERE and ORDER BY | Filter stored fields before grouping. Sort by output names after grouping. Omitted ordering and equal sort keys preserve first occurrence. View DISTINCT is redundant when all group keys are selected. |
| LIMIT | Optional on grouped queries. Zero returns the schema. Every group must fit the configured winner row and byte limits even if LIMIT is one. A capacity error leaves publication unchanged. There is no spill or silent truncation. |
| Destinations | Grouped inserts work with `TO`, `MergeTree` and `SummingMergeTree`. The last requires exactly the non-nullable grouping keys in its ORDER BY, in any order. This prevents colliding groups or summing a numeric key. Optional empty engine parentheses are accepted. Explicit summation lists, arbitrary non-key fields and nullable sorting keys are unsupported. |
| OPTIMIZE | `OPTIMIZE TABLE name FINAL` or `optimize_materialized_view("demo", name)` explicitly consolidates an owned SummingMergeTree view into at most one packed part. All-default measure tuples disappear. A nullable field defaults to NULL. No background merge schedule, automatic deduplication or FINAL query modifier. |

Consolidation groups a pinned result with the same bounded scanner as SELECT.
The scratch key shares the byte limit with live groups. The scanner releases
its key index before converting groups to rows, and a limited result gives
back the row slots that it discarded.
The replacement must fit the existing per-part payload and directory limits.
The conditional target pointer keeps the last complete source offsets. Each
store admits one consolidation at a time. Retry OPTIMIZE if another merge or
publication is busy, or an insert wins the race. If a rewrite committed but
the reply and immediate readback both failed, retrying on the same writer
recovers the selected generation without another rewrite, including an empty
result. A selected summing target must retain the cursor for its own view.
An unknown or missing cursor fails recovery before a replay can publish
the same input twice. Source rows are never reread during OPTIMIZE.

During that scan OPTIMIZE records the exact pages, group manifests, indexes
and column packs being replaced. The new root owns their retirement, even
when the result is empty. The old root also counts against
`max_retired_objects`. Previously deferred objects, the new keys and the
encoded root must fit the configured retirement and catalog budgets before
upload. A capacity error leaves the previous selection intact.

A nonempty summing snapshot registers its generation and confirms CURRENT
with one extra HEAD. Release snapshots promptly. Readers in the same process
keep their parts available across store handles and subsequent merges.
Set `retirement_grace` to cover the longest read in other processes, clock
skew and the time a conditional write can be in flight. With positive grace,
old parts remain available through the staging lease plus the full grace
period. A rewrite that reaches selection after its lease expires must retry.
Before removing an abandoned replacement the writer conditionally updates
the existing pointer, preserving its root and offsets. A delayed update
from the abandoned writer then fails. Use zero grace only when every
reader shares the in-process pins.

After a successful consolidation the writer releases the staging files and
write permit before it deletes the retired objects. A later write or
OPTIMIZE retries deferred deletes after pins expire or a delete fails.
For the same selected root, the writer remembers successful deletes in a
bitmap of up to 512 bytes per active summing view. Reopening can repeat
idempotent deletes from the durable list. Allow room for all keys retired
within the lease and grace window, including old catalog roots.
There is no background sweep or object listing. Budget space for the overlap
and upgrade readers before enabling consolidation.

## Reproduce

~~~sh
cargo test --locked --lib --test s3_object_store --all-features -- projection materialized summing tier::tests:: --nocapture --test-threads=1
~~~

The [shared SQL](../../tests/data/summing/control.sql) inserts 60 and 40 events
in the same hour, consolidates them, then adds a late event and a legitimate
duplicate. The grouped answers are 100, 101 and 102 both before and after
consolidation. The [expected rows](../../tests/data/summing/expected.jsonl)
also check a signed sum. Stock ClickHouse uses UTC DateTime64(9) input and
displays the hour as a calendar time. The native control checks its exact
nanosecond value before converting the display for comparison. The hosted
oracle runs these statements on the pinned binary. Native receipt tests
separately replay the same source range on both sides of a merge and require
101 with zero target writes. The object-store test measures discovery, cold
and warm reads, output buffers, process high-water memory and concurrent
writer progress with both 256 MiB profiles.
