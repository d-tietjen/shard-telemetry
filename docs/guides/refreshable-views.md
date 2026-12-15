# Refreshable materialized views

Use an owned writer with a local or S3 object tier. A refresh runs one
bounded SELECT over the retained source. Successful publication replaces
the entire previous result, including when the new result has zero rows.
Inserts continue independently. For a running total based on each original
insert, see [incremental materialized views](materialized-views.md).

## Replace a complete result

Use an empty tenant. After `mark_ready()` on the embedded runtime, pass one
statement at a time to `execute_materialized_view_sql("demo", sql)`. The
same statements work on `DurableTelemetryStore`.

The example uses fixed Unix nanoseconds from the [test fixture](../../tests/data/refresh/control.sql).
For live inserts, supply event times inside your retention window. Omitting
both timestamps gives the event a time of zero, so a refresh with time-based
retention can return an empty result even after a successful insert.

~~~sql
INSERT INTO logs (timestamp, message) VALUES
    (2000000000000000001, 'b'), (2000000000000000002, 'a'), (2000000000000000003, 'a');
CREATE MATERIALIZED VIEW snapshot REFRESH EVERY 1 DAY
ENGINE = MergeTree ORDER BY tuple() AS SELECT message FROM logs;
SYSTEM WAIT VIEW snapshot;
SELECT message FROM snapshot ORDER BY message LIMIT 20;
INSERT INTO logs (timestamp, message) VALUES (1999999999999999999, 'c');
SELECT message FROM snapshot ORDER BY message LIMIT 20;
SYSTEM REFRESH VIEW snapshot;
SYSTEM WAIT VIEW snapshot;
SELECT message FROM snapshot ORDER BY message LIMIT 20;
~~~

The first two reads both return `a, a, b`. The last read returns
`a, a, b, c`. A logical deletion or corrected span is reflected by the
next successful refresh. The view reads only published target data when
you query it. It never rebuilds a missing result on a reader.

To create the same view with the Rust API, start with a fresh writer or
drop the SQL example's `snapshot` view first.

~~~rust
use shard_telemetry::{
    AnalyticsRelation, EmbeddedTelemetryRuntime, LokiApiError, MaterializedView,
    RefreshEvery, RefreshSchedule, ViewColumn, ViewTarget,
};

fn setup(writer: &EmbeddedTelemetryRuntime) -> Result<(), LokiApiError> {
    let view = MaterializedView {
        name: "snapshot".into(),
        target: ViewTarget::MergeTree { order_by: vec![] },
        source: AnalyticsRelation::Logs,
        columns: vec![ViewColumn::key("message")],
        filters: vec![],
        distinct: false,
        order_by: vec![],
        limit: None,
    };
    let schedule = RefreshSchedule::new(RefreshEvery::Seconds(86_400));
    writer.create_refreshable_view("demo", &view, &schedule, false)?;
    let first = writer.wait_materialized_view("demo", "snapshot")?;
    let pin = writer.open_projection("demo", "snapshot")?;
    writer.refresh_materialized_view("demo", "snapshot")?;
    let next = writer.wait_materialized_view("demo", "snapshot")?;
    assert_eq!(pin.version(), first);
    assert!(next.generation > first.generation);
    Ok(())
}
~~~

## Scheduling and recovery

One lazy worker per owned store serializes refresh attempts. It rotates
between ready views. Multiple pending requests for a given view coalesce
into one. At the start of an attempt the worker computes the next UTC slot
strictly after the start time. A long run can be followed by one overdue
run. Missed periods never produce a queue of historical jobs. A writer
restart uses the last selected time to resume the schedule. New embedded
owners resume on readiness and stop their worker on drain.

If the object store loses a CREATE reply, the scheduler checks the selected
directory before running the initial SELECT. On temporary discovery errors
it retries up to six times with increasing delays from 100 ms to 3.2 seconds.
If recovery fails or the owner stops, queued waiters receive an error, even
when a later directory read confirms that CREATE succeeded. Reopen the writer
to resume the selected schedule.

The worker uses the same historical scanner, delete visibility, winner
selection, work ceilings and object caches as the writer. A slow scan
leaves foreground snapshot reads and ingestion available. Refresh and
OPTIMIZE share one full-result allowance. An admission
failure or a source change that prevents a consistent versioned scan
fails that attempt. Observe `last_error` and `target` with
`materialized_views("demo")`. For scheduled views `next_offsets` stores
the selected generation and its start in UTC seconds. Before the first
publication these are zero and the creation time. A failure marker applies
only to the generation at which it was recorded. As with insert triggers,
persisting that marker is best effort if storage itself is unavailable.

The publisher stages and verifies the packed group, page and root before
one conditional CURRENT switch. A lost response is reconciled against
the exact candidate. If the initial confirmation also fails, WAIT reports
the error. The next attempt checks the full pointer read during discovery,
including the transaction key and schedule position. Confirming the previous
publication completes the attempt without rerunning the query. A different
writer's selection requires reopening the owner.

The publisher checks its lease after uploading even an empty result. A
timed-out first write that remains unselected keeps its staged objects until
the lease expires. Before deleting them, recovery conditionally installs an
empty pointer to prevent a delayed write from selecting them. Recovery can
resume after a lost reply or a restart. The empty pointer does not count as a
successful refresh.

For later replacements, recovery changes the conditional write token while
preserving the last complete result. If the response is lost or removing
staged objects fails, the same writer can retry using a fixed-size digest
of the exact recovery pointer. A different pointer with the same rows and
schedule still requires reopening the writer.

`SYSTEM CANCEL VIEW snapshot` cancels an active
scan or upload before that switch. An in-flight store operation can finish
first. Once selection begins, cancellation returns false. Issuing
`SYSTEM WAIT VIEW snapshot` waits for work queued or running at the
start of the call. Later slots cannot extend this wait. When idle it
returns the latest selected generation immediately or reports the
latest failure. To retry a failed attempt, request a new refresh.

## Reading the previous generation

Declare exact scalar output fields when the query references itself.
The typed API checks the 64-column limit and the 128-byte identifier limit
before copying a declaration or reading a target from object storage.
The following example alternates between all visible non-NULL messages
and an empty result when the log input stays unchanged. The first join
sees an empty target. The second sees the previous keys.

~~~sql
CREATE MATERIALIZED VIEW toggles REFRESH EVERY 1 DAY (label Nullable(String))
ENGINE = MergeTree ORDER BY tuple()
AS SELECT l.message AS label FROM logs AS l
LEFT JOIN toggles AS p ON l.message = p.label WHERE p.label IS NULL;
SYSTEM WAIT VIEW toggles;
SYSTEM REFRESH VIEW toggles;
SYSTEM WAIT VIEW toggles;
SELECT label FROM toggles ORDER BY label LIMIT 20;
~~~

## Reading across a replacement

To open a detached reader from an empty directory, first publish a source
checkpoint with data. A refresh can finish before that checkpoint exists.
For a controlled handoff, drain the writer and reopen it with its original
directory. Give the reader a separate directory and the same archive.
Check [`is_read_only()`](embedded-runtime.md#resuming-an-archived-writer)
before attaching it as a reader. The Reader profile sets a memory budget.
It does not enforce read-only access.

The same process can hold older `ProjectionSnapshot` handles across
refreshes, even from separate local directories. A charged lease protects
each pinned transaction. The reader confirms CURRENT after registering
its lease and retries discovery if another generation won the race.
Dropping the last pin permits reclamation at a subsequent refresh.

**Other processes** must finish reading a snapshot within
`ObjectTierConfig::retirement_grace` after replacement. Set this window
longer than the maximum time a remote reader can hold its pin. The S3
default is ten minutes. `EmbeddedTelemetryConfig::bounded_local` sets it
to zero for a single process. If separate processes share an object
directory, set a positive grace period on the writer before opening it.
Readers in another process cannot share the writer's Rust lease.

The new root carries the exact old page, manifest, artifact and root keys.
Grace and active pins keep those keys live. If the configured
`max_retired_objects` or control-byte budget cannot cover them, refresh
fails before selection. Shorten pin lifetimes or allow more capacity and
retry. For nonzero grace, the publisher reserves the full staging lease plus
the grace period. It releases staging files and the writer slot before
deleting retired objects. While the selected root stays the same, the owner
remembers completed deletions up to the default 4,096-key limit. After
restart it uses the full durable list of exact keys.

## Supported clauses

| Area | Native behavior |
| --- | --- |
| CREATE | `CREATE MATERIALIZED VIEW [IF NOT EXISTS] name REFRESH EVERY interval [(columns)] ENGINE = MergeTree ORDER BY ... [EMPTY] AS SELECT ...`. Declared fields must match inferred names, types, nullability and order. |
| Schedule | Positive seconds, minutes, hours, days and weeks align to Monday 1969-12-29 UTC. Months and years align to January 1970. Combine units within one family. `EMPTY` defers the first run until the first aligned slot or a manual request. |
| Query | The [bounded SELECT](materialized-views.md) includes scalar fields, filters, DISTINCT, ORDER BY, LIMIT and grouped totals. [Named inputs and joins](materialized-view-joins.md) include the previous generation. Grouping and ordering apply once across the selection. |
| Access | The owning writer runs `SYSTEM REFRESH VIEW`, `SYSTEM WAIT VIEW` and `SYSTEM CANCEL VIEW`. Detached archives can inspect and query selected results. `SHOW CREATE` renders the schedule. `DROP VIEW` removes discovery. |
| Exclusions | No TO, POPULATE, APPEND, AFTER, OFFSET, RANDOMIZE FOR, DEPENDS ON, refresh settings, ALTER, DETACH, cluster DDL, replication, trigger dispatch from replacement, direct target writes or arbitrary ClickHouse expressions. |

The [ClickHouse reference](https://github.com/ClickHouse/ClickHouse/blob/v26.3.17.56-lts/docs/en/sql-reference/statements/create/view.md#refreshable-materialized-view)
and [SYSTEM controls](https://github.com/ClickHouse/ClickHouse/blob/v26.3.17.56-lts/docs/en/sql-reference/statements/system.md#refreshable-materialized-views)
describe the stock behavior. The [shared SQL fixture](../../tests/data/refresh/control.sql)
uses explicit ordered inserts. ClickHouse resolves table names during CREATE,
so its driver creates the self-read target first and refreshes into it with
`TO`. Native refresh binds the declared result directly. Both run the same
SELECT against the previous result. The reference consolidates a ReplacingMergeTree
to model a corrected span. The native test inserts two versions of the
same span. It checks the same ordered [results](../../tests/data/refresh/expected.jsonl)
after a fresh open and measures cold and warm scans under both memory profiles.

~~~sh
cargo test --locked --lib --test s3_object_store --all-features -- refresh --nocapture --test-threads=1
~~~
