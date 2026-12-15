# Refreshable materialized views

Use an owned writer with a local or S3 object tier. A refresh runs one
bounded SELECT over the retained source. By default it atomically replaces
the previous result, including when the new result has zero rows. With `APPEND`
it adds each completed block to the existing history. Source inserts continue
independently. For a running total based on each original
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

## Append repeated snapshots

On a fresh tenant insert two rows and run the same query twice.

~~~sql
INSERT INTO logs (timestamp, message) VALUES
    (2000000000000000001, 'b'), (2000000000000000002, 'a');
CREATE MATERIALIZED VIEW history
REFRESH AFTER 1 MONTH RANDOMIZE FOR 1 HOUR
SETTINGS refresh_retries = 2, refresh_retry_initial_backoff_ms = 100,
         refresh_retry_max_backoff_ms = 250
APPEND ENGINE = MergeTree ORDER BY tuple()
AS SELECT message FROM logs;
SYSTEM WAIT VIEW history;
SYSTEM REFRESH VIEW history;
SYSTEM WAIT VIEW history;
SELECT message FROM history ORDER BY message LIMIT 32;
~~~

This returns `a, a, b, b`. An earlier timestamp arriving later affects the
next SELECT. Each refresh reads the entire retained input again. Deleting a
source row can change future snapshots. The history already written stays
visible. For more examples see the [shared inserts and controls](../../tests/data/refresh-history/control.sql)
and [ordered rows](../../tests/data/refresh-history/expected.jsonl).

With the typed API, use the same view definition as above with another name
and pass this schedule to `create_refreshable_view`.

~~~rust
use shard_telemetry::{RefreshInterval, RefreshSchedule, RefreshSettings};

let mut schedule = RefreshSchedule::after(RefreshInterval { months: 1, seconds: 0 });
schedule.randomize_for.seconds = 3600;
schedule.settings = RefreshSettings {
    refresh_retries: 2,
    refresh_retry_initial_backoff_ms: 100,
    refresh_retry_max_backoff_ms: 250,
};
schedule.append = true;
~~~

The SELECT must fit the configured input, winner, byte and catalog budgets.
Ordering, grouping, duplicate elimination and LIMIT apply once to the whole
SELECT. The writer stages its output in groups of at most 1,024 rows. Each
group has a separate conditional publication. A new reader can see a complete
prefix of the append. An earlier pin keeps reading the exact history it opened.
The writer retains historical manifests and data. Only superseded catalog
metadata is eligible for cleanup. Plan storage for each added snapshot.
A zero-row append persists the attempt without adding a data generation.

**Partial failures** leave selected groups visible. A failed or cancelled
attempt reports the last published row count and generation. A recovered
prefix reports interruption even when its error could not be stored.
An interrupted retry preserves its consumed retry budget in the prefix.
A failed manual append preserves the scheduled attempt and its deadline.
A retry runs the full query again and can repeat values in that prefix.
A lost reply for a successful selection is reconciled against the exact
candidate. For all-or-nothing visibility use the default replacement mode.

## Scheduling and recovery

One lazy worker per owned store serializes refresh attempts. It rotates
between ready views. Multiple pending requests for a given view coalesce
into one. A writer restart resumes from the selected attempt. New embedded
owners resume on readiness and stop their worker on drain.

If the object store loses a CREATE reply, the scheduler checks the selected
directory before running the initial SELECT. On temporary discovery errors
it retries up to six times with increasing delays from 100 ms to 3.2 seconds.
If recovery fails or the owner stops, queued waiters receive an error, even
when a later directory read confirms that CREATE succeeded. Reopen the writer
to resume the selected schedule.

| Clause | Timing |
| --- | --- |
| `EVERY 1 MONTH OFFSET 5 DAY 2 HOUR` | The sixth day of each month at 02:00 UTC. |
| `EVERY 2 WEEK OFFSET 5 DAY 15 HOUR 10 MINUTE` | Every other Saturday at 15:10 UTC. |
| `EVERY 5 MONTHS` | Months numbered from zero at January 1970 and divisible by five. |
| `EVERY 1 WEEK 2 DAYS` | Days numbered from zero at Monday 1969-12-29 and divisible by nine. |
| `AFTER 30 MINUTE` | Thirty minutes after completion, with no calendar alignment. |
| `EVERY 1 DAY OFFSET 2 HOUR RANDOMIZE FOR 1 HOUR` | One deadline between 01:30 and 02:30 UTC. |

`EVERY` accepts either whole calendar months or fixed units. For `OFFSET`
the longest possible offset must be shorter than the shortest period.
For example, `EVERY 1 MONTH OFFSET 28 DAY` is invalid. `AFTER` forbids
`OFFSET` and permits mixed units. Calendar arithmetic advances months first
and carries elapsed days into the next month. One month after January 30,
2024 is March 1, 2024. There is no fixed month duration.

On `EVERY`, a slow run may be followed by one overdue refresh. The worker
skips historical slots instead of replaying a backlog. A randomized early
run also consumes its nominal slot, even if a manual run finishes before
that slot. `RANDOMIZE FOR` sets the full width of
a centered window, using the minimum length for calendar units. The
definition ID and nominal time seed the millisecond deadline so that polling
and restart agree. Native jitter values can differ from ClickHouse's draws.
Native `AFTER` preserves millisecond precision at completion.

Creation rejects a period whose next slot is already out of range at the
current millisecond. A long run can still move the next deadline out of
range. In that case only this view stops. Its published rows remain readable,
and WAIT and `last_error` report the deadline failure, including after restart.
Other views continue on their own schedules.

### Retry settings

| Setting | Default | Meaning |
| --- | --- | --- |
| `refresh_retries` | 0 | Retries for a failed scheduled attempt. Use -1 for unlimited retries. |
| `refresh_retry_initial_backoff_ms` | 100 | Delay before the first retry, in milliseconds. |
| `refresh_retry_max_backoff_ms` | 60000 | Maximum delay, including the first retry. |

Each subsequent delay doubles up to the cap. Exhaustion skips to the next
regular slot. Zero delay permits immediate retries. Use a positive delay
when retries are unlimited. A failed manual request leaves the scheduled
retry budget and deadline intact. An idle WAIT reports the latest failure
during backoff. Once a retry is running, WAIT includes that attempt. The settings belong before `APPEND`
or the engine clause. Query settings at the end of the SELECT have a
different meaning and are unsupported here.

The worker uses the same historical scanner, delete visibility, winner
selection, work ceilings and object caches as the writer. A slow scan
leaves foreground snapshot reads and ingestion available. Refresh and
OPTIMIZE share one full-result allowance. An admission
failure or a source change that prevents a consistent versioned scan
fails that attempt. Observe `last_error` and `target` with
`materialized_views("demo")`. For scheduled views `next_offsets` stores
the selected generation and its start in UTC seconds. Before the first
publication these are zero and the creation time.

Existing `EVERY` replacements without customized options retain the old
directory, two-field position and generation-specific error format.
After a restart they resume from the last selected time, including when
a later failure left an overdue slot.
Upgrade writers and independent readers before creating any view with the
new clauses. An older reader can reject a directory containing an unknown
schedule. For customized schedules and append history, the existing
per-view error object records failed attempt timing and `AFTER` completion.
These records must match both the selected generation and attempt.
Persistence is best effort if storage is unavailable. If an `AFTER` result was selected but
its completion timestamp was lost, the recovered owner starts its delay
from recovery. This protects an already selected append against replay.

The publisher stages and verifies each packed group, page and root before
a conditional CURRENT switch. Replacement uses a single switch. If the
reply and the initial confirmation both fail, WAIT reports the error. The
next attempt checks the full pointer read during discovery, including the
transaction key and schedule position. Confirming the final publication
completes that attempt without rerunning the query. This also applies when
zero rows were appended and only the attempt serial changed. A confirmed
prefix stays visible for the next eligible retry. A different writer's
selection requires reopening the owner.

The publisher checks its lease after staging each group or an empty
replacement. A timed-out first write that remains unselected keeps its
staged objects until the lease expires. Before deleting them, recovery
conditionally installs an empty pointer to prevent a delayed write from
selecting them. This recovery pointer leaves the first refresh due. A
previously selected empty APPEND keeps its serial and schedule across
recovery and restart. A selected APPEND missing its serial fails discovery.

For later writes, recovery changes the conditional write token while
preserving the selected result. APPEND and replacement both record a
fixed-size digest of the exact recovery pointer. The same writer can
use it to retry after a lost response or a failed deletion of staged
objects. A different pointer with the same rows and schedule still
requires reopening the writer.

`SYSTEM CANCEL VIEW snapshot` cancels an active
scan or upload before that switch. An in-flight store operation can finish
first. Once the final selection begins, cancellation returns false.
Cancelling an append between blocks preserves all selected blocks. Issuing
`SYSTEM WAIT VIEW snapshot` waits for work queued or running at the
start of the call. Later slots cannot extend this wait. When idle it
returns the latest selected generation immediately or reports the
latest failure. Use a manual refresh to request an immediate new attempt.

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
| CREATE | `CREATE MATERIALIZED VIEW [IF NOT EXISTS] name REFRESH EVERY interval [OFFSET interval] [RANDOMIZE FOR interval] [SETTINGS ...] [APPEND] [(columns)] ENGINE = MergeTree ORDER BY ... [EMPTY] AS SELECT ...`. Use `AFTER interval` in place of `EVERY interval [OFFSET interval]` for a relative schedule. Declared fields must match inferred names, types, nullability and order. |
| Schedule | Positive seconds, minutes, hours, days and weeks align to Monday 1969-12-29 UTC. Months and years align to January 1970. `EMPTY` defers the first run until its next deadline or a manual request. |
| Query | The [bounded SELECT](materialized-views.md) includes scalar fields, filters, DISTINCT, ORDER BY, LIMIT and grouped totals. [Named inputs and joins](materialized-view-joins.md) include the previous generation. Grouping and ordering apply once across the selection. |
| Access | The owning writer runs `SYSTEM REFRESH VIEW`, `SYSTEM WAIT VIEW` and `SYSTEM CANCEL VIEW`. Detached archives can inspect and query selected results. `SHOW CREATE` renders the schedule. `DROP VIEW` removes discovery. |
| Exclusions | No TO, POPULATE, DEPENDS ON, ALTER, DETACH, cluster DDL, replication, all_replicas, trigger dispatch from scheduled publication, direct target writes or arbitrary ClickHouse expressions. |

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
