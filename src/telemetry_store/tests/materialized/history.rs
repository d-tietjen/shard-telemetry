//! Visibility at the history/activation boundary and across schema changes.

use super::*;
use crate::{
    MaterializedView, ProjectionColumn, ProjectionSchema, ProjectionSelect, ProjectionType,
    ViewColumn, ViewTarget,
};

const POPULATE: &str = "CREATE MATERIALIZED VIEW all_messages ENGINE = MergeTree ORDER BY tuple() POPULATE AS SELECT message,offset FROM logs";
const READ: &str = "SELECT message,offset FROM all_messages ORDER BY offset LIMIT 32";

fn execute(store: &DurableTelemetryStore, sql: &str) -> ViewStatement {
    store
        .execute_materialized_view_sql("demo", sql)
        .unwrap_or_else(|e| panic!("{sql} failed: {e}"))
}

fn read(store: &DurableTelemetryStore, sql: &str) -> Vec<Vec<V>> {
    store
        .query_projection_sql("demo", sql)
        .unwrap_or_else(|e| panic!("{sql} failed: {e}"))
        .rows
}

fn events(rows: &[(&str, u64)]) -> Vec<Vec<V>> {
    rows.iter()
        .map(|(name, n)| vec![V::String((*name).into()), V::UInt64(*n)])
        .collect()
}

fn definition() -> MaterializedView {
    MaterializedView {
        name: "all_messages".into(),
        target: ViewTarget::MergeTree {
            order_by: Vec::new(),
        },
        source: crate::AnalyticsRelation::Logs,
        columns: ["message", "offset"]
            .map(|column| ViewColumn {
                source: column.into(),
                name: column.into(),
            })
            .to_vec(),
        filters: Vec::new(),
        distinct: false,
        order_by: Vec::new(),
        limit: None,
    }
}

#[test]
fn concurrent_insert_after_the_populate_scan_stays_in_the_gap_even_on_restart() {
    let f = Temp::new();
    let store = f.open(32);
    let view = definition();
    store.append_telemetry_batch(&insert(), true).expect("seed");
    let storage = store.projection_writer().expect("owner");
    // Stop the real creation sequence after its bounded SELECT, allowing
    // an insert on another thread before the trigger installation fence.
    std::thread::scope(|threads| {
        let (ready, wait) = std::sync::mpsc::channel();
        let (done, resume) = std::sync::mpsc::channel();
        let actor = &store;
        threads.spawn(move || {
            wait.recv_timeout(Duration::from_secs(10))
                .expect("scan complete");
            execute(
                actor,
                "INSERT INTO logs (timestamp,message) VALUES (2000000000000000000,'gap')",
            );
            done.send(()).expect("acknowledge");
        });
        let rows = storage
            .prepare_population(&store, "demo", &view, false)
            .expect("selection")
            .expect("new");
        assert_eq!(rows.rows.len(), 3);
        ready.send(()).expect("insert");
        resume
            .recv_timeout(Duration::from_secs(10))
            .expect("insert could progress");
        storage
            .create_with_rows(
                "demo",
                &view,
                false,
                || store.materialized_positions(view.topic(), false),
                Some(rows),
            )
            .expect("activate");
    });
    assert_eq!(
        store.materialized_views("demo").expect("status")[0].next_offsets,
        [4]
    );
    execute(
        &store,
        "INSERT INTO logs (timestamp,message) VALUES (2000000000000000000,'live')",
    );
    drop(store);
    let store = f.open(32);
    assert_eq!(store.retry_materialized_views().expect("no replay"), 0);
    assert_eq!(
        read(&store, READ),
        events(&[("a", 0), ("b", 1), ("c", 2), ("live", 4)])
    );
    let previous = store.open_projection("demo", "all_messages").expect("old");
    execute(&store, "DROP VIEW all_messages");
    execute(&store, POPULATE);
    assert_eq!(
        read(&store, READ),
        events(&[("a", 0), ("b", 1), ("c", 2), ("gap", 3), ("live", 4)])
    );
    assert_eq!(
        previous.select_sql(READ).expect("old snapshot").rows.len(),
        4
    );
}

#[test]
fn explicit_backfill_uses_an_exclusive_partition_offset_even_with_late_live_inserts() {
    let f = Temp::new();
    let store = f.open(32);
    store.append_telemetry_batch(&insert(), true).expect("seed");
    execute(&store, CREATE);
    assert!(read(&store, READ).is_empty());
    execute(
        &store,
        "INSERT INTO logs (timestamp,message) VALUES (1,'late')",
    );
    // Discover the immutable activation boundary after the live cursor advanced.
    let status = store.materialized_views("demo").expect("cutoff").remove(0);
    assert_eq!(status.activation_offsets, [3]);
    assert_eq!(status.next_offsets, [4]);
    let sql = format!(
        "INSERT INTO all_messages (offset,message) SELECT offset AS pos,message AS name FROM logs WHERE partition = 0 AND offset < {}",
        status.activation_offsets[0]
    );
    let barrier = std::sync::Barrier::new(2);
    std::thread::scope(|scope| {
        let writer = scope.spawn(|| {
            barrier.wait();
            execute(
                &store,
                "INSERT INTO logs (timestamp,message) VALUES (1,'racing')",
            );
        });
        barrier.wait();
        assert!(matches!(
            execute(&store, &sql),
            ViewStatement::Backfilled(_)
        ));
        writer.join().expect("writer");
    });
    let rows = events(&[("a", 0), ("b", 1), ("c", 2), ("late", 3), ("racing", 4)]);
    assert_eq!(read(&store, READ), rows);
    let current = store.materialized_views("demo").expect("status").remove(0);
    assert_eq!(current.next_offsets, [5]);
    assert_eq!(current.target.rows, 5);
    assert!(current.last_error.is_none());
    // An explicit second INSERT is additive. It never changes trigger offsets.
    execute(&store, &sql);
    assert_eq!(read(&store, READ).len(), 8);
    assert_eq!(
        store.materialized_views("demo").expect("position")[0].next_offsets,
        [5]
    );
}

#[test]
fn populate_and_backfill_scan_only_visible_rows_and_never_retract_prior_results() {
    let f = Temp::new();
    let store = f.open(32);
    for tenant in ["demo", "other"] {
        store
            .push(
                tenant,
                ["keep", "delete"]
                    .map(|line| LokiEntry {
                        timestamp_unix_nanos: 100,
                        labels: BTreeMap::from([("app".to_owned(), "api".to_owned())]),
                        line: line.to_owned(),
                        structured_metadata: BTreeMap::new(),
                    })
                    .to_vec(),
            )
            .expect("push");
    }
    execute(&store, POPULATE);
    let original = read(&store, READ);
    assert_eq!(original, events(&[("keep", 0), ("delete", 1)]));
    store
        .create_delete("demo", 1, 200, r#"{app="api"} |= "delete""#.into(), 1_000)
        .expect("logical delete");
    assert_eq!(read(&store, READ), original);
    execute(&store, &POPULATE.replace("all_messages", "visible"));
    assert_eq!(
        read(&store, "SELECT * FROM visible LIMIT 5"),
        events(&[("keep", 0)])
    );
    let mut query = ProjectionSelect::from(&definition());
    query.limit = Some(1);
    store
        .insert_projection_select("demo", "all_messages", &[], query)
        .expect("visible only");
    assert_eq!(
        read(&store, READ),
        events(&[("keep", 0), ("keep", 0), ("delete", 1)])
    );
    assert!(store.open_projection("other", "all_messages").is_err());
}

#[test]
fn population_is_bounded_and_selects_across_blocks_before_activation() {
    let f = Temp::new();
    let store = f.open(2);
    for _ in 0..2 {
        store.append_telemetry_batch(&insert(), true).expect("seed");
    }
    let before = store.projection_object_stats().expect("before");
    assert!(
        store
            .execute_materialized_view_sql("demo", POPULATE)
            .is_err()
    );
    let after = store.projection_object_stats().expect("after");
    assert_eq!(after.compare_and_swaps, before.compare_and_swaps);
    assert_eq!(after.put_requests, before.put_requests);
    assert!(store.materialized_views("demo").expect("empty").is_empty());
    execute(
        &store,
        "CREATE MATERIALIZED VIEW totals ENGINE=SummingMergeTree ORDER BY tenant POPULATE AS SELECT tenant,count() AS n FROM logs GROUP BY tenant",
    );
    assert_eq!(
        read(&store, "SELECT n FROM totals LIMIT 2"),
        [vec![V::UInt64(6)]]
    );
    execute(
        &store,
        "CREATE MATERIALIZED VIEW best ENGINE=MergeTree ORDER BY tuple() POPULATE AS SELECT DISTINCT message FROM logs WHERE message != 'a' ORDER BY message DESC LIMIT 1",
    );
    assert_eq!(
        read(&store, "SELECT message FROM best LIMIT 2"),
        [vec![V::String("c".into())]]
    );
    execute(&store, CREATE);
    assert!(
        store
            .execute_materialized_view_sql(
                "demo",
                "INSERT INTO all_messages SELECT message,offset FROM logs"
            )
            .is_err()
    );
    assert!(read(&store, "SELECT * FROM all_messages LIMIT 2").is_empty());
    assert!(
        !store
            .populate_materialized_view("demo", &definition(), true)
            .expect("no-op before scan")
    );
    let mut query = ProjectionSelect::from(&definition());
    query.limit = Some(1);
    assert_eq!(
        store
            .insert_projection_select("demo", "all_messages", &[], query)
            .expect("bounded")
            .rows,
        1
    );
}

#[test]
fn detach_temporary_and_permanent_resume_at_new_boundaries_only() {
    let f = Temp::new();
    let store = f.open(32);
    execute(&store, POPULATE);
    execute(&store, &CREATE.replace("all_messages", "second"));
    store
        .append_telemetry_batch(&insert(), true)
        .expect("first");
    let pin = store.open_projection("demo", "all_messages").expect("pin");
    assert_eq!(
        execute(&store, "DETACH TABLE all_messages SYNC"),
        ViewStatement::Detached(true)
    );
    assert_eq!(
        execute(&store, "DETACH VIEW IF EXISTS all_messages"),
        ViewStatement::Detached(false)
    );
    assert_eq!(
        execute(&store, "DETACH TABLE second PERMANENTLY"),
        ViewStatement::Detached(true)
    );
    assert_eq!(
        execute(&store, "SHOW TABLES"),
        ViewStatement::Tables(Vec::new())
    );
    assert!(store.open_projection("demo", "second").is_err());
    assert!(store.execute_materialized_view_sql("demo", CREATE).is_err());
    assert!(
        store
            .execute_materialized_view_sql("demo", "DROP VIEW all_messages")
            .is_err()
    );
    execute(&store, "INSERT INTO logs (message) VALUES ('gap')");
    assert_eq!(pin.select_sql(READ).expect("pin").rows.len(), 3);
    drop(pin);
    drop(store);
    let store = f.open(32);
    assert_eq!(
        execute(&store, "SHOW TABLES"),
        ViewStatement::Tables(vec!["all_messages".into()])
    );
    assert_eq!(
        execute(&store, "ATTACH TABLE IF NOT EXISTS all_messages"),
        ViewStatement::Attached(false)
    );
    assert!(store.open_projection("demo", "second").is_err());
    execute(
        &store,
        "INSERT INTO logs (message) VALUES ('temporary only')",
    );
    assert_eq!(
        execute(&store, "ATTACH TABLE second"),
        ViewStatement::Attached(true)
    );
    execute(
        &store,
        "ALTER TABLE second MODIFY QUERY SELECT message,offset FROM logs WHERE message != 'ignore'",
    );
    execute(
        &store,
        "INSERT INTO logs (message) VALUES ('ignore'),('resumed')",
    );
    assert_eq!(
        read(&store, READ),
        events(&[
            ("a", 0),
            ("b", 1),
            ("c", 2),
            ("temporary only", 4),
            ("ignore", 5),
            ("resumed", 6)
        ])
    );
    let second = READ.replace("all_messages", "second");
    assert_eq!(
        read(&store, &second),
        events(&[("a", 0), ("b", 1), ("c", 2), ("resumed", 6)])
    );
    drop(store);
    let store = f.open(32);
    assert_eq!(store.retry_materialized_views().expect("no replay"), 0);
    assert_eq!(
        read(&store, &second),
        events(&[("a", 0), ("b", 1), ("c", 2), ("resumed", 6)])
    );
}

fn external() -> ProjectionSchema {
    ProjectionSchema {
        name: "sink".into(),
        columns: vec![ProjectionColumn {
            name: "body".into(),
            kind: ProjectionType::String,
            nullable: false,
        }],
    }
}

#[test]
fn modify_query_updates_exposed_columns_without_rewriting_history() {
    let f = Temp::new();
    let store = f.open(32);
    store.create_projection("demo", &external()).expect("sink");
    execute(
        &store,
        "CREATE MATERIALIZED VIEW copied TO sink AS SELECT message AS body FROM logs",
    );
    execute(
        &store,
        "INSERT INTO logs (timestamp,message) VALUES (2,'first')",
    );
    let pin = store.open_projection("demo", "sink").expect("pin");
    let change = "ALTER TABLE sink ADD COLUMN level Int32 DEFAULT 9";
    assert!(store.execute_materialized_view_sql("demo", change).is_err());
    execute(&store, "DETACH TABLE copied");
    execute(&store, change);
    execute(&store, "ALTER TABLE sink ADD COLUMN trace Nullable(String)");
    execute(
        &store,
        "ALTER TABLE sink ADD COLUMN region String DEFAULT 'new''s'",
    );
    execute(
        &store,
        "INSERT INTO logs (timestamp,message) VALUES (3,'missed')",
    );
    execute(&store, "ATTACH TABLE copied");
    execute(
        &store,
        "INSERT INTO logs (timestamp,message,severity_number) VALUES (4,'defaults',3)",
    );
    execute(
        &store,
        "ALTER TABLE copied MODIFY QUERY SELECT message AS body,severity_number AS level FROM logs WHERE severity_number > 2",
    );
    execute(
        &store,
        "INSERT INTO logs (timestamp,message,severity_number) VALUES (5,'visible',4),(6,'filtered',2)",
    );
    execute(
        &store,
        "INSERT INTO sink (body) SELECT message FROM logs WHERE timestamp = 3",
    );
    let expected =
        [("defaults", 9), ("first", 9), ("missed", 9), ("visible", 4)].map(|(name, level)| {
            vec![
                V::String(name.into()),
                V::Int32(level),
                V::Null,
                V::String("new's".into()),
            ]
        });
    let query = "SELECT * FROM sink ORDER BY body LIMIT 10";
    assert_eq!(read(&store, query), expected);
    assert_eq!(
        read(&store, "SELECT * FROM copied ORDER BY body LIMIT 10"),
        expected.iter().map(|r| r[..2].to_vec()).collect::<Vec<_>>()
    );
    assert!(
        store
            .query_projection_sql("demo", "SELECT trace FROM copied LIMIT 1")
            .is_err()
    );
    assert_eq!(
        pin.select_sql(query).expect("old").rows,
        [vec![V::String("first".into())]]
    );
    drop(pin);
    drop(store);
    let store = f.open(32);
    assert_eq!(read(&store, query), expected);
    assert_eq!(
        store
            .open_projection("demo", "copied")
            .expect("view")
            .schema()
            .columns,
        [
            external().columns[0].clone(),
            ProjectionColumn {
                name: "level".into(),
                kind: ProjectionType::Int32,
                nullable: false
            }
        ]
    );
    execute(
        &store,
        "INSERT INTO logs (timestamp,message,severity_number) VALUES (7,'after',7)",
    );
    assert_eq!(
        read(&store, query)[0],
        [
            V::String("after".into()),
            V::Int32(7),
            V::Null,
            V::String("new's".into())
        ]
    );
}

#[test]
fn malformed_or_incompatible_changes_never_publish_anything() {
    let f = Temp::new();
    let store = f.open(32);
    store.create_projection("demo", &external()).expect("sink");
    execute(&store, CREATE);
    let before = store.projection_object_stats().expect("before");
    for sql in [
        "CREATE MATERIALIZED VIEW bad TO sink POPULATE AS SELECT message AS body FROM logs",
        "ALTER TABLE all_messages MODIFY QUERY SELECT severity_number AS message,offset FROM logs",
        "ALTER TABLE all_messages MODIFY QUERY SELECT message FROM logs",
        "ALTER TABLE all_messages MODIFY QUERY SELECT timestamp AS message,offset FROM spans",
        "ALTER TABLE all_messages ADD COLUMN extra String",
        "ALTER TABLE sink ADD COLUMN count UInt32 DEFAULT -1",
        "ALTER TABLE sink ADD COLUMN id UInt64 DEFAULT NULL",
        "ALTER TABLE sink ADD COLUMN extra UInt64 DEFAULT now()",
        "ALTER TABLE sink ADD COLUMN body String",
        "ALTER TABLE sink ADD COLUMN amount Decimal(8,2)",
        "ALTER TABLE sink DROP COLUMN body",
        "ALTER TABLE sink MODIFY COLUMN body UInt32",
        "DETACH TABLE all_messages; ATTACH TABLE all_messages",
        "ATTACH TABLE all_messages",
        "INSERT INTO sink SELECT severity_number FROM logs",
        "INSERT INTO sink (body,body) SELECT message,message FROM logs",
        "INSERT INTO sink (bad) SELECT message FROM logs",
        "INSERT INTO sink SELECT * FROM logs",
        "INSERT INTO sink SELECT message FROM logs; DROP VIEW all_messages",
    ] {
        assert!(
            store.execute_materialized_view_sql("demo", sql).is_err(),
            "{sql}"
        );
    }
    let after = store.projection_object_stats().expect("after");
    assert_eq!(before.put_requests, after.put_requests);
    assert_eq!(before.compare_and_swaps, after.compare_and_swaps);
    store
        .append_telemetry_batch(&insert(), true)
        .expect("unchanged trigger");
    assert_eq!(read(&store, READ), events(&[("a", 0), ("b", 1), ("c", 2)]));
}
