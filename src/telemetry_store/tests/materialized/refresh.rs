//! A scheduled view consumes retained rows and never participates in WAL
//! cursor advancement. Exercise the ordinary standalone owner and its worker.

use super::*;

mod controls;
use crate::{
    MaterializedView, ProjectionVersion, RefreshEvery, RefreshInterval, RefreshSchedule,
    RefreshSettings, ViewColumn, ViewTarget,
};

const PREPARE: &str = "CREATE MATERIALIZED VIEW snapshot REFRESH EVERY 1 DAY ENGINE = MergeTree ORDER BY tuple() AS SELECT message FROM logs";
const READ: &str = "SELECT message FROM snapshot ORDER BY message LIMIT 16";

impl DurableTelemetryStore {
    // Install the projection fault fixture before starting the real scheduler.
    pub(crate) fn set_refresh_fixture(&mut self, storage: Arc<crate::projection::Storage>) {
        Arc::get_mut(&mut self.state)
            .expect("sole owner")
            .service
            .projections = Some(storage);
    }
}

fn run(store: &DurableTelemetryStore, sql: &str) -> ViewStatement {
    store
        .execute_materialized_view_sql("demo", sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
}

fn results(rows: &[&str]) -> Vec<Vec<V>> {
    rows.iter().map(|s| vec![V::String((*s).into())]).collect()
}

fn read(store: &DurableTelemetryStore) -> Vec<Vec<V>> {
    store
        .query_projection_sql("demo", READ)
        .expect("published rows")
        .rows
}

fn wait(store: &DurableTelemetryStore) -> ProjectionVersion {
    let ViewStatement::Waited(version) = run(store, "SYSTEM WAIT VIEW snapshot") else {
        panic!("selected generation")
    };
    version
}

#[test]
fn refresh_replaces_retained_rows_including_empty_and_never_triggers() {
    let f = Temp::new();
    let store = f.open(32);
    assert!(store.refresh.lock().expect("worker").is_none());
    run(&store, CREATE);
    for tenant in ["demo", "other"] {
        store
            .push(
                tenant,
                ["keep", "remove"]
                    .map(|line| LokiEntry {
                        timestamp_unix_nanos: 100,
                        labels: BTreeMap::from([("app".to_owned(), "api".to_owned())]),
                        line: line.to_owned(),
                        structured_metadata: BTreeMap::new(),
                    })
                    .to_vec(),
            )
            .expect("ingest");
    }
    assert_eq!(run(&store, PREPARE), ViewStatement::Created(true));
    assert_eq!(
        wait(&store),
        ProjectionVersion {
            generation: 1,
            rows: 2
        }
    );
    let pin = store
        .open_projection("demo", "snapshot")
        .expect("old result");
    assert_eq!(read(&store), results(&["keep", "remove"]));
    store
        .create_delete("demo", 1, 200, r#"{app="api"} |= "remove""#.into(), 1_000)
        .expect("delete");
    assert_eq!(read(&store), results(&["keep", "remove"]));
    run(&store, "SYSTEM REFRESH VIEW snapshot");
    assert_eq!(
        wait(&store),
        ProjectionVersion {
            generation: 2,
            rows: 1
        }
    );
    assert_eq!(read(&store), results(&["keep"]));
    store
        .create_delete("demo", 1, 200, r#"{app="api"} |= "keep""#.into(), 1_001)
        .expect("delete");
    for generation in 3..=4 {
        store
            .refresh_materialized_view("demo", "snapshot")
            .expect("request");
        assert_eq!(
            wait(&store),
            ProjectionVersion {
                generation,
                rows: 0
            }
        );
        assert!(read(&store).is_empty());
    }
    assert_eq!(
        store
            .open_projection("demo", "all_messages")
            .expect("incremental")
            .version()
            .rows,
        2
    );
    assert_eq!(
        pin.select_sql(READ).expect("immutable").rows,
        results(&["keep", "remove"])
    );
    assert!(store.open_projection("other", "snapshot").is_err());
    assert_eq!(
        run(&store, "SYSTEM CANCEL VIEW snapshot"),
        ViewStatement::Cancelled(false)
    );
    drop(pin);
    drop(store);

    let store = f.open(32);
    assert_eq!(
        wait(&store),
        ProjectionVersion {
            generation: 4,
            rows: 0
        }
    );
    run(
        &store,
        "INSERT INTO logs (timestamp,message) VALUES (300,'new')",
    );
    assert!(read(&store).is_empty());
    assert_eq!(store.retry_materialized_views().expect("no WAL demand"), 0);
    run(&store, "SYSTEM REFRESH VIEW snapshot");
    assert_eq!(
        wait(&store),
        ProjectionVersion {
            generation: 5,
            rows: 1
        }
    );
    assert_eq!(read(&store), results(&["new"]));
}

#[test]
fn refresh_honors_empty_typed_and_sql_wait_and_restarts_after_limit_failure() {
    let dir = Temp::new();
    let store = dir.open(2);
    store
        .append_telemetry_batch(&insert(), true)
        .expect("raw rows");
    let view = MaterializedView {
        name: "snapshot".into(),
        target: ViewTarget::MergeTree { order_by: vec![] },
        source: AnalyticsRelation::Logs,
        columns: vec![ViewColumn::key("message")],
        distinct: false,
        filters: vec![],
        order_by: vec![],
        limit: None,
    };
    let mut schedule = RefreshSchedule::new(RefreshEvery::Seconds(86_400));
    schedule.empty = true;
    assert!(
        store
            .create_refreshable_view("demo", &view, &schedule, false)
            .expect("create")
    );
    assert_eq!(wait(&store), ProjectionVersion::default());
    assert_eq!(
        run(&store, "SHOW CREATE TABLE snapshot"),
        ViewStatement::Definition(
            PREPARE
                .replace("1 DAY", "86400 SECOND")
                .replace(" AS SELECT", " EMPTY AS SELECT")
        )
    );
    assert!(
        !store
            .create_refreshable_view("demo", &view, &schedule, true)
            .expect("no duplicate")
    );
    assert_eq!(
        run(&store, "SYSTEM REFRESH VIEW snapshot"),
        ViewStatement::RefreshRequested
    );
    for _ in 0..2 {
        let error = store
            .wait_materialized_view("demo", "snapshot")
            .expect_err("capacity");
        assert!(error.to_string().contains("capacity"), "{error}");
    }
    assert_eq!(
        store.materialized_views("demo").expect("position")[0]
            .target
            .rows,
        0
    );
    assert!(
        store.materialized_views("demo").expect("error")[0]
            .last_error
            .is_some()
    );
    drop(store);
    let store = dir.open(32);
    assert!(store.wait_materialized_view("demo", "snapshot").is_err());
    run(&store, "SYSTEM REFRESH VIEW snapshot");
    assert_eq!(
        wait(&store),
        ProjectionVersion {
            generation: 1,
            rows: 3
        }
    );
    assert_eq!(read(&store), results(&["a", "b", "c"]));
    drop(store);
    let store = dir.open(32);
    assert_eq!(wait(&store).generation, 1);
    assert!(
        store.materialized_views("demo").expect("cleared")[0]
            .last_error
            .is_none()
    );
}

#[test]
fn refresh_worker_automatically_replaces_on_aligned_slots_and_stops_on_drop() {
    let root = Temp::new();
    let store = root.open(32);
    store.append_telemetry_batch(&insert(), true).expect("seed");
    run(
        &store,
        &PREPARE
            .replace("1 DAY", "1 SECOND")
            .replace(" AS SELECT", " EMPTY AS SELECT"),
    );
    let await_rows = |store: &DurableTelemetryStore, n| {
        let start = std::time::Instant::now();
        loop {
            let current = store.materialized_views("demo").expect("status").remove(0);
            if current.target.rows == n {
                return current;
            }
            assert!(start.elapsed() < Duration::from_secs(12), "{current:?}");
            std::thread::sleep(Duration::from_millis(20));
        }
    };
    let first = await_rows(&store, 3);
    assert!(first.next_offsets[1] > first.activation_offsets[1]);
    drop(store);
    let store = root.open(32);
    store.append_telemetry_batch(&insert(), true).expect("new");
    let later = await_rows(&store, 6);
    assert!(later.target.generation > first.target.generation);
    assert!(later.next_offsets[1] > first.next_offsets[1]);
    run(&store, "DROP VIEW snapshot");
    assert!(
        store
            .materialized_views("demo")
            .expect("removed")
            .is_empty()
    );
    assert!(store.wait_materialized_view("demo", "snapshot").is_err());
}

#[test]
fn unsupported_refresh_syntax_and_mutation_change_no_selected_state() {
    let root = Temp::new();
    let store = root.open(32);
    let before = store.projection_object_stats().expect("counters");
    for clause in [
        "EVERY 0 SECOND",
        "AFTER 1 DAY OFFSET 0 SECOND",
        "EVERY 1 DAY APPEND APPEND",
        "EVERY 1 MONTH 2 DAYS",
        "EVERY 1 MONTH 2 MONTHS",
        "AFTER 1 MONTH OFFSET 1 DAY",
        "AFTER 2 DAYS RANDOMIZE FOR 1 MINUTE 2 MINUTES",
        "EVERY 1 MONTH DEPENDS ON x",
        "EVERY 1 HOUR OFFSET 60 MINUTES",
        "EVERY 1 MONTH OFFSET 28 DAYS",
        "EVERY 2 HOURS RANDOMIZE 5 MINUTES",
        "EVERY 1 DAY RANDOMIZE FOR 18446744073709551615 SECONDS",
        "AFTER 0 SECOND",
        "EVERY 1 SECOND SETTINGS refresh_retries=-2",
        "EVERY 1 SECOND SETTINGS refresh_retries=9223372036854775808",
        "EVERY 1 SECOND SETTINGS refresh_retry_initial_backoff_ms=-1",
        "EVERY 1 SECOND SETTINGS refresh_retry_max_backoff_ms=18446744073709551616",
        "EVERY 1 SECOND SETTINGS refresh_retries=1,refresh_retries=1",
        "EVERY 1 SECOND SETTINGS max_threads=2",
        "EVERY 18446744073709551615 YEARS",
        "EVERY 1 DAY (message UInt64)",
    ] {
        let sql = PREPARE.replace("EVERY 1 DAY", clause);
        assert!(
            store.execute_materialized_view_sql("demo", &sql).is_err(),
            "{sql}"
        );
    }
    for sql in [
        PREPARE.replace("ENGINE = MergeTree ORDER BY tuple()", "TO named"),
        PREPARE.replace(" AS SELECT", " POPULATE AS SELECT"),
        PREPARE.replace("FROM logs", "FROM snapshot"),
        PREPARE.replace("MergeTree", "SummingMergeTree"),
        format!("{PREPARE}; DROP VIEW snapshot"),
    ] {
        assert!(
            store.execute_materialized_view_sql("demo", &sql).is_err(),
            "{sql}"
        );
    }
    let after = store.projection_object_stats().expect("counters");
    assert_eq!(
        (before.put_requests, before.compare_and_swaps),
        (after.put_requests, after.compare_and_swaps)
    );
    assert!(store.refresh.lock().expect("worker").is_none());
    run(&store, PREPARE);
    assert_eq!(
        wait(&store),
        ProjectionVersion {
            generation: 1,
            rows: 0
        }
    );
    for sql in [
        "DETACH TABLE snapshot",
        "ALTER TABLE snapshot MODIFY QUERY SELECT message FROM logs",
        "INSERT INTO snapshot SELECT message FROM logs",
        "INSERT INTO snapshot VALUES ('bad')",
        "SYSTEM REFRESH VIEW snapshot; DROP VIEW snapshot",
        "CREATE MATERIALIZED VIEW trigger ENGINE = MergeTree ORDER BY tuple() AS SELECT message FROM snapshot",
    ] {
        assert!(
            store.execute_materialized_view_sql("demo", sql).is_err(),
            "{sql}"
        );
    }
    assert_eq!(wait(&store).generation, 1);
    assert_eq!(
        store.materialized_views("demo").expect("only view").len(),
        1
    );
}

#[test]
fn refresh_groups_and_limits_one_selection_across_separate_inserts() {
    let root = Temp::new();
    let store = root.open(32);
    for values in ["('a'),('a'),('b')", "('b'),('b')"] {
        run(
            &store,
            &format!("INSERT INTO logs (message) VALUES {values}"),
        );
    }
    let sql = PREPARE.replace(
        "message FROM logs",
        "message, count() AS n FROM logs GROUP BY message ORDER BY n DESC LIMIT 1",
    );
    run(&store, &sql);
    let check = |label: &str, n| {
        assert_eq!(wait(&store).rows, 1);
        let ViewStatement::Rows(result) = run(&store, "SELECT message, n FROM snapshot LIMIT 2")
        else {
            panic!("expected rows")
        };
        assert_eq!(result.rows, [vec![V::String(label.into()), V::UInt64(n)]]);
    };
    check("b", 3);
    run(&store, "INSERT INTO logs (message) VALUES ('a'),('a')");
    check("b", 3);
    run(&store, "SYSTEM REFRESH VIEW snapshot");
    check("a", 4);
}

#[test]
fn refresh_sql_round_trips_intervals_retry_settings_and_append_policy() {
    let root = Temp::new();
    let store = root.open(32);
    let mut monthly = RefreshSchedule::new(RefreshEvery::Months(1));
    monthly.offset = Some(RefreshInterval {
        months: 0,
        seconds: 5 * 86400 + 7200,
    });
    let mut fortnight = RefreshSchedule::new(RefreshEvery::Seconds(14 * 86400));
    fortnight.offset = Some(RefreshInterval {
        months: 0,
        seconds: 5 * 86400 + 15 * 3600 + 600,
    });
    let mut history = RefreshSchedule::after(RefreshInterval {
        months: 13,
        seconds: 86400 + 60,
    });
    history.append = true;
    history.randomize_for.seconds = 3600;
    history.settings = RefreshSettings {
        refresh_retries: -1,
        refresh_retry_initial_backoff_ms: 50,
        refresh_retry_max_backoff_ms: 300,
    };
    for (clause, mut expected) in [
        ("EVERY 1 MONTH OFFSET 5 DAY 2 HOUR", monthly),
        ("EVERY 2 WEEK OFFSET 5 DAY 15 HOUR 10 MINUTE", fortnight),
        (
            "EVERY 1 WEEK 2 DAYS",
            RefreshSchedule::new(RefreshEvery::Seconds(9 * 86400)),
        ),
        (
            "EVERY 5 MONTHS",
            RefreshSchedule::new(RefreshEvery::Months(5)),
        ),
        (
            "AFTER 1 YEAR 1 MONTH 1 DAY 1 MINUTE RANDOMIZE FOR 1 HOUR SETTINGS refresh_retries=-1, refresh_retry_initial_backoff_ms=50, refresh_retry_max_backoff_ms=300 APPEND",
            history,
        ),
    ] {
        expected.empty = true;
        let sql = PREPARE
            .replace("EVERY 1 DAY", clause)
            .replace(" AS SELECT", " EMPTY AS SELECT");
        assert_eq!(run(&store, &sql), ViewStatement::Created(true));
        let ViewStatement::Definition(rendered) = run(&store, "SHOW CREATE TABLE snapshot") else {
            panic!("definition")
        };
        run(&store, "DROP VIEW snapshot");
        run(&store, &rendered);
        let status = store
            .materialized_views("demo")
            .expect("typed policy")
            .remove(0);
        assert_eq!(status.refresh, Some(expected), "{clause} -> {rendered}");
        run(&store, "DROP VIEW snapshot");
    }
}

#[test]
fn refresh_typed_append_waits_for_an_explicit_run_and_preserves_an_older_pin() {
    let root = Temp::new();
    let store = root.open(32);
    store
        .append_telemetry_batch(&insert(), true)
        .expect("source");
    let view = MaterializedView {
        name: "snapshot".into(),
        target: ViewTarget::MergeTree { order_by: vec![] },
        source: AnalyticsRelation::Logs,
        columns: vec![ViewColumn::key("message")],
        distinct: false,
        filters: vec![],
        order_by: vec![],
        limit: None,
    };
    let mut schedule = RefreshSchedule::after(RefreshInterval {
        months: 1,
        seconds: 0,
    });
    schedule.empty = true;
    schedule.append = true;
    assert!(
        store
            .create_refreshable_view("demo", &view, &schedule, false)
            .expect("typed")
    );
    assert_eq!(wait(&store), ProjectionVersion::default());
    for _ in 0..2 {
        store
            .refresh_materialized_view("demo", "snapshot")
            .expect("request");
        wait(&store);
    }
    assert_eq!(read(&store), results(&["a", "a", "b", "b", "c", "c"]));
    let pin = store.open_projection("demo", "snapshot").expect("old");
    run(
        &store,
        "INSERT INTO logs (timestamp,message) VALUES (1,'earlier')",
    );
    assert_eq!(wait(&store).rows, 6);
    run(&store, "SYSTEM REFRESH VIEW snapshot");
    assert_eq!(wait(&store).rows, 10);
    assert_eq!(pin.select_sql(READ).expect("immutable").rows.len(), 6);
    assert_eq!(
        read(&store),
        results(&["a", "a", "a", "b", "b", "b", "c", "c", "c", "earlier"])
    );
}
