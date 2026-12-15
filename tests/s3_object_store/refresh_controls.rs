//! The pinned control covers actual source inserts, dependent replacements,
//! APPEND history and tenant-local status. Use independent reader directories
//! for both memory profiles and an empty disk after the owner closes.

use super::measure::*;
use super::*;
use shard_telemetry::{
    ProjectionOrder, ProjectionQuery, ProjectionResult, ProjectionValue as V, RefreshSettings,
    ViewStatement,
};
use std::time::Instant;

const TENANT: &str = "refresh_controls_case";
const AUTOMATIC: &str = "refresh_automatic_case";
const CONTROL: &str = include_str!("../data/refresh-controls/control.sql");
const INVALID: &str = include_str!("../data/refresh-controls/invalid.sql");
const EXPECTED: &str = include_str!("../data/refresh-controls/expected.jsonl");
const DAILY: &str = "SELECT message FROM daily ORDER BY message LIMIT 16;";
const INSERTED: &str = "SELECT message FROM inserted ORDER BY message LIMIT 16;";
const HISTORY: &str = "SELECT message FROM snapshots ORDER BY message LIMIT 16;";

#[test]
fn dependent_refresh_controls_local() {
    let local = Local(directory());
    contract(|name, profile| local.open_unready(name, profile));
}

#[test]
#[ignore = "requires a disposable S3/MinIO prefix with listing for cleanup"]
fn dependent_refresh_controls_s3() {
    let remote = Fixture {
        directory: directory(),
        s3: super::super::contract_config(),
    };
    contract(|name, profile| remote.open_unready(name, profile));
}

fn run(writer: &EmbeddedTelemetryRuntime, sql: &str) -> ViewStatement {
    writer
        .execute_materialized_view_sql(TENANT, sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
}

fn observe(result: &ProjectionResult, actual: &mut String) {
    for row in &result.rows {
        let line = match row.as_slice() {
            [V::String(message)] => serde_json::json!([message]),
            [
                V::String(database),
                V::String(view),
                V::String(error),
                V::UInt64(retry),
            ] => serde_json::json!([database, view, error, retry]),
            _ => panic!("unexpected control result {row:?}"),
        };
        actual.push_str(&line.to_string());
        actual.push('\n');
    }
}

fn setup(
    writer: &EmbeddedTelemetryRuntime,
    sql: &mut std::iter::Peekable<std::str::Lines<'_>>,
    actual: &mut String,
) {
    for prefix in ["CREATE DATABASE", "USE ", "CREATE TABLE"] {
        assert!(sql.next().expect("stock setup").starts_with(prefix));
    }
    let before = stats(writer);
    let start = Instant::now();
    let mut original = None;
    while let Some(statement) = sql.next_if(|line| !line.contains("199999999")) {
        match run(writer, statement) {
            ViewStatement::Rows(result) => observe(&result, actual),
            ViewStatement::Stopped(true) => {
                original = Some(
                    writer
                        .open_projection(TENANT, "daily")
                        .expect("prior")
                        .version(),
                );
                let status = writer
                    .query_projection_sql(
                        TENANT,
                        "SELECT status FROM system.view_refreshes WHERE view='daily' LIMIT 1",
                    )
                    .expect("status");
                assert_eq!(status.rows, [vec![V::String("Disabled".into())]]);
            }
            ViewStatement::Started(true) => {
                assert_eq!(
                    original,
                    Some(
                        writer
                            .wait_materialized_view(TENANT, "daily")
                            .expect("no manual work")
                    )
                );
            }
            ViewStatement::Altered if statement.starts_with("ALTER TABLE daily") => {
                let info = writer
                    .materialized_views(TENANT)
                    .expect("changed")
                    .into_iter()
                    .find(|v| v.definition.name == "daily")
                    .expect("daily")
                    .refresh
                    .expect("scheduled");
                if statement.contains("SETTINGS") {
                    assert_eq!(info.depends_on, ["origin", "snapshots"]);
                    assert_eq!(info.settings.refresh_retries, 3);
                } else {
                    assert_eq!(info.settings, RefreshSettings::default());
                    assert_eq!(
                        info.depends_on.is_empty(),
                        !statement.contains("DEPENDS ON")
                    );
                }
            }
            ViewStatement::Created(true)
            | ViewStatement::Inserted(_)
            | ViewStatement::Waited(_)
            | ViewStatement::Cancelled(false)
            | ViewStatement::RefreshRequested
            | ViewStatement::Altered => {}
            result => panic!("{statement}: {result:?}"),
        }
    }
    report("dependent refresh setup", before, stats(writer), start);
    let prior = writer.materialized_views(TENANT).expect("catalog");
    let before = stats(writer);
    for statement in INVALID.lines() {
        let err = writer
            .execute_materialized_view_sql(TENANT, statement)
            .expect_err("unsupported mode change");
        assert!(
            err.to_string()
                .contains(if statement.starts_with("CREATE") {
                    "DEPENDS ON"
                } else {
                    "APPEND"
                }),
            "{err}"
        );
    }
    assert_eq!(
        prior,
        writer
            .materialized_views(TENANT)
            .expect("unchanged definitions")
    );
    assert_eq!(before, stats(writer), "unsupported DDL must not write");
}

fn detached(reader: &EmbeddedTelemetryRuntime) {
    let query = ProjectionQuery {
        columns: [
            "view",
            "status",
            "last_success_time",
            "next_refresh_time",
            "written_rows",
        ]
        .map(String::from)
        .into(),
        limit: 8,
        ..Default::default()
    };
    let typed = reader.view_refreshes(TENANT, &query).expect("typed");
    assert_eq!(typed.rows.len(), 3);
    for row in &typed.rows {
        assert!(
            matches!(row.as_slice(),
                [V::String(_),V::String(status),V::UInt64(_),V::Null,V::Null] if status=="Disabled"
            ),
            "{row:?}"
        );
    }
    assert_eq!(typed,reader.query_projection_sql(TENANT,"SELECT view,status,last_success_time,next_refresh_time,written_rows FROM system.view_refreshes LIMIT 8").expect("SQL"));
    assert!(
        reader
            .view_refreshes("other", &query)
            .expect("tenant")
            .rows
            .is_empty()
    );
    for mutation in [
        "SYSTEM START VIEW origin",
        "SYSTEM STOP VIEW daily",
        "SYSTEM CANCEL VIEW snapshots",
        "SYSTEM REFRESH VIEW origin",
        "SYSTEM WAIT VIEW daily",
        "ALTER TABLE daily MODIFY REFRESH EVERY 1 HOUR",
    ] {
        assert!(
            reader
                .execute_materialized_view_sql(TENANT, mutation)
                .is_err(),
            "{mutation}"
        );
    }
}

// Exercise the worker separately from the shared SQL transcript. The only
// manual request targets the parent. Forcing the child would bypass the gate.
fn automatic_release(writer: &EmbeddedTelemetryRuntime) {
    let before = stats(writer);
    let start = Instant::now();
    let execute = |sql: &str| {
        writer
            .execute_materialized_view_sql(AUTOMATIC, sql)
            .unwrap_or_else(|e| panic!("{sql}: {e}"))
    };
    let status = || {
        let result = writer.query_projection_sql(
            AUTOMATIC,
            "SELECT status, exception FROM system.view_refreshes WHERE view='child_view' LIMIT 1",
        ).expect("child state");
        match result.rows.as_slice() {
            [row] => match row.as_slice() {
                [V::String(status), V::String(error)] if error.is_empty() => status.clone(),
                _ => panic!("unexpected state {row:?}"),
            },
            _ => panic!("missing child"),
        }
    };
    execute("INSERT INTO logs (timestamp, message) VALUES (2000000000000000003, 'only')");
    execute(
        "CREATE MATERIALIZED VIEW parent_view REFRESH EVERY 5 YEAR ENGINE = MergeTree ORDER BY tuple() EMPTY AS SELECT message FROM logs",
    );
    execute(
        "CREATE MATERIALIZED VIEW child_view REFRESH EVERY 5 YEAR DEPENDS ON parent_view ENGINE = MergeTree ORDER BY tuple() AS SELECT message FROM parent_view",
    );
    let initial = writer
        .wait_materialized_view(AUTOMATIC, "child_view")
        .expect("idle");
    assert_eq!(initial.generation, 0);
    assert_eq!(status(), "WaitingForDependencies");
    assert_eq!(
        execute("SYSTEM REFRESH VIEW parent_view"),
        ViewStatement::RefreshRequested
    );
    let ViewStatement::Waited(parent) = execute("SYSTEM WAIT VIEW parent_view") else {
        panic!("missing parent result")
    };
    assert_eq!((parent.generation, parent.rows), (1, 1));
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        let state = status();
        if state == "Scheduled" {
            break;
        }
        assert!(Instant::now() < deadline, "child remained {state}");
        std::thread::sleep(Duration::from_millis(10));
    }
    let selected = writer
        .wait_materialized_view(AUTOMATIC, "child_view")
        .expect("released");
    assert_eq!((selected.generation, selected.rows), (1, 1));
    let child = writer
        .query_projection_sql(AUTOMATIC, "SELECT message FROM child_view LIMIT 2")
        .expect("child");
    assert_eq!(child.version, selected);
    assert_eq!(child.rows, [vec![V::String("only".into())]]);
    report(
        "dependent refresh automatic release",
        before,
        stats(writer),
        start,
    );
}

fn contract(open_unready: impl Fn(&str, EmbeddedMemoryProfile) -> EmbeddedTelemetryRuntime) {
    let open = |name: &str, profile, detached| {
        let runtime = open_unready(name, profile);
        assert_eq!(runtime.is_read_only(), detached, "before readiness: {name}");
        runtime.mark_ready().expect("ready");
        runtime
    };
    let mut sql = CONTROL.lines().peekable();
    let mut actual = String::new();
    let owner = open("owner", EmbeddedMemoryProfile::Writer, false);
    setup(&owner, &mut sql, &mut actual);
    owner.drain().expect("drain");
    drop(owner);

    let writer = open("owner", EmbeddedMemoryProfile::Writer, false);
    let order = ProjectionQuery {
        order_by: vec![ProjectionOrder {
            column: "message".into(),
            descending: false,
            nulls_first: false,
        }],
        limit: 16,
        ..Default::default()
    };
    for (profile, old) in [
        (EmbeddedMemoryProfile::Reader, 2),
        (EmbeddedMemoryProfile::Writer, 3),
    ] {
        let reader = open(&format!("empty-{profile:?}"), profile, true);
        assert!(reader.is_read_only());
        let label = format!("{profile:?} dependent refresh");
        let before = stats(&reader);
        assert_eq!(before.1, Default::default());
        let start = Instant::now();
        let denied = reader
            .view_refreshes(
                TENANT,
                &ProjectionQuery {
                    limit: usize::MAX,
                    ..Default::default()
                },
            )
            .expect_err("limit");
        assert!(denied.to_string().contains("capacity"));
        let denied = reader
            .query_projection_sql(
                TENANT,
                &format!(
                    "SELECT view FROM system.view_refreshes LIMIT {}",
                    usize::MAX
                ),
            )
            .expect_err("SQL limit");
        assert!(denied.to_string().contains("capacity"), "{denied}");
        let after_denied = stats(&reader);
        record(&format!("{label} refusal"), before, after_denied, start);
        assert_eq!(before, after_denied);

        let start = Instant::now();
        detached(&reader);
        let pin = reader.open_projection(TENANT, "daily").expect("pin");
        let trigger = reader
            .open_projection(TENANT, "inserted")
            .expect("incremental pin");
        let discovered = stats(&reader);
        record(
            &format!("{label} discovery"),
            after_denied,
            discovered,
            start,
        );

        let start = Instant::now();
        let cold = pin.select_sql(DAILY).expect("replacement");
        let increment = trigger.select_sql(INSERTED).expect("incremental");
        let after_cold = stats(&reader);
        record(&format!("{label} cold"), discovered, after_cold, start);
        assert!(after_cold.1.range_requests > discovered.1.range_requests);
        assert_eq!(cold.rows.len(), old);
        assert_eq!(cold.rows, increment.rows);
        output(&cold);
        output(&increment);

        let start = Instant::now();
        assert_eq!(pin.select(&order).expect("warm"), cold);
        assert_eq!(trigger.select(&order).expect("warm"), increment);
        let warm = stats(&reader);
        record(&format!("{label} warm"), after_cold, warm, start);
        assert_eq!(warm, after_cold, "both warm queries must stay local");

        let insert = sql.next().expect("late input");
        let before = stats(&writer);
        let start = Instant::now();
        std::thread::scope(|scope| {
            let pending = scope.spawn(|| run(&writer, insert));
            assert_eq!(pin.select(&order).expect("parallel read"), cold);
            let ViewStatement::Inserted(ack) = pending.join().expect("insert") else {
                panic!("missing ACK")
            };
            assert_eq!(ack.partitions.len(), 1);
            assert_eq!(ack.partitions[0].first_offset, old as u64);
            eprintln!("{label} writer progress {:?}", ack.partitions[0]);
        });
        report(&format!("{label} insert"), before, stats(&writer), start);

        let mut last = stats(&reader);
        assert_eq!(last, warm, "the concurrent pinned read must stay local");
        for (statement, rows) in [(INSERTED, old + 1), (DAILY, old)] {
            assert_eq!(sql.next(), Some(statement));
            let start = Instant::now();
            let response = reader
                .query_projection_sql(TENANT, statement)
                .expect("before refresh");
            let after = stats(&reader);
            record(&format!("{label} before refresh"), last, after, start);
            assert_eq!(response.rows.len(), rows);
            observe(&response, &mut actual);
            last = after;
        }
        for (name, read, rows) in [
            ("origin", None, old + 1),
            ("daily", Some(DAILY), old + 1),
            ("snapshots", Some(HISTORY), if old == 2 { 5 } else { 9 }),
        ] {
            let before = stats(&writer);
            let start = Instant::now();
            assert_eq!(
                run(&writer, sql.next().expect("manual")),
                ViewStatement::RefreshRequested
            );
            let ViewStatement::Waited(selected) = run(&writer, sql.next().expect("wait")) else {
                panic!("missing generation")
            };
            report(&format!("{label} {name}"), before, stats(&writer), start);
            assert_eq!(selected.rows, rows as u64);
            if let Some(statement) = read {
                assert_eq!(sql.next(), Some(statement));
                let start = Instant::now();
                let response = reader
                    .query_projection_sql(TENANT, statement)
                    .expect("latest");
                let after = stats(&reader);
                record(&format!("{label} latest {name}"), last, after, start);
                assert_eq!(response.version, selected);
                observe(&response, &mut actual);
                last = after;
            }
        }
        assert_eq!(pin.select(&order).expect("same pin"), cold);
        assert_eq!(trigger.select(&order).expect("same pin"), increment);
    }
    assert_eq!(sql.next(), None);
    assert_eq!(actual, EXPECTED);
    automatic_release(&writer);
    writer.drain().expect("shutdown");
    drop(writer);
    let reader = open("fresh", EmbeddedMemoryProfile::Reader, true);
    let before = stats(&reader);
    let start = Instant::now();
    detached(&reader);
    let messages = ["a", "a", "b", "early"];
    let history = ["a", "a", "a", "a", "b", "b", "b", "early", "early"];
    for (tenant, sql, expected) in [
        (TENANT, DAILY, messages.as_slice()),
        (TENANT, INSERTED, messages.as_slice()),
        (TENANT, HISTORY, history.as_slice()),
        (
            AUTOMATIC,
            "SELECT message FROM child_view LIMIT 2",
            &["only"][..],
        ),
    ] {
        assert_eq!(
            reader
                .query_projection_sql(tenant, sql)
                .expect("fresh target")
                .rows,
            expected
                .iter()
                .map(|&message| vec![V::String(message.into())])
                .collect::<Vec<_>>(),
            "{sql}"
        );
    }
    record(
        "dependent refresh replacement disk",
        before,
        stats(&reader),
        start,
    );
}
