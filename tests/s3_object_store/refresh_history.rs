//! Compare repeated full snapshots against a replacement on the same data.
//! The SQL, late arrivals, ordered rows and duplicate counts are shared with
//! the pinned ClickHouse control.

use super::measure::*;
use super::*;
use shard_telemetry::{
    ProjectionOrder, ProjectionQuery, ProjectionResult, ProjectionValue as V, ViewStatement,
};
use std::time::Instant;

const CONTROL: &str = include_str!("../data/refresh-history/control.sql");
const HISTORY: &str = "SELECT message FROM history ORDER BY message LIMIT 32;";
const CURRENT: &str = "SELECT message FROM current_rows ORDER BY message LIMIT 32;";

#[test]
fn refresh_history_local() {
    let local = Local(directory());
    contract(|name, profile| local.open(name, profile));
}

#[test]
#[ignore = "requires a disposable S3/MinIO prefix with listing for cleanup"]
fn refresh_history_s3() {
    let remote = Fixture {
        directory: directory(),
        s3: super::super::contract_config(),
    };
    contract(|name, profile| remote.open(name, profile));
}

fn run(writer: &EmbeddedTelemetryRuntime, sql: &str) -> ViewStatement {
    writer
        .execute_materialized_view_sql("demo", sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
}

fn results(result: &ProjectionResult, n: usize, actual: &mut String) {
    assert_eq!(result.rows.len(), n);
    for row in &result.rows {
        let [V::String(s)] = row.as_slice() else {
            panic!("unexpected type {row:?}")
        };
        actual.push_str(&serde_json::to_string(&[s]).expect("string"));
        actual.push('\n');
    }
}

fn contract(open: impl Fn(&str, EmbeddedMemoryProfile) -> EmbeddedTelemetryRuntime) {
    let mut sql = CONTROL.lines();
    for prefix in ["CREATE DATABASE", "USE ", "CREATE TABLE"] {
        assert!(sql.next().expect("stock setup").starts_with(prefix));
    }
    let mut actual = String::new();
    let writer = open("owner", EmbeddedMemoryProfile::Writer);
    let before = stats(&writer);
    let start = Instant::now();
    let ViewStatement::Inserted(initial) = run(&writer, sql.next().expect("initial values")) else {
        panic!("source")
    };
    assert_eq!(initial.partitions.len(), 1);
    for (i, n) in [2, 4, 0].into_iter().enumerate() {
        let statement = sql.next().expect("create or rerun");
        let outcome = run(&writer, statement);
        if i == 1 {
            assert_eq!(outcome, ViewStatement::RefreshRequested);
        } else {
            assert_eq!(outcome, ViewStatement::Created(true));
        }
        let ViewStatement::Waited(version) = run(&writer, sql.next().expect("WAIT")) else {
            panic!("waiting")
        };
        assert_eq!(version.rows, n as u64);
        let ViewStatement::Rows(result) = run(&writer, sql.next().expect("SELECT")) else {
            panic!("selected")
        };
        results(&result, n, &mut actual);
    }
    report("history refresh setup", before, stats(&writer), start);
    writer.drain().expect("seal");
    drop(writer);

    let writer = open("owner", EmbeddedMemoryProfile::Writer);
    assert_eq!(
        writer
            .wait_materialized_view("demo", "history")
            .expect("resumed")
            .rows,
        4
    );
    for (profile, prior, source_rows) in [
        (EmbeddedMemoryProfile::Reader, 4, 3),
        (EmbeddedMemoryProfile::Writer, 7, 4),
    ] {
        let reader = open(&format!("empty-{profile:?}"), profile);
        assert!(reader.is_read_only());
        let before = stats(&reader);
        assert_eq!(before.1, Default::default());
        let start = Instant::now();
        let views = reader.materialized_views("demo").expect("directory");
        assert_eq!(views.len(), 2);
        let history = views
            .iter()
            .find(|v| v.definition.name == "history")
            .expect("history definition");
        assert!(
            history
                .refresh
                .as_ref()
                .is_some_and(|s| s.append && s.settings.refresh_retries == 2)
        );
        assert_eq!(history.target.rows, prior as u64);
        let pin = reader.open_projection("demo", "history").expect("pin");
        let discovery = stats(&reader);
        record(
            &format!("{profile:?} history refresh discovery"),
            before,
            discovery,
            start,
        );

        for mutation in [
            "SYSTEM REFRESH VIEW history",
            "SYSTEM WAIT VIEW history",
            "INSERT INTO history VALUES ('x')",
        ] {
            assert!(
                reader
                    .execute_materialized_view_sql("demo", mutation)
                    .is_err(),
                "{mutation}"
            );
        }
        let before_refusal = stats(&reader);
        let start = Instant::now();
        let denied = pin
            .select(&ProjectionQuery {
                limit: usize::MAX,
                ..Default::default()
            })
            .expect_err("capacity");
        assert!(denied.to_string().contains("capacity"), "{denied}");
        let after_refusal = stats(&reader);
        record(
            &format!("{profile:?} history refresh capacity refusal"),
            before_refusal,
            after_refusal,
            start,
        );
        assert_eq!(before_refusal, after_refusal);

        let start = Instant::now();
        let cold = pin.select_sql(HISTORY).expect("cold");
        let read = stats(&reader);
        record(
            &format!("{profile:?} history refresh cold"),
            after_refusal,
            read,
            start,
        );
        assert!(read.1.range_requests > after_refusal.1.range_requests);
        output(&cold);
        assert_eq!(cold.rows.len(), prior);
        let typed = ProjectionQuery {
            order_by: vec![ProjectionOrder {
                column: "message".into(),
                descending: false,
                nulls_first: false,
            }],
            limit: 32,
            ..Default::default()
        };
        let start = Instant::now();
        assert_eq!(pin.select(&typed).expect("typed read"), cold);
        let warm = stats(&reader);
        record(
            &format!("{profile:?} history refresh warm"),
            read,
            warm,
            start,
        );
        assert_eq!(warm, read, "a warm query must stay local");

        let insert = sql.next().expect("late insert");
        let before = stats(&writer);
        let start = Instant::now();
        std::thread::scope(|scope| {
            let thread = scope.spawn(|| run(&writer, insert));
            assert_eq!(pin.select_sql(HISTORY).expect("parallel read"), cold);
            let ViewStatement::Inserted(ack) = thread.join().expect("live writer") else {
                panic!("source ACK")
            };
            assert_eq!(ack.partitions.len(), 1);
            eprintln!(
                "{profile:?} history refresh writer progress {:?}",
                ack.partitions[0]
            );
        });
        let after = stats(&writer);
        report(
            &format!("{profile:?} history refresh concurrent"),
            before,
            after,
            start,
        );
        assert_eq!(before.1, after.1, "no insert trigger");
        assert_eq!(sql.next(), Some(HISTORY));
        let before = stats(&reader);
        assert_eq!(before, warm, "the concurrent pinned read must stay local");
        let start = Instant::now();
        let unchanged = reader
            .query_projection_sql("demo", HISTORY)
            .expect("no trigger");
        let mut previous = stats(&reader);
        record(
            &format!("{profile:?} history refresh before manual"),
            before,
            previous,
            start,
        );
        assert_eq!(unchanged, cold);
        results(&unchanged, prior, &mut actual);

        for (read_sql, expected, label) in [
            (HISTORY, prior + source_rows, "append"),
            (CURRENT, source_rows, "replace"),
        ] {
            let before = stats(&writer);
            let start = Instant::now();
            assert_eq!(
                run(&writer, sql.next().expect("manual")),
                ViewStatement::RefreshRequested
            );
            assert_eq!(
                pin.select_sql(HISTORY).expect("pinned during refresh"),
                cold
            );
            let ViewStatement::Waited(version) = run(&writer, sql.next().expect("wait")) else {
                panic!("completion")
            };
            report(
                &format!("{profile:?} history refresh {label}"),
                before,
                stats(&writer),
                start,
            );
            assert_eq!(version.rows, expected as u64);
            assert_eq!(sql.next(), Some(read_sql));
            let before = stats(&reader);
            assert_eq!(before, previous, "pinned reads must stay local");
            let start = Instant::now();
            let current = reader
                .query_projection_sql("demo", read_sql)
                .expect("fresh result");
            assert_eq!(current.version, version);
            let after = stats(&reader);
            record(
                &format!("{profile:?} history refresh {label} latest"),
                before,
                after,
                start,
            );
            previous = after;
            results(&current, expected, &mut actual);
        }
        assert_eq!(pin.select_sql(HISTORY).expect("old handle"), cold);
    }
    assert_eq!(sql.next(), None);
    assert_eq!(
        actual,
        include_str!("../data/refresh-history/expected.jsonl")
    );
    writer.drain().expect("drain");
    drop(writer);
    let fresh = open("fresh", EmbeddedMemoryProfile::Reader);
    let before = stats(&fresh);
    let start = Instant::now();
    let mut last = String::new();
    for (query, n) in [(HISTORY, 11), (CURRENT, 4)] {
        results(
            &fresh
                .query_projection_sql("demo", query)
                .expect("new directory"),
            n,
            &mut last,
        );
    }
    assert!(actual.ends_with(&last));
    record(
        "history refresh replacement disk",
        before,
        stats(&fresh),
        start,
    );
}
