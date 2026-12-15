//! The stock control and embedded owner see the same explicit blocks.
//! The native trace source resolves span versions before the full SELECT.

use super::measure::*;
use super::*;
use shard_telemetry::{
    ProjectionOrder, ProjectionQuery, ProjectionResult, ProjectionValue as V, ViewStatement,
};
use std::time::Instant;

const SQL: &str = include_str!("../data/refresh/control.sql");
const READ: &str = "SELECT message FROM snapshot ORDER BY message LIMIT 20;";

#[test]
fn refresh_atomic_local() {
    let fixture = Local(directory());
    contract(|name, profile| fixture.open(name, profile));
}

#[test]
#[ignore = "requires a disposable S3/MinIO prefix with listing for cleanup"]
fn refresh_atomic_s3() {
    let fixture = Fixture {
        directory: directory(),
        s3: super::super::contract_config(),
    };
    contract(|name, profile| fixture.open(name, profile));
}

fn run(writer: &EmbeddedTelemetryRuntime, sql: &str) -> ViewStatement {
    writer
        .execute_materialized_view_sql("demo", sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
}

fn observe(result: &ProjectionResult, n: usize, actual: &mut String) {
    assert_eq!(result.rows.len(), n);
    for row in &result.rows {
        let [V::String(value)] = row.as_slice() else {
            panic!("{row:?}")
        };
        actual.push_str(&serde_json::to_string(&[value]).expect("text"));
        actual.push('\n');
    }
}

fn trace(writer: &EmbeddedTelemetryRuntime, sql: &str) {
    let name = if sql.contains("'first'") {
        "first"
    } else {
        "replacement"
    };
    let trace = ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            scope_spans: vec![ScopeSpans {
                spans: vec![Span {
                    trace_id: vec![7; 16],
                    span_id: vec![8; 8],
                    name: name.into(),
                    start_time_unix_nano: 2_000_000_000_000_000_000,
                    end_time_unix_nano: 2_000_000_000_000_000_005,
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    };
    let events = OtlpTelemetryDecoder
        .decode_traces("demo", &trace.encode_to_vec())
        .expect("decode");
    writer
        .append_trace_events(events, true)
        .expect("corrected span");
}

fn contract(open: impl Fn(&str, EmbeddedMemoryProfile) -> EmbeddedTelemetryRuntime) {
    let writer = open("source", EmbeddedMemoryProfile::Writer);
    let mut actual = String::new();
    let mut statements = SQL.lines().peekable();
    let mut counts = [3, 0, 3, 0, 2, 4, 4, 0, 4, 1, 1, 1].into_iter();
    while let Some(sql) = statements.next_if(|s| !s.contains("'live-")) {
        if sql.starts_with("CREATE TABLE")
            || sql.starts_with("CREATE DATABASE")
            || sql.starts_with("USE ")
            || sql.starts_with("OPTIMIZE ")
        {
            continue;
        }
        if sql.starts_with("INSERT INTO spans") {
            trace(&writer, sql);
            continue;
        }
        let before = stats(&writer);
        let start = Instant::now();
        let outcome = run(&writer, sql);
        let label = match outcome {
            ViewStatement::Created(true) => "refresh CREATE",
            ViewStatement::RefreshRequested => "refresh manual",
            ViewStatement::Inserted(ack) => {
                assert_eq!(ack.partitions.len(), 1);
                eprintln!("refresh source progress {:?}", ack.partitions[0]);
                report("refresh INSERT", before, stats(&writer), start);
                continue;
            }
            ViewStatement::Rows(result) => {
                record("refresh SELECT", before, stats(&writer), start);
                observe(&result, counts.next().expect("cardinality"), &mut actual);
                continue;
            }
            other => panic!("{sql}: {other:?}"),
        };
        let wait = statements.next().expect("paired WAIT");
        assert!(wait.starts_with("SYSTEM WAIT VIEW"));
        let ViewStatement::Waited(selected) = run(&writer, wait) else {
            panic!("refresh completion")
        };
        report(label, before, stats(&writer), start);
        eprintln!("refresh selected {selected:?}");
    }
    assert_eq!(counts.next(), None);
    writer.drain().expect("checkpoint");
    drop(writer);

    let writer = open("source", EmbeddedMemoryProfile::Writer);
    assert_eq!(
        writer
            .wait_materialized_view("demo", "snapshot")
            .expect("resume")
            .generation,
        2
    );
    for (profile, n) in [
        (EmbeddedMemoryProfile::Reader, 4),
        (EmbeddedMemoryProfile::Writer, 5),
    ] {
        let reader = open(&format!("empty-{profile:?}"), profile);
        assert!(reader.is_read_only());
        let before = stats(&reader);
        let start = Instant::now();
        let catalog = reader.materialized_views("demo").expect("definitions");
        assert_eq!(catalog.len(), 4);
        assert!(
            catalog
                .iter()
                .all(|v| v.refresh.is_some() && v.last_error.is_none())
        );
        for sql in [
            "SYSTEM REFRESH VIEW snapshot",
            "SYSTEM CANCEL VIEW snapshot",
            "DROP VIEW snapshot",
            "INSERT INTO logs (message) VALUES ('no')",
        ] {
            assert!(
                reader.execute_materialized_view_sql("demo", sql).is_err(),
                "{sql}"
            );
        }
        assert!(
            reader
                .refresh_materialized_view("demo", "snapshot")
                .is_err()
        );
        let pin = reader
            .open_projection("demo", "snapshot")
            .expect("prior generation");
        let opened = stats(&reader);
        record(
            &format!("{profile:?} refresh discovery"),
            before,
            opened,
            start,
        );
        let start = Instant::now();
        let cold = pin.select_sql(READ).expect("cold");
        let read = stats(&reader);
        record(&format!("{profile:?} refresh cold"), opened, read, start);
        output(&cold);
        assert_eq!(cold.rows.len(), n);
        assert!(read.1.range_requests > opened.1.range_requests);
        let query = ProjectionQuery {
            order_by: vec![ProjectionOrder {
                column: "message".into(),
                descending: false,
                nulls_first: false,
            }],
            limit: 20,
            ..Default::default()
        };
        let start = Instant::now();
        assert_eq!(pin.select(&query).expect("warm"), cold);
        let warm = stats(&reader);
        record(&format!("{profile:?} refresh warm"), read, warm, start);
        assert_eq!(warm, read, "a warm query must stay local");
        let insert = statements.next().expect("live");
        let before = stats(&writer);
        let start = Instant::now();
        std::thread::scope(|scope| {
            let handle = scope.spawn(|| run(&writer, insert));
            assert_eq!(pin.select_sql(READ).expect("parallel"), cold);
            let ViewStatement::Inserted(ack) = handle.join().expect("worker") else {
                panic!("source")
            };
            assert_eq!(ack.partitions.len(), 1);
            eprintln!(
                "{profile:?} refresh writer progress {:?}",
                ack.partitions[0]
            );
        });
        report(
            &format!("{profile:?} refresh concurrent"),
            before,
            stats(&writer),
            start,
        );
        assert_eq!(statements.next(), Some(READ));
        let before = stats(&reader);
        assert_eq!(before, warm, "the concurrent pinned read must stay local");
        let start = Instant::now();
        let unchanged = reader
            .query_projection_sql("demo", READ)
            .expect("no trigger");
        let prior = stats(&reader);
        record(
            &format!("{profile:?} refresh before manual"),
            before,
            prior,
            start,
        );
        assert_eq!(unchanged, cold);
        observe(&unchanged, n, &mut actual);
        let before = stats(&writer);
        let start = Instant::now();
        let refresh = statements.next().expect("refresh");
        let wait = statements.next().expect("wait");
        assert_eq!(run(&writer, refresh), ViewStatement::RefreshRequested);
        assert_eq!(pin.select_sql(READ).expect("in flight"), cold);
        let ViewStatement::Waited(new) = run(&writer, wait) else {
            panic!("completion")
        };
        report(
            &format!("{profile:?} refresh replacement"),
            before,
            stats(&writer),
            start,
        );
        assert_eq!(new.generation, cold.version.generation + 1);
        assert_eq!(pin.select_sql(READ).expect("pinned"), cold);
        assert_eq!(statements.next(), Some(READ));
        let before = stats(&reader);
        assert_eq!(before, prior, "the old pin must stay local across refresh");
        let start = Instant::now();
        let current = reader.query_projection_sql("demo", READ).expect("current");
        record(
            &format!("{profile:?} refresh latest"),
            before,
            stats(&reader),
            start,
        );
        assert_eq!(new, current.version);
        observe(&current, n + 1, &mut actual);
    }
    assert_eq!(statements.next(), None);
    assert_eq!(actual, include_str!("../data/refresh/expected.jsonl"));
    writer.drain().expect("drain");
    assert!(
        writer
            .refresh_materialized_view("demo", "snapshot")
            .is_err()
    );
    drop(writer);
    let reader = open("replacement", EmbeddedMemoryProfile::Reader);
    let before = stats(&reader);
    let start = Instant::now();
    let rows = reader
        .query_projection_sql("demo", READ)
        .expect("replacement disk");
    let mut last = String::new();
    observe(&rows, 6, &mut last);
    assert!(actual.ends_with(&last));
    assert_eq!(
        reader
            .query_projection_sql("demo", "SELECT name FROM winners LIMIT 20")
            .expect("corrected")
            .rows,
        [vec![V::String("replacement".into())]]
    );
    assert_eq!(
        reader
            .query_projection_sql("demo", "SELECT label FROM toggles ORDER BY label LIMIT 20")
            .expect("prior pin")
            .rows
            .len(),
        4
    );
    record("refresh replacement disk", before, stats(&reader), start);
}
