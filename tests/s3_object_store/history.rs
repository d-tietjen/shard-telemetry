//! Identical history, DDL, inserts and reads on local, S3 and the stock control.

use super::measure::*;
use super::*;
use shard_telemetry::{
    ObjectStoreStats, ProjectionColumn, ProjectionOrder, ProjectionQuery, ProjectionResult,
    ProjectionSchema, ProjectionType, ProjectionValue as V, ViewStatement,
};
use std::time::Instant;

const CONTROL: &str = include_str!("../data/history/control.sql");
const INVALID: &str = include_str!("../data/history/invalid.sql");
const READ: &str = "SELECT label, level, detail FROM destination ORDER BY label LIMIT 20;";

#[test]
fn populate_backfill_and_evolve_local() {
    let fixture = Local(directory());
    contract(|name, profile| fixture.open(name, profile));
}

#[test]
#[ignore = "requires a disposable S3/MinIO prefix with listing for cleanup"]
fn populate_backfill_and_evolve_s3() {
    let fixture = Fixture {
        directory: directory(),
        s3: super::super::contract_config(),
    };
    contract(|name, profile| fixture.open(name, profile));
}

fn execute(runtime: &EmbeddedTelemetryRuntime, sql: &str) -> ViewStatement {
    runtime
        .execute_materialized_view_sql("demo", sql)
        .unwrap_or_else(|e| panic!("{sql} failed: {e}"))
}

fn observation(rows: &ProjectionResult, actual: &mut String) {
    for row in &rows.rows {
        let fields = row
            .iter()
            .map(|value| match value {
                V::String(text) => serde_json::json!(text),
                V::Int32(level) => serde_json::json!(*level),
                V::Null => serde_json::Value::Null,
                _ => panic!("unexpected cell {value:?}"),
            })
            .collect::<Vec<_>>();
        actual.push_str(&serde_json::to_string(&fields).expect("encode"));
        actual.push('\n');
    }
}

type Counters = (ObjectStoreStats, ObjectStoreStats);

fn report(label: &str, before: Counters, after: Counters, start: Instant) {
    publication(label, before.1, after.1, start);
    let source = |field: fn(ObjectStoreStats) -> u64| {
        (field(after.0) - field(before.0)) - (field(after.1) - field(before.1))
    };
    eprintln!(
        "{label} source_GET={} range={} HEAD={} bytes={} PUT={} put_bytes={} CAS={}",
        source(|x| x.get_requests),
        source(|x| x.range_requests),
        source(|x| x.head_requests),
        source(|x| x.get_bytes + x.range_bytes),
        source(|x| x.put_requests),
        source(|x| x.put_bytes),
        source(|x| x.compare_and_swaps)
    );
}

fn control(writer: &EmbeddedTelemetryRuntime, sql: &str, actual: &mut String) {
    if sql.starts_with("CREATE DATABASE")
        || sql.starts_with("USE ")
        || sql.starts_with("CREATE TABLE logs")
    {
        return;
    }
    if sql.starts_with("CREATE TABLE destination") {
        writer
            .create_projection(
                "demo",
                &ProjectionSchema {
                    name: "destination".into(),
                    columns: vec![ProjectionColumn {
                        name: "label".into(),
                        kind: ProjectionType::String,
                        nullable: false,
                    }],
                },
            )
            .expect("create");
        return;
    }
    let before = stats(writer);
    let start = Instant::now();
    let outcome = execute(writer, sql);
    let label = match &outcome {
        ViewStatement::Created(true) if sql.contains("POPULATE") => "history POPULATE",
        ViewStatement::Created(true) => "history CREATE TO",
        ViewStatement::Rows(_) => "history SELECT",
        ViewStatement::Inserted(_) => "history INSERT",
        ViewStatement::Detached(true) => "history DETACH",
        ViewStatement::Attached(true) => "history ATTACH",
        ViewStatement::Backfilled(_) => "history INSERT SELECT",
        ViewStatement::Altered if sql.contains("MODIFY QUERY") => "history MODIFY QUERY",
        ViewStatement::Altered => "history ADD COLUMN",
        other => panic!("{sql}: {other:?}"),
    };
    report(label, before, stats(writer), start);
    // Keep verification reads outside the operation's I/O and latency sample.
    match outcome {
        ViewStatement::Created(true) if sql.contains("POPULATE") => {
            assert_eq!(
                writer
                    .open_projection("demo", "collected")
                    .expect("created")
                    .version()
                    .rows,
                2
            );
        }
        ViewStatement::Rows(rows) => observation(&rows, actual),
        ViewStatement::Inserted(ack) => assert_eq!(ack.partitions.len(), 1),
        ViewStatement::Detached(true) => {
            assert!(writer.open_projection("demo", "copied").is_err());
            assert_eq!(
                execute(writer, "SHOW TABLES"),
                ViewStatement::Tables(vec!["collected".into()])
            );
        }
        ViewStatement::Attached(true) => {
            assert_eq!(
                writer
                    .open_projection("demo", "copied")
                    .expect("resume")
                    .schema()
                    .columns
                    .len(),
                1
            );
        }
        ViewStatement::Backfilled(version) => assert_eq!(
            version.rows,
            if sql.contains("source_name") { 3 } else { 6 }
        ),
        _ => {}
    }
}

fn typed() -> ProjectionQuery {
    ProjectionQuery {
        order_by: vec![ProjectionOrder {
            column: "label".into(),
            descending: false,
            nulls_first: false,
        }],
        limit: 20,
        ..Default::default()
    }
}

fn contract(open: impl Fn(&str, EmbeddedMemoryProfile) -> EmbeddedTelemetryRuntime) {
    let mut statements = CONTROL.lines().peekable();
    let writer = open("source", EmbeddedMemoryProfile::Writer);
    let mut actual = String::new();
    while let Some(sql) = statements.next_if(|sql| !sql.contains("'late'")) {
        control(&writer, sql, &mut actual);
    }
    let before = stats(&writer).1;
    for invalid in INVALID.lines() {
        let error = writer
            .execute_materialized_view_sql("demo", invalid)
            .expect_err("incompatible DDL");
        assert!(
            error
                .to_string()
                .contains(if invalid.starts_with("CREATE") {
                    "POPULATE"
                } else {
                    "column"
                }),
            "{error}"
        );
    }
    let after = stats(&writer).1;
    assert_eq!(
        (before.put_requests, before.compare_and_swaps),
        (after.put_requests, after.compare_and_swaps)
    );
    writer.drain().expect("seal");
    drop(writer);
    let writer = open("source", EmbeddedMemoryProfile::Writer);
    for (profile, n) in [
        (EmbeddedMemoryProfile::Reader, 6),
        (EmbeddedMemoryProfile::Writer, 7),
    ] {
        let reader = open(&format!("empty-{profile:?}"), profile);
        assert!(reader.is_read_only());
        let before = stats(&reader);
        let start = Instant::now();
        let views = reader.materialized_views("demo").expect("catalog");
        let catalog = stats(&reader);
        record(
            &format!("{profile:?} history catalog"),
            before,
            catalog,
            start,
        );
        assert_eq!(views.len(), 2);
        assert!(
            views
                .iter()
                .all(|v| v.next_offsets.iter().sum::<u64>() == n + 1 && v.last_error.is_none())
        );
        assert_eq!(views[0].activation_offsets.iter().sum::<u64>(), 2);
        assert_eq!(views[1].activation_offsets.iter().sum::<u64>(), 4);
        assert_eq!(views[0].target.rows, n + 1);
        assert_eq!(views[1].target.rows, n);
        for sql in [
            "DETACH TABLE copied",
            "ALTER TABLE destination ADD COLUMN id UInt64",
            "INSERT INTO destination (label) SELECT message FROM logs",
        ] {
            assert!(reader.execute_materialized_view_sql("demo", sql).is_err());
        }
        let start = Instant::now();
        let pin = reader
            .open_projection("demo", "destination")
            .expect("target");
        let opened = stats(&reader);
        record(
            &format!("{profile:?} history discovery"),
            catalog,
            opened,
            start,
        );
        let start = Instant::now();
        let cold = pin.select_sql(READ).expect("cold");
        let read = stats(&reader);
        record(&format!("{profile:?} history cold"), opened, read, start);
        output(&cold);
        assert_eq!(cold.rows.len() as u64, n);
        assert_eq!(
            cold.columns
                .iter()
                .map(|c| (c.kind, c.nullable))
                .collect::<Vec<_>>(),
            [
                (ProjectionType::String, false),
                (ProjectionType::Int32, false),
                (ProjectionType::String, true)
            ]
        );
        assert!(read.1.range_requests > opened.1.range_requests);
        let start = Instant::now();
        let warm = pin.select(&typed()).expect("warm");
        let after = stats(&reader);
        record(&format!("{profile:?} history warm"), read, after, start);
        assert_eq!(warm, cold);
        assert_eq!(after.1.range_requests, read.1.range_requests);

        let sql = statements.next().expect("concurrent INSERT");
        let start = Instant::now();
        let before = stats(&writer);
        std::thread::scope(|scope| {
            let insert = scope.spawn(|| execute(&writer, sql));
            assert_eq!(pin.select_sql(READ).expect("concurrent read"), cold);
            let ViewStatement::Inserted(ack) = insert.join().expect("writer") else {
                panic!("insert")
            };
            assert_eq!(ack.partitions.len(), 1);
            eprintln!(
                "{profile:?} history writer progress {:?}",
                ack.partitions[0]
            );
        });
        report(
            &format!("{profile:?} history concurrent"),
            before,
            stats(&writer),
            start,
        );
        assert_eq!(writer.retry_materialized_views().expect("complete"), 0);
        let start = Instant::now();
        assert_eq!(pin.select_sql(READ).expect("still pinned"), cold);
        assert_eq!(statements.next(), Some(READ));
        let latest = reader.query_projection_sql("demo", READ).expect("current");
        record(
            &format!("{profile:?} history concurrent and latest"),
            after,
            stats(&reader),
            start,
        );
        assert_eq!(latest.version.rows, n + 1);
        assert_eq!(latest.version.generation, cold.version.generation + 1);
        observation(&latest, &mut actual);
    }
    assert!(statements.next().is_none());
    assert_eq!(actual, include_str!("../data/history/expected.jsonl"));
    writer.drain().expect("commit");
    drop(writer);
    let reader = open("replacement", EmbeddedMemoryProfile::Reader);
    let before = stats(&reader);
    let start = Instant::now();
    let result = reader
        .query_projection_sql("demo", READ)
        .expect("persisted");
    assert_eq!(result.rows.len(), 8);
    assert_eq!(
        reader
            .open_projection("demo", "copied")
            .expect("view")
            .schema()
            .columns,
        result.columns[..2]
    );
    assert_eq!(
        reader
            .open_projection("demo", "collected")
            .expect("owned")
            .version()
            .rows,
        9
    );
    record("history replacement disk", before, stats(&reader), start);
}
