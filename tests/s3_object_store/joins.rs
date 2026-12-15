//! Exact explicit insert blocks shared with the stock ClickHouse control.

use super::measure::*;
use super::*;
use shard_telemetry::{
    ProjectionColumn, ProjectionOrder, ProjectionQuery, ProjectionResult, ProjectionSchema,
    ProjectionType as T, ProjectionValue as V, ViewStatement,
};
use std::time::Instant;

const CONTROL: &str = include_str!("../data/joins/control.sql");
const READ: &str = "SELECT tag FROM copies ORDER BY tag LIMIT 20;";

#[test]
fn joined_chain_local() {
    let fixture = Local(directory());
    contract(|name, profile| fixture.open(name, profile));
}

#[test]
#[ignore = "requires a disposable S3/MinIO prefix with listing for cleanup"]
fn joined_chain_s3() {
    let fixture = Fixture {
        directory: directory(),
        s3: super::super::contract_config(),
    };
    contract(|name, profile| fixture.open(name, profile));
}

fn execute(writer: &EmbeddedTelemetryRuntime, sql: &str) -> ViewStatement {
    writer
        .execute_materialized_view_sql("demo", sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
}

fn observe(result: &ProjectionResult, actual: &mut String) {
    for row in &result.rows {
        let [V::String(tag)] = row.as_slice() else {
            panic!("{row:?}")
        };
        actual.push_str(&serde_json::to_string(&[tag]).expect("row"));
        actual.push('\n');
    }
}

fn contract(open: impl Fn(&str, EmbeddedMemoryProfile) -> EmbeddedTelemetryRuntime) {
    let writer = open("source", EmbeddedMemoryProfile::Writer);
    let mut actual = String::new();
    let mut statements = CONTROL.lines().peekable();
    let mut counts = Vec::new();
    while let Some(sql) = statements.next_if(|sql| !sql.contains("'live'")) {
        if sql.starts_with("CREATE TABLE logs") {
            continue;
        }
        if sql.starts_with("CREATE TABLE") {
            let (name, text) = if sql.contains("dimensions") {
                ("dimensions", "label")
            } else {
                ("enriched", "tag")
            };
            writer
                .create_projection(
                    "demo",
                    &ProjectionSchema {
                        name: name.into(),
                        columns: vec![
                            ProjectionColumn {
                                name: "id".into(),
                                kind: T::UInt32,
                                nullable: false,
                            },
                            ProjectionColumn {
                                name: text.into(),
                                kind: T::String,
                                nullable: false,
                            },
                        ],
                    },
                )
                .expect("target");
            continue;
        }
        let before = stats(&writer);
        let start = Instant::now();
        let outcome = execute(&writer, sql);
        if let ViewStatement::Rows(result) = outcome {
            record("joined chain SELECT", before, stats(&writer), start);
            counts.push(result.rows.len());
            observe(&result, &mut actual);
        } else {
            let label = match outcome {
                ViewStatement::Created(true) => "joined chain CREATE",
                ViewStatement::Appended(_) => "joined chain dimension",
                ViewStatement::Inserted(ack) => {
                    assert_eq!(ack.partitions.len(), 1);
                    eprintln!("joined chain source progress {:?}", ack.partitions[0]);
                    "joined chain INSERT"
                }
                other => panic!("{other:?}"),
            };
            report(label, before, stats(&writer), start);
        }
    }
    assert_eq!(counts, [2, 2, 7, 7]);
    writer.drain().expect("seal");
    drop(writer);
    let writer = open("source", EmbeddedMemoryProfile::Writer);
    for (profile, n, added) in [
        (EmbeddedMemoryProfile::Reader, 7, 1),
        (EmbeddedMemoryProfile::Writer, 8, 2),
    ] {
        let reader = open(&format!("empty-{profile:?}"), profile);
        assert!(reader.is_read_only());
        let before = stats(&reader);
        let start = Instant::now();
        let views = reader.materialized_views("demo").expect("catalog");
        let pin = reader.open_projection("demo", "copies").expect("selected");
        let opened = stats(&reader);
        record(
            &format!("{profile:?} joined chain discovery"),
            before,
            opened,
            start,
        );
        assert_eq!(views.len(), 2);
        assert!(
            views
                .iter()
                .all(|v| v.last_error.is_none() && v.target.rows == n)
        );
        assert_eq!(views[0].next_offsets, [pin.version().generation]);
        let start = Instant::now();
        let cold = pin.select_sql(READ).expect("cold");
        let read = stats(&reader);
        record(
            &format!("{profile:?} joined chain cold"),
            opened,
            read,
            start,
        );
        output(&cold);
        assert_eq!(cold.version.rows, n);
        assert!(read.1.range_requests > opened.1.range_requests);
        let query = ProjectionQuery {
            order_by: vec![ProjectionOrder {
                column: "tag".into(),
                descending: false,
                nulls_first: false,
            }],
            limit: 20,
            ..Default::default()
        };
        let start = Instant::now();
        let warm = pin.select(&query).expect("warm");
        let after = stats(&reader);
        record(
            &format!("{profile:?} joined chain warm"),
            read,
            after,
            start,
        );
        assert_eq!(warm, cold);
        assert_eq!(read.1.range_requests, after.1.range_requests);
        let insert = statements.next().expect("live insert");
        let before = stats(&writer);
        let start = Instant::now();
        std::thread::scope(|scope| {
            let append = scope.spawn(|| execute(&writer, insert));
            assert_eq!(pin.select_sql(READ).expect("concurrent"), cold);
            let ViewStatement::Inserted(ack) = append.join().expect("writer") else {
                panic!("insert")
            };
            assert_eq!(ack.partitions.len(), 1);
            eprintln!(
                "{profile:?} joined chain writer progress {:?}",
                ack.partitions[0]
            );
        });
        report(
            &format!("{profile:?} joined chain concurrent"),
            before,
            stats(&writer),
            start,
        );
        let start = Instant::now();
        assert_eq!(pin.select_sql(READ).expect("old"), cold);
        assert_eq!(statements.next(), Some(READ));
        let current = reader.query_projection_sql("demo", READ).expect("latest");
        record(
            &format!("{profile:?} joined chain latest"),
            after,
            stats(&reader),
            start,
        );
        assert_eq!(current.version.rows, n + added);
        assert_eq!(current.version.generation, cold.version.generation + 1);
        observe(&current, &mut actual);
        assert_eq!(writer.retry_materialized_views().expect("current"), 0);
    }
    assert!(statements.next().is_none());
    assert_eq!(actual, include_str!("../data/joins/expected.jsonl"));
    writer.drain().expect("finish");
    drop(writer);
    let reader = open("replacement", EmbeddedMemoryProfile::Reader);
    let before = stats(&reader);
    let start = Instant::now();
    let result = reader.query_projection_sql("demo", READ).expect("reopened");
    record(
        "joined chain replacement disk",
        before,
        stats(&reader),
        start,
    );
    let mut last = String::new();
    observe(&result, &mut last);
    assert_eq!(result.rows.len(), 10);
    assert!(actual.ends_with(&last));
}
