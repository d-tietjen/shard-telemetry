//! Shared pinned ClickHouse control plus native generation, request and progress checks.

use super::measure::*;
use super::*;
use shard_telemetry::{
    ProjectionAggregate, ProjectionOrder, ProjectionResult, ProjectionType, ProjectionValue as V,
    ViewColumn, ViewStatement,
};
use std::time::Instant;

const CONTROL: &str = include_str!("../data/summing/control.sql");
const SELECT: &str = "SELECT tenant, hour, sum(records) AS records FROM hourly_logs GROUP BY tenant, hour ORDER BY tenant, hour;";
const HOUR: i64 = 1_735_689_600_000_000_000;

#[test]
fn summing_local_reopen() {
    let fixture = Local(directory());
    contract(|name, profile| fixture.open(name, profile));
}

#[test]
#[ignore = "requires a disposable S3/MinIO prefix with listing for cleanup"]
fn summing_s3_reopen() {
    let fixture = Fixture {
        directory: directory(),
        s3: super::super::contract_config(),
    };
    contract(|name, profile| fixture.open(name, profile));
}

fn execute(store: &EmbeddedTelemetryRuntime, sql: &str) -> ViewStatement {
    store
        .execute_materialized_view_sql("demo", sql)
        .unwrap_or_else(|e| panic!("{sql} failed: {e}"))
}

fn typed() -> ProjectionAggregate {
    ProjectionAggregate {
        columns: vec![
            ViewColumn::key("tenant"),
            ViewColumn::key("hour"),
            ViewColumn::sum("records", "records"),
        ],
        order_by: ["tenant", "hour"]
            .map(|name| ProjectionOrder {
                column: name.into(),
                descending: false,
                nulls_first: false,
            })
            .to_vec(),
        ..Default::default()
    }
}

fn expected(total: u64) -> Vec<Vec<V>> {
    vec![vec![
        V::String("demo".into()),
        V::Int64(HOUR),
        V::UInt64(total),
    ]]
}

fn observation(rows: &ProjectionResult) -> String {
    assert_eq!(rows.rows.len(), 1);
    let fields = &rows.rows[0];
    assert_eq!(&fields[..2], &[V::String("demo".into()), V::Int64(HOUR)]);
    // UTC DateTime on the stock wire versus native signed nanoseconds.
    let mut json = vec![String::from("demo"), String::from("2025-01-01 00:00:00")];
    for value in &fields[2..] {
        json.push(match value {
            V::UInt64(n) => n.to_string(),
            V::Int64(n) => n.to_string(),
            _ => panic!("expected an integer measure"),
        });
    }
    serde_json::to_string(&json).expect("encode") + "\n"
}

fn step(writer: &EmbeddedTelemetryRuntime, sql: &str, actual: &mut String) {
    let before = stats(writer).1;
    let start = Instant::now();
    let label = match execute(writer, sql) {
        ViewStatement::Created(true) => "summing DDL",
        ViewStatement::Inserted(ack) => {
            assert_eq!(ack.partitions.len(), 1);
            eprintln!("summing source progress {:?}", ack.partitions[0]);
            "summing block"
        }
        ViewStatement::Optimized(selected) => {
            assert_eq!(selected.rows, 1);
            "summing FINAL"
        }
        ViewStatement::Rows(result) => {
            actual.push_str(&observation(&result));
            "summing SELECT"
        }
        _ => panic!("unexpected outcome for {sql}"),
    };
    publication(label, before, stats(writer).1, start);
}

fn contract(open: impl Fn(&str, EmbeddedMemoryProfile) -> EmbeddedTelemetryRuntime) {
    let mut statements = CONTROL
        .lines()
        .filter(|line| !line.starts_with("SET ") && !line.starts_with("CREATE TABLE "))
        .peekable();
    let mut actual = String::new();
    let writer = open("source", EmbeddedMemoryProfile::Writer);
    let mut inserts = 0;
    for sql in statements.by_ref() {
        if sql.starts_with("INSERT") {
            inserts += 1
        }
        step(&writer, sql, &mut actual);
        if inserts == 2 {
            break;
        }
    }
    let pin = writer
        .open_projection("demo", "hourly_logs")
        .expect("two parts");
    assert_eq!(pin.version().rows, 2);
    assert_eq!(pin.aggregate(&typed()).expect("100").rows, expected(100));
    while let Some(sql) = statements.next_if(|sql| !sql.starts_with("INSERT")) {
        step(&writer, sql, &mut actual);
    }
    assert_eq!(pin.select_sql(SELECT).expect("pinned").rows, expected(100));
    drop(pin);
    writer.drain().expect("seal");
    drop(writer);
    let writer = open("source", EmbeddedMemoryProfile::Writer);
    let ViewStatement::Definition(ddl) = execute(&writer, "SHOW CREATE VIEW hourly_logs") else {
        panic!("SHOW")
    };
    assert_eq!(
        ddl + ";",
        CONTROL
            .lines()
            .find(|s| s.starts_with("CREATE MATERIALIZED VIEW hourly_logs"))
            .expect("hourly DDL")
    );

    for (profile, total) in [
        (EmbeddedMemoryProfile::Reader, 100),
        (EmbeddedMemoryProfile::Writer, 101),
    ] {
        let reader = open(&format!("empty-{profile:?}"), profile);
        assert!(reader.is_read_only());
        let startup = stats(&reader);
        assert_eq!(startup.1, Default::default());
        let start = Instant::now();
        let views = reader.materialized_views("demo").expect("discovery");
        assert_eq!(views.len(), 2);
        assert!(
            views
                .iter()
                .all(|v| v.next_offsets.iter().sum::<u64>() == total && v.last_error.is_none())
        );
        let before = stats(&reader);
        record(
            &format!("{profile:?} summing catalog"),
            startup,
            before,
            start,
        );
        let start = Instant::now();
        let pin = reader.open_projection("demo", "hourly_logs").expect("pin");
        assert_eq!(pin.version().rows, 1);
        let opened = stats(&reader);
        record(
            &format!("{profile:?} summing discovery"),
            before,
            opened,
            start,
        );
        assert!(
            reader
                .optimize_materialized_view("demo", "hourly_logs")
                .is_err()
        );
        let start = Instant::now();
        let cold = pin.select_sql(SELECT).expect("cold");
        let read = stats(&reader);
        record(&format!("{profile:?} summing cold"), opened, read, start);
        assert!(read.1.range_requests > opened.1.range_requests);
        output(&cold);
        assert_eq!(cold.rows, expected(total));
        assert_eq!(
            cold.columns
                .iter()
                .map(|c| (c.kind, c.nullable))
                .collect::<Vec<_>>(),
            [
                (ProjectionType::String, false),
                (ProjectionType::Int64, false),
                (ProjectionType::UInt64, false)
            ]
        );
        let start = Instant::now();
        let warm = pin.aggregate(&typed()).expect("warm");
        let after = stats(&reader);
        record(&format!("{profile:?} summing warm"), read, after, start);
        assert_eq!(warm, cold);
        assert_eq!(after.1.range_requests, read.1.range_requests);

        let sql = statements.next().expect("late or duplicate insert");
        assert!(sql.starts_with("INSERT"));
        let start = Instant::now();
        let old = stats(&writer).1;
        std::thread::scope(|scope| {
            let advancing = scope.spawn(|| execute(&writer, sql));
            assert_eq!(pin.select_sql(SELECT).expect("during insert"), cold);
            let ViewStatement::Inserted(ack) = advancing.join().expect("writer") else {
                panic!("insert")
            };
            assert_eq!(ack.partitions.len(), 1);
            eprintln!(
                "{profile:?} summing writer progress {:?}",
                ack.partitions[0]
            );
        });
        publication(
            &format!("{profile:?} summing simultaneous insert"),
            old,
            stats(&writer).1,
            start,
        );
        assert_eq!(writer.retry_materialized_views().expect("no gaps"), 0);
        while let Some(sql) = statements.next_if(|sql| !sql.starts_with("INSERT")) {
            step(&writer, sql, &mut actual);
        }
        assert_eq!(pin.aggregate(&typed()).expect("old total"), cold);
        let latest = reader.query_projection_sql("demo", SELECT).expect("latest");
        assert_eq!(latest.rows, expected(total + 1));
        assert_eq!(latest.version.rows, 1);
        assert_eq!(latest.version.generation, cold.version.generation + 2);
        record(
            &format!("{profile:?} pinned and latest"),
            after,
            stats(&reader),
            start,
        );
    }
    assert!(statements.next().is_none());
    assert_eq!(actual, include_str!("../data/summing/expected.jsonl"));
    writer.drain().expect("flush");
    drop(writer);
    let replacement = open("empty-replacement", EmbeddedMemoryProfile::Reader);
    let start = Instant::now();
    let before = stats(&replacement);
    assert_eq!(
        replacement
            .query_projection_sql("demo", SELECT)
            .expect("fresh disk")
            .rows,
        expected(102)
    );
    record(
        "summing post-restart replacement",
        before,
        stats(&replacement),
        start,
    );
}
