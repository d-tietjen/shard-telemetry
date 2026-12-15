//! Exercise the same DDL, block boundaries and final scalar queries as the
//! stock ClickHouse control. No assertions depend on the state encoding.

use super::measure::*;
use super::*;
use shard_telemetry::{
    ProjectionAggregate, ProjectionFunction as F, ProjectionOrder, ProjectionResult,
    ProjectionType as T, ProjectionValue as V, ViewColumn, ViewStatement,
};
use std::time::Instant;

const CONTROL: &str = include_str!("../data/aggregating/control.sql");
const GROUPED: &str = "SELECT tenant, countMerge(records) AS n, countMerge(reports) AS k, sumMerge(total) AS s, minMerge(low) AS lo, maxMerge(high) AS hi, avgMerge(mean) AS a FROM weights GROUP BY tenant ORDER BY tenant;";
const GLOBAL: &str = "SELECT countMerge(records) AS n, sumMerge(total) AS s, minMerge(low) AS lo, maxMerge(high) AS hi, avgMerge(mean) AS a FROM overall;";

#[test]
fn aggregating_local_reopen() {
    let fixture = Local(directory());
    contract(|name, profile| fixture.open(name, profile));
}

#[test]
#[ignore = "requires a disposable S3/MinIO prefix with listing for cleanup"]
fn aggregating_s3_reopen() {
    let fixture = Fixture {
        directory: directory(),
        s3: super::super::contract_config(),
    };
    contract(|name, profile| fixture.open(name, profile));
}

fn typed(grouped: bool) -> ProjectionAggregate {
    let mut query = ProjectionAggregate::default();
    if grouped {
        query.columns.push(ViewColumn::key("tenant"));
        query.order_by.push(ProjectionOrder {
            column: "tenant".into(),
            descending: false,
            nulls_first: false,
        });
    }
    query
        .columns
        .push(ViewColumn::merge(F::Count, "records", "n"));
    if grouped {
        query
            .columns
            .push(ViewColumn::merge(F::Count, "reports", "k"));
    }
    query.columns.extend([
        ViewColumn::merge(F::Sum, "total", "s"),
        ViewColumn::merge(F::Min, "low", "lo"),
        ViewColumn::merge(F::Max, "high", "hi"),
        ViewColumn::merge(F::Avg, "mean", "a"),
    ]);
    query
}

fn check(result: &ProjectionResult, count: u64, grouped: bool) {
    let sum = match count {
        4 => 19,
        5 => 26,
        6 => 27,
        _ => panic!("unexpected block boundary"),
    };
    let mean = V::Float64(sum as f64 / count as f64);
    let schema: Vec<_> = result
        .columns
        .iter()
        .map(|c| (c.name.as_str(), c.kind, c.nullable))
        .collect();
    if grouped {
        assert_eq!(
            schema,
            [
                ("tenant", T::String, false),
                ("n", T::UInt64, false),
                ("k", T::UInt64, false),
                ("s", T::Int64, true),
                ("lo", T::Int32, true),
                ("hi", T::Int32, true),
                ("a", T::Float64, true),
            ]
        );
        assert_eq!(
            result.rows,
            [vec![
                V::String("demo".into()),
                V::UInt64(count),
                V::UInt64(count),
                V::Int64(sum),
                V::Int32(1),
                V::Int32(12),
                mean
            ]]
        );
    } else {
        assert_eq!(
            schema,
            [
                ("n", T::UInt64, false),
                ("s", T::Int64, false),
                ("lo", T::Int64, false),
                ("hi", T::Int64, false),
                ("a", T::Float64, false),
            ]
        );
        assert_eq!(
            result.rows,
            [vec![
                V::UInt64(count),
                V::Int64(sum),
                V::Int64(1),
                V::Int64(12),
                mean
            ]]
        );
    }
}

fn execute(store: &EmbeddedTelemetryRuntime, sql: &str) -> ViewStatement {
    store
        .execute_materialized_view_sql("demo", sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
}

fn observe(result: &ProjectionResult, actual: &mut String) {
    for row in &result.rows {
        let fields = row
            .iter()
            .map(|v| match v {
                V::Null => serde_json::Value::Null,
                V::String(s) => serde_json::json!(s),
                V::Int32(n) => serde_json::json!(n),
                V::Int64(n) => serde_json::json!(n.to_string()),
                V::UInt64(n) => serde_json::json!(n.to_string()),
                // The stock JSON control represents NaN as null. Assert the
                // distinction separately through the typed result below.
                V::Float64(n) => serde_json::json!(n),
                _ => panic!("unexpected aggregate result {v:?}"),
            })
            .collect::<Vec<_>>();
        actual.push_str(&serde_json::to_string(&fields).expect("JSON row"));
        actual.push('\n');
    }
}

fn step(writer: &EmbeddedTelemetryRuntime, sql: &str, actual: &mut String) {
    let before = stats(writer).1;
    let start = Instant::now();
    let label = match execute(writer, sql) {
        ViewStatement::Created(true) => "aggregating DDL",
        ViewStatement::Inserted(ack) => {
            assert_eq!(ack.partitions.len(), 1);
            eprintln!("aggregating source progress {:?}", ack.partitions[0]);
            "aggregating block"
        }
        ViewStatement::Optimized(version) => {
            assert_eq!(version.rows, 1);
            "aggregating FINAL"
        }
        ViewStatement::Rows(result) => {
            if result.version.rows == 0 && sql == GLOBAL {
                assert!(matches!(result.rows[0][4], V::Float64(n) if n.is_nan()));
            }
            if sql.contains("absent") || (result.version.rows == 0 && sql == GROUPED) {
                assert!(result.rows.is_empty());
            }
            observe(&result, actual);
            "aggregating SELECT"
        }
        _ => panic!("unexpected result for {sql}"),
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
        step(&writer, sql, &mut actual);
        inserts += usize::from(sql.starts_with("INSERT"));
        if inserts == 2 {
            break;
        }
    }
    let before = writer
        .query_projection_sql("demo", GROUPED)
        .expect("two blocks");
    check(&before, 4, true);
    assert_eq!(before.version.rows, 2);
    writer.drain().expect("seal");
    drop(writer);

    let writer = open("source", EmbeddedMemoryProfile::Writer);
    for (name, grouped) in [("weights", true), ("overall", false)] {
        let ViewStatement::Definition(ddl) = execute(&writer, &format!("SHOW CREATE VIEW {name}"))
        else {
            panic!("SHOW")
        };
        assert!(CONTROL.lines().any(|s| s.strip_suffix(';') == Some(&ddl)));
        let pin = writer.open_projection("demo", name).expect("after restart");
        let result = pin.aggregate(&typed(grouped)).expect("typed");
        check(&result, 4, grouped);
        if grouped {
            assert_eq!(before, result);
        }
    }
    let pin = writer
        .open_projection("demo", "weights")
        .expect("two parts");
    while let Some(sql) = statements.next_if(|sql| !sql.starts_with("INSERT")) {
        step(&writer, sql, &mut actual);
    }
    assert_eq!(pin.select_sql(GROUPED).expect("pinned two parts"), before);
    drop(pin);

    for (profile, count) in [
        (EmbeddedMemoryProfile::Reader, 4),
        (EmbeddedMemoryProfile::Writer, 5),
    ] {
        let reader = open(&format!("empty-{profile:?}"), profile);
        assert!(reader.is_read_only());
        let startup = stats(&reader);
        assert_eq!(startup.1, Default::default());
        let start = Instant::now();
        let views = reader.materialized_views("demo").expect("catalog");
        assert_eq!(views.len(), 2);
        assert!(
            views
                .iter()
                .all(|v| v.next_offsets.iter().sum::<u64>() == count && v.last_error.is_none())
        );
        let discovered = stats(&reader);
        record(
            &format!("{profile:?} aggregating catalog"),
            startup,
            discovered,
            start,
        );
        let start = Instant::now();
        let pin = reader.open_projection("demo", "weights").expect("snapshot");
        assert_eq!(pin.version().rows, 1);
        let opened = stats(&reader);
        record(
            &format!("{profile:?} aggregating discovery"),
            discovered,
            opened,
            start,
        );
        assert!(
            reader
                .optimize_materialized_view("demo", "weights")
                .is_err()
        );
        let start = Instant::now();
        let cold = pin.select_sql(GROUPED).expect("SQL");
        let read = stats(&reader);
        record(
            &format!("{profile:?} aggregating cold"),
            opened,
            read,
            start,
        );
        assert!(read.1.range_requests > opened.1.range_requests);
        output(&cold);
        check(&cold, count, true);
        let start = Instant::now();
        let warm = pin.aggregate(&typed(true)).expect("native");
        let after = stats(&reader);
        record(&format!("{profile:?} aggregating warm"), read, after, start);
        assert_eq!(cold, warm);
        assert_eq!(after.1.range_requests, read.1.range_requests);

        let sql = statements.next().expect("another block");
        assert!(sql.starts_with("INSERT"));
        let old = stats(&writer).1;
        let start = Instant::now();
        std::thread::scope(|scope| {
            let advancing = scope.spawn(|| execute(&writer, sql));
            assert_eq!(pin.aggregate(&typed(true)).expect("during insert"), cold);
            let ViewStatement::Inserted(ack) = advancing.join().expect("writer") else {
                panic!("insert")
            };
            assert_eq!(ack.partitions.len(), 1);
            assert_eq!(ack.partitions[0].first_offset, count);
            eprintln!(
                "{profile:?} aggregating writer progress {:?}",
                ack.partitions[0]
            );
        });
        publication(
            &format!("{profile:?} aggregating insert"),
            old,
            stats(&writer).1,
            start,
        );
        assert_eq!(writer.retry_materialized_views().expect("caught up"), 0);
        while let Some(sql) = statements.next_if(|sql| !sql.starts_with("INSERT")) {
            step(&writer, sql, &mut actual);
        }
        let start = Instant::now();
        assert_eq!(pin.select_sql(GROUPED).expect("old generation"), cold);
        let latest = reader
            .query_projection_sql("demo", GROUPED)
            .expect("latest");
        check(&latest, count + 1, true);
        assert_eq!(latest.version.rows, 1);
        assert_eq!(latest.version.generation, cold.version.generation + 2);
        check(
            &reader.query_projection_sql("demo", GLOBAL).expect("global"),
            count + 1,
            false,
        );
        record(
            &format!("{profile:?} aggregating pinned and latest"),
            after,
            stats(&reader),
            start,
        );
    }
    assert!(statements.next().is_none());
    assert_eq!(actual, include_str!("../data/aggregating/expected.jsonl"));
    writer.drain().expect("flush");
    drop(writer);
    let reader = open("replacement", EmbeddedMemoryProfile::Reader);
    let before = stats(&reader);
    let start = Instant::now();
    check(
        &reader
            .query_projection_sql("demo", GROUPED)
            .expect("fresh disk"),
        6,
        true,
    );
    check(
        &reader.query_projection_sql("demo", GLOBAL).expect("global"),
        6,
        false,
    );
    record(
        "aggregating post-restart replacement",
        before,
        stats(&reader),
        start,
    );
}
