//! Public incremental DDL and identical explicit inserts on local storage,
//! the disposable S3-compatible test bucket and the pinned stock SQL oracle.

use super::measure::*;
use super::*;
use shard_telemetry::{
    ProjectionColumn, ProjectionOrder, ProjectionQuery, ProjectionSchema, ProjectionType,
    ProjectionValue as V, ViewStatement,
};
use std::time::Instant;

const CONTROL: &str = include_str!("../data/materialized/control.sql");
const SELECT: &str = "SELECT body, weight FROM owned ORDER BY weight DESC, body ASC LIMIT 10";

#[test]
fn materialized_local_reader() {
    let fixture = Local(directory());
    contract(|name, profile| fixture.open(name, profile));
}

#[test]
#[ignore = "requires a disposable S3/MinIO prefix with listing for cleanup"]
fn materialized_s3_reader() {
    let fixture = Fixture {
        directory: directory(),
        s3: super::super::contract_config(),
    };
    contract(|name, profile| fixture.open(name, profile));
}

fn execute(store: &EmbeddedTelemetryRuntime, sql: &str) -> ViewStatement {
    store
        .execute_materialized_view_sql("demo", sql)
        .unwrap_or_else(|error| panic!("{sql} failed: {error}"))
}

fn destination() -> ProjectionSchema {
    ProjectionSchema {
        name: "destination".into(),
        columns: [
            ("level", ProjectionType::Int32, false),
            ("label", ProjectionType::String, false),
            ("missing", ProjectionType::UInt32, false),
            ("detail", ProjectionType::String, true),
        ]
        .map(|(name, kind, nullable)| ProjectionColumn {
            name: name.into(),
            kind,
            nullable,
        })
        .to_vec(),
    }
}

fn contract(open: impl Fn(&str, EmbeddedMemoryProfile) -> EmbeddedTelemetryRuntime) {
    let writer = open("source", EmbeddedMemoryProfile::Writer);
    let mut actual = String::new();
    let mut inserted = 0;
    let mut pinned = None;
    let before = stats(&writer).1;
    let start = Instant::now();
    for sql in CONTROL.lines() {
        if sql.starts_with("CREATE TABLE logs") {
            continue;
        }
        if sql.starts_with("CREATE TABLE destination") {
            writer
                .create_projection("demo", &destination())
                .expect("create target");
            continue;
        }
        match execute(&writer, sql) {
            ViewStatement::Created(changed) => {
                assert_eq!(changed, !sql.contains("IF NOT EXISTS"));
                if sql.contains("VIEW owned") {
                    assert_eq!(
                        execute(&writer, "SHOW TABLES"),
                        ViewStatement::Tables(vec!["owned".into(), "reported".into()])
                    );
                    let ViewStatement::Definition(ddl) =
                        execute(&writer, "SHOW CREATE TABLE owned")
                    else {
                        panic!("DDL")
                    };
                    assert!(ddl.starts_with("CREATE MATERIALIZED VIEW owned ENGINE = MergeTree"));
                    assert!(writer.execute_materialized_view_sql("demo", &ddl).is_err());
                    let before = writer.materialized_views("demo").expect("views");
                    assert_eq!(
                        before
                            .iter()
                            .map(|view| view.next_offsets.iter().sum::<u64>())
                            .collect::<Vec<_>>(),
                        [1, 1]
                    );
                    assert!(
                        writer
                            .append_log_events("demo", vec![], true)
                            .expect("empty")
                            .partitions
                            .is_empty()
                    );
                    assert_eq!(
                        writer.materialized_views("demo").expect("unchanged"),
                        before
                    );
                }
            }
            ViewStatement::Inserted(ack) => {
                assert_eq!(ack.partitions.len(), 1);
                inserted += 1;
                if inserted == 2 {
                    let statuses = writer.materialized_views("demo").expect("empty selection");
                    assert!(
                        statuses.iter().all(|view| view.target.rows == 0
                            && view.next_offsets.iter().sum::<u64>() == 2)
                    );
                }
                if inserted == 3 {
                    pinned = Some(
                        writer
                            .open_projection("demo", "reported")
                            .expect("pin old alias"),
                    );
                }
            }
            ViewStatement::Rows(result) => {
                for row in &result.rows {
                    let fields = row
                        .iter()
                        .map(|value| match value {
                            V::Int32(value) => serde_json::json!(*value),
                            V::UInt32(value) => serde_json::json!(*value),
                            V::String(value) => serde_json::json!(value),
                            V::Null => serde_json::Value::Null,
                            _ => panic!("unexpected type in control result"),
                        })
                        .collect::<Vec<_>>();
                    actual.push_str(&serde_json::to_string(&fields).expect("row"));
                    actual.push('\n');
                }
            }
            ViewStatement::Dropped(changed) => {
                assert!(changed);
                assert!(writer.open_projection("demo", "reported").is_err());
                assert_eq!(
                    writer
                        .open_projection("demo", "destination")
                        .expect("survives")
                        .schema(),
                    &destination()
                );
                assert_eq!(
                    pinned
                        .take()
                        .expect("old alias")
                        .select_sql("SELECT * FROM reported LIMIT 3")
                        .expect("old")
                        .rows,
                    vec![
                        vec![V::String("alpha".into()), V::Int32(5)],
                        vec![V::String("bravo".into()), V::Int32(4)]
                    ]
                );
            }
            _ => panic!("unexpected result"),
        }
    }
    publication(
        "control DDL, inserts and SELECTs",
        before,
        stats(&writer).1,
        start,
    );
    assert_eq!(actual, include_str!("../data/materialized/expected.jsonl"));
    assert_eq!(inserted, 4);
    assert!(
        writer
            .materialized_views("other")
            .expect("other tenant")
            .is_empty()
    );
    assert!(writer.open_projection("other", "owned").is_err());
    writer.execute_materialized_view_sql("other","INSERT INTO logs (timestamp,message,severity_number) VALUES (2000000000000000000,'private',99)").expect("isolated source");
    let version = writer
        .open_projection("demo", "owned")
        .expect("owned")
        .version();
    assert_eq!((version.generation, version.rows), (2, 2));
    drop(pinned);
    writer.drain().expect("seal source");
    drop(writer);

    let writer = open("source", EmbeddedMemoryProfile::Writer);
    assert!(!writer.is_read_only());
    let mut expected = vec![
        vec![V::String("late".into()), V::Int32(7)],
        vec![V::String("alpha".into()), V::Int32(5)],
    ];
    for profile in [EmbeddedMemoryProfile::Reader, EmbeddedMemoryProfile::Writer] {
        let reader = open(&format!("empty-{profile:?}"), profile);
        assert!(reader.is_read_only());
        let startup = stats(&reader);
        assert_eq!(startup.1, Default::default());
        let start = Instant::now();
        let views = reader.materialized_views("demo").expect("cold definitions");
        assert_eq!(views.len(), 1);
        assert!(views[0].last_error.is_none());
        let before = stats(&reader);
        record(&format!("{profile:?} view catalog"), startup, before, start);
        let start = Instant::now();
        let snapshot = reader
            .open_projection("demo", "owned")
            .expect("open fresh reader");
        let discovered = stats(&reader);
        record(
            &format!("{profile:?} view discovery"),
            before,
            discovered,
            start,
        );
        assert!(
            reader
                .drop_materialized_view("demo", "owned", false)
                .is_err()
        );
        let start = Instant::now();
        let cold = snapshot.select_sql(SELECT).expect("cold");
        let after = stats(&reader);
        record(
            &format!("{profile:?} cold SELECT"),
            discovered,
            after,
            start,
        );
        output(&cold);
        assert_eq!(cold.rows, expected);
        assert!(after.1.range_requests > discovered.1.range_requests);
        let start = Instant::now();
        let warm = snapshot
            .select(&ProjectionQuery {
                order_by: [("weight", true), ("body", false)]
                    .map(|(name, descending)| ProjectionOrder {
                        column: name.into(),
                        descending,
                        nulls_first: false,
                    })
                    .to_vec(),
                limit: 10,
                ..Default::default()
            })
            .expect("warm typed read");
        let finish = stats(&reader);
        record(&format!("{profile:?} warm SELECT"), after, finish, start);
        assert_eq!(warm, cold);
        assert_eq!(finish.1.range_requests, after.1.range_requests);

        let weight = 10 + expected.len() as i32;
        let before = stats(&writer).1;
        let start = Instant::now();
        std::thread::scope(|scope| {
            let advancing=scope.spawn(||execute(&writer,&format!("INSERT INTO logs (timestamp,message,severity_number) VALUES (2000000000000000100,'during',{weight})")));
            assert_eq!(snapshot.select_sql(SELECT).expect("during").rows, expected);
            let ViewStatement::Inserted(ack) = advancing.join().expect("worker") else {
                panic!("insert")
            };
            assert_eq!(ack.partitions.len(), 1);
            eprintln!("{profile:?} source progress {:?}", ack.partitions[0]);
            assert_eq!(snapshot.select_sql(SELECT).expect("after").rows, expected);
        });
        publication(
            &format!("{profile:?} simultaneous writer"),
            before,
            stats(&writer).1,
            start,
        );
        record("pinned during writer", finish, stats(&reader), start);
        expected.insert(0, vec![V::String("during".into()), V::Int32(weight)]);
        assert_eq!(
            reader
                .query_projection_sql("demo", SELECT)
                .expect("new snapshot")
                .rows,
            expected
        );
    }
    assert_eq!(writer.retry_materialized_views().expect("caught up"), 0);
    let old = writer.open_projection("demo", "owned").expect("old");
    let ViewStatement::Definition(ddl) = execute(&writer, "SHOW CREATE VIEW owned") else {
        panic!("DDL")
    };
    assert!(
        writer
            .drop_materialized_view("demo", "owned", false)
            .expect("drop")
    );
    assert!(writer.open_projection("demo", "owned").is_err());
    assert_eq!(execute(&writer, &ddl), ViewStatement::Created(true));
    assert!(
        writer
            .query_projection_sql("demo", SELECT)
            .expect("new definition")
            .rows
            .is_empty()
    );
    assert_eq!(
        old.select_sql(SELECT).expect("old generation").rows,
        expected
    );
}

#[test]
fn materialized_uses_physical_signal_rows_including_new_span_versions() {
    use opentelemetry_proto::tonic::trace::v1::span::{Event, Link};
    use shard_telemetry::MetricExemplar;
    let fixture = Local(directory());
    let writer = fixture.open("source", EmbeddedMemoryProfile::Writer);
    let relations = [
        ("versions", "offset, name", "spans"),
        ("events", "offset, ordinal, name", "span_events"),
        ("links", "offset, ordinal, linked_span_id", "span_links"),
        ("points", "offset, name, scalar_integer", "metric_points"),
        (
            "samples",
            "offset, ordinal, scalar_integer, scalar_double_bits",
            "metric_exemplars",
        ),
    ];
    for (name, projection, relation) in relations {
        execute(
            &writer,
            &format!(
                "CREATE MATERIALIZED VIEW {name} ENGINE = MergeTree ORDER BY tuple() AS SELECT {projection} FROM {relation}"
            ),
        );
    }
    // Feed each child from the same named insert destination as the SQL control.
    for name in std::iter::once("dictionary_rows".to_owned())
        .chain(relations.map(|(name, _, _)| format!("joined_{name}")))
    {
        writer
            .create_projection(
                "demo",
                &ProjectionSchema {
                    name,
                    columns: [
                        ("n", ProjectionType::UInt64),
                        ("tag", ProjectionType::String),
                    ]
                    .map(|(name, kind)| ProjectionColumn {
                        name: name.into(),
                        kind,
                        nullable: false,
                    })
                    .to_vec(),
                },
            )
            .expect("named offset and tag table");
    }
    let nested = include_str!("../data/joins/nested.sql");
    for statement in nested.lines().filter(|sql| {
        sql.starts_with("CREATE MATERIALIZED VIEW")
            || sql.starts_with("INSERT INTO dictionary_rows")
    }) {
        execute(&writer, statement);
    }
    let now = 2_000_000_000_000_000_000;
    for name in ["first", "replacement"] {
        let trace = ExportTraceServiceRequest {
            resource_spans: vec![ResourceSpans {
                scope_spans: vec![ScopeSpans {
                    spans: vec![Span {
                        trace_id: vec![7; 16],
                        span_id: vec![8; 8],
                        name: name.into(),
                        start_time_unix_nano: now,
                        end_time_unix_nano: now + 5,
                        events: ["open", "close"]
                            .map(|name| Event {
                                name: name.into(),
                                time_unix_nano: now + 1,
                                ..Default::default()
                            })
                            .to_vec(),
                        links: vec![Link {
                            trace_id: vec![6; 16],
                            span_id: vec![9; 8],
                            ..Default::default()
                        }],
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        };
        let spans = OtlpTelemetryDecoder
            .decode_traces("demo", &trace.encode_to_vec())
            .expect("decode");
        writer.append_trace_events(spans, true).expect("span");
    }
    let signal = TelemetrySignal::Metrics;
    let point = DurableMetricPoint {
        stream_shard_id: ShardId::new(0),
        record_ref: TelemetryRecordRef::for_signal(
            signal,
            TopicPartition::new(signal.topic_id(), LogicalPartitionId::new(0)),
            LogicalOffset::new(0),
        ),
        identity: Arc::new(MetricIdentity {
            tenant: "demo".into(),
            resource: Arc::new(ResourceContext::default()),
            scope: Arc::new(ScopeContext::default()),
            name: "gauge".into(),
            unit: "items".into(),
            kind: MetricKind::Gauge,
            point_attributes: Arc::default(),
        }),
        description: "value".into(),
        metadata: Arc::default(),
        start_time_unix_nanos: 0,
        timestamp_unix_nanos: now,
        flags: 0,
        value: MetricValue::Gauge(NumberValue::Integer(42)),
        exemplars: Arc::new(vec![MetricExemplar {
            timestamp_unix_nanos: now - 5,
            value: NumberValue::DoubleBits(2.5f64.to_bits()),
            span_id: None,
            trace_id: None,
            filtered_attributes: Arc::default(),
        }]),
    };
    writer.append_metric_point(point, true).expect("point");
    // A new historical SELECT sees only winning span versions and their
    // children. It must never rewrite either of the physical insert results.
    for (name, projection, relation) in relations {
        execute(
            &writer,
            &format!(
                "CREATE MATERIALIZED VIEW visible_{name} ENGINE = MergeTree ORDER BY tuple() POPULATE AS SELECT {projection} FROM {relation}"
            ),
        );
        execute(
            &writer,
            &format!(
                "CREATE MATERIALIZED VIEW refreshed_{name} REFRESH EVERY 1 YEAR ENGINE = MergeTree ORDER BY tuple() AS SELECT {projection} FROM {relation}"
            ),
        );
        execute(&writer, &format!("SYSTEM WAIT VIEW refreshed_{name}"));
        execute(
            &writer,
            &format!(
                "CREATE MATERIALIZED VIEW history_{name} REFRESH AFTER 1 YEAR APPEND ENGINE = MergeTree ORDER BY tuple() AS SELECT {projection} FROM {relation}"
            ),
        );
        execute(&writer, &format!("SYSTEM WAIT VIEW history_{name}"));
        execute(&writer, &format!("SYSTEM REFRESH VIEW history_{name}"));
        execute(&writer, &format!("SYSTEM WAIT VIEW history_{name}"));
    }
    writer.drain().expect("flush");
    drop(writer);

    let reader = fixture.open("empty", EmbeddedMemoryProfile::Reader);
    let rows = |name: &str| {
        reader
            .query_projection_sql("demo", &format!("SELECT * FROM {name} LIMIT 10"))
            .expect("persisted")
            .rows
    };
    let before = stats(&reader);
    let start = Instant::now();
    assert_eq!(
        rows("versions"),
        vec![
            vec![V::UInt64(0), V::String("first".into())],
            vec![V::UInt64(1), V::String("replacement".into())],
        ]
    );
    assert_eq!(
        rows("events"),
        vec![
            vec![V::UInt64(0), V::UInt32(0), V::String("open".into())],
            vec![V::UInt64(0), V::UInt32(1), V::String("close".into())],
            vec![V::UInt64(1), V::UInt32(0), V::String("open".into())],
            vec![V::UInt64(1), V::UInt32(1), V::String("close".into())],
        ]
    );
    assert_eq!(
        rows("links"),
        vec![
            vec![V::UInt64(0), V::UInt32(0), V::String("09".repeat(8))],
            vec![V::UInt64(1), V::UInt32(0), V::String("09".repeat(8))],
        ]
    );
    assert_eq!(
        rows("points"),
        vec![vec![V::UInt64(0), V::String("gauge".into()), V::Int64(42)]]
    );
    assert_eq!(
        rows("samples"),
        vec![vec![
            V::UInt64(0),
            V::UInt32(0),
            V::Null,
            V::UInt64(2.5f64.to_bits())
        ]]
    );
    for (name, retained) in [
        ("versions", 1),
        ("events", 2),
        ("links", 1),
        ("points", 1),
        ("samples", 1),
    ] {
        let inserted = rows(name);
        let once = &inserted[inserted.len() - retained..];
        assert_eq!(
            rows(&format!("history_{name}")),
            [once, once].concat(),
            "{name}"
        );
        for prefix in ["visible", "refreshed"] {
            assert_eq!(rows(&format!("{prefix}_{name}")), once, "{prefix}_{name}");
        }
    }
    let mut actual = String::new();
    for sql in nested.lines().filter(|sql| sql.starts_with("SELECT ")) {
        let result = reader.query_projection_sql("demo", sql).expect("forwarded");
        for row in result.rows {
            let [V::UInt64(n), V::String(tag)] = row.as_slice() else {
                panic!("{row:?}")
            };
            actual.push_str(&serde_json::to_string(&[n.to_string(), tag.clone()]).expect("row"));
            actual.push('\n');
        }
    }
    assert_eq!(actual, include_str!("../data/joins/nested.jsonl"));
    record(
        "all signal children and versions",
        before,
        stats(&reader),
        start,
    );
}
