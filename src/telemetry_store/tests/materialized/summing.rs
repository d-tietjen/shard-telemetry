//! A retry preserves source identity. Repeating an event with a new identity
//! adds a distinct row even when the timestamp and payload are identical.

use super::*;
use crate::{ProjectionType as T, ProjectionVersion};

const CREATE_HOURLY: &str = "CREATE MATERIALIZED VIEW hourly_logs ENGINE = SummingMergeTree ORDER BY (tenant, hour) AS SELECT tenant, toStartOfHour(timestamp) AS hour, count() AS records FROM logs GROUP BY tenant, hour;";
const TOTAL: &str = "SELECT tenant, hour, sum(records) AS records FROM hourly_logs GROUP BY tenant, hour ORDER BY tenant, hour;";
const HOUR: u64 = 1_735_689_600_000_000_000;

fn block(n: usize, timestamp: u64) -> NativeTelemetryBatch {
    let events = vec![
        OtlpLogEvent {
            timestamp_unix_nanos: timestamp,
            message: "same".into(),
            ..Default::default()
        };
        n
    ];
    NativeTelemetryBatch {
        partitions: vec![NativePartitionAppend {
            topic_partition: TopicPartition::new(crate::LOGS_TOPIC_ID, LogicalPartitionId::new(0)),
            envelope: crate::prepare_log_envelope("demo", &events).expect("envelope"),
            transient_context: None,
        }],
    }
}

fn check(store: &DurableTelemetryStore, total: u64, version: ProjectionVersion) {
    let status = store.materialized_views("demo").expect("views");
    assert_eq!(status.len(), 1);
    assert_eq!(status[0].target, version);
    assert_eq!(status[0].next_offsets, [total]);
    assert!(status[0].last_error.is_none());
    let result = store.query_projection_sql("demo", TOTAL).expect("sum");
    assert_eq!(result.version, version);
    assert_eq!(
        result.rows,
        vec![vec![
            V::String("demo".into()),
            V::Int64(HOUR as i64),
            V::UInt64(total)
        ]]
    );
    eprintln!("summing committed_source={total} target={version:?} total={total}");
}

#[test]
fn summing_late_receipt_survives_restart_and_consolidation() {
    let root = Temp::new();
    let store = root.open(1);
    store
        .execute_materialized_view_sql("demo", CREATE_HOURLY)
        .expect("create");
    let version = |generation, rows| ProjectionVersion { generation, rows };
    for (i, n) in [(1, 60), (2, 40)] {
        store
            .append_telemetry_batch_with_retry_id(&block(n, HOUR + 90_000_000_000), true, i)
            .expect("block");
    }
    check(&store, 100, version(2, 2));
    let pin = store.open_projection("demo", "hourly_logs").expect("pin");
    let original = pin.select_sql(TOTAL).expect("100");
    assert_eq!(
        store
            .optimize_materialized_view("demo", "hourly_logs")
            .expect("merge"),
        version(3, 1)
    );
    check(&store, 100, version(3, 1));
    let late = block(1, HOUR + 1);
    let ack = store
        .append_telemetry_batch_with_retry_id(&late, true, 3)
        .expect("late");
    assert_eq!(ack.partitions[0].first_offset, 100);
    check(&store, 101, version(4, 2));
    assert_eq!(pin.select_sql(TOTAL).expect("pre-merge 100"), original);
    drop(pin);
    drop(store);
    let store = root.open(1);
    for expected in [version(4, 2), version(5, 1)] {
        if expected.rows == 1 {
            store
                .optimize_materialized_view("demo", "hourly_logs")
                .expect("merge");
        }
        let before = store.projection_object_stats().expect("objects");
        let replay = store
            .append_telemetry_batch_with_retry_id(&late, true, 3)
            .expect("receipt replay");
        assert_eq!(replay.partitions, ack.partitions);
        let after = store.projection_object_stats().expect("objects");
        assert_eq!(before.put_requests, after.put_requests);
        assert_eq!(before.compare_and_swaps, after.compare_and_swaps);
        check(&store, 101, expected);
    }
    let duplicate = store
        .append_telemetry_batch_with_retry_id(&late, true, 4)
        .expect("new identity");
    assert_eq!(duplicate.partitions[0].first_offset, 101);
    check(&store, 102, version(6, 2));
    store
        .execute_materialized_view_sql("demo", "OPTIMIZE TABLE hourly_logs FINAL")
        .expect("FINAL");
    check(&store, 102, version(7, 1));
    drop(store);
    check(&root.open(1), 102, version(7, 1));
}

#[test]
fn summing_rejects_unsafe_keys_and_unsupported_aggregates_before_any_put() {
    let root = Temp::new();
    let writer = root.open(8);
    let before = writer.projection_object_stats().expect("baseline");
    for (key, selection) in [
        (
            "tenant",
            "tenant,toStartOfHour(timestamp) AS hour,count() AS n FROM logs GROUP BY tenant,hour",
        ),
        (
            "(tenant,n)",
            "tenant,count() AS n FROM logs GROUP BY tenant",
        ),
        (
            "(tenant,tenant)",
            "tenant,count() AS n FROM logs GROUP BY tenant",
        ),
        ("message", "message,count() AS n FROM logs GROUP BY message"),
        (
            "tenant",
            "tenant,count() AS n FROM logs GROUP BY tenant,tenant",
        ),
        ("tenant", "tenant,count() AS n FROM logs GROUP BY n"),
        (
            "tenant",
            "tenant,sum(message) AS n FROM logs GROUP BY tenant",
        ),
        (
            "tenant",
            "tenant,count() AS tenant FROM logs GROUP BY tenant",
        ),
        (
            "tenant",
            "tenant,count() AS n,sum(flags) AS n FROM logs GROUP BY tenant",
        ),
        ("tenant", "tenant,count() AS n FROM logs"),
        (
            "tenant",
            "tenant,message,count() AS n FROM logs GROUP BY tenant",
        ),
        (
            "tenant",
            "tenant,toStartOfHour(message) AS hour,count() AS n FROM logs GROUP BY tenant,hour",
        ),
        (
            "tenant",
            "tenant,avg(severity_number) AS n FROM logs GROUP BY tenant",
        ),
        (
            "tenant",
            "tenant,sum(flags) AS n FROM logs GROUP BY tenant HAVING n>0",
        ),
        (
            "tenant",
            "tenant,count() AS n FROM logs GROUP BY tenant ORDER BY message",
        ),
        (
            "tenant",
            "tenant,count() AS n FROM logs GROUP BY tenant LIMIT 9",
        ),
    ] {
        let sql = format!(
            "CREATE MATERIALIZED VIEW v ENGINE=SummingMergeTree ORDER BY {key} AS SELECT {selection}"
        );
        assert!(
            writer.execute_materialized_view_sql("demo", &sql).is_err(),
            "{sql}"
        );
    }
    assert!(writer.materialized_views("demo").expect("empty").is_empty());
    let after = writer.projection_object_stats().expect("unchanged");
    assert_eq!(after.put_requests, before.put_requests);
    assert_eq!(after.compare_and_swaps, before.compare_and_swaps);
}

#[test]
fn grouped_insert_orders_and_limits_each_block_after_aggregation() {
    let root = Temp::new();
    let writer = root.open(8);
    writer.execute_materialized_view_sql("demo",
        "CREATE MATERIALIZED VIEW top ENGINE=MergeTree ORDER BY tuple() AS SELECT DISTINCT message AS label, count(*) AS n, sum(severity_number) AS weight, sum(flags) AS mask FROM logs WHERE severity_number >= 2 GROUP BY label ORDER BY n DESC, label LIMIT 1"
    ).expect("create");
    for rows in [
        "('b',3,3),('a',3,1),('a',1,2),('b',2,4)",
        "('z',4,1),('a',5,2)",
    ] {
        writer
            .execute_materialized_view_sql(
                "demo",
                &format!("INSERT INTO logs (message,severity_number,flags) VALUES {rows}"),
            )
            .expect("insert");
    }
    let result = writer
        .query_projection_sql("demo", "SELECT * FROM top LIMIT 8")
        .expect("top per insert");
    assert_eq!(
        result
            .columns
            .iter()
            .map(|c| (c.kind, c.nullable))
            .collect::<Vec<_>>(),
        [
            (T::String, true),
            (T::UInt64, false),
            (T::Int64, true),
            (T::UInt64, true)
        ]
    );
    assert_eq!(
        result.rows,
        [
            vec![
                V::String("b".into()),
                V::UInt64(2),
                V::Int64(5),
                V::UInt64(7)
            ],
            vec![
                V::String("a".into()),
                V::UInt64(1),
                V::Int64(5),
                V::UInt64(2)
            ],
        ]
    );
    assert!(writer.optimize_materialized_view("demo", "top").is_err());
    assert!(
        writer
            .execute_materialized_view_sql("demo", "OPTIMIZE TABLE top FINAL DEDUPLICATE")
            .is_err()
    );
}

#[test]
fn grouped_to_capacity_failure_keeps_the_source_ack_and_retries_the_whole_block() {
    use crate::{ProjectionColumn, ProjectionSchema};
    let root = Temp::new();
    let writer = root.open(1);
    writer
        .create_projection(
            "demo",
            &ProjectionSchema {
                name: "external".into(),
                columns: vec![
                    ProjectionColumn {
                        name: "n".into(),
                        kind: T::UInt64,
                        nullable: false,
                    },
                    ProjectionColumn {
                        name: "label".into(),
                        kind: T::String,
                        nullable: true,
                    },
                ],
            },
        )
        .expect("target");
    writer.execute_materialized_view_sql("demo",
        "CREATE MATERIALIZED VIEW one TO external AS SELECT message AS label, count() AS n FROM logs GROUP BY label ORDER BY label DESC LIMIT 1"
    ).expect("view");
    let batch = insert();
    let err = writer
        .append_telemetry_batch_with_retry_id(&batch, true, 14)
        .expect_err("three distinct groups exceed one");
    let ack = err.committed_source().expect("source ack");
    assert_eq!((ack.first_offset, ack.last_offset), (0, 2));
    let status = writer.materialized_views("demo").expect("behind");
    assert_eq!(status[0].next_offsets, [0]);
    assert_eq!(status[0].target, ProjectionVersion::default());
    assert!(status[0].last_error.is_some());
    drop(writer);
    let reopened = root.open(3);
    let status = reopened.materialized_views("demo").expect("replayed");
    assert_eq!(status[0].next_offsets, [3]);
    assert_eq!(
        status[0].target,
        ProjectionVersion {
            generation: 1,
            rows: 1
        }
    );
    assert!(status[0].last_error.is_none());
    assert_eq!(
        reopened
            .append_telemetry_batch_with_retry_id(&batch, true, 14)
            .expect("same receipt")
            .partitions,
        [ack]
    );
    assert_eq!(
        reopened
            .query_projection_sql("demo", "SELECT * FROM external LIMIT 3")
            .expect("full part")
            .rows,
        [vec![V::UInt64(1), V::String("c".into())]]
    );
}
