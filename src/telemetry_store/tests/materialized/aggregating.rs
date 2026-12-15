//! Source receipts, accumulated group limits and validation before DDL.

use super::*;
use crate::ProjectionVersion;

const CREATE_STATS: &str = "CREATE MATERIALIZED VIEW stats ENGINE = AggregatingMergeTree() ORDER BY timestamp AS SELECT timestamp, countState() AS n, sumState(severity_number) AS s, avgState(severity_number) AS a FROM logs GROUP BY timestamp";
const GROUPED: &str = "SELECT timestamp, countMerge(n) AS count, sumMerge(s) AS total, avgMerge(a) AS mean FROM stats GROUP BY timestamp ORDER BY timestamp";
const GLOBAL: &str =
    "SELECT countMerge(n) AS count, sumMerge(s) AS total, avgMerge(a) AS mean FROM stats";

fn block(rows: &[(u64, i32)]) -> NativeTelemetryBatch {
    let events: Vec<_> = rows
        .iter()
        .map(|&(timestamp, severity)| OtlpLogEvent {
            timestamp_unix_nanos: timestamp,
            severity_number: severity,
            message: "event".into(),
            ..Default::default()
        })
        .collect();
    NativeTelemetryBatch {
        partitions: vec![NativePartitionAppend {
            topic_partition: TopicPartition::new(crate::LOGS_TOPIC_ID, LogicalPartitionId::new(0)),
            envelope: crate::prepare_log_envelope("demo", &events).expect("envelope"),
            transient_context: None,
        }],
    }
}

#[test]
fn exhaustion_keeps_previous_selection_and_restarts_at_the_failing_block() {
    let root = Temp::new();
    let writer = root.open(1);
    writer
        .execute_materialized_view_sql("demo", CREATE_STATS)
        .expect("create");
    let first = block(&[(3, 1), (3, 2), (3, 4)]);
    writer
        .append_telemetry_batch_with_retry_id(&first, true, 11)
        .expect("first group");
    let before = writer.query_projection_sql("demo", GROUPED).expect("first");
    assert_eq!(
        before.rows,
        [vec![
            V::Int64(3),
            V::UInt64(3),
            V::Int64(7),
            V::Float64(7.0 / 3.0)
        ]]
    );
    let late = block(&[(3, 12), (1, 6)]);
    let failed = writer
        .append_telemetry_batch_with_retry_id(&late, true, 12)
        .expect_err("two groups");
    let ack = failed.committed_source().expect("durable source");
    assert_eq!((ack.first_offset, ack.last_offset), (3, 4));
    let status = writer.materialized_views("demo").expect("behind");
    assert!(status[0].last_error.is_some());
    assert_eq!(status[0].target, before.version);
    assert_eq!(status[0].next_offsets, [3]);
    assert_eq!(
        writer
            .query_projection_sql("demo", GROUPED)
            .expect("before"),
        before
    );
    drop(writer);

    let writer = root.open(2);
    let status = writer.materialized_views("demo").expect("caught up");
    assert!(status[0].last_error.is_none());
    assert_eq!(
        status[0].target,
        ProjectionVersion {
            generation: 2,
            rows: 3
        }
    );
    assert_eq!(status[0].next_offsets, [5]);
    let expected = vec![
        vec![V::Int64(1), V::UInt64(1), V::Int64(6), V::Float64(6.0)],
        vec![V::Int64(3), V::UInt64(4), V::Int64(19), V::Float64(4.75)],
    ];
    assert_eq!(
        writer
            .query_projection_sql("demo", GROUPED)
            .expect("restored")
            .rows,
        expected
    );
    drop(writer);

    let bounded = root.open(1);
    assert!(
        bounded
            .query_projection_sql("demo", &format!("{GROUPED} LIMIT 1"))
            .is_err()
    );
    assert!(bounded.optimize_materialized_view("demo", "stats").is_err());
    assert_eq!(
        bounded.materialized_views("demo").expect("unchanged"),
        status
    );
    assert_eq!(
        bounded
            .query_projection_sql("demo", GLOBAL)
            .expect("one global group")
            .rows,
        [vec![V::UInt64(5), V::Int64(25), V::Float64(5.0)]]
    );
    drop(bounded);

    let writer = root.open(2);
    let selected = writer
        .optimize_materialized_view("demo", "stats")
        .expect("retry");
    assert_eq!(
        selected,
        ProjectionVersion {
            generation: 3,
            rows: 2
        }
    );
    drop(writer);
    let writer = root.open(2);
    let baseline = writer.projection_object_stats().expect("baseline");
    let replay = writer
        .append_telemetry_batch_with_retry_id(&late, true, 12)
        .expect("receipt");
    assert_eq!(replay.partitions, [ack]);
    let after = writer.projection_object_stats().expect("unchanged");
    assert_eq!(
        (after.put_requests, after.compare_and_swaps),
        (baseline.put_requests, baseline.compare_and_swaps)
    );
    let result = writer
        .query_projection_sql("demo", GROUPED)
        .expect("consolidated");
    assert_eq!(result.version, selected);
    assert_eq!(result.rows, expected);
    writer
        .append_telemetry_batch_with_retry_id(&late, true, 13)
        .expect("new identity");
    let all = writer
        .query_projection_sql("demo", GLOBAL)
        .expect("deliberate duplicate");
    assert_eq!(
        all.rows,
        [vec![V::UInt64(7), V::Int64(43), V::Float64(43.0 / 7.0)]]
    );
    writer
        .optimize_materialized_view("demo", "stats")
        .expect("merge again");
    drop(writer);
    assert_eq!(
        root.open(2)
            .query_projection_sql("demo", GLOBAL)
            .expect("after restart")
            .rows,
        all.rows
    );
}

#[test]
fn invalid_state_signatures_and_sort_keys_fail_before_registration() {
    let root = Temp::new();
    let writer = root.open(8);
    let before = writer.projection_object_stats().expect("before");
    for (key, selection) in [
        ("tenant", "tenant,count() AS n FROM logs GROUP BY tenant"),
        (
            "tenant",
            "tenant,countState() AS n,sum(flags) AS s FROM logs GROUP BY tenant",
        ),
        ("tenant", "tenant,countState() AS n FROM logs"),
        (
            "tenant",
            "tenant,avgState(message) AS s FROM logs GROUP BY tenant",
        ),
        (
            "tenant",
            "tenant,sumState(message) AS s FROM logs GROUP BY tenant",
        ),
        (
            "tenant",
            "tenant,avgMerge(flags) AS a FROM logs GROUP BY tenant",
        ),
        (
            "message",
            "message,minState(timestamp) AS t FROM logs GROUP BY message",
        ),
        ("tuple()", "sumState() AS n FROM logs"),
        ("tuple()", "countMerge() AS n FROM logs"),
        ("tuple()", "avgState(timestamp, flags) AS a FROM logs"),
        ("tuple()", "countState(*) AS n FROM logs"),
        ("tuple()", "uniqState(timestamp) AS n FROM logs"),
        (
            "tuple()",
            "tenant, countState() AS n FROM logs GROUP BY tenant",
        ),
        ("n", "countState() AS n FROM logs"),
        ("tuple()", "countState() AS n FROM logs ORDER BY n"),
    ] {
        let sql = format!(
            "CREATE MATERIALIZED VIEW stats ENGINE=AggregatingMergeTree ORDER BY {key} AS SELECT {selection}"
        );
        assert!(
            writer.execute_materialized_view_sql("demo", &sql).is_err(),
            "{sql}"
        );
    }
    assert!(writer.execute_materialized_view_sql("demo","CREATE MATERIALIZED VIEW v ENGINE=SummingMergeTree ORDER BY tenant AS SELECT tenant,countState() AS n FROM logs GROUP BY tenant").is_err());
    assert!(writer.materialized_views("demo").expect("empty").is_empty());
    let after = writer.projection_object_stats().expect("unchanged");
    assert_eq!(
        (after.put_requests, after.compare_and_swaps),
        (before.put_requests, before.compare_and_swaps)
    );
}
