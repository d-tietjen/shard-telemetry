//! Exercise real source offsets, receipt replay, partial target failures and
//! retention fences with an otherwise ordinary durable store.

use super::*;
use crate::{
    NativePartitionAppend, NativeTelemetryBatch, OtlpLogEvent, ProjectionValue as V, ViewStatement,
};

mod aggregating;
mod history;
mod joins;
mod refresh;
mod summing;

struct Temp(PathBuf);

impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

impl Temp {
    fn new() -> Self {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_nanos();
        Self(std::env::temp_dir().join(format!("shard-views-{}-{nonce}", std::process::id())))
    }

    fn open(&self, winners: usize) -> DurableTelemetryStore {
        self.open_partitions(winners, 1)
    }

    fn open_partitions(&self, winners: usize, partitions: u32) -> DurableTelemetryStore {
        let mut config = crate::EmbeddedTelemetryConfig::bounded_local(
            self.0.join("data"),
            Duration::from_secs(3600),
        )
        .store;
        config.object_store_directory = Some(self.0.join("objects"));
        config.retention = None;
        config.tenant_partitions = partitions;
        config.shard_count = 1;
        config.append_linger = Duration::ZERO;
        let mut work = crate::NativeQueryWorkLimits::for_ram_budget(256 << 20, 1);
        work.max_winner_records = winners;
        DurableTelemetryStore::open_with_local_limits(
            config,
            DurableTelemetryLimits {
                native_query_work: Some(work),
                correlations: crate::CorrelationConfig::disabled(),
                ..Default::default()
            },
        )
        .expect("open")
    }
}

const CREATE: &str = "CREATE MATERIALIZED VIEW all_messages ENGINE = MergeTree ORDER BY tuple() AS SELECT message,offset FROM logs";
const BEST: &str = "CREATE MATERIALIZED VIEW best ENGINE = MergeTree ORDER BY tuple() AS SELECT message,offset FROM logs ORDER BY message DESC LIMIT 1";

fn insert() -> NativeTelemetryBatch {
    let events = ["a", "b", "c"].map(|message| OtlpLogEvent {
        message: message.into(),
        timestamp_unix_nanos: 2_000_000_000_000_000_000,
        ..Default::default()
    });
    NativeTelemetryBatch {
        partitions: vec![NativePartitionAppend {
            topic_partition: TopicPartition::new(crate::LOGS_TOPIC_ID, LogicalPartitionId::new(0)),
            envelope: crate::prepare_log_envelope("demo", &events).expect("envelope"),
            transient_context: None,
        }],
    }
}

#[test]
fn partial_targets_keep_source_receipt_and_exact_cursor_across_restart() {
    let root = Temp::new();
    let batch = insert();
    let partition = batch.partitions[0].topic_partition;
    let writer = root.open(2);
    writer
        .execute_materialized_view_sql("demo", CREATE)
        .expect("create");
    writer.execute_materialized_view_sql("demo","CREATE MATERIALIZED VIEW best ENGINE = MergeTree ORDER BY tuple() AS SELECT message FROM logs ORDER BY message DESC LIMIT 1").expect("best");
    let error = writer
        .append_telemetry_batch_with_retry_id(&batch, true, 123)
        .expect_err("third winner");
    let ack = error
        .committed_source()
        .expect("committed despite view error");
    assert_eq!((ack.first_offset, ack.last_offset), (0, 2));
    let again = writer
        .append_telemetry_batch_with_retry_id(&batch, true, 123)
        .expect_err("still bounded");
    assert_eq!(again.committed_source(), Some(ack));
    let views = writer.materialized_views("demo").expect("status");
    assert_eq!(views[0].next_offsets, [0]);
    assert_eq!(views[0].target.rows, 0);
    assert!(views[0].last_error.is_some());
    assert_eq!(views[1].next_offsets, [3]);
    assert_eq!(
        writer
            .query_projection_sql("demo", "SELECT * FROM best LIMIT 2")
            .expect("other target")
            .rows,
        vec![vec![V::String("c".into())]]
    );
    assert_eq!(
        writer
            .metric_rollup_retained_start(partition, LogicalOffset::new(0), LogicalOffset::new(3))
            .expect("retained")
            .get(),
        0
    );
    let result = writer
        .execute_materialized_view_sql(
            "demo",
            "INSERT INTO logs (message) SETTINGS materialized_views_ignore_errors=1 VALUES ('d')",
        )
        .expect("ignore only target errors");
    let ViewStatement::Inserted(receipt) = result else {
        panic!("receipt")
    };
    assert_eq!(receipt.partitions[0].first_offset, 3);
    assert_eq!(
        writer
            .materialized_views("demo")
            .expect("failed still visible")[0]
            .next_offsets,
        [0]
    );
    drop(writer);

    let writer = root.open(16);
    let views = writer.materialized_views("demo").expect("caught up");
    assert!(
        views
            .iter()
            .all(|view| view.last_error.is_none() && view.next_offsets == [4])
    );
    assert_eq!((views[0].target.rows, views[1].target.rows), (4, 2));
    assert_eq!(writer.retry_materialized_views().expect("no work"), 0);
    assert_eq!(
        writer
            .append_telemetry_batch_with_retry_id(&batch, true, 123)
            .expect("same receipt")
            .partitions,
        [ack]
    );
    assert_eq!(
        writer
            .append_telemetry_batch_with_retry_id(&batch, true, 124)
            .expect("independent insert")
            .partitions[0]
            .first_offset,
        4
    );
    assert_eq!(
        writer
            .query_projection_sql("demo", "SELECT * FROM all_messages LIMIT 12")
            .expect("one of each")
            .rows,
        ["a", "b", "c", "d", "a", "b", "c"]
            .iter()
            .enumerate()
            .map(|(i, message)| vec![V::String((*message).into()), V::UInt64(i as u64)])
            .collect::<Vec<_>>()
    );
}

#[test]
fn recovery_advances_healthy_views_and_other_tenants_past_a_failed_block() {
    let root = Temp::new();
    let writer = root.open(2);
    for (tenant, sql) in [("demo", CREATE), ("demo", BEST), ("other", CREATE)] {
        writer
            .execute_materialized_view_sql(tenant, sql)
            .expect("view");
    }
    // Keep all targets behind until restart. Only the unrestricted demo
    // target will still exceed its winner allowance when staging recovers.
    let fault = root.0.join("data/tier-spool/projections/pack");
    fs::create_dir_all(&fault).expect("disable staging");
    for first in [0, 4] {
        let ack = writer
            .append_telemetry_batch(&insert(), true)
            .expect_err("demo blocked")
            .committed_source()
            .expect("demo source");
        assert_eq!(ack.first_offset, first);
        if first == 0 {
            let ack = writer
                .execute_materialized_view_sql(
                    "other",
                    "INSERT INTO logs (message) VALUES ('other row')",
                )
                .expect_err("other blocked")
                .committed_source()
                .expect("other source");
            assert_eq!(ack.first_offset, 3);
        }
    }
    assert_eq!(
        writer.materialized_views("demo").expect("status")[1].next_offsets,
        [0]
    );
    assert_eq!(
        writer.materialized_views("other").expect("status")[0].next_offsets,
        [3]
    );
    drop(writer);
    fs::remove_dir(fault).expect("restore staging");

    let writer = root.open(2);
    let demo = writer.materialized_views("demo").expect("demo");
    let other = writer.materialized_views("other").expect("other");
    assert_eq!(demo[0].next_offsets, [0]);
    assert!(demo[0].last_error.is_some());
    for view in [&demo[1], &other[0]] {
        assert_eq!(view.next_offsets, [7]);
        assert!(view.last_error.is_none());
    }
    assert_eq!(
        (
            demo[0].target.rows,
            demo[1].target.rows,
            other[0].target.rows
        ),
        (0, 2, 1)
    );
    let error = writer.retry_materialized_views().expect_err("still behind");
    assert!(error.to_string().contains("all_messages"), "{error}");
    assert_eq!(writer.materialized_views("demo").expect("demo"), demo);
    assert_eq!(writer.materialized_views("other").expect("other"), other);
    drop(writer);

    let writer = root.open(16);
    assert_eq!(writer.retry_materialized_views().expect("settled"), 0);
    assert!(
        writer
            .materialized_views("demo")
            .expect("repaired")
            .iter()
            .all(|view| view.next_offsets == [7] && view.last_error.is_none())
    );
    let rows = |tenant: &str, name: &str| {
        writer
            .query_projection_sql(
                tenant,
                &format!("SELECT message,offset FROM {name} LIMIT 8"),
            )
            .expect("rows")
            .rows
    };
    let row = |text: &str, offset| vec![V::String(text.into()), V::UInt64(offset)];
    assert_eq!(
        rows("demo", "all_messages"),
        [
            row("a", 0),
            row("b", 1),
            row("c", 2),
            row("a", 4),
            row("b", 5),
            row("c", 6)
        ]
    );
    assert_eq!(rows("demo", "best"), [row("c", 2), row("c", 6)]);
    assert_eq!(rows("other", "all_messages"), [row("other row", 3)]);
}

#[test]
fn failed_attempts_share_the_replay_allowance_and_retries_rotate_partitions() {
    let root = Temp::new();
    let writer = root.open_partitions(2, 2);
    let first = "CREATE MATERIALIZED VIEW first_row ENGINE = MergeTree ORDER BY tuple() AS SELECT message,offset FROM logs WHERE offset = 0";
    for sql in [CREATE, first] {
        writer
            .execute_materialized_view_sql("demo", sql)
            .expect("view");
    }
    let fault = root.0.join("data/tier-spool/projections/pack");
    fs::create_dir_all(&fault).expect("disable staging");
    let mut input = insert();
    for block in 0..255 {
        let ack = writer
            .append_telemetry_batch(&input, true)
            .expect_err("blocked")
            .committed_source()
            .expect("source");
        assert_eq!(ack.first_offset, 3 * block);
    }
    input.partitions[0].topic_partition =
        TopicPartition::new(crate::LOGS_TOPIC_ID, LogicalPartitionId::new(1));
    let ack = writer
        .append_telemetry_batch(&input, true)
        .expect_err("second partition blocked")
        .committed_source()
        .expect("second source");
    assert_eq!(ack.first_offset, 0);
    fs::remove_dir(fault).expect("restore staging");
    // Retry two starts at partition one. Its block and a repeated failure
    // at offset zero in partition zero leave room for 126 more blocks.
    // Only the first row per partition produces output. Every filtered
    // block must still advance the healthy cursor exactly once.
    for (blocks, second, behind) in [
        (128, 0, true),
        (254, 1, true),
        (255, 1, false),
        (255, 1, false),
    ] {
        let error = writer
            .retry_materialized_views()
            .expect_err("demo still over budget");
        assert!(error.to_string().contains("all_messages"), "{error}");
        let views = writer.materialized_views("demo").expect("status");
        assert_eq!(views[0].next_offsets, [0, 0]);
        assert_eq!(views[1].next_offsets, [3 * blocks, 3 * second]);
        assert_eq!(views[1].target.rows, 1 + second);
        assert_eq!(views[1].last_error.is_some(), behind);
    }
}

#[test]
fn unavailable_wal_is_never_promoted_to_an_empty_or_complete_block() {
    let root = Temp::new();
    let writer = root.open(2);
    writer
        .execute_materialized_view_sql("demo", CREATE)
        .expect("create");
    let ack = writer
        .append_telemetry_batch(&insert(), true)
        .expect_err("over budget")
        .committed_source()
        .expect("source");
    // Simulate an out-of-band retention loss, bypassing the normal clamp.
    writer
        .engine
        .truncate_partition(ack.topic_partition, LogicalOffset::new(ack.last_offset + 1))
        .expect("forced reclamation");
    // A newer view starts at the surviving prefix. Its own first block is
    // still readable even though the older view cannot be recovered.
    writer
        .execute_materialized_view_sql("demo", BEST)
        .expect("new view");
    let fault = root.0.join("data/tier-spool/projections/pack");
    fs::create_dir_all(&fault).expect("disable staging");
    let later = writer
        .append_telemetry_batch(&insert(), true)
        .expect_err("blocked")
        .committed_source()
        .expect("later source");
    assert_eq!(later.first_offset, 3);
    assert_eq!(
        writer.materialized_views("demo").expect("status")[1].next_offsets,
        [3]
    );
    fs::remove_dir(fault).expect("restore staging");
    let error = writer
        .retry_materialized_views()
        .expect_err("must report gap");
    assert!(
        error.to_string().contains("unavailable or reclaimed"),
        "{error}"
    );
    let status = writer.materialized_views("demo").expect("status");
    assert_eq!(status[1].next_offsets, [6]);
    assert!(status[1].last_error.is_none());
    assert_eq!(
        writer
            .query_projection_sql("demo", "SELECT * FROM best LIMIT 2")
            .expect("later view")
            .rows,
        [vec![V::String("c".into()), V::UInt64(5)]]
    );
    assert_eq!(status[0].next_offsets, [0]);
    assert!(
        status[0]
            .last_error
            .as_deref()
            .is_some_and(|s| s.contains("reclaimed"))
    );
    assert_eq!(
        writer
            .open_projection("demo", "all_messages")
            .expect("visible")
            .version()
            .rows,
        0
    );
}

#[test]
fn refuses_unsupported_statements_before_catalog_or_source_mutation() {
    let root = Temp::new();
    let writer = root.open(8);
    let before = writer.projection_object_stats().expect("stats");
    for sql in [
        "CREATE MATERIALIZED VIEW v ENGINE=ReplacingMergeTree ORDER BY tuple() AS SELECT message FROM logs",
        "CREATE MATERIALIZED VIEW v TO missing AS SELECT message FROM logs",
        "CREATE MATERIALIZED VIEW v TO dest POPULATE AS SELECT message FROM logs",
        "CREATE MATERIALIZED VIEW v ENGINE=MergeTree ORDER BY tuple() AS SELECT * FROM logs",
        "CREATE MATERIALIZED VIEW v ENGINE=MergeTree ORDER BY tuple() AS SELECT count() FROM logs",
        "CREATE MATERIALIZED VIEW v ENGINE=MergeTree ORDER BY tuple() AS SELECT attributes FROM logs",
        "CREATE MATERIALIZED VIEW v ENGINE=MergeTree ORDER BY missing AS SELECT message FROM logs",
        "CREATE MATERIALIZED VIEW v ENGINE=MergeTree ORDER BY tuple() AS SELECT message FROM logs JOIN spans USING tenant",
        "CREATE MATERIALIZED VIEW v ENGINE=MergeTree ORDER BY tuple() AS SELECT message FROM logs LIMIT 9",
        "CREATE MATERIALIZED VIEW v ENGINE=MergeTree ORDER BY tuple() AS SELECT message FROM logs; DROP VIEW v",
        "INSERT INTO logs (message) SETTINGS materialized_views_ignore_errors=2 VALUES ('wrong')",
        "INSERT INTO logs (message) VALUES ('a'),(NULL)",
    ] {
        assert!(
            writer.execute_materialized_view_sql("demo", sql).is_err(),
            "{sql}"
        );
    }
    let after = writer.projection_object_stats().expect("stats");
    assert_eq!(before.put_requests, after.put_requests);
    assert_eq!(before.compare_and_swaps, after.compare_and_swaps);
    assert!(writer.materialized_views("demo").expect("list").is_empty());
    let ack = writer
        .append_telemetry_batch(&insert(), true)
        .expect("no trigger");
    assert_eq!(ack.partitions[0].first_offset, 0);
    assert_eq!(
        writer.projection_object_stats(),
        Some(after),
        "disabled appends do no view polling"
    );
}

#[test]
fn destination_failure_control_preserves_previous_output_and_distinguishes_the_insert_setting() {
    use crate::{ProjectionColumn, ProjectionSchema, ProjectionType};
    for ignore in [false, true] {
        let root = Temp::new();
        let writer = root.open(16);
        writer
            .create_projection(
                "demo",
                &ProjectionSchema {
                    name: "guarded".into(),
                    columns: vec![ProjectionColumn {
                        name: "message".into(),
                        kind: ProjectionType::String,
                        nullable: false,
                    }],
                },
            )
            .expect("external");
        let mut observed = String::new();
        let mut refused = false;
        let fault = root.0.join("data/tier-spool/projections/pack");
        for line in include_str!("../../../tests/data/materialized/failure.sql").lines() {
            if line.starts_with("CREATE TABLE ") {
                continue;
            }
            if line.starts_with("SELECT message FROM logs") {
                let mut logs = writer.entries("demo").expect("source");
                logs.sort_by(|left, right| left.line.cmp(&right.line));
                for log in logs {
                    observed.push_str(&serde_json::to_string(&[log.line]).expect("row"));
                    observed.push('\n');
                }
                continue;
            }
            let sql = line.replace(
                "ignore_errors=0",
                if ignore {
                    "ignore_errors=1"
                } else {
                    "ignore_errors=0"
                },
            );
            if line.contains("blocked") {
                // Stock ClickHouse rejects the block with a CHECK constraint.
                // Make this real packed destination unable to stage its next part.
                fs::create_dir(&fault).expect("unavailable staging file");
                let result = writer.execute_materialized_view_sql("demo", &sql);
                let ack = if ignore {
                    let ViewStatement::Inserted(ack) = result.expect("ignore target failure")
                    else {
                        panic!("source ack")
                    };
                    ack.partitions[0]
                } else {
                    result
                        .expect_err("strict mode")
                        .committed_source()
                        .expect("preserved source ack")
                };
                assert_eq!(ack.first_offset, 1);
                refused = true;
                continue;
            }
            if let ViewStatement::Rows(result) = writer
                .execute_materialized_view_sql("demo", &sql)
                .expect("statement")
            {
                for row in result.rows {
                    let [V::String(text)] = row.as_slice() else {
                        panic!("text row")
                    };
                    observed.push_str(&serde_json::to_string(&[text]).expect("row"));
                    observed.push('\n');
                }
            }
        }
        assert!(refused);
        assert_eq!(
            observed,
            include_str!("../../../tests/data/materialized/failure.jsonl")
        );
        let view = writer.materialized_views("demo").expect("status").remove(0);
        assert!(view.last_error.is_some());
        assert_eq!(view.next_offsets, [1]);
        fs::remove_dir(fault).expect("restore staging");
        assert_eq!(writer.retry_materialized_views().expect("resume"), 1);
        assert_eq!(writer.retry_materialized_views().expect("settled"), 0);
        assert_eq!(
            writer
                .open_projection("demo", "guarded")
                .expect("target")
                .version()
                .rows,
            2
        );
    }
}

#[test]
fn native_policy_is_per_insert_and_alias_predicates_keep_exact_types() {
    let root = Temp::new();
    let writer = root.open(2);
    let sql = "CREATE MATERIALIZED VIEW aliases ENGINE = MergeTree ORDER BY tuple() AS SELECT message AS body, offset AS n FROM logs WHERE n < 3";
    writer
        .execute_materialized_view_sql("demo", sql)
        .expect("view");
    let settings = crate::InsertSettings {
        materialized_views_ignore_errors: true,
    };
    let ack = writer
        .append_telemetry_batch_with_settings(&insert(), true, settings)
        .expect("preserve source ack");
    assert_eq!(
        (
            ack.partitions[0].first_offset,
            ack.partitions[0].last_offset
        ),
        (0, 2)
    );
    let strict=writer.execute_materialized_view_sql("demo","INSERT INTO logs (message) SETTINGS materialized_views_ignore_errors=false VALUES ('after')").expect_err("resets per command");
    assert_eq!(
        strict
            .committed_source()
            .expect("source committed")
            .first_offset,
        3
    );
    assert!(
        writer.materialized_views("demo").expect("status")[0]
            .last_error
            .is_some()
    );
    drop(writer);
    let writer = root.open(8);
    assert_eq!(
        writer
            .query_projection_sql("demo", "SELECT n FROM aliases ORDER BY n LIMIT 4")
            .expect("alias")
            .rows,
        vec![vec![V::UInt64(0)], vec![V::UInt64(1)], vec![V::UInt64(2)]]
    );
    let status = writer.materialized_views("demo").expect("caught up");
    assert_eq!(status[0].next_offsets, [4]);
    assert!(status[0].last_error.is_none());
}
