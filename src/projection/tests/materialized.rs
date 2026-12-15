//! Fail a page write, lose a successful response and reopen from only the
//! object catalog. Replaying the very same range must never duplicate rows.

use super::*;
use crate::{AnalyticsRelation, NativePartitionAck, OtlpLogEvent, ViewTarget};
use shard_stream_core::{LogicalPartitionId, TopicPartition};

mod directory;

fn incremental(name: &str) -> MaterializedView {
    MaterializedView {
        name: name.into(),
        target: ViewTarget::MergeTree {
            order_by: vec!["value".into()],
        },
        source: AnalyticsRelation::Logs,
        columns: vec![ViewColumn {
            source: "message".into(),
            name: "value".into(),
        }],
        filters: vec![ProjectionFilter {
            column: "severity_number".into(),
            op: ProjectionOp::Ge,
            value: V::Int32(1),
        }],
        distinct: false,
        order_by: vec![],
        limit: None,
    }
}

pub(super) fn publish(
    storage: &Storage,
    first: u64,
    values: &[&str],
    severity: i32,
) -> Result<(), LokiApiError> {
    let partition = TopicPartition::new(crate::LOGS_TOPIC_ID, LogicalPartitionId::new(0));
    let ack = NativePartitionAck {
        topic_partition: partition,
        first_offset: first,
        last_offset: first + values.len() as u64 - 1,
    };
    let events = values
        .iter()
        .map(|message| OtlpLogEvent {
            timestamp_unix_nanos: 1,
            message: (*message).into(),
            severity_number: severity,
            ..Default::default()
        })
        .collect::<Vec<_>>();
    let bytes = crate::prepare_log_envelope("demo", &events)
        .expect("prepare")
        .encode()
        .expect("encode");
    storage.dispatch(partition)?.encoded(ack, &bytes)
}

#[test]
fn interrupt_then_replay_selects_each_target_position_with_its_output() {
    let fixture = Fixture::new();
    let storage = fixture.open("writer");
    storage
        .create_view("demo", &incremental("first"), false, || Ok(vec![0]))
        .expect("add");
    storage
        .create_view("demo", &incremental("second"), false, || Ok(vec![0]))
        .expect("add");
    publish(&storage, 0, &["z", "a"], 3).expect("committed");
    let observer = fixture.open("observer");
    observer.load_views(1).expect("discover");
    let pinned = observer
        .open("demo", "first")
        .expect("pin initial publication");
    fixture.backend.fail_page.store(true, Ordering::Relaxed);
    assert!(publish(&storage, 2, &["b"], 3).is_err());
    let views = storage.views.list("demo").expect("status");
    assert_eq!((views[0].target.rows, views[1].target.rows), (2, 3));
    assert_eq!(views[0].next_offsets, [2]);
    assert_eq!(views[1].next_offsets, [3]);
    drop(storage);

    let next = fixture.open("retry");
    next.load_views(1).expect("restore");
    assert_eq!(next.views.list("demo").expect("status"), views);
    fixture.backend.lose_ack.store(true, Ordering::Relaxed);
    publish(&next, 2, &["b"], 3).expect("lost response");
    publish(&next, 2, &["b"], 3).expect("repeat");
    publish(&next, 3, &["empty"], 0).expect("filtered");
    assert_eq!(
        pinned
            .select_sql("SELECT * FROM first LIMIT 5")
            .expect("prior snapshot")
            .rows,
        ["a", "z"].map(|s| vec![V::String(s.into())])
    );
    let selected = fixture.open("selected");
    selected.load_views(1).expect("load");
    for status in selected.views.list("demo").expect("latest") {
        assert_eq!(
            status.target,
            ProjectionVersion {
                generation: 2,
                rows: 3
            }
        );
        assert_eq!(status.next_offsets, [4]);
        assert!(status.last_error.is_none());
        assert_eq!(
            selected
                .sql(
                    "demo",
                    &format!("SELECT * FROM {} LIMIT 5", status.definition.name)
                )
                .expect("rows")
                .rows,
            ["a", "z", "b"].map(|s| vec![V::String(s.into())])
        );
    }
}

#[test]
fn a_shared_external_target_keeps_independent_cursors_and_manual_generations() {
    let fixture = Fixture::new();
    let storage = fixture.open("writer");
    storage
        .create(
            "demo",
            &ProjectionSchema {
                name: "target".into(),
                columns: vec![
                    ProjectionColumn {
                        name: "value".into(),
                        kind: ProjectionType::String,
                        nullable: false,
                    },
                    ProjectionColumn {
                        name: "missing".into(),
                        kind: ProjectionType::Bool,
                        nullable: false,
                    },
                ],
            },
        )
        .expect("target");
    for name in ["alpha", "bravo"] {
        let mut view = incremental(name);
        view.target = ViewTarget::To("target".into());
        storage
            .create_view("demo", &view, false, || Ok(vec![0]))
            .expect("add");
    }
    publish(&storage, 0, &["ok"], 2).expect("two writes");
    storage
        .append(
            "demo",
            "target",
            2,
            &ProjectionBatch {
                columns: vec!["missing".into(), "value".into()],
                rows: vec![vec![V::Bool(true), V::String("direct".into())]],
            },
        )
        .expect("manual");
    let reader = fixture.open("reopen");
    reader.load_views(1).expect("load");
    publish(&reader, 0, &["ok"], 2).expect("both skipped");
    assert!(
        reader
            .views
            .list("demo")
            .expect("views")
            .iter()
            .all(|view| view.next_offsets == [1])
    );
    assert_eq!(
        reader
            .sql("demo", "SELECT * FROM target LIMIT 10")
            .expect("target")
            .rows,
        vec![
            vec![V::String("ok".into()), V::Bool(false)],
            vec![V::String("ok".into()), V::Bool(false)],
            vec![V::String("direct".into()), V::Bool(true)],
        ]
    );
    assert!(
        reader
            .sql("demo", "SELECT missing FROM alpha LIMIT 1")
            .is_err()
    );
    assert!(
        reader
            .sql("demo", "SELECT * FROM alpha WHERE missing=false LIMIT 1")
            .is_err()
    );
}

#[test]
fn only_recovery_reports_a_failed_cursor_write_for_another_tenant() {
    let fixture = Fixture::new();
    let storage = fixture.open("writer");
    storage
        .create_view("other", &incremental("copy"), false, || Ok(vec![0]))
        .expect("view");
    let partition = TopicPartition::new(crate::LOGS_TOPIC_ID, LogicalPartitionId::new(0));
    let ack = NativePartitionAck {
        topic_partition: partition,
        first_offset: 0,
        last_offset: 0,
    };
    let event = OtlpLogEvent {
        timestamp_unix_nanos: 1,
        message: "private".into(),
        severity_number: 1,
        ..Default::default()
    };
    let envelope = crate::prepare_log_envelope("demo", &[event]).expect("envelope");
    let dispatch = storage.dispatch(partition).expect("dispatch");
    let busy = storage.writer().expect("reserve publication slot");
    dispatch
        .encoded(ack, &envelope.encode().expect("encode"))
        .expect("unrelated insert");
    assert_eq!(dispatch.next_from(0).expect("still behind"), Some(0));
    let error = dispatch
        .replay(ack, &envelope)
        .expect_err("cursor publication blocked");
    assert!(
        error.to_string().contains("publication in progress"),
        "{error}"
    );
    drop(busy);
    dispatch.replay(ack, &envelope).expect("resume");
    drop(dispatch);
    let reopened = fixture.open("reopen");
    reopened.load_views(1).expect("load");
    let view = reopened.views.list("other").expect("other").remove(0);
    assert_eq!(view.next_offsets, [1]);
    assert_eq!(view.target, ProjectionVersion::default());
    assert!(view.last_error.is_none());
}

#[test]
fn trigger_reuses_only_its_bound_schema_until_reopen() {
    let fixture = Fixture::new();
    let storage = fixture.open("writer");
    storage
        .create_view("demo", &incremental("copy"), false, || Ok(vec![0]))
        .expect("view");
    let counter = &fixture.backend.schema_requests;
    let first = counter.load(Ordering::Relaxed);
    assert!(first > 0);
    publish(&storage, 0, &["one"], 3).expect("selected");
    publish(&storage, 1, &["no"], 0).expect("filtered");
    publish(&storage, 2, &["two"], 3).expect("selected");
    assert_eq!(
        counter.load(Ordering::Relaxed) - first,
        0,
        "schema requests during three inserts"
    );
    drop(storage);
    let writer = fixture.open("restarted");
    writer.load_views(1).expect("bind once after restart");
    let rebound = counter.load(Ordering::Relaxed);
    assert!(rebound > first);
    publish(&writer, 3, &["three"], 3).expect("after restart");
    assert_eq!(counter.load(Ordering::Relaxed), rebound);
    assert_eq!(
        writer
            .sql("demo", "SELECT value FROM copy LIMIT 5")
            .expect("stored")
            .rows,
        ["one", "two", "three"].map(|s| vec![V::String(s.into())])
    );
    assert!(counter.load(Ordering::Relaxed) > rebound);
}

#[test]
fn distinct_and_the_result_share_one_byte_allowance() {
    let fixture = Fixture::new();
    let mut storage = fixture.open("writer");
    let mut view = incremental("unique");
    view.distinct = true;
    view.limit = Some(2);
    storage
        .create_view("demo", &view, false, || Ok(vec![0]))
        .expect("view");
    let normal = storage.work.max_winner_bytes;
    // Two short DISTINCT keys and their index alone fit under 640 bytes.
    // The two output rows alone fit too, but they must coexist.
    storage.work.max_winner_bytes = 640;
    let error = publish(&storage, 0, &["a", "a", "b"], 3).expect_err("combined limit");
    assert!(error.to_string().contains("capacity"), "{error}");
    let status = storage.views.list("demo").expect("status").remove(0);
    assert_eq!(status.next_offsets, [0]);
    assert_eq!(status.target.rows, 0);
    storage.work.max_winner_bytes = normal;
    publish(&storage, 0, &["a", "a", "b"], 3).expect("same block");
    let status = storage.views.list("demo").expect("status").remove(0);
    assert_eq!(status.next_offsets, [3]);
    assert_eq!(status.target.rows, 2);
    assert!(status.last_error.is_none());
}

#[test]
fn external_defaults_and_retained_text_share_the_winner_limit() {
    let fixture = Fixture::new();
    let mut storage = fixture.open("writer");
    let mut target = ProjectionSchema {
        name: "wide".into(),
        columns: vec![ProjectionColumn {
            name: "value".into(),
            kind: ProjectionType::String,
            nullable: false,
        }],
    };
    target.columns.extend((0..19).map(|i| ProjectionColumn {
        name: format!("flag{i}"),
        kind: ProjectionType::Bool,
        nullable: false,
    }));
    storage.create("demo", &target).expect("target");
    let mut view = incremental("copy");
    view.target = ViewTarget::To(target.name.clone());
    storage
        .create_view("demo", &view, false, || Ok(vec![0]))
        .expect("view");

    let text = "x".repeat(650);
    let bytes = size_of::<Vec<V>>() + target.columns.len() * size_of::<V>() + text.len();
    storage.work.max_winner_bytes = bytes - 1;
    let error = publish(&storage, 0, &[&text], 1).expect_err("expanded output too large");
    assert!(
        error
            .to_string()
            .contains("target rows exceed winner capacity"),
        "{error}"
    );
    let failed = storage.views.list("demo").expect("status").remove(0);
    assert_eq!((failed.target.rows, failed.next_offsets), (0, vec![0]));

    storage.work.max_winner_bytes = bytes;
    publish(&storage, 0, &[&text], 1).expect("exact fit");
    let status = storage.views.list("demo").expect("status").remove(0);
    assert_eq!((status.target.rows, status.next_offsets), (1, vec![1]));
    assert!(status.last_error.is_none());
}

#[test]
fn cursor_metadata_is_admitted_before_owned_object_creation() {
    let fixture = Fixture::new();
    let storage = fixture.open("writer");
    let before = storage.stats();
    assert!(
        storage
            .create_view("demo", &incremental("too_wide"), false, || Ok(vec![
                0;
                4096
            ]))
            .is_err()
    );
    assert_eq!(storage.stats().put_requests, before.put_requests);
    assert_eq!(storage.stats().compare_and_swaps, before.compare_and_swaps);
    assert!(storage.views.list("demo").expect("empty").is_empty());
}
