//! Exercise both sides of a lost directory response with the same source owner.

use super::*;
use crate::TelemetryObjectStore;

fn partition() -> TopicPartition {
    TopicPartition::new(crate::LOGS_TOPIC_ID, LogicalPartitionId::new(0))
}

fn healthy_block(fixture: &Fixture, storage: &Storage, offset: u64, active: bool) {
    let before = storage.stats();
    assert_eq!(
        storage.dispatch(partition()).expect("dispatch").active(),
        active
    );
    assert_eq!(storage.stats(), before);
    let calls = &fixture.backend.directory.operations;
    let count = calls.load(Ordering::Relaxed);
    publish(storage, offset, &["healthy"], 2).expect("normal block");
    assert_eq!(calls.load(Ordering::Relaxed), count);
}

#[test]
fn lost_create_and_failed_head_block_dispatch_and_ddl_until_confirmed() {
    let fixture = Fixture::new();
    let storage = fixture.open("writer");
    let view = incremental("copy");
    let faults = &fixture.backend.directory;
    fixture.backend.lose_ack.store(true, Ordering::Relaxed);
    faults.fail_head.store(true, Ordering::Relaxed);
    assert!(
        storage
            .create_view("demo", &view, false, || Ok(vec![4]))
            .is_err()
    );
    assert!(storage.dispatch(partition()).is_err());
    assert!(storage.views.next(partition()).is_err());
    assert!(storage.views.is_empty().is_err());
    assert!(storage.views.check_target("demo", "copy").is_err());
    assert!(storage.drop_view("demo", "copy", true).is_err());

    faults.fail_head.store(false, Ordering::Relaxed);
    publish(&storage, 4, &["first"], 2).expect("recover at activation");
    assert!(
        !storage
            .create_view("demo", &view, true, || panic!("already present"))
            .expect("retry")
    );
    healthy_block(&fixture, &storage, 5, true);
    let reader = fixture.open("reader");
    reader.load_views(1).expect("reopen");
    let status = reader.views.list("demo").expect("durable");
    assert_eq!(status, storage.views.list("demo").expect("live"));
    assert_eq!(status[0].next_offsets, [6]);
    assert_eq!(
        reader
            .sql("demo", "SELECT * FROM copy LIMIT 3")
            .expect("rows")
            .rows,
        ["first", "healthy"].map(|s| vec![V::String(s.into())])
    );
}

#[test]
fn lost_drop_and_failed_get_preserve_sibling_error_and_external_rows() {
    let fixture = Fixture::new();
    let storage = fixture.open("writer");
    storage
        .create(
            "demo",
            &ProjectionSchema {
                name: "external".into(),
                columns: vec![ProjectionColumn {
                    name: "value".into(),
                    kind: ProjectionType::String,
                    nullable: false,
                }],
            },
        )
        .expect("target");
    let mut dropped = incremental("bravo");
    dropped.target = ViewTarget::To("external".into());
    for view in [incremental("alpha"), dropped.clone()] {
        storage
            .create_view("demo", &view, false, || Ok(vec![0]))
            .expect("create");
    }
    publish(&storage, 0, &["initial"], 2).expect("start");
    fixture.backend.fail_page.store(true, Ordering::Relaxed);
    assert!(publish(&storage, 1, &["partial"], 2).is_err());
    let before = storage.views.list("demo").expect("partial result");
    assert!(before[0].last_error.is_some());
    assert_eq!(before[0].next_offsets, [1]);
    assert_eq!(before[1].next_offsets, [2]);

    let faults = &fixture.backend.directory;
    fixture.backend.lose_ack.store(true, Ordering::Relaxed);
    faults.fail_get.store(true, Ordering::Relaxed);
    assert!(storage.drop_view("demo", "bravo", false).is_err());
    assert!(storage.views.list("demo").is_err());
    assert!(storage.dispatch(partition()).is_err());
    assert!(
        storage
            .create_view("demo", &dropped, true, || panic!("uncertain"))
            .is_err()
    );

    faults.fail_get.store(false, Ordering::Relaxed);
    assert!(
        !storage
            .drop_view("demo", "bravo", true)
            .expect("retry drop")
    );
    assert_eq!(storage.views.list("demo").expect("sibling"), before[..1]);
    publish(&storage, 1, &["partial"], 2).expect("retry sibling");
    healthy_block(&fixture, &storage, 2, true);
    let reader = fixture.open("reader");
    reader.load_views(1).expect("reopen");
    let status = reader.views.list("demo").expect("durable");
    assert_eq!(status, storage.views.list("demo").expect("live"));
    assert_eq!(status.len(), 1);
    assert_eq!(status[0].next_offsets, [3]);
    assert_eq!(status[0].target.rows, 3);
    assert!(status[0].last_error.is_none());
    assert_eq!(
        reader
            .sql("demo", "SELECT * FROM external LIMIT 4")
            .expect("surviving target")
            .rows,
        ["initial", "partial"].map(|s| vec![V::String(s.into())])
    );
}

#[test]
fn absent_directory_is_fenced_before_a_timed_out_first_create_can_land() {
    let fixture = Fixture::new();
    let storage = fixture.open("writer");
    let faults = &fixture.backend.directory;
    faults.defer.store(true, Ordering::Relaxed);
    faults.fail_head.store(true, Ordering::Relaxed);
    let view = incremental("copy");
    assert!(
        storage
            .create_view("demo", &view, false, || Ok(vec![0]))
            .is_err()
    );
    faults.fail_head.store(false, Ordering::Relaxed);
    assert!(
        !storage
            .dispatch(partition())
            .expect("fence first write")
            .active()
    );
    assert!(matches!(
        fixture.backend.finish_directory(),
        Err(TelemetryError::StaleCatalog { .. })
    ));
    healthy_block(&fixture, &storage, 0, false);
    let reader = fixture.open("reader");
    reader.load_views(1).expect("empty revision");
    assert!(reader.views.is_empty().expect("no late trigger"));
    storage
        .create_view("demo", &view, true, || Ok(vec![1]))
        .expect("new activation");
    healthy_block(&fixture, &storage, 1, true);
    let status = storage.views.list("demo").expect("selected");
    assert_eq!(status[0].target.rows, 1);
    assert_eq!(status[0].next_offsets, [2]);
}

#[test]
fn unchanged_directory_and_lost_fence_response_keep_the_previous_cursor() {
    let fixture = Fixture::new();
    let storage = fixture.open("writer");
    storage
        .create_view("demo", &incremental("copy"), false, || Ok(vec![0]))
        .expect("create");
    publish(&storage, 0, &["initial"], 2).expect("first");
    let before = storage.views.list("demo").expect("cursor");
    let faults = &fixture.backend.directory;
    faults.defer.store(true, Ordering::Relaxed);
    faults.fail_head.store(true, Ordering::Relaxed);
    assert!(storage.drop_view("demo", "copy", false).is_err());
    faults.fail_head.store(false, Ordering::Relaxed);
    fixture.backend.lose_ack.store(true, Ordering::Relaxed);
    faults.fail_get.store(true, Ordering::Relaxed);
    assert!(storage.dispatch(partition()).is_err());
    assert!(matches!(
        fixture.backend.finish_directory(),
        Err(TelemetryError::StaleCatalog { .. })
    ));
    faults.fail_get.store(false, Ordering::Relaxed);
    assert_eq!(storage.views.list("demo").expect("fenced"), before);
    healthy_block(&fixture, &storage, 1, true);
    let reader = fixture.open("reader");
    reader.load_views(1).expect("reopen");
    let status = reader.views.list("demo").expect("durable");
    assert_eq!(status[0].target.rows, 2);
    assert_eq!(status[0].next_offsets, [2]);
}

#[test]
fn delayed_create_winning_the_conditional_race_applies_to_the_next_block() {
    let fixture = Fixture::new();
    let storage = fixture.open("writer");
    let faults = &fixture.backend.directory;
    faults.defer.store(true, Ordering::Relaxed);
    faults.fail_head.store(true, Ordering::Relaxed);
    assert!(
        storage
            .create_view("demo", &incremental("copy"), false, || Ok(vec![0]))
            .is_err()
    );
    faults.fail_head.store(false, Ordering::Relaxed);
    faults.win_race.store(true, Ordering::Relaxed);
    publish(&storage, 0, &["winner"], 2).expect("adopt late commit");
    let status = storage.views.list("demo").expect("active");
    assert_eq!(status[0].target.rows, 1);
    assert_eq!(status[0].next_offsets, [1]);
}

#[test]
fn wider_revision_at_control_limit_retries_only_the_bounded_edit() {
    let fixture = Fixture::new();
    let mut storage = fixture.open("writer");
    let view = incremental("copy");
    for _ in 0..4 {
        storage
            .create_view("demo", &view, false, || Ok(vec![0]))
            .expect("create");
        storage.drop_view("demo", "copy", false).expect("drop");
    }
    storage
        .create_view("demo", &view, false, || Ok(vec![0]))
        .expect("revision 9");
    let bytes = || {
        storage
            .objects
            .head(fixture::DIRECTORY)
            .expect("head")
            .expect("directory")
            .bytes as usize
    };
    storage.work.max_control_object_bytes = bytes();
    let faults = &fixture.backend.directory;
    faults.defer.store(true, Ordering::Relaxed);
    faults.fail_head.store(true, Ordering::Relaxed);
    assert!(storage.drop_view("demo", "copy", false).is_err());
    faults.fail_head.store(false, Ordering::Relaxed);
    assert!(storage.views.is_empty().expect("revision 10"));
    assert!(bytes() < storage.work.max_control_object_bytes);
    assert!(matches!(
        fixture.backend.finish_directory(),
        Err(TelemetryError::StaleCatalog { .. })
    ));
}
