//! Fault only the directory CAS. ATTACH must first publish its target cursor.

use super::*;
use crate::TelemetryObjectStore;

const SELECT: &str = "SELECT * FROM copy LIMIT 8";

fn uncertain(f: &Fixture, committed: bool) {
    let faults = &f.backend.directory;
    if committed {
        faults.lose_ack.store(true, Ordering::Relaxed);
        faults.fail_get.store(true, Ordering::Relaxed);
    } else {
        f.backend.fail_directory.store(true, Ordering::Relaxed);
        faults.fail_head.store(true, Ordering::Relaxed);
    }
}

fn restore(f: &Fixture, writer: &Storage, offset: u64) {
    let faults = &f.backend.directory;
    assert!(!faults.lose_ack.load(Ordering::Relaxed));
    assert!(!f.backend.fail_directory.load(Ordering::Relaxed));
    assert!(publish(writer, offset, &["blocked"], 2).is_err());
    assert!(writer.views.temporary().is_err());
    assert!(writer.views.schema_change("demo", "other").is_err());
    faults.fail_head.store(false, Ordering::Relaxed);
    faults.fail_get.store(false, Ordering::Relaxed);
}

fn insert(f: &Fixture, writer: &Storage, offset: u64, message: &str) {
    publish(writer, offset, &[message], 2).expect("first delivery");
    let calls = &f.backend.directory.operations;
    let count = calls.load(Ordering::Relaxed);
    let before = writer.stats();
    publish(writer, offset, &[message], 2).expect("replay");
    assert_eq!(writer.stats().put_requests, before.put_requests);
    assert_eq!(writer.stats().compare_and_swaps, before.compare_and_swaps);
    assert_eq!(calls.load(Ordering::Relaxed), count);
}

fn rows(storage: &Storage, start: u64, next: u64, messages: &[&str]) {
    let status = storage.views.list("demo").expect("status");
    assert_eq!(status.len(), 1);
    assert_eq!(status[0].activation_offsets, [start]);
    assert_eq!(status[0].next_offsets, [next]);
    assert_eq!(status[0].target.rows, messages.len() as u64);
    assert!(status[0].last_error.is_none());
    let expected: Vec<_> = messages
        .iter()
        .map(|&s| vec![V::String(s.into())])
        .collect();
    assert_eq!(storage.sql("demo", SELECT).expect("rows").rows, expected);
}

fn initial(f: &Fixture) -> Storage {
    let storage = f.open("writer");
    storage
        .create_view("demo", &incremental("copy"), false, || Ok(vec![0]))
        .expect("create");
    insert(f, &storage, 0, "before");
    storage
}

fn modify(committed: bool) {
    let f = Fixture::new();
    let writer = initial(&f);
    let mut query = ProjectionSelect::from(&incremental("copy"));
    // The replacement filters the next two rows while advancing their
    // offsets. Both definitions still emit a later row at severity three.
    query.filters[0].value = V::Int32(3);
    uncertain(&f, committed);
    writer
        .modify_view("demo", "copy", query, |_| Ok(vec![1]))
        .expect_err("unknown outcome");
    restore(&f, &writer, 1);
    insert(&f, &writer, 1, "decision");
    let mut expected = vec!["before"];
    if !committed {
        expected.push("decision");
    }
    rows(&writer, 0, 2, &expected);
    drop(writer);
    let owner = f.open("restart");
    owner.load_views(1).expect("restart");
    insert(&f, &owner, 2, "after");
    if !committed {
        expected.push("after");
    }
    rows(&owner, 0, 3, &expected);
    publish(&owner, 3, &["included"], 3).expect("matching row");
    expected.push("included");
    rows(&owner, 0, 4, &expected);
}

#[test]
fn lost_modify_response_applies_only_the_replacement_to_the_next_block() {
    modify(true);
}

#[test]
fn rejected_modify_keeps_the_prior_query_and_source_offset() {
    modify(false);
}

fn lifecycle(attach: bool, permanent: bool, committed: bool) {
    let f = Fixture::new();
    let writer = initial(&f);
    let boundary = if attach {
        writer
            .detach_view("demo", "copy", permanent, false, |_| Ok(vec![1]))
            .expect("detach");
        insert(&f, &writer, 1, "gap");
        2
    } else {
        1
    };
    uncertain(&f, committed);
    let edit = if attach {
        writer.attach_view("demo", "copy", false, |_| Ok(vec![boundary]))
    } else {
        writer.detach_view("demo", "copy", permanent, false, |_| Ok(vec![boundary]))
    };
    edit.expect_err("unknown outcome");
    restore(&f, &writer, boundary);
    insert(&f, &writer, boundary, "decision");
    let active = attach == committed;
    let mut next = boundary + 1;
    let mut start = if attach { boundary } else { 0 };
    let mut expected = vec!["before"];
    if active {
        expected.push("decision");
        rows(&writer, start, next, &expected);
    } else {
        assert!(writer.views.list("demo").expect("detached").is_empty());
        assert!(writer.open("demo", "copy").is_err());
    }
    drop(writer);

    let owner = f.open("restart");
    owner.load_views(1).expect("restart");
    let temporary = owner.views.temporary().expect("restart activations");
    assert_eq!(temporary.len(), usize::from(!active && !permanent));
    for (tenant, name) in temporary {
        owner
            .attach_view(&tenant, &name, false, |_| Ok(vec![next]))
            .expect("restore temporary");
        start = next;
    }
    if !active && permanent {
        assert!(owner.views.list("demo").expect("permanent").is_empty());
        insert(&f, &owner, next, "still detached");
        next += 1;
        owner
            .attach_view("demo", "copy", false, |_| Ok(vec![next]))
            .expect("manual attach");
        start = next;
    }
    insert(&f, &owner, next, "after");
    expected.push("after");
    rows(&owner, start, next + 1, &expected);
    let fresh = f.open("reader");
    fresh.load_views(1).expect("durable trigger");
    rows(&fresh, start, next + 1, &expected);
}

#[test]
fn lost_detach_response_suspends_the_trigger_until_the_correct_restart_or_attach() {
    for permanent in [false, true] {
        lifecycle(false, permanent, true);
    }
}

#[test]
fn rejected_detach_keeps_the_trigger_active_for_both_modes() {
    for permanent in [false, true] {
        lifecycle(false, permanent, false);
    }
}

#[test]
fn lost_attach_response_activates_at_the_prepared_cursor_for_both_modes() {
    for permanent in [false, true] {
        lifecycle(true, permanent, true);
    }
}

#[test]
fn rejected_attach_keeps_the_updated_target_cursor_hidden_for_both_modes() {
    for permanent in [false, true] {
        lifecycle(true, permanent, false);
    }
}

#[test]
fn a_delayed_attach_must_win_before_the_first_recovered_source_commit() {
    for wins in [false, true] {
        let f = Fixture::new();
        let writer = initial(&f);
        writer
            .detach_view("demo", "copy", true, false, |_| Ok(vec![1]))
            .expect("detach");
        insert(&f, &writer, 1, "gap");
        let faults = &f.backend.directory;
        faults.defer.store(true, Ordering::Relaxed);
        faults.fail_head.store(true, Ordering::Relaxed);
        writer
            .attach_view("demo", "copy", false, |_| Ok(vec![2]))
            .expect_err("unknown");
        restore(&f, &writer, 2);
        faults.win_race.store(wins, Ordering::Relaxed);
        insert(&f, &writer, 2, "decision");
        if wins {
            rows(&writer, 2, 3, &["before", "decision"]);
        } else {
            assert!(matches!(
                f.backend.finish_directory(),
                Err(TelemetryError::StaleCatalog { .. })
            ));
            writer
                .attach_view("demo", "copy", false, |_| Ok(vec![3]))
                .expect("new activation");
            insert(&f, &writer, 3, "after");
            rows(&writer, 3, 4, &["before", "after"]);
        }
    }
}

#[test]
fn a_selected_populate_survives_restart_before_the_lost_response_is_resolved() {
    let f = Fixture::new();
    let writer = f.open("writer");
    let batch = ProjectionBatch {
        columns: vec!["value".into()],
        rows: vec![vec![V::String("history".into())]],
    };
    uncertain(&f, true);
    writer
        .create_with_rows(
            "demo",
            &incremental("copy"),
            false,
            || Ok(vec![1]),
            Some(batch),
        )
        .expect_err("unknown");
    assert!(writer.views.list("demo").is_err());
    drop(writer);
    f.backend.directory.fail_get.store(false, Ordering::Relaxed);
    let restored = f.open("restart");
    restored.load_views(1).expect("selected definition");
    insert(&f, &restored, 1, "next");
    rows(&restored, 1, 2, &["history", "next"]);
}

#[test]
fn temporary_restart_reservation_can_rule_out_a_wider_recovery_fence() {
    let f = Fixture::new();
    let mut writer = f.open("writer");
    let mut view = incremental("copy");
    view.filters[0] = ProjectionFilter {
        column: "message".into(),
        op: ProjectionOp::Eq,
        value: V::String("x".repeat(8192)),
    };
    for _ in 0..3 {
        writer
            .create_view("demo", &view, false, || Ok(vec![0]))
            .expect("create");
        writer.drop_view("demo", "copy", false).expect("drop");
    }
    writer
        .create_view("demo", &view, false, || Ok(vec![0]))
        .expect("revision 7");
    writer
        .detach_view("demo", "copy", false, false, |_| Ok(vec![0]))
        .expect("revision 8");
    let head = f
        .backend
        .head(fixture::DIRECTORY)
        .expect("metadata")
        .expect("directory");
    // At revision 8 the offset can grow by 19 digits and restart stays at
    // one digit. A fence at revision 9 would force a two-digit restart.
    writer.work.max_control_object_bytes = head.bytes as usize + 19;
    let faults = &f.backend.directory;
    faults.defer.store(true, Ordering::Relaxed);
    faults.fail_head.store(true, Ordering::Relaxed);
    let start = u64::MAX - 1;
    writer
        .attach_view("demo", "copy", false, |_| Ok(vec![start]))
        .expect_err("unknown");
    faults.fail_head.store(false, Ordering::Relaxed);
    let selected = writer
        .views
        .list("demo")
        .expect("only the bounded ATTACH fits");
    assert_eq!(selected.len(), 1);
    assert_eq!(selected[0].activation_offsets, [start]);
    assert_eq!(selected[0].next_offsets, [start]);
    assert!(matches!(
        f.backend.finish_directory(),
        Err(TelemetryError::StaleCatalog { .. })
    ));
    let fresh = f.open("reader");
    fresh.load_views(1).expect("restart");
    assert_eq!(fresh.views.list("demo").expect("durable"), selected);
}
