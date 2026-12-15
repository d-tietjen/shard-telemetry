//! Exercise cancellation and ambiguous replies at real immutable object
//! boundaries. Manually step the same per-store scheduler for deterministic
//! faults, including a writer racing a blocked source read.

use super::*;
use std::sync::atomic::AtomicBool;

mod controls;
mod first;
mod retirement;
mod schedule;
mod scheduler;

const READ: &str = "SELECT n FROM selected ORDER BY n LIMIT 32";

fn setup(storage: &Storage) {
    setup_source(storage, false);
}

fn setup_source(storage: &Storage, self_read: bool) {
    let mut schedule = RefreshSchedule::new(RefreshEvery::Seconds(86_400));
    if self_read {
        schedule.columns.push(schema().columns.remove(0));
    }
    configure_source(storage, &schedule, &[1, 2], self_read);
}

fn configure(storage: &Storage, schedule: &RefreshSchedule, seed: &[i64]) {
    configure_source(storage, schedule, seed, false);
}

fn configure_source(storage: &Storage, schedule: &RefreshSchedule, seed: &[i64], self_read: bool) {
    storage.create("demo", &schema()).expect("schema");
    if !seed.is_empty() {
        storage
            .append("demo", "Events", 0, &rows(seed))
            .expect("source");
    }
    let view = scheduled_view(self_read);
    storage
        .create_scheduled("demo", &view, schedule, false, || Ok(()))
        .expect("definition");
}

fn scheduled_view(self_read: bool) -> MaterializedView<ViewSource> {
    MaterializedView {
        name: "selected".into(),
        target: ViewTarget::MergeTree { order_by: vec![] },
        source: ViewSource::Tables {
            left: ViewTable::named(if self_read { "selected" } else { "Events" }),
            join: None,
        },
        columns: vec![ViewColumn::key("n")],
        filters: vec![],
        distinct: false,
        order_by: vec![],
        limit: None,
    }
}

#[test]
fn refresh_rejects_oversized_declarations_before_catalog_access() {
    let f = Fixture::new();
    let writer = f.open("writer");
    let view = scheduled_view(true);
    let mut schedule = RefreshSchedule::new(RefreshEvery::Seconds(86_400));
    let mut wide = schema().columns.remove(0);
    wide.name = "n".repeat(MAX_NAME + 1);
    let before = writer.stats();
    for columns in [
        vec![schema().columns.remove(0); MAX_COLUMNS + 1],
        vec![wide],
    ] {
        schedule.columns = columns;
        let error = writer
            .create_scheduled("demo", &view, &schedule, false, || panic!("invalid view"))
            .expect_err("invalid declaration");
        assert!(error.to_string().contains("projection"), "{error}");
        assert_eq!(writer.stats(), before);
    }
}

fn step(storage: &Storage, store: &crate::DurableTelemetryStore) {
    assert_eq!(
        storage
            .run_refresh(store, &mut 0, &AtomicBool::new(false))
            .expect("scheduler"),
        Some(0)
    );
}

// The delayed request retains its original conditional token and bytes.
// Shorten only the matching transaction's recorded deadline.
fn expire_pending(f: &Fixture, current: &str, candidate: &[u8]) -> (String, Vec<String>) {
    use crate::TelemetryObjectStore;
    use serde_json::Value;
    let backend = &f.backend;
    let namespace = current.strip_suffix("/CURRENT").expect("namespace");
    let pending = format!("{namespace}/PENDING");
    let marker = backend.head(&pending).expect("probe").expect("PENDING");
    let mut staged: Value =
        serde_json::from_slice(&backend.get(&pending, marker.bytes).expect("ownership"))
            .expect("PENDING");
    let pointer: Value = serde_json::from_slice(candidate).expect("candidate");
    assert_eq!(staged["target_root_key"], pointer["root_key"]);
    staged["reclaim_after_unix_millis"] = 1.into();
    backend
        .compare_and_swap(
            &pending,
            Some(&marker.version_token),
            &serde_json::to_vec(&staged).expect("expire"),
        )
        .expect("expire after dispatch");
    let owned: Vec<String> =
        serde_json::from_value(staged["owned_objects"].take()).expect("exact keys");
    (pending, owned)
}

fn request(storage: &Storage) {
    storage
        .views
        .request_refresh("demo", "selected")
        .expect("request");
}

fn check(storage: &Storage, expected: &[i64], generation: u64) {
    let selected = storage.sql("demo", READ).expect("read");
    assert_eq!(selected.version.generation, generation);
    assert_eq!(
        selected.rows,
        expected
            .iter()
            .map(|&n| vec![V::Int64(n)])
            .collect::<Vec<_>>()
    );
}

#[test]
fn refresh_recovers_after_losing_a_later_fence_reply() {
    retry_interrupted_recovery(Interruption::Reply);
}

#[test]
fn refresh_recovers_after_a_failed_staged_delete() {
    retry_interrupted_recovery(Interruption::Delete);
}

#[test]
fn refresh_rejects_another_fence_on_the_same_result() {
    retry_interrupted_recovery(Interruption::OtherWriter);
}

enum Interruption {
    Reply,
    Delete,
    OtherWriter,
}

fn retry_interrupted_recovery(interruption: Interruption) {
    use crate::TelemetryObjectStore;
    let f = Fixture::new();
    let store = f.source();
    let writer = f.open("writer");
    setup(&writer);
    step(&writer, &store);
    let reader = f.open("reader");
    reader.load_views(1).expect("discover");
    let pin = selected(&reader);
    writer
        .append("demo", "Events", 1, &rows(&[3]))
        .expect("new input");
    let backend = &f.backend;
    let (send, receive) = channel();
    *backend.defer_selection.lock().expect("arm") = Some(send);
    request(&writer);
    step(&writer, &store);
    assert!(writer.views.wait_refresh("demo", "selected").is_err());
    let (current, previous, candidate) = receive.try_recv().expect("replacement dispatched");
    let previous = previous.expect("existing selection");
    let (pending, owned) = expire_pending(&f, &current, &candidate);
    let fault = match interruption {
        Interruption::Delete => &backend.fail_payload_delete,
        _ => &backend.lose_ack,
    };
    fault.store(true, Ordering::Relaxed);
    request(&writer);
    step(&writer, &store);
    assert!(writer.views.wait_refresh("demo", "selected").is_err());
    assert!(!fault.load(Ordering::Relaxed));
    assert!(backend.head(&pending).expect("pending").is_some());
    check(&reader, &[1, 2], 1);
    assert!(matches!(
        backend.compare_and_swap(&current, Some(&previous), &candidate),
        Err(TelemetryError::StaleCatalog { .. })
    ));

    if matches!(interruption, Interruption::OtherWriter) {
        let meta = backend.head(&current).expect("probe").expect("fence");
        let bytes = backend.get(&current, meta.bytes).expect("read fence");
        let mut other: serde_json::Value = serde_json::from_slice(&bytes).expect("pointer");
        let nonce = other["fence"].as_str().expect("nonce");
        let digit = if nonce.starts_with('0') { "1" } else { "0" };
        other["fence"] = digit.repeat(32).into();
        backend
            .compare_and_swap(
                &current,
                Some(&meta.version_token),
                &serde_json::to_vec(&other).expect("encode"),
            )
            .expect("another owner");
        let installed = backend
            .head(&current)
            .expect("new metadata")
            .expect("fence");
        let pending_meta = backend.head(&pending).expect("pending");
        let before = writer.stats();
        request(&writer);
        step(&writer, &store);
        let error = writer
            .views
            .wait_refresh("demo", "selected")
            .expect_err("changed owner");
        assert!(error.to_string().contains("outside its owner"), "{error}");
        assert_eq!(writer.stats().delete_requests, before.delete_requests);
        assert_eq!(writer.stats().put_requests, before.put_requests);
        assert_eq!(backend.head(&current).expect("unchanged"), Some(installed));
        assert_eq!(backend.head(&pending).expect("unclaimed"), pending_meta);
        check(&reader, &[1, 2], 1);
        return;
    }

    // A new transaction must see the latest inputs. The old one can no
    // longer win even if cleanup stopped directly after the fence.
    writer
        .append("demo", "Events", 2, &rows(&[4]))
        .expect("further input");
    request(&writer);
    step(&writer, &store);
    let result = writer
        .views
        .wait_refresh("demo", "selected")
        .expect("retry in place");
    assert_eq!(result.generation, 2);
    check(&reader, &[1, 2, 3, 4], 2);
    assert_eq!(
        pin.select_sql(READ).expect("old pin").rows,
        [vec![V::Int64(1)], vec![V::Int64(2)]]
    );
    for key in owned {
        assert!(backend.head(&key).expect("reclaimed").is_none(), "{key}");
    }
}

#[test]
fn refresh_cancelled_during_upload_failed_page_and_lost_reply_preserve_complete_results() {
    let fixture = Fixture::new();
    let store = fixture.source();
    let storage = fixture.open("writer");
    setup(&storage);
    step(&storage, &store);
    let reader = fixture.open("reader");
    reader.load_views(1).expect("directory");
    let pin = reader.open("demo", "selected").expect("initial pin");
    check(&reader, &[1, 2], 1);
    storage
        .append("demo", "Events", 1, &rows(&[3, 4]))
        .expect("future input");
    request(&storage);
    let (sent, pause) = channel();
    let (release, wait) = channel();
    *fixture.backend.pause_upload.lock().expect("hook") = Some((sent, wait));
    std::thread::scope(|scope| {
        let running = scope.spawn(|| step(&storage, &store));
        pause
            .recv_timeout(Duration::from_secs(10))
            .expect("root uploaded");
        check(&reader, &[1, 2], 1);
        assert!(
            storage
                .views
                .cancel_refresh("demo", "selected")
                .expect("cancel")
        );
        release.send(()).expect("finish");
        running.join().expect("settled");
    });
    let error = storage
        .views
        .wait_refresh("demo", "selected")
        .expect_err("cancelled");
    assert!(error.to_string().contains("cancelled"), "{error}");
    check(&reader, &[1, 2], 1);
    fixture.backend.fail_page.store(true, Ordering::Relaxed);
    request(&storage);
    step(&storage, &store);
    assert!(storage.views.wait_refresh("demo", "selected").is_err());
    check(&reader, &[1, 2], 1);
    assert_eq!(
        std::fs::read_dir(&storage.spool).expect("staging").count(),
        0
    );
    drop(storage);
    let storage = fixture.open("restart");
    storage.load_views(1).expect("owner restart");
    assert!(storage.views.wait_refresh("demo", "selected").is_err());
    check(&storage, &[1, 2], 1);
    let (sent, pause) = channel();
    let (release, wait) = channel();
    *fixture.backend.pause.lock().expect("hook") = Some((sent, wait));
    fixture.backend.lose_ack.store(true, Ordering::Relaxed);
    request(&storage);
    std::thread::scope(|scope| {
        let running = scope.spawn(|| step(&storage, &store));
        pause
            .recv_timeout(Duration::from_secs(10))
            .expect("about to CAS");
        check(&reader, &[1, 2], 1);
        assert!(
            !storage
                .views
                .cancel_refresh("demo", "selected")
                .expect("selection started")
        );
        release.send(()).expect("select");
        running.join().expect("settled");
    });
    assert_eq!(
        storage
            .views
            .wait_refresh("demo", "selected")
            .expect("lost ACK recovered")
            .generation,
        2
    );
    assert!(!fixture.backend.lose_ack.load(Ordering::Relaxed));
    check(&reader, &[1, 2, 3, 4], 2);
    assert_eq!(
        pin.select_sql(READ).expect("old pin").rows,
        [vec![V::Int64(1)], vec![V::Int64(2)]]
    );
    let fresh = fixture.open("empty");
    fresh.load_views(1).expect("directory");
    check(&fresh, &[1, 2, 3, 4], 2);
    assert_eq!(
        fresh
            .views
            .wait_refresh("demo", "selected")
            .expect("stale error ignored")
            .generation,
        2
    );
}

#[test]
fn refresh_keeps_ingestion_and_readers_live_and_coalesces_manual_requests() {
    let fixture = Fixture::new();
    let store = fixture.source();
    let storage = fixture.open("writer");
    setup(&storage);
    step(&storage, &store);
    storage
        .append("demo", "Events", 1, &rows(&[3]))
        .expect("first insert");
    let (sent, pause) = channel();
    let (release, wait) = channel();
    *fixture.backend.pause_payload.lock().expect("hook") = Some((sent, wait));
    request(&storage);
    std::thread::scope(|scope| {
        let running = scope.spawn(|| step(&storage, &store));
        pause
            .recv_timeout(Duration::from_secs(10))
            .expect("source read in flight");
        check(&storage, &[1, 2], 1);
        let before = storage.stats();
        let error = storage
            .optimize_view("demo", "selected")
            .expect_err("shared replacement slot");
        assert!(error.to_string().contains("retry OPTIMIZE"), "{error}");
        assert_eq!(storage.stats(), before);
        let ack = storage
            .append("demo", "Events", 2, &rows(&[4, 5]))
            .expect("writer progressed");
        assert_eq!(ack.rows, 5);
        for _ in 0..10 {
            request(&storage);
        }
        release.send(()).expect("resume read");
        running.join().expect("settled");
    });
    check(&storage, &[1, 2, 3], 2);
    step(&storage, &store);
    check(&storage, &[1, 2, 3, 4, 5], 3);
    let next = storage
        .run_refresh(&store, &mut 0, &AtomicBool::new(false))
        .expect("idle");
    assert!(next.is_some_and(|at| at > 0));
    assert_eq!(
        storage
            .views
            .wait_refresh("demo", "selected")
            .expect("done")
            .generation,
        3
    );
}

fn selected(storage: &Storage) -> ProjectionSnapshot<'_> {
    storage.open("demo", "selected").expect("current")
}

fn retired(storage: &Storage) -> Vec<String> {
    selected(storage)
        .tier
        .root()
        .retired_objects
        .iter()
        .map(|e| e.object_key.clone())
        .collect()
}

#[test]
fn refresh_zero_grace_bounds_retirements_and_honors_independent_pins_after_restart() {
    use crate::TelemetryObjectStore;
    let f = Fixture::new();
    let store = f.source();
    let mut writer = f.open("writer");
    writer.config.max_retired_objects = 10;
    setup(&writer);
    step(&writer, &store);
    let reader = f.open("external");
    reader.load_views(1).expect("reader");
    let first = selected(&reader);
    let second = selected(&reader);
    let charge = first._slot.num_permits();
    assert!(charge > first._summing.as_ref().expect("lease").charge());
    let maximum = reader.work.max_control_object_bytes / charge;
    let mut pins = Vec::new();
    for _ in 2..maximum {
        pins.push(selected(&reader));
    }
    let Err(error) = reader.open("demo", "selected") else {
        panic!("snapshot capacity")
    };
    assert!(error.to_string().contains("capacity"), "{error}");
    eprintln!("refresh pin_bytes={charge} max_pins={maximum}");
    drop(pins);
    writer
        .append("demo", "Events", 1, &rows(&[3]))
        .expect("extra");
    request(&writer);
    step(&writer, &store);
    let original = retired(&writer);
    assert_eq!(original.len(), 5, "root, page, manifest and two artifacts");
    let all_present = || {
        original
            .iter()
            .all(|key| f.backend.head(key).expect("metadata").is_some())
    };
    assert!(all_present());
    drop(first);
    for generation in 3..=7 {
        request(&writer);
        step(&writer, &store);
        check(&writer, &[1, 2, 3], generation);
        assert_eq!(retired(&writer).len(), 10);
        assert!(all_present());
    }
    assert_eq!(
        second.select_sql(READ).expect("uncached old payload").rows,
        [vec![V::Int64(1)], vec![V::Int64(2)]]
    );
    drop(second);
    f.backend.fail_payload_delete.store(true, Ordering::Relaxed);
    request(&writer);
    step(&writer, &store);
    assert!(!f.backend.fail_payload_delete.load(Ordering::Relaxed));
    assert!(writer.views.wait_refresh("demo", "selected").is_err());
    check(&writer, &[1, 2, 3], 7);
    drop(writer);
    let writer = f.open("restart");
    writer
        .load_views(1)
        .expect("restart after interrupted retirement");
    request(&writer);
    step(&writer, &store);
    check(&writer, &[1, 2, 3], 8);
    assert_eq!(retired(&writer).len(), 5);
    assert!(
        original
            .iter()
            .all(|key| f.backend.head(key).expect("retired").is_none())
    );
    eprintln!(
        "refresh repeated_generations=8 keys_per_replacement=5 pinned_peak=10 after_release=5"
    );
}

#[test]
fn refresh_exhausted_grace_allowance_refuses_publication_before_deleting_old_keys() {
    use crate::TelemetryObjectStore;
    let f = Fixture::new();
    let store = f.source();
    let mut writer = f.open("writer");
    writer.config.max_retired_objects = 5;
    writer.config.retirement_grace = Duration::from_secs(3600);
    setup(&writer);
    step(&writer, &store);
    request(&writer);
    step(&writer, &store);
    let prior = retired(&writer);
    assert_eq!(prior.len(), 5);
    request(&writer);
    step(&writer, &store);
    let error = writer
        .views
        .wait_refresh("demo", "selected")
        .expect_err("capacity");
    assert!(error.to_string().contains("bound"), "{error}");
    check(&writer, &[1, 2], 2);
    assert_eq!(retired(&writer), prior);
    assert!(
        prior
            .iter()
            .all(|key| f.backend.head(key).expect("preserved").is_some())
    );
}

#[test]
fn refresh_confirming_head_retries_a_reader_that_lost_the_registration_race() {
    let f = Fixture::new();
    let store = f.source();
    let writer = f.open("writer");
    setup(&writer);
    step(&writer, &store);
    let reader = f.open("reader");
    reader.load_views(1).expect("directory");
    let (sent, pause) = channel();
    let (release, wait) = channel();
    *f.backend.pause_schema.lock().expect("hook") = Some((sent, wait));
    std::thread::scope(|scope| {
        let opening = scope.spawn(|| selected(&reader));
        pause
            .recv_timeout(Duration::from_secs(10))
            .expect("read unconfirmed schema");
        writer
            .append("demo", "Events", 1, &rows(&[3]))
            .expect("concurrent append");
        for _ in 0..2 {
            request(&writer);
            step(&writer, &store);
        }
        release.send(()).expect("register");
        let pin = opening.join().expect("reader");
        assert_eq!(
            pin.version(),
            ProjectionVersion {
                generation: 3,
                rows: 3
            }
        );
        assert_eq!(pin.select_sql(READ).expect("readable").rows.len(), 3);
    });
}

#[test]
fn refresh_scheduler_shutdown_releases_queued_waiters() {
    let f = Fixture::new();
    let storage = f.open("writer");
    setup(&storage);
    storage.views.close_refreshes();
    let error = storage
        .views
        .wait_refresh("demo", "selected")
        .expect_err("worker stopped");
    assert!(error.to_string().contains("scheduler stopped"), "{error}");
    assert!(storage.views.request_refresh("demo", "selected").is_err());
}

#[test]
fn refresh_retry_confirms_empty_and_nonempty_results_without_another_select() {
    confirm_lost_reply(false);
}

#[test]
fn refresh_retry_confirms_a_first_selection_without_a_previous_current() {
    confirm_lost_reply(true);
}

fn confirm_lost_reply(first: bool) {
    for self_read in [false, true] {
        let f = Fixture::new();
        let store = f.source();
        let writer = f.open("writer");
        setup_source(&writer, self_read);
        if !first {
            step(&writer, &store);
        }
        let pin = selected(&writer);
        let old = u64::from(!first);
        assert_eq!(pin.version().generation, old);
        let expected: &[i64] = if self_read { &[] } else { &[1, 2] };
        f.backend.schema_requests.store(0, Ordering::Relaxed);
        f.backend.lose_ack.store(true, Ordering::Relaxed);
        f.backend.fail_readback.store(true, Ordering::Relaxed);
        request(&writer);
        step(&writer, &store);
        assert!(writer.views.wait_refresh("demo", "selected").is_err());
        // One HEAD and GET per physical target. The self-read reuses the pin.
        assert_eq!(
            f.backend.schema_requests.load(Ordering::Relaxed),
            if self_read { 2 } else { 4 }
        );
        let fresh = f.open("fresh");
        fresh.load_views(1).expect("discover selected result");
        check(&fresh, expected, old + 1);
        let before = writer.stats();
        f.backend.schema_requests.store(0, Ordering::Relaxed);
        request(&writer);
        step(&writer, &store);
        let result = writer
            .views
            .wait_refresh("demo", "selected")
            .expect("confirmed");
        assert_eq!(result.generation, old + 1);
        assert_eq!(
            writer.views.list("demo").expect("reconciled"),
            fresh.views.list("demo").expect("durable")
        );
        // The selected CURRENT, root and schema are each read once. The
        // tail uses range reads and confirmation reuses the opening bytes.
        assert_eq!(writer.stats().get_requests - before.get_requests, 3);
        assert_eq!(writer.stats().put_requests, before.put_requests);
        assert_eq!(writer.stats().compare_and_swaps, before.compare_and_swaps);
        assert_eq!(f.backend.schema_requests.load(Ordering::Relaxed), 2);
        assert_eq!(pin.select_sql(READ).expect("old").version.generation, old);
        request(&writer);
        step(&writer, &store);
        check(&writer, expected, old + 2);
    }
}

#[test]
fn refresh_retry_rejects_another_transaction_with_identical_rows_and_positions() {
    use crate::TelemetryObjectStore;
    let f = Fixture::new();
    let store = f.source();
    let writer = f.open("writer");
    setup_source(&writer, true);
    step(&writer, &store);
    f.backend.lose_ack.store(true, Ordering::Relaxed);
    f.backend.fail_readback.store(true, Ordering::Relaxed);
    request(&writer);
    step(&writer, &store);
    assert!(writer.views.wait_refresh("demo", "selected").is_err());

    // An empty result has no groups. Select identical root bytes at another
    // transaction key, keeping both the row count and the schedule position.
    let keys = retired(&writer);
    let (namespace, _) = keys[0].split_once("/transactions/").expect("namespace");
    let current = format!("{namespace}/CURRENT");
    let backend = &f.backend;
    let meta = backend.head(&current).expect("probe").expect("current");
    let bytes = backend.get(&current, meta.bytes).expect("pointer");
    let mut pointer: serde_json::Value = serde_json::from_slice(&bytes).expect("selection");
    let key = pointer["root_key"].as_str().expect("root");
    let (_, file) = key.rsplit_once('/').expect("leaf");
    let foreign = format!("{namespace}/transactions/{:032x}/roots/{file}", 7);
    let root = backend.get(key, 1 << 20).expect("root bytes");
    backend
        .put_bytes_if_absent(&foreign, &root)
        .expect("alternate root");
    pointer["root_key"] = foreign.into();
    backend
        .compare_and_swap(
            &current,
            Some(&meta.version_token),
            &serde_json::to_vec(&pointer).expect("encode"),
        )
        .expect("foreign selection");
    check(&writer, &[], 2);
    request(&writer);
    step(&writer, &store);
    let error = writer
        .views
        .wait_refresh("demo", "selected")
        .expect_err("foreign owner");
    assert!(error.to_string().contains("outside its owner"), "{error}");
    assert_eq!(
        writer.views.list("demo").expect("unchanged")[0]
            .target
            .generation,
        1
    );
    check(&writer, &[], 2);
}
