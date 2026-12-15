//! Step the real scheduler with an owner-local UTC clock. The blocked I/O
//! hooks alter neither the SELECT nor the immutable object-store catalog.

use super::*;
use crate::DurableTelemetryStore;

mod empty;
mod overflow;

pub(super) const JAN: u64 = 1_704_067_200_000; // 2024-01-01 00:00 UTC

pub(super) fn at(storage: &Storage, elapsed: u64) {
    storage.views.set_refresh_time(JAN + elapsed);
}

pub(super) fn due(storage: &Storage, store: &DurableTelemetryStore) -> Option<u64> {
    storage
        .run_refresh(store, &mut 0, &AtomicBool::new(false))
        .expect("scheduler poll")
}

fn version(storage: &Storage) -> ProjectionVersion {
    storage
        .views
        .wait_refresh("demo", "selected")
        .expect("successful refresh")
}

fn failed(storage: &Storage) -> String {
    storage
        .views
        .wait_refresh("demo", "selected")
        .expect_err("failed refresh")
        .to_string()
}

fn after(seconds: u64) -> RefreshSchedule {
    RefreshSchedule::after(RefreshInterval { months: 0, seconds })
}

#[test]
fn refresh_slow_every_and_after_are_serial_and_restart_without_missed_work_queues() {
    for relative in [false, true] {
        let f = Fixture::new();
        let store = f.source();
        let storage = f.open("writer");
        let mut schedule = if relative {
            after(60)
        } else {
            RefreshSchedule::new(RefreshEvery::Seconds(60))
        };
        schedule.empty = true;
        at(&storage, 0);
        configure(&storage, &schedule, &[1, 2]);
        assert_eq!(version(&storage), ProjectionVersion::default());
        at(&storage, 59_999);
        assert_eq!(due(&storage, &store), Some(JAN + 60_000));
        at(&storage, 60_000);
        let (sent, pause) = channel();
        let (release, wait) = channel();
        *f.backend.pause_payload.lock().expect("block source") = Some((sent, wait));
        std::thread::scope(|scope| {
            let active = scope.spawn(|| step(&storage, &store));
            pause.recv_timeout(Duration::from_secs(15)).expect("SELECT");
            at(&storage, 185_125);
            // Even a second poll while this attempt is overdue cannot run
            // another SELECT. Foreground inserts continue at their own pace.
            assert_eq!(due(&storage, &store), None);
            storage
                .append("demo", "Events", 1, &rows(&[3]))
                .expect("source advanced");
            check(&storage, &[], 0);
            release.send(()).expect("finish");
            active.join().expect("owner");
        });
        check(&storage, &[1, 2], 1);
        drop(storage);
        let storage = f.open("new-owner");
        at(&storage, 187_000);
        storage.load_views(1).expect("reopen");
        let expected = if relative {
            // Relative to completion, including the subsecond component.
            245_125
        } else {
            // One overdue run, then the next UTC minute.
            step(&storage, &store);
            check(&storage, &[1, 2, 3], 2);
            240_000
        };
        for elapsed in [187_000, 239_000, expected - 1] {
            at(&storage, elapsed);
            assert_eq!(due(&storage, &store), Some(JAN + expected));
        }
        at(&storage, expected);
        step(&storage, &store);
        check(&storage, &[1, 2, 3], if relative { 2 } else { 3 });
        assert_eq!(due(&storage, &store), Some(JAN + expected + 60_000));
    }
}

#[test]
fn refresh_jitter_is_fixed_across_polls_restart_and_early_runs() {
    let f = Fixture::new();
    let store = f.source();
    let storage = f.open("writer");
    let mut schedule = RefreshSchedule::new(RefreshEvery::Seconds(86_400));
    schedule.offset = Some(RefreshInterval {
        months: 0,
        seconds: 7200,
    });
    schedule.randomize_for.seconds = 3600;
    schedule.empty = true;
    at(&storage, 0);
    configure(&storage, &schedule, &[1, 2]);
    let first = due(&storage, &store).expect("open slot");
    assert!(first.abs_diff(JAN + 7_200_000) <= 1_800_000);
    drop(storage);
    let storage = f.open("restarted");
    at(&storage, 10_000);
    storage.load_views(1).expect("restore");
    for day in 0..4 {
        let planned = JAN + day * 86_400_000 + 7_200_000;
        let deadline = due(&storage, &store).expect("next slot");
        if day == 0 {
            assert_eq!(deadline, first);
        }
        assert!(deadline.abs_diff(planned) <= 1_800_000);
        storage.views.set_refresh_time(deadline - 1);
        assert_eq!(due(&storage, &store), Some(deadline));
        storage.views.set_refresh_time(deadline);
        step(&storage, &store);
        assert_eq!(version(&storage).generation, day + 1);
    }
}

#[test]
fn refresh_failed_selection_uses_persisted_retry_budget_and_then_the_next_slot() {
    let f = Fixture::new();
    let store = f.source();
    let storage = f.open("writer");
    let mut schedule = RefreshSchedule::new(RefreshEvery::Seconds(60));
    schedule.settings.refresh_retries = 2;
    schedule.settings.refresh_retry_max_backoff_ms = 150;
    at(&storage, 0);
    configure(&storage, &schedule, &[1, 2]);
    f.backend.fail_page.store(true, Ordering::Relaxed);
    step(&storage, &store);
    assert!(failed(&storage).contains("injected"));
    assert_eq!(due(&storage, &store), Some(JAN + 100));
    drop(storage);
    for (name, delay, next) in [("first-retry", 100, 250), ("second-retry", 250, 60_000)] {
        let restored = f.open(name);
        at(&restored, delay - 1);
        restored.load_views(1).expect("retry state");
        assert!(failed(&restored).contains("injected"));
        assert_eq!(due(&restored, &store), Some(JAN + delay));
        at(&restored, delay);
        f.backend.fail_page.store(true, Ordering::Relaxed);
        step(&restored, &store);
        check(&restored, &[], 0);
        assert!(failed(&restored).contains("injected"));
        assert_eq!(due(&restored, &store), Some(JAN + next));
    }
    let restored = f.open("next-minute");
    at(&restored, 60_000);
    restored.load_views(1).expect("restore after exhaustion");
    step(&restored, &store);
    check(&restored, &[1, 2], 1);
    assert_eq!(due(&restored, &store), Some(JAN + 120_000));
}

#[test]
fn refresh_append_empty_snapshot_and_lost_completion_never_repeat_a_selected_result() {
    let f = Fixture::new();
    let store = f.source();
    let storage = f.open("writer");
    let mut schedule = after(10);
    schedule.append = true;
    at(&storage, 0);
    configure(&storage, &schedule, &[]);
    step(&storage, &store);
    assert_eq!(version(&storage), ProjectionVersion::default());
    drop(storage);
    let storage = f.open("reopen");
    at(&storage, 5_000);
    storage.load_views(1).expect("empty attempt");
    assert_eq!(due(&storage, &store), Some(JAN + 10_000));
    storage
        .append("demo", "Events", 0, &rows(&[1, 1]))
        .expect("source");
    f.backend.lose_ack.store(true, Ordering::Relaxed);
    f.backend.fail_outcome.store(true, Ordering::Relaxed);
    at(&storage, 10_000);
    step(&storage, &store);
    check(&storage, &[1, 1], 1);
    assert!(!f.backend.lose_ack.load(Ordering::Relaxed));
    assert!(!f.backend.fail_outcome.load(Ordering::Relaxed));
    drop(storage);
    let storage = f.open("after-loss");
    at(&storage, 15_000);
    storage.load_views(1).expect("published attempt");
    check(&storage, &[1, 1], 1);
    assert_eq!(due(&storage, &store), Some(JAN + 25_000));
    at(&storage, 25_000);
    step(&storage, &store);
    check(&storage, &[1, 1, 1, 1], 2);
}

#[test]
fn refresh_append_admission_failure_preserves_history_and_exposes_the_last_position() {
    let f = Fixture::new();
    let store = f.source();
    let mut storage = f.open("writer");
    let mut schedule = after(60);
    schedule.append = true;
    at(&storage, 0);
    configure(&storage, &schedule, &[1, 2]);
    step(&storage, &store);
    let current = version(&storage);
    storage
        .append("demo", "Events", 1, &rows(&[3]))
        .expect("source");
    storage.work.max_decoded_records = 2;
    request(&storage);
    step(&storage, &store);
    let message = failed(&storage);
    assert!(message.contains("capacity"), "{message}");
    let status = storage.views.list("demo").expect("status").remove(0);
    assert_eq!(status.target, current);
    assert!(status.last_error.is_some());
    assert_eq!(selected(&storage).version(), current);
    eprintln!(
        "refresh APPEND rejected rows=3 limit=2 selected_rows={} generation={}",
        current.rows, current.generation
    );
}

pub(super) fn wide(fixture: &Fixture, name: &str) -> Storage {
    let mut storage = fixture.open(name);
    storage.work.max_decoded_records = 8192;
    storage.work.max_winner_records = 8192;
    at(&storage, 0);
    storage
}

fn history_values(pin: &ProjectionSnapshot<'_>) -> Vec<i64> {
    pin.select_sql("SELECT n FROM selected LIMIT 4096")
        .expect("published history")
        .rows
        .into_iter()
        .map(|row| {
            let [V::Int64(n)] = row.as_slice() else {
                panic!("unexpected type")
            };
            *n
        })
        .collect()
}

#[test]
fn refresh_append_lost_reply_and_failed_second_block_keep_exact_visible_prefix() {
    let f = Fixture::new();
    let store = f.source();
    let mut schedule = RefreshSchedule::new(RefreshEvery::Seconds(3600));
    schedule.append = true;
    let writer = wide(&f, "writer");
    configure(&writer, &schedule, &[1, 2]);
    step(&writer, &store);
    let reader = wide(&f, "reader");
    reader.load_views(1).expect("old directory");
    let old = selected(&reader);
    assert!(
        old._summing.is_none(),
        "history must not use a replacement lease"
    );
    let values = (3..=1026).collect::<Vec<_>>();
    writer
        .append("demo", "Events", 1, &rows(&values))
        .expect("second input block");
    f.backend.lose_ack.store(true, Ordering::Relaxed);
    f.backend.fail_nth_page.store(2, Ordering::Relaxed);
    request(&writer);
    step(&writer, &store);
    assert!(!f.backend.lose_ack.load(Ordering::Relaxed));
    assert!(failed(&writer).contains("injected"));
    let partial = selected(&reader);
    assert_eq!(
        partial.version(),
        ProjectionVersion {
            generation: 2,
            rows: 1026
        }
    );
    let prefix = [1, 2].into_iter().chain(1..=1024).collect::<Vec<_>>();
    assert_eq!(history_values(&partial), prefix);
    assert_eq!(history_values(&old), [1, 2]);
    let status = writer.views.list("demo").expect("status").remove(0);
    assert_eq!(status.target, partial.version());
    assert!(status.last_error.is_some());
    drop(writer);

    let writer = wide(&f, "recovered");
    writer.load_views(1).expect("recover partial attempt");
    assert!(failed(&writer).contains("injected"));
    assert_eq!(due(&writer, &store), Some(JAN + 3_600_000));
    assert_eq!(history_values(&selected(&writer)), prefix);
    // A new request runs the entire SELECT. It cannot erase the earlier
    // prefix or assume that equal values are duplicate writes.
    request(&writer);
    step(&writer, &store);
    assert_eq!(
        version(&writer),
        ProjectionVersion {
            generation: 4,
            rows: 2052
        }
    );
    let expected = prefix.iter().copied().chain(1..=1026).collect::<Vec<_>>();
    assert_eq!(history_values(&selected(&reader)), expected);
    assert_eq!(history_values(&partial), prefix);
    // No replacement retirement may delete older history at zero grace.
    assert_eq!(history_values(&old), [1, 2]);
    drop(writer);
    let fresh = wide(&f, "fresh");
    fresh.load_views(1).expect("after full retry");
    assert_eq!(version(&fresh).rows, 2052);
    assert_eq!(history_values(&selected(&fresh)), expected);
    eprintln!(
        "refresh APPEND selected_before=2 prefix=1024 partial_total=1026 complete_retry=2052"
    );
}

#[test]
fn refresh_append_cancellation_between_chunks_survives_missing_failure_marker() {
    let f = Fixture::new();
    let store = f.source();
    let mut schedule = RefreshSchedule::new(RefreshEvery::Seconds(3600));
    schedule.append = true;
    let writer = wide(&f, "writer");
    configure(&writer, &schedule, &vec![7; 1025]);
    let reader = wide(&f, "reader");
    reader.load_views(1).expect("catalog");
    let (sent, pause) = channel();
    let (release, wait) = channel();
    f.backend.skip_uploads.store(1, Ordering::Relaxed);
    f.backend.fail_outcome.store(true, Ordering::Relaxed);
    *f.backend.pause_upload.lock().expect("hook") = Some((sent, wait));
    std::thread::scope(|scope| {
        let active = scope.spawn(|| step(&writer, &store));
        pause
            .recv_timeout(Duration::from_secs(10))
            .expect("second root staged");
        let prefix = selected(&reader);
        assert_eq!(
            prefix.version(),
            ProjectionVersion {
                generation: 1,
                rows: 1024
            }
        );
        assert!(
            writer
                .views
                .cancel_refresh("demo", "selected")
                .expect("cancel later block")
        );
        release.send(()).expect("stop");
        active.join().expect("stopped");
        assert_eq!(history_values(&prefix), vec![7; 1024]);
    });
    assert!(failed(&writer).contains("cancelled"));
    drop(writer);
    let recovered = wide(&f, "reopen");
    recovered.load_views(1).expect("interrupted prefix");
    assert!(failed(&recovered).contains("interrupted"));
    assert_eq!(history_values(&selected(&recovered)), vec![7; 1024]);
    assert_eq!(due(&recovered, &store), Some(JAN + 3_600_000));
}

#[test]
fn refresh_manual_failure_does_not_consume_the_automatic_retry_budget() {
    let f = Fixture::new();
    let store = f.source();
    let storage = f.open("writer");
    let mut schedule = after(60);
    schedule.settings.refresh_retries = 1;
    at(&storage, 0);
    configure(&storage, &schedule, &[1, 2]);
    step(&storage, &store);
    at(&storage, 10_000);
    request(&storage);
    f.backend.fail_page.store(true, Ordering::Relaxed);
    step(&storage, &store);
    assert!(failed(&storage).contains("injected"));
    assert_eq!(due(&storage, &store), Some(JAN + 60_000));
    drop(storage);
    let storage = f.open("restored");
    at(&storage, 11_000);
    storage.load_views(1).expect("restore");
    assert_eq!(due(&storage, &store), Some(JAN + 60_000));
    at(&storage, 60_000);
    f.backend.fail_page.store(true, Ordering::Relaxed);
    step(&storage, &store);
    assert_eq!(due(&storage, &store), Some(JAN + 60_100));
    at(&storage, 60_100);
    step(&storage, &store);
    assert_eq!(version(&storage).generation, 2);
    assert_eq!(due(&storage, &store), Some(JAN + 120_100));
}

#[test]
fn refresh_inconsistent_selected_outcome_cannot_start_a_worker_or_expose_partial_catalog() {
    use crate::TelemetryObjectStore;
    let f = Fixture::new();
    let store = f.source();
    let writer = f.open("writer");
    at(&writer, 0);
    configure(&writer, &after(30), &[1, 2]);
    step(&writer, &store);
    let id = selected(&writer)
        .tier
        .view_positions
        .as_deref()
        .expect("selection")
        .keys()
        .next()
        .expect("position")
        .clone();
    let key = format!("catalog/materialized-v1/errors/{id}");
    let marker = f.backend.head(&key).expect("HEAD").expect("AFTER marker");
    let mut bad: serde_json::Value =
        serde_json::from_slice(&f.backend.get(&key, 4096).expect("GET")).expect("record");
    bad["failures"] = 1.into();
    f.backend
        .compare_and_swap(
            &key,
            Some(&marker.version_token),
            &serde_json::to_vec(&bad).expect("corrupt record"),
        )
        .expect("inject");
    drop(writer);
    let fresh = f.open("fresh");
    at(&fresh, 1_000);
    assert!(fresh.load_views(1).is_err());
    assert!(fresh.views.list("demo").expect("directory").is_empty());
    assert_eq!(due(&fresh, &store), None);
}

#[test]
fn refresh_unmodified_every_replacements_keep_the_original_catalog_shape() {
    use crate::TelemetryObjectStore;
    let f = Fixture::new();
    let store = f.source();
    let writer = f.open("writer");
    at(&writer, 0);
    setup(&writer);
    step(&writer, &store);
    let status = writer.views.list("demo").expect("view").remove(0);
    assert_eq!(
        serde_json::to_value(status.refresh).expect("policy"),
        serde_json::json!({
            "every":{"Seconds":86400}, "empty":false, "columns":[]
        })
    );
    let pin = selected(&writer);
    let (id, position) = pin
        .tier
        .view_positions
        .as_deref()
        .expect("selection")
        .iter()
        .next()
        .expect("position");
    assert_eq!(position, &[1, JAN / 1000]);
    let key = format!("catalog/materialized-v1/errors/{id}");
    request(&writer);
    f.backend.fail_page.store(true, Ordering::Relaxed);
    step(&writer, &store);
    let prior: Vec<(usize, u64, String)> =
        serde_json::from_slice(&f.backend.get(&key, 4096).expect("marker")).expect("legacy error");
    let latest = writer.views.list("demo").expect("status").remove(0);
    assert_eq!(
        prior,
        vec![(0, 1, latest.last_error.expect("last failure"))]
    );
    let fresh = f.open("legacy-reader");
    at(&fresh, 35_000);
    fresh.load_views(1).expect("reopen legacy failure");
    let recovered = fresh
        .sql(
            "demo",
            "SELECT last_success_time, last_refresh_time FROM system.view_refreshes LIMIT 1",
        )
        .expect("legacy times");
    assert_eq!(recovered.rows, [vec![V::UInt64(JAN / 1000), V::Null]]);
}

#[test]
fn refresh_manual_append_keeps_an_early_slot_consumed_across_restart() {
    let f = Fixture::new();
    let store = f.source();
    let writer = f.open("writer");
    let mut schedule = RefreshSchedule::new(RefreshEvery::Seconds(60));
    schedule.append = true;
    schedule.empty = true;
    schedule.randomize_for.seconds = 30;
    at(&writer, 0);
    configure(&writer, &schedule, &[7]);
    // Definition IDs seed the spread. Use the first genuine early slot.
    for minute in 1..=64 {
        let slot = JAN + minute * 60_000;
        let deadline = due(&writer, &store).expect("next deadline");
        writer.views.set_refresh_time(deadline);
        step(&writer, &store);
        if deadline + 1 >= slot {
            continue;
        }
        let next = due(&writer, &store);
        assert!(next.is_some_and(|t| t > slot));
        writer.views.set_refresh_time(deadline + 1);
        request(&writer);
        step(&writer, &store);
        assert_eq!(due(&writer, &store), next);
        assert_eq!(version(&writer).rows, minute + 1);
        drop(writer);
        let reopened = f.open("reopened");
        reopened.views.set_refresh_time(slot);
        reopened.load_views(1).expect("reopen");
        assert_eq!(due(&reopened, &store), next);
        assert_eq!(version(&reopened).rows, minute + 1);
        return;
    }
    panic!("no early slot in the sampled hour");
}

#[test]
fn refresh_manual_failure_during_backoff_preserves_the_retry_deadline() {
    let f = Fixture::new();
    let store = f.source();
    let writer = f.open("writer");
    let mut schedule = after(60);
    schedule.settings.refresh_retries = 1;
    at(&writer, 0);
    configure(&writer, &schedule, &[7]);
    for elapsed in [0, 90] {
        at(&writer, elapsed);
        if elapsed != 0 {
            request(&writer);
        }
        f.backend.fail_page.store(true, Ordering::Relaxed);
        step(&writer, &store);
        assert!(failed(&writer).contains("injected"));
        assert_eq!(due(&writer, &store), Some(JAN + 100));
    }
    drop(writer);
    let reopened = f.open("reopened");
    at(&reopened, 99);
    reopened.load_views(1).expect("backoff");
    assert_eq!(due(&reopened, &store), Some(JAN + 100));
    at(&reopened, 100);
    step(&reopened, &store);
    check(&reopened, &[7], 1);
    assert_eq!(due(&reopened, &store), Some(JAN + 60_100));
}

#[test]
fn refresh_append_interrupted_prefix_retains_retry_budget_without_an_outcome() {
    for manual in [false, true] {
        let f = Fixture::new();
        let store = f.source();
        let writer = wide(&f, "writer");
        let mut schedule = RefreshSchedule::new(RefreshEvery::Seconds(60));
        schedule.settings.refresh_retries = 1;
        schedule.append = true;
        configure(&writer, &schedule, &vec![7; 1025]);
        f.backend.fail_page.store(true, Ordering::Relaxed);
        step(&writer, &store);
        assert_eq!(due(&writer, &store), Some(JAN + 100));
        let elapsed = if manual { 90 } else { 100 };
        at(&writer, elapsed);
        if manual {
            request(&writer);
        }
        f.backend.fail_nth_page.store(2, Ordering::Relaxed);
        f.backend.fail_outcome.store(true, Ordering::Relaxed);
        step(&writer, &store);
        assert!(failed(&writer).contains("injected"));
        assert!(!f.backend.fail_outcome.load(Ordering::Relaxed));
        let expected = if manual { 100 } else { 60_000 };
        assert_eq!(due(&writer, &store), Some(JAN + expected));
        drop(writer);
        let reopened = wide(&f, "reopened");
        at(&reopened, elapsed + 1);
        reopened.load_views(1).expect("partial retry");
        assert!(failed(&reopened).contains("interrupted"));
        assert_eq!(due(&reopened, &store), Some(JAN + expected));
        at(&reopened, expected - 1);
        assert_eq!(due(&reopened, &store), Some(JAN + expected));
        assert_eq!(history_values(&selected(&reopened)), vec![7; 1024]);
        at(&reopened, expected);
        step(&reopened, &store);
        assert_eq!(version(&reopened).rows, 2049);
    }
}

#[test]
fn refresh_legacy_failure_allows_one_overdue_slot_on_reopen() {
    let f = Fixture::new();
    let store = f.source();
    let writer = f.open("writer");
    at(&writer, 0);
    configure(
        &writer,
        &RefreshSchedule::new(RefreshEvery::Seconds(60)),
        &[7],
    );
    step(&writer, &store);
    at(&writer, 60_000);
    f.backend.fail_page.store(true, Ordering::Relaxed);
    step(&writer, &store);
    assert!(failed(&writer).contains("injected"));
    drop(writer);
    let reopened = f.open("reopened");
    at(&reopened, 125_000);
    reopened.load_views(1).expect("legacy error");
    step(&reopened, &store);
    check(&reopened, &[7], 2);
    assert_eq!(due(&reopened, &store), Some(JAN + 180_000));
}

#[test]
fn refresh_append_retry_confirms_the_exact_final_serial_even_without_rows() {
    for input in [&[][..], &[7][..]] {
        let f = Fixture::new();
        let store = f.source();
        let writer = f.open("writer");
        at(&writer, 0);
        let mut schedule = RefreshSchedule::new(RefreshEvery::Seconds(60));
        schedule.settings.refresh_retries = 1;
        schedule.append = true;
        configure(&writer, &schedule, input);
        f.backend.lose_ack.store(true, Ordering::Relaxed);
        f.backend.fail_readback.store(true, Ordering::Relaxed);
        step(&writer, &store);
        assert!(failed(&writer).contains("injected"));
        let expected = selected(&writer);
        let positions = expected.tier.view_positions.as_ref().expect("selected");
        let position = positions.values().next().expect("position");
        assert_eq!(position[0], input.len() as u64);
        assert_eq!(
            position[2], 1,
            "empty and nonempty attempts advance the serial"
        );
        let before = writer.stats();
        f.backend.schema_requests.store(0, Ordering::Relaxed);
        at(&writer, 100);
        step(&writer, &store);
        assert_eq!(version(&writer), expected.version());
        // Reuse the opening CURRENT digest for both serial-only and data selections.
        assert_eq!(writer.stats().get_requests - before.get_requests, 3);
        assert_eq!(writer.stats().compare_and_swaps, before.compare_and_swaps);
        assert_eq!(writer.stats().put_requests, before.put_requests);
        assert_eq!(f.backend.schema_requests.load(Ordering::Relaxed), 2);
        assert_eq!(due(&writer, &store), Some(JAN + 60_000));
        let fresh = f.open("fresh");
        at(&fresh, 150);
        fresh.load_views(1).expect("restored");
        assert_eq!(version(&fresh), expected.version());
        assert_eq!(due(&fresh, &store), Some(JAN + 60_000));
        assert_eq!(
            selected(&fresh).tier.view_positions.as_ref(),
            Some(positions)
        );
    }
}

#[test]
fn refresh_append_retry_recovers_a_lost_prefix_before_the_full_retry() {
    let f = Fixture::new();
    let store = f.source();
    let writer = wide(&f, "writer");
    let mut schedule = RefreshSchedule::new(RefreshEvery::Seconds(60));
    schedule.settings.refresh_retries = 1;
    schedule.append = true;
    configure(&writer, &schedule, &vec![7; 1025]);
    f.backend.lose_ack.store(true, Ordering::Relaxed);
    f.backend.fail_readback.store(true, Ordering::Relaxed);
    step(&writer, &store);
    assert!(failed(&writer).contains("injected"));
    let pin = selected(&writer);
    assert_eq!(history_values(&pin), vec![7; 1024]);
    at(&writer, 100);
    step(&writer, &store);
    assert_eq!(
        version(&writer),
        ProjectionVersion {
            generation: 3,
            rows: 2049
        }
    );
    assert_eq!(history_values(&pin), vec![7; 1024]);
    assert_eq!(due(&writer, &store), Some(JAN + 60_000));
}
