//! An empty selection and a first recovery fence both have generation zero.

use super::*;
use crate::TelemetryObjectStore;

#[test]
fn refresh_append_rejects_a_selected_empty_root_without_an_attempt() {
    let f = Fixture::new();
    let store = f.source();
    let writer = f.open("writer");
    let mut schedule = RefreshSchedule::new(RefreshEvery::Seconds(60));
    schedule.append = true;
    at(&writer, 0);
    configure(&writer, &schedule, &[]);
    let (send, receive) = channel();
    *f.backend.defer_selection.lock().expect("arm") = Some(send);
    f.backend.fail_outcome.store(true, Ordering::Relaxed);
    step(&writer, &store);
    let (key, expected, candidate) = receive.try_recv().expect("empty append");
    drop(writer);
    let mut selection: serde_json::Value = serde_json::from_slice(&candidate).expect("selection");
    selection["view_positions"] = serde_json::Value::Null;
    let damaged = f
        .backend
        .compare_and_swap(
            &key,
            expected.as_deref(),
            &serde_json::to_vec(&selection).expect("damaged pointer"),
        )
        .expect("inject");
    let reopened = f.open("reopened");
    at(&reopened, 10);
    assert!(reopened.load_views(1).is_err());
    assert_eq!(due(&reopened, &store), None);

    // A synthetic first fence has no selected attempt. The initial refresh
    // still runs, and the first zero-row result must acquire serial one.
    selection["fence"] = "a".repeat(32).into();
    f.backend
        .compare_and_swap(
            &key,
            Some(&damaged.version_token),
            &serde_json::to_vec(&selection).expect("empty fence"),
        )
        .expect("inject fence");
    reopened.load_views(1).expect("first fence");
    step(&reopened, &store);
    assert_eq!(version(&reopened), ProjectionVersion::default());
    let pin = selected(&reopened);
    let positions = pin.tier.view_positions.as_ref().expect("selected");
    assert_eq!(positions.values().next().expect("attempt")[2], 1);
    assert_eq!(due(&reopened, &store), Some(JAN + 60_000));
}

#[test]
fn refresh_append_reopens_a_fenced_empty_result_with_its_serial_and_deadline() {
    retry_fenced_append(&[], Retry::Restart);
}

#[test]
fn refresh_append_same_owner_recovers_a_lost_fence_reply() {
    for input in [&[][..], &[3][..]] {
        retry_fenced_append(input, Retry::SameOwner);
    }
}

#[test]
fn refresh_append_recovers_when_the_earlier_of_two_delayed_fences_wins() {
    retry_fenced_append(&[], Retry::DelayedFence);
}

#[test]
fn refresh_append_rejects_a_foreign_fence_with_the_same_root_and_cursor() {
    retry_fenced_append(&[3], Retry::ForeignFence);
}

enum Retry {
    Restart,
    SameOwner,
    DelayedFence,
    ForeignFence,
}

fn retry_fenced_append(input: &[i64], retry: Retry) {
    let f = Fixture::new();
    let store = f.source();
    let writer = f.open("writer");
    let mut schedule = RefreshSchedule::new(RefreshEvery::Seconds(60));
    schedule.append = true;
    schedule.settings.refresh_retries = 3;
    at(&writer, 0);
    configure(&writer, &schedule, input);
    step(&writer, &store);
    let first = selected(&writer)
        .tier
        .view_positions
        .clone()
        .expect("first selection");
    assert_eq!(first.values().next().expect("attempt")[2], 1);
    writer
        .append("demo", "Events", input.len() as u64, &rows(&[7]))
        .expect("source");
    let (send, receive) = channel();
    *f.backend.defer_selection.lock().expect("arm") = Some(send);
    at(&writer, 60_000);
    step(&writer, &store);
    let (current, expected, candidate) = receive.try_recv().expect("staged append");
    let (pending, owned) = expire_pending(&f, &current, &candidate);
    // Recovery replaces CURRENT before deleting any staged keys. Losing the
    // reply must preserve the previous selection and the retry deadline.
    let next = if matches!(retry, Retry::DelayedFence) {
        let defer = |time| {
            let (send, receive) = channel();
            *f.backend.defer_selection.lock().expect("arm") = Some(send);
            at(&writer, time);
            step(&writer, &store);
            assert!(failed(&writer).contains("injected"));
            receive.try_recv().expect("delayed fence")
        };
        let early = defer(60_100);
        let late = defer(60_300);
        assert_eq!(early, late);
        f.backend
            .compare_and_swap(&early.0, early.1.as_deref(), &early.2)
            .expect("first fence wins");
        60_700
    } else {
        f.backend.lose_ack.store(true, Ordering::Relaxed);
        at(&writer, 60_100);
        step(&writer, &store);
        assert!(failed(&writer).contains("injected"));
        60_300
    };
    let reopened = if matches!(retry, Retry::Restart) {
        drop(writer);
        let reopened = f.open("reopened");
        at(&reopened, next - 1);
        reopened.load_views(1).expect("fenced selection");
        reopened
    } else {
        writer
    };
    at(&reopened, next - 1);
    assert_eq!(
        selected(&reopened).tier.view_positions.as_ref(),
        Some(&first)
    );
    assert_eq!(due(&reopened, &store), Some(JAN + next));
    assert!(matches!(
        f.backend
            .compare_and_swap(&current, expected.as_deref(), &candidate),
        Err(TelemetryError::StaleCatalog { .. })
    ));
    at(&reopened, next);
    if matches!(retry, Retry::ForeignFence) {
        let meta = f.backend.head(&current).expect("probe").expect("fence");
        let mut pointer: serde_json::Value =
            serde_json::from_slice(&f.backend.get(&current, meta.bytes).expect("GET"))
                .expect("pointer");
        pointer["fence"] = "f".repeat(32).into();
        f.backend
            .compare_and_swap(
                &current,
                Some(&meta.version_token),
                &serde_json::to_vec(&pointer).expect("foreign fence"),
            )
            .expect("replace fence");
        let before = reopened.stats();
        step(&reopened, &store);
        assert!(failed(&reopened).contains("outside its owner"));
        assert_eq!(reopened.stats().put_requests, before.put_requests);
        assert_eq!(reopened.stats().delete_requests, before.delete_requests);
        check(&reopened, input, 1);
        return;
    }
    step(&reopened, &store);
    let expected = [input, input, &[7]].concat();
    assert_eq!(version(&reopened).rows, expected.len() as u64);
    check(&reopened, &expected, 1 + u64::from(!input.is_empty()));
    let pin = selected(&reopened);
    let positions = pin.tier.view_positions.as_ref().expect("append");
    assert_eq!(positions.values().next().expect("attempt")[2], 2);
    assert_eq!(due(&reopened, &store), Some(JAN + 120_000));
    for key in owned.iter().chain([&pending]) {
        assert!(f.backend.head(key).expect("retired").is_none());
    }
}
