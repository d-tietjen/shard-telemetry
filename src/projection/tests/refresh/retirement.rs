//! Check the lease through upload, then the lifetime of the retired objects.

use super::*;
use crate::TelemetryObjectStore;

#[test]
fn refresh_expired_first_upload_never_dispatches_current() {
    for empty in [false, true] {
        let f = Fixture::new();
        let store = f.source();
        let mut writer = f.open("writer");
        setup_source(&writer, empty);
        // Nonzero in configuration, zero at the millisecond catalog boundary.
        writer.config.transaction_lease = Duration::from_nanos(1);
        let before = writer.stats();
        let (send, receive) = channel();
        *f.backend.defer_selection.lock().expect("arm") = Some(send);
        step(&writer, &store);
        let err = writer
            .views
            .wait_refresh("demo", "selected")
            .expect_err("expired");
        assert!(err.to_string().contains("lease expired"), "{err}");
        assert!(writer.stats().put_requests > before.put_requests);
        assert!(receive.try_recv().is_err(), "dispatched a stale create");
        assert!(
            f.backend
                .defer_selection
                .lock()
                .expect("disarm")
                .take()
                .is_some()
        );
        let cold = f.open("cold");
        cold.load_views(1).expect("discover");
        check(&cold, &[], 0);
        writer.config.transaction_lease = Duration::from_secs(60);
        request(&writer);
        step(&writer, &store);
        check(&cold, if empty { &[] } else { &[1, 2] }, 1);
    }
}

#[test]
fn refresh_retirement_preserves_grace_through_the_entire_lease() {
    use std::time::{SystemTime, UNIX_EPOCH};
    for empty in [false, true] {
        let f = Fixture::new();
        let store = f.source();
        let mut writer = f.open("writer");
        setup_source(&writer, empty);
        step(&writer, &store);
        writer.config.retirement_grace = Duration::from_secs(30);
        writer.config.transaction_lease = Duration::from_secs(60);
        let earliest = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("time")
            .as_millis()
            + 90_000;
        request(&writer);
        step(&writer, &store);
        let pin = selected(&writer);
        assert_eq!(pin.version().generation, 2);
        let retired = &pin.tier.root().retired_objects;
        assert_eq!(retired.len(), if empty { 1 } else { 5 });
        for entry in retired {
            assert!(u128::from(entry.delete_after_unix_millis) >= earliest);
            assert!(f.backend.head(&entry.object_key).expect("key").is_some());
        }
    }
}

#[test]
fn refresh_releases_staging_and_writer_before_retirement() {
    let f = Fixture::new();
    let store = f.source();
    let writer = f.open("writer");
    setup(&writer);
    step(&writer, &store);
    let (signal, ready) = channel();
    let (resume, wait) = channel();
    *f.backend.pause_delete.lock().expect("arm") = Some((signal, wait));
    request(&writer);
    std::thread::scope(|scope| {
        let running = scope.spawn(|| step(&writer, &store));
        ready
            .recv_timeout(Duration::from_secs(10))
            .expect("old payload");
        let staged = std::fs::read_dir(&writer.spool).expect("spool").count();
        let insert = writer.append("demo", "Events", 1, &rows(&[3]));
        resume.send(()).expect("resume");
        running.join().expect("selected");
        assert_eq!(staged, 0);
        assert_eq!(insert.expect("source progressed").rows, 3);
    });
    check(&writer, &[1, 2], 2);
}

#[test]
fn refresh_retries_only_unfinished_deletes_under_the_same_selected_root() {
    let f = Fixture::new();
    let store = f.source();
    let writer = f.open("writer");
    setup(&writer);
    step(&writer, &store);
    f.backend.fail_payload_delete.store(true, Ordering::Relaxed);
    request(&writer);
    step(&writer, &store);
    assert!(!f.backend.fail_payload_delete.load(Ordering::Relaxed));
    assert_eq!(
        writer
            .views
            .wait_refresh("demo", "selected")
            .expect("committed")
            .generation,
        2
    );
    let keys = retired(&writer);
    assert_eq!(keys.len(), 5);
    assert_eq!(
        keys.iter()
            .filter(|key| f.backend.head(key).expect("key").is_some())
            .count(),
        1
    );
    // Suppress a successor publication after each cleanup pass.
    let _slot = writer.writer().expect("hold publication");
    for count in [1, 0] {
        let before = writer.stats();
        request(&writer);
        step(&writer, &store);
        assert!(writer.views.wait_refresh("demo", "selected").is_err());
        assert_eq!(
            writer.stats().delete_requests - before.delete_requests,
            count
        );
        assert!(
            keys.iter()
                .all(|key| f.backend.head(key).expect("key").is_none())
        );
    }
    check(&writer, &[1, 2], 2);
}
