//! Exercise a delayed dependent and controls during APPEND receipt recovery.

use super::*;

#[test]
fn delayed_child_retry_uses_the_same_nominal_slot_even_after_restart() {
    for reopen in [false, true] {
        let f = Fixture::new();
        let source = f.source();
        let mut store = f.open("owner");
        at(&store, 0);
        configure(&store, &every(10, &[]), &[1]);
        let mut child = every(60, &["selected"]);
        child.settings.refresh_retries = 1;
        add(&store, "copy", "selected", &child);
        step(&store, &source);
        step(&store, &source);
        store
            .append("demo", "Events", 1, &rows(&[2]))
            .expect("input");
        at(&store, 60_000);
        step(&store, &source);
        let stop_parent = |s: &Storage| {
            s.views
                .set_refresh_enabled("demo", "selected", false)
                .expect("stop");
        };
        stop_parent(&store);

        // The parent covered 60 s. Its next slot at 70 s precedes the late
        // start at 75 s, but the child still needs the same 60 s result.
        at(&store, 75_000);
        f.backend.fail_page.store(true, Ordering::Relaxed);
        step(&store, &source);
        assert!(store.views.wait_refresh("demo", "copy").is_err());
        assert_eq!(values(&store, "copy"), [1]);
        if reopen {
            drop(store);
            store = f.open("recovered");
            at(&store, 75_099);
            store.load_views(1).expect("recover retry");
            stop_parent(&store);
        }
        at(&store, 75_099);
        assert_eq!(due(&store, &source), Some(JAN + 75_100));
        at(&store, 75_100);
        step(&store, &source);
        assert_eq!(values(&store, "copy"), [1, 2]);
        assert_eq!(
            status(&store, "copy", "retry, exception"),
            [V::UInt64(0), text("")]
        );
        at(&store, 120_000);
        assert_eq!(due(&store, &source), None);
        assert_eq!(
            status(&store, "copy", "status"),
            [text("WaitingForDependencies")]
        );
    }
}

fn interrupt_prefix_retry(stop: bool) {
    let f = Fixture::new();
    let source = f.source();
    let store = schedule::wide(&f, "owner");
    let mut history = every(60, &[]);
    history.settings.refresh_retries = 1;
    history.append = true;
    configure(&store, &history, &vec![7; 1025]);
    f.backend.lose_ack.store(true, Ordering::Relaxed);
    f.backend.fail_readback.store(true, Ordering::Relaxed);
    step(&store, &source);
    assert!(store.views.wait_refresh("demo", "selected").is_err());
    let prefix = selected(&store).version();
    assert_eq!((prefix.generation, prefix.rows), (1, 1024));

    let (sent, paused) = channel();
    let (resume, wait) = channel();
    *f.backend.pause_schema.lock().expect("pause discovery") = Some((sent, wait));
    at(&store, 100);
    let accepted = std::thread::scope(|scope| {
        let active = scope.spawn(|| step(&store, &source));
        paused.recv_timeout(Duration::from_secs(10)).expect("retry");
        let accepted = if stop {
            store.views.set_refresh_enabled("demo", "selected", false)
        } else {
            store.views.cancel_refresh("demo", "selected")
        };
        resume.send(()).expect("resume");
        active.join().expect("settled");
        accepted.expect("control")
    });
    assert_eq!(selected(&store).version(), prefix);
    assert!(accepted);
    assert!(
        store
            .views
            .wait_refresh("demo", "selected")
            .expect_err("cancelled")
            .to_string()
            .contains("cancelled")
    );
    assert_eq!(store.views.list("demo").expect("status")[0].target, prefix);
    assert_eq!(due(&store, &source), (!stop).then_some(JAN + 60_000));
}

#[test]
fn stop_prevents_replaying_an_append_during_prefix_confirmation() {
    interrupt_prefix_retry(true);
}

#[test]
fn cancel_prevents_replaying_an_append_during_prefix_confirmation() {
    interrupt_prefix_retry(false);
}
