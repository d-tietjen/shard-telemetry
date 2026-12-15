//! Deliver the exact first CURRENT create after its PENDING lease expires.
use super::*;
use crate::TelemetryObjectStore;

struct Delayed {
    current: String,
    candidate: Vec<u8>,
    pending: String,
    owned: Vec<String>,
}

impl Delayed {
    fn assert_keys(&self, f: &Fixture, present: bool) {
        for key in &self.owned {
            assert_eq!(
                f.backend.head(key).expect("probe").is_some(),
                present,
                "{key}"
            );
        }
    }
}

fn defer_first(
    f: &Fixture,
    writer: &Storage,
    store: &crate::DurableTelemetryStore,
    empty: bool,
) -> Delayed {
    setup_source(writer, empty);
    let backend = &f.backend;
    let (send, receive) = channel();
    *backend.defer_selection.lock().expect("arm") = Some(send);
    step(writer, store);
    assert!(writer.views.wait_refresh("demo", "selected").is_err());
    let (current, expected, candidate) = receive.try_recv().expect("first create dispatched");
    assert!(
        expected.is_none(),
        "first selection must conditionally create CURRENT"
    );
    assert!(backend.head(&current).expect("probe").is_none());
    // A timeout alone gives no permission to delete or displace a live create.
    request(writer);
    step(writer, store);
    assert!(writer.views.wait_refresh("demo", "selected").is_err());
    assert!(backend.head(&current).expect("live lease").is_none());
    let (pending, owned) = expire_pending(f, &current, &candidate);
    assert_eq!(owned.len(), if empty { 1 } else { 5 });
    let delayed = Delayed {
        current,
        candidate,
        pending,
        owned,
    };
    delayed.assert_keys(f, true);
    // Reevaluation would now return a different nonempty result.
    writer
        .append("demo", "Events", 1, &rows(&[3]))
        .expect("advance source");
    delayed
}

#[test]
fn refresh_fences_a_delayed_first_create_before_reclaim() {
    fenced_retry(false, false);
}

#[test]
fn refresh_retries_a_first_fence_that_lost_its_reply() {
    fenced_retry(true, false);
}

#[test]
fn refresh_fences_a_delayed_first_create_after_owner_restart() {
    fenced_retry(false, true);
    fenced_retry(true, true);
}

fn fenced_retry(lose_reply: bool, restart: bool) {
    for empty in [false, true] {
        let f = Fixture::new();
        let store = f.source();
        let writer = f.open("writer");
        let delayed = defer_first(&f, &writer, &store, empty);
        let writer = if restart {
            drop(writer);
            let reopened = f.open("recovery");
            reopened.load_views(1).expect("recover without receipt");
            reopened
        } else {
            writer
        };
        let backend = &f.backend;
        // Stop after recovery. A successful successor CAS would hide a missing fence.
        let slot = writer.writer().expect("hold publication");
        if lose_reply {
            backend.lose_ack.store(true, Ordering::Relaxed);
            request(&writer);
            step(&writer, &store);
            assert!(writer.views.wait_refresh("demo", "selected").is_err());
            assert!(!backend.lose_ack.load(Ordering::Relaxed));
            assert!(backend.head(&delayed.pending).expect("marker").is_some());
            assert!(backend.head(&delayed.current).expect("fence").is_some());
            delayed.assert_keys(&f, true);
        }
        request(&writer);
        step(&writer, &store);
        assert!(writer.views.wait_refresh("demo", "selected").is_err());
        assert!(backend.head(&delayed.pending).expect("recovered").is_none());
        delayed.assert_keys(&f, false);
        // Deliver the real create while the old keys are gone and no successor
        // can publish. An unfenced backend would select a deleted root here.
        assert!(matches!(
            backend.compare_and_swap(&delayed.current, None, &delayed.candidate),
            Err(TelemetryError::StaleCatalog { .. })
        ));
        let fenced = f.open("fenced");
        fenced.load_views(1).expect("reopen fence");
        check(&fenced, &[], 0);

        drop(slot);
        request(&writer);
        step(&writer, &store);
        let result = writer
            .views
            .wait_refresh("demo", "selected")
            .expect("retry");
        assert_eq!(result.generation, 1);
        let cold = f.open("cold");
        cold.load_views(1).expect("discover replacement");
        check(&cold, if empty { &[] } else { &[1, 2, 3] }, 1);
        delayed.assert_keys(&f, false);
    }
}

#[test]
fn refresh_confirms_a_first_create_that_won_after_expiry_before_recovery() {
    for empty in [false, true] {
        let f = Fixture::new();
        let store = f.source();
        let writer = f.open("writer");
        let delayed = defer_first(&f, &writer, &store, empty);
        f.backend
            .compare_and_swap(&delayed.current, None, &delayed.candidate)
            .expect("original wins");
        let before = writer.stats();
        request(&writer);
        step(&writer, &store);
        let result = writer
            .views
            .wait_refresh("demo", "selected")
            .expect("confirm");
        assert_eq!(result.generation, 1);
        let after = writer.stats();
        assert_eq!(after.put_requests, before.put_requests);
        assert_eq!(after.compare_and_swaps, before.compare_and_swaps);
        assert_eq!(after.delete_requests, before.delete_requests);
        delayed.assert_keys(&f, true);
        assert_eq!(
            f.backend.get(&delayed.current, 64 << 10).expect("CURRENT"),
            delayed.candidate
        );
        let cold = f.open("cold");
        cold.load_views(1).expect("discover original");
        check(&cold, if empty { &[] } else { &[1, 2] }, 1);
    }
}

#[test]
fn refresh_refuses_an_additional_foreign_schedule_position() {
    let f = Fixture::new();
    let store = f.source();
    let writer = f.open("writer");
    setup(&writer);
    step(&writer, &store);
    let pin = selected(&writer);
    let namespace = pin.tier.root().pages[0]
        .page_key
        .split_once("/transactions/")
        .expect("namespace")
        .0;
    let current = format!("{namespace}/CURRENT");
    let backend = &f.backend;
    let meta = backend.head(&current).expect("probe").expect("CURRENT");
    let mut selection: serde_json::Value =
        serde_json::from_slice(&backend.get(&current, meta.bytes).expect("selection"))
            .expect("pointer");
    let positions = selection["view_positions"]
        .as_object_mut()
        .expect("positions");
    let (id, offset) = positions.iter().next().expect("position");
    let foreign = if id.starts_with('0') { "1" } else { "0" }.repeat(64);
    let offset = offset.clone();
    positions.insert(foreign, offset);
    backend
        .compare_and_swap(
            &current,
            Some(&meta.version_token),
            &serde_json::to_vec(&selection).expect("encode"),
        )
        .expect("foreign position");
    assert!(f.open("cold").load_views(1).is_err());
    let before = writer.stats();
    request(&writer);
    step(&writer, &store);
    assert!(writer.views.wait_refresh("demo", "selected").is_err());
    assert_eq!(writer.stats().put_requests, before.put_requests);
    assert_eq!(pin.select_sql(READ).expect("previous").rows.len(), 2);
}
