//! An expired PENDING does not cancel a CURRENT request already sent to the store.

use super::*;
use crate::TelemetryObjectStore;
use serde_json::Value;

#[test]
fn expired_merge_cannot_select_reclaimed_objects_after_writer_recovery() {
    for empty in [false, true] {
        let fixture = Fixture::new();
        let backend = &fixture.backend;
        let writer = fixture.open("writer");
        let measure = if empty {
            ViewColumn::count_non_null("trace_id", "n")
        } else {
            ViewColumn::count("n")
        };
        writer
            .create_view("demo", &summing(measure), false, || Ok(vec![0]))
            .expect("view");
        publish(&writer, 0, &["a"], 3).expect("first");
        publish(&writer, 1, &["b"], 3).expect("second");
        // Exercise a previous rewrite boundary, including a zero-row anchor.
        let base = writer.optimize_view("demo", "daily").expect("first merge");
        assert_eq!(base.rows, u64::from(!empty));
        publish(&writer, 2, &["c"], 3).expect("third");
        let pin = writer.open("demo", "daily").expect("old selection");
        let total = "SELECT tenant,sum(n) AS n FROM daily GROUP BY tenant";
        let before = pin.select_sql(total).expect("old total");
        let namespace = pin.tier.root().pages[0]
            .page_key
            .split_once("/transactions/")
            .expect("namespace")
            .0;
        let current = format!("{namespace}/CURRENT");
        let pending = format!("{namespace}/PENDING");
        let read = |key: &str| -> Value {
            serde_json::from_slice(&backend.get(key, 64 << 10).expect("control")).expect("JSON")
        };
        let original = read(&current);
        let (signal, ready) = channel();
        let (resume, wait) = channel();
        *backend.pause.lock().expect("arm") = Some((signal, wait));
        std::thread::scope(|scope| {
            let delayed = scope.spawn(|| writer.optimize_view("demo", "daily"));
            ready
                .recv_timeout(Duration::from_secs(10))
                .expect("CURRENT dispatched");

            let marker = backend.head(&pending).expect("probe").expect("PENDING");
            let mut staged = read(&pending);
            staged["reclaim_after_unix_millis"] = 1.into();
            backend
                .compare_and_swap(
                    &pending,
                    Some(&marker.version_token),
                    &serde_json::to_vec(&staged).expect("expire"),
                )
                .expect("expire after dispatch");

            let next = fixture.open("recovery");
            next.load_views(1).expect("reader discovery");
            assert_eq!(next.sql("demo", total).expect("old data"), before);
            let stats = next.stats();
            assert_eq!(stats.put_requests, 0);
            assert_eq!(stats.compare_and_swaps, 0);
            assert_eq!(stats.delete_requests, 0);

            // No successor may move CURRENT on our behalf. Fail the append
            // after recovery, leaving only the fence to reject the late CAS.
            backend.fail_page.store(true, Ordering::Relaxed);
            publish(&next, 3, &["d"], 3).expect_err("stop before successor selection");
            assert!(!backend.fail_page.load(Ordering::Relaxed));
            assert!(backend.head(&pending).expect("probe").is_none());
            for key in staged["owned_objects"].as_array().expect("owned") {
                let key = key.as_str().expect("key");
                assert!(backend.head(key).expect("probe").is_none(), "{key}");
            }
            let mut fenced = read(&current);
            resume.send(()).expect("deliver delayed selection");
            delayed.join().expect("writer").expect_err("stale merge");
            let body = fenced.as_object_mut().expect("selection");
            assert!(body.remove("fence").is_some());
            assert_eq!(fenced, original);

            let cold = fixture.open("cold");
            cold.load_views(1).expect("reopen fence");
            assert_eq!(
                cold.views.list("demo").expect("status")[0].next_offsets,
                [3]
            );
            assert_eq!(cold.sql("demo", total).expect("retained data"), before);
            publish(&next, 3, &["d"], 3).expect("retry append");
            let selected = next.optimize_view("demo", "daily").expect("retry merge");
            assert_eq!(selected.rows, u64::from(!empty));
            let after = cold.sql("demo", total).expect("new total");
            if empty {
                assert!(after.rows.is_empty());
            } else {
                assert_eq!(after.rows, [vec![V::String("demo".into()), V::UInt64(4)]]);
            }
            assert_eq!(pin.select_sql(total).expect("pinned"), before);
        });
    }
}
