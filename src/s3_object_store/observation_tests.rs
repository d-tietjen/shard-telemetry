//! Independent HTTP fixtures for the SearchBench client boundary.
use super::*;
use serde_json::Value;

fn observe(endpoint: &Endpoint, retries: usize, run: impl FnOnce(&S3ObjectStore)) -> Vec<Value> {
    let file = FixtureFile::new();
    std::fs::remove_file(&file.0).expect("fresh path");
    let store = endpoint.open(
        S3ObjectStoreTransportLimits {
            max_retries: retries,
            ..limits()
        },
        Some(publication_limits()),
        Some(&file.0),
    );
    run(&store);
    assert_eq!(
        Arc::strong_count(store.capture.as_ref().expect("observed")),
        1
    );
    drop(store);
    let raw = std::fs::read_to_string(&file.0).expect("closed capture");
    for forbidden in [
        "localhost",
        "127.0.0.1",
        "private",
        "payload-secret",
        "bucket",
        "writer",
        "fixture-upload",
        "SlowDown",
        "ETag",
    ] {
        assert!(!raw.contains(forbidden));
    }
    eprintln!("redacted client capture\n{raw}");
    let mut rows = raw
        .lines()
        .map(|s| serde_json::from_str::<Value>(s).expect("event"))
        .collect::<Vec<_>>();
    let requests = endpoint.requests.lock().expect("peer log");
    assert_eq!(
        rows.pop(),
        Some(serde_json::json!({"kind":"s3_client_end","records":requests.len()}))
    );
    assert_eq!(rows.len(), requests.len());
    for (index, (event, request)) in rows.iter().zip(requests.iter()).enumerate() {
        assert_eq!(event["index"], index + 1);
        assert_eq!(event["submitted_body_bytes"], request.body.len());
    }
    rows
}

#[test]
fn client_attempts_distinguish_retries_from_immutable_checks() {
    let endpoint = Endpoint::new(Behavior::Fail503);
    let rows = observe(&endpoint, 2, |store| {
        assert!(
            store
                .put_bytes_if_absent("private", b"private data")
                .is_err()
        );
    });
    assert_eq!(rows.len(), 3);
    for (i, row) in rows.iter().enumerate() {
        assert_eq!(row["operation"], "PUT");
        assert_eq!(row["status"], 503);
        assert_eq!(row["retry"], i != 0);
        assert_eq!(row["outcome"], if i < 2 { "retried" } else { "error" });
    }

    let endpoint = Endpoint::new(Behavior::Immutable);
    let rows = observe(&endpoint, 0, |store| {
        for _ in 0..2 {
            store
                .put_bytes_if_absent("private", b"private data")
                .expect("create or confirm");
        }
        assert_eq!(store.get("private", 64).expect("read"), b"private data");
    });
    assert_eq!(rows.len(), 4);
    assert!(rows.iter().all(|r| r["retry"] == false));
    assert_eq!(rows[1]["status"], 412);
    assert_eq!(rows[1]["outcome"], "error");
    assert_eq!(rows[2]["operation"], "GET");
    assert_eq!(rows[2]["polled_body_bytes"], 0);
    assert_eq!(rows[2]["body"], "incomplete");
    assert_eq!(rows[3]["polled_body_bytes"], 12);
    assert_eq!(rows[3]["body"], "complete");
}

#[test]
fn resumed_get_counts_only_the_polled_prefix_and_remainder() {
    let endpoint = Endpoint::new(Behavior::Resume);
    let rows = observe(&endpoint, 1, |store| {
        assert_eq!(store.get("private", 64).expect("resumed"), b"abcdefghi");
    });
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["polled_body_bytes"], 3);
    assert_eq!(rows[0]["body"], "error");
    assert_eq!(rows[0]["outcome"], "retried");
    assert_eq!(rows[1]["status"], 206);
    assert_eq!(rows[1]["polled_body_bytes"], 6);
    assert_eq!(rows[1]["body"], "complete");
    assert_eq!(rows[1]["retry"], true);
    assert_eq!(rows[1]["outcome"], "ok");
}

#[test]
fn range_observer_counts_selected_intervals_once_and_clears_the_scope() {
    let endpoint = Endpoint::new(Behavior::ScanRange);
    let rows = observe(&endpoint, 0, |store| {
        let range = 16..65552;
        let selected = [0..18, 18..23, 19..21, 48..48, 65549..65553];
        let key = "private/groups/payload-secret";
        let shared = crate::SharedTelemetryObjectStore::for_s3(store.clone());
        let metadata = ObjectMetadata {
            bytes: 131072,
            version_token: "immutable".into(),
            content_digest: String::new(),
        };
        let file = FixtureFile::new();
        let directory = file.0.with_extension("cache");
        let cache = crate::SsdObjectCache::open(&directory, crate::SsdCacheConfig::default())
            .expect("cache");
        for (name, buffer) in [(key, Some(Vec::new())), ("private/payload-other", None)] {
            let source = cache.payloads(&shared, name, &metadata);
            let body = source.span(range.clone(), buffer, &selected).expect("read");
            assert_eq!(body.len(), 65536);
            assert_eq!(source.single(range.clone()).expect("cached"), body);
        }
        assert_eq!(
            store.get_range(key, range).expect("full selection").len(),
            65536
        );
        drop(cache);
        std::fs::remove_dir_all(directory).expect("cleanup");
    });
    assert_eq!(rows.len(), 3);
    for row in &rows {
        assert_eq!(row["component"], "payload");
        assert_eq!(row["response_length"], 65536);
        assert_eq!(row["service_ack"], false);
        assert_eq!(row["polled_body_bytes"], 65536);
    }
    assert_eq!(rows[0]["selected_bytes"], 10);
    assert_eq!(rows[1]["selected_bytes"], 10);
    assert!(rows[2]["selected_bytes"].is_null());
}

#[test]
fn multipart_failure_is_a_distinct_part_and_abort() {
    let endpoint = Endpoint::new(Behavior::FailMultipartPart);
    let source = FixtureFile::new();
    std::fs::File::options()
        .write(true)
        .open(&source.0)
        .expect("source")
        .set_len((4 * MULTIPART_CHUNK_BYTES) as u64)
        .expect("oversize file");
    let rows = observe(&endpoint, 0, |store| {
        assert!(store.put_file_if_absent("private", &source.0).is_err());
    });
    assert_eq!(
        rows.iter().map(|r| &r["operation"]).collect::<Vec<_>>(),
        [
            "GET",
            "MULTIPART_START",
            "MULTIPART_PART",
            "MULTIPART_ABORT"
        ]
    );
    assert_eq!(rows[2]["outcome"], "error");
    assert_eq!(rows[3]["outcome"], "ok");
    assert!(rows.iter().all(|r| r["retry"] == false));
}

#[cfg(feature = "s3-read-observations")]
#[test]
fn abandoned_read_owns_resumed_gets_until_settlement() {
    let endpoint = Endpoint::new(Behavior::Resume);
    let ledger = FixtureFile::new();
    let phases = FixtureFile::new();
    for file in [&ledger, &phases] {
        std::fs::remove_file(&file.0).expect("fresh capture");
    }
    let store = endpoint.open_recorded(
        S3ObjectStoreTransportLimits {
            max_retries: 1,
            ..limits()
        },
        None,
        Some(&ledger.0),
        Some(&phases.0),
    );
    let runtime = read_runtime(Duration::from_secs(5));
    runtime.lifecycle().observe_s3_reads();
    let recorder = runtime.lifecycle().reader.get().expect("attached reader");
    let first = recorder.begin().expect("request");
    let lease = runtime.try_budgeted_read().expect("memory");
    lease.profile.set(Arc::clone(&first)).expect("attach");
    first.status(200);
    drop(crate::read_profile::Response(Some(first)));
    let repeat = recorder.begin().expect("repeat");
    assert!(runtime.try_budgeted_read().is_none());
    repeat.status(429);
    drop(repeat);
    // The original worker continues independently of the refused request.
    let owner = thread::spawn(move || {
        ReadAdmission::with_current(Some(&lease), || {
            assert_eq!(store.get("private", 64).expect("resume"), b"abcdefghi");
        });
        (store, lease)
    });
    let (store, lease) = owner.join().expect("worker");
    drop(lease);
    assert!(runtime.try_budgeted_read().is_some());
    runtime.lifecycle().begin_draining();
    runtime.lifecycle().request_shutdown();
    drop(store);
    S3ObjectStore::finish_client_observations().expect("both trailers");
    let raw = std::fs::read_to_string(&phases.0).expect("trace");
    for secret in [
        "private",
        "bucket",
        "localhost",
        "127.0.0.1",
        "immutable",
        "abcdefghi",
    ] {
        assert!(!raw.contains(secret));
    }
    let events = raw
        .lines()
        .map(|row| serde_json::from_str::<Value>(row).expect("event"))
        .collect::<Vec<_>>();
    assert_eq!(
        events.last(),
        Some(&serde_json::json!({"kind":"end","records":2}))
    );
    assert!(
        events
            .iter()
            .any(|e| e["kind"] == "status" && e["id"] == 2 && e["status"] == 429)
    );
    assert!(
        events
            .iter()
            .any(|e| e["kind"] == "abandoned" && e["id"] == 1 && e["reason"] == "disconnect")
    );
    assert_eq!(events.iter().filter(|e| e["kind"] == "settled").count(), 2);
    let attempts: Vec<_> = events.iter().filter(|e| e["kind"] == "attempt").collect();
    assert_eq!(attempts.len(), 2);
    for (idx, row) in attempts.iter().enumerate() {
        assert_eq!(row["id"], 1);
        assert_eq!(row["index"], idx + 1);
        assert_eq!(row["active_gets"], 1);
        assert_eq!(row["http"], "1.1");
        assert_eq!(row["abandoned_bytes"], [3, 6][idx]);
        let times = [
            "queued_ns",
            "running_ns",
            "issue_ns",
            "headers_ns",
            "first_ns",
            "end_ns",
        ]
        .map(|k| row[k].as_u64().expect("timing"));
        assert!(times.is_sorted());
    }
    assert!(attempts[0]["body_end_ns"].is_null());
    assert!(attempts[1]["body_end_ns"].is_u64());
}
