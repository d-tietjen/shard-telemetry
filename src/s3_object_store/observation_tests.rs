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
