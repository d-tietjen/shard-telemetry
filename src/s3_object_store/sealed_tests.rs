//! Exercise the production provider and transport against the local fixture.

use super::*;

fn writer(endpoint: &Endpoint) -> S3ObjectStore {
    let mut store = endpoint.store_with_publication(
        S3ObjectStoreTransportLimits {
            request_timeout_ms: 8000,
            ..limits()
        },
        Some(publication_limits()),
    );
    store
        .restrict_transfers(1, MULTIPART_CHUNK_BYTES)
        .expect("one transfer lane");
    store
}

fn metadata(chunks: &[Bytes]) -> ObjectMetadata {
    let mut digest = blake3::Hasher::new();
    for chunk in chunks {
        digest.update(chunk);
    }
    ObjectMetadata {
        version_token: String::new(),
        bytes: chunks.iter().map(|b| b.len() as u64).sum(),
        content_digest: digest.finalize().to_hex().to_string(),
    }
}

#[test]
fn sparse_pack_keeps_signal_buffers_and_reopens_with_one_payload_put() {
    let endpoint = Endpoint::new(Behavior::Immutable);
    let writer = writer(&endpoint);
    let budget = Arc::clone(writer.publication.as_ref().expect("budget"));
    let shared = crate::SharedTelemetryObjectStore::for_s3(writer);
    let first: Arc<[u8]> = Arc::from(&b"first"[..]);
    let last: Arc<[u8]> = Arc::from(&b"last"[..]);
    let mut pack = shared
        .plan_pack(false, || 4096)
        .expect("plan")
        .begin(2)
        .expect("two handles");
    for frame in [&first, &last] {
        assert!(pack.retain(0, || Bytes::from_owner(Arc::clone(frame))));
    }
    let chunks = pack.into_chunks();
    assert_eq!(chunks[0].as_ptr(), first.as_ptr());
    assert_eq!(chunks[1].as_ptr(), last.as_ptr());
    let expected = metadata(&chunks);
    let stored = shared
        .put_chunks("sparse", chunks, &expected)
        .expect("single PUT");
    assert_eq!(stored.bytes, 9);
    assert_eq!(stored.content_digest, expected.content_digest);
    assert_eq!(Arc::strong_count(&first), 1);
    assert_eq!(Arc::strong_count(&last), 1);
    assert_eq!(budget.snapshot(), (0, 0, MULTIPART_CHUNK_BYTES));
    let stats = shared.stats();
    assert_eq!(
        (stats.put_requests, stats.put_bytes, stats.failures),
        (1, 9, 0)
    );
    let reader = endpoint.store(limits());
    assert_eq!(
        reader.get("sparse", 9).expect("independent read"),
        b"firstlast"
    );
    let trace = endpoint.snapshot();
    assert_eq!(trace.len(), 2);
    assert_eq!(
        (trace[0].method.as_str(), trace[1].method.as_str()),
        ("PUT", "GET")
    );
    eprintln!(
        "sparse pack: 2 original allocations, 1 payload PUT, 9 useful bytes, independent GET exact"
    );
}

#[test]
fn large_sealed_pack_splits_frames_and_aborts_before_returning_capacity() {
    // First split falls in the middle of the second frame. The last 37
    // bytes include its tail and the third frame.
    let width = MULTIPART_CHUNK_BYTES;
    for fail in [true, false] {
        let endpoint = Endpoint::new(if fail {
            Behavior::FailMultipartPart
        } else {
            Behavior::Multipart
        });
        let store = writer(&endpoint);
        let middle: Arc<[u8]> = vec![2; width + 13].into();
        let chunks = vec![
            Bytes::from(vec![1; 7]),
            Bytes::from_owner(Arc::clone(&middle)),
            Bytes::from(vec![3; 17]),
        ];
        let expected = metadata(&chunks);
        let result = store.put_chunks("bulk", chunks, &expected);
        let requests = endpoint.requests.lock().expect("observed requests");
        let methods = requests
            .iter()
            .map(|r| r.method.as_str())
            .collect::<Vec<_>>();
        if fail {
            assert!(
                result
                    .expect_err("failure")
                    .to_string()
                    .contains("upload multipart part")
            );
            assert_eq!(methods, ["GET", "POST", "PUT", "DELETE"]);
        } else {
            let result = result.expect("complete multipart");
            assert_eq!(
                (result.bytes, result.content_digest),
                (expected.bytes, expected.content_digest)
            );
            assert_eq!(methods, ["GET", "POST", "PUT", "PUT", "POST"]);
            assert_eq!(requests[3].body.len(), 37);
            assert_eq!(&requests[3].body[..20], &[2; 20]);
            assert_eq!(&requests[3].body[20..], &[3; 17]);
            assert!(requests[3].path.contains("partNumber=2"));
        }
        assert_eq!(requests[2].body.len(), width);
        assert_eq!(&requests[2].body[..7], &[1; 7]);
        assert_eq!(&requests[2].body[7..], &middle[..width - 7]);
        assert!(requests[2].path.contains("partNumber=1"));
        assert_eq!(Arc::strong_count(&middle), 1);
        assert_eq!(
            store.publication.as_ref().expect("lane").snapshot(),
            (0, 0, width)
        );
    }
    eprintln!(
        "multipart: failed first part aborted, 8388645 useful bytes in 2 PUTs, 8388608-byte peak lane"
    );
}

#[test]
fn retry_reuses_the_original_chunks_and_immutable_content_check() {
    let endpoint = Endpoint::new(Behavior::Immutable);
    let store = writer(&endpoint);
    let publish = |last| {
        let chunks = vec![Bytes::from_static(b"part"), Bytes::from_static(last)];
        let expected = metadata(&chunks);
        store.put_chunks("same", chunks, &expected)
    };
    assert_eq!(
        publish(b"1").expect("created"),
        publish(b"1").expect("retry")
    );
    assert!(
        publish(b"2")
            .expect_err("conflict")
            .to_string()
            .contains("different bytes")
    );
    let reader = endpoint.store(limits());
    assert_eq!(reader.get("same", 5).expect("first version"), b"part1");
    assert_eq!(
        store.publication.as_ref().expect("lane").snapshot(),
        (0, 0, MULTIPART_CHUNK_BYTES)
    );
}

#[test]
fn owned_log_frames_match_the_file_layout_even_after_a_mid_pack_spill() {
    use crate::ingest_pack::{decode_indexed_ingest_frames, encode_ingest_pack};
    use crate::stripe::IndexedFrameAppend;
    use crate::tier_ingest::seal_tier_ingest_group;
    use shard_stream_engine::DurableSinkCheckpoint;

    let endpoint = Endpoint::new(Behavior::Immutable);
    let store = crate::SharedTelemetryObjectStore::for_s3(writer(&endpoint));
    assert!(
        store
            .plan_pack(true, || panic!("cache uses files"))
            .is_none()
    );
    let payload = FixtureFile::new();
    std::fs::remove_file(&payload.0).expect("no initial spool");
    let index = FixtureFile::new();
    let appends = (0..512)
        .map(|i| {
            let raw = encode_ingest_pack(&[OtlpLogEvent {
                timestamp_unix_nanos: 1 + i,
                message: Arc::from("repeatable event"),
                ..Default::default()
            }])
            .expect("log");
            let mut frames = decode_indexed_ingest_frames(raw.into(), None, 1).expect("frame");
            frames[0].frame_id = 1 + i;
            IndexedFrameAppend {
                tenant: "demo".into(),
                first_offset: LogicalOffset::new(i),
                last_offset: LogicalOffset::new(i),
                record_count: 1,
                frames,
                next_checkpoint: Some(DurableSinkCheckpoint {
                    topic_partition: TopicPartition::new(
                        crate::LOGS_TOPIC_ID,
                        LogicalPartitionId::new(0),
                    ),
                    next_placement_sequence: shard_stream_core::PlacementSequence::new(1 + i),
                    next_offset: LogicalOffset::new(1 + i),
                }),
            }
        })
        .collect::<Vec<_>>();
    let seal = |grouping, grant| {
        seal_tier_ingest_group(
            &appends,
            &payload.0,
            &index.0,
            grouping,
            None,
            store.plan_pack(false, || grant),
        )
        .expect("stage")
    };
    let (_, plain) = seal(None, 4 << 20);
    let frames = plain.expect("original frames").into_chunks();
    assert_eq!(frames.len(), 512);
    for (frame, input) in frames.iter().zip(&appends) {
        assert_eq!(frame.as_ptr(), input.frames[0].compressed.as_ptr());
    }
    drop(frames);
    let work = Some((
        crate::NativeQueryWorkLimits::for_ram_budget(128 << 20, 1),
        16 << 20,
    ));
    let (blocks, direct) = seal(work, 4 << 20);
    assert!((2..512).contains(&blocks.len()));
    let direct = direct.expect("grouped frames");
    let charge = direct.charge();
    assert!(charge < 4096, "retained input handles after compaction");
    let expected = direct.into_chunks().concat();
    let expected_index = std::fs::read(&index.0).expect("index");
    let (exact, packed) = seal(work, charge);
    assert_eq!(exact, blocks);
    assert_eq!(
        packed.expect("exact grant").into_chunks().concat(),
        expected
    );
    assert!(!payload.0.exists(), "unexpected pack file");
    let (other, spill) = seal(work, charge - 1);
    assert!(spill.is_none());
    assert_eq!(other, blocks);
    assert_eq!(std::fs::read(&payload.0).expect("spool"), expected);
    assert_eq!(std::fs::read(&index.0).expect("index"), expected_index);
    let (legacy, _) = seal(work, 0);
    assert_eq!(legacy, blocks);
    assert_eq!(std::fs::read(&payload.0).expect("legacy file"), expected);
    assert_eq!(
        std::fs::read(&index.0).expect("legacy index"),
        expected_index
    );
    eprintln!(
        "512 stable log addresses, {} compacted chunks and {} bytes, exact at one byte below {charge}",
        blocks.len(),
        expected.len()
    );
}
