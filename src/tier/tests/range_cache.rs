use super::*;

fn store(dir: &TestDirectory, bytes: &[u8]) -> (SharedTelemetryObjectStore, ObjectMetadata) {
    let store = SharedTelemetryObjectStore::from(
        LocalObjectStore::open(dir.path.join("objects")).expect("open"),
    );
    let metadata = store.put_bytes_if_absent("payload", bytes).expect("put");
    (store, metadata)
}

fn config(chunk: u64, limit: u64) -> SsdCacheConfig {
    SsdCacheConfig {
        chunk_bytes: chunk,
        max_bytes: 1 << 20,
        max_read_bytes: limit,
        memory_bytes: 4096,
        parsed_memory_bytes: 0,
    }
}

#[test]
fn selected_buffers_are_local_only_and_cold_reader_still_verifies_all_objects() {
    let dir = TestDirectory::new("selected-cache");
    let backing = FaultingStore::open(&dir.path.join("objects"));
    let remote = SharedTelemetryObjectStore::new(Arc::new(backing.clone()));
    let open = || {
        TelemetryObjectTier::open(remote.clone(), ShardId::new(4), partition(), tier_config(2))
            .expect("open")
    };
    let mut tier = open();
    let cache =
        |path| SsdObjectCache::open(dir.path.join(path), config(4096, 8192)).expect("cache");
    let control = cache("control");
    let payload = cache("payload");
    let source = group_source(&dir.path, 0, 0, 1_000);
    backing.faults.fail_page_put.store(true, Ordering::Relaxed);
    assert!(tier.publish_sealed_group(source.clone(), None).is_err());
    assert_eq!(tier.root().generation, 0);
    assert_eq!(control.used_bytes() + payload.used_bytes(), 0);
    let selected = tier
        .publish_sealed_group(source, None)
        .expect("publish")
        .expect("fresh");
    let after_commit = remote.stats();
    selected.warm(&control, &payload, || 32).expect("fill");
    assert_eq!(remote.stats(), after_commit);
    assert_eq!((control.stats().entries, payload.stats().entries), (3, 1));

    let verify = |tier: &TelemetryObjectTier<SharedTelemetryObjectStore>, control, payload| {
        let entry = tier
            .latest_group_cached(control)
            .expect("catalog")
            .expect("selected");
        let group = tier.load_group_cached(&entry, control).expect("group");
        let body = group.artifact(TierArtifactKind::PayloadPack).expect("body");
        let index = group.artifact(TierArtifactKind::QueryIndex).expect("index");
        assert_eq!(
            tier.read_artifact_cached(body, 64, payload).expect("body"),
            [0; 32]
        );
        assert_eq!(
            tier.read_artifact_cached(index, 64, control)
                .expect("index"),
            b"query-index-0"
        );
    };
    verify(&tier, &control, &payload);
    assert_eq!(remote.stats(), after_commit);
    let reader = open();
    let before = remote.stats();
    verify(&reader, &cache("fresh-control"), &cache("fresh-payload"));
    assert_eq!(remote.stats().range_requests - before.range_requests, 4);
}

#[test]
fn optional_admission_never_evicts_or_exposes_an_unverified_file() {
    let dir = TestDirectory::new("cache-no-eviction");
    let (source, meta) = store(&dir, b"keep");
    let mut limits = config(4, 64);
    limits.max_bytes = CACHE_HEADER_BYTES as u64 + 4;
    limits.memory_bytes = 0;
    let cache = SsdObjectCache::open(dir.path.join("cache"), limits).expect("cache");
    cache
        .read_range_with_metadata(&source, "payload", &meta, 0..4)
        .expect("seed");
    cache
        .warm_bytes("other", "v", b"drop", &|| 4)
        .expect("skip");
    assert_eq!(
        cache
            .read_range_with_metadata(&source, "payload", &meta, 0..4)
            .expect("hit"),
        b"keep"
    );
    assert_eq!(source.stats().range_requests, 1);

    let path = dir.path.join("staged");
    write_test_file(&path, b"new!");
    let artifact = TierArtifact {
        kind: TierArtifactKind::PayloadPack,
        name: "payload".into(),
        object_key: "other".into(),
        bytes: 4,
        checksum_algorithm: CHECKSUM_ALGORITHM.into(),
        checksum: checksum_bytes(b"old!"),
    };
    let mut scratch = Vec::new();
    let empty = SsdObjectCache::open(dir.path.join("empty"), config(4, 64)).expect("cache");
    empty
        .warm_file(&artifact, &path, &mut scratch, &|| 3)
        .expect("insufficient scratch");
    assert_eq!(scratch.capacity(), 0);
    assert!(
        empty
            .warm_file(&artifact, &path, &mut scratch, &|| 4)
            .is_err()
    );
    assert_eq!(empty.stats().entries, 0);
    let budget = std::cell::Cell::new(2_usize);
    empty
        .warm_bytes("two", "v", b"abcdefgh", &|| {
            let left = budget.get();
            budget.set(left.saturating_sub(1));
            left
        })
        .expect("queued export interrupts warming");
    assert_eq!(empty.stats().entries, 1);
}

#[test]
fn overlapping_results_join_once_and_obey_gap_and_response_limits() {
    let dir = TestDirectory::new("cache-overlap");
    let original: Vec<u8> = (0..=255).collect();
    let (source, meta) = store(&dir, &original);
    let cache = SsdObjectCache::open(dir.path.join("cache"), config(32, 256)).expect("cache");
    let ranges = [
        0..0,
        4..28,
        4..12,
        7..7,
        10..44,
        28..32,
        44..68,
        70..88,
        120..124,
    ];
    let actual = cache
        .read_shared_ranges_with_metadata(&source, "payload", &meta, &ranges)
        .expect("joined");
    for (result, range) in actual.iter().zip(&ranges) {
        assert_eq!(
            result.as_ref(),
            &original[range.start as usize..range.end as usize]
        );
    }
    assert_eq!(
        (source.stats().range_requests, source.stats().range_bytes),
        (2, 88)
    );
    let reread = cache
        .read_ranges_with_metadata(&source, "payload", &meta, &ranges)
        .expect("cached");
    for (result, range) in reread.iter().zip(&ranges) {
        assert_eq!(result, &original[range.start as usize..range.end as usize]);
    }
    assert_eq!(source.stats().range_requests, 2);
    let invalid = [4..8, 0..4];
    let backwards = std::ops::Range { start: 9, end: 8 };
    for batch in [
        &invalid[..],
        &[0..9, 255..257],
        &[0..200, 1..80],
        &[backwards],
        &vec![0..0; 100],
    ] {
        assert!(
            cache
                .read_ranges_with_metadata(&source, "payload", &meta, batch)
                .is_err()
        );
    }
    assert_eq!(source.stats().range_requests, 2);
}

#[test]
fn dense_batch_borrows_one_buffer_without_pinning_it_for_sparse_or_detached_results() {
    let dir = TestDirectory::new("cache-batch");
    let original: Vec<u8> = (0..=255).collect();
    let (source, meta) = store(&dir, &original);
    let cache = SsdObjectCache::open(dir.path.join("cache"), config(256, 4096)).expect("cache");
    let ranges = (0..64).map(|i| i * 4..i * 4 + 4).collect::<Vec<_>>();
    let read = |ranges: &[Range<u64>]| {
        cache
            .read_range_batch_with_metadata(&source, "payload", &meta, ranges)
            .expect("batch")
    };
    assert!(read(&[]).is_empty());
    let batch = read(&ranges);
    assert_eq!(batch.len(), ranges.len());
    assert!(batch.get(64).is_none());
    let retained = cache
        .read_shared_ranges_with_metadata(&source, "payload", &meta, &[0..256, 256..256])
        .expect("cache hit");
    let chunk = retained[0].as_ref();
    let mut native = cache.payloads(&source, "payload", &meta);
    for (i, bytes) in batch.iter().enumerate() {
        assert_eq!(bytes, &original[i * 4..i * 4 + 4]);
        let expected = chunk[i * 4..].as_ptr();
        assert_eq!(bytes.as_ptr(), expected);
        assert_eq!(native.take(&ranges, i).expect("frame").as_ptr(), expected);
    }
    let sparse = read(&vec![4..8; 48]);
    for bytes in sparse.iter() {
        assert_eq!(bytes, &original[4..8]);
        assert_ne!(bytes.as_ptr(), chunk[4..].as_ptr(), "duplicates count once");
    }
    let detached = cache
        .read_shared_ranges_with_metadata(&source, "payload", &meta, &ranges)
        .expect("owned ranges");
    assert_ne!(detached[0].as_ref().as_ptr(), chunk.as_ptr());
    assert_eq!(source.stats().range_requests, 1);
}

#[test]
fn sparse_hits_survive_a_change_of_query_shape_and_skip_cached_islands() {
    let dir = TestDirectory::new("cache-sparse");
    let original: Vec<u8> = (0..=255).collect();
    let (source, meta) = store(&dir, &original);
    let path = dir.path.join("cache");
    let open = || SsdObjectCache::open(&path, config(128, 256)).expect("cache");
    let cache = open();
    for range in [0..16, 16..32, 48..64, 128..160] {
        cache
            .read_range_with_metadata(&source, "payload", &meta, range)
            .expect("seed");
    }
    drop(cache);
    let cache = open();
    let offline = LocalObjectStore::open(dir.path.join("offline")).expect("empty");
    let joined = cache
        .read_ranges_with_metadata(&offline, "payload", &meta, &[0..16, 16..32, 129..132])
        .expect("join and slice from disk");
    assert_eq!(
        joined,
        [&original[..16], &original[16..32], &original[129..132]]
    );
    let before = source.stats();
    assert_eq!(
        cache
            .read_range_with_metadata(&source, "payload", &meta, 12..80)
            .expect("holes"),
        original[12..80]
    );
    let after = source.stats();
    assert_eq!(after.range_requests - before.range_requests, 2);
    assert_eq!(after.range_bytes - before.range_bytes, 32);
    assert_eq!(
        cache
            .read_range_with_metadata(&offline, "payload", &meta, 0..80)
            .expect("combined"),
        original[..80]
    );
    let changed = ObjectMetadata {
        version_token: "different".into(),
        ..meta
    };
    assert!(
        cache
            .read_range_with_metadata(&offline, "payload", &changed, 0..16)
            .is_err()
    );
}

#[test]
fn gapped_count_spans_reuse_cached_frames_when_the_plan_changes() {
    let dir = TestDirectory::new("regrouped-count");
    let original: Vec<u8> = (0..=255).collect();
    let (source, meta) = store(&dir, &original);
    let path = dir.path.join("cache");
    let open = || SsdObjectCache::open(&path, config(128, 256)).expect("cache");
    let cache = open();
    let selected = [0..40, 56..90, 110..150, 160..192];
    for i in [0, 2, 3] {
        cache
            .read_range_with_metadata(&source, "payload", &meta, selected[i].clone())
            .expect("previous scan");
    }
    drop(cache);
    let cache = open();
    let mut cursor = cache.payloads(&source, "payload", &meta);
    for missing in [34, 0] {
        let before = source.stats();
        assert!(
            cursor
                .prefetch(
                    0..192,
                    &mut Vec::new(),
                    #[cfg(feature = "s3-client-observations")]
                    &selected,
                )
                .expect("mixed span")
                .is_none()
        );
        for (i, r) in selected.iter().enumerate() {
            let bytes = cursor.take(&selected, i).expect("selected frame");
            assert_eq!(bytes.as_ref(), &original[r.start as usize..r.end as usize]);
        }
        let after = source.stats();
        assert_eq!(
            after.range_requests - before.range_requests,
            u64::from(missing > 0)
        );
        assert_eq!(after.range_bytes - before.range_bytes, missing);
    }
}

#[test]
fn cached_suffix_does_not_subsidize_a_gap_or_split_a_dense_prefix() {
    let dir = TestDirectory::new("cache-joined-prefix");
    let original: Vec<u8> = (0..128).collect();
    let (source, meta) = store(&dir, &original);
    let cache = SsdObjectCache::open(dir.path.join("cache"), config(128, 256)).expect("cache");
    cache
        .read_range_with_metadata(&source, "payload", &meta, 22..56)
        .expect("seed");
    let before = source.stats();
    let result = cache
        .read_ranges_with_metadata(&source, "payload", &meta, &[0..8, 8..16, 20..64])
        .expect("joined");
    assert_eq!(
        result,
        [&original[..8], &original[8..16], &original[20..64]]
    );
    // Only 18 cold bytes precede the hit, too few to justify the 4-byte gap.
    // Fetch 0..16, 20..22 and 56..64. The hit fills the middle of the last result.
    let after = source.stats();
    assert_eq!(after.range_requests - before.range_requests, 3);
    assert_eq!(after.range_bytes - before.range_bytes, 26);
}

#[test]
fn reopened_demand_cache_refetches_only_missing_and_incomplete_chunks() {
    let dir = TestDirectory::new("demand-cache-restart");
    let original: Vec<u8> = (0..48).collect();
    let (source, meta) = store(&dir, &original);
    let path = dir.path.join("cache");
    let scan = || {
        let cache = SsdObjectCache::open(&path, config(16, 128)).expect("open");
        assert_eq!(
            cache
                .read_range_with_metadata(&source, "payload", &meta, 0..48)
                .expect("read"),
            original
        );
    };
    scan();
    assert_eq!(source.stats().range_bytes, 48);
    let mut files = fs::read_dir(&path)
        .expect("cache directory")
        .map(|entry| entry.expect("chunk").path())
        .collect::<Vec<_>>();
    files.sort();
    assert_eq!(files.len(), 3);

    // A crash can lose a rename or leave a file with only its header.
    fs::remove_file(&files[0]).expect("remove first chunk");
    File::options()
        .write(true)
        .open(&files[1])
        .expect("open second chunk")
        .set_len(CACHE_HEADER_BYTES as u64)
        .expect("truncate second chunk");
    scan();
    assert_eq!(source.stats().range_bytes, 48 + 32);
    scan();
    assert_eq!(source.stats().range_bytes, 48 + 32);
}

#[test]
fn cache_rejects_wrong_length_or_swapped_files_and_prevents_stale_offsets() {
    let dir = TestDirectory::new("cache-integrity");
    let original: Vec<u8> = (0..=255).collect();
    let (source, meta) = store(&dir, &original);
    let path = dir.path.join("cache");
    let cache = SsdObjectCache::open(&path, config(16, 128)).expect("cache");
    cache
        .read_range_with_metadata(&source, "payload", &meta, 0..32)
        .expect("two chunks");
    drop(cache);
    let mut paths = fs::read_dir(&path)
        .expect("dir")
        .map(|p| p.expect("chunk").path())
        .collect::<Vec<_>>();
    paths.sort();
    assert_eq!(paths.len(), 2);
    fs::copy(&paths[1], &paths[0]).expect("wrong binding");
    File::options()
        .write(true)
        .open(&paths[1])
        .expect("file")
        .set_len(1 << 20)
        .expect("wrong length");
    let cache = SsdObjectCache::open(&path, config(16, 128)).expect("reopen");
    assert_eq!(
        cache
            .read_range_with_metadata(&source, "payload", &meta, 0..32)
            .expect("repair"),
        original[..32]
    );
    assert_eq!(source.stats().range_bytes, 64);
    drop(cache);
    let cache = SsdObjectCache::open(&path, config(8, 128)).expect("changed geometry");
    assert_eq!(
        cache
            .read_range_with_metadata(&source, "payload", &meta, 8..16)
            .expect("changed"),
        original[8..16]
    );
}

#[test]
fn short_joined_response_cannot_seed_any_chunk_or_partial_result() {
    let dir = TestDirectory::new("cache-short");
    let source =
        CountingStore::new(LocalObjectStore::open(dir.path.join("objects")).expect("store"));
    let meta = source
        .put_bytes_if_absent("payload", b"0123456789abcdef")
        .expect("payload");
    let cache = SsdObjectCache::open(dir.path.join("cache"), config(4, 16)).expect("cache");
    source.truncate_once.store(true, Ordering::Relaxed);
    let read = || cache.read_range_with_metadata(&source, "payload", &meta, 0..16);
    assert!(read().is_err());
    assert_eq!(
        (cache.stats().entries, cache.stats().memory_entries),
        (0, 0)
    );
    assert_eq!(read().expect("retry"), b"0123456789abcdef");
    assert_eq!(read().expect("cache"), b"0123456789abcdef");
    assert_eq!(source.range_reads.load(Ordering::Relaxed), 2);
}

#[test]
fn reverse_windows_do_not_reread_the_consumed_suffix() {
    let dir = TestDirectory::new("cache-reverse");
    let original: Vec<u8> = (0..=255).collect();
    let (remote, meta) = store(&dir, &original);
    let mut limits = config(32, 64);
    limits.memory_bytes = 0;
    limits.max_bytes = 1;
    let cache = SsdObjectCache::open(dir.path.join("cache"), limits).expect("cache");
    let mut cursor = cache.payloads(&remote, "payload", &meta);
    let ranges = (0..32).map(|i| i * 8..i * 8 + 8).collect::<Vec<_>>();
    cursor.set_order((0..ranges.len()).rev());
    for i in (0..ranges.len()).rev() {
        assert_eq!(
            cursor.take(&ranges, i).expect("reverse").as_ref(),
            &original[8 * i..8 * i + 8]
        );
    }
    assert_eq!(
        (remote.stats().range_requests, remote.stats().range_bytes),
        (4, 256)
    );
    cursor.set_order([1, 0, 3, 2].into_iter());
    for i in [1, 0, 3, 2] {
        assert_eq!(
            cursor.take(&ranges, i).expect("scattered").as_ref(),
            &original[8 * i..8 * i + 8]
        );
    }
    assert_eq!(remote.stats().range_bytes, 288);
}

#[test]
fn block_visitor_never_requires_a_prefix_before_a_cached_result() {
    let dir = TestDirectory::new("cache-scan-existing");
    let original: Vec<u8> = (0..=255).collect();
    let (remote, meta) = store(&dir, &original);
    let offline = LocalObjectStore::open(dir.path.join("offline")).expect("empty");
    let cache = SsdObjectCache::open(dir.path.join("cache"), config(128, 256)).expect("cache");
    cache
        .read_range_with_metadata(&remote, "payload", &meta, 48..64)
        .expect("seed");
    assert_eq!(
        cache
            .read_block(&offline, "payload", &meta, 48..64, true)
            .expect("cache only")
            .as_ref(),
        &original[48..64]
    );
    for i in (0..48).step_by(16) {
        cache
            .read_range_with_metadata(&remote, "payload", &meta, i..i + 16)
            .expect("seed");
    }
    let before = cache.stats();
    for i in (0..64).step_by(16) {
        cache
            .read_block(&offline, "payload", &meta, i..i + 16, true)
            .expect("cache only");
    }
    assert_eq!(cache.stats().hits - before.hits, 4);
}

#[test]
fn bounded_payload_windows_preserve_frame_indexes_and_full_scan_chunk_reuse() {
    let dir = TestDirectory::new("cache-windows");
    let original: Vec<u8> = (0..=255).collect();
    let (source, meta) = store(&dir, &original);
    let cache = SsdObjectCache::open(dir.path.join("cache"), config(32, 48)).expect("cache");
    let mut cursor = cache.payloads(&source, "payload", &meta);
    let ranges = [0..32, 32..64, 64..80, 80..112];
    for index in [0, 3, 1, 2] {
        let bytes = cursor.take(&ranges, index).expect("within cap");
        assert_eq!(
            bytes.as_ref(),
            &original[ranges[index].start as usize..ranges[index].end as usize]
        );
    }
    assert_eq!(source.stats().range_bytes, 112);
    let before = source.stats();
    for i in 128..192 {
        let bytes = cache
            .read_block(&source, "payload", &meta, i..i + 1, true)
            .expect("scan");
        assert_eq!(bytes.as_ref(), &[i as u8]);
    }
    assert_eq!(source.stats().range_requests - before.range_requests, 2);
    assert_eq!(source.stats().range_bytes - before.range_bytes, 64);
}
