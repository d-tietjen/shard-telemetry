use super::*;
use std::time::{Duration, Instant};

fn open(dir: &TestDirectory) -> TelemetryObjectTier<SharedTelemetryObjectStore> {
    let store = LocalObjectStore::open(dir.path.join("objects")).expect("store");
    TelemetryObjectTier::open(
        store.into(),
        ShardId::new(4),
        partition(),
        tier_config(1024),
    )
    .expect("tier")
}

fn group(dir: &TestDirectory, count: u64, profiles: u64) -> TierGroupSource {
    let mut source = group_source(&dir.path, 0, 0, 1_000);
    let template = &source.blocks[0];
    let mut payload = Vec::new();
    source.blocks = (0..count)
        .map(|i| {
            let key = i % profiles;
            let first = i / 13 * 256;
            let offset = payload.len() as u64;
            let body = blake3::hash(&i.to_le_bytes());
            payload.extend_from_slice(body.as_bytes());
            if i % 9 == 0 {
                payload.push(0);
            }
            TierBlockEntry {
                block_id: i * 2,
                source_compression_cohort: key.wrapping_mul(u64::MAX / 3),
                placement_id: key,
                compression_shape_hash: key,
                dictionary_id: (key % 3 == 1).then(|| (u128::MAX - u128::from(key)).to_string()),
                compression_level: if key % 7 == 1 { -2 } else { 1 },
                first_offset: first,
                last_offset: first + 255,
                record_count: (i % 142 + 1) as u32,
                structural_bytes: 1024 + i * 3,
                source_bytes: 1024 + i * 3,
                min_timestamp_unix_nanos: 1_700_000_000_000_000_000 + i * 110,
                max_timestamp_unix_nanos: 1_700_000_000_000_000_000 + i * 110 + i % 97,
                payload_offset: offset,
                payload_checksum: checksum_bytes(body.as_bytes()),
                ..template.clone()
            }
        })
        .collect();
    source.checkpoint.next_offset = count * 256;
    write_test_file(&source.artifacts[0].path, &payload);
    source
}

#[test]
fn compact_manifest_reopens_mixed_history_and_retries_without_rewriting() {
    let dir = TestDirectory::new("compact-mixed");
    let mut writer = open(&dir);
    writer.set_legacy_group_manifest_writes(true);
    let old = writer
        .publish_group(group_source(&dir.path, 0, 0, 100))
        .expect("old group");
    writer.set_legacy_group_manifest_writes(false);
    assert_eq!(
        writer
            .publish_group(group_source(&dir.path, 0, 0, 100))
            .expect("retry"),
        old
    );
    let next = writer
        .publish_group(group_source(&dir.path, 1, 10, 300))
        .expect("new group");
    writer.set_legacy_group_manifest_writes(true);
    assert_eq!(
        writer
            .publish_group(group_source(&dir.path, 1, 10, 300))
            .expect("retry"),
        next
    );
    drop(writer);
    let tier = open(&dir);
    let groups = tier
        .candidate_groups(TierQueryRange::default())
        .expect("all");
    assert_eq!(groups.len(), 2);
    assert!(groups[0].manifest_key.ends_with(".json") && groups[1].manifest_key.ends_with(".bin"));
    for (entry, expected) in groups.iter().zip([old, next]) {
        let manifest = tier.load_group(entry).expect("reopen");
        assert_eq!(manifest, expected);
        let bytes = tier
            .read_artifact(
                manifest
                    .artifact(TierArtifactKind::PayloadPack)
                    .expect("payload"),
                4096,
            )
            .expect("bytes");
        assert_eq!(checksum_bytes(&bytes), manifest.blocks[0].payload_checksum);
    }
    let range = TierQueryRange {
        first_offset: Some(10),
        max_timestamp_unix_nanos: Some(399),
        ..Default::default()
    };
    assert_eq!(tier.candidate_groups(range).expect("pruned"), groups[1..]);
}

#[test]
fn compact_manifest_large_groups_share_profiles_and_preserve_gaps() {
    let dir = TestDirectory::new("compact-profile");
    let mut tier = open(&dir);
    let manifest = tier.publish_group(group(&dir, 3231, 28)).expect("publish");
    let entry = tier.latest_group().expect("page").expect("entry");
    let bytes = tier
        .object_store()
        .get(&entry.manifest_key, entry.manifest_bytes)
        .expect("encoded");
    assert_eq!(bytes[20], 28);
    let legacy = encode_json(&manifest, "legacy").expect("json");
    println!(
        "3,231 blocks with 28 profiles, JSON {} B, compact {} B",
        legacy.len(),
        bytes.len()
    );
    assert!(bytes.len() * 6 < legacy.len());
    assert_eq!(tier.load_group(&entry).expect("full"), manifest);
    drop(tier);
    let tier = open(&dir);
    let cache =
        SsdObjectCache::open(dir.path.join("cache"), SsdCacheConfig::default()).expect("cache");
    let mut work = crate::NativeQueryWorkLimits::for_ram_budget(64 << 20, 1);
    for allowance in [4 << 20, 128 << 10] {
        work.max_control_object_bytes = allowance;
        let before = tier.object_store().stats();
        let mut query = tier
            .query_group_layout(
                &entry,
                &cache,
                Some(work),
                Some(Instant::now() + Duration::from_secs(30)),
                None,
            )
            .expect("bounded open");
        assert!(matches!(query, QueryGroupLayout::Compact(_)));
        assert_eq!(query.artifacts(), manifest.artifacts.as_slice());
        let mut index = 0;
        query
            .visit_blocks(|_, block| {
                assert_eq!(block, &manifest.blocks[index]);
                index += 1;
                Ok(())
            })
            .expect("stream");
        assert_eq!(index, manifest.blocks.len());
        let after = tier.object_store().stats();
        assert_eq!(after.head_requests, before.head_requests);
        assert_eq!(after.get_requests, before.get_requests);
        if entry.manifest_bytes <= allowance as u64 {
            assert_eq!(after.range_requests, before.range_requests + 1);
        } else {
            assert_eq!(
                after.range_bytes - before.range_bytes,
                3 * entry.manifest_bytes
            );
        }
    }
}

#[test]
fn compact_manifest_profile_overflow_is_literal_and_noncanonical_ids_remain_exact() {
    let dir = TestDirectory::new("compact-high-cardinality");
    let mut tier = open(&dir);
    let manifest = tier
        .publish_group(group(&dir, 96, 80))
        .expect("inline profiles");
    let entry = tier.latest_group().expect("page").expect("entry");
    let bytes = tier
        .object_store()
        .get(&entry.manifest_key, entry.manifest_bytes)
        .expect("read");
    assert_eq!(bytes[20], 64);
    assert_eq!(tier.load_group(&entry).expect("read profiles"), manifest);
    let mut noncanonical = group_source(&dir.path, 200, 96 * 256, 32);
    noncanonical.blocks[0].dictionary_id = Some("0007".into());
    let old = tier.publish_group(noncanonical).expect("original spelling");
    let entry = tier.latest_group().expect("page").expect("entry");
    assert!(entry.manifest_key.ends_with(".json"));
    assert_eq!(
        tier.load_group(&entry).expect("preserve dictionary name"),
        old
    );
}

fn rebind(entry: &CatalogGroupEntry, bytes: &[u8]) -> CatalogGroupEntry {
    let mut updated = entry.clone();
    updated.manifest_bytes = bytes.len() as u64;
    updated.manifest_checksum = checksum_bytes(bytes);
    updated.manifest_key = entry
        .manifest_key
        .replace(&entry.manifest_checksum, &updated.manifest_checksum);
    updated
}

#[test]
fn compact_manifest_checks_identity_lengths_and_late_references_before_visiting() {
    let dir = TestDirectory::new("compact-invalid");
    let mut tier = open(&dir);
    tier.publish_group(group(&dir, 2, 1)).expect("group");
    let entry = tier.latest_group().expect("page").expect("entry");
    let original = tier
        .object_store()
        .get(&entry.manifest_key, entry.manifest_bytes)
        .expect("wire");
    for n in [0, 1, 8, 21, 99, original.len() - 1] {
        let short = &original[..n];
        assert!(tier.decode_group(&rebind(&entry, short), short).is_err());
    }
    let mut trailing = original.clone();
    trailing.push(0);
    assert!(
        tier.decode_group(&rebind(&entry, &trailing), &trailing)
            .is_err()
    );
    for (offset, data) in [
        (4, &[9][..]),
        (8, &[255; 4]),
        (12, &[255; 4]),
        (16, &[255; 4]),
        (20, &[65]),
        (21, &[7]),
        (69, &[23; 32]),
    ] {
        let mut altered = original.clone();
        altered[offset..offset + data.len()].copy_from_slice(data);
        assert!(
            tier.decode_group(&rebind(&entry, &altered), &altered)
                .is_err()
        );
    }
    let mut changed = entry.clone();
    changed.max_timestamp_unix_nanos += 1;
    assert!(tier.decode_group(&changed, &original).is_err());
    let mut broken = original.clone();
    let start =
        broken.len() - u32::from_le_bytes(broken[16..20].try_into().expect("length")) as usize;
    broken[start] = 1;
    assert!(tier.decode_group(&entry, &broken).is_err());
    assert!(
        tier.decode_group(&rebind(&entry, &broken), &broken)
            .is_err()
    );
    broken = original.clone();
    broken[start + 1..start + 11].fill(255);
    assert!(
        tier.decode_group(&rebind(&entry, &broken), &broken)
            .is_err()
    );
    let entry = rebind(&entry, &broken);
    tier.object_store()
        .put_bytes_if_absent(&entry.manifest_key, &broken)
        .expect("invalid fixture");
    let cache =
        SsdObjectCache::open(dir.path.join("cache"), SsdCacheConfig::default()).expect("cache");
    assert!(
        tier.query_group_layout(&entry, &cache, None, None, None)
            .is_err()
    );
}

#[test]
fn compact_manifest_recovery_and_cache_charge_expanded_storage_before_growth() {
    let dir = TestDirectory::new("compact-admission");
    let mut tier = open(&dir);
    let manifest = tier.publish_group(group(&dir, 512, 4)).expect("publish");
    let entry = tier.latest_group().expect("page").expect("entry");
    let config = SsdCacheConfig {
        parsed_memory_bytes: entry.manifest_bytes * 4,
        ..Default::default()
    };
    let cache = SsdObjectCache::open(dir.path.join("cache"), config).expect("cache");
    assert_eq!(
        *tier.load_group_cached(&entry, &cache).expect("read"),
        manifest
    );
    assert!(
        cache
            .parsed_manifest_hit(&entry, &tier)
            .expect("check")
            .is_none()
    );
    let bytes = tier
        .object_store()
        .get(&entry.manifest_key, entry.manifest_bytes)
        .expect("read");
    let recovery = compact_manifest::recovery_scratch(&entry, &bytes).expect("bounded recovery");
    assert!(recovery < 512 * size_of::<TierBlockEntry>());
    tier.config.max_control_object_bytes = entry.manifest_bytes;
    assert!(tier.load_group(&entry).is_err());
    assert_eq!(
        compact_manifest::load(&tier, &entry, &bytes, false)
            .expect("artifact-only")
            .artifacts,
        manifest.artifacts
    );
}

#[test]
fn compact_manifest_retry_is_independent_of_the_new_writers_encoding_limit() {
    let dir = TestDirectory::new("compact-retry-limit");
    let mut tier = open(&dir);
    tier.config.max_control_object_bytes = 64 << 10;
    let manifest = tier
        .publish_group(group(&dir, 110, 1))
        .expect("compact within limit");
    assert!(
        encode_json(&manifest, "legacy manifest")
            .expect("json")
            .len()
            > 64 << 10
    );
    tier.set_legacy_group_manifest_writes(true);
    let before = tier.object_store().stats();
    assert_eq!(
        tier.publish_group(group(&dir, 110, 1))
            .expect("already published"),
        manifest
    );
    let after = tier.object_store().stats();
    assert_eq!(before.put_requests, after.put_requests);
    assert_eq!(before.compare_and_swaps, after.compare_and_swaps);
    let mut altered = group(&dir, 110, 1);
    altered.blocks[80].compression_level = 9;
    assert!(matches!(
        tier.publish_group(altered),
        Err(TelemetryError::CorruptTier(_))
    ));
}

#[test]
fn compact_manifest_cached_hits_obey_current_summary_and_budgets() {
    let dir = TestDirectory::new("compact-cache");
    let mut tier = open(&dir);
    let manifest = tier.publish_group(group(&dir, 192, 8)).expect("publish");
    let entry = tier.latest_group().expect("catalog").expect("entry");
    let cache =
        SsdObjectCache::open(dir.path.join("cache"), SsdCacheConfig::default()).expect("cache");
    let warm = tier.load_group_cached(&entry, &cache).expect("admit");
    assert_eq!(*warm, manifest);
    assert!(Arc::ptr_eq(
        &warm,
        &tier.load_group_cached(&entry, &cache).expect("hit")
    ));
    let mut work = crate::NativeQueryWorkLimits::for_ram_budget(64 << 20, 1);
    work.max_control_object_bytes = entry.manifest_bytes as usize;
    let stats = cache.stats();
    for _ in 0..3 {
        let QueryGroupLayout::Cached(again) = tier
            .query_group_layout(&entry, &cache, Some(work), None, None)
            .expect("bounded scan of full hit")
        else {
            panic!("full projection was replaced");
        };
        assert!(Arc::ptr_eq(&again, &warm));
        assert!(Arc::ptr_eq(
            &warm,
            &tier.load_group_cached(&entry, &cache).expect("public hit")
        ));
    }
    assert_eq!(cache.stats().parsed_used_bytes, stats.parsed_used_bytes);
    assert_eq!(cache.stats().memory_hits, stats.memory_hits);
    let mut changed = entry.clone();
    changed.max_timestamp_unix_nanos += 10;
    assert!(
        tier.query_group_layout(&changed, &cache, Some(work), None, None)
            .is_err()
    );
    assert!(tier.load_group_cached(&changed, &cache).is_err());
    tier.config.max_control_object_bytes = entry.manifest_bytes;
    assert!(tier.load_group_cached(&entry, &cache).is_err());
    let empty =
        SsdObjectCache::open(dir.path.join("empty"), SsdCacheConfig::default()).expect("empty");
    let before = tier.object_store().stats();
    tier.config.max_control_object_bytes = entry.manifest_bytes - 1;
    assert!(tier.load_group_cached(&entry, &empty).is_err());
    assert_eq!(before, tier.object_store().stats());
}

#[test]
fn compact_manifest_repeat_uses_bounded_columns_and_rechecks_the_selection() {
    let dir = TestDirectory::new("compact-reuse");
    let mut tier = open(&dir);
    let manifest = tier.publish_group(group(&dir, 512, 97)).expect("group");
    let entry = tier.latest_group().expect("page").expect("entry");
    let cache =
        SsdObjectCache::open(dir.path.join("cache"), SsdCacheConfig::default()).expect("cache");
    let work = crate::NativeQueryWorkLimits::for_ram_budget(64 << 20, 1);
    let layout = |w| {
        tier.query_group_layout(&entry, &cache, Some(w), None, None)
            .expect("open")
    };
    assert!(matches!(layout(work), QueryGroupLayout::Compact(_)));
    assert_eq!(cache.stats().parsed_entries, 0);
    let before = tier.object_store().stats();
    let QueryGroupLayout::Prepared(prepared) = layout(work) else {
        panic!("repeat scan should use typed rows");
    };
    assert_eq!(cache.stats().parsed_entries, 1);
    assert_eq!(cache.stats().parsed_used_bytes, prepared.charge());
    let mut rows = 0;
    prepared
        .visit(|artifacts, b| {
            assert_eq!(artifacts, manifest.artifacts);
            assert_eq!(b, &manifest.blocks[rows]);
            if rows == 7 {
                // A visitor can query the same group while its scratch is in use.
                let mut nested = 0;
                layout(work).visit_blocks(|_, other| {
                    assert_eq!(other, &manifest.blocks[nested]);
                    nested += 1;
                    Ok(())
                })?;
                assert_eq!(nested, manifest.blocks.len());
            }
            rows += 1;
            Ok(())
        })
        .expect("nested repeat");
    assert_eq!(rows, manifest.blocks.len());
    let QueryGroupLayout::Prepared(hit) = layout(work) else {
        panic!("expected a hit");
    };
    assert!(Arc::ptr_eq(&hit, &prepared));
    assert_eq!(before, tier.object_store().stats());
    let mut small = work;
    small.max_control_object_bytes = entry.manifest_bytes as usize;
    assert!(matches!(layout(small), QueryGroupLayout::Compact(_)));
    let mut changed = entry.clone();
    changed.max_timestamp_unix_nanos += 1;
    assert!(
        tier.query_group_layout(&changed, &cache, Some(work), None, None)
            .is_err()
    );
    let tight = SsdObjectCache::open(
        dir.path.join("tight"),
        SsdCacheConfig {
            parsed_memory_bytes: prepared.charge() - 1,
            ..SsdCacheConfig::default()
        },
    )
    .expect("cache");
    for _ in 0..3 {
        assert!(matches!(
            tier.query_group_layout(&entry, &tight, Some(work), None, None)
                .expect("stream"),
            QueryGroupLayout::Compact(_)
        ));
    }
    assert_eq!(tight.stats().parsed_entries, 0);
    tier.config.max_blocks_per_group = 1;
    assert!(
        tier.query_group_layout(&entry, &cache, Some(work), None, None)
            .is_err()
    );
}
