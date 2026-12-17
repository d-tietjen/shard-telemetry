use std::time::{Duration, Instant};

use super::*;

fn legacy_page(
    directory: &TestDirectory,
    change: impl FnOnce(&mut CatalogPage),
) -> (
    TelemetryObjectTier<SharedTelemetryObjectStore>,
    SsdObjectCache,
    crate::NativeQueryWorkLimits,
) {
    let store: SharedTelemetryObjectStore = LocalObjectStore::open(directory.path.join("objects"))
        .expect("object store")
        .into();
    let mut tier = TelemetryObjectTier::open(
        store.clone(),
        ShardId::new(4),
        partition(),
        tier_config(1_024),
    )
    .expect("open legacy catalog");
    tier.publish_group(group_source(&directory.path, 0, 0, 1_000))
        .expect("publish legacy group");
    let original = tier
        .load_page(tier.root().pages.last().expect("published page"))
        .expect("load original page");
    let template = &original.groups[0];
    let mut page = CatalogPage {
        groups: (0..192)
            .map(|sequence| {
                let mut group = template.clone();
                group.group_sequence = sequence;
                group.first_offset = sequence * 10;
                group.last_offset = sequence * 10 + 9;
                group.checkpoint.next_offset = sequence * 10 + 10;
                group.checkpoint.next_placement_sequence = sequence + 1;
                group
            })
            .collect(),
        ..original
    };
    change(&mut page);
    let key = "catalog/legacy-large-page.json";
    let encoded = encode_json(&page, "test legacy catalog page").expect("canonical V1 page bytes");
    let metadata = store
        .put_bytes_if_absent(key, &encoded)
        .expect("store old page");
    let reference =
        CatalogPageRef::from_page(&page, key.to_owned(), &metadata).expect("bind old page");
    let mut work = crate::NativeQueryWorkLimits::for_ram_budget(8 * 1024 * 1024, 1);
    work.max_control_object_bytes = 48 * 1024;
    assert!(reference.page_bytes > work.max_control_object_bytes as u64);
    let root = Arc::make_mut(&mut tier.root);
    root.latest_checkpoint = Some(reference.last_checkpoint);
    root.pages = vec![reference];
    let cache = SsdObjectCache::open(directory.path.join("cache"), SsdCacheConfig::default())
        .expect("control cache");
    (tier, cache, work)
}

#[test]
fn oversized_legacy_page_visits_only_selected_groups_in_original_order() {
    let directory = TestDirectory::new("legacy-large-page");
    let (tier, cache, work) = legacy_page(&directory, |_| {});
    let before = tier.object_store().stats();
    let mut groups = Vec::new();
    tier.for_each_query_group_cached_until(
        TierQueryRange {
            first_offset: Some(987),
            last_offset: Some(1010),
            ..TierQueryRange::default()
        },
        &cache,
        None,
        Some(work),
        Some(Instant::now() + Duration::from_secs(20)),
        |group| {
            groups.push(group.group_sequence);
            Ok(true)
        },
    )
    .expect("visit a legacy V1 page larger than the full control workspace");
    assert_eq!(groups, [98, 99, 100, 101]);
    let after = tier.object_store().stats();
    assert_eq!(
        after.get_requests, before.get_requests,
        "no whole-object GET"
    );
    assert!(after.range_requests > before.range_requests);
    assert_eq!(
        after.range_bytes - before.range_bytes,
        3 * tier.root().pages[0].page_bytes
    );
}

#[test]
fn over_budget_legacy_page_validates_late_entries_before_visiting_any_group() {
    let directory = TestDirectory::new("legacy-large-malformed-page");
    let (tier, cache, work) = legacy_page(&directory, |page| {
        page.groups[110].group_sequence = 1;
    });
    let mut called = false;
    let result = tier.for_each_query_group_cached_until(
        TierQueryRange::default(),
        &cache,
        None,
        Some(work),
        Some(Instant::now() + Duration::from_secs(20)),
        |_| {
            called = true;
            Ok(true)
        },
    );
    assert!(matches!(result, Err(TelemetryError::CorruptTier(_))));
    assert!(
        !called,
        "no manifest callback is allowed before full page validation"
    );
}

fn legacy_manifest(
    directory: &TestDirectory,
    change: impl FnOnce(&mut TierGroupManifest),
) -> (
    TelemetryObjectTier<SharedTelemetryObjectStore>,
    SsdObjectCache,
    crate::NativeQueryWorkLimits,
    TierGroupManifest,
) {
    let store: SharedTelemetryObjectStore = LocalObjectStore::open(directory.path.join("objects"))
        .expect("object store")
        .into();
    let mut tier = TelemetryObjectTier::open(
        store.clone(),
        ShardId::new(4),
        partition(),
        tier_config(1_024),
    )
    .expect("open legacy catalog");
    let mut source = group_source(&directory.path, 0, 0, 1_000);
    let template = &source.blocks[0];
    source.blocks = (0..128)
        .map(|block_id| TierBlockEntry {
            block_id,
            first_offset: block_id * 10,
            last_offset: block_id * 10 + 9,
            payload_offset: block_id * 32,
            ..template.clone()
        })
        .collect();
    source.checkpoint.next_offset = 128 * 10;
    write_test_file(&source.artifacts[0].path, &[0; 128 * 32]);
    tier.set_legacy_group_manifest_writes(true);
    let mut manifest = tier.publish_group(source).expect("publish old V1 group");
    let mut work = crate::NativeQueryWorkLimits::for_ram_budget(8 * 1024 * 1024, 1);
    work.max_control_object_bytes = 48 * 1024;
    let page = tier.root().pages.last().expect("published page");
    let mut page = tier.load_page(page).expect("load small original page");
    assert!(page.groups[0].manifest_bytes > work.max_control_object_bytes as u64);
    change(&mut manifest);
    let key = "catalog/legacy-large-manifest.json";
    let encoded = encode_json(&manifest, "test legacy manifest").expect("canonical V1 manifest");
    let metadata = store
        .put_bytes_if_absent(key, &encoded)
        .expect("store test manifest");
    page.groups[0] = CatalogGroupEntry::from_manifest(&manifest, key.to_owned(), &metadata)
        .expect("bind manifest");
    let key = "catalog/legacy-manifest-page.json";
    let encoded = encode_json(&page, "test legacy catalog page").expect("canonical V1 page");
    let metadata = store
        .put_bytes_if_absent(key, &encoded)
        .expect("store manifest page");
    let page_reference =
        CatalogPageRef::from_page(&page, key.to_owned(), &metadata).expect("bind manifest page");
    Arc::make_mut(&mut tier.root).pages = vec![page_reference];
    let cache = SsdObjectCache::open(directory.path.join("cache"), SsdCacheConfig::default())
        .expect("control cache");
    (tier, cache, work, manifest)
}

#[test]
fn oversized_legacy_manifest_visits_exact_blocks_and_artifacts_without_a_whole_get() {
    let directory = TestDirectory::new("legacy-large-manifest");
    let (tier, cache, work, manifest) = legacy_manifest(&directory, |_| {});
    let before = tier.object_store().stats();
    let mut next_block = 0;
    tier.for_each_query_group_block_cached_until(
        TierQueryRange::default(),
        &cache,
        None,
        Some(work),
        Some(Instant::now() + Duration::from_secs(20)),
        |group, artifacts, block| {
            assert_eq!(group.group_sequence, manifest.group_sequence);
            assert_eq!(artifacts, manifest.artifacts.as_slice());
            assert_eq!(block, &manifest.blocks[next_block]);
            next_block += 1;
            Ok(())
        },
    )
    .expect("visit the original ordered V1 blocks");
    assert_eq!(next_block, manifest.blocks.len());
    let after = tier.object_store().stats();
    assert_eq!(after.get_requests, before.get_requests);
    assert!(after.range_requests > before.range_requests);
}

#[test]
fn oversized_legacy_manifest_checks_late_blocks_before_visiting_any_block() {
    let directory = TestDirectory::new("legacy-large-malformed-manifest");
    let (tier, cache, work, _) = legacy_manifest(&directory, |manifest| {
        manifest.blocks[126].block_id = 1;
    });
    let mut called = false;
    let result = tier.for_each_query_group_block_cached_until(
        TierQueryRange::default(),
        &cache,
        None,
        Some(work),
        Some(Instant::now() + Duration::from_secs(20)),
        |_, _, _| {
            called = true;
            Ok(())
        },
    );
    assert!(matches!(result, Err(TelemetryError::CorruptTier(_))));
    assert!(!called, "full manifest validation precedes callbacks");
}
