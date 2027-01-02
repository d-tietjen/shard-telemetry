use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use shard_stream_core::{LogicalOffset, LogicalPartitionId, TopicId};

use super::*;
use crate::{
    CompressionCohortId, CompressionPlacementId, CompressionTemperature, DictionaryId, TraceId,
};

#[path = "tests/compact_manifest.rs"]
mod compact_manifest_tests;
#[path = "tests/legacy_catalog.rs"]
mod legacy_catalog;
mod range_cache;
mod repack_maintenance;
mod signal_selection;

static TEST_SEQUENCE: AtomicU64 = AtomicU64::new(0);

struct TestDirectory {
    path: PathBuf,
}

impl TestDirectory {
    fn new(name: &str) -> Self {
        let sequence = TEST_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "shard-telemetry-{name}-{}-{sequence}",
            std::process::id()
        ));
        fs::create_dir_all(&path).expect("test directory is created");
        Self { path }
    }
}

impl Drop for TestDirectory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn partition() -> TopicPartition {
    TopicPartition::new(TopicId::new(91), LogicalPartitionId::new(3))
}

fn tier_config(groups_per_page: usize) -> ObjectTierConfig {
    ObjectTierConfig {
        groups_per_page,
        ..ObjectTierConfig::default()
    }
}

fn write_test_file(path: &Path, bytes: &[u8]) {
    fs::write(path, bytes).expect("test artifact is written");
}

#[test]
fn catalog_correlation_summary_keeps_primary_and_linked_trace_matches() {
    let primary = TraceId::from_bytes([1; 16]).expect("primary trace ID is valid");
    let linked = TraceId::from_bytes([2; 16]).expect("linked trace ID is valid");
    let absent = TraceId::from_bytes([3; 16]).expect("absent trace ID is valid");
    let primary_value = u128::from_be_bytes(*primary.as_bytes());
    let linked_query = CorrelationQuery::new("tenant-a").with_trace_id(linked);
    let linked_filter = CorrelationBlockFilter::from_query(&linked_query);

    assert!(catalog_correlation_may_match(
        Some(&CorrelationBlockFilter::default()),
        Some(primary_value),
        Some(primary_value),
        &CorrelationQuery::new("tenant-a").with_trace_id(primary),
        TelemetrySignal::Traces,
    ));
    assert!(catalog_correlation_may_match(
        Some(&linked_filter),
        Some(primary_value),
        Some(primary_value),
        &linked_query,
        TelemetrySignal::Traces,
    ));
    assert!(!catalog_correlation_may_match(
        Some(&linked_filter),
        Some(primary_value),
        Some(primary_value),
        &CorrelationQuery::new("tenant-a").with_trace_id(absent),
        TelemetrySignal::Traces,
    ));
    assert!(catalog_correlation_may_match(
        Some(&linked_filter),
        Some(99),
        Some(99),
        &linked_query,
        TelemetrySignal::Metrics,
    ));
}

fn group_source(
    directory: &Path,
    sequence: u64,
    first_offset: u64,
    timestamp: u64,
) -> TierGroupSource {
    let payload = vec![u8::try_from(sequence).unwrap_or(u8::MAX); 32];
    let payload_path = directory.join(format!("group-{sequence}.payload"));
    let index_path = directory.join(format!("group-{sequence}.query-index"));
    write_test_file(&payload_path, &payload);
    write_test_file(&index_path, format!("query-index-{sequence}").as_bytes());
    TierGroupSource {
        group_sequence: sequence,
        checkpoint: TierCheckpoint {
            next_placement_sequence: sequence + 1,
            next_offset: first_offset + 10,
        },
        blocks: vec![TierBlockEntry {
            block_id: sequence,
            source_compression_cohort: 7,
            placement_id: 11,
            dictionary_id: None,
            compression_codec: "zstd".into(),
            compression_level: 1,
            first_offset,
            last_offset: first_offset + 9,
            record_count: 10,
            source_bytes: 320,
            structural_bytes: 128,
            stored_bytes: 32,
            min_timestamp_unix_nanos: timestamp,
            max_timestamp_unix_nanos: timestamp + 99,
            compression_temperature: 17,
            compression_shape_hash: 19,
            compression_temperature_variance_q8: 2,
            max_compression_temperature_deviation: 1,
            payload_offset: 0,
            payload_bytes: 32,
            payload_checksum: checksum_bytes(&payload),
            min_signal_identity: None,
            max_signal_identity: None,
            correlation_filter: None,
        }],
        artifacts: vec![
            TierArtifactSource {
                kind: TierArtifactKind::PayloadPack,
                name: "blocks.pack".into(),
                path: payload_path,
            },
            TierArtifactSource {
                kind: TierArtifactKind::QueryIndex,
                name: "query.slogqix".into(),
                path: index_path,
            },
        ],
    }
}

#[test]
fn local_object_store_is_immutable_conditional_and_key_safe() {
    let directory = TestDirectory::new("local-object-store");
    let store = LocalObjectStore::open(&directory.path).expect("store opens");
    let first = store
        .put_bytes_if_absent("objects/one", b"first")
        .expect("immutable object is created");
    assert_eq!(
        store
            .put_bytes_if_absent("objects/one", b"first")
            .expect("identical retry succeeds"),
        first
    );
    assert!(matches!(
        store.put_bytes_if_absent("objects/one", b"different"),
        Err(TelemetryError::ObjectStore(_))
    ));
    assert!(matches!(
        store.put_bytes_if_absent("../escape", b"bad"),
        Err(TelemetryError::ObjectStore(_))
    ));

    let current = store
        .compare_and_swap("catalog/CURRENT", None, b"one")
        .expect("missing pointer is created");
    assert!(matches!(
        store.compare_and_swap("catalog/CURRENT", None, b"two"),
        Err(TelemetryError::StaleCatalog { .. })
    ));
    let next = store
        .compare_and_swap("catalog/CURRENT", Some(&current.version_token), b"two")
        .expect("matching pointer is replaced");
    assert_ne!(current.version_token, next.version_token);
    assert_eq!(current.content_digest, checksum_bytes(b"one"));
    assert_eq!(next.content_digest, checksum_bytes(b"two"));
}

#[test]
fn bounded_catalog_rolls_by_encoded_page_size_and_reopens_all_groups() {
    let directory = TestDirectory::new("catalog-page-bytes");
    let artifacts = directory.path.join("artifacts");
    fs::create_dir_all(&artifacts).expect("artifact directory");
    let store = LocalObjectStore::open(directory.path.join("objects")).expect("object store opens");
    let config = tier_config(1_024);
    let shard = ShardId::new(4);
    let partitions = [partition()];
    let mut legacy = TelemetryObjectTier::open(store.clone(), shard, partition(), config)
        .expect("unbounded writer opens");
    for sequence in 0..5 {
        legacy
            .publish_group(group_source(
                &artifacts,
                sequence,
                10 * sequence,
                1_000 * (sequence + 1),
            ))
            .expect("unbounded writer appends to its page");
    }
    assert_eq!(legacy.root().pages.len(), 1);
    let first_page = legacy.root().pages[0].clone();
    assert_eq!(first_page.group_count, 5);
    drop(legacy);

    let page_limit = first_page.page_bytes + 1;
    let mut work = crate::NativeQueryWorkLimits::for_ram_budget(1024 * 1024, 1);
    work.max_control_object_bytes = usize::try_from(page_limit).expect("test page fits usize");
    let startup = CatalogStartup::new(SharedTelemetryObjectStore::from(store), 1)
        .expect("catalog startup")
        .with_query_work_limits(Some(work));
    let open = || {
        startup
            .open(shard, &partitions, config)
            .expect("validate tier configuration")
            .next()
            .expect("one partition")
            .expect("partition opens")
            .1
    };
    let mut tier = open();
    let source = group_source(&artifacts, 5, 50, 6_000);
    let manifest = tier
        .publish_group(source.clone())
        .expect("byte limit rolls the page");
    assert_eq!(tier.root().pages.len(), 2);
    assert_eq!(tier.root().pages[0], first_page);
    assert_eq!(tier.root().pages[1].group_count, 1);
    assert_eq!(
        tier.publish_group(source).expect("retry stays idempotent"),
        manifest
    );
    tier.publish_group(group_source(&artifacts, 6, 60, 7_000))
        .expect("next group fits the rolled page");
    assert_eq!(tier.root().pages.len(), 2);
    assert_eq!(tier.root().pages[1].group_count, 2);
    drop(tier);

    let tier = open();
    assert!(
        tier.root()
            .pages
            .iter()
            .all(|page| page.page_bytes <= page_limit)
    );
    let cache = SsdObjectCache::open(directory.path.join("cache"), SsdCacheConfig::default())
        .expect("control cache opens");
    let mut sequences = Vec::new();
    tier.for_each_query_group_block_cached(
        TierQueryRange::default(),
        &cache,
        None,
        Some(work),
        |entry, _, _| {
            sequences.push(entry.group_sequence);
            Ok(())
        },
    )
    .expect("budgeted reader loads all published groups after reopen");
    assert_eq!(sequences, (0..7).collect::<Vec<_>>());
}

#[test]
fn publication_pages_prune_restart_and_reject_stale_writers() {
    let directory = TestDirectory::new("tier-publication");
    let artifact_directory = directory.path.join("sources");
    fs::create_dir_all(&artifact_directory).expect("artifact directory is created");
    let store = LocalObjectStore::open(directory.path.join("objects")).expect("object store opens");
    let mut tier =
        TelemetryObjectTier::open(store.clone(), ShardId::new(4), partition(), tier_config(2))
            .expect("empty tier opens");
    let source0 = group_source(&artifact_directory, 0, 0, 1_000);
    let manifest0 = tier
        .publish_group(source0.clone())
        .expect("first group publishes");
    assert_eq!(tier.root().generation, 1);
    assert_eq!(tier.root().pages.len(), 1);
    assert_eq!(
        tier.publish_group(source0)
            .expect("identical last-group retry succeeds"),
        manifest0
    );
    assert_eq!(tier.root().generation, 1);

    tier.publish_group(group_source(&artifact_directory, 1, 10, 2_000))
        .expect("second group publishes");
    assert_eq!(tier.root().pages.len(), 1);
    tier.publish_group(group_source(&artifact_directory, 2, 20, 3_000))
        .expect("page rollover publishes");
    assert_eq!(tier.root().pages.len(), 2);
    assert_eq!(tier.root().generation, 3);

    let candidates = tier
        .candidate_groups(TierQueryRange {
            first_offset: Some(25),
            last_offset: Some(25),
            ..TierQueryRange::default()
        })
        .expect("offset pruning succeeds");
    assert_eq!(
        candidates
            .iter()
            .map(|entry| entry.group_sequence)
            .collect::<Vec<_>>(),
        vec![2]
    );
    assert!(
        !serde_json::to_string(&candidates[0])
            .expect("log catalog entry serializes")
            .contains("correlation_filter")
    );
    let loaded = tier
        .load_group(&candidates[0])
        .expect("candidate group loads");
    assert_eq!(loaded.group_sequence, 2);
    assert_eq!(
        tier.read_artifact(
            loaded
                .artifact(TierArtifactKind::QueryIndex)
                .expect("query index exists"),
            1024,
        )
        .expect("query index verifies"),
        b"query-index-2"
    );

    let reopened =
        TelemetryObjectTier::open(store.clone(), ShardId::new(4), partition(), tier_config(2))
            .expect("published tier recovers");
    assert_eq!(reopened.root(), tier.root());

    let mut first_writer =
        TelemetryObjectTier::open(store.clone(), ShardId::new(4), partition(), tier_config(2))
            .expect("first writer opens");
    let mut stale_writer =
        TelemetryObjectTier::open(store, ShardId::new(4), partition(), tier_config(2))
            .expect("stale writer opens");
    first_writer
        .publish_group(group_source(&artifact_directory, 3, 30, 4_000))
        .expect("first writer advances catalog");
    assert!(matches!(
        stale_writer.publish_group(group_source(&artifact_directory, 4, 40, 5_000)),
        Err(TelemetryError::StaleCatalog { .. })
    ));
}

#[test]
fn retired_generation_waits_for_its_last_rust_lease() {
    let directory = TestDirectory::new("tier-ownership-lease");
    let artifacts = directory.path.join("sources");
    fs::create_dir_all(&artifacts).expect("artifact directory is created");
    let store = LocalObjectStore::open(directory.path.join("objects")).expect("object store opens");
    let config = ObjectTierConfig {
        retirement_grace: std::time::Duration::ZERO,
        ..tier_config(2)
    };
    let mut tier = TelemetryObjectTier::open(store.clone(), ShardId::new(4), partition(), config)
        .expect("tier opens");
    tier.publish_group(group_source(&artifacts, 0, 0, 1_000))
        .expect("first group publishes");
    let lease = tier.catalog_lease();
    let retired_page = lease.root().pages[0].page_key.clone();
    let current = store
        .get(&format!("{}/CURRENT", tier.namespace), POINTER_READ_LIMIT)
        .expect("CURRENT reads");
    let retired_root = decode_json::<CatalogPointer>(&current, "CURRENT")
        .expect("CURRENT decodes")
        .root_key;

    tier.publish_group(group_source(&artifacts, 1, 10, 2_000))
        .expect("second group publishes");
    assert_eq!(tier.pending_retired_objects(), 2);
    assert!(store.head(&retired_root).expect("root head").is_some());
    assert!(store.head(&retired_page).expect("page head").is_some());

    drop(lease);
    tier.reclaim_retired_objects()
        .expect("lease release reclaims");
    assert_eq!(tier.pending_retired_objects(), 0);
    assert!(store.head(&retired_root).expect("root head").is_none());
    assert!(store.head(&retired_page).expect("page head").is_none());
}

#[derive(Debug, Clone)]
struct FaultingStore {
    inner: LocalObjectStore,
    faults: Arc<StoreFaults>,
}

#[derive(Debug, Default)]
struct StoreFaults {
    fail_delete: AtomicBool,
    fail_page_put: AtomicBool,
    reject_journal: AtomicBool,
    advance_on_pending_get: AtomicU64,
    reject_current_compare: AtomicBool,
    lose_current_ack: AtomicBool,
    fail_current_get_after_compare: AtomicBool,
    fail_current_get: AtomicBool,
    fail_pending_head: AtomicBool,
}

impl FaultingStore {
    fn open(path: &Path) -> Self {
        Self {
            inner: LocalObjectStore::open(path).expect("object store opens"),
            faults: Arc::new(StoreFaults::default()),
        }
    }
}

impl TelemetryObjectStore for FaultingStore {
    fn put_bytes_if_absent(&self, key: &str, bytes: &[u8]) -> TelemetryResult<ObjectMetadata> {
        if key.ends_with("/UNSETTLED") && self.faults.reject_journal.swap(false, Ordering::Relaxed)
        {
            return Err(TelemetryError::RecordTooLarge);
        }
        if key.contains("/pages/") && self.faults.fail_page_put.swap(false, Ordering::Relaxed) {
            return Err(TelemetryError::ObjectStoreUnavailable(
                "injected page put failure".into(),
            ));
        }
        self.inner.put_bytes_if_absent(key, bytes)
    }

    fn put_file_if_absent(&self, key: &str, source: &Path) -> TelemetryResult<ObjectMetadata> {
        self.inner.put_file_if_absent(key, source)
    }

    fn get(&self, key: &str, max_bytes: u64) -> TelemetryResult<Vec<u8>> {
        if key.ends_with("/PENDING") {
            let next = self
                .faults
                .advance_on_pending_get
                .swap(0, Ordering::Relaxed);
            if next != 0 {
                CATALOG_TEST_TIME.set(Some(next));
            }
        }
        if key.ends_with("/CURRENT") && self.faults.fail_current_get.load(Ordering::Relaxed) {
            return Err(TelemetryError::ObjectStoreUnavailable(
                "injected CURRENT readback failure".into(),
            ));
        }
        self.inner.get(key, max_bytes)
    }

    fn get_range(&self, key: &str, range: Range<u64>) -> TelemetryResult<Vec<u8>> {
        self.inner.get_range(key, range)
    }

    fn head(&self, key: &str) -> TelemetryResult<Option<ObjectMetadata>> {
        if key.ends_with("/PENDING") && self.faults.fail_pending_head.swap(false, Ordering::Relaxed)
        {
            return Err(TelemetryError::ObjectStoreUnavailable(
                "injected pending lookup failure".into(),
            ));
        }
        self.inner.head(key)
    }

    fn delete(&self, key: &str) -> TelemetryResult<()> {
        if !key.ends_with("/PENDING") && self.faults.fail_delete.swap(false, Ordering::Relaxed) {
            return Err(TelemetryError::ObjectStore(
                "injected exact-key delete failure".into(),
            ));
        }
        self.inner.delete(key)
    }

    fn compare_and_swap(
        &self,
        key: &str,
        expected_version: Option<&str>,
        bytes: &[u8],
    ) -> TelemetryResult<ObjectMetadata> {
        if key.ends_with("/CURRENT")
            && memchr::memmem::find(bytes, br#""staged":"#).is_none()
            && self
                .faults
                .reject_current_compare
                .swap(false, Ordering::Relaxed)
        {
            return self
                .inner
                .compare_and_swap(key, Some("obsolete version"), bytes);
        }
        let metadata = self.inner.compare_and_swap(key, expected_version, bytes)?;
        if key.ends_with("/CURRENT") && self.faults.lose_current_ack.swap(false, Ordering::Relaxed)
        {
            if self
                .faults
                .fail_current_get_after_compare
                .swap(false, Ordering::Relaxed)
            {
                self.faults.fail_current_get.store(true, Ordering::Relaxed);
            }
            return Err(TelemetryError::ObjectStoreUnavailable(
                "injected lost CURRENT acknowledgement".into(),
            ));
        }
        Ok(metadata)
    }
}

#[test]
fn publication_keeps_reader_identity_while_clearing_previous_retirements() {
    let directory = TestDirectory::new("shared-reader-retirement");
    let paths = directory.path.join("sources");
    fs::create_dir_all(&paths).expect("sources");
    let store = LocalObjectStore::open(directory.path.join("objects")).expect("objects");
    let config = ObjectTierConfig {
        retirement_grace: std::time::Duration::ZERO,
        max_retired_objects: 2,
        ..tier_config(8)
    };
    let mut owner = TelemetryObjectTier::open(store.clone(), ShardId::new(4), partition(), config)
        .expect("open");
    owner
        .publish_group(group_source(&paths, 0, 0, 1_000))
        .expect("seed");
    let mut writer = owner.take_writer();
    writer
        .publish_sealed_group(group_source(&paths, 1, 10, 2_000), None)
        .expect("second");
    assert_eq!(writer.pending_retired_objects(), 2);
    owner = writer;
    let page = owner.root().pages[0].page_key.clone();
    let mut writer = owner.take_writer();
    writer
        .publish_sealed_group(group_source(&paths, 2, 20, 3_000), None)
        .expect("third with retirement bound");
    assert_eq!(
        owner
            .candidate_groups(TierQueryRange::default())
            .expect("reader still sees its page")
            .len(),
        2
    );
    assert!(store.head(&page).expect("leased").is_some());
    drop(owner);
    writer
        .reclaim_retired_objects()
        .expect("reclaim after release");
    assert!(store.head(&page).expect("retired").is_none());
}

#[test]
fn publication_cleanup_failure_does_not_retry_a_committed_prefix() {
    let directory = TestDirectory::new("sealed-cleanup");
    let paths = directory.path.join("sources");
    fs::create_dir_all(&paths).expect("sources");
    let store = FaultingStore::open(&directory.path.join("objects"));
    let config = ObjectTierConfig {
        retirement_grace: std::time::Duration::ZERO,
        ..tier_config(4)
    };
    let mut tier = TelemetryObjectTier::open(store.clone(), ShardId::new(4), partition(), config)
        .expect("open");
    tier.publish_sealed_group(group_source(&paths, 0, 0, 1_000), None)
        .expect("seed");
    store.faults.fail_delete.store(true, Ordering::Relaxed);
    tier.publish_sealed_group(group_source(&paths, 1, 10, 2_000), None)
        .expect("CURRENT committed");
    assert_eq!(tier.pending_retired_objects(), 1);
    tier.reclaim_retired_objects().expect("retry only cleanup");
    assert_eq!(tier.pending_retired_objects(), 0);
    assert_eq!(
        tier.candidate_groups(TierQueryRange::default())
            .expect("exact")
            .len(),
        2
    );
    assert_eq!(tier.root().generation, 2);
}

fn discover_catalog(
    store: SharedTelemetryObjectStore,
) -> TelemetryResult<TelemetryObjectTier<SharedTelemetryObjectStore>> {
    let startup = CatalogStartup::new(store, 1)?.with_recovery_limit(1 << 20, 1)?;
    let partitions = [partition()];
    let (_, tier) = startup
        .open(ShardId::new(4), &partitions, tier_config(2))?
        .next()
        .expect("one partition")?;
    Ok(tier)
}

#[test]
fn catalog_discovery_leaves_expired_keys_for_the_writer() {
    let directory = TestDirectory::new("tier-discovery-retirement");
    let artifacts = directory.path.join("sources");
    fs::create_dir_all(&artifacts).expect("artifact directory");
    let backend = FaultingStore::open(&directory.path.join("objects"));
    let store = SharedTelemetryObjectStore::new(Arc::new(backend.clone()));
    let shard = ShardId::new(4);
    let config = ObjectTierConfig {
        retirement_grace: std::time::Duration::ZERO,
        ..tier_config(2)
    };
    let mut writer =
        TelemetryObjectTier::open(store.clone(), shard, partition(), config).expect("writer opens");
    writer
        .publish_group(group_source(&artifacts, 0, 0, 1_000))
        .expect("first group");
    // A committed root retains the exact keys even if cleanup has already succeeded.
    writer
        .publish_group(group_source(&artifacts, 1, 10, 2_000))
        .expect("second group");
    drop(writer);

    for _ in 0..2 {
        let before = store.stats();
        let reader = discover_catalog(store.clone()).expect("discover");
        let after = store.stats();
        assert_eq!(after.head_requests - before.head_requests, 2);
        assert_eq!(after.get_requests - before.get_requests, 2);
        assert_eq!(after.delete_requests, before.delete_requests);
        assert_eq!(after.compare_and_swaps, before.compare_and_swaps);
        assert_eq!(after.put_requests, before.put_requests);
        assert_eq!(
            reader
                .candidate_groups(TierQueryRange::default())
                .expect("groups")
                .len(),
            2
        );
    }
    let mut owner = discover_catalog(store).expect("discover writer");
    backend.faults.fail_delete.store(true, Ordering::Relaxed);
    assert!(owner.reclaim_retired_objects().is_err());
    assert_eq!(owner.pending_retired_objects(), 1);
    owner
        .reclaim_retired_objects()
        .expect("retry remaining key");
    assert_eq!(owner.pending_retired_objects(), 0);
}

#[test]
fn selected_root_replays_exact_retirements_after_delete_failure() {
    let directory = TestDirectory::new("tier-retirement-replay");
    let artifacts = directory.path.join("sources");
    fs::create_dir_all(&artifacts).expect("artifact directory is created");
    let store = FaultingStore::open(&directory.path.join("objects"));
    let config = ObjectTierConfig {
        retirement_grace: std::time::Duration::ZERO,
        ..tier_config(2)
    };
    let mut tier = TelemetryObjectTier::open(store.clone(), ShardId::new(4), partition(), config)
        .expect("tier opens");
    tier.publish_group(group_source(&artifacts, 0, 0, 1_000))
        .expect("first group publishes");
    store.faults.fail_delete.store(true, Ordering::Relaxed);
    assert!(matches!(
        tier.publish_group(group_source(&artifacts, 1, 10, 2_000)),
        Err(TelemetryError::ObjectStore(_))
    ));
    drop(tier);

    let recovered = TelemetryObjectTier::open(store, ShardId::new(4), partition(), config)
        .expect("selected root replays its exact retirement set");
    assert_eq!(recovered.root().generation, 2);
    assert_eq!(recovered.pending_retired_objects(), 0);
}

#[test]
fn publication_and_retention_adopt_current_after_lost_acknowledgement() {
    let directory = TestDirectory::new("tier-current-lost-ack");
    let artifacts = directory.path.join("sources");
    fs::create_dir_all(&artifacts).expect("artifact directory is created");
    let store = FaultingStore::open(&directory.path.join("objects"));
    let shard = ShardId::new(4);
    let config = tier_config(2);
    let mut tier =
        TelemetryObjectTier::open(store.clone(), shard, partition(), config).expect("tier opens");
    tier.publish_group(group_source(&artifacts, 0, 0, 1_000))
        .expect("seed group publishes");

    store.faults.lose_current_ack.store(true, Ordering::Relaxed);
    tier.publish_group(group_source(&artifacts, 1, 10, 2_000))
        .expect("publication adopts the selected candidate");
    assert_eq!(tier.root().generation, 2);
    assert!(
        store
            .head(&tier.pending_key())
            .expect("PENDING head")
            .is_none()
    );

    store.faults.lose_current_ack.store(true, Ordering::Relaxed);
    let report = tier
        .retain_since_timestamp(1_500)
        .expect("retention adopts the selected candidate");
    assert_eq!(report.retired_groups, 1);
    assert_eq!(tier.root().generation, 3);
    assert!(
        store
            .head(&tier.pending_key())
            .expect("PENDING head")
            .is_none()
    );
    drop(tier);

    let recovered = TelemetryObjectTier::open(store, shard, partition(), config)
        .expect("reopen verifies the selected retention root");
    let groups = recovered
        .candidate_groups(TierQueryRange::default())
        .expect("read selected groups");
    assert_eq!(groups.len(), 1);
    let manifest = recovered
        .load_group(&groups[0])
        .expect("load retained manifest");
    assert_eq!(manifest.group_sequence, 1);
    let index = manifest
        .artifact(TierArtifactKind::QueryIndex)
        .expect("retained index");
    assert_eq!(
        recovered
            .read_artifact(index, 1_024)
            .expect("read retained index"),
        b"query-index-1"
    );
}

#[test]
fn unconfirmed_current_preserves_candidate_objects_for_reopen() {
    let directory = TestDirectory::new("tier-current-unconfirmed");
    let artifacts = directory.path.join("sources");
    fs::create_dir_all(&artifacts).expect("artifact directory is created");
    let store = FaultingStore::open(&directory.path.join("objects"));
    let shard = ShardId::new(4);
    let config = tier_config(2);
    let mut tier =
        TelemetryObjectTier::open(store.clone(), shard, partition(), config).expect("tier opens");
    let pending = tier.pending_key();
    store.faults.lose_current_ack.store(true, Ordering::Relaxed);
    store.faults.fail_current_get.store(true, Ordering::Relaxed);
    assert!(matches!(
        tier.publish_group(group_source(&artifacts, 0, 0, 1_000)),
        Err(TelemetryError::ObjectStoreUnavailable(message)) if message == "injected lost CURRENT acknowledgement"
    ));
    assert_eq!(tier.root().generation, 0);
    let transaction: CatalogTransaction = decode_json(
        &store
            .get(&pending, config.max_control_object_bytes)
            .expect("PENDING still exists"),
        "PENDING",
    )
    .expect("decode pending transaction");
    for key in transaction.owned_objects {
        assert!(store.head(&key).expect("candidate object head").is_some());
    }
    drop(tier);

    store
        .faults
        .fail_current_get
        .store(false, Ordering::Relaxed);
    let recovered = TelemetryObjectTier::open(store.clone(), shard, partition(), config)
        .expect("startup recognizes the committed PENDING");
    assert_eq!(recovered.root().generation, 1);
    assert!(store.head(&pending).expect("PENDING head").is_none());
    let groups = recovered
        .candidate_groups(TierQueryRange::default())
        .expect("read selected groups");
    assert_eq!(groups.len(), 1);
    assert_eq!(
        recovered
            .load_group(&groups[0])
            .expect("read selected manifest")
            .group_sequence,
        0
    );
}

#[test]
fn sealed_publication_reconciles_before_any_new_pending_lookup() {
    let directory = TestDirectory::new("sealed-publication-confirmed");
    let paths = directory.path.join("sources");
    fs::create_dir_all(&paths).expect("artifacts");
    let store = FaultingStore::open(&directory.path.join("objects"));
    let mut tier =
        TelemetryObjectTier::open(store.clone(), ShardId::new(4), partition(), tier_config(2))
            .expect("tier");
    let first = group_source(&paths, 0, 0, 1_000);
    store.faults.lose_current_ack.store(true, Ordering::Relaxed);
    store
        .faults
        .fail_current_get_after_compare
        .store(true, Ordering::Relaxed);
    assert!(tier.publish_sealed_group(first.clone(), None).is_err());
    assert_eq!(tier.root().generation, 0);
    store
        .faults
        .fail_current_get
        .store(false, Ordering::Relaxed);
    store
        .faults
        .fail_pending_head
        .store(true, Ordering::Relaxed);
    assert!(tier.retain_since_timestamp(0).is_err());
    assert_eq!(tier.root().generation, 0);
    assert!(
        tier.publish_sealed_group(first, None)
            .expect("confirm exact first")
            .is_none()
    );
    assert_eq!(tier.root().generation, 1);
    assert!(store.faults.fail_pending_head.load(Ordering::Relaxed));
    let next = group_source(&paths, 1, 10, 2_000);
    assert!(tier.publish_sealed_group(next.clone(), None).is_err());
    assert_eq!(tier.root().generation, 1);
    tier.publish_sealed_group(next, None).expect("second");
    assert_eq!(tier.root().generation, 2);
}

#[test]
fn expired_object_compare_keeps_its_selected_objects() {
    let directory = TestDirectory::new("object-expired-compare");
    let store = FaultingStore::open(&directory.path.join("objects"));
    let config = ObjectTierConfig {
        transaction_lease: std::time::Duration::from_nanos(1),
        ..tier_config(2)
    };
    let mut tier = TelemetryObjectTier::open(store.clone(), ShardId::new(4), partition(), config)
        .expect("tier");
    tier.object_writer = Some(Box::new(object_writer::Cursor::initial("1".repeat(32), 1)));
    tier.fence_object_writer(1).expect("empty fence");
    let first = group_source(&directory.path, 0, 0, 1_000);
    let checkpoint = first.checkpoint;
    store
        .faults
        .reject_current_compare
        .store(true, Ordering::Relaxed);
    assert!(
        tier.select_object_group(first.into(), None, checkpoint, std::iter::empty())
            .is_err()
    );
    let candidate = tier.deferred_selection.clone().expect("unresolved CURRENT");
    let token = tier.current_version.clone();
    let result = tier.resolve_owned_selection(0, checkpoint);
    // Deliver the original request after the lease has expired. An unchanged
    // base is still eligible, so deleting even one staged key would corrupt it.
    store
        .compare_and_swap(
            &format!("{}/CURRENT", tier.namespace),
            token.as_deref(),
            &candidate.encode().expect("selection"),
        )
        .expect("late compare");
    assert!(
        store
            .head(&candidate.pointer.root_key)
            .expect("root probe")
            .is_some(),
        "selected root was deleted during expiry"
    );
    assert!(result.is_err(), "expiry is not a definitive rejection");
    assert!(
        tier.resolve_owned_selection(0, checkpoint)
            .expect("late selection")
    );
    let group = tier
        .candidate_groups(TierQueryRange::default())
        .expect("selected page");
    let manifest = tier.load_group(&group[0]).expect("selected group");
    for artifact in manifest.artifacts {
        assert!(
            store
                .head(&artifact.object_key)
                .expect("immutable probe")
                .is_some()
        );
    }
}

#[test]
fn interrupted_object_keys_consume_bounded_retirement_capacity() {
    let directory = TestDirectory::new("object-retirement-capacity");
    let store = FaultingStore::open(&directory.path.join("objects"));
    let config = ObjectTierConfig {
        max_retired_objects: 10,
        ..tier_config(2)
    };
    let mut tier = TelemetryObjectTier::open(store.clone(), ShardId::new(4), partition(), config)
        .expect("tier");
    tier.object_writer = Some(Box::new(object_writer::Cursor::initial("1".repeat(32), 1)));
    tier.fence_object_writer(1).expect("empty fence");
    let publish = |tier: &mut TelemetryObjectTier<FaultingStore>, sequence| {
        let source = group_source(
            &directory.path,
            sequence,
            sequence * 10,
            1_000 + sequence * 100,
        );
        let checkpoint = source.checkpoint;
        tier.select_object_group(source.into(), None, checkpoint, std::iter::empty())
    };
    store.faults.fail_page_put.store(true, Ordering::Relaxed);
    publish(&mut tier, 0).expect_err("interrupted upload");
    publish(&mut tier, 0).expect("replace unselected group");
    assert_eq!(tier.pending_retired_objects(), 5);
    let selected = tier.checked_current_metadata().expect("selected pointer");
    let before = tier.durable_checkpoint();
    publish(&mut tier, 1).expect_err("not enough room to retain five more objects");
    assert_eq!(tier.checked_current_metadata().expect("no claim"), selected);
    assert_eq!(tier.durable_checkpoint(), before);
    assert_eq!(before.expect("selected").next_offset, 10);
    // Three PUTs landed before the failure. A later owner can positively
    // account for those keys, but cannot discard the missing page and root.
    tier.fence_object_writer(2).expect("take over");
    tier.reclaim_retired_objects().expect("known keys");
    assert_eq!(tier.pending_retired_objects(), 2);
    publish(&mut tier, 1).expect("resume at exact boundary");
    assert_eq!(tier.durable_checkpoint().expect("next").next_offset, 20);
    assert_eq!(tier.pending_retired_objects(), 4);
}

#[test]
fn sealed_publication_replaces_expired_unselected_transaction() {
    for cleaned in [false, true] {
        let directory = TestDirectory::new("sealed-publication-expired");
        let paths = directory.path.join("sources");
        fs::create_dir_all(&paths).expect("artifacts");
        let store = FaultingStore::open(&directory.path.join("objects"));
        let config = ObjectTierConfig {
            transaction_lease: std::time::Duration::from_nanos(1),
            ..tier_config(2)
        };
        let mut tier =
            TelemetryObjectTier::open(store.clone(), ShardId::new(4), partition(), config)
                .expect("tier");
        let first = group_source(&paths, 0, 0, 1_000);
        store
            .faults
            .reject_current_compare
            .store(true, Ordering::Relaxed);
        assert!(tier.publish_sealed_group(first.clone(), None).is_err());
        let abandoned = tier
            .deferred_selection
            .as_ref()
            .expect("candidate")
            .pointer
            .root_key
            .clone();
        if cleaned {
            let _ = TelemetryObjectTier::open(store.clone(), ShardId::new(4), partition(), config)
                .expect("recover expired");
        }
        assert!(
            tier.publish_sealed_group(first, None)
                .expect("restage")
                .is_some()
        );
        assert_eq!(tier.root().generation, 1);
        assert!(store.head(&abandoned).expect("unchosen root").is_none());
        assert!(tier.sealed_retry.is_none());
    }
}

#[test]
fn sealed_publication_retries_only_the_original_unselected_candidate() {
    let directory = TestDirectory::new("sealed-publication-before-selection");
    let paths = directory.path.join("sources");
    fs::create_dir_all(&paths).expect("artifacts");
    let store = FaultingStore::open(&directory.path.join("objects"));
    let mut tier = TelemetryObjectTier::open(
        store.clone(),
        ShardId::new(4),
        partition(),
        ObjectTierConfig {
            transaction_lease: std::time::Duration::from_secs(120),
            ..tier_config(2)
        },
    )
    .expect("tier");
    let first = group_source(&paths, 0, 0, 1_000);
    store
        .faults
        .reject_current_compare
        .store(true, Ordering::Relaxed);
    assert!(tier.publish_sealed_group(first.clone(), None).is_err());
    let mut expanded = first.clone();
    expanded.checkpoint.next_offset += 1;
    assert!(tier.publish_sealed_group(expanded, None).is_err());
    assert_eq!(tier.root().generation, 0);
    assert!(
        tier.publish_sealed_group(first, None)
            .expect("retry same transaction")
            .is_none()
    );
    assert_eq!(tier.root().generation, 1);
}

#[test]
fn unconfirmed_current_can_resume_in_place_with_existing_read_leases() {
    let directory = TestDirectory::new("tier-current-resume");
    let artifacts = directory.path.join("sources");
    fs::create_dir_all(&artifacts).expect("artifact directory is created");
    let store = FaultingStore::open(&directory.path.join("objects"));
    let shard = ShardId::new(4);
    let config = ObjectTierConfig {
        retirement_grace: std::time::Duration::ZERO,
        ..tier_config(2)
    };
    let mut tier =
        TelemetryObjectTier::open(store.clone(), shard, partition(), config).expect("tier opens");
    tier.publish_group(group_source(&artifacts, 0, 0, 1_000))
        .expect("seed group publishes");
    let old_root = tier.current_root_key.clone().expect("seed root key");
    let old_page = tier.root().pages[0].page_key.clone();
    let old_lease = tier.catalog_lease();
    let second = group_source(&artifacts, 1, 10, 2_000);

    store.faults.lose_current_ack.store(true, Ordering::Relaxed);
    store.faults.fail_current_get.store(true, Ordering::Relaxed);
    assert!(matches!(
        tier.publish_group(second.clone()),
        Err(TelemetryError::ObjectStoreUnavailable(_))
    ));
    assert_eq!(tier.root().generation, 1);

    store
        .faults
        .fail_current_get
        .store(false, Ordering::Relaxed);
    assert_eq!(
        tier.publish_group(second)
            .expect("same writer retries the selected group")
            .group_sequence,
        1
    );
    assert_eq!(tier.root().generation, 2);
    assert_eq!(old_lease.root().generation, 1);
    tier.reclaim_retired_objects()
        .expect("local lease keeps old objects");
    assert!(store.head(&old_root).expect("old root head").is_some());
    assert!(store.head(&old_page).expect("old page head").is_some());

    drop(old_lease);
    tier.reclaim_retired_objects()
        .expect("retired objects release with lease");
    assert!(store.head(&old_root).expect("old root head").is_none());
    assert!(store.head(&old_page).expect("old page head").is_none());
    assert!(
        store
            .head(&tier.pending_key())
            .expect("prior PENDING head")
            .is_some()
    );
    tier.publish_group(group_source(&artifacts, 2, 20, 3_000))
        .expect("same writer publishes the next group");
    assert_eq!(tier.root().generation, 3);
    assert!(
        store
            .head(&tier.pending_key())
            .expect("new PENDING head")
            .is_none()
    );
    let groups = tier
        .candidate_groups(TierQueryRange::default())
        .expect("read every selected group");
    assert_eq!(
        groups
            .iter()
            .map(|group| group.group_sequence)
            .collect::<Vec<_>>(),
        [0, 1, 2]
    );
}

#[test]
fn unconfirmed_writer_does_not_adopt_another_writers_selected_root() {
    let directory = TestDirectory::new("tier-current-foreign-selection");
    let artifacts = directory.path.join("sources");
    fs::create_dir_all(&artifacts).expect("artifact directory is created");
    let store = FaultingStore::open(&directory.path.join("objects"));
    let shard = ShardId::new(4);
    let config = tier_config(2);
    let mut first = TelemetryObjectTier::open(store.clone(), shard, partition(), config)
        .expect("first writer opens");
    let source = group_source(&artifacts, 0, 0, 1_000);
    store.faults.lose_current_ack.store(true, Ordering::Relaxed);
    store.faults.fail_current_get.store(true, Ordering::Relaxed);
    assert!(matches!(
        first.publish_group(source.clone()),
        Err(TelemetryError::ObjectStoreUnavailable(_))
    ));
    store
        .faults
        .fail_current_get
        .store(false, Ordering::Relaxed);

    let mut second = TelemetryObjectTier::open(store, shard, partition(), config)
        .expect("replacement opens the selected root");
    second
        .publish_group(group_source(&artifacts, 1, 10, 2_000))
        .expect("replacement advances CURRENT");
    assert!(matches!(
        first.publish_group(source),
        Err(TelemetryError::StaleCatalog { .. })
    ));
    assert_eq!(first.root().generation, 0);
    assert_eq!(second.root().generation, 2);
}

#[test]
fn pre_current_stage_failure_cleans_up_but_failed_current_compare_keeps_pending() {
    let directory = TestDirectory::new("tier-current-stage-failure");
    let artifacts = directory.path.join("sources");
    fs::create_dir_all(&artifacts).expect("artifact directory is created");
    let store = FaultingStore::open(&directory.path.join("objects"));
    let mut tier =
        TelemetryObjectTier::open(store.clone(), ShardId::new(4), partition(), tier_config(2))
            .expect("tier opens");
    let source = group_source(&artifacts, 0, 0, 1_000);
    let pending = tier.pending_key();
    store.faults.fail_page_put.store(true, Ordering::Relaxed);
    assert!(matches!(
        tier.publish_group(source.clone()),
        Err(TelemetryError::ObjectStoreUnavailable(_))
    ));
    assert!(store.head(&pending).expect("PENDING head").is_none());
    assert_eq!(tier.root().generation, 0);

    store
        .faults
        .reject_current_compare
        .store(true, Ordering::Relaxed);
    assert!(matches!(
        tier.publish_group(source),
        Err(TelemetryError::StaleCatalog { .. })
    ));
    assert!(store.head(&pending).expect("PENDING head").is_some());
    assert_eq!(tier.root().generation, 0);
}

#[test]
fn startup_relinquishes_every_uncommitted_transaction_key_without_listing() {
    let directory = TestDirectory::new("tier-pending-abort-replay");
    let store = LocalObjectStore::open(directory.path.join("objects")).expect("object store opens");
    let tier =
        TelemetryObjectTier::open(store.clone(), ShardId::new(4), partition(), tier_config(2))
            .expect("tier opens");
    let transaction_id = "0123456789abcdef0123456789abcdef".to_owned();
    let first = format!(
        "{}/transactions/{transaction_id}/groups/00000000000000000000/payload-test",
        tier.namespace
    );
    let root = format!(
        "{}/transactions/{transaction_id}/roots/root-00000000000000000001-test.json",
        tier.namespace
    );
    let transaction = CatalogTransaction {
        format_version: TIER_FORMAT_VERSION,
        transaction_id,
        target_generation: 1,
        target_root_key: root.clone(),
        reclaim_after_unix_millis: 1,
        owned_objects: vec![first.clone(), root.clone()],
        owned_uploads: false,
        owned_settled: false,
        released: false,
    };
    let pending_key = tier.pending_key();
    store
        .compare_and_swap(
            &pending_key,
            None,
            &encode_json(&transaction, "test PENDING").expect("transaction encodes"),
        )
        .expect("PENDING is selected");
    store
        .put_bytes_if_absent(&first, b"uncommitted payload")
        .expect("first transaction object exists");
    store
        .put_bytes_if_absent(&root, b"uncommitted root")
        .expect("root transaction object exists");
    drop(tier);

    let mut owner = discover_catalog(store.clone().into()).expect("inspect expired transaction");
    for key in [&first, &root, &pending_key] {
        assert!(store.head(key).expect("before attachment").is_some());
    }
    owner.reclaim_retired_objects().expect("writer flush");
    for key in [&first, &root, &pending_key] {
        assert!(store.head(key).expect("after attachment").is_none());
    }
    // Restore the interrupted transaction to exercise direct writer recovery too.
    store
        .compare_and_swap(
            &pending_key,
            None,
            &encode_json(&transaction, "test PENDING").expect("encode"),
        )
        .expect("restore");
    store
        .put_bytes_if_absent(&first, b"uncommitted payload")
        .expect("restore payload");
    store
        .put_bytes_if_absent(&root, b"uncommitted root")
        .expect("restore root");
    TelemetryObjectTier::open(store.clone(), ShardId::new(4), partition(), tier_config(2))
        .expect("startup replays PENDING cleanup");
    assert!(store.head(&first).expect("first head").is_none());
    assert!(store.head(&root).expect("root head").is_none());
    assert!(store.head(&pending_key).expect("PENDING head").is_none());
}

#[test]
fn startup_preserves_every_key_owned_by_an_active_writer_lease() {
    let directory = TestDirectory::new("tier-pending-active-writer");
    let store = LocalObjectStore::open(directory.path.join("objects")).expect("object store opens");
    let tier =
        TelemetryObjectTier::open(store.clone(), ShardId::new(4), partition(), tier_config(2))
            .expect("tier opens");
    let transaction_id = "fedcba9876543210fedcba9876543210".to_owned();
    let payload = format!(
        "{}/transactions/{transaction_id}/groups/00000000000000000000/payload-test",
        tier.namespace
    );
    let root = format!(
        "{}/transactions/{transaction_id}/roots/root-00000000000000000001-test.json",
        tier.namespace
    );
    let transaction = CatalogTransaction {
        format_version: TIER_FORMAT_VERSION,
        transaction_id,
        target_generation: 1,
        target_root_key: root.clone(),
        reclaim_after_unix_millis: u64::MAX,
        owned_objects: vec![payload.clone(), root.clone()],
        owned_uploads: false,
        owned_settled: false,
        released: false,
    };
    let pending_key = tier.pending_key();
    store
        .compare_and_swap(
            &pending_key,
            None,
            &encode_json(&transaction, "test PENDING").expect("transaction encodes"),
        )
        .expect("PENDING is selected");
    store
        .put_bytes_if_absent(&payload, b"active payload")
        .expect("active payload exists");
    store
        .put_bytes_if_absent(&root, b"active root")
        .expect("active root exists");
    drop(tier);

    assert!(matches!(
        discover_catalog(store.clone().into()),
        Err(TelemetryError::ObjectStoreUnavailable(message)) if message.contains("active writer lease")
    ));
    assert!(matches!(
        TelemetryObjectTier::open(
            store.clone(),
            ShardId::new(4),
            partition(),
            tier_config(2)
        ),
        Err(TelemetryError::ObjectStoreUnavailable(message))
            if message.contains("active writer lease")
    ));
    assert!(store.head(&payload).expect("payload head").is_some());
    assert!(store.head(&root).expect("root head").is_some());
    assert!(store.head(&pending_key).expect("PENDING head").is_some());
}

#[test]
fn startup_preserves_a_committed_transaction_when_pending_cleanup_was_interrupted() {
    let directory = TestDirectory::new("tier-pending-commit-replay");
    let artifacts = directory.path.join("sources");
    fs::create_dir_all(&artifacts).expect("artifact directory is created");
    let store = LocalObjectStore::open(directory.path.join("objects")).expect("object store opens");
    let mut tier =
        TelemetryObjectTier::open(store.clone(), ShardId::new(4), partition(), tier_config(2))
            .expect("tier opens");
    tier.publish_group(group_source(&artifacts, 0, 0, 1_000))
        .expect("group publishes");
    let root = tier
        .current_root_key
        .clone()
        .expect("published catalog has a root");
    let transaction_id = root
        .strip_prefix(&format!("{}/transactions/", tier.namespace))
        .and_then(|path| path.split('/').next())
        .expect("root carries transaction identity")
        .to_owned();
    let transaction = CatalogTransaction {
        format_version: TIER_FORMAT_VERSION,
        transaction_id,
        target_generation: tier.root().generation,
        target_root_key: root.clone(),
        reclaim_after_unix_millis: u64::MAX,
        owned_objects: vec![root.clone()],
        owned_uploads: false,
        owned_settled: false,
        released: false,
    };
    let pending_key = tier.pending_key();
    store
        .compare_and_swap(
            &pending_key,
            None,
            &encode_json(&transaction, "test PENDING").expect("transaction encodes"),
        )
        .expect("interrupted committed PENDING is restored");
    drop(tier);

    let reader = discover_catalog(store.clone().into()).expect("inspect committed marker");
    assert_eq!(reader.root().generation, 1);
    assert!(store.head(&pending_key).expect("marker").is_some());
    let recovered =
        TelemetryObjectTier::open(store.clone(), ShardId::new(4), partition(), tier_config(2))
            .expect("committed PENDING is recognized");
    assert_eq!(recovered.root().generation, 1);
    assert!(store.head(&root).expect("root head").is_some());
    assert!(store.head(&pending_key).expect("PENDING head").is_none());
}

#[test]
fn startup_catalog_probes_preserve_transaction_selected_after_probe() {
    let directory = TestDirectory::new("tier-pending-late-selection");
    let artifacts = directory.path.join("sources");
    fs::create_dir_all(&artifacts).expect("artifact directory is created");
    let store = LocalObjectStore::open(directory.path.join("objects")).expect("object store opens");
    let shard = ShardId::new(4);
    let config = tier_config(2);
    let mut writer =
        TelemetryObjectTier::open(store.clone(), shard, partition(), config).expect("writer opens");
    writer
        .publish_group(group_source(&artifacts, 0, 0, 1_000))
        .expect("prepare a valid published root and objects");
    let namespace = &writer.namespace;
    let current_key = format!("{namespace}/CURRENT");
    let current = store
        .get(&current_key, POINTER_READ_LIMIT)
        .expect("CURRENT bytes");
    store
        .delete(&current_key)
        .expect("rewind selection for the test");
    let root = writer.current_root_key.clone().expect("published root");
    let transaction_id = root
        .strip_prefix(&format!("{namespace}/transactions/"))
        .and_then(|path| path.split('/').next())
        .expect("transaction identity")
        .to_owned();
    let transaction = CatalogTransaction {
        format_version: TIER_FORMAT_VERSION,
        transaction_id,
        target_generation: writer.root().generation,
        target_root_key: root.clone(),
        reclaim_after_unix_millis: 1,
        owned_objects: vec![root.clone()],
        owned_uploads: false,
        owned_settled: false,
        released: false,
    };
    let pending_key = writer.pending_key();
    store
        .compare_and_swap(
            &pending_key,
            None,
            &encode_json(&transaction, "test PENDING").expect("encode transaction"),
        )
        .expect("PENDING exists before the startup probes");

    let mut inspected = discover_catalog(store.clone().into()).expect("discover before selection");
    let startup = CatalogStartup::new(store.clone().into(), 2).expect("startup pool");
    let partitions = [
        TopicPartition::new(TopicId::new(91), LogicalPartitionId::new(2)),
        partition(),
    ];
    let mut catalogs = startup
        .open(shard, &partitions, config)
        .expect("start catalog opens");
    let (first, _) = catalogs
        .next()
        .expect("first catalog")
        .expect("open first catalog");
    assert_eq!(first, partitions[0]);
    store
        .compare_and_swap(&current_key, None, &current)
        .expect("commit after prefetched HEAD");
    assert!(matches!(
        catalogs.next(),
        Some(Err(TelemetryError::StaleCatalog { .. }))
    ));
    // A writer attaching after inspection must also recheck CURRENT before
    // deleting anything named by the previously uncommitted marker.
    assert!(matches!(
        inspected.reclaim_retired_objects(),
        Err(TelemetryError::StaleCatalog { .. })
    ));
    assert!(store.head(&root).expect("selected root head").is_some());
    assert!(store.head(&pending_key).expect("pending head").is_some());

    let recovered = TelemetryObjectTier::open(store.clone(), shard, partition(), config)
        .expect("retry recovers the selected transaction");
    assert_eq!(recovered.root().generation, 1);
    assert!(store.head(&root).expect("root is durable").is_some());
    assert!(
        store
            .head(&pending_key)
            .expect("PENDING is cleared")
            .is_none()
    );
}

#[test]
fn populated_catalogs_share_the_startup_recovery_allowance() {
    let directory = TestDirectory::new("tier-startup-recovery-allowance");
    let artifacts = directory.path.join("sources");
    fs::create_dir_all(&artifacts).expect("artifact directory");
    let store = LocalObjectStore::open(directory.path.join("objects")).expect("object store");
    let shard = ShardId::new(0);
    let partitions = [
        TopicPartition::new(TopicId::new(91), LogicalPartitionId::new(2)),
        partition(),
    ];
    let config = tier_config(2);
    let expected = partitions.map(|partition| {
        let mut writer = TelemetryObjectTier::open(store.clone(), shard, partition, config)
            .expect("open an empty catalog");
        let source = group_source(&artifacts, 0, 0, 1_000);
        let payload = source
            .artifacts
            .iter()
            .find(|artifact| artifact.kind == TierArtifactKind::PayloadPack)
            .expect("fixture payload");
        let expected_payload = vec![partition.partition_id.get() as u8; 32];
        write_test_file(&payload.path, &expected_payload);
        writer
            .publish_group(source)
            .expect("publish the root and its group");
        (writer.root().clone(), expected_payload)
    });
    let recover = |partitions_to_open: &[TopicPartition], bytes| {
        let startup = CatalogStartup::new(store.clone().into(), partitions.len())?
            .with_recovery_limit(bytes, partitions.len())?;
        let mut catalogs = Vec::new();
        for partition in partitions_to_open {
            for opened in startup.open(shard, std::slice::from_ref(partition), config)? {
                catalogs.push(opened?);
            }
        }
        Ok::<_, TelemetryError>(catalogs)
    };
    // Find the single-root boundary using the real catalog reader so the proof
    // is independent of compiler-specific Rust layouts and allocator rounding.
    let mut lower = 0;
    let mut upper = 64 * 1024;
    for partition in &partitions {
        assert!(recover(std::slice::from_ref(partition), upper).is_ok());
    }
    while upper - lower > 1 {
        let middle = (upper + lower) / 2;
        if partitions
            .iter()
            .all(|partition| recover(std::slice::from_ref(partition), middle).is_ok())
        {
            upper = middle;
        } else {
            lower = middle;
        }
    }
    for partition in &partitions {
        assert!(recover(std::slice::from_ref(partition), upper).is_ok());
    }
    let error =
        recover(&partitions, upper).expect_err("both populated roots exceed this allowance");
    assert!(
        matches!(error, TelemetryError::InvalidConfiguration(message)
        if message.contains("catalog startup recovery allowance"))
    );

    let catalogs = recover(&partitions, 64 * 1024).expect("both catalogs fit a larger allowance");
    for ((partition, catalog), (root, payload)) in catalogs.into_iter().zip(expected) {
        assert_eq!(catalog.root(), &root);
        assert_eq!(catalog.partition, partition);
        let selected = catalog
            .latest_group()
            .expect("catalog page")
            .expect("published group");
        let manifest = catalog.load_group(&selected).expect("published manifest");
        let artifact = manifest
            .artifact(TierArtifactKind::PayloadPack)
            .expect("published payload");
        assert_eq!(
            catalog
                .read_artifact(artifact, 32)
                .expect("exact payload readback"),
            payload
        );
    }
}

#[test]
fn catalog_publication_preserves_same_cap_restart_across_partitions() {
    let shard = ShardId::new(0);
    let partitions = [
        partition(),
        TopicPartition::new(TopicId::new(91), LogicalPartitionId::new(4)),
    ];
    let config = tier_config(2);
    let open = |store: &LocalObjectStore, bytes| {
        let startup = CatalogStartup::new(store.clone().into(), partitions.len())?
            .with_recovery_limit(bytes, partitions.len())?;
        startup
            .open(shard, &partitions, config)?
            .collect::<Result<Vec<_>, _>>()
    };
    let publish_first = |directory: &Path, bytes| {
        let store = LocalObjectStore::open(directory.join("objects"))?;
        let mut catalogs = open(&store, bytes)?;
        catalogs[0]
            .1
            .publish_group(group_source(directory, 0, 0, 1_000))?;
        Ok::<_, TelemetryError>((store, catalogs))
    };

    // Find the first real publication boundary for this platform. A second
    // catalog has an independently valid group and the same shape.
    let mut lower = 0;
    let mut allowance = 64 * 1024;
    while allowance - lower > 1 {
        let middle = (allowance + lower) / 2;
        let trial = TestDirectory::new("tier-publication-restart-trial");
        if publish_first(&trial.path, middle).is_ok() {
            allowance = middle;
        } else {
            lower = middle;
        }
    }
    let directory = TestDirectory::new("tier-publication-restart");
    let (store, mut catalogs) = publish_first(&directory.path, allowance)
        .expect("first catalog fits the shared restart allowance");
    let later = &mut catalogs[1].1;
    let error = later
        .publish_group(group_source(&directory.path, 0, 0, 1_000))
        .expect_err("same-sized second root would exceed the shared allowance");
    assert!(
        matches!(error, TelemetryError::ObjectStoreUnavailable(message)
        if message.contains("restart allowance"))
    );
    assert!(
        store
            .head(&later.pending_key())
            .expect("read second PENDING")
            .is_none()
    );
    assert!(later.root().latest_checkpoint.is_none());
    drop(catalogs);

    let reopened =
        open(&store, allowance).expect("older selection reopens with the same allowance");
    assert!(reopened[1].1.root().latest_checkpoint.is_none());
    let tier = &reopened[0].1;
    let entry = tier
        .latest_group()
        .expect("selected page")
        .expect("first group");
    let manifest = tier.load_group(&entry).expect("selected group manifest");
    let payload = manifest
        .artifact(TierArtifactKind::PayloadPack)
        .expect("selected artifact");
    assert_eq!(
        tier.read_artifact(payload, 32).expect("exact readback"),
        vec![0; 32]
    );
}

#[test]
fn checkpoint_only_progress_reopens_and_survives_retention_until_next_group() {
    let directory = TestDirectory::new("tier-checkpoint-only");
    let artifacts = directory.path.join("sources");
    fs::create_dir_all(&artifacts).expect("artifact directory is created");
    let store = SharedTelemetryObjectStore::from(
        LocalObjectStore::open(directory.path.join("objects")).expect("object store opens"),
    );
    let shard = ShardId::new(4);
    let config = tier_config(2);
    let checkpoint = TierCheckpoint {
        next_placement_sequence: 3,
        next_offset: 21,
    };
    let mut tier =
        TelemetryObjectTier::open(store.clone(), shard, partition(), config).expect("tier opens");
    assert!(tier.advance_checkpoint_only(checkpoint).is_err());
    assert_eq!(tier.durable_checkpoint(), None);
    tier.publish_group(group_source(&artifacts, 0, 0, 1_000))
        .expect("first group publishes");
    tier.publish_group(group_source(&artifacts, 1, 10, 2_000))
        .expect("second group publishes");
    let old_frontier = tier.durable_checkpoint();
    let old_root = tier.catalog_lease();
    let key = format!("{}/CURRENT", tier.namespace);
    let pointer: CatalogPointer = decode_json(
        &store.get(&key, POINTER_READ_LIMIT).expect("old CURRENT"),
        "CURRENT",
    )
    .expect("legacy pointer");
    let old_stats = store.stats();
    tier.advance_checkpoint_only(checkpoint)
        .expect("advance frontier");
    tier.advance_checkpoint_only(checkpoint)
        .expect("retry is idempotent");
    let stats = store.stats();
    assert_eq!(stats.put_requests, old_stats.put_requests);
    assert_eq!(stats.delete_requests, old_stats.delete_requests);
    assert_eq!(stats.compare_and_swaps, old_stats.compare_and_swaps + 1);
    assert_eq!(tier.root().generation, old_root.root().generation);
    assert_eq!(tier.root().latest_checkpoint, old_frontier);
    assert_eq!(tier.durable_checkpoint(), Some(checkpoint));
    assert!(
        store
            .head(&tier.pending_key())
            .expect("PENDING check")
            .is_none()
    );
    let current = store.get(&key, POINTER_READ_LIMIT).expect("new CURRENT");
    assert_eq!(
        decode_json::<CatalogPointer>(&current, "CURRENT").expect("legacy pointer reads"),
        pointer
    );

    let mut reopened = TelemetryObjectTier::open(store.clone(), shard, partition(), config)
        .expect("checkpoint-only catalog reopens");
    assert_eq!(reopened.durable_checkpoint(), Some(checkpoint));
    assert_eq!(
        reopened
            .retain_since_timestamp(1_500)
            .expect("retention works")
            .retired_groups,
        1
    );
    let mut reopened = TelemetryObjectTier::open(store.clone(), shard, partition(), config)
        .expect("retained catalog reopens");
    assert_eq!(reopened.durable_checkpoint(), Some(checkpoint));
    assert_eq!(reopened.root().latest_checkpoint, old_frontier);

    let incompatible = group_source(&artifacts, 2, 20, 3_000);
    assert!(reopened.publish_group(incompatible).is_err());
    let mut next = group_source(&artifacts, 2, 21, 3_000);
    next.checkpoint.next_placement_sequence = 4;
    let next_checkpoint = next.checkpoint;
    reopened
        .publish_group(next)
        .expect("next immutable group publishes");
    assert_eq!(reopened.durable_checkpoint(), Some(next_checkpoint));
    let new_selection: CatalogSelection = decode_json(
        &store
            .get(&key, POINTER_READ_LIMIT)
            .expect("new group CURRENT"),
        "CURRENT",
    )
    .expect("read new selection");
    assert_eq!(new_selection.checkpoint_override, None);
}

#[test]
fn checkpoint_only_recovers_exact_old_and_new_current_without_pending() {
    let directory = TestDirectory::new("tier-checkpoint-only-retry");
    let artifacts = directory.path.join("sources");
    fs::create_dir_all(&artifacts).expect("artifact directory is created");
    let store = FaultingStore::open(&directory.path.join("objects"));
    let shard = ShardId::new(4);
    let config = tier_config(2);
    let mut tier =
        TelemetryObjectTier::open(store.clone(), shard, partition(), config).expect("tier opens");
    let seed = tier
        .publish_group(group_source(&artifacts, 0, 0, 1_000))
        .expect("root exists")
        .checkpoint;

    let retry = TierCheckpoint {
        next_placement_sequence: 2,
        next_offset: 11,
    };
    store
        .faults
        .reject_current_compare
        .store(true, Ordering::Relaxed);
    assert!(tier.advance_checkpoint_only(retry).is_err());
    assert_eq!(tier.durable_checkpoint(), Some(seed));
    assert!(
        store
            .head(&tier.pending_key())
            .expect("PENDING head")
            .is_none()
    );
    tier.advance_checkpoint_only(retry)
        .expect("old CURRENT allows exact retry");
    assert_eq!(tier.durable_checkpoint(), Some(retry));

    let late = TierCheckpoint {
        next_placement_sequence: 3,
        next_offset: 12,
    };
    store.faults.lose_current_ack.store(true, Ordering::Relaxed);
    store
        .faults
        .fail_current_get_after_compare
        .store(true, Ordering::Relaxed);
    assert!(tier.advance_checkpoint_only(late).is_err());
    assert_eq!(tier.durable_checkpoint(), Some(retry));
    store
        .faults
        .fail_current_get
        .store(false, Ordering::Relaxed);

    let mut successor = TelemetryObjectTier::open(store.clone(), shard, partition(), config)
        .expect("startup sees the late committed frontier");
    assert_eq!(successor.durable_checkpoint(), Some(late));
    tier.advance_checkpoint_only(late)
        .expect("same writer adopts the exact selected bytes");
    assert_eq!(tier.durable_checkpoint(), Some(late));
    assert!(
        store
            .head(&tier.pending_key())
            .expect("PENDING head")
            .is_none()
    );

    let rejected = TierCheckpoint {
        next_placement_sequence: 4,
        next_offset: 13,
    };
    store
        .faults
        .reject_current_compare
        .store(true, Ordering::Relaxed);
    assert!(tier.advance_checkpoint_only(rejected).is_err());
    let foreign = TierCheckpoint {
        next_placement_sequence: 5,
        next_offset: 14,
    };
    successor
        .advance_checkpoint_only(foreign)
        .expect("successor wins CURRENT");
    assert!(matches!(
        tier.advance_checkpoint_only(rejected),
        Err(TelemetryError::StaleCatalog { .. })
    ));
    assert_eq!(tier.durable_checkpoint(), Some(late));
    assert_eq!(successor.durable_checkpoint(), Some(foreign));
}

#[test]
fn retention_relinquishes_only_catalog_owned_exact_keys() {
    let directory = TestDirectory::new("tier-retention-ownership");
    let artifacts = directory.path.join("sources");
    fs::create_dir_all(&artifacts).expect("artifact directory is created");
    let store = LocalObjectStore::open(directory.path.join("objects")).expect("object store opens");
    let config = ObjectTierConfig {
        retirement_grace: std::time::Duration::ZERO,
        ..tier_config(2)
    };
    let mut tier = TelemetryObjectTier::open(store.clone(), ShardId::new(4), partition(), config)
        .expect("tier opens");
    for sequence in 0..4 {
        tier.publish_group(group_source(
            &artifacts,
            sequence,
            sequence * 10,
            (sequence + 1) * 1_000,
        ))
        .expect("group publishes");
    }
    let lease = tier.catalog_lease();
    let removed_manifest = tier
        .candidate_groups(TierQueryRange::default())
        .expect("groups load")[0]
        .manifest_key
        .clone();
    let report = tier
        .retain_since_timestamp(3_500)
        .expect("retention publishes");
    assert_eq!(report.retired_groups, 3);
    assert!(report.retired_objects >= 9);
    assert_eq!(
        tier.pending_retired_objects(),
        report.retired_objects as usize
    );
    assert!(
        store
            .head(&removed_manifest)
            .expect("manifest head")
            .is_some()
    );
    assert_eq!(
        tier.candidate_groups(TierQueryRange::default())
            .expect("retained groups")
            .into_iter()
            .map(|group| group.group_sequence)
            .collect::<Vec<_>>(),
        vec![3]
    );

    drop(lease);
    tier.reclaim_retired_objects().expect("retired keys delete");
    assert!(
        store
            .head(&removed_manifest)
            .expect("manifest head")
            .is_none()
    );
    let recovered = TelemetryObjectTier::open(store, ShardId::new(4), partition(), config)
        .expect("retained catalog reopens");
    assert_eq!(
        recovered.root().latest_checkpoint,
        tier.root().latest_checkpoint
    );
    assert_eq!(recovered.root().next_block_id, tier.root().next_block_id);
}

#[test]
fn payload_budget_retires_oldest_complete_groups_first() {
    let directory = TestDirectory::new("tier-capacity-retention");
    let artifacts = directory.path.join("sources");
    fs::create_dir_all(&artifacts).expect("artifact directory is created");
    let store = LocalObjectStore::open(directory.path.join("objects")).expect("object store opens");
    let config = ObjectTierConfig {
        retirement_grace: std::time::Duration::ZERO,
        ..tier_config(8)
    };
    let mut tier =
        TelemetryObjectTier::open(store, ShardId::new(4), partition(), config).expect("tier opens");
    for sequence in 0..4 {
        tier.publish_group(group_source(
            &artifacts,
            sequence,
            sequence * 10,
            (sequence + 1) * 1_000,
        ))
        .expect("group publishes");
    }

    let report = tier
        .retain_to_payload_bytes(64)
        .expect("capacity retention");
    assert_eq!(report.retired_groups, 2);
    assert_eq!(report.retired_payload_bytes, 64);
    assert_eq!(
        tier.candidate_groups(TierQueryRange::default())
            .expect("retained groups")
            .into_iter()
            .map(|group| group.group_sequence)
            .collect::<Vec<_>>(),
        vec![2, 3]
    );
}

#[test]
fn startup_is_shallow_and_touched_pages_are_verified() {
    let directory = TestDirectory::new("lazy-verification");
    let artifacts = directory.path.join("sources");
    fs::create_dir_all(&artifacts).expect("artifact directory is created");
    let store = LocalObjectStore::open(directory.path.join("objects")).expect("object store opens");
    let mut tier =
        TelemetryObjectTier::open(store.clone(), ShardId::new(2), partition(), tier_config(2))
            .expect("tier opens");
    tier.publish_group(group_source(&artifacts, 0, 0, 100))
        .expect("group publishes");
    let page_key = tier.root().pages[0].page_key.clone();
    write_test_file(&store.root().join(page_key), b"corrupt");

    let reopened = TelemetryObjectTier::open(store, ShardId::new(2), partition(), tier_config(2))
        .expect("startup does not scan every page or payload");
    assert!(matches!(
        reopened.candidate_groups(TierQueryRange::default()),
        Err(TelemetryError::CorruptTier(_))
    ));
}

fn block_descriptor(offset: u64) -> BlockDescriptor {
    BlockDescriptor {
        block_id: BlockId::new(0),
        stream_shard_id: ShardId::new(8),
        topic_partition: partition(),
        source_compression_cohort: CompressionCohortId::new(4),
        placement_id: CompressionPlacementId::new(5),
        dictionary_id: Some(DictionaryId::new(6)),
        compression_codec: CompressionCodec::Zstd,
        compression_level: 1,
        first_offset: LogicalOffset::new(offset),
        last_offset: LogicalOffset::new(offset),
        record_count: 1,
        source_bytes: 20,
        structural_bytes: 12,
        stored_bytes: 4,
        min_timestamp_unix_nanos: offset,
        max_timestamp_unix_nanos: offset,
        compression_temperature: CompressionTemperature::new(7).get(),
        compression_shape_hash: 8,
        compression_temperature_variance_q8: 0,
        max_compression_temperature_deviation: 0,
        object_key: None,
        object_offset: None,
    }
}

#[test]
fn staged_blocks_become_exact_object_ranges() {
    let directory = TestDirectory::new("payload-pack");
    let mut catalog = BlockCatalog::default();
    let first = catalog.seal(block_descriptor(0), Arc::from(&b"abcd"[..]));
    let second = catalog.seal(block_descriptor(1), Arc::from(&b"efgh"[..]));
    let pack_path = directory.path.join("blocks.pack");
    let entries =
        write_staged_payload_pack(&catalog, &[first.block_id, second.block_id], &pack_path)
            .expect("payload pack is written");
    assert_eq!(fs::read(&pack_path).expect("pack reads"), b"abcdefgh");
    assert_eq!(entries[0].payload_offset, 0);
    assert_eq!(entries[1].payload_offset, 4);
    assert_eq!(entries[0].payload_checksum, checksum_bytes(b"abcd"));
    assert_eq!(entries[1].payload_checksum, checksum_bytes(b"efgh"));

    let query_path = directory.path.join("query.index");
    write_test_file(&query_path, b"index");
    let store = LocalObjectStore::open(directory.path.join("objects")).expect("object store opens");
    let mut tier = TelemetryObjectTier::open(store, ShardId::new(8), partition(), tier_config(2))
        .expect("tier opens");
    let manifest = tier
        .publish_group(TierGroupSource {
            group_sequence: 0,
            checkpoint: TierCheckpoint {
                next_placement_sequence: 1,
                next_offset: 2,
            },
            blocks: entries,
            artifacts: vec![
                TierArtifactSource {
                    kind: TierArtifactKind::PayloadPack,
                    name: "blocks.pack".into(),
                    path: pack_path,
                },
                TierArtifactSource {
                    kind: TierArtifactKind::QueryIndex,
                    name: "query.index".into(),
                    path: query_path,
                },
            ],
        })
        .expect("group publishes");
    mark_group_offloaded(&mut catalog, &manifest).expect("catalog is advanced to object ranges");
    assert!(catalog.staged_payload(first.block_id).is_none());
    assert!(catalog.staged_payload(second.block_id).is_none());
    assert_eq!(
        catalog
            .get(first.block_id)
            .expect("first block exists")
            .object_offset,
        Some(0)
    );
    assert_eq!(
        catalog
            .get(second.block_id)
            .expect("second block exists")
            .object_offset,
        Some(4)
    );
}

#[test]
fn invalid_group_offload_is_atomic() {
    let directory = TestDirectory::new("atomic-offload");
    let mut catalog = BlockCatalog::default();
    let first = catalog.seal(block_descriptor(0), Arc::from(&b"abcd"[..]));
    let second = catalog.seal(block_descriptor(1), Arc::from(&b"efgh"[..]));
    let pack_path = directory.path.join("blocks.pack");
    let entries =
        write_staged_payload_pack(&catalog, &[first.block_id, second.block_id], &pack_path)
            .expect("payload pack is written");
    let query_path = directory.path.join("query.index");
    write_test_file(&query_path, b"index");
    let store = LocalObjectStore::open(directory.path.join("objects")).expect("object store opens");
    let mut tier = TelemetryObjectTier::open(store, ShardId::new(8), partition(), tier_config(2))
        .expect("tier opens");
    let mut manifest = tier
        .publish_group(TierGroupSource {
            group_sequence: 0,
            checkpoint: TierCheckpoint {
                next_placement_sequence: 1,
                next_offset: 2,
            },
            blocks: entries,
            artifacts: vec![
                TierArtifactSource {
                    kind: TierArtifactKind::PayloadPack,
                    name: "blocks.pack".into(),
                    path: pack_path,
                },
                TierArtifactSource {
                    kind: TierArtifactKind::QueryIndex,
                    name: "query.index".into(),
                    path: query_path,
                },
            ],
        })
        .expect("group publishes");
    manifest.blocks[1].block_id = 999;

    assert!(matches!(
        mark_group_offloaded(&mut catalog, &manifest),
        Err(TelemetryError::UnknownBlock(999))
    ));
    for block_id in [first.block_id, second.block_id] {
        assert!(catalog.staged_payload(block_id).is_some());
        assert!(
            catalog
                .get(block_id)
                .expect("block remains")
                .object_key
                .is_none()
        );
    }
}

#[derive(Debug)]
struct CountingStore {
    inner: LocalObjectStore,
    range_reads: AtomicUsize,
    truncate_once: AtomicBool,
}

impl CountingStore {
    fn new(inner: LocalObjectStore) -> Self {
        Self {
            inner,
            range_reads: AtomicUsize::new(0),
            truncate_once: AtomicBool::new(false),
        }
    }
}

impl TelemetryObjectStore for CountingStore {
    fn put_bytes_if_absent(&self, key: &str, bytes: &[u8]) -> TelemetryResult<ObjectMetadata> {
        self.inner.put_bytes_if_absent(key, bytes)
    }

    fn put_file_if_absent(&self, key: &str, source: &Path) -> TelemetryResult<ObjectMetadata> {
        self.inner.put_file_if_absent(key, source)
    }

    fn get(&self, key: &str, max_bytes: u64) -> TelemetryResult<Vec<u8>> {
        self.inner.get(key, max_bytes)
    }

    fn get_range(&self, key: &str, range: Range<u64>) -> TelemetryResult<Vec<u8>> {
        self.range_reads.fetch_add(1, Ordering::Relaxed);
        let mut bytes = self.inner.get_range(key, range)?;
        if self.truncate_once.swap(false, Ordering::Relaxed) {
            bytes.pop();
        }
        Ok(bytes)
    }

    fn head(&self, key: &str) -> TelemetryResult<Option<ObjectMetadata>> {
        self.inner.head(key)
    }

    fn delete(&self, key: &str) -> TelemetryResult<()> {
        self.inner.delete(key)
    }

    fn compare_and_swap(
        &self,
        key: &str,
        expected_version: Option<&str>,
        bytes: &[u8],
    ) -> TelemetryResult<ObjectMetadata> {
        self.inner.compare_and_swap(key, expected_version, bytes)
    }
}

#[test]
fn ssd_cache_reuses_ranges_and_stays_byte_bounded() {
    let directory = TestDirectory::new("ssd-cache");
    let local = LocalObjectStore::open(directory.path.join("objects")).expect("object store opens");
    let store = CountingStore::new(local);
    store
        .put_bytes_if_absent("payload/object", b"abcdefghijklmnop")
        .expect("payload object is written");
    let cache = SsdObjectCache::open(
        directory.path.join("cache"),
        SsdCacheConfig {
            max_bytes: 2 * (CACHE_HEADER_BYTES as u64 + 4),
            chunk_bytes: 4,
            max_read_bytes: 16,
            memory_bytes: 8,
            parsed_memory_bytes: 0,
        },
    )
    .expect("cache opens");

    assert_eq!(
        cache
            .read_range(&store, "payload/object", 4..12)
            .expect("first range reads"),
        b"efghijkl"
    );
    assert_eq!(store.range_reads.load(Ordering::Relaxed), 1);
    assert_eq!(
        cache
            .read_range(&store, "payload/object", 4..12)
            .expect("second range reads from SSD"),
        b"efghijkl"
    );
    assert_eq!(store.range_reads.load(Ordering::Relaxed), 1);

    cache
        .read_range(&store, "payload/object", 12..16)
        .expect("third chunk is admitted and evicts the oldest");
    assert!(cache.used_bytes() <= 2 * (CACHE_HEADER_BYTES as u64 + 4));
    cache
        .read_range(&store, "payload/object", 4..8)
        .expect("evicted chunk can be fetched again");
    assert_eq!(store.range_reads.load(Ordering::Relaxed), 3);
}

#[test]
fn ssd_cache_admits_a_published_staging_file_without_a_remote_read() {
    let directory = TestDirectory::new("ssd-cache-admit-file");
    let source = directory.path.join("payload.pack");
    let bytes = b"abcdefghijklmnop";
    write_test_file(&source, bytes);
    let checksum = checksum_bytes(bytes);
    let artifact = TierArtifact {
        kind: TierArtifactKind::PayloadPack,
        name: "payload.pack".into(),
        object_key: "remote/payload".into(),
        bytes: u64::try_from(bytes.len()).expect("length"),
        checksum_algorithm: CHECKSUM_ALGORITHM.into(),
        checksum: checksum.clone(),
    };
    let cache = SsdObjectCache::open(
        directory.path.join("cache"),
        SsdCacheConfig {
            max_bytes: 4 * (CACHE_HEADER_BYTES as u64 + 4),
            chunk_bytes: 4,
            max_read_bytes: 16,
            memory_bytes: 0,
            parsed_memory_bytes: 0,
        },
    )
    .expect("cache opens");
    cache.admit_file(&artifact, &source).expect("file admits");

    let empty_store =
        LocalObjectStore::open(directory.path.join("empty-remote")).expect("store opens");
    let cached = cache
        .read_range_with_metadata(
            &empty_store,
            &artifact.object_key,
            &ObjectMetadata {
                bytes: artifact.bytes,
                version_token: checksum.clone(),
                content_digest: checksum,
            },
            0..artifact.bytes,
        )
        .expect("cache serves without the remote object");
    assert_eq!(cached, bytes);
    assert!(cache.used_bytes() <= cache.config.max_bytes);
}

#[test]
fn batched_ssd_ranges_load_a_shared_chunk_once() {
    let directory = TestDirectory::new("ssd-cache-batch");
    let local = LocalObjectStore::open(directory.path.join("objects")).expect("object store opens");
    let store = CountingStore::new(local);
    let metadata = store
        .put_bytes_if_absent("payload/object", b"abcdefghijklmnop")
        .expect("payload object is written");
    let cache = SsdObjectCache::open(
        directory.path.join("cache"),
        SsdCacheConfig {
            max_bytes: 4 * (CACHE_HEADER_BYTES as u64 + 4),
            chunk_bytes: 4,
            max_read_bytes: 16,
            memory_bytes: 16,
            parsed_memory_bytes: 0,
        },
    )
    .expect("cache opens");
    let ranges = [4..6, 6..8];

    assert_eq!(
        cache
            .read_ranges_with_metadata(&store, "payload/object", &metadata, &ranges)
            .expect("batched ranges read"),
        [b"ef".to_vec(), b"gh".to_vec()]
    );
    assert_eq!(store.range_reads.load(Ordering::Relaxed), 1);
    assert_eq!(cache.stats().misses, 1);
    assert_eq!(cache.stats().source_bytes, 4);
    cache
        .read_shared_ranges_with_metadata(&store, "payload/object", &metadata, &ranges)
        .expect("batched ranges are served from verified RAM");
    assert_eq!(store.range_reads.load(Ordering::Relaxed), 1);
    assert_eq!(cache.stats().hits, 1);
    assert_eq!(cache.stats().memory_hits, 1);
    assert!(cache.stats().memory_used_bytes <= 16);

    let shared = cache
        .read_shared_ranges_with_metadata(&store, "payload/object", &metadata, &ranges)
        .expect("shared ranges remain readable");
    assert_eq!(shared[0].as_ref(), b"ef");
    assert_eq!(shared[1].as_ref(), b"gh");
    assert_eq!(
        shared[0].as_ref().as_ptr().wrapping_add(2),
        shared[1].as_ref().as_ptr()
    );
}

#[test]
fn cached_catalog_reads_do_not_revisit_object_storage() {
    let directory = TestDirectory::new("catalog-cache");
    let artifacts = directory.path.join("sources");
    fs::create_dir_all(&artifacts).expect("artifact directory is created");
    let local = LocalObjectStore::open(directory.path.join("objects")).expect("object store opens");
    let mut tier = TelemetryObjectTier::open(
        CountingStore::new(local),
        ShardId::new(5),
        partition(),
        tier_config(16),
    )
    .expect("tier opens");
    tier.publish_group(group_source(&artifacts, 0, 0, 1_000))
        .expect("group publishes");
    let cache = SsdObjectCache::open(
        directory.path.join("cache"),
        SsdCacheConfig {
            max_bytes: 32 * (CACHE_HEADER_BYTES as u64 + 1_024),
            chunk_bytes: 1_024,
            max_read_bytes: 64 * 1_024,
            memory_bytes: 32 * 1_024,
            parsed_memory_bytes: 32 * 1_024,
        },
    )
    .expect("cache opens");

    let groups = tier
        .candidate_groups_cached(TierQueryRange::default(), &cache)
        .expect("catalog page loads through cache");
    let manifest = tier
        .load_group_cached(&groups[0], &cache)
        .expect("manifest loads through cache");
    let artifact = manifest
        .artifact(TierArtifactKind::QueryIndex)
        .expect("query index exists");
    assert_eq!(
        tier.read_artifact_cached(artifact, 1_024, &cache)
            .expect("artifact loads through cache"),
        b"query-index-0"
    );
    let reads_after_first_query = tier.object_store().range_reads.load(Ordering::Relaxed);
    assert!(reads_after_first_query >= 3);

    let groups = tier
        .candidate_groups_cached(TierQueryRange::default(), &cache)
        .expect("catalog page is cached");
    let manifest = tier
        .load_group_cached(&groups[0], &cache)
        .expect("manifest is cached");
    tier.read_artifact_cached(
        manifest
            .artifact(TierArtifactKind::QueryIndex)
            .expect("query index exists"),
        1_024,
        &cache,
    )
    .expect("artifact is cached");
    assert_eq!(
        tier.object_store().range_reads.load(Ordering::Relaxed),
        reads_after_first_query
    );
    let stats = cache.stats();
    assert_eq!(stats.parsed_hits, 2);
    assert_eq!(stats.parsed_entries, 2);
    assert!(stats.memory_used_bytes <= 32 * 1_024);
}
