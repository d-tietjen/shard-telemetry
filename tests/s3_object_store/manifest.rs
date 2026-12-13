use super::*;
use shard_stream_core::{LogicalPartitionId, ShardId, TopicPartition};
use shard_telemetry::{
    CorrelationBlockFilter, ObjectMetadata, ObjectTierConfig, SharedTelemetryObjectStore,
    SignalTierPayload, SsdCacheConfig, SsdObjectCache, TelemetryObjectTier, TelemetryResult,
    TelemetrySignal, TierArtifactKind, TierCheckpoint, TierQueryRange,
    decode_signal_recovery_state, stage_signal_group,
};
use std::collections::BTreeSet;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

// Keep the exact names chosen by the publisher, including superseded roots.
struct Fixture {
    store: S3ObjectStore,
    keys: Mutex<BTreeSet<String>>,
    dir: PathBuf,
}
impl Fixture {
    fn record(&self, key: &str) {
        self.keys.lock().expect("key log").insert(key.to_owned());
    }
    fn clear(&self) -> TelemetryResult<()> {
        let mut keys = self.keys.lock().expect("key log");
        for key in keys.iter() {
            self.store.delete(key)?;
        }
        keys.clear();
        Ok(())
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = self.clear();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}
impl TelemetryObjectStore for Fixture {
    fn put_bytes_if_absent(&self, key: &str, bytes: &[u8]) -> TelemetryResult<ObjectMetadata> {
        self.record(key);
        self.store.put_bytes_if_absent(key, bytes)
    }
    fn put_file_if_absent(&self, key: &str, path: &Path) -> TelemetryResult<ObjectMetadata> {
        self.record(key);
        self.store.put_file_if_absent(key, path)
    }
    fn compare_and_swap(
        &self,
        key: &str,
        expected: Option<&str>,
        bytes: &[u8],
    ) -> TelemetryResult<ObjectMetadata> {
        self.record(key);
        self.store.compare_and_swap(key, expected, bytes)
    }
    fn delete(&self, key: &str) -> TelemetryResult<()> {
        self.store.delete(key)
    }
    fn get(&self, key: &str, max: u64) -> TelemetryResult<Vec<u8>> {
        self.store.get(key, max)
    }
    fn get_range(&self, key: &str, range: Range<u64>) -> TelemetryResult<Vec<u8>> {
        self.store.get_range(key, range)
    }
    fn head(&self, key: &str) -> TelemetryResult<Option<ObjectMetadata>> {
        self.store.head(key)
    }
}

#[test]
#[ignore = "requires a disposable S3 or MinIO test prefix"]
fn mixed_group_manifests_reopen_and_prune_on_s3() {
    let dir = std::env::temp_dir().join(format!(
        "tier-mixed-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_nanos()
    ));
    let store = contract_store();
    std::fs::create_dir(&dir).expect("spool");
    let fixture = Arc::new(Fixture {
        store,
        keys: Mutex::default(),
        dir,
    });
    let store = SharedTelemetryObjectStore::new(fixture.clone());
    let signal = TelemetrySignal::Metrics;
    let partition = TopicPartition::new(signal.topic_id(), LogicalPartitionId::new(0));
    let open = || {
        TelemetryObjectTier::open(
            store.clone(),
            ShardId::new(2),
            partition,
            ObjectTierConfig::default(),
        )
        .expect("open catalog")
    };
    let mut writer = open();
    let mut expected = Vec::new();
    for i in 0..2_u64 {
        let id = u128::MAX - u128::from(i);
        let payload = SignalTierPayload {
            resident_id: i + 1,
            topic_partition: partition,
            min_signal_identity: id,
            max_signal_identity: id,
            first_offset: i,
            last_offset: i,
            record_count: 1,
            min_timestamp_unix_nanos: 100 + i,
            max_timestamp_unix_nanos: 100 + i,
            payload: Arc::from([i as u8; 32]),
            correlation_filter: CorrelationBlockFilter::default(),
        };
        let checkpoint = TierCheckpoint {
            next_placement_sequence: i + 1,
            next_offset: i + 1,
        };
        let source = stage_signal_group(
            &fixture.dir,
            &format!("metrics-{i}"),
            signal,
            i,
            i,
            checkpoint,
            &[payload],
            &[i as u8; 8],
        )
        .expect("stage");
        writer.set_legacy_group_manifest_writes(i == 0);
        expected.push(writer.publish_group(source).expect("publish"));
    }
    drop(writer);
    let reader = open();
    let cache =
        SsdObjectCache::open(fixture.dir.join("cache"), SsdCacheConfig::default()).expect("cache");
    for (i, manifest) in expected.iter().enumerate() {
        let range = TierQueryRange {
            signal_identity: Some(u128::MAX - i as u128),
            ..Default::default()
        };
        let selected = reader
            .candidate_groups_cached(range, &cache)
            .expect("select identity");
        assert_eq!(selected.len(), 1);
        let group = &selected[0];
        assert_eq!(group.group_sequence, i as u64);
        assert!(
            group
                .manifest_key
                .ends_with(if i == 0 { ".json" } else { ".bin" })
        );
        let before = store.stats();
        let observed = reader
            .load_group_cached(group, &cache)
            .expect("cold manifest");
        let after = store.stats();
        assert_eq!(after.head_requests, before.head_requests);
        assert_eq!(after.get_requests, before.get_requests);
        assert_eq!(after.range_requests, before.range_requests + 1);
        assert_eq!(after.range_bytes - before.range_bytes, group.manifest_bytes);
        assert_eq!(observed.as_ref(), manifest);
        let read = |kind| {
            reader
                .read_artifact(observed.artifact(kind).expect("binding"), 4096)
                .expect("verified bytes")
        };
        assert_eq!(read(TierArtifactKind::PayloadPack), [i as u8; 32]);
        let state = decode_signal_recovery_state(&read(TierArtifactKind::QueryIndex), signal)
            .expect("checkpoint");
        assert_eq!(state, [i as u8; 8]);
    }
    drop(reader);
    fixture.clear().expect("remove catalog and artifacts");
}
