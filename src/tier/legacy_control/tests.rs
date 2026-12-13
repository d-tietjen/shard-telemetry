use std::fs::{self, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::atomic::Ordering;
use std::time::Duration;

use shard_stream_core::{LogicalPartitionId, ShardId, TopicPartition};

use super::*;
use crate::tier::{
    CatalogGroupEntry, LocalObjectStore, ObjectMetadata, ObjectTierConfig, TEMP_SEQUENCE,
    TelemetryObjectTier, TierArtifactKind, TierArtifactSource, TierBlockEntry, TierCheckpoint,
    TierGroupManifest, TierGroupSource, checksum_bytes,
};
use crate::{CorrelationBlockFilter, TelemetrySignal};

const CHUNK_BYTES: usize = 1024;
const WORK_BYTES: usize = 32 * 1024;

struct Fixture {
    directory: PathBuf,
    store: ObservedStore,
    entry: CatalogGroupEntry,
    manifest: TierGroupManifest,
}

impl Fixture {
    fn publish() -> Self {
        let sequence = TEMP_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let directory = std::env::temp_dir().join(format!(
            "shard-telemetry-legacy-control-{}-{sequence}",
            std::process::id()
        ));
        fs::create_dir(&directory).expect("create isolated fixture directory");
        let local = LocalObjectStore::open(directory.join("objects")).expect("open local store");
        let partition = TopicPartition::new(
            TelemetrySignal::Traces.topic_id(),
            LogicalPartitionId::new(0),
        );
        let mut tier = TelemetryObjectTier::open(
            local.clone(),
            ShardId::new(0),
            partition,
            ObjectTierConfig::default(),
        )
        .expect("open the original V1 catalog writer");
        tier.set_legacy_group_manifest_writes(true);
        let payload = directory.join("payload");
        let index = directory.join("index");
        let count = 128_u64;
        fs::write(&payload, vec![7; count as usize]).expect("write fixture payload");
        fs::write(&index, b"query index").expect("write fixture index");
        let blocks = (0..count)
            .map(|offset| {
                TierBlockEntry::for_signal_payload(
                    TelemetrySignal::Traces,
                    offset,
                    u128::from(offset + 1),
                    u128::from(offset + 1),
                    offset,
                    offset,
                    1,
                    offset,
                    offset,
                    offset,
                    1,
                    checksum_bytes(&[7]),
                    CorrelationBlockFilter::default(),
                )
                .expect("construct valid trace block metadata")
            })
            .collect();
        let manifest = tier
            .publish_group(TierGroupSource {
                group_sequence: 0,
                checkpoint: TierCheckpoint {
                    next_placement_sequence: 1,
                    next_offset: count,
                },
                blocks,
                artifacts: vec![
                    TierArtifactSource {
                        kind: TierArtifactKind::PayloadPack,
                        name: "payload".into(),
                        path: payload,
                    },
                    TierArtifactSource {
                        kind: TierArtifactKind::QueryIndex,
                        name: "index".into(),
                        path: index,
                    },
                ],
            })
            .expect("publish a real legacy V1 manifest");
        let entry = tier
            .latest_group()
            .expect("load selected catalog page")
            .expect("manifest pointer was published");
        assert!(entry.manifest_bytes > WORK_BYTES as u64);
        Self {
            directory,
            store: ObservedStore {
                local,
                ranges: Mutex::new(Vec::new()),
                short_range: false,
            },
            entry,
            manifest,
        }
    }

    fn verify(&self) -> TelemetryResult<VerifiedLegacyControl<'_, ObservedStore>> {
        VerifiedLegacyControl::verify(
            &self.store,
            &self.entry.manifest_key,
            self.entry.manifest_bytes,
            &self.entry.manifest_checksum,
            limits(),
        )
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.directory);
    }
}

struct ObservedStore {
    local: LocalObjectStore,
    ranges: Mutex<Vec<Range<u64>>>,
    short_range: bool,
}

impl TelemetryObjectStore for ObservedStore {
    fn get_range(&self, key: &str, range: Range<u64>) -> TelemetryResult<Vec<u8>> {
        assert!(!range.is_empty() && range.end - range.start <= CHUNK_BYTES as u64);
        self.ranges
            .lock()
            .expect("record requested range")
            .push(range.clone());
        let mut bytes = self.local.get_range(key, range)?;
        if self.short_range {
            bytes.pop();
        }
        Ok(bytes)
    }

    fn get(&self, _: &str, _: u64) -> TelemetryResult<Vec<u8>> {
        panic!("legacy reader cannot request the whole object")
    }

    fn head(&self, _: &str) -> TelemetryResult<Option<ObjectMetadata>> {
        panic!("legacy reader cannot request unbounded local metadata hashing")
    }

    fn put_bytes_if_absent(&self, _: &str, _: &[u8]) -> TelemetryResult<ObjectMetadata> {
        panic!("legacy reader cannot write objects")
    }

    fn put_file_if_absent(&self, _: &str, _: &Path) -> TelemetryResult<ObjectMetadata> {
        panic!("legacy reader cannot write objects")
    }

    fn delete(&self, _: &str) -> TelemetryResult<()> {
        panic!("legacy reader cannot delete objects")
    }

    fn compare_and_swap(
        &self,
        _: &str,
        _: Option<&str>,
        _: &[u8],
    ) -> TelemetryResult<ObjectMetadata> {
        panic!("legacy reader cannot change catalog selection")
    }
}

fn limits() -> LegacyControlLimits {
    LegacyControlLimits {
        max_object_bytes: ObjectTierConfig::default().max_control_object_bytes,
        max_chunk_bytes: CHUNK_BYTES,
        max_work_bytes: WORK_BYTES,
        deadline: Instant::now() + Duration::from_secs(20),
    }
}

#[test]
fn large_legacy_control_uses_bounded_exact_ranges() {
    let fixture = Fixture::publish();
    let mut verified = fixture.verify().expect("authenticate the declared extent");
    for _ in 0..2 {
        let mut reader = verified.reader();
        let observed: TierGroupManifest = serde_json::from_reader(&mut reader)
            .expect("decode the original V1 manifest with a bounded range buffer");
        assert_eq!(observed, fixture.manifest);
        assert!(reader.failure().is_none());
    }
    let ranges = fixture
        .store
        .ranges
        .lock()
        .expect("captured range requests");
    let expected = (0..fixture.entry.manifest_bytes)
        .step_by(CHUNK_BYTES)
        .map(|start| start..(start + CHUNK_BYTES as u64).min(fixture.entry.manifest_bytes))
        .collect::<Vec<_>>();
    assert_eq!(ranges.len(), expected.len() * 3);
    assert!(
        ranges
            .chunks_exact(expected.len())
            .all(|pass| pass == expected.as_slice())
    );
}

#[test]
fn changed_refetched_chunk_is_rejected_before_decoder_reads_it() {
    let fixture = Fixture::publish();
    let mut verified = fixture
        .verify()
        .expect("authenticate the original manifest");
    let mut file = OpenOptions::new()
        .write(true)
        .open(fixture.store.local.root().join(&fixture.entry.manifest_key))
        .expect("open local immutable object to simulate corruption");
    file.seek(SeekFrom::Start(CHUNK_BYTES as u64 + 1))
        .expect("seek to second range");
    file.write_all(b"!")
        .expect("change one byte after authentication");
    drop(file);

    {
        let mut reader = verified.reader();
        let mut first = [0; CHUNK_BYTES];
        reader
            .read_exact(&mut first)
            .expect("unchanged range arrives");
        let mut next = [42; 8];
        for _ in 0..2 {
            assert_eq!(
                reader
                    .read(&mut next)
                    .expect_err("changed range must fail")
                    .kind(),
                io::ErrorKind::InvalidData
            );
            assert_eq!(
                next, [42; 8],
                "no byte from the changed range reached the caller"
            );
        }
        assert!(matches!(
            reader.failure(),
            Some(TelemetryError::CorruptTier(_))
        ));
    }
    let mut reader = verified.reader();
    assert!(
        serde_json::from_reader::<_, TierGroupManifest>(&mut reader)
            .expect_err("the changed range cannot produce a decoded manifest")
            .is_io()
    );
    assert!(matches!(
        reader.failure(),
        Some(TelemetryError::CorruptTier(_))
    ));
}

#[test]
fn legacy_control_rejects_bad_length_and_checksum_before_returning_a_reader() {
    let mut fixture = Fixture::publish();
    fixture.store.short_range = true;
    assert!(
        matches!(fixture.verify(), Err(TelemetryError::CorruptTier(message))
        if message.contains("unexpected length"))
    );
    assert_eq!(
        fixture
            .store
            .ranges
            .lock()
            .expect("captured range requests")
            .len(),
        1
    );
    fixture.store.short_range = false;
    fixture.entry.manifest_checksum = "0".repeat(64);
    assert!(
        matches!(fixture.verify(), Err(TelemetryError::CorruptTier(message))
        if message.contains("object checksum failed"))
    );
}

#[test]
fn legacy_control_checks_work_and_deadline_before_provider_reads() {
    let fixture = Fixture::publish();
    let verify = |limits| {
        VerifiedLegacyControl::verify(
            &fixture.store,
            &fixture.entry.manifest_key,
            fixture.entry.manifest_bytes,
            &fixture.entry.manifest_checksum,
            limits,
        )
    };
    assert!(matches!(
        verify(LegacyControlLimits {
            max_work_bytes: CHUNK_BYTES,
            ..limits()
        }),
        Err(TelemetryError::InvalidQuery(_))
    ));
    assert!(matches!(
        verify(LegacyControlLimits {
            max_object_bytes: fixture.entry.manifest_bytes - 1,
            ..limits()
        }),
        Err(TelemetryError::InvalidQuery(_))
    ));
    assert!(matches!(
        verify(LegacyControlLimits {
            deadline: Instant::now(),
            ..limits()
        }),
        Err(TelemetryError::QueryWorkerUnavailable(_))
    ));
    assert!(
        fixture
            .store
            .ranges
            .lock()
            .expect("captured range requests")
            .is_empty()
    );

    let mut verified = verify(limits()).expect("authenticate before the decoder deadline");
    let calls = fixture
        .store
        .ranges
        .lock()
        .expect("captured range requests")
        .len();
    verified.deadline = Instant::now();
    let mut reader = verified.reader();
    let mut bytes = [42; 1];
    assert_eq!(
        reader
            .read(&mut bytes)
            .expect_err("decoder deadline expired")
            .kind(),
        io::ErrorKind::TimedOut
    );
    assert_eq!(bytes, [42]);
    assert_eq!(
        fixture
            .store
            .ranges
            .lock()
            .expect("captured range requests")
            .len(),
        calls
    );
}
