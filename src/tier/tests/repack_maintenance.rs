use super::*;
use crate::ingest_pack::{
    IndexedIngestFrame, compress_structural, decompress_indexed_ingest_frame,
};
use crate::stripe::IndexedFrameAppend;
use crate::tier::repack::{Queue, Scan};
use crate::tier_ingest::{TierIngestIndexReader, write_tier_ingest_group};
use crate::{
    DecodedStructuralRecord, DurableLog, LOGS_TOPIC_ID, LogRepackPolicy, MetadataField,
    NativeQueryWorkLimits, ResourceContext, ScopeContext, TelemetryAttribute, TelemetryValue,
    decode_structural_block, encode_indexed_structural_records,
};
use bytes::Bytes;
use shard_stream_core::PlacementSequence;
use shard_stream_engine::DurableSinkCheckpoint;
use std::time::{Duration, Instant};

type Tier = TelemetryObjectTier<SharedTelemetryObjectStore>;

fn work() -> NativeQueryWorkLimits {
    NativeQueryWorkLimits::for_ram_budget(256 << 20, 1)
}

fn open(store: &FaultingStore) -> Tier {
    TelemetryObjectTier::open(
        SharedTelemetryObjectStore::new(Arc::new(store.clone())),
        ShardId::new(0),
        TopicPartition::new(LOGS_TOPIC_ID, LogicalPartitionId::new(0)),
        ObjectTierConfig::default(),
    )
    .expect("open catalog")
}

/// Produce the current page format with the normal writer, a small reorder
/// limit and a fragmented tail. The reader has a larger reorder allowance.
fn prepare(tier: &Tier, dir: &Path) -> (TierGroupSource, Vec<DecodedStructuralRecord>) {
    prepare_pages(tier, dir, false)
}

fn prepare_pages(
    tier: &Tier,
    dir: &Path,
    mixed: bool,
) -> (TierGroupSource, Vec<DecodedStructuralRecord>) {
    let cohort = CompressionCohortId::new(8);
    let mut appends = Vec::new();
    let mut expected = Vec::new();
    let mut first = 0u64;
    for (id, n) in [256u64, 256]
        .into_iter()
        .chain(std::iter::repeat_n(1, 128))
        .enumerate()
    {
        let rows = (0..n)
            .map(|i| {
                let offset = first + i;
                let mut row = DurableLog::new(
                    tier.shard_id,
                    tier.partition,
                    LogicalOffset::new(i),
                    offset,
                    format!(
                        "completed request [{}] with status [{}]",
                        9_000_000_000 + offset,
                        200 + i % 4
                    ),
                    cohort,
                );
                if n > 1 {
                    if mixed && offset == 73 {
                        row.message = "raw interruption at edge".into();
                    }
                    let code: Arc<str> =
                        format!("{:016x}", offset.wrapping_mul(0x3b9a_589c_5f33_c8b3)).into();
                    row.fields = Arc::new(vec![MetadataField::new(
                        "attr.transaction.id",
                        code.clone(),
                    )]);
                    row.attributes = Arc::new(vec![TelemetryAttribute::new(
                        "transaction.id",
                        TelemetryValue::String(code),
                    )]);
                    row.resource = Arc::new(ResourceContext {
                        attributes: Arc::new(vec![TelemetryAttribute::new(
                            "service.name",
                            TelemetryValue::String("payments".into()),
                        )]),
                        ..Default::default()
                    });
                    row.scope = Arc::new(ScopeContext {
                        name: "queue".into(),
                        attributes: Arc::new(vec![TelemetryAttribute::new(
                            "ok",
                            TelemetryValue::Boolean(true),
                        )]),
                        ..Default::default()
                    });
                }
                row
            })
            .collect::<Vec<_>>();
        let source = encode_indexed_structural_records(&rows).expect("source frame");
        let mut decoded = decode_structural_block(&source.structural).expect("original rows");
        for row in &mut decoded {
            row.offset = LogicalOffset::new(first + row.offset.get());
        }
        expected.extend(decoded);
        appends.push(IndexedFrameAppend {
            tenant: "one".into(),
            first_offset: LogicalOffset::new(first),
            last_offset: LogicalOffset::new(first + n - 1),
            record_count: n as u32,
            frames: vec![IndexedIngestFrame {
                frame_id: id as u64,
                cohort,
                structural_bytes: source.structural.len(),
                min_timestamp_unix_nanos: first,
                max_timestamp_unix_nanos: first + n - 1,
                compressed: compress_structural(&source.structural)
                    .expect("compress")
                    .into(),
                index: Arc::new(source.index),
                templates: None,
            }],
            next_checkpoint: Some(DurableSinkCheckpoint {
                topic_partition: tier.partition,
                next_placement_sequence: PlacementSequence::new(id as u64 + 1),
                next_offset: LogicalOffset::new(first + n),
            }),
        });
        first += n;
    }
    let mut limited = work();
    limited.max_winner_records = 2;
    let payload = dir.join("source.pack");
    let index = dir.join("source.index");
    let blocks =
        write_tier_ingest_group(&appends, &payload, &index, Some((limited, 8 << 20)), None)
            .expect("current encoder");
    let source = TierGroupSource {
        group_sequence: 0,
        checkpoint: TierCheckpoint {
            next_placement_sequence: appends.len() as u64,
            next_offset: first,
        },
        blocks,
        artifacts: vec![
            TierArtifactSource {
                kind: TierArtifactKind::QueryIndex,
                name: "query-index.sltqix".into(),
                path: index,
            },
            TierArtifactSource {
                kind: TierArtifactKind::PayloadPack,
                name: "payload.pack".into(),
                path: payload,
            },
        ],
    };
    (source, expected)
}

fn publish(tier: &mut Tier, dir: &Path) -> Vec<DecodedStructuralRecord> {
    let (source, expected) = prepare(tier, dir);
    tier.publish_group(source).expect("publish source");
    expected
}

fn pending(store: &FaultingStore, tier: &Tier) -> CatalogTransaction {
    let body = store
        .get(&tier.pending_key(), tier.config.max_control_object_bytes)
        .expect("marker");
    decode_json(&body, "marker").expect("ownership")
}

fn discover(store: &FaultingStore) -> Tier {
    let shared = SharedTelemetryObjectStore::new(Arc::new(store.clone()));
    let startup = CatalogStartup::new(shared.clone(), 1)
        .expect("startup")
        .with_recovery_limit(1 << 20, 1)
        .expect("catalog allowance");
    let partitions = [TopicPartition::new(
        LOGS_TOPIC_ID,
        LogicalPartitionId::new(0),
    )];
    let (_, tier) = startup
        .open(ShardId::new(0), &partitions, ObjectTierConfig::default())
        .expect("catalog")
        .next()
        .expect("partition")
        .expect("open reader");
    let stats = shared.stats();
    assert_eq!((stats.head_requests, stats.get_requests), (2, 2));
    assert_eq!(
        (
            stats.put_requests,
            stats.compare_and_swaps,
            stats.delete_requests
        ),
        (0, 0, 0)
    );
    tier
}

fn next_group(tier: &Tier, dir: &Path) -> TierGroupSource {
    let frontier = tier.durable_checkpoint().expect("seed");
    let mut source = group_source(dir, 1, frontier.next_offset, 1000);
    source.checkpoint.next_placement_sequence = frontier.next_placement_sequence + 1;
    source.blocks[0].block_id = tier.root.next_block_id;
    source
}

fn verify(tier: &Tier, expected: &[DecodedStructuralRecord]) -> CatalogGroupEntry {
    verify_pages(tier, expected, b"SLTQIX4\0")
}

fn verify_pages(
    tier: &Tier,
    expected: &[DecodedStructuralRecord],
    magic: &[u8; 8],
) -> CatalogGroupEntry {
    let entry = tier.latest_group().expect("load page").expect("one group");
    let manifest = tier.load_group(&entry).expect("manifest");
    let read = |kind| {
        tier.read_artifact(manifest.artifact(kind).expect("artifact"), 8 << 20)
            .expect("verified")
    };
    let index = read(TierArtifactKind::QueryIndex);
    let payload = Bytes::from(read(TierArtifactKind::PayloadPack));
    assert!(
        index.starts_with(magic),
        "expected a summary index, got {:?}",
        &index[..8]
    );
    let mut decoder = TierIngestIndexReader::cached(&index, work(), false).expect("index");
    let mut loaded = Vec::new();
    let mut typed = 0;
    let mut summarized = 0;
    for block in &manifest.blocks {
        let decoded = decoder.read_frame(block).expect("frame");
        if let Some(summary) = decoded.summary {
            summary
                .validate(&decoded.frame.index)
                .expect("valid summary");
            summarized += block.record_count;
        }
        let frame = decoded.frame.with_payload(payload.slice(
            block.payload_offset as usize..(block.payload_offset + block.payload_bytes) as usize,
        ));
        let wire = zstd::bulk::decompress(&frame.compressed, frame.structural_bytes).expect("wire");
        if wire.starts_with(b"SLP3") {
            typed += 1;
        }
        let structural = decompress_indexed_ingest_frame(&frame).expect("restore");
        let mut records = decode_structural_block(&structural).expect("decoded");
        for row in &mut records {
            row.offset = LogicalOffset::new(decoded.first_offset.get() + row.offset.get());
        }
        loaded.extend(records);
    }
    decoder.finish().expect("exact extent");
    eprintln!(
        "repack generation={} blocks={} payload={} index={} manifest={} typed_pages={typed} summary_rows={summarized}",
        tier.root.generation,
        entry.block_count,
        entry.payload_bytes,
        index.len(),
        entry.manifest_bytes
    );
    assert!(typed > 0 && summarized >= 512);
    assert_eq!(expected, loaded);
    entry
}

fn trial(tier: &mut Tier, dir: &Path, entry: &CatalogGroupEntry) -> crate::LogRepackStats {
    let queue = Arc::new(
        Queue::new(
            LogRepackPolicy {
                minimum_scans: 32,
                request_cost_bytes: 512,
                minimum_billable_object_bytes: 0,
                retention_horizon: Duration::from_secs(86400),
            },
            tier.config.retirement_grace,
            work(),
            64 << 20,
        )
        .expect("queue"),
    );
    for _ in 0..32 {
        Scan::new(Arc::clone(&queue)).record(tier, 0, entry.payload_bytes, entry.payload_bytes);
    }
    let before = tier.store.stats();
    let start = Instant::now();
    queue.tick(|item| tier.repack(item, &queue, dir));
    let elapsed = start.elapsed().as_micros();
    let after = tier.store.stats();
    let stats = queue.stats();
    eprintln!(
        "repack typed trial elapsed_us={elapsed} heads={} gets={} get_bytes={} puts={} put_bytes={} cas={} deletes={} {stats:?}",
        after.head_requests - before.head_requests,
        after.get_requests - before.get_requests,
        after.get_bytes - before.get_bytes,
        after.put_requests - before.put_requests,
        after.put_bytes - before.put_bytes,
        after.compare_and_swaps - before.compare_and_swaps,
        after.delete_requests - before.delete_requests,
    );
    stats
}

#[test]
fn mixed_summaries_survive_streaming_repack_and_restart() {
    use crate::tier_ingest::decode_tier_ingest_group_with_work_limits;
    let dir = TestDirectory::new("repack-mixed");
    let store = FaultingStore::open(&dir.path.join("objects"));
    let mut tier = open(&store);
    let (source, expected) = prepare_pages(&tier, &dir.path, true);
    let mut index = fs::read(dir.path.join("source.index")).expect("index");
    assert!(index.starts_with(b"SLTQIX5\0"));
    let decode = |bytes: &[u8]| {
        decode_tier_ingest_group_with_work_limits(bytes, &source.blocks, Some(work()))
    };
    decode(&index).expect("all frames");
    let mut reader =
        TierIngestIndexReader::open(std::io::Cursor::new(&index), index.len() as u64, work())
            .expect("stream");
    for block in &source.blocks {
        let item = reader.read_frame(block).expect("frame");
        if block.block_id <= 1 {
            item.summary
                .expect("both summary kinds")
                .validate(&item.frame.index)
                .expect("proof");
        }
    }
    reader.finish().expect("end");
    index[6] = b'4';
    assert!(decode(&index).is_err());
    let mut reader = TierIngestIndexReader::cached(&index, work(), false).expect("old header");
    assert!(reader.read_frame(&source.blocks[0]).is_err());
    tier.publish_group(source).expect("publish");
    let entry = verify_pages(&tier, &expected, b"SLTQIX5\0");
    let outcome = trial(&mut tier, &dir.path, &entry);
    assert_eq!(outcome.published, 1);
    assert!(outcome.group_bytes_saved > 0);
    let replacement = verify_pages(&open(&store), &expected, b"SLTQIX5\0");
    assert!(replacement.block_count < entry.block_count);
}

#[test]
fn repack_current_typed_pages_preserves_summaries_and_restart_after_lost_reply() {
    let dir = TestDirectory::new("repack-typed");
    let store = FaultingStore::open(&dir.path.join("objects"));
    let mut tier = open(&store);
    let expected = publish(&mut tier, &dir.path);
    let entry = verify(&tier, &expected);
    let frontier = TierCheckpoint {
        next_placement_sequence: 131,
        next_offset: 641,
    };
    tier.advance_checkpoint_only(frontier)
        .expect("payload-free progress");
    let mut owner = open(&store);
    let old = tier.read_snapshot();
    let marker = tier.pending_key();
    let limit = tier.config.max_retired_objects;
    tier.config.max_retired_objects = 6;
    let before = tier.store.stats();
    assert_eq!(trial(&mut tier, &dir.path, &entry).skipped, 1);
    assert_eq!(
        tier.store.stats(),
        before,
        "reserve room for the edge writer"
    );
    tier.config.max_retired_objects = limit;
    store.faults.fail_page_put.store(true, Ordering::Relaxed);
    assert_eq!(trial(&mut tier, &dir.path, &entry).failures, 1);
    let released = pending(&store, &tier);
    assert!(released.released);
    assert!(
        store
            .head(&released.target_root_key)
            .expect("cleanup")
            .is_none()
    );
    assert_eq!(verify(&open(&store), &expected), entry);

    store.faults.lose_current_ack.store(true, Ordering::Relaxed);
    store
        .faults
        .fail_current_get_after_compare
        .store(true, Ordering::Relaxed);
    assert_eq!(trial(&mut tier, &dir.path, &entry).failures, 1);
    assert!(store.head(&marker).expect("pending").is_some());
    drop(tier);
    store
        .faults
        .fail_current_get
        .store(false, Ordering::Relaxed);
    let mut recovered = open(&store);
    let committed = pending(&store, &recovered);
    assert!(!committed.released);
    assert_eq!(Some(committed.target_root_key), recovered.current_root_key);
    assert_eq!(recovered.root.generation, 2);
    assert_eq!(recovered.root.next_block_id, old.root.next_block_id);
    assert_eq!(recovered.root.latest_checkpoint, old.root.latest_checkpoint);
    assert_eq!(recovered.durable_checkpoint(), Some(frontier));
    let replacement = verify(&recovered, &expected);
    assert!(replacement.payload_bytes < entry.payload_bytes);
    assert_eq!(verify(&old, &expected), entry);
    assert_eq!(recovered.pending_retired_objects(), 5);
    let protected_until = unix_time_millis() + recovered.config.retirement_grace.as_millis() as u64;
    for retired in &recovered.root.retired_objects {
        assert!(retired.delete_after_unix_millis >= protected_until);
        assert!(
            store
                .head(&retired.object_key)
                .expect("retired key")
                .is_some()
        );
    }
    let before = recovered.store.stats();
    assert_eq!(trial(&mut recovered, &dir.path, &replacement).skipped, 1);
    let after = recovered.store.stats();
    assert_eq!(before.compare_and_swaps, after.compare_and_swaps);
    assert_eq!(before.put_requests, after.put_requests);
    assert_eq!(before.delete_requests, after.delete_requests);
    assert_eq!(recovered.root.generation, 2);
    let next = TierCheckpoint {
        next_placement_sequence: 132,
        next_offset: 642,
    };
    owner.advance_checkpoint_only(next).expect("owner resumes");
    assert_eq!(open(&store).durable_checkpoint(), Some(next));
    assert!(matches!(
        recovered.current_write_base(),
        Err(TelemetryError::StaleCatalog { .. })
    ));
}

#[test]
fn expired_repack_recovery_fences_even_an_in_flight_first_create() {
    for first in [true, false] {
        let dir = TestDirectory::new("log-expiry");
        let store = FaultingStore::open(&dir.path.join("objects"));
        let mut owner = open(&store);
        if !first {
            owner
                .publish_group(group_source(&dir.path, 0, 0, 1_000))
                .expect("seed");
        }
        let old_marker = (!first).then(|| {
            let metadata = store
                .head(&owner.pending_key())
                .expect("head")
                .expect("marker");
            (pending(&store, &owner), metadata.version_token)
        });
        let sequence = u64::from(!first);
        let source = group_source(&dir.path, sequence, sequence * 10, 2_000);
        let old_token = owner.current_version.clone();
        let current = format!("{}/CURRENT", owner.namespace);
        store
            .faults
            .reject_current_compare
            .store(true, Ordering::Relaxed);
        assert!(owner.publish_sealed_group(source.clone(), None).is_err());
        let late_request = owner
            .deferred_selection
            .as_deref()
            .expect("staged")
            .encode()
            .expect("body");
        let mut abandoned = pending(&store, &owner);
        let key = owner.pending_key();
        let active = store.head(&key).expect("head").expect("active");
        // A delayed cleanup must not remove a live successor's sole record.
        if let Some((old, token)) = old_marker {
            owner.complete_transaction(&token);
            assert!(matches!(
                owner.release_transaction(&old, &token),
                Err(TelemetryError::StaleCatalog { .. })
            ));
            assert_eq!(store.head(&key).expect("head").as_ref(), Some(&active));
        }
        // Move just the recorded deadline into the past. The original
        // selection bytes and comparison token remain exactly as dispatched.
        abandoned.reclaim_after_unix_millis = 1;
        let marker = Some(
            store
                .compare_and_swap(
                    &key,
                    Some(&active.version_token),
                    &encode_json(&abandoned, "expired").expect("body"),
                )
                .expect("expire"),
        );
        // Lose the fence response. No exact key may disappear before the
        // conditional selection has definitely been displaced.
        store.faults.lose_current_ack.store(true, Ordering::Relaxed);
        let interrupted = TelemetryObjectTier::open(
            SharedTelemetryObjectStore::new(Arc::new(store.clone())),
            owner.shard_id,
            owner.partition,
            owner.config,
        );
        assert!(matches!(
            interrupted,
            Err(TelemetryError::ObjectStoreUnavailable(_))
        ));
        assert_eq!(store.head(&key).expect("head"), marker);
        for key in &abandoned.owned_objects {
            assert!(store.head(key).expect("staged").is_some());
        }
        // A reader that only understands the original pointer and root
        // decoders must be able to inspect the fenced selection.
        let bytes = store.get(&current, POINTER_READ_LIMIT).expect("CURRENT");
        let legacy: CatalogPointer = decode_json(&bytes, "legacy pointer").expect("legacy pointer");
        legacy.validate().expect("legacy pointer shape");
        let root = store
            .get(&legacy.root_key, legacy.root_bytes)
            .expect("legacy root");
        verify_expected_object(
            &root,
            legacy.root_bytes,
            &legacy.root_checksum,
            "legacy root",
        )
        .expect("legacy checksum");
        let legacy_root: CatalogRoot = decode_json(&root, "legacy root").expect("legacy root");
        legacy_root
            .validate(owner.shard_id, owner.partition)
            .expect("valid legacy root");
        assert_eq!(legacy_root, *owner.root);
        let empty = format!("{}/EMPTY", owner.namespace);
        let empty_control = store.head(&empty).expect("empty control");
        assert_eq!(empty_control.is_some(), first);
        if first {
            assert_eq!(legacy.root_key, empty);
            assert_eq!(legacy_root.generation, 0);
            eprintln!(
                "repack empty fence root_bytes={} pointer_bytes={}",
                legacy.root_bytes,
                bytes.len()
            );
        }
        let mut recovered = open(&store);
        assert_eq!(store.head(&empty).expect("stable anchor"), empty_control);
        assert_eq!(recovered.root.generation, sequence);
        assert!(pending(&store, &recovered).released);
        for key in abandoned.owned_objects {
            assert!(store.head(&key).expect("orphan").is_none());
        }
        let fence = recovered.current_version.clone();
        assert!(fence.is_some() && fence != old_token);
        // Deliver the actual candidate bytes with the original precondition
        // only after the competing recoverer has reclaimed every staged key.
        assert!(matches!(
            store.compare_and_swap(&current, old_token.as_deref(), &late_request),
            Err(TelemetryError::StaleCatalog { .. })
        ));
        assert_eq!(open(&store).root.generation, sequence);
        // Rewriting an identical body would preserve LocalObjectStore's token.
        recovered.fence_expired_signal().expect("second fence");
        assert_ne!(fence, recovered.current_version);
        assert!(
            owner
                .publish_sealed_group(source, None)
                .expect("restage")
                .is_some()
        );
        let cold = discover(&store);
        assert_eq!(cold.root.generation, sequence + 1);
        assert_eq!(
            cold.candidate_groups(TierQueryRange::default())
                .expect("groups")
                .len(),
            sequence as usize + 1
        );
    }
}

#[test]
fn repack_expired_log_stage_never_issues_a_new_selection() {
    let dir = TestDirectory::new("log-stage-expiry");
    let store = FaultingStore::open(&dir.path.join("objects"));
    let mut owner = open(&store);
    owner.config.transaction_lease = Duration::from_nanos(1);
    // The millisecond deadline is already expired when the final PUT ends.
    assert!(matches!(
        owner.publish_sealed_group(group_source(&dir.path, 0, 0, 1_000), None),
        Err(TelemetryError::ObjectStoreUnavailable(_))
    ));
    let released = pending(&store, &owner);
    assert!(released.released);
    assert!(
        store
            .head(&released.target_root_key)
            .expect("root")
            .is_none()
    );
    assert!(
        store
            .head(&format!("{}/CURRENT", owner.namespace))
            .expect("head")
            .is_none()
    );
    assert!(owner.deferred_selection.is_none());
    assert_eq!(owner.store.stats().delete_requests, 5);
    assert_eq!(open(&store).root.generation, 0);
}

#[test]
fn repack_edge_publication_reuses_the_checked_marker_version() {
    let dir = TestDirectory::new("repack-marker-cost");
    let store = FaultingStore::open(&dir.path.join("objects"));
    let mut owner = open(&store);
    let mut heads = [0; 3];
    for (i, count) in heads.iter_mut().enumerate() {
        let before = owner.store.stats();
        if i < 2 {
            let seq = i as u64;
            owner
                .publish_group(group_source(&dir.path, seq, seq * 10, (seq + 1) * 1000))
                .expect("append");
        } else {
            let report = owner.retain_since_timestamp(1500).expect("retention");
            assert_eq!(report.retired_groups, 1);
        }
        let after = owner.store.stats();
        assert_eq!(after.compare_and_swaps - before.compare_and_swaps, 2);
        *count = after.head_requests - before.head_requests;
    }
    let cold = discover(&store);
    assert_eq!(cold.durable_checkpoint(), owner.durable_checkpoint());
    assert_eq!(cold.root.generation, 3);
    // CURRENT is checked before staging and under the marker claim. Only
    // one PENDING probe is needed, including the initial absent case.
    assert_eq!(heads, [3, 3, 3]);
}

#[test]
fn repack_cannot_claim_a_superseded_marker_after_an_edge_append() {
    let dir = TestDirectory::new("repack-marker-claim");
    let store = FaultingStore::open(&dir.path.join("objects"));
    let mut owner = open(&store);
    owner
        .publish_group(group_source(&dir.path, 0, 0, 1_000))
        .expect("seed");
    let mut reader = discover(&store);
    let key = reader.pending_key();
    let old = store.head(&key).expect("head").expect("seed marker");
    let inspected = reader.maintenance_marker(old).expect("settled marker");
    assert!(inspected.is_some());

    owner
        .publish_group(group_source(&dir.path, 1, 10, 2_000))
        .expect("edge append");
    let selected = store.head(&key).expect("head").expect("new marker");
    let mut delayed = pending(&store, &owner);
    delayed.reclaim_after_unix_millis += 1;
    let before = reader.store.stats();
    assert!(matches!(
        reader.begin_transaction(&delayed, None, inspected),
        Err(TelemetryError::StaleCatalog { .. })
    ));
    let after = reader.store.stats();
    assert_eq!(after.head_requests, before.head_requests);
    assert_eq!(after.put_requests, before.put_requests);
    assert_eq!(after.compare_and_swaps - before.compare_and_swaps, 1);
    assert_eq!(store.head(&key).expect("head"), Some(selected));
    assert_eq!(
        discover(&store).durable_checkpoint(),
        owner.durable_checkpoint()
    );
}

#[test]
fn repack_of_a_confirmed_but_unacknowledged_sealed_prefix_allows_one_retry() {
    let dir = TestDirectory::new("repack-sealed");
    let store = FaultingStore::open(&dir.path.join("objects"));
    let mut owner = open(&store);
    let (source, expected) = prepare(&owner, &dir.path);
    store.faults.lose_current_ack.store(true, Ordering::Relaxed);
    store
        .faults
        .fail_current_get_after_compare
        .store(true, Ordering::Relaxed);
    assert!(owner.publish_sealed_group(source.clone(), None).is_err());
    store
        .faults
        .fail_current_get
        .store(false, Ordering::Relaxed);
    let mut maintenance = discover(&store);
    let original = verify(&maintenance, &expected);
    assert_eq!(trial(&mut maintenance, &dir.path, &original).published, 1);
    let before = owner.store.stats();
    assert!(
        owner
            .publish_sealed_group(source, None)
            .expect("confirm")
            .is_none()
    );
    let after = owner.store.stats();
    assert_eq!(before.compare_and_swaps, after.compare_and_swaps);
    assert_eq!(before.put_requests, after.put_requests);
    assert_eq!(owner.current_root_key, maintenance.current_root_key);
    assert_eq!(
        verify(&owner, &expected),
        verify(&discover(&store), &expected)
    );
    let next = next_group(&owner, &dir.path);
    owner
        .publish_sealed_group(next.clone(), None)
        .expect("new edge prefix");
    let cold = discover(&store);
    assert_eq!(cold.durable_checkpoint(), Some(next.checkpoint));
    let groups = cold
        .candidate_groups(TierQueryRange::default())
        .expect("groups");
    assert_eq!(groups.len(), 2);
    assert_eq!(
        (
            groups[0].first_offset,
            groups[0].last_offset,
            groups[1].first_offset
        ),
        (0, 639, 640)
    );
}

#[test]
fn repack_reader_opens_during_staging_and_byte_retention_uses_new_sizes() {
    let dir = TestDirectory::new("repack-retention");
    let store = FaultingStore::open(&dir.path.join("objects"));
    let mut owner = open(&store);
    let expected = publish(&mut owner, &dir.path);
    let entry = verify(&owner, &expected);
    let mut maintenance = discover(&store);
    store
        .faults
        .reject_current_compare
        .store(true, Ordering::Relaxed);
    assert_eq!(trial(&mut maintenance, &dir.path, &entry).stale, 1);
    let marker = pending(&store, &maintenance);
    assert!(marker.reclaim_after_unix_millis > unix_time_millis());
    let detached = discover(&store);
    assert_eq!(verify(&detached, &expected), entry);
    let mut competing = discover(&store);
    let before = competing.store.stats();
    assert_eq!(trial(&mut competing, &dir.path, &entry).skipped, 1);
    let during = competing.store.stats();
    assert_eq!(before.compare_and_swaps, during.compare_and_swaps);
    assert_eq!(before.put_requests, during.put_requests);
    assert_eq!(before.delete_requests, during.delete_requests);
    assert_eq!(pending(&store, &maintenance), marker);
    let key = format!("{}/CURRENT", owner.namespace);
    let staged = maintenance
        .deferred_selection
        .as_deref()
        .expect("staged")
        .encode()
        .expect("body");
    store
        .compare_and_swap(&key, owner.current_version.as_deref(), &staged)
        .expect("late selection");
    assert_eq!(trial(&mut competing, &dir.path, &entry).stale, 1);
    let after = competing.store.stats();
    assert_eq!(after.get_requests, during.get_requests);
    assert_eq!(after.compare_and_swaps, during.compare_and_swaps);
    assert_eq!(after.put_requests, during.put_requests);
    assert_eq!(after.delete_requests, during.delete_requests);
    assert_eq!(verify(&detached, &expected), entry);
    assert!(verify(&discover(&store), &expected).payload_bytes < entry.payload_bytes);

    let dir = TestDirectory::new("repack-byte-cap");
    let store = FaultingStore::open(&dir.path.join("objects"));
    let mut owner = open(&store);
    let expected = publish(&mut owner, &dir.path);
    let old = verify(&owner, &expected);
    owner
        .publish_group(next_group(&owner, &dir.path))
        .expect("second group");
    let mut maintenance = discover(&store);
    assert_eq!(trial(&mut maintenance, &dir.path, &old).published, 1);
    let groups = maintenance
        .candidate_groups(TierQueryRange::default())
        .expect("groups");
    let new_total = groups.iter().map(|entry| entry.payload_bytes).sum::<u64>();
    assert!(new_total < old.payload_bytes);
    assert_eq!(
        owner
            .retain_to_payload_bytes(new_total)
            .expect("retention")
            .retired_groups,
        0
    );
    assert_eq!(
        discover(&store)
            .candidate_groups(TierQueryRange::default())
            .expect("groups"),
        groups
    );
}

#[test]
fn repack_recovery_keeps_both_versions_admitted_until_the_fence_settles() {
    use crate::tier::catalog_recovery_publication::{
        CatalogPublicationBudget, CatalogRecoveryReservation, RecoveryCharge,
    };
    let shape = |retained| RecoveryCharge {
        retained,
        scratch: 128,
    };
    for late_commit in [false, true] {
        let budget = Arc::new(CatalogPublicationBudget::new(4096, 0));
        let mut reservation =
            CatalogRecoveryReservation::new(budget, shape(512)).expect("selected");
        reservation.reserve(shape(2048), None).expect("candidate");
        reservation.reserve_fence(shape(1024)).expect("fence");
        let allowance = reservation.read_budget().expect("allowance");
        assert!(allowance.check(2048, "candidate").is_ok());
        assert!(allowance.check(2049, "candidate").is_err());
        reservation.settle(late_commit).expect("settle");
        let allowance = reservation.read_budget().expect("settled");
        let remaining = if late_commit { 2048 } else { 3072 };
        assert!(allowance.check(remaining, "selected").is_ok());
        assert!(allowance.check(remaining + 1, "selected").is_err());
    }
}

#[test]
fn repack_rejects_unbudgeted_remote_roots_and_invalid_empty_fences() {
    let dir = TestDirectory::new("repack-remote-limit");
    let store = FaultingStore::open(&dir.path.join("objects"));
    let mut owner = open(&store);
    owner
        .publish_group(group_source(&dir.path, 0, 0, 1_000))
        .expect("seed");
    let mut reader = discover(&store);
    let key = format!("{}/CURRENT", owner.namespace);
    let mut selection: CatalogSelection = decode_json(
        &store.get(&key, POINTER_READ_LIMIT).expect("pointer"),
        "pointer",
    )
    .expect("selection");
    selection.repacked = true;
    selection.pointer.root_bytes = 1 << 20;
    let forged = store
        .compare_and_swap(
            &key,
            owner.current_version.as_deref(),
            &selection.encode().expect("body"),
        )
        .expect("advertise oversized root");
    let before = reader.store.stats();
    assert!(matches!(
        reader.current_write_base(),
        Err(TelemetryError::InvalidConfiguration(_))
    ));
    assert_eq!(reader.store.stats().get_requests - before.get_requests, 1);
    assert_eq!(owner.current_version, reader.current_version);
    let (mut invalid, _) =
        CatalogSelection::empty_fence(owner.shard_id, owner.partition, owner.transaction_id(0))
            .expect("empty root");
    invalid.checkpoint_override = owner.durable_checkpoint();
    store
        .compare_and_swap(
            &key,
            Some(&forged.version_token),
            &invalid.encode().expect("body"),
        )
        .expect("advertise invalid fence");
    assert!(matches!(
        reader.current_write_base(),
        Err(TelemetryError::CorruptTier(_))
    ));
    assert_eq!(owner.current_version, reader.current_version);
}

#[test]
fn repacker_wins_before_the_owned_claim_or_after_an_unobserved_release() {
    for lost_release in [false, true] {
        let dir = TestDirectory::new("repack-pending");
        let store = FaultingStore::open(&dir.path.join("objects"));
        let mut owner = open(&store);
        let expected = publish(&mut owner, &dir.path);
        let key = owner.pending_key();
        let token = || {
            store
                .head(&key)
                .expect("head")
                .expect("present")
                .version_token
        };
        let prior = token();
        let claim = super::signal_selection::owned_candidate(&owner);
        if lost_release {
            let marker = owner
                .begin_transaction(&claim, None, Some(prior.clone()))
                .expect("claim");
            owner
                .release_marker(&claim, Some(&marker))
                .expect("release installed but reply lost");
        }
        let mut maintenance = discover(&store);
        let original = verify(&maintenance, &expected);
        assert_eq!(trial(&mut maintenance, &dir.path, &original).published, 1);
        let winner = token();
        assert_ne!(winner, prior);
        if !lost_release {
            assert!(owner.begin_transaction(&claim, None, Some(prior)).is_err());
        }
        owner
            .reconcile_owned_stage()
            .expect("successor fenced claim");
        assert!(owner.owned_stage.is_none());
        assert_eq!(token(), winner);
        assert_eq!(owner.unsettled_stages, 0);
        let next = next_group(&owner, &dir.path);
        let checkpoint = next.checkpoint;
        owner
            .publish_sealed_group(next, None)
            .expect("fresh edge append");
        assert_eq!(discover(&store).durable_checkpoint(), Some(checkpoint));
    }
}
