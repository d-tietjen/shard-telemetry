//! Hold a real immutable file create between staging and catalog selection.
//! Tests coordinate with explicit receipts rather than sleeping for uploads.

use super::tests::{TempDir, durable_append, payload};
use super::*;
use crate::storage_format::DataDirectoryLease;
use crate::{LocalObjectStore, TelemetryObjectStore};
use shard_stream_core::LogicalPartitionId;
use shard_stream_engine::{DurableSinkConfig, DurableSinkOptions, StreamEngine, TopicConfig};
use shard_stream_protocol::{AppendRequest, Durability};
use std::ops::Range;
use std::path::Path;
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::{Duration, Instant};

pub(super) mod owners;

const LIMIT: Duration = Duration::from_secs(10);

struct HeldFile {
    key: String,
    bytes: u64,
    release: SyncSender<bool>,
}

struct Delayed {
    store: LocalObjectStore,
    files: SyncSender<HeldFile>,
    lose_selection: AtomicU8,
}

impl TelemetryObjectStore for Delayed {
    fn put_bytes_if_absent(&self, key: &str, bytes: &[u8]) -> TelemetryResult<ObjectMetadata> {
        self.store.put_bytes_if_absent(key, bytes)
    }

    fn put_file_if_absent(&self, key: &str, path: &Path) -> TelemetryResult<ObjectMetadata> {
        let meta = self.store.put_file_if_absent(key, path)?;
        if path.ends_with("payload.pack") {
            assert!(
                thread::current()
                    .name()
                    .is_some_and(|name| name.starts_with("shard-telemetry-publish-"))
            );
            let (release, outcome) = sync_channel(1);
            self.files
                .send(HeldFile {
                    key: key.to_owned(),
                    bytes: meta.bytes,
                    release,
                })
                .expect("notify test");
            if !outcome.recv_timeout(LIMIT).unwrap_or(false) {
                return Err(TelemetryError::ObjectStoreUnavailable(
                    "file written but response lost".into(),
                ));
            }
        }
        Ok(meta)
    }

    fn get(&self, key: &str, max_bytes: u64) -> TelemetryResult<Vec<u8>> {
        self.store.get(key, max_bytes)
    }

    fn get_range(&self, key: &str, range: Range<u64>) -> TelemetryResult<Vec<u8>> {
        self.store.get_range(key, range)
    }

    fn head(&self, key: &str) -> TelemetryResult<Option<ObjectMetadata>> {
        if key.ends_with("/CURRENT")
            && self
                .lose_selection
                .compare_exchange(2, 3, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
        {
            return Err(TelemetryError::ObjectStoreUnavailable(
                "readback interrupted".into(),
            ));
        }
        self.store.head(key)
    }

    fn delete(&self, key: &str) -> TelemetryResult<()> {
        self.store.delete(key)
    }

    fn compare_and_swap(
        &self,
        key: &str,
        expected: Option<&str>,
        bytes: &[u8],
    ) -> TelemetryResult<ObjectMetadata> {
        let selected = self.store.compare_and_swap(key, expected, bytes)?;
        if key.ends_with("/CURRENT")
            && self
                .lose_selection
                .compare_exchange(1, 2, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
        {
            return Err(TelemetryError::ObjectStoreUnavailable(
                "selection response lost".into(),
            ));
        }
        Ok(selected)
    }
}

fn partition(id: u32) -> TopicPartition {
    TopicPartition::new(crate::LOGS_TOPIC_ID, LogicalPartitionId::new(id))
}

fn fixture(directory: &TempDir, target: u64) -> (OtlpSinkConfig, Receiver<HeldFile>) {
    selection_fixture(directory, target, false)
}

fn selection_fixture(
    directory: &TempDir,
    target: u64,
    lose: bool,
) -> (OtlpSinkConfig, Receiver<HeldFile>) {
    let (files, receiver) = sync_channel(4);
    let store = Arc::new(Delayed {
        lose_selection: AtomicU8::new(u8::from(lose)),
        store: LocalObjectStore::open(directory.0.join("objects")).expect("objects"),
        files,
    });
    let mut config = OtlpSinkConfig {
        object_tier: Some(SinkObjectTierConfig {
            store: SharedTelemetryObjectStore::new(store),
            spool_directory: directory.0.join("spool"),
            control_cache_directory: directory.0.join("control"),
            payload_cache_directory: directory.0.join("payload"),
            partitions: (0..4).map(partition).collect(),
            tier: ObjectTierConfig {
                target_group_payload_bytes: target,
                log_seal_interval: Duration::from_secs(60),
                ..Default::default()
            },
            control_cache: SsdCacheConfig::default(),
            payload_cache: SsdCacheConfig::default(),
            warm_local_cache_on_publish: false,
        }),
        ..Default::default()
    };
    for signal in [
        &mut config.signals.logs,
        &mut config.signals.traces,
        &mut config.signals.metrics,
    ] {
        signal.logical_partitions = std::num::NonZeroU16::new(4).expect("four");
        signal.physical_stripes = std::num::NonZeroU16::new(2).expect("two");
    }
    (config, receiver)
}

fn factory(config: OtlpSinkConfig, workers: usize) -> TelemetrySinkFactory {
    TelemetrySinkFactory::new([ShardId::new(0), ShardId::new(1)], config)
        .expect("open factory")
        .with_background_publication(workers, 4 << 20, 2 << 20, None)
        .expect("shared pool")
}

fn submit(
    sink: &Arc<dyn DurableAppendSink>,
    shard: u32,
    id: u32,
) -> Receiver<EngineResult<DurableSinkApply>> {
    let (mut append, expected, next) = durable_append(partition(id), payload(), u128::from(id) + 1);
    append.physical_shard_id = ShardId::new(shard);
    let sink = Arc::clone(sink);
    let (sender, done) = sync_channel(1);
    thread::spawn(move || {
        let _ = sender.send(sink.apply(expected, &[append], next));
    });
    done
}

fn applied(done: Receiver<EngineResult<DurableSinkApply>>) {
    assert_eq!(
        done.recv_timeout(LIMIT)
            .expect("owner responds")
            .expect("apply"),
        DurableSinkApply::Applied
    );
}

fn exact(service: &TelemetryService, id: u32) {
    let rows = service
        .query_all(&LogQuery::new(partition(id)))
        .expect("query during publication");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].record.message.as_ref(), "sink message");
    assert_eq!(rows[0].record.record_ref.offset.get(), 0);
    assert_eq!(rows[0].record.record_ref.topic_partition, partition(id));
}

fn offsets(service: &TelemetryService) -> Vec<u64> {
    let mut offsets = service
        .query_all(&LogQuery::new(partition(0)))
        .expect("read offsets")
        .into_iter()
        .map(|row| row.record.record_ref.offset.get())
        .collect::<Vec<_>>();
    offsets.sort_unstable();
    offsets
}

// Enqueue synchronously so the following commands are observably behind this
// offset before the test releases any publication.
fn enqueue_offset(
    service: &TelemetryService,
    offset: u64,
) -> Receiver<EngineResult<DurableSinkApply>> {
    let (mut append, mut expected, mut next) =
        durable_append(partition(0), payload(), u128::from(offset) + 1);
    expected.next_offset = LogicalOffset::new(offset);
    expected.next_placement_sequence = shard_stream_core::PlacementSequence::new(offset + 1);
    append.reservation.first_offset = expected.next_offset;
    append.reservation.last_offset = expected.next_offset;
    append.reservation.placement.sequence = expected.next_placement_sequence;
    next.next_offset = LogicalOffset::new(offset + 1);
    next.next_placement_sequence = shard_stream_core::PlacementSequence::new(offset + 2);
    let (response, done) = sync_channel(1);
    service
        .worker_sender(ShardId::new(0))
        .expect("owner")
        .send(SinkCommand::Apply(SinkApplyCommand {
            expected,
            next,
            appends: vec![append],
            response,
        }))
        .expect("queue offset");
    done
}

#[test]
fn busy_partition_waits_in_order_while_other_writes_and_reads_progress() {
    let directory = TempDir::new("publisher-queue-order");
    let (mut config, files) = fixture(&directory, 1);
    config.queue_slots = 3;
    {
        let factory = factory(config.clone(), 2);
        let sink = factory.open_shard(ShardId::new(0)).expect("owner");
        let service = factory.service();
        let first = submit(&sink, 0, 0);
        let held = files.recv_timeout(LIMIT).expect("held first upload");
        let second = enqueue_offset(&service, 1);
        let third = enqueue_offset(&service, 2);
        let other = submit(&sink, 0, 1);
        let fast = files.recv_timeout(LIMIT).expect("independent upload");
        fast.release.send(true).expect("select other root");
        applied(other);
        exact(&service, 0);
        exact(&service, 1);
        for reply in [&first, &second, &third] {
            assert!(matches!(
                reply.try_recv(),
                Err(std::sync::mpsc::TryRecvError::Empty)
            ));
        }
        assert!(
            factory
                .load_checkpoint(partition(0))
                .expect("held")
                .is_none()
        );
        held.release.send(true).expect("resume");
        applied(first);
        for (offset, reply) in [(1, second), (2, third)] {
            let file = files.recv_timeout(LIMIT).expect("next offset");
            assert!(file.key.contains(&format!("/groups/{offset:020}/")));
            file.release.send(true).expect("publish");
            applied(reply);
        }
        service.flush_object_tier().expect("drain");
        let stats = service.publication_stats().expect("usage");
        assert_eq!(
            (stats.published_groups, stats.backpressure, stats.failures),
            (4, 0, 0)
        );
        assert_eq!(
            (stats.jobs, stats.payload_bytes, stats.handoff_bytes),
            (0, 0, 0)
        );
    }
    let reader = factory(config, 1);
    let _sink = reader.open_shard(ShardId::new(0)).expect("resume");
    assert_eq!(offsets(&reader.service()), [0, 1, 2]);
    assert_eq!(
        reader
            .load_checkpoint(partition(0))
            .expect("load")
            .expect("published")
            .next_offset
            .get(),
        3
    );
    exact(&reader.service(), 1);
}

#[test]
fn background_publication_keeps_reads_live_and_commits_independent_partitions_out_of_order() {
    let directory = TempDir::new("publisher-order");
    let (config, files) = fixture(&directory, 1);
    {
        let factory = factory(config.clone(), 2);
        let service = factory.service();
        let sink = factory.open_shard(ShardId::new(0)).expect("owner");
        let first = submit(&sink, 0, 0);
        let slow = files.recv_timeout(LIMIT).expect("first body");
        assert!(first.try_recv().is_err());
        assert!(
            factory
                .load_checkpoint(partition(0))
                .expect("frontier")
                .is_none()
        );
        exact(&service, 0);
        let second = submit(&sink, 0, 1);
        let fast = files
            .recv_timeout(LIMIT)
            .expect("the same owner dispatched another partition");
        assert_ne!(fast.key, slow.key);
        fast.release.send(true).expect("fast write");
        applied(second);
        exact(&service, 1);
        assert!(first.try_recv().is_err());
        let retained = service
            .retained_payload_bytes()
            .expect("first is still resident");
        assert!(retained > 0);
        slow.release
            .send(false)
            .expect("lose the response after writing a file");
        assert!(matches!(first.recv_timeout(LIMIT), Ok(Err(_))));
        assert_eq!(
            service.retained_payload_bytes().expect("retry is resident"),
            retained
        );
        assert!(
            factory
                .load_checkpoint(partition(0))
                .expect("no advance")
                .is_none()
        );
        exact(&service, 0);
        let retry = submit(&sink, 0, 0);
        let repeated = files.recv_timeout(LIMIT).expect("retry");
        assert_eq!(repeated.bytes, slow.bytes);
        let duplicate = enqueue_offset(&service, 0);
        repeated.release.send(true).expect("retry release");
        applied(retry);
        assert!(matches!(duplicate.recv_timeout(LIMIT),
            Ok(Ok(DurableSinkApply::CheckpointConflict(actual))) if actual.next_offset.get() == 1));
        assert_eq!(service.retained_payload_bytes().expect("released"), 0);
        let stats = service.publication_stats().expect("usage");
        assert_eq!(
            (
                stats.jobs,
                stats.peak_jobs,
                stats.published_groups,
                stats.failures
            ),
            (0, 2, 2, 1)
        );
        eprintln!(
            "reverse completion {stats:?}, retried file bytes {}",
            repeated.bytes
        );
    }
    let reopened = factory(config, 1);
    let _sink = reopened.open_shard(ShardId::new(0)).expect("reopen");
    for id in [0, 1] {
        exact(&reopened.service(), id);
        assert_eq!(
            reopened
                .load_checkpoint(partition(id))
                .expect("load")
                .expect("durable")
                .next_offset
                .get(),
            1
        );
    }
}

#[test]
fn cache_fill_never_adds_store_operations_to_publication() {
    let mut calls = None;
    for (warm, full) in [(false, false), (true, false), (true, true)] {
        let directory = TempDir::new("publisher-write-through");
        let (mut config, files) = fixture(&directory, 1);
        let tier = config.object_tier.as_mut().expect("tier");
        tier.warm_local_cache_on_publish = warm;
        if full {
            tier.control_cache.max_bytes = 1;
            tier.payload_cache.max_bytes = 1;
        }
        let factory = factory(config, 1);
        let service = factory.service();
        let sink = factory.open_shard(ShardId::new(0)).expect("owner");
        let done = submit(&sink, 0, 0);
        let held = files.recv_timeout(LIMIT).expect("upload");
        let pending = service.object_tier_cache_stats().expect("cache");
        assert_eq!((pending.control.entries, pending.payload.entries), (0, 0));
        held.release.send(true).expect("resume");
        applied(done);
        let stats = service.object_store_stats().expect("store");
        let reads = (
            stats.head_requests,
            stats.get_requests,
            stats.range_requests,
        );
        assert_eq!(stats.range_requests, 0);
        assert_eq!(*calls.get_or_insert(reads), reads, "only required reads");
        let filled = service.object_tier_cache_stats().expect("cache");
        let expected = if warm && !full { (3, 1) } else { (0, 0) };
        assert_eq!((filled.control.entries, filled.payload.entries), expected);
        assert_eq!(
            filled.control.memory_used_bytes + filled.payload.memory_used_bytes,
            0
        );
        exact(&service, 0);
        let after = service.object_store_stats().expect("store");
        assert_eq!(after.range_requests == 0, warm && !full);
    }
}

#[test]
fn background_publication_caps_pending_work_across_shards_and_drains() {
    let directory = TempDir::new("publisher-capacity");
    let (mut config, files) = fixture(&directory, 1);
    config
        .object_tier
        .as_mut()
        .expect("tier")
        .warm_local_cache_on_publish = true;
    let factory = factory(config, 1);
    let a = factory.open_shard(ShardId::new(0)).expect("first owner");
    let b = factory.open_shard(ShardId::new(1)).expect("second owner");
    let service = factory.service();
    let first = submit(&a, 0, 0);
    let held = files.recv_timeout(LIMIT).expect("occupied worker");
    let second = submit(&b, 1, 1);
    let start = Instant::now();
    while service.publication_stats().expect("usage").jobs != 2 {
        assert!(start.elapsed() < LIMIT);
        thread::yield_now();
    }
    for _ in 0..4 {
        assert!(matches!(
            submit(&a, 0, 2).recv_timeout(LIMIT),
            Ok(Err(EngineError::DurableSinkUnavailable(_)))
        ));
    }
    let stats = service.publication_stats().expect("saturated");
    assert_eq!(
        (stats.max_jobs, stats.peak_jobs, stats.backpressure),
        (2, 2, 4)
    );
    assert!(stats.peak_payload_bytes <= stats.max_payload_bytes);
    assert!(stats.peak_handoff_bytes <= stats.max_handoff_bytes);
    assert!(second.try_recv().is_err());
    held.release.send(true).expect("restart remote writes");
    applied(first);
    let skipped = service.object_tier_cache_stats().expect("cache");
    assert_eq!((skipped.control.entries, skipped.payload.entries), (0, 0));
    files
        .recv_timeout(LIMIT)
        .expect("queued upload")
        .release
        .send(true)
        .expect("second");
    applied(second);
    let third = submit(&a, 0, 2);
    files
        .recv_timeout(LIMIT)
        .expect("retry")
        .release
        .send(true)
        .expect("retry");
    applied(third);
    service.flush_object_tier().expect("drain");
    for id in 0..3 {
        exact(&service, id);
    }
    let stats = service.publication_stats().expect("drained");
    assert_eq!(
        (
            stats.jobs,
            stats.handoff_bytes,
            stats.payload_bytes,
            stats.published_groups
        ),
        (0, 0, 0, 3)
    );
    eprintln!("saturation {stats:?}");
}

#[test]
fn background_publication_seals_a_quiet_partition_without_a_second_append() {
    let directory = TempDir::new("publisher-timer");
    let (mut config, files) = fixture(&directory, 1024 * 1024);
    config
        .object_tier
        .as_mut()
        .expect("tier")
        .tier
        .log_seal_interval = Duration::from_millis(20);
    let factory = factory(config, 1);
    let service = factory.service();
    let sink = factory.open_shard(ShardId::new(0)).expect("sink");
    applied(submit(&sink, 0, 0));
    let held = files.recv_timeout(LIMIT).expect("quiet timer fired");
    exact(&service, 0);
    let (sender, drained) = sync_channel(1);
    let flush = service.clone();
    let join = thread::spawn(move || sender.send(flush.flush_object_tier()));
    assert!(drained.recv_timeout(Duration::from_millis(30)).is_err());
    held.release.send(true).expect("select root");
    drained
        .recv_timeout(LIMIT)
        .expect("flush response")
        .expect("flush");
    join.join().expect("join").expect("sent");
    assert_eq!(service.retained_payload_bytes().expect("retired"), 0);
    exact(&service, 0);
}

#[test]
fn background_publication_preserves_quiet_selection_across_a_new_append() {
    let dir = TempDir::new("publisher-quiet-retry");
    let (mut config, files) = selection_fixture(&dir, 1 << 20, true);
    config
        .object_tier
        .as_mut()
        .expect("tier")
        .tier
        .log_seal_interval = Duration::from_millis(30);
    let factory = TelemetrySinkFactory::new([ShardId::new(0)], config.clone())
        .expect("factory")
        .with_background_publication(1, 4 << 20, 4 << 20, None)
        .expect("publisher");
    let service = factory.service();
    let sink = factory.open_shard(ShardId::new(0)).expect("owner");
    applied(submit(&sink, 0, 0));
    files
        .recv_timeout(LIMIT)
        .expect("quiet seal")
        .release
        .send(true)
        .expect("upload");
    let start = Instant::now();
    while service.publication_stats().expect("stats").failures == 0 {
        assert!(start.elapsed() < LIMIT);
        thread::sleep(Duration::from_millis(2));
    }
    exact(&service, 0);
    let expected = factory
        .load_checkpoint(partition(0))
        .expect("load")
        .expect("first");
    let (mut append, _, mut next) = durable_append(partition(0), payload(), 2);
    append.reservation.first_offset = expected.next_offset;
    append.reservation.last_offset = expected.next_offset;
    append.reservation.placement.sequence = expected.next_placement_sequence;
    next.next_offset = LogicalOffset::new(2);
    next.next_placement_sequence = shard_stream_core::PlacementSequence::new(3);
    assert_eq!(
        sink.apply(expected, &[append], next).expect("new row"),
        DurableSinkApply::Applied
    );
    let flush = service.clone();
    let waiter = thread::spawn(move || flush.flush_object_tier());
    let suffix = files.recv_timeout(LIMIT).expect("new row only");
    assert!(suffix.key.contains("/groups/00000000000000000001/"));
    suffix.release.send(true).expect("release");
    waiter.join().expect("joined").expect("flush");
    assert_eq!(service.retained_payload_bytes().expect("retired"), 0);
    drop(sink);
    drop(service);
    drop(factory);
    let reader = TelemetrySinkFactory::new([ShardId::new(0)], config).expect("reopen");
    let _sink = reader.open_shard(ShardId::new(0)).expect("reader");
    assert_eq!(offsets(&reader.service()), [0, 1]);
}

#[test]
fn background_publication_splits_a_crossing_append_before_admission() {
    let dir = TempDir::new("publisher-split");
    let encoded = payload();
    let envelope = TelemetryEnvelope::decode_view(&encoded).expect("envelope");
    let frames = crate::ingest_pack::decode_indexed_ingest_frames(
        Bytes::copy_from_slice(envelope.payload),
        None,
        1,
    )
    .expect("frames");
    let bytes: u64 = frames
        .iter()
        .map(|frame| frame.compressed.len() as u64)
        .sum();
    let cap = bytes + bytes / 2;
    let (mut config, files) = fixture(&dir, cap);
    config
        .object_tier
        .as_mut()
        .expect("tier")
        .tier
        .max_group_payload_bytes = cap;
    let factory = TelemetrySinkFactory::new([ShardId::new(0)], config.clone())
        .expect("factory")
        .with_background_publication(1, 4 << 20, cap, None)
        .expect("publisher");
    let service = factory.service();
    let sink = factory.open_shard(ShardId::new(0)).expect("owner");
    applied(submit(&sink, 0, 0));
    let expected = factory
        .load_checkpoint(partition(0))
        .expect("load")
        .expect("checkpoint");
    let (mut append, _, mut next) = durable_append(partition(0), encoded, 2);
    append.reservation.first_offset = expected.next_offset;
    append.reservation.last_offset = expected.next_offset;
    append.reservation.placement.sequence = expected.next_placement_sequence;
    next.next_offset = LogicalOffset::new(2);
    next.next_placement_sequence = shard_stream_core::PlacementSequence::new(3);
    for success in [false, true] {
        let attempt = append.clone();
        let writer = Arc::clone(&sink);
        let result = thread::spawn(move || writer.apply(expected, &[attempt], next));
        let held = files
            .recv_timeout(LIMIT)
            .expect("only the first prefix is submitted");
        let stats = service.publication_stats().expect("stats");
        assert_eq!(stats.payload_bytes, bytes);
        assert_eq!(
            service
                .retained_payload_bytes()
                .expect("full resident payload"),
            2 * bytes
        );
        assert_eq!(
            service
                .query_all(&LogQuery::new(partition(0)))
                .expect("both visible")
                .len(),
            2
        );
        held.release.send(success).expect("file response");
        assert_eq!(result.join().expect("join").is_ok(), success);
    }
    assert_eq!(service.retained_payload_bytes().expect("suffix"), bytes);
    let flush = service.clone();
    let waiter = thread::spawn(move || flush.flush_object_tier());
    files
        .recv_timeout(LIMIT)
        .expect("flush suffix")
        .release
        .send(true)
        .expect("finish suffix");
    assert_eq!(waiter.join().expect("join").expect("flushed"), 1);
    assert_eq!(service.retained_payload_bytes().expect("drained"), 0);
    drop(sink);
    drop(service);
    drop(factory);
    let reopened = TelemetrySinkFactory::new([ShardId::new(0)], config).expect("reopen");
    let _sink = reopened.open_shard(ShardId::new(0)).expect("open");
    let rows = reopened
        .service()
        .query_all(&LogQuery::new(partition(0)))
        .expect("committed records");
    let mut offsets = rows
        .iter()
        .map(|row| row.record.record_ref.offset.get())
        .collect::<Vec<_>>();
    offsets.sort_unstable();
    assert_eq!(offsets, [0, 1]);
}

fn wal_writer(dir: &TempDir, config: OtlpSinkConfig) -> (StreamEngine, TelemetryService) {
    let lock = Arc::new(DataDirectoryLease::acquire(&dir.0).expect("lease"));
    let engine_config = super::tests::engine_config(&dir.0.join("stream"));
    let factory = TelemetrySinkFactory::new(engine_config.shard_ids(), config)
        .expect("factory")
        .with_background_publication(2, 8 << 20, 8 << 20, Some(lock))
        .expect("publisher");
    let service = factory.service();
    let options = DurableSinkOptions {
        worker_count: 3,
        ..Default::default()
    };
    let engine = StreamEngine::open_with_durable_sink(
        engine_config,
        DurableSinkConfig::new(Arc::new(factory)).with_options(options),
    )
    .expect("engine");
    engine
        .create_topic(TopicConfig {
            topic_id: crate::LOGS_TOPIC_ID,
            partitions: 4,
            shards: None,
        })
        .expect("topic");
    (engine, service)
}

fn request(id: u32, request_id: u128) -> AppendRequest {
    AppendRequest {
        request_id,
        topic_id: crate::LOGS_TOPIC_ID,
        partition_id: LogicalPartitionId::new(id),
        record_count: 1,
        payload: Bytes::from(payload()),
        durability: Durability::Leader,
        producer: None,
        atomic_group: None,
        leader_epoch: None,
        extension_context: None,
    }
}

#[test]
fn quiet_upload_holds_the_next_wal_append_without_delivery_retries() {
    let dir = TempDir::new("publisher-quiet-wal");
    let (mut config, files) = fixture(&dir, 1 << 20);
    config.queue_slots = 1;
    config
        .object_tier
        .as_mut()
        .expect("tier")
        .tier
        .log_seal_interval = Duration::from_millis(30);
    let (engine, service) = wal_writer(&dir, config);
    engine.append(request(0, 1)).expect("first WAL");
    let held = files.recv_timeout(LIMIT).expect("deadline publication");
    let accepted = engine.append(request(0, 2)).expect("second WAL");
    assert_eq!(accepted.last_offset.get(), 1);
    let sender = service.worker_sender(ShardId::new(0)).expect("owner");
    let start = Instant::now();
    while sender.queued_writes() == 0 {
        assert!(start.elapsed() < LIMIT);
        thread::yield_now();
    }
    exact(&service, 0);
    assert_eq!(sender.queued_writes(), 1);
    assert_eq!(
        engine
            .durable_sink_checkpoint(partition(0))
            .expect("load")
            .expect("first")
            .next_offset
            .get(),
        1
    );
    held.release.send(true).expect("select first");
    engine
        .wait_for_durable_sink_checkpoint(DurableSinkCheckpoint {
            topic_partition: partition(0),
            next_placement_sequence: shard_stream_core::PlacementSequence::new(
                accepted.placement.sequence.get() + 1,
            ),
            next_offset: LogicalOffset::new(2),
        })
        .expect("next indexed ACK");
    files
        .recv_timeout(LIMIT)
        .expect("second publication")
        .release
        .send(true)
        .expect("select second");
    service.flush_object_tier().expect("drain");
    let stats = engine.durable_sink_stats();
    assert_eq!(
        (
            stats.failed_attempts,
            stats.retry_attempts,
            stats.checkpoint_conflicts
        ),
        (0, 0, 0)
    );
    assert_eq!(
        (
            stats.pending_items,
            stats.pending_bytes,
            stats.applied_appends
        ),
        (0, 0, 2)
    );
    eprintln!("quiet publication drained {stats:?}");
}

fn wait_for_lease(dir: &TempDir) -> DataDirectoryLease {
    let started = Instant::now();
    loop {
        if let Ok(lease) = DataDirectoryLease::acquire(&dir.0) {
            return lease;
        }
        assert!(started.elapsed() < LIMIT);
        thread::sleep(Duration::from_millis(5));
    }
}

#[test]
fn failed_publication_at_shutdown_recovers_accepted_wal_offsets_once() {
    let dir = TempDir::new("publisher-outage-replay");
    let (mut config, files) = fixture(&dir, 1);
    let (engine, service) = wal_writer(&dir, config.clone());
    engine.append(request(0, 1)).expect("first WAL");
    let held = files.recv_timeout(LIMIT).expect("first upload");
    let tail = engine.append(request(0, 2)).expect("accepted tail");
    assert_eq!(tail.last_offset.get(), 1);
    // Stop delivery before the failure can be retried in this process.
    drop(engine);
    held.release.send(false).expect("fail in-flight upload");
    let start = Instant::now();
    while service.publication_stats().expect("usage").jobs != 0 {
        assert!(start.elapsed() < LIMIT);
        thread::yield_now();
    }
    let stats = service.publication_stats().expect("settled");
    assert_eq!((stats.failures, stats.published_groups), (1, 0));
    drop(service);
    let lease = wait_for_lease(&dir);
    config.object_tier.as_mut().expect("tier").store =
        LocalObjectStore::open(dir.0.join("objects"))
            .expect("restore store")
            .into();
    let stream = super::tests::engine_config(&dir.0.join("stream"));
    {
        let recovered = TelemetrySinkFactory::new(stream.shard_ids(), config.clone())
            .expect("recover store")
            .with_background_publication(1, 4 << 20, 4 << 20, Some(Arc::new(lease)))
            .expect("publisher");
        let service = recovered.service();
        let writer = StreamEngine::open_with_durable_sink(
            stream,
            DurableSinkConfig::new(Arc::new(recovered)),
        )
        .expect("replay WAL");
        service.flush_object_tier().expect("publish recovered tail");
        assert_eq!(
            writer
                .durable_sink_checkpoint(partition(0))
                .expect("checkpoint")
                .expect("frontier")
                .next_offset
                .get(),
            2
        );
        assert_eq!(offsets(&service), [0, 1]);
    }
    let _lease = wait_for_lease(&dir);
    let reader = TelemetrySinkFactory::new([ShardId::new(0)], config).expect("cold open");
    let _sink = reader.open_shard(ShardId::new(0)).expect("owner");
    assert_eq!(offsets(&reader.service()), [0, 1]);
}

#[test]
fn background_publication_dispatches_independently_and_holds_directory_until_teardown() {
    let dir = TempDir::new("publisher-dispatch");
    let (config, files) = fixture(&dir, 1);
    let (engine, _) = wal_writer(&dir, config.clone());
    // With three dispatchers partitions 0 and 2 have different delivery
    // workers but both enter the same owner on this one-shard engine.
    engine.append(request(0, 1)).expect("local WAL");
    let slow = files.recv_timeout(LIMIT).expect("slow upload");
    let accepted = engine.append(request(2, 3)).expect("independent WAL");
    let fast = files.recv_timeout(LIMIT).expect("independent upload");
    fast.release.send(true).expect("release");
    let next = DurableSinkCheckpoint {
        topic_partition: partition(2),
        next_placement_sequence: shard_stream_core::PlacementSequence::new(
            accepted.placement.sequence.get() + 1,
        ),
        next_offset: LogicalOffset::new(accepted.last_offset.get() + 1),
    };
    engine
        .wait_for_durable_sink_checkpoint(next)
        .expect("independent indexed acknowledgement");
    assert_eq!(
        engine
            .durable_sink_checkpoint(partition(0))
            .expect("load")
            .expect("frontier")
            .next_offset
            .get(),
        0
    );
    drop(engine);
    assert!(DataDirectoryLease::acquire(&dir.0).is_err());
    slow.release.send(true).expect("release held publisher");
    let _lease = wait_for_lease(&dir);
    let reopened =
        TelemetrySinkFactory::new([ShardId::new(0)], config).expect("reopen after settlement");
    let _sink = reopened.open_shard(ShardId::new(0)).expect("open");
    for id in [0, 2] {
        exact(&reopened.service(), id);
    }
}
