//! Hold a real immutable file create between staging and catalog selection.
//! Tests coordinate with explicit receipts rather than sleeping for uploads.

use super::tests::{TempDir, durable_append, payload};
use super::*;
use crate::{LocalObjectStore, TelemetryObjectStore};
use shard_stream_core::LogicalPartitionId;
use std::ops::Range;
use std::path::Path;
use std::time::{Duration, Instant};

const LIMIT: Duration = Duration::from_secs(10);

struct HeldFile {
    key: String,
    bytes: u64,
    release: SyncSender<bool>,
}

struct Delayed {
    store: LocalObjectStore,
    files: SyncSender<HeldFile>,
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
        self.store.compare_and_swap(key, expected, bytes)
    }
}

fn partition(id: u32) -> TopicPartition {
    TopicPartition::new(crate::LOGS_TOPIC_ID, LogicalPartitionId::new(id))
}

fn fixture(directory: &TempDir, target: u64) -> (OtlpSinkConfig, Receiver<HeldFile>) {
    let (files, receiver) = sync_channel(4);
    let store = Arc::new(Delayed {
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
        .with_background_publication(workers, 4 << 20, 2 << 20)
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
        assert!(matches!(
            submit(&sink, 0, 0).recv_timeout(LIMIT),
            Ok(Err(EngineError::DurableSinkUnavailable(_)))
        ));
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
        repeated.release.send(true).expect("retry release");
        applied(retry);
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
fn background_publication_caps_pending_work_across_shards_and_drains() {
    let directory = TempDir::new("publisher-capacity");
    let (config, files) = fixture(&directory, 1);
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
