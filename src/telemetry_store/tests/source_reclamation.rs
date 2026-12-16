//! Hold a real reservation before the local write, without timing an append linger.

use super::*;
use shard_stream_engine::{
    EngineResult, ReplicaAppend, ReplicationProgress, ReplicationTransport, RetentionGuard,
};
use std::num::NonZeroU32;
use std::sync::mpsc::{Receiver, SyncSender, sync_channel};

const WAIT: Duration = Duration::from_secs(30);
const TENANT: &str = "tenant";

#[derive(Debug, Default)]
struct Control {
    boundary: Mutex<Option<(SyncSender<TopicPartition>, Receiver<()>)>>,
    pause: Mutex<Option<(SyncSender<()>, Receiver<()>)>>,
    advances_left: Mutex<Option<usize>>,
}

impl ReplicationTransport for Control {
    fn install_progress(&self, _: ReplicationProgress) -> EngineResult<()> {
        Ok(())
    }

    fn replicate(&self, _: ReplicaAppend, followers: u32) -> EngineResult<u32> {
        assert_eq!(followers, 1);
        if let Some((reserved, resume)) = self.pause.lock().expect("pause").take() {
            reserved.send(()).expect("report reservation");
            resume.recv_timeout(WAIT).expect("release append");
        }
        Ok(followers)
    }
}

impl RetentionGuard for Control {
    fn validate_advance(&self, partition: TopicPartition, _: LogicalOffset) -> EngineResult<()> {
        if let Some((selected, waiting)) = self.boundary.lock().expect("boundary").take() {
            selected.send(partition).expect("report first partition");
            waiting.recv_timeout(WAIT).expect("append reserved");
        }
        if let Some(left) = self.advances_left.lock().expect("limit").as_mut() {
            *left = left
                .checked_sub(1)
                .ok_or_else(|| EngineError::CorruptState("invalid retained checkpoint".into()))?;
        }
        Ok(())
    }
}

struct Archive(PathBuf);

impl Archive {
    fn new() -> Self {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_nanos();
        let path =
            std::env::temp_dir().join(format!("source-reclaim-{}-{nonce}", std::process::id()));
        fs::create_dir(&path).expect("unique archive");
        Self(path)
    }

    fn writer(&self, control: Arc<Control>) -> DurableTelemetryStore {
        let limits = DurableTelemetryLimits::default();
        let config = EngineConfig {
            data_dir: self.0.join("stream"),
            object_store_dir: None,
            shard_count: 1,
            virtual_lane_count: 1,
            replication_factor: 2,
            min_in_sync_replicas: 2,
            queue_slots_per_shard: limits.queue_slots_per_shard,
            queue_bytes_per_shard: limits.queue_bytes_per_shard,
            target_pack_bytes: limits.target_pack_bytes,
            max_pack_age: Duration::from_secs(1),
            max_batch_bytes: limits.max_batch_bytes,
            max_fetch_bytes: limits.max_fetch_bytes,
            append_linger: Duration::ZERO,
        };
        let mut signals = limits.signals;
        for signal in [&mut signals.logs, &mut signals.traces, &mut signals.metrics] {
            signal.logical_partitions = NonZeroU16::new(2).expect("two partitions");
            signal.physical_stripes = NonZeroU16::MIN;
        }
        let sink = OtlpSinkConfig {
            signals,
            object_tier: Some(SinkObjectTierConfig {
                store: LocalObjectStore::open(self.0.join("objects"))
                    .expect("objects")
                    .into(),
                spool_directory: self.0.join("spool"),
                control_cache_directory: self.0.join("control"),
                payload_cache_directory: self.0.join("payload"),
                partitions: object_tier_partitions(2),
                tier: ObjectTierConfig::default(),
                control_cache: limits.control_cache,
                payload_cache: limits.payload_cache,
                warm_local_cache_on_publish: false,
            }),
            ..Default::default()
        };
        let factory = Arc::new(TelemetrySinkFactory::new(config.shard_ids(), sink).expect("sink"));
        let service = factory.service();
        let engine = Arc::new(
            StreamEngine::open_with_all_components_and_durable_sink(
                config,
                None,
                Some(control.clone()),
                Some(control),
                Some(DurableSinkConfig::new(factory)),
            )
            .expect("open stream"),
        );
        engine
            .create_partition_affine_topic(TopicConfig {
                topic_id: LOKI_TOPIC_ID,
                partitions: 2,
                shards: None,
            })
            .expect("both log partitions have one owner");
        let mut store = DurableTelemetryStore::attach_with_durability(TelemetryHostAttachment {
            data_directory: self.0.join("store"),
            engine,
            service,
            tenant_partitions: 2,
            ingest_stripes_per_tenant: 1,
            indexed_ack_timeout: WAIT,
            retention: None,
            append_durability: TelemetryAppendDurability::Quorum,
            append_gate: None,
        })
        .expect("attach store");
        // The injected transport pauses after reservation. Install the same local
        // source ownership proof as standalone startup for the affine topic.
        let state = Arc::get_mut(&mut store.state).expect("exclusive fixture");
        state.physical_shard_count = Some(1);
        state.source_affine_topics.insert(LOKI_TOPIC_ID);
        state
            .service
            .certify_checkpoint_affinity(NonZeroU32::MIN, state.source_affine_topics.clone())
            .expect("certify local owner");
        state
            .engine
            .resume_durable_sink(&object_tier_partitions(2))
            .expect("resume sink");
        store
    }

    fn cold_reader(&self) -> DurableTelemetryStore {
        let reader = DurableTelemetryStore::open(DurableTelemetryConfig {
            data_directory: self.0.join("cold"),
            object_store_directory: Some(self.0.join("objects")),
            s3_object_store: None,
            recovery_journal: false,
            retention: None,
            shard_count: 1,
            tenant_partitions: 2,
            append_linger: Duration::ZERO,
            stripe: StripeConfig::default(),
            indexed_ack_timeout: WAIT,
        })
        .expect("reopen without source or caches");
        assert!(reader.is_read_only());
        reader
    }
}

impl Drop for Archive {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).expect("remove fixture");
    }
}

fn entry(id: i64) -> LokiEntry {
    LokiEntry {
        timestamp_unix_nanos: id,
        labels: BTreeMap::from([("app".into(), "test".into())]),
        line: format!("request {id}"),
        structured_metadata: BTreeMap::new(),
    }
}

fn append(store: &DurableTelemetryStore, partition: TopicPartition, id: i64, offset: u64) {
    let (envelope, context) =
        crate::signal_ingest::prepare_loki_log_envelope_with_context(TENANT, vec![entry(id)])
            .expect("encode");
    let ack = store
        .append_telemetry_partition(
            &crate::NativePartitionAppend {
                topic_partition: partition,
                envelope,
                transient_context: Some(context),
            },
            true,
        )
        .expect("durable indexed append");
    assert_eq!(ack.topic_partition, partition);
    assert_eq!((ack.first_offset, ack.last_offset), (offset, offset));
}

fn publish(store: &DurableTelemetryStore) -> [TopicPartition; 2] {
    for id in 0..2 {
        append(
            store,
            TopicPartition::new(LOKI_TOPIC_ID, LogicalPartitionId::new(id)),
            i64::from(id) + 1,
            0,
        );
    }
    store.service.flush_object_tier().expect("publish");
    [0, 1].map(|id| TopicPartition::new(LOKI_TOPIC_ID, LogicalPartitionId::new(id)))
}

fn start(store: &DurableTelemetryStore, partition: TopicPartition) -> u64 {
    store
        .engine
        .watermarks(partition)
        .expect("watermarks")
        .log_start
        .get()
}

#[test]
fn busy_prefix_keeps_writer_ready_and_retries_on_later_flush() {
    let archive = Archive::new();
    let control = Arc::new(Control::default());
    let store = archive.writer(control.clone());
    let partitions = publish(&store);
    let (selected, next) = sync_channel(1);
    let (reserved, waiting) = sync_channel(1);
    let (resume, release) = sync_channel(1);
    *control.boundary.lock().expect("boundary") = Some((selected, waiting));
    *control.pause.lock().expect("pause") = Some((reserved, release));
    assert!(store.health().expect("before maintenance").ready);
    let (busy, other) = std::thread::scope(|scope| {
        let release_append = resume;
        let pass = scope.spawn(|| store.flush(WAIT));
        // Begin the append after flush has drained the sink and selected the
        // first boundary. Hold it through both truncations and the final sync.
        let busy = next.recv_timeout(WAIT).expect("maintenance started");
        let other = partitions.into_iter().find(|p| *p != busy).expect("peer");
        let writer = &store;
        let pending = scope.spawn(move || append(writer, busy, 3, 1));
        pass.join()
            .expect("maintenance")
            .expect("defer only busy partition");
        assert!(store.health().expect("during overlap").ready);
        let held = store.engine.watermarks(busy).expect("preserved");
        assert_eq!(held.log_start.get(), 0);
        assert_eq!(held.allocated_end.get(), 2);
        assert_eq!(held.last_stable_offset.get(), 1);
        assert_eq!(start(&store, other), 1);
        assert_eq!(store.source_reclaim_deferrals(), 1);
        assert_eq!(store.operational_metrics().source_reclaimed_offsets, 1);
        assert_eq!(
            store.entries(TENANT).expect("published rows"),
            [entry(1), entry(2)]
        );
        assert!(!pending.is_finished());
        release_append.send(()).expect("release");
        pending.join().expect("indexed acknowledgement");
        (busy, other)
    });
    store.flush(WAIT).expect("retry after append");
    assert_eq!(start(&store, busy), 2);
    append(&store, other, 4, 1);
    store.flush(WAIT).expect("continued ingestion");
    store.flush(WAIT).expect("idempotent flush");
    assert_eq!(store.source_reclaim_deferrals(), 1);
    let metrics = store.operational_metrics();
    assert_eq!(metrics.source_reclaimed_offsets, 4);
    assert_eq!((metrics.retry_attempts, metrics.failed_attempts), (0, 0));
    assert!(store.health().expect("after retry").ready);
    let expected = [entry(1), entry(2), entry(3), entry(4)];
    assert_eq!(store.entries(TENANT).expect("writer"), expected);
    drop(store);

    let reader = archive.cold_reader();
    reader.flush(WAIT).expect("read-only flush");
    assert_eq!(reader.entries(TENANT).expect("cold rows"), expected);
    assert_eq!(reader.operational_metrics().source_reclaimed_offsets, 0);
    assert_eq!(reader.source_reclaim_deferrals(), 0);
}

#[test]
fn persistent_checkpoint_failure_fails_flush_without_hiding_prior_progress() {
    let archive = Archive::new();
    let control = Arc::new(Control::default());
    let store = archive.writer(control.clone());
    let partitions = publish(&store);
    // Selection is unordered. Allow exactly one partition to advance.
    *control.advances_left.lock().expect("limit") = Some(1);
    for _ in 0..2 {
        let error = store
            .flush(WAIT)
            .expect_err("corruption must fail maintenance");
        assert!(!error.is_backend_unavailable());
        assert!(!error.is_bad_request());
        let mut starts = partitions.map(|partition| start(&store, partition));
        starts.sort_unstable();
        assert_eq!(starts, [0, 1]);
        assert_eq!(store.operational_metrics().source_reclaimed_offsets, 1);
        assert_eq!(store.source_reclaim_deferrals(), 0);
    }
}
