//! Observe the real stage boundary before letting either publisher see a job.
use super::*;

#[derive(Debug)]
pub(in crate::sink) struct StageObservation {
    partition: TopicPartition,
    thread: String,
    cpu: Option<usize>,
    blocks: usize,
    payload_bytes: u64,
    rows: u32,
    release: SyncSender<()>,
}

impl StageObservation {
    pub(in crate::sink) fn record(
        probe: &SyncSender<Self>,
        partition: TopicPartition,
        source: &crate::TierGroupSource,
    ) {
        let (release, permit) = sync_channel(1);
        let observation = Self {
            partition,
            thread: thread::current().name().unwrap_or_default().into(),
            #[cfg(target_os = "linux")]
            cpu: Some(rustix::thread::sched_getcpu()),
            #[cfg(not(target_os = "linux"))]
            cpu: None,
            blocks: source.blocks.len(),
            payload_bytes: source.blocks.iter().map(|b| b.payload_bytes).sum(),
            rows: source.blocks.iter().map(|b| b.record_count).sum(),
            release,
        };
        if probe.send(observation).is_ok() {
            let _ = permit.recv_timeout(LIMIT);
        }
    }
}

pub(in crate::sink) fn placement(dir: &TempDir, cores: usize) -> Arc<crate::EmbeddedWriterPlan> {
    let settings = crate::EmbeddedWriterConfig::bounded(
        &dir.0,
        Duration::from_secs(3600),
        crate::EmbeddedEvictionPolicy::Delete,
        crate::EmbeddedWriterOptions::new(
            128 << 20,
            crate::WriterPlacement::Automatic { max_cores: cores },
        ),
    )
    .expect("bounded placement");
    Arc::new(settings.plan().clone())
}

fn append_group(engine: &StreamEngine, partition_id: u32) -> DurableSinkCheckpoint {
    let mut next = DurableSinkCheckpoint::initial(partition(partition_id));
    for i in 0..8 {
        let ack = engine
            .append(request(
                partition_id,
                1 + i as u128 + 8 * u128::from(partition_id),
            ))
            .expect("durable append");
        assert_eq!(ack.last_offset.get(), i);
        next.next_offset = LogicalOffset::new(i + 1);
        next.next_placement_sequence =
            shard_stream_core::PlacementSequence::new(ack.placement.sequence.get() + 1);
    }
    next
}

#[test]
fn placed_shards_compact_independently_and_reopen_every_wal_offset_once() {
    let dir = TempDir::new("placed-groups");
    let plan = placement(&dir, 2);
    if plan.owner_cpus.len() < 2 {
        return;
    }
    let (mut config, files) = fixture(&dir, 1 << 20);
    config.native_query_work = Some(crate::NativeQueryWorkLimits::for_ram_budget(128 << 20, 2));
    config.native_resident = Some(crate::NativeResidentLimits::for_ram_budget(
        128 << 20,
        2,
        4,
        4,
    ));
    config.correlations = CorrelationConfig::disabled();
    let tier = config.object_tier.as_mut().expect("tier");
    tier.tier.max_blocks_per_group = 8;
    for topic in [crate::TRACES_TOPIC_ID, crate::METRICS_TOPIC_ID] {
        tier.partitions
            .extend((0..4).map(|id| TopicPartition::new(topic, LogicalPartitionId::new(id))));
    }
    tier.partitions.sort_unstable();
    let mut stream = super::super::tests::engine_config(&dir.0.join("stream"));
    stream.shard_count = 2;
    stream.virtual_lane_count = 2;
    let mut factory =
        TelemetrySinkFactory::new(stream.shard_ids(), config.clone()).expect("factory");
    factory.writer = Some(Arc::clone(&plan));
    let lock = DataDirectoryLease::acquire(&dir.0).expect("lease");
    let factory = factory
        .with_background_publication(1, 8 << 20, 2 << 20, Some(Arc::new(lock)))
        .expect("one exporter");
    let (notice, staged) = sync_channel(2);
    factory
        .publisher
        .as_ref()
        .expect("publisher")
        .stage_probe
        .set(notice)
        .expect("install");
    let service = factory.service();
    let engine = StreamEngine::open_with_durable_sink(
        stream.clone(),
        DurableSinkConfig::new(Arc::new(factory)).with_options(DurableSinkOptions {
            worker_count: crate::EmbeddedWriterPlan::dispatchers(plan.owner_cpus.len(), true),
            ..Default::default()
        }),
    )
    .expect("engine");
    engine
        .create_partition_affine_topic(TopicConfig {
            topic_id: crate::LOGS_TOPIC_ID,
            partitions: 4,
            shards: None,
        })
        .expect("affine log topic");

    let observe = |id: u32| {
        let next = append_group(&engine, id);
        let seal = staged.recv_timeout(LIMIT).expect("sealed group");
        assert_eq!(seal.partition, partition(id));
        assert_eq!(seal.thread, format!("shard-telemetry-index-{id}"));
        assert_eq!(seal.cpu, plan.owner_cpus[id as usize]);
        assert_eq!(seal.rows, 8);
        assert_eq!(seal.blocks, 1);
        eprintln!(
            "owner {id} on CPU {:?}: {} appends in one block, {} payload bytes",
            seal.cpu, seal.rows, seal.payload_bytes
        );
        (next, seal)
    };
    let (first, slow) = observe(0);
    let (second, fast) = observe(1);
    assert!(files.try_recv().is_err());
    let stats = service.publication_stats().expect("admitted");
    assert_eq!(stats.jobs, 2);
    assert_eq!(stats.workers, 1);
    assert!(stats.handoff_bytes >= 2 * (8192 + 8 * size_of::<crate::TierBlockEntry>()));
    assert!(stats.handoff_bytes <= stats.max_handoff_bytes);
    for (checkpoint, seal) in [(second, fast), (first, slow)] {
        seal.release.send(()).expect("release owner");
        let upload = files.recv_timeout(LIMIT).expect("file create");
        upload.release.send(true).expect("commit");
        engine
            .wait_for_durable_sink_checkpoint(checkpoint)
            .expect("finish before releasing next owner");
    }
    service.flush_object_tier().expect("retire");
    assert_eq!(service.retained_payload_bytes().expect("resident"), 0);
    let stats = service.publication_stats().expect("settled");
    assert_eq!(
        (stats.jobs, stats.handoff_bytes, stats.published_groups),
        (0, 0, 2)
    );
    drop(engine);
    drop(service);

    let lock = wait_for_lease(&dir);
    config.object_tier.as_mut().expect("tier").store =
        LocalObjectStore::open(dir.0.join("objects"))
            .expect("recover store")
            .into();
    let mut factory = TelemetrySinkFactory::new(stream.shard_ids(), config).expect("reopen");
    factory.writer = Some(plan);
    let factory = factory
        .with_background_publication(1, 8 << 20, 2 << 20, Some(Arc::new(lock)))
        .expect("reopened publisher");
    let reader = factory.service();
    let replay =
        StreamEngine::open_with_durable_sink(stream, DurableSinkConfig::new(Arc::new(factory)))
            .expect("recover WAL");
    for checkpoint in [first, second] {
        let topic = checkpoint.topic_partition;
        assert_eq!(
            replay.durable_sink_checkpoint(topic).expect("checkpoint"),
            Some(checkpoint)
        );
        let rows = reader.query_all(&LogQuery::new(topic)).expect("cold read");
        let mut offsets: Vec<_> = rows
            .iter()
            .map(|row| {
                assert_eq!(row.record.message.as_ref(), "sink message");
                assert_eq!(row.record.record_ref.topic_partition, topic);
                row.record.record_ref.offset.get()
            })
            .collect();
        offsets.sort_unstable();
        assert_eq!(offsets, (0..8).collect::<Vec<_>>());
    }
    eprintln!(
        "owner 1 published before owner 0 resumed, 16 acknowledgements recovered once, 0 resident bytes"
    );
}

#[test]
fn placed_owner_rejects_unfunded_groups_before_wal_admission() {
    let dir = TempDir::new("owner-admission");
    let (mut config, _files) = fixture(&dir, 1 << 20);
    let blocks = 1600;
    config
        .object_tier
        .as_mut()
        .expect("tier")
        .tier
        .max_blocks_per_group = blocks;
    let open = |budget| {
        let mut factory =
            TelemetrySinkFactory::new([ShardId::new(0)], config.clone()).expect("factory");
        factory.writer = Some(placement(&dir, 1));
        factory.with_background_publication(1, budget, 2 << 20, None)
    };
    let needed = Publisher::group_handoff_limit(blocks);
    assert!(needed > 512 * 1024 && needed < (6 << 20));
    for budget in [1 << 20, 2 * needed - 1] {
        assert!(matches!(
            open(budget),
            Err(TelemetryError::InvalidConfig(
                "max_blocks_per_group exceeds the placed writer handoff budget"
            ))
        ));
    }
    let factory = open(2 * needed).expect("exact handoff budget");
    let stats = factory.service().publication_stats().expect("admitted");
    assert_eq!(stats.max_handoff_bytes, needed);
    assert_eq!(stats.jobs, 0);
    eprintln!("rejected one byte below the placed handoff limit, accepted {needed} handoff bytes");
}

#[test]
fn placed_seal_failure_returns_the_prefix_before_upload_retry() {
    let dir = TempDir::new("placed-stage-retry");
    let (config, files) = fixture(&dir, 1);
    let mut factory =
        TelemetrySinkFactory::new([ShardId::new(0)], config.clone()).expect("factory");
    factory.writer = Some(placement(&dir, 1));
    let factory = factory
        .with_background_publication(1, 12 << 20, 2 << 20, None)
        .expect("publisher");
    let sink = factory.open_shard(ShardId::new(0)).expect("owner");
    let service = factory.service();
    let spool = dir.0.join("spool/shard-0");
    fs::create_dir_all(&spool).expect("spool parent");
    let obstacle = spool.join(format!("topic-{}-partition-0", crate::LOGS_TOPIC_ID.get()));
    fs::write(&obstacle, b"not a directory").expect("block first stage");
    let failed = submit(&sink, 0, 0)
        .recv_timeout(LIMIT)
        .expect("stage result");
    assert!(failed.is_err());
    assert!(files.try_recv().is_err());
    fs::remove_file(&obstacle).expect("restore staging");
    let stats = service.publication_stats().expect("released");
    assert_eq!(
        (
            stats.jobs,
            stats.failures,
            stats.payload_bytes,
            stats.handoff_bytes
        ),
        (0, 1, 0, 0)
    );
    for accept in [false, true] {
        let done = submit(&sink, 0, 0);
        let upload = files.recv_timeout(LIMIT).expect("retry file");
        upload.release.send(accept).expect("resolve upload");
        if accept {
            applied(done);
        } else {
            assert!(done.recv_timeout(LIMIT).expect("lost receipt").is_err());
        }
    }
    exact(&service, 0);
    let stats = service.publication_stats().expect("settled");
    assert_eq!(
        (stats.jobs, stats.failures, stats.published_groups),
        (0, 2, 1)
    );
    drop(sink);
    drop(factory);
    drop(service);
    let reader = TelemetrySinkFactory::new([ShardId::new(0)], config).expect("reopen");
    let _sink = reader.open_shard(ShardId::new(0)).expect("reader");
    exact(&reader.service(), 0);
    eprintln!("stage failure and lost upload reply recovered the same first offset once");
}
