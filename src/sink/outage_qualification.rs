//! Real immutable-publication failures must not grow already indexed retries.

use super::tests::{TempDir, durable_append};
use super::*;
use std::num::{NonZeroU16, NonZeroU32};
use std::ops::Range;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use opentelemetry_proto::tonic::{
    collector::trace::v1::ExportTraceServiceRequest,
    common::v1::{AnyValue, KeyValue, any_value::Value},
    trace::v1::{ResourceSpans, ScopeSpans, Span},
};
use prost::Message;
use shard_stream_core::{LogicalOffset, LogicalPartitionId};

use crate::{LocalObjectStore, ObjectMetadata, OtlpTelemetryDecoder, TelemetryObjectStore};

#[test]
fn full_journal_forces_publication_of_previous_trace_frontiers() {
    const RECOVERY_BYTES: usize = 128 * 1024;
    const MAX_APPEND_BYTES: usize = 4 * 1024;
    let directory = TempDir::new("bounded-journal-publication");
    let shard = ShardId::new(0);
    let partition = TopicPartition::new(crate::TRACES_TOPIC_ID, LogicalPartitionId::new(0));
    let object_store = Arc::new(UnavailableImmutableStore {
        local: LocalObjectStore::open(directory.0.join("objects")).expect("real local tier"),
        unavailable: AtomicBool::new(true),
        failed_puts: AtomicUsize::new(0),
    });
    let config = OtlpSinkConfig {
        state_directory: Some(directory.0.join("journal")),
        object_tier: Some(SinkObjectTierConfig {
            store: SharedTelemetryObjectStore::new(object_store.clone()),
            spool_directory: directory.0.join("spool"),
            control_cache_directory: directory.0.join("control"),
            payload_cache_directory: directory.0.join("payload"),
            partitions: vec![partition],
            tier: ObjectTierConfig::default(),
            control_cache: SsdCacheConfig::default(),
            payload_cache: SsdCacheConfig::default(),
            warm_local_cache_on_publish: false,
        }),
        ..OtlpSinkConfig::default()
    };
    let open = || {
        TelemetrySinkFactory::new_with_catalog_recovery_limit(
            [shard],
            config.clone(),
            RECOVERY_BYTES,
            MAX_APPEND_BYTES,
        )
    };
    let mut checkpoint = DurableSinkCheckpoint::initial(partition);
    let unique_count;
    {
        let factory = open().expect("bounded real sink");
        let service = factory.service();
        service
            .certify_checkpoint_affinity(NonZeroU32::MIN, BTreeSet::from([partition.topic_id]))
            .expect("single-owner trace partition is certified");
        let sink = factory.open_shard(shard).expect("real owner");
        let mut blocked = None;
        for ordinal in 0..64 {
            let (append, expected, next) = bounded_signal_append(partition, checkpoint, ordinal);
            factory
                .validate_append(&append.payload, append.reservation.record_count)
                .expect("trace fits restart policy");
            match sink.apply(expected, std::slice::from_ref(&append), next) {
                Ok(DurableSinkApply::Applied) => checkpoint = next,
                Err(shard_stream_engine::EngineError::DurableSinkUnavailable(_)) => {
                    blocked = Some((append, expected, next));
                    break;
                }
                other => panic!("unexpected journal outcome {other:?}"),
            }
        }
        let (append, expected, next) = blocked.expect("journal pressure triggers immutable PUT");
        assert!(checkpoint.next_offset.get() > 1);
        assert!(object_store.failed_puts.load(Ordering::Relaxed) > 0);
        assert_eq!(
            factory.load_checkpoint(partition).expect("index frontier"),
            Some(expected)
        );
        assert!(
            sink.apply(expected, std::slice::from_ref(&append), next)
                .is_err()
        );
        object_store.unavailable.store(false, Ordering::Release);
        assert!(matches!(
            sink.apply(expected, &[append], next)
                .expect("writer resumes"),
            DurableSinkApply::Applied
        ));
        checkpoint = next;
        service.flush_object_tier().expect("flush final trace");
        unique_count = checkpoint.next_offset.get() as usize;
        let repeated = checkpoint.next_offset.get() - 1;
        // These requests use distinct source offsets and identical spans.
        // They take journal space while producing no new block to publish.
        for _ in 0..32 {
            let (append, expected, next) = bounded_signal_append(partition, checkpoint, repeated);
            assert!(matches!(
                sink.apply(expected, &[append], next)
                    .expect("duplicate-only journal resumes"),
                DurableSinkApply::Applied
            ));
            checkpoint = next;
        }
        assert_eq!(
            service
                .flush_object_tier()
                .expect("flush duplicate frontier"),
            0
        );
    }
    let factory = open().expect("same-cap restart");
    let service = factory.service();
    let _sink = factory.open_shard(shard).expect("reopened owner");
    assert_eq!(
        factory
            .load_checkpoint(partition)
            .expect("reopened frontier"),
        Some(checkpoint)
    );
    let spans = service
        .query_traces(&TraceQuery {
            tenant: Arc::from("tenant-a"),
            partition: Some(partition),
            limit: unique_count + 1,
            ..TraceQuery::default()
        })
        .expect("exact trace readback");
    assert_eq!(spans.len(), unique_count);
    for (offset, span) in spans.iter().enumerate() {
        assert_eq!(span.record_ref.offset.get(), offset as u64);
        assert_eq!(span.name.as_ref(), format!("bounded-publication-{offset}"));
    }
}

#[test]
fn rotating_signal_cannot_select_another_owners_unpublished_frontier() {
    let directory = TempDir::new("rotating-trace-checkpoint");
    let first_owner = ShardId::new(0);
    let second_owner = ShardId::new(1);
    let shard_count = NonZeroU32::new(2).expect("two owners");
    let partition = TopicPartition::new(crate::TRACES_TOPIC_ID, LogicalPartitionId::new(0));
    let object_store =
        LocalObjectStore::open(directory.0.join("objects")).expect("local object tier");
    let tier_config = ObjectTierConfig::default();
    let config = OtlpSinkConfig {
        object_tier: Some(SinkObjectTierConfig {
            store: SharedTelemetryObjectStore::from(object_store.clone()),
            spool_directory: directory.0.join("spool"),
            control_cache_directory: directory.0.join("control"),
            payload_cache_directory: directory.0.join("payload"),
            partitions: vec![partition],
            tier: tier_config,
            control_cache: SsdCacheConfig::default(),
            payload_cache: SsdCacheConfig::default(),
            warm_local_cache_on_publish: false,
        }),
        ..OtlpSinkConfig::default()
    };
    let (first, initial, selected) =
        bounded_signal_append(partition, DurableSinkCheckpoint::initial(partition), 0);
    let (mut second, previous, applied) = bounded_signal_append(partition, selected, 1);
    second.physical_shard_id = second_owner;
    second.reservation.placement.virtual_lane_id =
        shard_stream_core::VirtualLaneId::new(second_owner.get());
    {
        let factory = TelemetrySinkFactory::new([first_owner, second_owner], config.clone())
            .expect("rotating trace fixture opens");
        let service = factory.service();
        service
            .certify_checkpoint_affinity(shard_count, BTreeSet::new())
            .expect("the rotating topic has no verified owner");
        let first_sink = factory.open_shard(first_owner).expect("first owner opens");
        let second_sink = factory
            .open_shard(second_owner)
            .expect("second owner opens");
        assert_eq!(
            first_sink
                .apply(initial, &[first], selected)
                .expect("first trace indexes"),
            DurableSinkApply::Applied
        );
        assert_eq!(
            service.flush_object_tier().expect("first owner publishes"),
            1
        );
        assert_eq!(
            second_sink
                .apply(previous, std::slice::from_ref(&second), applied)
                .expect("second trace indexes without publishing"),
            DurableSinkApply::Applied
        );

        // Only the first owner finishes this flush. The newer global applied
        // checkpoint belongs to the second owner's still-unpublished payload.
        let sender = service
            .worker_sender(first_owner)
            .expect("first owner is registered");
        let (response, receiver) = sync_channel(1);
        assert!(sender.send(SinkCommand::Flush { response }).is_ok());
        assert_eq!(
            receiver
                .recv()
                .expect("owner replied")
                .expect("owner flushes"),
            0
        );

        let first_tier =
            TelemetryObjectTier::open(object_store.clone(), first_owner, partition, tier_config)
                .expect("read selected first owner");
        let second_tier =
            TelemetryObjectTier::open(object_store.clone(), second_owner, partition, tier_config)
                .expect("read second owner");
        assert_eq!(
            first_tier
                .durable_checkpoint()
                .expect("first root remains selected")
                .next_offset,
            selected.next_offset.get()
        );
        assert_eq!(second_tier.durable_checkpoint(), None);
    }

    let factory = TelemetrySinkFactory::new([first_owner, second_owner], config)
        .expect("reopen rotating trace catalogs");
    assert_eq!(
        factory
            .load_checkpoint(partition)
            .expect("read recovered checkpoint"),
        Some(selected)
    );
    let _first_sink = factory
        .open_shard(first_owner)
        .expect("first owner reopens");
    let second_sink = factory
        .open_shard(second_owner)
        .expect("second owner reopens");
    assert_eq!(
        second_sink
            .apply(previous, &[second], applied)
            .expect("source tail can replay"),
        DurableSinkApply::Applied
    );
    let service = factory.service();
    assert_eq!(
        service
            .flush_object_tier()
            .expect("actual payload still publishes"),
        1
    );
    let mut spans = service
        .query_traces(&TraceQuery {
            tenant: Arc::from("tenant-a"),
            limit: 3,
            ..TraceQuery::default()
        })
        .expect("read both rotating owners");
    spans.sort_unstable_by_key(|span| span.record_ref.offset);
    assert_eq!(spans.len(), 2);
    for (offset, span) in spans.iter().enumerate() {
        assert_eq!(span.record_ref.offset.get(), offset as u64);
        assert_eq!(span.name.as_ref(), format!("bounded-publication-{offset}"));
    }
}

#[test]
fn uncovered_same_time_traces_replay_with_the_live_sealing_cadence() {
    const ROWS: u64 = 36;
    let directory = TempDir::new("journal-same-time-traces");
    let shard = ShardId::new(0);
    let trace = TopicPartition::new(crate::TRACES_TOPIC_ID, LogicalPartitionId::new(0));
    let metrics = TopicPartition::new(crate::METRICS_TOPIC_ID, LogicalPartitionId::new(0));
    let object_store = Arc::new(UnavailableImmutableStore {
        local: LocalObjectStore::open(directory.0.join("objects")).expect("local tier"),
        unavailable: AtomicBool::new(true),
        failed_puts: AtomicUsize::new(0),
    });
    let resident = crate::NativeResidentLimits::for_ram_budget(1024 * 1024, 1, 1, 1);
    let mut signals = ShardTelemetryConfig::default();
    for signal in [&mut signals.traces, &mut signals.metrics] {
        signal.logical_partitions = NonZeroU16::MIN;
        signal.physical_stripes = NonZeroU16::MIN;
        signal.head_memory_bytes_per_stripe = resident.append_work.max_winner_bytes;
    }
    let mut partitions = vec![trace, metrics];
    partitions.sort_unstable();
    let config = OtlpSinkConfig {
        signals,
        native_resident: Some(resident),
        state_directory: Some(directory.0.join("journal")),
        object_tier: Some(SinkObjectTierConfig {
            store: SharedTelemetryObjectStore::new(object_store.clone()),
            spool_directory: directory.0.join("spool"),
            control_cache_directory: directory.0.join("control"),
            payload_cache_directory: directory.0.join("payload"),
            partitions,
            tier: ObjectTierConfig::default(),
            control_cache: SsdCacheConfig::default(),
            payload_cache: SsdCacheConfig::default(),
            warm_local_cache_on_publish: false,
        }),
        ..OtlpSinkConfig::default()
    };
    let reopen = || {
        TelemetrySinkFactory::new_with_catalog_recovery_limit(
            [shard],
            config.clone(),
            1024 * 1024,
            4 * 1024,
        )
    };
    let mut checkpoint = DurableSinkCheckpoint::initial(trace);
    {
        let factory = reopen().expect("new bounded sink");
        let sink = factory.open_shard(shard).expect("worker");
        for ordinal in 0..ROWS {
            let (append, expected, next) =
                bounded_trace_append(trace, checkpoint, ordinal, 1, "x".repeat(2048));
            factory
                .validate_append(&append.payload, append.reservation.record_count)
                .expect("one trace fits the head allowance");
            assert!(matches!(
                sink.apply(expected, &[append], next).expect("index trace"),
                DurableSinkApply::Applied
            ));
            checkpoint = next;
        }
    }
    assert_eq!(object_store.failed_puts.load(Ordering::Relaxed), 0);
    assert!(ROWS as usize * 2048 > resident.append_work.max_winner_bytes);
    let factory = reopen().expect("recover the uncovered tail within the same head cap");
    let _sink = factory.open_shard(shard).expect("reopened worker");
    assert_eq!(
        factory.load_checkpoint(trace).expect("replayed frontier"),
        Some(checkpoint)
    );
    let spans = factory
        .service()
        .query_traces(&TraceQuery {
            tenant: Arc::from("tenant-a"),
            partition: Some(trace),
            limit: ROWS as usize + 1,
            ..TraceQuery::default()
        })
        .expect("read recovered traces");
    assert_eq!(spans.len(), ROWS as usize);
    for (offset, span) in spans.iter().enumerate() {
        assert_eq!(span.record_ref.offset.get(), offset as u64);
        assert_eq!(span.name.as_ref(), format!("bounded-publication-{offset}"));
    }
}

#[test]
fn bounded_native_partitions_plateau_during_outage_and_recover_exactly() {
    bounded_outage(false, false);
}

#[test]
fn background_publication_retains_metrics_and_spans_once_until_recovery() {
    bounded_outage(true, false);
}

#[test]
fn placed_owner_retains_metrics_and_spans_during_an_outage() {
    bounded_outage(true, true);
}

fn bounded_outage(background: bool, placed: bool) {
    let directory = TempDir::new("bounded-native-publication");
    let object_store = Arc::new(UnavailableImmutableStore {
        local: LocalObjectStore::open(directory.0.join("objects")).expect("real local tier"),
        unavailable: AtomicBool::new(false),
        failed_puts: AtomicUsize::new(0),
    });
    let mut bounded =
        crate::EmbeddedTelemetryConfig::bounded_local(&directory.0, Duration::from_secs(3_600));
    bounded.store.tenant_partitions = 2;
    bounded = bounded.with_max_ram_bytes(512 * 1024);
    let limits = bounded.local_limits;
    let resident = limits.native_resident.expect("finite policy");
    let mut signals = limits.signals;
    let two = NonZeroU16::new(2).expect("two partitions");
    let one = NonZeroU16::new(1).expect("one physical owner");
    for signal in [&mut signals.logs, &mut signals.traces, &mut signals.metrics] {
        signal.logical_partitions = two;
        signal.physical_stripes = one;
    }
    let partitions = [crate::TRACES_TOPIC_ID, crate::METRICS_TOPIC_ID]
        .into_iter()
        .flat_map(|topic| {
            (0..2).map(move |id| TopicPartition::new(topic, LogicalPartitionId::new(id)))
        })
        .collect::<Vec<_>>();
    let config = OtlpSinkConfig {
        stripe: bounded.store.stripe,
        signals,
        correlations: limits.correlations,
        native_query_work: limits.native_query_work,
        native_resident: Some(resident),
        object_tier: Some(SinkObjectTierConfig {
            store: SharedTelemetryObjectStore::new(object_store.clone()),
            spool_directory: directory.0.join("spool"),
            control_cache_directory: directory.0.join("control-cache"),
            payload_cache_directory: directory.0.join("payload-cache"),
            partitions,
            // Deliberately oversized overrides cannot enlarge the effective
            // resident publication threshold in the factory.
            tier: ObjectTierConfig::default(),
            control_cache: limits.control_cache,
            payload_cache: limits.payload_cache,
            warm_local_cache_on_publish: false,
        }),
        ..OtlpSinkConfig::default()
    };
    let active_partitions = [
        (crate::METRICS_TOPIC_ID, 0),
        (crate::METRICS_TOPIC_ID, 1),
        (crate::TRACES_TOPIC_ID, 0),
        (crate::TRACES_TOPIC_ID, 1),
    ]
    .map(|(topic, id)| TopicPartition::new(topic, LogicalPartitionId::new(id)));
    let mut counts = [0_u64; 4];
    let mut checkpoints = active_partitions.map(DurableSinkCheckpoint::initial);
    let mut blocked = Vec::new();
    {
        let mut factory = TelemetrySinkFactory::new([ShardId::new(0)], config.clone())
            .expect("bounded real factory");
        if placed {
            factory.writer = Some(super::publication_qualification::owners::placement(
                &directory, 1,
            ));
        }
        if background {
            let budget = if placed {
                2 * Publisher::group_handoff_limit(
                    config
                        .object_tier
                        .as_ref()
                        .expect("tier")
                        .tier
                        .max_blocks_per_group,
                )
            } else {
                4 << 20
            };
            factory = factory
                .with_background_publication(2, budget, 1024 * 1024, None)
                .expect("shared publisher");
        }
        let service = factory.service();
        let sink = factory.open_shard(ShardId::new(0)).expect("real owner");
        for (index, partition) in active_partitions.into_iter().enumerate() {
            for _ in 0..4 {
                let (append, expected, next) =
                    bounded_signal_append(partition, checkpoints[index], counts[index]);
                factory
                    .validate_append(&append.payload, append.reservation.record_count)
                    .expect("preflight");
                sink.apply(expected, &[append], next)
                    .expect("healthy progression");
                checkpoints[index] = next;
                counts[index] += 1;
                assert!(
                    service.retained_payload_bytes().expect("sealed accounting")
                        <= resident.reserved_bytes(2, 2)
                );
            }
        }
        object_store.unavailable.store(true, Ordering::Release);
        for (index, partition) in active_partitions.into_iter().enumerate() {
            for attempt in 0..16 {
                let (append, expected, next) =
                    bounded_signal_append(partition, checkpoints[index], counts[index]);
                factory
                    .validate_append(&append.payload, append.reservation.record_count)
                    .expect("accepted append is bounded");
                counts[index] += 1;
                if sink
                    .apply(expected, std::slice::from_ref(&append), next)
                    .is_err()
                {
                    blocked.push((index, append, expected, next));
                    break;
                }
                checkpoints[index] = next;
                assert!(attempt < 15, "finite policy must trigger publication");
            }
        }
        assert_eq!(
            blocked.len(),
            4,
            "all four uniquely owned signal partitions encounter the outage"
        );
        let retained = service.retained_payload_bytes().expect("outage accounting");
        assert!(retained > 0 && retained <= resident.reserved_bytes(2, 2));
        for _ in 0..16 {
            for (_, append, expected, next) in &blocked {
                assert!(
                    sink.apply(*expected, std::slice::from_ref(append), *next)
                        .is_err()
                );
                assert_eq!(
                    factory
                        .load_checkpoint(expected.topic_partition)
                        .expect("checkpoint"),
                    Some(*expected)
                );
            }
            assert_eq!(
                service
                    .retained_payload_bytes()
                    .expect("same-boundary plateau"),
                retained
            );
        }
        assert!(object_store.failed_puts.load(Ordering::Relaxed) >= 4);
        object_store.unavailable.store(false, Ordering::Release);
        for (index, append, expected, next) in &blocked {
            sink.apply(*expected, std::slice::from_ref(append), *next)
                .expect("recovered publication");
            checkpoints[*index] = *next;
        }
        service
            .flush_object_tier()
            .expect("publish remaining healthy prefix");
        assert_eq!(
            service.retained_payload_bytes().expect("released payloads"),
            0
        );
        verify_bounded_signals(&service, active_partitions, counts);
        if background {
            let stats = service.publication_stats().expect("publisher stats");
            assert_eq!(
                (stats.jobs, stats.payload_bytes, stats.handoff_bytes),
                (0, 0, 0)
            );
            assert!(stats.failures >= 4 && stats.published_groups >= 4);
        }
    }
    let factory =
        TelemetrySinkFactory::new([ShardId::new(0)], config).expect("reopen published state");
    let service = factory.service();
    let _sink = factory.open_shard(ShardId::new(0)).expect("reopened owner");
    for (index, partition) in active_partitions.into_iter().enumerate() {
        assert_eq!(
            factory
                .load_checkpoint(partition)
                .expect("reopened checkpoint"),
            Some(checkpoints[index])
        );
    }
    verify_bounded_signals(&service, active_partitions, counts);
    if placed {
        eprintln!(
            "placed outage recovered traces and metrics on four partitions, counts {counts:?}"
        );
    }
}

fn bounded_signal_append(
    partition: TopicPartition,
    expected: DurableSinkCheckpoint,
    ordinal: u64,
) -> (DurableAppend, DurableSinkCheckpoint, DurableSinkCheckpoint) {
    if partition.topic_id == crate::TRACES_TOPIC_ID {
        return bounded_trace_append(
            partition,
            expected,
            ordinal,
            ordinal * 60_000_000_000 + 1,
            noise(ordinal as u32 + 1),
        );
    }
    let point = crate::DurableMetricPoint {
        stream_shard_id: ShardId::new(0),
        record_ref: crate::TelemetryRecordRef::for_signal(
            TelemetrySignal::Metrics,
            partition,
            expected.next_offset,
        ),
        identity: Arc::new(crate::MetricIdentity {
            tenant: Arc::from("tenant-a"),
            resource: Arc::new(crate::ResourceContext::default()),
            scope: Arc::new(crate::ScopeContext::default()),
            name: Arc::from("observed_cpu_pct"),
            unit: Arc::from("%"),
            kind: crate::MetricKind::Gauge,
            point_attributes: Arc::new(vec![crate::TelemetryAttribute::new(
                "source_partition",
                crate::TelemetryValue::Integer(i64::from(partition.partition_id.get())),
            )]),
        }),
        description: Arc::from("synthetic measured CPU source"),
        metadata: Arc::new(vec![crate::TelemetryAttribute::new(
            "fixture.source",
            crate::TelemetryValue::String(Arc::from(noise(ordinal as u32 + 1))),
        )]),
        start_time_unix_nanos: 0,
        timestamp_unix_nanos: ordinal + 1,
        flags: 0,
        value: crate::MetricValue::Gauge(crate::NumberValue::Integer(ordinal as i64)),
        exemplars: Arc::new(Vec::new()),
    };
    let event = crate::OtlpMetricEvent::from_durable(point).expect("real normalized point");
    let payload = crate::prepare_metric_envelope(partition, vec![event])
        .expect("native envelope")
        .encode()
        .expect("STEL bytes");
    bounded_append_boundary(partition, expected, ordinal, payload)
}

fn bounded_trace_append(
    partition: TopicPartition,
    expected: DurableSinkCheckpoint,
    ordinal: u64,
    timestamp: u64,
    value: String,
) -> (DurableAppend, DurableSinkCheckpoint, DurableSinkCheckpoint) {
    let mut trace_id = [0_u8; 16];
    trace_id[..8].copy_from_slice(&u64::from(partition.partition_id.get()).to_be_bytes());
    trace_id[8..].copy_from_slice(&(ordinal + 1).to_be_bytes());
    let request = ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            scope_spans: vec![ScopeSpans {
                spans: vec![Span {
                    trace_id: trace_id.to_vec(),
                    span_id: (ordinal + 1).to_be_bytes().to_vec(),
                    name: format!("bounded-publication-{ordinal}"),
                    start_time_unix_nano: timestamp,
                    end_time_unix_nano: timestamp + 1,
                    attributes: vec![KeyValue {
                        key: "fixture.payload".into(),
                        value: Some(AnyValue {
                            value: Some(Value::StringValue(value)),
                        }),
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    };
    let events = OtlpTelemetryDecoder
        .decode_traces("tenant-a", &request.encode_to_vec())
        .expect("real bounded trace decoding");
    let payload = crate::prepare_trace_envelope(partition, events)
        .expect("trace envelope")
        .encode()
        .expect("trace STEL");
    bounded_append_boundary(partition, expected, ordinal, payload)
}

fn bounded_append_boundary(
    partition: TopicPartition,
    expected: DurableSinkCheckpoint,
    ordinal: u64,
    payload: Vec<u8>,
) -> (DurableAppend, DurableSinkCheckpoint, DurableSinkCheckpoint) {
    let batch = u128::from(partition.partition_id.get()) * 1000 + u128::from(ordinal) + 1;
    let (mut append, _, _) = durable_append(partition, payload, batch);
    append.reservation.first_offset = expected.next_offset;
    append.reservation.last_offset = expected.next_offset;
    append.reservation.placement.sequence = expected.next_placement_sequence;
    let next = DurableSinkCheckpoint {
        topic_partition: partition,
        next_offset: LogicalOffset::new(expected.next_offset.get() + 1),
        next_placement_sequence: shard_stream_core::PlacementSequence::new(
            expected.next_placement_sequence.get() + 1,
        ),
    };
    (append, expected, next)
}

fn verify_bounded_signals(
    service: &TelemetryService,
    partitions: [TopicPartition; 4],
    counts: [u64; 4],
) {
    for (index, partition) in partitions.into_iter().enumerate() {
        if partition.topic_id == crate::TRACES_TOPIC_ID {
            let spans = service
                .query_traces(&TraceQuery {
                    tenant: Arc::from("tenant-a"),
                    partition: Some(partition),
                    limit: 32,
                    ..Default::default()
                })
                .expect("complete real bounded trace result");
            assert_eq!(spans.len(), counts[index] as usize);
            for (ordinal, span) in spans.iter().enumerate() {
                assert_eq!(span.name.as_ref(), format!("bounded-publication-{ordinal}"));
                assert_eq!(
                    span.start_time_unix_nanos,
                    ordinal as u64 * 60_000_000_000 + 1
                );
                assert_eq!(span.record_ref.offset.get(), ordinal as u64);
                assert_eq!(
                    span.attributes.as_ref(),
                    &vec![crate::TelemetryAttribute::new(
                        "fixture.payload",
                        crate::TelemetryValue::String(Arc::from(noise(ordinal as u32 + 1)))
                    )]
                );
            }
            continue;
        }
        let points = service
            .query_metrics(&MetricQuery {
                tenant: Arc::from("tenant-a"),
                partition: Some(partition),
                limit: 32,
                ..Default::default()
            })
            .expect("complete real resident/cold result");
        assert_eq!(points.len(), counts[index] as usize);
        for (ordinal, point) in points.iter().enumerate() {
            assert_eq!(point.timestamp_unix_nanos, ordinal as u64 + 1);
            assert_eq!(
                point.value,
                crate::MetricValue::Gauge(crate::NumberValue::Integer(ordinal as i64))
            );
            assert_eq!(point.record_ref.offset.get(), ordinal as u64);
        }
    }
}

struct UnavailableImmutableStore {
    local: LocalObjectStore,
    unavailable: AtomicBool,
    failed_puts: AtomicUsize,
}

impl UnavailableImmutableStore {
    fn check_put(&self) -> TelemetryResult<()> {
        if self.unavailable.load(Ordering::Acquire) {
            self.failed_puts.fetch_add(1, Ordering::Relaxed);
            Err(TelemetryError::ObjectStore(
                "injected immutable publication outage".into(),
            ))
        } else {
            Ok(())
        }
    }
}

impl TelemetryObjectStore for UnavailableImmutableStore {
    fn put_bytes_if_absent(&self, key: &str, bytes: &[u8]) -> TelemetryResult<ObjectMetadata> {
        self.check_put()?;
        self.local.put_bytes_if_absent(key, bytes)
    }

    fn put_file_if_absent(&self, key: &str, source: &Path) -> TelemetryResult<ObjectMetadata> {
        self.check_put()?;
        self.local.put_file_if_absent(key, source)
    }

    fn get(&self, key: &str, max_bytes: u64) -> TelemetryResult<Vec<u8>> {
        self.local.get(key, max_bytes)
    }

    fn get_range(&self, key: &str, range: Range<u64>) -> TelemetryResult<Vec<u8>> {
        self.local.get_range(key, range)
    }

    fn head(&self, key: &str) -> TelemetryResult<Option<ObjectMetadata>> {
        self.local.head(key)
    }

    fn delete(&self, key: &str) -> TelemetryResult<()> {
        self.local.delete(key)
    }

    fn compare_and_swap(
        &self,
        key: &str,
        expected: Option<&str>,
        bytes: &[u8],
    ) -> TelemetryResult<ObjectMetadata> {
        self.local.compare_and_swap(key, expected, bytes)
    }
}

fn noise(mut state: u32) -> String {
    (0..2048)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 17;
            state ^= state << 5;
            char::from(b'!' + (state % 90) as u8)
        })
        .collect()
}

#[test]
fn trace_publication_outage_retries_keep_resident_bytes_and_checkpoint_stable() {
    const SPANS: u32 = 128;
    let directory = TempDir::new("trace-publication-retry");
    let object_store = Arc::new(UnavailableImmutableStore {
        local: LocalObjectStore::open(directory.0.join("objects"))
            .expect("real local immutable store"),
        unavailable: AtomicBool::new(false),
        failed_puts: AtomicUsize::new(0),
    });
    let partition = TopicPartition::new(crate::TRACES_TOPIC_ID, LogicalPartitionId::new(0));
    let mut signals = ShardTelemetryConfig::default();
    signals.traces.logical_partitions = NonZeroU16::new(1).expect("one trace partition");
    signals.traces.physical_stripes = NonZeroU16::new(1).expect("one trace owner");
    signals.traces.head_memory_bytes_per_stripe = 64 * 1024;
    let config = OtlpSinkConfig {
        signals,
        correlations: CorrelationConfig::disabled(),
        object_tier: Some(SinkObjectTierConfig {
            store: SharedTelemetryObjectStore::new(object_store.clone()),
            spool_directory: directory.0.join("spool"),
            control_cache_directory: directory.0.join("control-cache"),
            payload_cache_directory: directory.0.join("payload-cache"),
            partitions: vec![partition],
            tier: ObjectTierConfig {
                target_group_payload_bytes: 1,
                max_group_payload_bytes: 8 * 1024 * 1024,
                max_blocks_per_group: 1024,
                max_control_object_bytes: 1024 * 1024,
                retirement_grace: Duration::ZERO,
                ..ObjectTierConfig::default()
            },
            control_cache: SsdCacheConfig {
                max_bytes: 16 * 1024 * 1024,
                chunk_bytes: 64 * 1024,
                max_read_bytes: 8 * 1024 * 1024,
                memory_bytes: 1024 * 1024,
                parsed_memory_bytes: 1024 * 1024,
            },
            payload_cache: SsdCacheConfig {
                max_bytes: 16 * 1024 * 1024,
                chunk_bytes: 64 * 1024,
                max_read_bytes: 8 * 1024 * 1024,
                memory_bytes: 1024 * 1024,
                parsed_memory_bytes: 0,
            },
            warm_local_cache_on_publish: false,
        }),
        ..OtlpSinkConfig::default()
    };
    let request = ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            scope_spans: vec![ScopeSpans {
                spans: (1..=SPANS)
                    .map(|index| {
                        let mut trace_id = [0u8; 16];
                        trace_id[..8].copy_from_slice(&u64::from(index).to_be_bytes());
                        let start = u64::from(index) * 60_000_000_000;
                        Span {
                            trace_id: trace_id.to_vec(),
                            span_id: u64::from(index).to_be_bytes().to_vec(),
                            name: format!("publication-fixture-{index}"),
                            start_time_unix_nano: start,
                            end_time_unix_nano: start + 1_000_000_000,
                            attributes: vec![KeyValue {
                                key: "fixture.payload".into(),
                                value: Some(AnyValue {
                                    value: Some(Value::StringValue(noise(index))),
                                }),
                                ..KeyValue::default()
                            }],
                            ..Span::default()
                        }
                    })
                    .collect(),
                ..ScopeSpans::default()
            }],
            ..ResourceSpans::default()
        }],
    };
    let events = OtlpTelemetryDecoder
        .decode_traces("tenant-a", &request.encode_to_vec())
        .expect("real OTLP trace decoding");
    let payload = crate::prepare_trace_envelope(partition, events)
        .expect("native trace envelope")
        .encode()
        .expect("actual STEL payload");
    let (mut append, expected, mut next) = durable_append(partition, payload, 91);
    append.reservation.record_count = NonZeroU32::new(SPANS).expect("trace count");
    append.reservation.last_offset = LogicalOffset::new(u64::from(SPANS) - 1);
    next.next_offset = LogicalOffset::new(u64::from(SPANS));
    let query = TraceQuery {
        tenant: Arc::from("tenant-a"),
        partition: Some(partition),
        limit: SPANS as usize + 1,
        ..Default::default()
    };
    let original;
    {
        let factory = TelemetrySinkFactory::new([ShardId::new(0)], config.clone())
            .expect("real tiered sink factory");
        factory
            .validate_append(&append.payload, append.reservation.record_count)
            .expect("actual append validation");
        let service = factory.service();
        let sink = factory
            .open_shard(ShardId::new(0))
            .expect("actual owner worker");
        object_store.unavailable.store(true, Ordering::Release);
        assert!(
            sink.apply(expected, std::slice::from_ref(&append), next)
                .is_err()
        );
        assert!(
            object_store.failed_puts.load(Ordering::Relaxed) > 0,
            "fixture must reach immutable publication"
        );
        let resident = service
            .retained_payload_bytes()
            .expect("real resident sealed payloads");
        assert!(
            resident > 64 * 1024,
            "fixture must seal more payload than the bounded recent retry state can retain"
        );
        original = service
            .query_traces(&query)
            .expect("original logical spans remain visible during outage");
        assert_eq!(original.len(), SPANS as usize);
        for (index, span) in original.iter().enumerate() {
            assert_eq!(
                span.name.as_ref(),
                format!("publication-fixture-{}", index + 1)
            );
        }
        for _ in 0..16 {
            assert!(
                sink.apply(expected, std::slice::from_ref(&append), next)
                    .is_err()
            );
            assert_eq!(
                service
                    .retained_payload_bytes()
                    .expect("resident retry accounting"),
                resident,
                "same-boundary retries must plateau"
            );
            assert_eq!(
                factory
                    .load_checkpoint(partition)
                    .expect("unchanged checkpoint")
                    .unwrap_or(expected),
                expected
            );
        }
        let mut changed = append.clone();
        changed.payload = Bytes::from_static(b"changed retry payload");
        let error = sink
            .apply(expected, &[changed], next)
            .expect_err("changed retry must fail before indexing");
        assert!(
            error
                .to_string()
                .contains("already indexed publication boundary")
        );
        assert_eq!(
            service
                .retained_payload_bytes()
                .expect("unchanged after conflicting retry"),
            resident
        );
        assert_eq!(
            service
                .query_traces(&query)
                .expect("conflicting retry cannot change spans"),
            original
        );

        object_store.unavailable.store(false, Ordering::Release);
        assert_eq!(
            sink.apply(expected, std::slice::from_ref(&append), next)
                .expect("original publication recovers"),
            DurableSinkApply::Applied
        );
        assert_eq!(
            factory
                .load_checkpoint(partition)
                .expect("committed checkpoint"),
            Some(next)
        );
        assert_eq!(
            service
                .retained_payload_bytes()
                .expect("published blocks released"),
            0
        );
        assert_eq!(
            service.query_traces(&query).expect("exact published spans"),
            original
        );
    }
    let recovered = TelemetrySinkFactory::new([ShardId::new(0)], config)
        .expect("reopen actual published catalog");
    let service = recovered.service();
    let _sink = recovered
        .open_shard(ShardId::new(0))
        .expect("recovered worker");
    assert_eq!(
        recovered
            .load_checkpoint(partition)
            .expect("recovered boundary"),
        Some(next)
    );
    assert_eq!(
        service
            .query_traces(&query)
            .expect("exact cold spans after restart"),
        original
    );
}
