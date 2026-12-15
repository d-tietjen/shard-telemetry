use std::collections::BTreeMap;
use std::time::{SystemTime, UNIX_EPOCH};

use opentelemetry_proto::tonic::{
    collector::trace::v1::ExportTraceServiceRequest,
    trace::v1::{ResourceSpans, ScopeSpans, Span},
};
use prost::Message;

use super::*;
use crate::{
    NativeQuery, NativeQueryDirection, OtlpTelemetryDecoder, ResourceContext, StripeConfig,
    TelemetryValue, TraceId, TraceQuery,
};

#[test]
fn embedded_budget_builder_bounds_local_and_s3_managed_storage() {
    let local = EmbeddedTelemetryConfig::bounded_local(
        std::env::temp_dir().join("shard-telemetry-unused-budget-config"),
        Duration::from_secs(5 * 60),
    )
    .with_storage_budgets(256 * 1024 * 1024, 1024 * 1024 * 1024);
    local.validate().expect("local budgets validate");
    assert_eq!(local.local_limits.append_submission_threads, Some(1));
    assert_eq!(local.local_limits.durable_sink_threads, Some(1));
    let mut parallel_store = local.store.clone();
    parallel_store.shard_count = 4;
    let parallel = EmbeddedTelemetryConfig::new(parallel_store);
    assert_eq!(parallel.local_limits.append_submission_threads, Some(4));
    assert_eq!(parallel.local_limits.durable_sink_threads, Some(4));
    assert!(local.local_limits.queue_bytes_per_shard < 128 * 1024 * 1024);
    assert!(
        local
            .local_limits
            .max_object_payload_bytes_per_partition
            .is_some()
    );
    assert_eq!(local.object_tier.retirement_grace, Duration::ZERO);
    for ram_first in [true, false] {
        let config = EmbeddedTelemetryConfig::bounded_local(
            std::env::temp_dir().join("shard-telemetry-unused-small-ssd-config"),
            Duration::from_secs(60),
        );
        let small_ssd = if ram_first {
            config
                .with_max_ram_bytes(64 * 1024 * 1024)
                .with_max_ssd_bytes(1024 * 1024)
        } else {
            config
                .with_max_ssd_bytes(1024 * 1024)
                .with_max_ram_bytes(64 * 1024 * 1024)
        };
        small_ssd
            .validate()
            .expect("either builder order clamps to the smaller group allowance");
        let resident = small_ssd
            .local_limits
            .native_resident
            .expect("resident policy");
        assert!(
            resident.max_payload_bytes_per_partition
                <= small_ssd.object_tier.max_group_payload_bytes
        );
        assert!(
            resident.append_work.max_encoded_block_bytes as u64
                <= resident.publication_target_bytes()
        );
    }

    let archived = EmbeddedTelemetryConfig::bounded(
        std::env::temp_dir().join("shard-telemetry-unused-s3-budget-config"),
        Duration::from_secs(60 * 60),
        EmbeddedEvictionPolicy::OffloadToS3(S3ObjectStoreConfig {
            bucket: "telemetry-archive".into(),
            prefix: "device-a".into(),
            region: Some("us-east-1".into()),
            endpoint: None,
            allow_http: false,
            virtual_hosted_style: false,
        }),
    )
    .with_storage_budgets(256 * 1024 * 1024, 1024 * 1024 * 1024);
    archived.validate().expect("S3 budgets validate");
    assert_eq!(archived.local_limits.durable_sink_threads, Some(3));
    let publication = archived
        .s3_publication_limits()
        .expect("publication plan is valid")
        .expect("explicit S3 reserve");
    assert_eq!(publication.max_upload_bytes, 32 * 1024 * 1024);
    assert_eq!(
        archived
            .local_limits
            .native_query_work
            .expect("query limits")
            .max_winner_bytes,
        (256 * 1024 * 1024 - publication.max_upload_bytes) / 16,
    );
    let mut unbudgeted = archived.clone();
    unbudgeted.max_ram_bytes = None;
    assert!(
        unbudgeted
            .s3_publication_limits()
            .expect("unbudgeted S3")
            .is_none()
    );
    let underfunded = archived.clone().with_max_ram_bytes(8 * 1024 * 1024);
    let error =
        EmbeddedTelemetryRuntime::open(underfunded).expect_err("one publication cannot fit");
    assert!(error.to_string().contains("cannot reserve S3 publication"));
    assert!(archived.store.object_store_directory.is_none());
    assert!(archived.store.s3_object_store.is_some());
    assert!(
        archived
            .local_limits
            .max_object_payload_bytes_per_partition
            .is_none()
    );
    assert_eq!(
        archived.local_limits.control_cache.max_bytes
            + archived.local_limits.payload_cache.max_bytes
            + archived.local_limits.max_lifetime_rollup_bytes,
        1024 * 1024 * 1024
    );

    let mut multi_shard = EmbeddedTelemetryConfig::bounded_local(
        std::env::temp_dir().join("shard-telemetry-unused-multi-shard-config"),
        Duration::from_secs(5 * 60),
    );
    multi_shard.store.shard_count = 4;
    multi_shard.store.tenant_partitions = 1;
    let multi_shard = multi_shard.with_max_ram_bytes(64 * 1024 * 1024);
    multi_shard
        .validate()
        .expect("multi-shard budget validates");
    assert!(
        u64::try_from(multi_shard.local_limits.queue_bytes_per_shard)
            .expect("queue bytes")
            .saturating_mul(u64::from(multi_shard.store.shard_count))
            <= 64 * 1024 * 1024 / 16
    );
}

#[test]
fn ram_budgets_disable_retained_correlation_navigation_and_reject_overrides() {
    let config = EmbeddedTelemetryConfig::bounded_local(
        std::env::temp_dir().join("shard-telemetry-unused-correlation-budget"),
        Duration::from_secs(60),
    );
    assert_eq!(
        config.local_limits.correlations,
        crate::CorrelationConfig::default()
    );
    for ram in [8 * 1024 * 1024, 64 * 1024 * 1024] {
        let bounded = config.clone().with_max_ram_bytes(ram);
        assert_eq!(
            bounded.local_limits.correlations,
            crate::CorrelationConfig::disabled()
        );
        bounded.validate().expect("RAM budget");
        let mut override_limits = bounded.local_limits.clone();
        override_limits.correlations = crate::CorrelationConfig::default();
        assert!(
            bounded
                .with_local_limits(override_limits)
                .validate()
                .is_err()
        );
    }
}

#[test]
fn ram_budget_requires_an_immutable_tier_even_with_a_recovery_journal() {
    let mut config = EmbeddedTelemetryConfig::bounded_local(
        std::env::temp_dir().join("shard-telemetry-unused-no-tier-budget"),
        Duration::from_secs(60),
    );
    config.store.object_store_directory = None;
    config.store.recovery_journal = true;
    config
        .validate()
        .expect("unbudgeted journal-only configuration remains supported");
    let error = config
        .with_max_ram_bytes(8 * 1024 * 1024)
        .validate()
        .expect_err("a journal cannot release sealed native payloads");
    assert!(error.to_string().contains("immutable object tier"));
}

#[test]
fn native_query_work_limits_scale_across_physical_owners_and_reject_unsafe_overrides() {
    for ram in [8 * 1024 * 1024, 64 * 1024 * 1024] {
        let mut config = EmbeddedTelemetryConfig::bounded_local(
            std::env::temp_dir().join("shard-telemetry-unused-query-work-budget"),
            Duration::from_secs(60),
        );
        config.store.shard_count = 4;
        config.store.tenant_partitions = 1;
        let bounded = config.with_max_ram_bytes(ram);
        bounded.validate().expect("physical-owner work policy");
        let work = bounded.local_limits.native_query_work.expect("finite work");
        assert_eq!(work.max_winner_bytes as u64 * 4, ram / 16);
        assert_eq!(work.max_encoded_block_bytes as u64 * 4, ram / 16);
        assert!(work.max_winner_records > 0);
        for kind in ["missing", "rows", "bytes", "zero"] {
            let mut local_limits = bounded.local_limits.clone();
            if kind == "missing" {
                local_limits.native_query_work = None;
            } else {
                let limits = local_limits.native_query_work.as_mut().expect("work");
                match kind {
                    "rows" => limits.max_winner_records += 1,
                    "bytes" => limits.max_winner_bytes += 1,
                    "zero" => limits.max_decoded_records = 0,
                    _ => unreachable!(),
                }
            }
            assert!(
                bounded
                    .clone()
                    .with_local_limits(local_limits)
                    .validate()
                    .is_err(),
                "{kind}"
            );
        }
    }
}

#[test]
fn native_resident_policy_cannot_be_removed_or_enlarged_after_ram_configuration() {
    let mut config = EmbeddedTelemetryConfig::bounded_local(
        std::env::temp_dir().join("shard-telemetry-unused-resident-budget"),
        Duration::from_secs(60),
    );
    assert!(config.local_limits.native_resident.is_none());
    config.store.tenant_partitions = 256;
    let bounded = config.with_max_ram_bytes(64 * 1024 * 1024);
    bounded
        .validate()
        .expect("partition and owner reserves fit");
    for kind in ["missing", "partition", "decoded", "encoded"] {
        let mut limits = bounded.local_limits.clone();
        if kind == "missing" {
            limits.native_resident = None;
        } else {
            let resident = limits.native_resident.as_mut().expect("resident limits");
            match kind {
                "partition" => resident.max_payload_bytes_per_partition += 1,
                "decoded" => resident.append_work.max_winner_bytes += 1,
                "encoded" => resident.append_work.max_encoded_block_bytes += 1,
                _ => unreachable!(),
            }
        }
        assert!(
            bounded
                .clone()
                .with_local_limits(limits)
                .validate()
                .is_err(),
            "{kind}"
        );
    }
}

#[test]
fn direct_embedded_log_path_is_lifecycle_checked_and_avoids_the_native_listener() {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    let directory = std::env::temp_dir().join(format!(
        "shard-telemetry-embedded-direct-{}-{nonce}",
        std::process::id()
    ));
    let runtime =
        EmbeddedTelemetryRuntime::open(EmbeddedTelemetryConfig::new(DurableTelemetryConfig {
            data_directory: directory.clone(),
            object_store_directory: None,
            s3_object_store: None,
            recovery_journal: false,
            retention: None,
            shard_count: 1,
            tenant_partitions: 1,
            append_linger: Duration::from_micros(250),
            stripe: StripeConfig::default(),
            indexed_ack_timeout: Duration::from_secs(30),
        }))
        .expect("runtime opens");
    assert_eq!(runtime.telemetry_partition_count(), 1);
    assert_eq!(runtime.maximum_append_bytes(), 1024 * 1024);
    let event = OtlpLogEvent {
        timestamp_unix_nanos: 42,
        message: Arc::from("embedded fast path"),
        body: Some(TelemetryValue::String(Arc::from("embedded fast path"))),
        resource: Arc::new(ResourceContext::default()),
        ..OtlpLogEvent::default()
    };

    assert!(
        runtime
            .append_log_events("tenant-a", vec![event.clone()], true)
            .is_err()
    );
    runtime.mark_ready().expect("runtime ready");
    let acknowledgement = runtime
        .append_log_events("tenant-a", vec![event.clone()], true)
        .expect("direct append");
    assert_eq!(acknowledgement.partitions.len(), 1);
    let logs = runtime
        .query_native(&NativeQuery {
            tenant: "tenant-a".to_owned(),
            labels: BTreeMap::new(),
            terms: vec!["fast".to_owned()],
            start_timestamp_unix_nanos: None,
            end_timestamp_unix_nanos: None,
            limit: 10,
            direction: NativeQueryDirection::OldestFirst,
        })
        .expect("query");
    assert_eq!(logs.len(), 1);
    assert_eq!(logs[0].line, "embedded fast path");

    let trace_id = TraceId::from_bytes([7; 16]).expect("trace ID");
    let trace_request = ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            scope_spans: vec![ScopeSpans {
                spans: vec![Span {
                    trace_id: trace_id.as_bytes().to_vec(),
                    span_id: vec![8; 8],
                    name: "embedded direct span".into(),
                    start_time_unix_nano: 50,
                    end_time_unix_nano: 60,
                    ..Span::default()
                }],
                ..ScopeSpans::default()
            }],
            ..ResourceSpans::default()
        }],
    };
    let spans = OtlpTelemetryDecoder
        .decode_traces("tenant-a", &trace_request.encode_to_vec())
        .expect("spans decode");
    let acknowledgement = runtime
        .append_trace_events(spans, true)
        .expect("direct trace append");
    assert_eq!(acknowledgement.partitions.len(), 1);
    let traces = runtime
        .query_traces(&TraceQuery {
            tenant: Arc::from("tenant-a"),
            trace_id: Some(trace_id),
            limit: 10,
            ..TraceQuery::default()
        })
        .expect("trace query");
    assert_eq!(traces.len(), 1);
    assert_eq!(traces[0].name.as_ref(), "embedded direct span");

    runtime.drain().expect("drain");
    assert!(
        runtime
            .append_log_events("tenant-a", vec![event], true)
            .is_err()
    );
    drop(runtime);
    std::fs::remove_dir_all(directory).expect("cleanup");
}

#[test]
fn built_in_worker_runs_retention_and_reports_health() {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    let directory = std::env::temp_dir().join(format!(
        "shard-telemetry-embedded-maintenance-{}-{nonce}",
        std::process::id()
    ));
    let runtime = Arc::new(
        EmbeddedTelemetryRuntime::open(EmbeddedTelemetryConfig::bounded_local(
            directory.clone(),
            Duration::from_secs(60),
        ))
        .expect("runtime opens"),
    );
    runtime.mark_ready().expect("runtime ready");
    let worker = runtime
        .spawn_maintenance(Duration::from_millis(5))
        .expect("maintenance starts");
    assert!(runtime.spawn_maintenance(Duration::from_millis(5)).is_err());
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    loop {
        if runtime.storage_health().expect("health").retention_runs > 0 {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "maintenance did not run before the deadline"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    let health = runtime.storage_health().expect("health");
    assert!(health.last_successful_maintenance_unix_seconds.is_some());
    worker.shutdown().expect("maintenance stops");
    runtime
        .spawn_maintenance(Duration::from_millis(5))
        .expect("maintenance can restart")
        .shutdown()
        .expect("restarted maintenance stops");
    runtime.drain().expect("runtime drains");
    drop(runtime);
    std::fs::remove_dir_all(directory).expect("cleanup");
}

#[test]
fn profiled_s3_memory_reserves_both_paths_and_refuses_oversubscription() {
    const CAP: u64 = 256 << 20;
    let config = EmbeddedTelemetryConfig::bounded(
        "unused",
        Duration::from_secs(600),
        EmbeddedEvictionPolicy::OffloadToS3(S3ObjectStoreConfig {
            bucket: "telemetry".into(),
            prefix: "test".into(),
            region: Some("us-east-1".into()),
            endpoint: None,
            allow_http: false,
            virtual_hosted_style: false,
        }),
    );
    let plan = |profile| {
        let mut configured = config.clone().with_memory_profile(profile, CAP);
        let plan = configured.memory_plan().expect("plan").expect("cap");
        eprintln!("{profile:?} {plan:?} charged {}", plan.charged_bytes());
        assert!(plan.charged_bytes() <= CAP);
        assert!(plan.queues > 0 && plan.append_work > 0 && plan.query_work > 0);
        assert!(plan.publication >= crate::S3ObjectStorePublicationLimits::MIN_UPLOAD_BYTES as u64);
        configured.local_limits.payload_cache.memory_bytes = CAP;
        assert!(configured.validate().is_err());
        assert!(
            config
                .clone()
                .with_memory_profile(profile, 24 << 20)
                .validate()
                .is_err()
        );
        plan
    };
    let writer = plan(EmbeddedMemoryProfile::Writer);
    let reader = plan(EmbeddedMemoryProfile::Reader);
    assert!(writer.queues > reader.queues && writer.publication > reader.publication);
    assert!(writer.heads > reader.heads && reader.caches > writer.caches);
    assert!(reader.catalog > writer.catalog && reader.query_work > writer.query_work);
}

#[test]
fn profiled_writer_drains_partial_tail_and_reader_can_resume_writes() {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("profiled-log-{}-{nonce}", std::process::id()));
    let config = EmbeddedTelemetryConfig::bounded_local(&dir, Duration::from_secs(600));
    for (offset, profile) in [
        (0, EmbeddedMemoryProfile::Writer),
        (1, EmbeddedMemoryProfile::Reader),
    ] {
        let runtime =
            EmbeddedTelemetryRuntime::open(config.clone().with_memory_profile(profile, 64 << 20))
                .expect("open");
        runtime.mark_ready().expect("ready");
        let event = OtlpLogEvent {
            timestamp_unix_nanos: nonce as u64 + offset,
            message: Arc::from("test"),
            ..OtlpLogEvent::default()
        };
        let ack = runtime
            .append_log_events("a", vec![event], true)
            .expect("write");
        assert_eq!(ack.partitions[0].first_offset, offset);
        let rows = runtime
            .query_native(&NativeQuery {
                tenant: "a".into(),
                labels: BTreeMap::new(),
                terms: vec![],
                start_timestamp_unix_nanos: None,
                end_timestamp_unix_nanos: None,
                limit: 10,
                direction: NativeQueryDirection::OldestFirst,
            })
            .expect("read");
        assert_eq!(rows.len() as u64, offset + 1);
        runtime.drain().expect("drain");
    }
    std::fs::remove_dir_all(dir).expect("cleanup");
}

fn read_demo_lines(db: &EmbeddedTelemetryRuntime) -> Vec<String> {
    db.query_native(&NativeQuery {
        tenant: "demo".into(),
        labels: BTreeMap::new(),
        terms: vec![],
        start_timestamp_unix_nanos: None,
        end_timestamp_unix_nanos: None,
        limit: 4,
        direction: NativeQueryDirection::OldestFirst,
    })
    .expect("query")
    .into_iter()
    .map(|entry| entry.line.to_string())
    .collect::<Vec<_>>()
}

#[test]
fn detached_archive_requires_the_original_source_before_writing() {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    let root = std::env::temp_dir().join(format!("archive-{}-{nonce}", std::process::id()));
    let open = |local: &str, profile| {
        let mut config =
            EmbeddedTelemetryConfig::bounded_local(root.join(local), Duration::from_secs(600));
        config.store.object_store_directory = Some(root.join("archive"));
        let runtime = EmbeddedTelemetryRuntime::open(config.with_memory_profile(profile, 64 << 20))
            .expect("open");
        runtime.mark_ready().expect("ready");
        runtime
    };
    let write = |db: &EmbeddedTelemetryRuntime, body: &'static str, indexed| {
        db.append_log_events(
            "demo",
            vec![OtlpLogEvent {
                message: Arc::from(body),
                timestamp_unix_nanos: nonce as u64 + u64::from(body != "first"),
                ..Default::default()
            }],
            indexed,
        )
    };
    {
        let original = open("source", EmbeddedMemoryProfile::Writer);
        assert!(!original.is_read_only());
        let ack = write(&original, "first", true).expect("initial write");
        assert_eq!(ack.partitions[0].first_offset, 0);
        original.drain().expect("publish");
    }
    for profile in [
        EmbeddedMemoryProfile::Writer,
        EmbeddedMemoryProfile::Reader,
        EmbeddedMemoryProfile::Balanced,
    ] {
        let detached = open("empty", profile);
        assert!(detached.is_read_only());
        assert_eq!(read_demo_lines(&detached), ["first"]);
        assert!(detached.compact_retention().is_err());
        let rollups = root.join("empty/lifetime-metric-rollups-v1.msgpack");
        assert!(!rollups.exists());
        assert!(
            detached
                .query_lifetime_metric_rollups("demo", None)
                .expect("local rollups")
                .is_empty()
        );
        assert!(!rollups.exists());
        #[cfg(feature = "fast-telemetry")]
        let detached = {
            let detached = Arc::new(detached);
            let metrics =
                ::fast_telemetry::Runtime::new(::fast_telemetry::RuntimeConfig::default());
            let result = crate::FastTelemetryExporter::new(
                metrics,
                Arc::clone(&detached),
                crate::FastTelemetryConfig::new("demo", "archive"),
            );
            assert!(matches!(result, Err(error) if error.to_string().contains("read-only")));
            detached
        };
        for indexed in [true, false] {
            let error = write(&detached, "lost", indexed).expect_err("cannot reuse offset 0");
            assert!(error.to_string().contains("read-only"), "{error}");
        }
        detached.drain().expect("close reader");
    }
    {
        let original = open("source", EmbeddedMemoryProfile::Reader);
        assert!(!original.is_read_only());
        let ack = write(&original, "second", false).expect("resume");
        assert_eq!(ack.partitions[0].first_offset, 1);
        original.drain().expect("publish");
    }
    {
        let observer = open("observer", EmbeddedMemoryProfile::Reader);
        assert_eq!(read_demo_lines(&observer), ["first", "second"]);
        observer.drain().expect("close reader");
    }
    std::fs::remove_dir_all(root).expect("cleanup");
}

#[test]
fn archive_snapshot_during_drain_reader_profile() {
    check_archive_snapshot_during_drain(EmbeddedMemoryProfile::Reader);
}

#[test]
fn archive_snapshot_during_drain_writer_profile() {
    check_archive_snapshot_during_drain(EmbeddedMemoryProfile::Writer);
}

fn check_archive_snapshot_during_drain(profile: EmbeddedMemoryProfile) {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_nanos() as u64;
    let root =
        std::env::temp_dir().join(format!("snapshot-{profile:?}-{}-{now}", std::process::id()));
    let open = |name: &str| {
        let mut config =
            EmbeddedTelemetryConfig::bounded_local(root.join(name), Duration::from_secs(600))
                .with_memory_profile(profile, 64 << 20);
        config.store.object_store_directory = Some(root.join("archive"));
        // The two runtimes do not share a lease registry.
        config.object_tier.retirement_grace = Duration::from_secs(60);
        let plan = config.memory_plan().expect("plan").expect("bounded");
        assert!(plan.charged_bytes() <= 64 << 20);
        let start = std::time::Instant::now();
        let runtime = EmbeddedTelemetryRuntime::open(config).expect("open");
        runtime.mark_ready().expect("attach");
        eprintln!(
            "{profile:?} {name} ready_us={} charged_bytes={}",
            start.elapsed().as_micros(),
            plan.charged_bytes()
        );
        runtime
    };
    {
        let writer = open("source");
        let write = |index: u64| {
            writer
                .append_log_events(
                    "demo",
                    vec![OtlpLogEvent {
                        timestamp_unix_nanos: now + index,
                        message: Arc::from(format!("line {index}")),
                        ..Default::default()
                    }],
                    true,
                )
                .expect("append");
        };
        write(0);
        writer
            .store
            .flush(Duration::from_secs(30))
            .expect("first generation");
        let snapshot = open("before");
        assert!(snapshot.is_read_only());
        write(1);
        std::thread::scope(|scope| {
            let drain = scope.spawn(|| writer.drain());
            assert_eq!(read_demo_lines(&snapshot), ["line 0"]);
            drain.join().expect("thread").expect("publish tail");
        });
        assert_eq!(read_demo_lines(&snapshot), ["line 0"]);
        snapshot.drain().expect("close old snapshot");
    }
    {
        let current = open("after");
        assert!(current.is_read_only());
        assert_eq!(read_demo_lines(&current), ["line 0", "line 1"]);
        current.drain().expect("close current snapshot");
    }
    std::fs::remove_dir_all(root).expect("cleanup");
}
