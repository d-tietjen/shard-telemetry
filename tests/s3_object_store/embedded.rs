//! Real embedded runtime, fresh reader and an isolated disposable S3 prefix.
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures_util::TryStreamExt;
use object_store::aws::AmazonS3Builder;
use object_store::{ObjectStore, ObjectStoreExt};
use opentelemetry_proto::tonic::{
    collector::trace::v1::ExportTraceServiceRequest,
    trace::v1::{ResourceSpans, ScopeSpans, Span},
};
use prost::Message;
use shard_stream_core::{LogicalOffset, LogicalPartitionId, ShardId, TopicPartition};
use shard_telemetry::{
    DurableMetricPoint, DurableTelemetryStore, EmbeddedEvictionPolicy, EmbeddedMemoryProfile,
    EmbeddedTelemetryConfig, EmbeddedTelemetryRuntime, LokiStore, MetricIdentity, MetricKind,
    MetricQuery, MetricValue, NativeQuery, NativeQueryDirection, NumberValue, OtlpLogEvent,
    OtlpTelemetryDecoder, ResourceContext, S3ObjectStoreConfig, ScopeContext, TelemetryRecordRef,
    TelemetrySignal, TraceId, TraceQuery,
};

#[path = "aggregating.rs"]
mod aggregating;
#[path = "history.rs"]
mod history;
#[path = "joins.rs"]
mod joins;
#[path = "materialized.rs"]
mod materialized;
#[path = "measure.rs"]
mod measure;
#[path = "projection.rs"]
mod projection;
#[path = "refresh.rs"]
mod refresh;
#[path = "refresh_controls.rs"]
mod refresh_controls;
#[path = "refresh_history.rs"]
mod refresh_history;
#[path = "summing.rs"]
mod summing;

#[path = "repack.rs"]
mod repack;

pub(super) struct Fixture {
    pub(super) directory: std::path::PathBuf,
    pub(super) s3: S3ObjectStoreConfig,
}

impl Fixture {
    fn open_sparse(&self, name: &str, profile: EmbeddedMemoryProfile) -> EmbeddedTelemetryRuntime {
        let mut config = EmbeddedTelemetryConfig::bounded(
            self.directory.join(name),
            Duration::from_secs(3600),
            EmbeddedEvictionPolicy::OffloadToS3(self.s3.clone()),
        );
        config.store.shard_count = 8;
        config.store.tenant_partitions = 16;
        let config =
            EmbeddedTelemetryConfig::new(config.store).with_memory_profile(profile, 2 << 30);
        // The disposable MinIO fixture also supplies strong listing consistency.
        // Leave the ordinary AWS reader on its default path.
        let store = if self.s3.endpoint.is_some() {
            EmbeddedTelemetryRuntime::open_with_consistent_s3_listing(config)
        } else {
            EmbeddedTelemetryRuntime::open(config)
        }
        .expect("open");
        store.mark_ready().expect("ready");
        store
    }

    fn open(&self, name: &str, profile: EmbeddedMemoryProfile) -> EmbeddedTelemetryRuntime {
        let runtime = self.open_unready(name, profile);
        runtime.mark_ready().expect("ready");
        runtime
    }

    fn open_unready(&self, name: &str, profile: EmbeddedMemoryProfile) -> EmbeddedTelemetryRuntime {
        let mut config = EmbeddedTelemetryConfig::bounded(
            self.directory.join(name),
            Duration::from_secs(3600),
            EmbeddedEvictionPolicy::OffloadToS3(self.s3.clone()),
        )
        .with_memory_profile(profile, 256 << 20);
        config.object_tier.target_group_payload_bytes = 1;
        measure::wait_for_publisher(&config.store.data_directory);
        EmbeddedTelemetryRuntime::open(config).expect("open")
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.directory);
        // Only test teardown enumerates individual objects for deletion.
        let mut builder = AmazonS3Builder::from_env()
            .with_bucket_name(&self.s3.bucket)
            .with_allow_http(self.s3.allow_http)
            .with_virtual_hosted_style_request(self.s3.virtual_hosted_style);
        if let Some(endpoint) = &self.s3.endpoint {
            builder = builder.with_endpoint(endpoint);
        }
        if let Some(region) = &self.s3.region {
            builder = builder.with_region(region);
        }
        let result = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("test cleanup runtime")
            .block_on(async {
                let store = builder.build()?;
                let prefix = object_store::path::Path::from(self.s3.prefix.clone());
                let files: Vec<_> = store.list(Some(&prefix)).try_collect().await?;
                for file in files {
                    store.delete(&file.location).await?;
                }
                Ok::<_, object_store::Error>(())
            });
        if !std::thread::panicking() {
            result.expect("clean up the disposable embedded prefix");
        }
    }
}

#[test]
#[ignore = "requires a disposable S3/MinIO prefix with listing for cleanup"]
fn independent_readers_leave_expired_catalog_cleanup_to_the_writer() {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_nanos() as u64;
    let fixture = Fixture {
        directory: std::env::temp_dir().join(format!("catalog-s3-{}-{now}", std::process::id())),
        s3: super::contract_config(),
    };
    let open = |name: &str, profile| {
        let mut config = EmbeddedTelemetryConfig::bounded(
            fixture.directory.join(name),
            Duration::from_secs(3600),
            EmbeddedEvictionPolicy::OffloadToS3(fixture.s3.clone()),
        )
        .with_memory_profile(profile, 256 << 20);
        // Leave a short cross-process grace so the selected root owns retired keys.
        config.object_tier.retirement_grace = Duration::from_millis(500);
        let budget = config.memory_plan().expect("plan").expect("bounded");
        DurableTelemetryStore::open_with_catalog_recovery_limit(
            config.store,
            config.object_tier,
            config.local_limits,
            Some(shard_telemetry::S3ObjectStorePublicationLimits {
                max_upload_bytes: budget.publication as usize,
                max_concurrent_uploads: 1,
            }),
            budget.catalog as usize,
        )
        .expect("open archive")
    };
    let timeout = Duration::from_secs(30);
    {
        let writer = open("source", EmbeddedMemoryProfile::Writer);
        for i in 0..3 {
            writer
                .append_log_events(
                    "demo",
                    vec![OtlpLogEvent {
                        timestamp_unix_nanos: now + i,
                        message: Arc::from(format!("line {i}")),
                        ..Default::default()
                    }],
                    true,
                )
                .expect("append");
            writer.flush(timeout).expect("publish");
        }
    }
    std::thread::sleep(Duration::from_millis(510));
    for (name, profile) in [
        ("a", EmbeddedMemoryProfile::Reader),
        ("b", EmbeddedMemoryProfile::Writer),
    ] {
        let reader = open(name, profile);
        assert!(reader.is_read_only());
        let startup = reader
            .operational_metrics()
            .object_store
            .expect("startup stats");
        // Three signals, one shard and one partition. Only CURRENT and PENDING.
        assert_eq!(startup.head_requests, 6);
        assert_eq!(reader.projection_object_stats(), Some(Default::default()));
        let mut query = NativeQuery {
            tenant: "demo".into(),
            labels: Default::default(),
            terms: vec![],
            start_timestamp_unix_nanos: None,
            end_timestamp_unix_nanos: Some(now),
            limit: 4,
            direction: NativeQueryDirection::OldestFirst,
        };
        let reads = || {
            let ops = reader.object_store_stats().expect("S3 reads");
            ops.get_requests + ops.range_requests - startup.get_requests - startup.range_requests
        };
        assert!(
            reader
                .query_native(&query)
                .expect("before archive")
                .is_empty()
        );
        assert_eq!(reads(), 0, "a disjoint page needs no S3 reads");
        query.start_timestamp_unix_nanos = Some(now + 1);
        query.end_timestamp_unix_nanos = Some(now + 2);
        let single = reader.query_native(&query).expect("middle group");
        assert_eq!(single.len(), 1);
        assert_eq!(single[0].line, "line 1");
        assert_eq!(reads(), 4, "one page, manifest, query index and payload");
        query.start_timestamp_unix_nanos = None;
        query.end_timestamp_unix_nanos = None;
        let rows = reader.query_native(&query).expect("logs");
        assert_eq!(
            rows.iter().map(|row| row.line.as_str()).collect::<Vec<_>>(),
            ["line 0", "line 1", "line 2"]
        );
        reader.flush(timeout).expect("reader flush");
        assert_eq!(reader.projection_object_stats(), Some(Default::default()));
        let ops = reader
            .operational_metrics()
            .object_store
            .expect("reader stats");
        assert_eq!(
            (ops.delete_requests, ops.put_requests, ops.compare_and_swaps),
            (0, 0, 0)
        );
    }
    let writer = open("source", EmbeddedMemoryProfile::Reader);
    assert!(!writer.is_read_only());
    writer.flush(timeout).expect("owner cleanup");
    let removed = writer
        .operational_metrics()
        .object_store
        .expect("writer stats")
        .delete_requests;
    assert!(removed > 0);
    writer.flush(timeout).expect("repeat drain");
    assert_eq!(
        writer
            .operational_metrics()
            .object_store
            .expect("writer stats")
            .delete_requests,
        removed
    );
}

// Keep each optional capture complete and independently reducible. The
// observer requires a new output path at each open. Preserve prior captures
// and fail on a name collision instead of overwriting an earlier run.
#[cfg(feature = "s3-client-observations")]
fn finish_sparse_capture(name: &str) {
    let Some(path) = std::env::var_os("ST_S3_CLIENT_OBSERVATIONS") else {
        return;
    };
    shard_telemetry::S3ObjectStore::finish_client_observations().expect("closed trace");
    let mut saved = path.clone();
    saved.push(format!(".{name}.jsonl"));
    std::fs::hard_link(&path, saved).expect("fresh capture");
    std::fs::remove_file(path).expect("release observation path");
}

#[test]
#[ignore = "requires a disposable S3/MinIO prefix with listing for cleanup"]
fn fresh_reader_skips_empty_catalog_namespaces() {
    let fixture = Fixture {
        directory: measure::directory(),
        s3: super::contract_config(),
    };
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_nanos() as u64;
    let events = (1..=256_u64)
        .map(|id| OtlpLogEvent {
            timestamp_unix_nanos: now + id,
            message: Arc::from(format!("line {id}")),
            trace_id: Some(TraceId::from_bytes(u128::from(id).to_be_bytes()).expect("id")),
            ..Default::default()
        })
        .collect();
    {
        let writer = fixture.open_sparse("source", EmbeddedMemoryProfile::Writer);
        assert!(!writer.is_read_only());
        // The writer also checks the materialized-view directory.
        assert_eq!(
            writer.object_store_stats().expect("writer").head_requests,
            8 * 16 * 3 * 2 + 1
        );
        let started = std::time::Instant::now();
        let ack = writer
            .append_log_events("demo", events, true)
            .expect("append");
        assert_eq!(ack.partitions.len(), 16);
        let indexed = started.elapsed();
        writer.drain().expect("publish");
        eprintln!("indexed={indexed:?} settled={:?}", started.elapsed());
    }
    #[cfg(feature = "s3-client-observations")]
    finish_sparse_capture("source");
    // One owner per log partition. The other 368 namespaces are empty.
    let mut heads = 0;
    for name in ["a", "b", "c"] {
        let started = std::time::Instant::now();
        let reader = fixture.open_sparse(name, EmbeddedMemoryProfile::Reader);
        let stats = reader.object_store_stats().expect("startup stats");
        eprintln!("open={:?} {stats:?}", started.elapsed());
        assert_eq!(stats.get_requests, 32, "selected roots and pointers only");
        heads = heads.max(stats.head_requests);
        assert!(reader.is_read_only());
        let rows = reader
            .query_native(&NativeQuery {
                tenant: "demo".into(),
                labels: Default::default(),
                terms: vec![],
                start_timestamp_unix_nanos: None,
                end_timestamp_unix_nanos: None,
                limit: 256,
                direction: NativeQueryDirection::OldestFirst,
            })
            .expect("all partitions");
        assert_eq!(rows.len(), 256);
        for (i, row) in rows.iter().enumerate() {
            assert_eq!(row.line, format!("line {}", i + 1));
            assert_eq!(row.timestamp_unix_nanos, (now + i as u64 + 1) as i64);
        }
        reader.drain().expect("close reader");
        let stats = reader.object_store_stats().expect("reader stats");
        assert_eq!(
            (
                stats.delete_requests,
                stats.put_requests,
                stats.compare_and_swaps
            ),
            (0, 0, 0)
        );
        drop(reader);
        #[cfg(feature = "s3-client-observations")]
        finish_sparse_capture(name);
    }
    // The first stripe requires 32 exact probes. At most 16 directories
    // hold objects across the entire remaining topology.
    assert!(heads <= 64, "reader performed {heads} HEADs");
}

#[test]
#[ignore = "requires a disposable S3/MinIO prefix with listing for cleanup"]
fn all_three_signals_are_exact_after_background_upload_and_cold_open() {
    verify_cold_signals(false, false);
}

#[test]
#[ignore = "requires a disposable S3/MinIO prefix with listing for cleanup"]
fn placed_writer_streams_three_signals_to_an_independent_reader() {
    verify_cold_signals(false, true);
}

#[test]
#[ignore = "requires a disposable S3/MinIO prefix with listing for cleanup"]
fn all_three_signals_recover_through_sparse_catalog_discovery() {
    verify_cold_signals(true, false);
}

fn verify_cold_signals(sparse: bool, placed: bool) {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_nanos() as u64;
    let fixture = Fixture {
        directory: std::env::temp_dir().join(format!("embedded-s3-{}-{now}", std::process::id())),
        s3: super::contract_config(),
    };
    std::fs::create_dir(&fixture.directory).expect("own test directory");
    let trace_id = TraceId::from_bytes([7; 16]).expect("trace id");
    let open = |name: &str, profile| {
        if sparse {
            fixture.open_sparse(name, profile)
        } else {
            fixture.open(name, profile)
        }
    };
    let (retry_spans, retry_point) = {
        let writer = if placed {
            use shard_telemetry::{EmbeddedWriterConfig, EmbeddedWriterOptions, WriterPlacement};
            let writer = EmbeddedWriterConfig::bounded(
                fixture.directory.join("writer"),
                Duration::from_secs(3600),
                EmbeddedEvictionPolicy::OffloadToS3(fixture.s3.clone()),
                EmbeddedWriterOptions::new(256 << 20, WriterPlacement::Automatic { max_cores: 1 }),
            )
            .expect("writer plan")
            .open()
            .expect("placed writer");
            writer.mark_ready().expect("ready");
            writer
        } else {
            open("writer", EmbeddedMemoryProfile::Writer)
        };
        assert!(!writer.is_read_only());
        let trace = ExportTraceServiceRequest {
            resource_spans: vec![ResourceSpans {
                scope_spans: vec![ScopeSpans {
                    spans: vec![Span {
                        trace_id: trace_id.as_bytes().to_vec(),
                        span_id: vec![8; 8],
                        name: "embedded span".into(),
                        start_time_unix_nano: now,
                        end_time_unix_nano: now + 1,
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        };
        let signal = TelemetrySignal::Metrics;
        let point = DurableMetricPoint {
            stream_shard_id: ShardId::new(0),
            record_ref: TelemetryRecordRef::for_signal(
                signal,
                TopicPartition::new(signal.topic_id(), LogicalPartitionId::new(0)),
                LogicalOffset::new(0),
            ),
            identity: Arc::new(MetricIdentity {
                tenant: Arc::from("demo"),
                resource: Arc::new(ResourceContext::default()),
                scope: Arc::new(ScopeContext::default()),
                name: Arc::from("queued"),
                unit: Arc::from("items"),
                kind: MetricKind::Gauge,
                point_attributes: Arc::default(),
            }),
            description: Arc::from("queue depth"),
            metadata: Arc::default(),
            start_time_unix_nanos: 0,
            timestamp_unix_nanos: now,
            flags: 0,
            value: MetricValue::Gauge(NumberValue::Integer(42)),
            exemplars: Arc::default(),
        };
        let spans = OtlpTelemetryDecoder
            .decode_traces("demo", &trace.encode_to_vec())
            .expect("decode");
        let logs = (0..8)
            .map(|i| OtlpLogEvent {
                timestamp_unix_nanos: now + i,
                message: Arc::from(format!("line {i}")),
                ..Default::default()
            })
            .collect();
        writer.append_log_events("demo", logs, true).expect("logs");
        writer
            .append_trace_events(spans.clone(), true)
            .expect("trace");
        writer
            .append_metric_point(point.clone(), true)
            .expect("metric");
        writer.drain().expect("publish");
        let stats = writer.publication_stats().expect("publisher");
        assert!(stats.published_groups >= 3);
        assert!(stats.peak_handoff_bytes <= stats.max_handoff_bytes);
        assert!(stats.peak_jobs <= stats.max_jobs);
        assert_eq!(
            (
                stats.jobs,
                stats.payload_bytes,
                stats.handoff_bytes,
                stats.failures
            ),
            (0, 0, 0, 0)
        );
        (spans, point)
    };
    // No writer WAL, local journal, spill file or cache in this directory.
    let reader = open("reader", EmbeddedMemoryProfile::Reader);
    if sparse {
        assert!(reader.object_store_stats().expect("reader").head_requests < 768);
    }
    assert!(reader.is_read_only());
    for error in [
        reader
            .append_log_events(
                "demo",
                vec![OtlpLogEvent {
                    timestamp_unix_nanos: now + 8,
                    message: Arc::from("uncommitted"),
                    ..Default::default()
                }],
                false,
            )
            .expect_err("log admission"),
        reader
            .append_trace_events(retry_spans, true)
            .expect_err("trace admission"),
        reader
            .append_metric_point(retry_point, false)
            .expect_err("metric admission"),
    ] {
        assert!(error.to_string().contains("read-only"), "{error}");
    }
    let logs = reader
        .query_native(&NativeQuery {
            tenant: "demo".into(),
            labels: Default::default(),
            terms: vec![],
            start_timestamp_unix_nanos: None,
            end_timestamp_unix_nanos: None,
            limit: 20,
            direction: NativeQueryDirection::OldestFirst,
        })
        .expect("logs");
    assert_eq!(logs.len(), 8);
    for (i, row) in logs.iter().enumerate() {
        assert_eq!(row.line, format!("line {i}"));
        assert_eq!(row.timestamp_unix_nanos, (now + i as u64) as i64);
    }
    let spans = reader
        .query_traces(&TraceQuery {
            tenant: Arc::from("demo"),
            trace_id: Some(trace_id),
            limit: 10,
            ..Default::default()
        })
        .expect("trace");
    assert_eq!(spans.len(), 1);
    assert_eq!(spans[0].record_ref.offset.get(), 0);
    assert_eq!(spans[0].name.as_ref(), "embedded span");
    let points = reader
        .query_metrics(&MetricQuery {
            tenant: Arc::from("demo"),
            limit: 10,
            ..Default::default()
        })
        .expect("metrics");
    assert_eq!(points.len(), 1);
    assert_eq!(
        points[0].value,
        MetricValue::Gauge(NumberValue::Integer(42))
    );
    assert_eq!(points[0].record_ref.offset.get(), 0);
    reader.drain().expect("close");
}

#[test]
#[ignore = "requires a disposable S3/MinIO prefix with listing for cleanup"]
fn s3_template_aggregates_do_not_need_a_payload_window() {
    check_template_aggregates(false);
}

#[test]
#[ignore = "requires a disposable S3/MinIO prefix with listing for cleanup"]
fn s3_mixed_aggregates_only_require_payload_for_unresolved_layouts() {
    check_template_aggregates(true);
}

fn check_template_aggregates(mixed: bool) {
    use shard_telemetry::{
        AnalyticsColumn, AnalyticsGroupKey, AnalyticsScanRequest, AnalyticsWireFormat,
    };
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_nanos() as u64;
    let minute = now / 60_000_000_000 - 1;
    let start = minute * 60_000_000_000;
    let fixture = Fixture {
        directory: std::env::temp_dir().join(format!("aggregate-s3-{}-{now}", std::process::id())),
        s3: super::contract_config(),
    };
    let open = |name: &str, profile, tiny| {
        let mut config = EmbeddedTelemetryConfig::bounded(
            fixture.directory.join(name),
            Duration::from_secs(3600),
            EmbeddedEvictionPolicy::OffloadToS3(fixture.s3.clone()),
        )
        .with_memory_profile(profile, 256 << 20);
        let budget = config.memory_plan().expect("plan").expect("bounded");
        if tiny {
            // Any payload selection has to fail admission before network I/O.
            config
                .local_limits
                .native_query_work
                .as_mut()
                .expect("bounded")
                .max_encoded_block_bytes = 1;
            config.local_limits.payload_cache.chunk_bytes = 1;
            config.local_limits.payload_cache.max_read_bytes = 1;
        }
        DurableTelemetryStore::open_with_catalog_recovery_limit(
            config.store,
            config.object_tier,
            config.local_limits,
            Some(shard_telemetry::S3ObjectStorePublicationLimits {
                max_upload_bytes: budget.publication as usize,
                max_concurrent_uploads: 1,
            }),
            budget.catalog as usize,
        )
        .expect("open bounded store")
    };
    {
        let writer = open("writer", EmbeddedMemoryProfile::Writer, false);
        let rows = (0..256)
            .map(|i| OtlpLogEvent {
                timestamp_unix_nanos: start + 255 - i,
                message: if mixed && i == 73 {
                    "completed after reset".into()
                } else {
                    format!("completed job [{i}] at edge").into()
                },
                severity_text: "INFO".into(),
                ..Default::default()
            })
            .collect();
        writer
            .append_log_events("demo", rows, true)
            .expect("append");
        writer.flush(Duration::from_secs(30)).expect("publish");
    }
    let reader = open("summary", EmbeddedMemoryProfile::Reader, true);
    assert!(reader.is_read_only());
    let mut req = AnalyticsScanRequest::new("demo");
    req.cardinality_only = true;
    req.columns = vec![AnalyticsColumn::Offset];
    req.case_insensitive_message_tokens = vec!["JOB".into()];
    let mut matches = 0;
    reader
        .scan_analytics_cardinality(&req, &mut |n| {
            matches += n;
            Ok(())
        })
        .expect("summary count");
    let jobs = if mixed { 255 } else { 256 };
    assert_eq!(matches, jobs);
    req.cardinality_only = false;
    req.group_by = vec![AnalyticsGroupKey::Minute];
    req.wire_format = AnalyticsWireFormat::JsonLines;
    let mut groups = Vec::new();
    reader
        .scan_analytics_grouped(&req, &mut |rows| {
            groups.extend_from_slice(rows);
            Ok(())
        })
        .expect("summary groups");
    assert_eq!(groups.len(), 1);
    assert_eq!(groups[0].count, jobs);
    assert_eq!(groups[0].keys, vec![Some(Arc::from(minute.to_string()))]);
    // A complete frame can be ruled out for a projected subset, even
    // though the partial interval prevents emitting a summary count.
    let mut subset = AnalyticsScanRequest::new("demo");
    subset.columns = vec![AnalyticsColumn::Offset, AnalyticsColumn::Message];
    subset.start_timestamp_unix_nanos = Some(start + 100);
    let case = shard_telemetry::CaseSensitivity::Insensitive;
    subset.predicate = if mixed {
        shard_telemetry::LogPredicate::message_token("unrelated", case)
    } else {
        shard_telemetry::LogPredicate::message_token_prefix("unrelated", case)
    };
    reader
        .scan_analytics(&subset, &mut |rows| {
            assert!(rows.is_empty());
            Ok(())
        })
        .expect("summary excludes this projection");
    subset.predicate = shard_telemetry::LogPredicate::message_token_prefix(
        "completed",
        shard_telemetry::CaseSensitivity::Insensitive,
    );
    assert!(reader.scan_analytics(&subset, &mut |_| Ok(())).is_err());
    let stats = reader
        .operational_metrics()
        .object_store
        .expect("object operations");
    assert_eq!(
        (
            stats.put_requests,
            stats.delete_requests,
            stats.compare_and_swaps
        ),
        (0, 0, 0)
    );
    req.case_insensitive_message_tokens = vec!["17".into()];
    assert!(
        reader
            .scan_analytics_grouped(&req, &mut |_| Ok(()))
            .is_err()
    );
    drop(reader);
    let reader = open("exact", EmbeddedMemoryProfile::Reader, false);
    groups.clear();
    reader
        .scan_analytics_grouped(&req, &mut |rows| {
            groups.extend_from_slice(rows);
            Ok(())
        })
        .expect("residual group");
    assert_eq!(groups.len(), 1);
    assert_eq!(groups[0].count, 1);
    if mixed {
        // The raw interrupt also contains this word. Combine its exact
        // result with the template count once, even after reopening.
        req.case_insensitive_message_tokens = vec!["completed".into()];
        groups.clear();
        reader
            .scan_analytics_grouped(&req, &mut |rows| {
                groups.extend_from_slice(rows);
                Ok(())
            })
            .expect("count across layouts");
        assert_eq!(groups.len(), 1);
        assert_eq!(groups[0].count, 256);
    }
}
