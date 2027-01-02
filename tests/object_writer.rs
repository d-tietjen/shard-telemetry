//! Three-signal publication on loopback and, by explicit opt-in, Amazon S3.
//! The writer has no telemetry directory. Open the reader only after it exits.
use shard_stream_core::{LogicalOffset, LogicalPartitionId, ShardId, TopicPartition};
use shard_telemetry::{
    DurableMetricPoint, DurableSpan, EmbeddedEvictionPolicy, EmbeddedMemoryProfile,
    EmbeddedTelemetryConfig, EmbeddedTelemetryRuntime, EmbeddedWriterOptions, LokiStore,
    MetricIdentity, MetricKind, MetricQuery, MetricValue, NativeQuery, NativeQueryDirection,
    NumberValue, ObjectDisposition, ObjectReceipt, ObjectWriter, ObjectWriterConfig, OtlpLogEvent,
    OtlpSpanEvent, ResourceContext, S3ObjectStoreConfig, ScopeContext, SpanId, TelemetryAttribute,
    TelemetryRecordRef, TelemetrySignal, TelemetryValue, TraceId, TraceQuery, WriterPlacement,
};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
#[path = "object_writer/closing.rs"]
mod closing;
#[path = "object_writer/depth.rs"]
mod depth;
#[path = "../benches/support/endpoint.rs"]
#[allow(dead_code)]
mod endpoint;
#[path = "object_writer/live_s3.rs"]
#[cfg_attr(not(target_os = "linux"), allow(dead_code, unused_imports))]
mod live_s3;
#[path = "object_writer/priority.rs"]
mod priority;
#[path = "object_writer/resume.rs"]
mod resume;

fn config(s3: S3ObjectStoreConfig) -> ObjectWriterConfig {
    let mut cfg = ObjectWriterConfig::new(
        s3,
        EmbeddedWriterOptions::new(64 << 20, WriterPlacement::Automatic { max_cores: 1 }),
    );
    cfg.transport.max_retries = 0;
    cfg
}

fn line(now: u64, n: u64) -> OtlpLogEvent {
    OtlpLogEvent {
        timestamp_unix_nanos: now + n,
        message: Arc::from(format!("line {n}")),
        trace_id: Some(TraceId::from_bytes([7; 16]).expect("trace")),
        span_id: Some(SpanId::from_bytes([8; 8]).expect("span")),
        ..Default::default()
    }
}

fn one(writer: &ObjectWriter, now: u64, n: u64) -> ObjectReceipt {
    let mut b = writer.batch("demo").expect("fill");
    b.push_log(&line(now, n)).expect("log");
    b.submit().expect("queue")
}

fn confirmed(receipt: ObjectReceipt, n: u64) {
    let expected = receipt.rows();
    let got = receipt.wait();
    assert_eq!(got.iter().map(|r| r.rows).sum::<u64>(), expected);
    for r in got {
        assert!(
            matches!(r.outcome,ObjectDisposition::Selected{first_offset,next_offset,..}
            if first_offset==n && next_offset==n+r.rows),
            "{r:?}"
        );
    }
}

fn reference(signal: TelemetrySignal, lane: u32, offset: u64) -> TelemetryRecordRef {
    TelemetryRecordRef::for_signal(
        signal,
        TopicPartition::new(signal.topic_id(), LogicalPartitionId::new(lane)),
        LogicalOffset::new(offset),
    )
}

fn typed_span(now: u64) -> DurableSpan {
    DurableSpan {
        // Deliberately from a different shard and offset. A new writer must
        // replace these while preserving the original trace and span IDs.
        stream_shard_id: ShardId::new(9),
        record_ref: reference(TelemetrySignal::Traces, 9, 321),
        tenant: "demo".into(),
        resource: Arc::default(),
        scope: Arc::default(),
        trace_id: TraceId::from_bytes([7; 16]).expect("trace"),
        span_id: SpanId::from_bytes([8; 8]).expect("span"),
        parent_span_id: None,
        trace_state: "".into(),
        flags: 1,
        name: "embedded span".into(),
        kind: 2,
        start_time_unix_nanos: now,
        duration_nanos: 1,
        attributes: Arc::new(vec![TelemetryAttribute::new(
            "status",
            TelemetryValue::Integer(200),
        )]),
        dropped_attributes_count: 0,
        events: Arc::default(),
        dropped_events_count: 0,
        links: Arc::default(),
        dropped_links_count: 0,
        status: None,
    }
}

#[test]
fn typed_span_reuses_fields_and_validates_before_routing() -> Result<()> {
    let span = typed_span(23);
    let event = OtlpSpanEvent::from_durable(&span)?;
    let new_addr = reference(TelemetrySignal::Traces, 4, 11);
    let reassigned = event.into_durable(ShardId::new(2), new_addr.topic_partition, new_addr.offset);
    assert!(Arc::ptr_eq(&reassigned.attributes, &span.attributes));
    assert_eq!(reassigned.record_ref, new_addr);
    assert_eq!(reassigned.trace_id, span.trace_id);
    assert!(OtlpSpanEvent::from_durable(&typed_span(u64::MAX)).is_err());
    let mut invalid = span.clone();
    invalid.record_ref = reference(TelemetrySignal::Metrics, 0, 0);
    assert!(OtlpSpanEvent::from_durable(&invalid).is_err());
    let mut invalid = span.clone();
    invalid.tenant = "".into();
    assert!(OtlpSpanEvent::from_durable(&invalid).is_err());
    let mut invalid = span.clone();
    invalid.name = "".into();
    assert!(OtlpSpanEvent::from_durable(&invalid).is_err());
    let nested = TelemetryValue::Array(Arc::new(vec![TelemetryValue::Map(Arc::new(
        vec![span.attributes[0].clone(); 2],
    ))]));
    let mut invalid = span.clone();
    invalid.attributes = Arc::new(vec![TelemetryAttribute::new("extra", nested)]);
    assert!(OtlpSpanEvent::from_durable(&invalid).is_err());
    let mut wide = span;
    wide.attributes = Arc::new(
        (0..32)
            .map(|i| TelemetryAttribute::new(format!("n{i}"), TelemetryValue::Integer(i)))
            .collect(),
    );
    OtlpSpanEvent::from_durable(&wide)?;
    let duplicate = wide.attributes[0].clone();
    Arc::make_mut(&mut wide.attributes).push(duplicate);
    assert!(OtlpSpanEvent::from_durable(&wide).is_err());
    Ok(())
}

fn gauge(now: u64, name: &str, value: i64) -> DurableMetricPoint {
    let signal = TelemetrySignal::Metrics;
    DurableMetricPoint {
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
            name: Arc::from(name),
            unit: Arc::from("items"),
            kind: MetricKind::Gauge,
            point_attributes: Arc::default(),
        }),
        description: Arc::from("queue depth"),
        metadata: Arc::default(),
        start_time_unix_nanos: 0,
        timestamp_unix_nanos: now,
        flags: 0,
        value: MetricValue::Gauge(NumberValue::Integer(value)),
        exemplars: Arc::default(),
    }
}

fn mixed(writer: &ObjectWriter, now: u64) -> ObjectReceipt {
    mixed_batch(writer, now, 8).submit().expect("signals")
}

fn mixed_batch(
    writer: &ObjectWriter,
    now: u64,
    span_id: u8,
) -> shard_telemetry::ObjectWriterBatch<'_> {
    let point = gauge(now, "queued", 42);
    let mut span = typed_span(now);
    span.span_id = SpanId::from_bytes([span_id; 8]).expect("span");

    let mut batch = writer.batch("demo").expect("batch");
    batch
        .push_span(OtlpSpanEvent::from_durable(&span).expect("typed span"))
        .expect("span");
    batch.push_metric(&point).expect("gauge");
    batch
}

fn write(s3: S3ObjectStoreConfig, now: u64) {
    let cfg = config(s3);
    let writer = cfg.clone().open().expect("fresh writer");
    assert!(writer.plan().charged_bytes() <= 64 << 20);
    for start in [0, 3, 6] {
        let mut group = Vec::new();
        for n in start..(start + 3).min(8) {
            group.push(one(&writer, now, n));
        }
        let other = (start == 0).then(|| mixed(&writer, now));
        let status = writer.flush().expect("publication");
        assert_eq!(status.pending, 0);
        for (n, receipt) in group.into_iter().enumerate() {
            confirmed(receipt, start + n as u64);
        }
        if let Some(r) = other {
            confirmed(r, 0);
        }
    }
    let status = writer.shutdown().wait().expect("closed");
    assert_eq!(
        (
            status.confirmed,
            status.refused,
            status.unknown,
            status.packs
        ),
        (10, 0, 0, 5)
    );
    assert!(
        cfg.open().is_err(),
        "never reuse an existing writer position"
    );
}

fn verify(s3: S3ObjectStoreConfig, now: u64) {
    let trace_id = TraceId::from_bytes([7; 16]).expect("trace");
    let root = std::env::temp_dir().join(format!("object-reader-{}-{now}", std::process::id()));
    std::fs::create_dir(&root).expect("reader root");
    let cfg = EmbeddedTelemetryConfig::bounded(
        &root,
        Duration::from_secs(3600),
        EmbeddedEvictionPolicy::OffloadToS3(s3),
    )
    .with_memory_profile(EmbeddedMemoryProfile::Reader, 256 << 20);
    let reader = EmbeddedTelemetryRuntime::open(cfg).expect("detached open");
    reader.mark_ready().expect("ready");
    assert!(reader.is_read_only());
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
    let mut expected = typed_span(now);
    expected.stream_shard_id = ShardId::new(0);
    expected.record_ref = reference(TelemetrySignal::Traces, 0, 0);
    assert_eq!(spans[0], expected);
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

    assert_eq!(spans[0].trace_id, trace_id);
    assert_eq!(*spans[0].span_id.as_bytes(), [8; 8]);
    reader.drain().expect("close");
    drop(reader);
    std::fs::remove_dir_all(&root).expect("remove reader");
}

fn child(case: &str) -> Command {
    let mut cmd = Command::new(std::env::current_exe().expect("test binary"));
    cmd.env_clear()
        .env("AWS_SKIP_SIGNATURE", "true")
        .env("ARCHIVE_CASE", case)
        .args(["--exact", "object_writer_contract", "--nocapture"]);
    cmd
}

fn restricted(case: &str, server: &endpoint::Server, now: u64) -> Command {
    let mut writer = child(case);
    writer
        .env(
            "ARCHIVE_URL",
            server.config.endpoint.as_ref().expect("loopback"),
        )
        .env("ARCHIVE_TIME", now.to_string());
    // On Linux, neither a relative writer file nor a conventional temporary
    // file can be created here. The reader uses its own fresh directory.
    #[cfg(target_os = "linux")]
    writer
        .current_dir("/proc/self")
        .env("HOME", "/proc/self")
        .env("TMPDIR", "/proc/self");
    writer
}

fn roundtrip(now: u64) -> Result<()> {
    let server = endpoint::Server::start(endpoint::Behavior::default())?;
    assert!(restricted("write", &server, now).status()?.success());
    let (old, _) = server.backend.snapshot()?;
    assert_eq!((old.payload_puts, old.selections), (5, 5));
    verify(server.config.clone(), now);
    let (new, _) = server.backend.snapshot()?;
    assert!(new.get_bytes > old.get_bytes);
    assert_eq!((new.puts, new.deletes), (old.puts, old.deletes));
    Ok(())
}

#[test]
fn object_writer_contract() -> Result<()> {
    match std::env::var("ARCHIVE_CASE").as_deref() {
        Ok(case @ ("write" | "initialize" | "interrupt" | "replay")) => {
            let endpoint = std::env::var("ARCHIVE_URL")?;
            let port = endpoint
                .strip_prefix("http://127.0.0.1:")
                .ok_or("expected a local fixture")?
                .parse::<u16>()?;
            let s3 = S3ObjectStoreConfig {
                bucket: "benchmark".into(),
                prefix: "fixture".into(),
                endpoint: Some(format!("http://127.0.0.1:{port}")),
                region: Some("us-east-1".into()),
                allow_http: true,
                virtual_hosted_style: false,
            };
            let now = std::env::var("ARCHIVE_TIME")?.parse()?;
            if case == "write" {
                write(s3, now);
            } else {
                resume::restricted_writer(case, s3, now)?;
            }
        }
        Ok("loopback") => {
            let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos() as u64;
            roundtrip(now)?;
            resume::exercise(now)?;
            stalled(now)?;
            priority::stalled(now)?;
            closing::stalled(now)?;
            replies(now)?;
            unresolved(now)?;
            for wins in [true, false] {
                late_selection(now, wins)?;
                late_metric(now, wins)?;
            }
            late_page(now)?;
            interrupted_other_signal(now)?;
            abort_fill(now)?;
            partial_signals(now)?;
            delayed_payload(now)?;
            conflicting_spans(now)?;
            promoted_ids(now)?;
            depth::roundtrip(now)?;
            next_catalog_page(now)?;
            log_frame_limits(now)?;
            #[cfg(all(feature = "eden-logger", feature = "fast-telemetry"))]
            adapters(now)?;
        }
        _ => {
            assert!(
                child("loopback")
                    .env("TMPDIR", std::env::temp_dir())
                    .status()?
                    .success()
            );
        }
    }
    Ok(())
}

fn stalled(now: u64) -> Result<()> {
    let server = endpoint::Server::start(endpoint::Behavior {
        hold_upload: true,
        ..Default::default()
    })?;
    let mut cfg = config(server.config.clone());
    cfg.seal_bytes = 1;
    cfg.buffers.slabs_per_owner = 3;
    let writer = cfg.open()?;
    let first = one(&writer, now, 0);
    server.waiting.recv_timeout(Duration::from_secs(5))?;
    assert_eq!(writer.stats().pending, 1);
    assert_eq!(writer.stats().confirmed, 0);
    assert!(matches!(
        first.try_next(),
        Err(std::sync::mpsc::TryRecvError::Empty)
    ));
    let second = one(&writer, now, 1);
    let third = one(&writer, now, 2);
    for _ in 0..128 {
        let mut fill = writer.batch("demo")?;
        assert!(fill.push_log(&OtlpLogEvent::default()).is_err());
        assert!(fill.submit().is_err());
    }
    let waiting = writer.stats();
    assert_eq!(
        (waiting.pending, waiting.refused, waiting.confirmed),
        (3, 128, 0)
    );
    server.backend.release.notify_one();
    confirmed(first, 0);
    confirmed(second, 1);
    confirmed(third, 2);
    let last = one(&writer, now, 3);
    let status = writer.shutdown().wait()?;
    confirmed(last, 3);
    assert_eq!(
        (
            status.pending,
            status.confirmed,
            status.unknown,
            status.refused
        ),
        (0, 4, 0, 128)
    );
    Ok(())
}

fn replies(now: u64) -> Result<()> {
    let server = endpoint::Server::start(endpoint::Behavior::default())?;
    let mut cfg = config(server.config.clone());
    cfg.max_age = Duration::from_millis(30);
    let writer = cfg.open()?;
    server
        .backend
        .lose_next_selection
        .store(true, Ordering::Release);
    let pending = one(&writer, now, 0);
    // No flush, no second submission and no shutdown to trigger a seal.
    confirmed(pending, 0);
    assert_eq!(server.backend.snapshot()?.0.selections, 1);
    assert_eq!(server.backend.snapshot()?.0.payload_puts, 1);
    server.backend.offline.store(true, Ordering::Release);
    let failed = one(&writer, now, 1).wait();
    assert_eq!(failed.len(), 1);
    assert!(matches!(failed[0].outcome, ObjectDisposition::Refused(_)));
    server.backend.offline.store(false, Ordering::Release);
    confirmed(one(&writer, now, 2), 1);
    let status = writer.shutdown().wait()?;
    assert_eq!(
        (
            status.pending,
            status.confirmed,
            status.unknown,
            status.refused
        ),
        (0, 2, 0, 1)
    );
    assert_eq!(server.backend.snapshot()?.0.selections, 2);

    let server = endpoint::Server::start(endpoint::Behavior {
        retry: true,
        ..Default::default()
    })?;
    let mut cfg = config(server.config.clone());
    cfg.transport.max_retries = 2;
    let writer = cfg.open()?;
    let last = one(&writer, now, 0);
    assert_eq!(writer.shutdown().wait()?.confirmed, 1);
    confirmed(last, 0);
    let traffic = server.backend.snapshot()?.0;
    assert_eq!(
        (traffic.selections, traffic.payload_puts, traffic.retries),
        (1, 2, 1)
    );
    Ok(())
}

fn delayed_payload(now: u64) -> Result<()> {
    let server = endpoint::Server::start(endpoint::Behavior::default())?;
    let mut cfg = config(server.config.clone());
    cfg.seal_bytes = 1;
    let writer = cfg.open()?;
    server
        .backend
        .defer_next_payload
        .store(true, Ordering::Release);
    let aborted = one(&writer, now, 0).wait();
    assert!(matches!(aborted[0].outcome, ObjectDisposition::Refused(_)));
    let stats = writer.stats();
    assert_eq!((stats.refused, stats.confirmed, stats.pending), (1, 0, 0));
    assert!(server.backend.offline.load(Ordering::Acquire));
    server.backend.offline.store(false, Ordering::Release);
    // Resume immediately, while the old payload is still absent. A HEAD
    // miss and successful DELETE would both be unsafe settlement proofs.
    confirmed(one(&writer, now, 1), 0);
    server.backend.deliver_deferred_payload()?;
    confirmed(one(&writer, now, 2), 1);
    let stats = writer.flush()?;
    assert_eq!(
        (stats.refused, stats.confirmed, stats.unknown, stats.pending),
        (1, 2, 0, 0)
    );
    assert_eq!(server.backend.snapshot()?.0.selections, 2);
    assert_eq!(writer.shutdown().wait()?, stats);
    let (reader, path) = object_reader(server.config.clone(), now, "delayed-payload")?;
    let logs = reader.query_native(&NativeQuery {
        tenant: "demo".into(),
        labels: Default::default(),
        terms: vec![],
        start_timestamp_unix_nanos: None,
        end_timestamp_unix_nanos: None,
        limit: 10,
        direction: NativeQueryDirection::OldestFirst,
    })?;
    assert_eq!(logs.len(), 2);
    assert_eq!(logs[0].line, "line 1");
    assert_eq!(logs[1].line, "line 2");
    drop(reader);
    std::fs::remove_dir_all(path)?;
    Ok(())
}

#[cfg(all(feature = "eden-logger", feature = "fast-telemetry"))]
fn adapters(now: u64) -> Result<()> {
    use eden_logger::declared::{
        Context, Kind, Limits, Outcome, Parameter, Render, Sink, Source, Template, Value,
    };
    use eden_logger::{LogAudience, LogLevel};
    use fast_telemetry::{
        Counter, Distribution, ExportMetrics, MetricKind as FastKind, MetricLabels, MetricMeta,
        MetricScope, MetricVisitor, Runtime, RuntimeConfig,
    };
    use shard_telemetry::{
        EdenLogGroup, EdenLogValue, EdenLoggerConfig, FastTelemetryConfig,
        FastTelemetryObjectSource, HistogramBucketSpan, HistogramCount,
    };

    struct Items {
        count: Counter,
        bytes: Distribution,
        extra: Counter,
    }
    impl ExportMetrics for Items {
        fn visit_metrics<V: MetricVisitor + ?Sized>(&self, v: &mut V) {
            v.counter(
                MetricMeta {
                    name: "items",
                    help: "Stored items",
                    kind: FastKind::Counter,
                    unit: Some("1"),
                },
                MetricLabels::none(),
                self.count.sum() as i64,
            );
            v.distribution(
                MetricMeta {
                    name: "item_bytes",
                    help: "Stored item sizes",
                    kind: FastKind::Distribution,
                    unit: Some("By"),
                },
                MetricLabels::none(),
                &self.bytes,
            );
            v.counter(
                MetricMeta {
                    name: "extra",
                    help: "Over the snapshot limit on the second tick",
                    kind: FastKind::Counter,
                    unit: Some("1"),
                },
                MetricLabels::none(),
                self.extra.sum() as i64,
            );
        }
    }
    static ITEM: Template = Template {
        id: "stored",
        level: LogLevel::Info,
        audience: LogAudience::Internal,
        literals: &["stored item ", ""],
        parameters: &[Parameter {
            name: "item",
            kind: Kind::U64,
            render: Render::Display,
            unit: None,
            missing: None,
        }],
    };
    let server = endpoint::Server::start(endpoint::Behavior::default())?;
    let mut writer = config(server.config.clone()).open()?;
    let runtime = Runtime::new(RuntimeConfig::default());
    let items = runtime.register_metrics(
        MetricScope::new("worker"),
        Items {
            count: Counter::new(1),
            bytes: Distribution::new(1),
            extra: Counter::new(1),
        },
    );
    let mut source = FastTelemetryObjectSource::new(
        runtime,
        &FastTelemetryConfig::new("demo", "worker").with_max_points_per_export(2),
    )?;
    let limits = Limits {
        templates: 1,
        batches: 2,
        records: 16,
        values: 32,
        bytes: 4096,
    };
    let logger = EdenLoggerConfig {
        tenant: "demo".into(),
        limits,
        max_batch_bytes: 128 << 10,
        max_buffer_bytes: EdenLoggerConfig::buffer_bytes(limits).expect("pool"),
        wait_for_index: false,
    };
    let (sink, _consumer) = Sink::new(limits).expect("logger pool");
    let registered = sink.register(&ITEM).expect("declaration");
    // The second submission reaches the encoder before its invalid frame
    // is refused. Keep the following logger ID above that admission.
    let admitted_ids = [1_u128, 3];
    for (i, id) in (0..2).zip(admitted_ids) {
        if i == 1 {
            let mut out_of_range = sink.batch(Source::default()).expect("logger slot");
            let ctx = Context {
                timestamp_unix_nanos: i64::MAX as u64 + 1,
                ..Context::default()
            };
            assert_eq!(
                out_of_range.push(&registered, ctx, &[Value::U64(99)]),
                Ok(Outcome::Staged)
            );
            let refused = writer.submit_logger(&logger, 2, EdenLogGroup::from(&out_of_range))?;
            drop(out_of_range);
            writer.flush()?;
            let outcomes = refused.wait();
            assert_eq!(outcomes.len(), 1);
            assert!(matches!(outcomes[0].outcome, ObjectDisposition::Refused(_)));

            // Three points are observed. The snapshot cap rejects one, then
            // the full owner refuses both remaining points. No report escapes.
            items.extra.inc();
            let before = writer.stats();
            let mut expected_pressure = writer.admission_stats();
            let mut held = Vec::new();
            for _ in 0..writer.plan().slabs_per_owner {
                let mut fill = writer.batch("demo")?;
                fill.push_log(&OtlpLogEvent::default())?;
                held.push(fill);
            }
            assert!(source.submit_at(&writer, now + i).is_err());
            let after = writer.stats();
            assert_eq!(after.refused - before.refused, 3);
            expected_pressure.priority_full += 2;
            assert_eq!(writer.admission_stats(), expected_pressure);
            assert_eq!((after.pending, after.confirmed, after.unknown), (0, 3, 0));
        }
        let mut batch = sink.batch(Source::default()).expect("logger slot");
        let ctx = Context {
            timestamp_unix_nanos: now + i,
            trace_id: Some("07070707070707070707070707070707"),
            span_id: Some("0808080808080808"),
            ..Context::default()
        };
        assert_eq!(
            batch.push(&registered, ctx, &[Value::U64(i)]),
            Ok(Outcome::Staged)
        );
        if i == 0 {
            // The direct producer holds the sole conversion allowance. The
            // logger must fail before materializing its projection and the
            // same group must remain usable after the fill is dropped.
            let mut hold = writer.batch("demo")?;
            hold.push_metric(&gauge(now, "busy", 1))?;
            assert!(
                writer
                    .submit_logger(&logger, 51, EdenLogGroup::from(&batch))
                    .is_err()
            );
            assert_eq!((writer.stats().refused, writer.stats().pending), (1, 0));
        }
        let logs = writer.submit_logger(&logger, id, EdenLogGroup::from(&batch))?;
        items.count.inc();
        if i == 0 {
            items.bytes.record(1);
        } else {
            items.bytes.record((1_u64 << 63) + 1);
        }
        let before = writer.stats().refused;
        let pressure = writer.admission_stats();
        let metrics = source.submit_at(&writer, now + i)?;
        assert_eq!(writer.stats().refused, before);
        assert_eq!(writer.admission_stats(), pressure);
        assert_eq!(
            (
                metrics.observed_points,
                metrics.dropped_points,
                metrics.queued_points
            ),
            (2 + i as usize, i as usize, 2)
        );
        writer.flush()?;
        confirmed(logs, i);
        confirmed(metrics.receipt.expect("point receipt"), 2 * i);
        if i == 0 {
            assert_eq!(writer.shutdown().wait()?.confirmed, 3);
            writer = config(server.config.clone()).resume()?;
            let payload_puts = server.backend.snapshot()?.0.payload_puts;
            let logs = writer.submit_logger(&logger, 1, EdenLogGroup::from(&batch))?;
            let points = source
                .submit_at(&writer, now)?
                .receipt
                .expect("point retry");
            writer.flush()?;
            confirmed(logs, 0);
            confirmed(points, 0);
            assert_eq!(server.backend.snapshot()?.0.payload_puts, payload_puts);
        } else {
            assert!(source.submit_at(&writer, now).is_err());
            assert!(
                writer
                    .submit_logger(&logger, 1, EdenLogGroup::from(&batch))
                    .is_err()
            );
        }
        drop(batch);
    }
    assert_eq!(writer.shutdown().wait()?.confirmed, 6);
    let root = std::env::temp_dir().join(format!("object-adapters-{}-{now}", std::process::id()));
    std::fs::create_dir(&root)?;
    let cfg = EmbeddedTelemetryConfig::bounded(
        &root,
        Duration::from_secs(3600),
        EmbeddedEvictionPolicy::OffloadToS3(server.config.clone()),
    )
    .with_memory_profile(EmbeddedMemoryProfile::Reader, 256 << 20);
    let reader = EmbeddedTelemetryRuntime::open(cfg)?;
    reader.mark_ready()?;
    assert!(reader.is_read_only());
    let mut points = reader.query_metrics(&MetricQuery {
        tenant: "demo".into(),
        limit: 5,
        ..Default::default()
    })?;
    points.sort_by_key(|p| (p.timestamp_unix_nanos, p.identity.name.as_ref() != "items"));
    assert_eq!(points.len(), 4);
    for (ordinal, pair) in points.chunks_exact(2).enumerate() {
        let point = &pair[0];
        assert_eq!(point.identity.name.as_ref(), "items");
        let i = ordinal as u64;
        let records = reader.query_eden_batch("demo", admitted_ids[ordinal], 2)?;
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].arguments, [EdenLogValue::U64(i)]);
        assert_eq!(*records[0].log.trace_id.expect("trace").as_bytes(), [7; 16]);
        assert_eq!(*records[0].log.span_id.expect("span").as_bytes(), [8; 8]);
        assert_eq!(
            point.value,
            MetricValue::Sum(NumberValue::Integer(1 + i as i64))
        );
        assert_eq!(point.timestamp_unix_nanos, now + i);
        assert_eq!(point.identity, points[0].identity);
        let size = &pair[1];
        assert_eq!(size.timestamp_unix_nanos, now + i);
        assert_eq!(size.identity.name.as_ref(), "item_bytes");
        assert!(point.identity.scope.attributes.is_empty());
        assert_eq!(
            size.identity.scope.attributes.as_slice(),
            &[shard_telemetry::TelemetryAttribute::new(
                "fast_telemetry.distribution.layout",
                shard_telemetry::TelemetryValue::String("otlp-scale-0-v1".into()),
            )]
        );
        let MetricValue::ExponentialHistogram(value) = &size.value else {
            panic!("expected size distribution");
        };
        assert_eq!(value.scale, 0);
        assert_eq!(value.count, HistogramCount::Integer(1 + i));
        assert_eq!((value.min_bits, value.max_bits), (None, None));
        let buckets = value.positive.as_ref().expect("positive buckets");
        // The wire indices -1 and 63 leave 63 unoccupied buckets between them.
        let spans = [
            HistogramBucketSpan {
                offset: -1,
                length: 1,
            },
            HistogramBucketSpan {
                offset: 63,
                length: 1,
            },
        ];
        assert_eq!(buckets.spans.as_slice(), &spans[..=ordinal]);
        assert_eq!(
            buckets.bucket_counts.as_slice(),
            &[HistogramCount::Integer(1); 2][..=ordinal]
        );
    }
    reader.drain()?;
    drop(reader);
    std::fs::remove_dir_all(root)?;
    Ok(())
}

fn unresolved(now: u64) -> Result<()> {
    let server = endpoint::Server::start(endpoint::Behavior::default())?;
    let mut cfg = config(server.config.clone());
    cfg.seal_bytes = 1;
    let writer = cfg.open()?;
    server
        .backend
        .lose_next_selection
        .store(true, Ordering::Release);
    server
        .backend
        .disconnect_after_selection
        .store(true, Ordering::Release);
    let r = one(&writer, now, 0).wait();
    assert_eq!(r.len(), 1);
    assert_eq!(r[0].outcome, ObjectDisposition::Unknown);
    assert!(matches!(
        one(&writer, now, 1).wait()[0].outcome,
        ObjectDisposition::Refused(_)
    ));
    server.backend.offline.store(false, Ordering::Release);
    confirmed(one(&writer, now, 2), 1);
    let shutdown = writer.shutdown();
    let status = shutdown.wait()?;
    assert_eq!(
        (
            status.pending,
            status.confirmed,
            status.unknown,
            status.refused
        ),
        (0, 1, 1, 1)
    );
    let mut losses = shard_telemetry::ObjectLossStats::default();
    losses.priority_export.previous_unresolved = 1;
    assert_eq!(shutdown.loss_stats(TelemetrySignal::Logs), losses);
    let traffic = server.backend.snapshot()?.0;
    assert_eq!((traffic.selections, traffic.payload_puts), (2, 2));
    Ok(())
}

fn late_selection(now: u64, wins: bool) -> Result<()> {
    let server = endpoint::Server::start(endpoint::Behavior::default())?;
    let mut cfg = config(server.config.clone());
    cfg.seal_bytes = 1;
    let writer = cfg.open()?;
    let baseline_fences = server.backend.snapshot()?.0.fences;
    server
        .backend
        .defer_next_selection
        .store(true, Ordering::Release);
    let original = one(&writer, now, 0).wait();
    assert_eq!(original[0].outcome, ObjectDisposition::Unknown);
    if wins {
        server.backend.deliver_deferred_selection(true)?;
    }
    server.backend.offline.store(false, Ordering::Release);
    confirmed(one(&writer, now, 1), u64::from(wins));
    if !wins {
        server.backend.deliver_deferred_selection(false)?;
    }
    confirmed(one(&writer, now, 2), 1 + u64::from(wins));
    let stats = writer.flush()?;
    assert_eq!(
        (stats.unknown, stats.confirmed, stats.refused, stats.pending),
        (1, 2, 0, 0)
    );
    assert_eq!(original[0].outcome, ObjectDisposition::Unknown);
    let traffic = server.backend.snapshot()?.0;
    // One selected first batch or one EMPTY fence. No replay.
    assert_eq!(
        (
            traffic.payload_puts,
            traffic.selections,
            traffic.fences - baseline_fences,
        ),
        (3, 2 + usize::from(wins), usize::from(!wins))
    );
    assert_eq!(writer.shutdown().wait()?, stats);
    let (reader, path) = object_reader(
        server.config.clone(),
        now,
        if wins { "won" } else { "fenced" },
    )?;
    let logs = reader.query_native(&NativeQuery {
        tenant: "demo".into(),
        labels: Default::default(),
        terms: vec![],
        start_timestamp_unix_nanos: None,
        end_timestamp_unix_nanos: None,
        limit: 10,
        direction: NativeQueryDirection::OldestFirst,
    })?;
    assert_eq!(logs.len(), 2 + usize::from(wins));
    for (i, row) in logs.iter().enumerate() {
        assert_eq!(row.line, format!("line {}", i + usize::from(!wins)));
    }
    drop(reader);
    std::fs::remove_dir_all(path)?;
    Ok(())
}

fn late_metric(now: u64, wins: bool) -> Result<()> {
    let server = endpoint::Server::start(endpoint::Behavior::default())?;
    let mut cfg = config(server.config.clone());
    cfg.seal_bytes = 1;
    let writer = cfg.open()?;
    let submit = |n: u64| -> Result<ObjectReceipt> {
        let mut batch = writer.batch("demo")?;
        batch.push_metric(&gauge(now + n, "queued", n as i64))?;
        Ok(batch.submit()?)
    };
    confirmed(submit(0)?, 0);
    server
        .backend
        .defer_next_selection
        .store(true, Ordering::Release);
    assert_eq!(submit(1)?.wait()[0].outcome, ObjectDisposition::Unknown);
    if wins {
        server.backend.deliver_deferred_selection(true)?;
    }
    server.backend.offline.store(false, Ordering::Release);
    confirmed(submit(2)?, 1 + u64::from(wins));
    if !wins {
        server.backend.deliver_deferred_selection(false)?;
    }
    assert_eq!(writer.shutdown().wait()?.unknown, 1);
    let (reader, path) = object_reader(
        server.config.clone(),
        now,
        if wins { "metric-won" } else { "metric-fenced" },
    )?;
    let mut actual = reader.query_metrics(&MetricQuery {
        tenant: "demo".into(),
        limit: 8,
        ..Default::default()
    })?;
    actual.sort_by_key(|p| p.record_ref.offset.get());
    assert_eq!(actual.len(), 2 + usize::from(wins));
    for (i, point) in actual.iter().enumerate() {
        assert_eq!(point.record_ref.offset.get(), i as u64);
        assert_eq!(
            point.timestamp_unix_nanos,
            now + if !wins && i == 1 { 2 } else { i as u64 }
        );
    }
    drop(reader);
    std::fs::remove_dir_all(path)?;
    Ok(())
}

fn interrupted_other_signal(now: u64) -> Result<()> {
    let server = endpoint::Server::start(endpoint::Behavior::default())?;
    let mut cfg = config(server.config.clone());
    cfg.seal_bytes = 1;
    let writer = cfg.open()?;
    confirmed(one(&writer, now, 0), 0);
    server
        .backend
        .defer_next_payload
        .store(true, Ordering::Release);
    let mut batch = writer.batch("demo")?;
    batch.push_metric(&gauge(now, "queued", 1))?;
    assert!(matches!(
        batch.submit()?.wait()[0].outcome,
        ObjectDisposition::Refused(_)
    ));
    assert_eq!(writer.shutdown().wait()?.refused, 1);
    server.backend.offline.store(false, Ordering::Release);
    let (reader, path) = object_reader(server.config.clone(), now, "pinned-signal")?;
    let logs = reader.query_native(&NativeQuery {
        tenant: "demo".into(),
        labels: Default::default(),
        terms: vec![],
        start_timestamp_unix_nanos: None,
        end_timestamp_unix_nanos: None,
        limit: 10,
        direction: NativeQueryDirection::OldestFirst,
    })?;
    assert_eq!(logs.len(), 1);
    assert_eq!(logs[0].line, "line 0");
    drop(reader);
    std::fs::remove_dir_all(path)?;
    Ok(())
}

fn late_page(now: u64) -> Result<()> {
    let server = endpoint::Server::start(endpoint::Behavior::default())?;
    let mut cfg = config(server.config.clone());
    cfg.seal_bytes = 1;
    cfg.transport.max_retries = 1;
    let writer = cfg.open()?;
    server
        .backend
        .defer_next_control
        .store(true, Ordering::Release);
    confirmed(one(&writer, now, 0), 0);
    confirmed(one(&writer, now, 1), 1);
    server.backend.deliver_after_retirement()?;
    confirmed(one(&writer, now, 2), 2);
    Ok(())
}

fn abort_fill(now: u64) -> Result<()> {
    let server = endpoint::Server::start(endpoint::Behavior::default())?;
    let writer = config(server.config.clone()).open()?;
    let before = server.backend.snapshot()?.0.puts;
    let mut batch = writer.batch("demo")?;
    batch.push_log(&OtlpLogEvent {
        timestamp_unix_nanos: now,
        ..Default::default()
    })?;
    let over = OtlpLogEvent {
        message: Arc::from("x".repeat(256 << 10)),
        ..Default::default()
    };
    assert!(batch.push_log(&over).is_err());
    assert!(batch.submit().is_err());
    let r = writer.flush()?;
    assert_eq!((r.refused, r.pending, r.confirmed), (2, 0, 0));
    assert_eq!(server.backend.snapshot()?.0.puts, before);
    let last = one(&writer, now, 0);
    assert_eq!(writer.shutdown().wait()?.confirmed, 1);
    confirmed(last, 0);
    Ok(())
}

fn partial_signals(now: u64) -> Result<()> {
    let server = endpoint::Server::start(endpoint::Behavior::default())?;
    let writer = config(server.config.clone()).open()?;
    let log = |i: u64| OtlpLogEvent {
        timestamp_unix_nanos: now + i,
        message: format!("request {i}").into(),
        ..Default::default()
    };
    let mut batch = writer.batch("demo")?;
    batch.push_log(&log(0))?;
    batch.push_metric(&gauge(now, "busy", 1))?;
    batch.push_metric(&gauge(now, "busy", 2))?;
    let receipt = batch.submit()?;
    let status = writer.flush()?;
    let outcomes = receipt.wait();
    assert_eq!(outcomes.len(), 2);
    assert!(
        outcomes
            .iter()
            .any(|r| r.partition.topic_id == TelemetrySignal::Logs.topic_id()
                && matches!(
                    r.outcome,
                    ObjectDisposition::Selected {
                        first_offset: 0,
                        next_offset: 1,
                        ..
                    }
                ))
    );
    assert!(outcomes.iter().any(
        |r| r.partition.topic_id == TelemetrySignal::Metrics.topic_id()
            && r.rows == 2
            && matches!(r.outcome, ObjectDisposition::Refused(_))
    ));
    assert_eq!(
        (
            status.confirmed,
            status.refused,
            status.unknown,
            status.pending
        ),
        (1, 2, 0, 0)
    );

    let mut receipts = Vec::new();
    for i in 0..2 {
        let mut batch = writer.batch("demo")?;
        batch.push_log(&log(i + 1))?;
        batch.push_metric(&gauge(now + i, "busy", 10 + i as i64))?;
        batch.push_metric(&gauge(now + i, "free", 20 + i as i64))?;
        receipts.push(batch.submit()?);
    }
    let status = writer.shutdown().wait()?;
    assert_eq!(
        (
            status.confirmed,
            status.refused,
            status.unknown,
            status.pending
        ),
        (7, 2, 0, 0)
    );
    for (i, receipt) in receipts.into_iter().enumerate() {
        let reports = receipt.wait();
        assert_eq!(reports.len(), 2);
        for (signal, first, n) in [
            (TelemetrySignal::Logs, i as u64 + 1, 1),
            (TelemetrySignal::Metrics, i as u64 * 2, 2),
        ] {
            assert!(reports.iter().any(|r|r.partition.topic_id==signal.topic_id() && r.rows==n && matches!(r.outcome,ObjectDisposition::Selected{first_offset,next_offset,..} if first_offset==first && next_offset==first+n)));
        }
    }
    let root = std::env::temp_dir().join(format!("object-partial-{}-{now}", std::process::id()));
    std::fs::create_dir(&root)?;
    let cfg = EmbeddedTelemetryConfig::bounded(
        &root,
        Duration::from_secs(3600),
        EmbeddedEvictionPolicy::OffloadToS3(server.config.clone()),
    )
    .with_memory_profile(EmbeddedMemoryProfile::Reader, 256 << 20);
    let reader = EmbeddedTelemetryRuntime::open(cfg)?;
    reader.mark_ready()?;
    assert!(reader.is_read_only());
    let mut actual = reader.query_metrics(&MetricQuery {
        tenant: "demo".into(),
        limit: 8,
        ..Default::default()
    })?;
    actual.sort_by_key(|p| p.record_ref.offset.get());
    assert_eq!(actual.len(), 4);
    for (i, pair) in actual.chunks_exact(2).enumerate() {
        for (name, v) in [("busy", 10), ("free", 20)] {
            let row = pair
                .iter()
                .find(|p| p.identity.name.as_ref() == name)
                .expect("series");
            assert_eq!(
                row.value,
                MetricValue::Gauge(NumberValue::Integer(v + i as i64))
            );
            assert_eq!(row.timestamp_unix_nanos, now + i as u64);
        }
    }
    for (i, row) in actual.iter().enumerate() {
        assert_eq!(row.record_ref.offset.get(), i as u64);
    }
    let logs = reader.query_native(&NativeQuery {
        tenant: "demo".into(),
        labels: Default::default(),
        terms: vec![],
        start_timestamp_unix_nanos: None,
        end_timestamp_unix_nanos: None,
        limit: 5,
        direction: NativeQueryDirection::OldestFirst,
    })?;
    assert_eq!(logs.len(), 3);
    for (i, row) in logs.iter().enumerate() {
        assert_eq!(row.line, format!("request {i}"));
    }
    reader.drain()?;
    drop(reader);
    std::fs::remove_dir_all(&root)?;
    Ok(())
}

// A reader resolves one span per identity and one gauge per series and time.
// A seal must never confirm two conflicting winners for that same identity.
fn conflicting_spans(now: u64) -> Result<()> {
    let server = endpoint::Server::start(endpoint::Behavior::default())?;
    let writer = config(server.config.clone()).open()?;
    let mut changed = typed_span(now);
    changed.name = "replacement".into();
    let mut batch = writer.batch("demo")?;
    batch.push_span(OtlpSpanEvent::from_durable(&typed_span(now))?)?;
    batch.push_span(OtlpSpanEvent::from_durable(&changed)?)?;
    batch.push_log(&OtlpLogEvent {
        timestamp_unix_nanos: now,
        message: "unrelated".into(),
        ..Default::default()
    })?;
    let first = batch.submit()?;
    let stats = writer.flush()?;
    let outcomes = first.wait();
    assert_eq!(outcomes.len(), 2);
    assert!(
        outcomes.iter().any(
            |r| r.partition.topic_id == TelemetrySignal::Traces.topic_id()
                && r.rows == 2
                && matches!(r.outcome, ObjectDisposition::Refused(_))
        ),
        "{outcomes:?}"
    );
    assert!(
        outcomes
            .iter()
            .any(|r| r.partition.topic_id == TelemetrySignal::Logs.topic_id()
                && matches!(
                    r.outcome,
                    ObjectDisposition::Selected {
                        first_offset: 0,
                        next_offset: 1,
                        ..
                    }
                ))
    );
    assert_eq!((stats.confirmed, stats.refused), (1, 2));

    // A seal may combine slots. The check covers all of them.
    let mut receipts = Vec::new();
    for span in [typed_span(now), changed.clone()] {
        let mut batch = writer.batch("demo")?;
        batch.push_span(OtlpSpanEvent::from_durable(&span)?)?;
        receipts.push(batch.submit()?);
    }
    assert_eq!(writer.flush()?.refused, 4);
    for receipt in receipts {
        let rows = receipt.wait();
        assert_eq!(rows.len(), 1);
        assert!(matches!(rows[0].outcome, ObjectDisposition::Refused(_)));
    }

    // Rejected rows consumed no offsets. A later publication can supersede
    // an earlier version, with the usual reader semantics.
    let initial = mixed(&writer, now);
    writer.flush()?;
    confirmed(initial, 0);
    let mut batch = writer.batch("demo")?;
    batch.push_span(OtlpSpanEvent::from_durable(&changed)?)?;
    batch.push_metric(&gauge(now, "queued", 55))?;
    let later = batch.submit()?;
    let end = writer.shutdown().wait()?;
    confirmed(later, 1);
    assert_eq!(
        (end.confirmed, end.refused, end.unknown, end.pending),
        (5, 4, 0, 0)
    );
    let (reader, path) = object_reader(server.config.clone(), now, "corrected")?;
    let spans = reader.query_traces(&TraceQuery {
        tenant: "demo".into(),
        limit: 4,
        ..Default::default()
    })?;
    assert_eq!(spans.len(), 1);
    assert_eq!(spans[0].name.as_ref(), "replacement");
    assert_eq!(spans[0].record_ref.offset.get(), 1);
    let points = reader.query_metrics(&MetricQuery {
        tenant: "demo".into(),
        limit: 4,
        ..Default::default()
    })?;
    assert_eq!(points.len(), 1);
    assert_eq!(
        points[0].value,
        MetricValue::Gauge(NumberValue::Integer(55))
    );
    assert_eq!(points[0].record_ref.offset.get(), 1);
    drop(reader);
    std::fs::remove_dir_all(path)?;
    Ok(())
}

fn object_reader(
    s3: S3ObjectStoreConfig,
    now: u64,
    suffix: &str,
) -> Result<(shard_telemetry::DurableTelemetryStore, std::path::PathBuf)> {
    let path = std::env::temp_dir().join(format!("object-{suffix}-{}-{now}", std::process::id()));
    std::fs::create_dir(&path)?;
    let cfg = EmbeddedTelemetryConfig::bounded(
        &path,
        Duration::from_secs(3600),
        EmbeddedEvictionPolicy::OffloadToS3(s3),
    )
    .with_memory_profile(EmbeddedMemoryProfile::Reader, 256 << 20);
    let memory = cfg.memory_plan()?.ok_or("reader memory")?;
    let store = shard_telemetry::DurableTelemetryStore::open_with_catalog_recovery_limit(
        cfg.store,
        cfg.object_tier,
        cfg.local_limits,
        Some(shard_telemetry::S3ObjectStorePublicationLimits {
            max_upload_bytes: memory.publication as usize,
            max_concurrent_uploads: 1,
        }),
        memory.catalog as usize,
    )?;
    assert!(store.is_read_only());
    Ok((store, path))
}

fn promoted_ids(now: u64) -> Result<()> {
    use shard_telemetry::{AnalyticsColumn, AnalyticsScanRequest, MetadataField};
    let server = endpoint::Server::start(endpoint::Behavior::default())?;
    let writer = config(server.config.clone()).open()?;
    let trace = TraceId::from_bytes([7; 16])?;
    let span = SpanId::from_bytes([8; 8])?;
    let log = OtlpLogEvent {
        timestamp_unix_nanos: now,
        message: "linked".into(),
        trace_id: Some(trace),
        span_id: Some(span),
        ..Default::default()
    };
    let fields = |key: &str, value: &str| Arc::new(vec![MetadataField::new(key, value)]);
    let zero_trace: TraceId = serde_json::from_value(serde_json::to_value([0u8; 16])?)?;
    let zero_span: SpanId = serde_json::from_value(serde_json::to_value([0u8; 8])?)?;
    for bad in [
        OtlpLogEvent {
            fields: fields("otel.trace_id", &"01".repeat(16)),
            ..log.clone()
        },
        OtlpLogEvent {
            fields: fields("otel.span_id", &"00".repeat(8)),
            ..log.clone()
        },
        OtlpLogEvent {
            trace_id: Some(zero_trace),
            ..log.clone()
        },
        OtlpLogEvent {
            span_id: Some(zero_span),
            ..log.clone()
        },
    ] {
        let mut batch = writer.batch("demo")?;
        batch.push_log(&bad)?;
        let receipt = batch.submit()?;
        writer.flush()?;
        let results = receipt.wait();
        assert_eq!(results.len(), 1);
        assert!(
            matches!(results[0].outcome, ObjectDisposition::Refused(_)),
            "{results:?}"
        );
    }
    let mut batch = writer.batch("demo")?;
    batch.push_log(&OtlpLogEvent {
        fields: Arc::new(vec![
            MetadataField::new("otel.trace_id", trace.to_string()),
            MetadataField::new("otel.span_id", span.to_string()),
        ]),
        ..log
    })?;
    let receipt = batch.submit()?;
    let end = writer.shutdown().wait()?;
    confirmed(receipt, 0);
    assert_eq!(
        (end.confirmed, end.refused, end.pending, end.unknown),
        (1, 4, 0, 0)
    );
    let (reader, path) = object_reader(server.config.clone(), now, "promoted")?;
    let mut q = AnalyticsScanRequest::new("demo");
    q.columns = vec![
        AnalyticsColumn::Offset,
        AnalyticsColumn::TraceId,
        AnalyticsColumn::SpanId,
    ];
    let mut count = 0;
    reader.scan_analytics(&q, &mut |rows| {
        for row in rows {
            assert_eq!(row.offset, 0);
            assert_eq!(row.trace_id.as_deref(), Some(trace.to_string().as_str()));
            assert_eq!(row.span_id.as_deref(), Some(span.to_string().as_str()));
            count += 1;
        }
        Ok(())
    })?;
    assert_eq!(count, 1);
    drop(reader);
    std::fs::remove_dir_all(path)?;
    Ok(())
}

fn next_catalog_page(now: u64) -> Result<()> {
    use shard_telemetry::{AnalyticsColumn, AnalyticsScanOrder, AnalyticsScanRequest};
    let server = endpoint::Server::start(endpoint::Behavior::default())?;
    let mut cfg = config(server.config.clone());
    cfg.buffers.max_ram_bytes = 48 << 20;
    cfg.seal_bytes = 1;
    let writer = cfg.open()?;
    for i in 0..130 {
        confirmed(one(&writer, now, i), i);
    }
    let end = writer.shutdown().wait()?;
    assert_eq!(
        (
            end.confirmed,
            end.packs,
            end.pending,
            end.unknown,
            end.refused
        ),
        (130, 130, 0, 0, 0)
    );
    let (reader, path) = object_reader(server.config.clone(), now, "rollover")?;
    let mut q = AnalyticsScanRequest::new("demo");
    q.columns = vec![
        AnalyticsColumn::Offset,
        AnalyticsColumn::Timestamp,
        AnalyticsColumn::Message,
    ];
    q.order = Some(AnalyticsScanOrder::TimestampAscending);
    q.limit = Some(131);
    let mut count = 0;
    reader.scan_analytics(&q, &mut |rows| {
        for row in rows {
            assert_eq!(row.offset, count);
            assert_eq!(
                row.message.as_deref(),
                Some(format!("line {count}").as_str())
            );
            count += 1;
        }
        Ok(())
    })?;
    assert_eq!(count, 130);
    drop(reader);
    std::fs::remove_dir_all(path)?;
    Ok(())
}

fn mixed_log_refusal(receipt: ObjectReceipt, logs: u64, offset: u64) {
    let outcomes = receipt.wait();
    assert_eq!(outcomes.len(), 2);
    assert!(
        outcomes
            .iter()
            .any(|r| r.partition.topic_id == TelemetrySignal::Logs.topic_id()
                && r.rows == logs
                && matches!(r.outcome, ObjectDisposition::Refused(_))),
        "{outcomes:?}"
    );
    assert!(outcomes.iter().any(
        |r| r.partition.topic_id == TelemetrySignal::Metrics.topic_id()
            && matches!(
                r.outcome,
                ObjectDisposition::Selected {
                    first_offset, next_offset, ..
                } if first_offset == offset && next_offset == offset + 1
            )
    ));
}

// Even a small compressed body must fit the reader's expanded metadata lane.
fn log_frame_limits(now: u64) -> Result<()> {
    let server = endpoint::Server::start(endpoint::Behavior::default())?;
    let mut cfg = config(server.config.clone());
    cfg.buffers.max_ram_bytes = 2 << 30;
    cfg.buffers.slabs_per_owner = 4;
    cfg.buffers.slab_bytes = 66 << 20;
    cfg.seal_bytes = 1;
    let writer = cfg.open()?;
    let mut batch = writer.batch("demo")?;
    batch.push_log(&OtlpLogEvent {
        timestamp_unix_nanos: now,
        message: "large body".into(),
        body: Some(TelemetryValue::String("x".repeat(65 << 20).into())),
        ..Default::default()
    })?;
    batch.push_metric(&gauge(now, "queued", 42))?;
    mixed_log_refusal(batch.submit()?, 1, 0);

    // One timestamp beyond the signed limit rejects the log frame as a
    // unit. The independent metric still advances its own offset.
    let max = i64::MAX as u64;
    let mut batch = writer.batch("demo")?;
    for timestamp_unix_nanos in [now, max + 1] {
        batch.push_log(&OtlpLogEvent {
            timestamp_unix_nanos,
            message: "outside range".into(),
            ..Default::default()
        })?;
    }
    batch.push_metric(&gauge(now + 1, "queued", 43))?;
    mixed_log_refusal(batch.submit()?, 2, 1);
    confirmed(one(&writer, max - 1, 1), 0);
    let status = writer.shutdown().wait()?;
    assert_eq!(
        (
            status.confirmed,
            status.refused,
            status.pending,
            status.unknown
        ),
        (3, 3, 0, 0)
    );
    assert_eq!(server.backend.snapshot()?.0.selections, 3);
    let (reader, path) = object_reader(server.config.clone(), now, "typed-limit")?;
    let rows = reader.query_native(&NativeQuery {
        tenant: "demo".into(),
        labels: Default::default(),
        terms: vec![],
        start_timestamp_unix_nanos: None,
        end_timestamp_unix_nanos: None,
        limit: 2,
        direction: NativeQueryDirection::OldestFirst,
    })?;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].line, "line 1");
    assert_eq!(rows[0].timestamp_unix_nanos, i64::MAX);
    let mut points = reader.query_metrics(&MetricQuery {
        tenant: "demo".into(),
        limit: 2,
        ..Default::default()
    })?;
    assert_eq!(points.len(), 2);
    points.sort_by_key(|p| p.timestamp_unix_nanos);
    assert_eq!(
        points[1].value,
        MetricValue::Gauge(NumberValue::Integer(43))
    );
    assert_eq!(
        points[0].value,
        MetricValue::Gauge(NumberValue::Integer(42))
    );
    drop(reader);
    std::fs::remove_dir_all(path)?;
    Ok(())
}
