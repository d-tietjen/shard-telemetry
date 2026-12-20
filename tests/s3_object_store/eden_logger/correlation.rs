//! The two public producers share dimensions, never pack-local ordinals.
use super::contract::directory;
use ::eden_logger::declared::{
    Context, Kind, Limits, Outcome, Parameter, Render, Source, Template, Value,
};
use ::eden_logger::{LogAudience, LogLevel};
use fast_telemetry::{
    Counter, ExportMetrics, MetricKind, MetricLabel, MetricLabels, MetricMeta, MetricScope,
    MetricVisitor, Runtime, RuntimeConfig, SpanId, TraceId,
};
use shard_telemetry::{
    EdenLogAck, EdenLogValue, EdenLogger, EdenLoggerConfig, EmbeddedEvictionPolicy,
    EmbeddedMemoryProfile, EmbeddedTelemetryConfig, EmbeddedTelemetryRuntime, FastTelemetryConfig,
    FastTelemetryExporter, MetricQuery, MetricValue, NumberValue, S3ObjectStoreConfig,
    TelemetryAttribute, TelemetryValue,
};
use std::path::Path;
use std::sync::{Arc, mpsc};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const ROWS: usize = 128;
static COMPLETE: Template = Template {
    id: "work.complete",
    level: LogLevel::Info,
    audience: LogAudience::Internal,
    literals: &["completed job ", " in ", "ms"],
    parameters: &[
        Parameter {
            name: "job",
            kind: Kind::U64,
            unit: None,
            missing: None,
            render: Render::Hex(16),
        },
        Parameter {
            name: "duration",
            kind: Kind::U64,
            unit: Some("ms"),
            missing: Some("unknown"),
            render: Render::Display,
        },
    ],
};

struct Jobs(Counter);

impl ExportMetrics for Jobs {
    fn visit_metrics<V: MetricVisitor + ?Sized>(&self, visitor: &mut V) {
        visitor.counter(
            MetricMeta {
                name: "jobs",
                help: "Completed jobs",
                kind: MetricKind::Counter,
                unit: None,
            },
            MetricLabels::one(MetricLabel {
                name: "queue",
                value: "exports",
            }),
            self.0.sum() as i64,
        );
    }
}

fn ids(job: u64) -> (TraceId, SpanId) {
    let trace = TraceId::from_hex(&format!("fedcba9876543210{job:016x}")).expect("trace");
    let span = SpanId::from_hex(&format!("{:016x}", job ^ u64::MAX)).expect("span");
    (trace, span)
}

fn check(path: &Path, remote: Option<S3ObjectStoreConfig>) {
    let open = |dir: &str, profile| {
        let mut config = EmbeddedTelemetryConfig::bounded(
            path.join(dir),
            Duration::from_secs(3600),
            remote.clone().map_or(
                EmbeddedEvictionPolicy::Delete,
                EmbeddedEvictionPolicy::OffloadToS3,
            ),
        );
        if remote.is_none() {
            config.store.object_store_directory = Some(path.join("archive"));
        }
        config.store.tenant_partitions = 1;
        Arc::new(
            EmbeddedTelemetryRuntime::open(config.with_memory_profile(profile, 256 << 20))
                .expect("open"),
        )
    };
    let clock = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_nanos() as u64;
    {
        let writer = open("writer", EmbeddedMemoryProfile::Writer);
        let runtime = Runtime::new(RuntimeConfig::default());
        let jobs = runtime.register_metrics(MetricScope::new("dispatcher"), Jobs(Counter::new(1)));
        let snapshots = writer
            .attach(|| {
                FastTelemetryExporter::new(
                    Arc::clone(&runtime),
                    Arc::clone(&writer),
                    FastTelemetryConfig::new("demo", "worker")
                        .with_max_series(1)
                        .with_max_points_per_export(1),
                )
            })
            .expect("metrics");
        writer.mark_ready().expect("ready");
        let limits = Limits {
            templates: 1,
            batches: 2,
            records: ROWS,
            values: 8 * ROWS,
            bytes: 64 << 10,
        };
        let config = EdenLoggerConfig {
            tenant: "demo".into(),
            limits,
            max_buffer_bytes: EdenLoggerConfig::buffer_bytes(limits).expect("pool"),
            max_batch_bytes: 2 << 20,
            wait_for_index: true,
        };
        let (tx, rx) = mpsc::sync_channel(2);
        let logger = EdenLogger::start(Arc::clone(&writer), config, move |_, _, ack| {
            tx.send(ack).expect("ack");
        })
        .expect("logger");
        let template = logger.register(&COMPLETE).expect("register");
        for batch_id in 1..=2u64 {
            let source = Source {
                resource: &[("service.name", Value::Text("worker"))],
                scope_name: "dispatcher",
                ..Source::default()
            };
            let mut batch = logger.batch(batch_id.into(), source).expect("batch");
            for i in 0..ROWS as u64 {
                let job = (batch_id - 1) * ROWS as u64 + i + 1;
                let (trace, span) = ids(job);
                let ctx = Context {
                    timestamp_unix_nanos: clock + job,
                    observed_timestamp_unix_nanos: clock + 500 + job,
                    trace_id: Some(&trace.to_string()),
                    span_id: Some(&span.to_string()),
                    labels: &[("queue", "exports")],
                    ..Context::default()
                };
                let duration = if i == 0 {
                    Value::Missing
                } else {
                    Value::U64(15)
                };
                assert_eq!(
                    batch.push(&template, ctx, &[Value::U64(job), duration]),
                    Ok(Outcome::Staged)
                );
                jobs.0.inc();
            }
            batch.submit().expect("submit");
            assert!(matches!(
                rx.recv_timeout(Duration::from_secs(30)).expect("ack"),
                EdenLogAck::Indexed(_)
            ));
            let report = snapshots
                .export_once_at(clock + batch_id * ROWS as u64)
                .expect("export");
            assert_eq!(
                (
                    report.admitted_series,
                    report.appended_points,
                    report.dropped_points
                ),
                (1, 1, 0)
            );
        }
        logger.shutdown().expect("drain logs");
        writer.drain().expect("publish both signals");
    }
    let reader = open("fresh", EmbeddedMemoryProfile::Reader);
    reader.mark_ready().expect("ready");
    assert!(reader.is_read_only());
    let mut points = reader
        .query_metrics(&MetricQuery {
            tenant: "demo".into(),
            limit: 4,
            ..Default::default()
        })
        .expect("snapshots");
    points.sort_by_key(|p| p.timestamp_unix_nanos);
    assert_eq!(points.len(), 2);
    assert_eq!(points[0].identity, points[1].identity);
    for (i, point) in points.iter().enumerate() {
        let count = (i + 1) * ROWS;
        assert_eq!(point.timestamp_unix_nanos, clock + count as u64);
        assert_eq!(
            point.value,
            MetricValue::Sum(NumberValue::Integer(count as i64))
        );
        let identity = &point.identity;
        assert_eq!(identity.scope.name.as_ref(), "dispatcher");
        assert_eq!(
            identity.resource.attributes.as_slice(),
            &[TelemetryAttribute::new(
                "service.name",
                TelemetryValue::String("worker".into())
            )]
        );
        assert_eq!(
            identity.point_attributes.as_slice(),
            &[TelemetryAttribute::new(
                "queue",
                TelemetryValue::String("exports".into())
            )]
        );
        let rows = reader
            .query_eden_batch("demo", (i + 1) as u128, ROWS as u32)
            .expect("typed logs");
        assert_eq!(rows.len(), ROWS);
        for (ordinal, row) in rows.iter().enumerate() {
            let job = (i * ROWS + ordinal + 1) as u64;
            let (trace, span) = ids(job);
            assert_eq!(
                row.log.trace_id.expect("trace").as_bytes(),
                trace.as_bytes()
            );
            assert_eq!(row.log.span_id.expect("span").as_bytes(), span.as_bytes());
            assert_eq!(row.log.timestamp_unix_nanos, clock + job);
            assert_eq!(row.log.observed_timestamp_unix_nanos, clock + 500 + job);
            assert_eq!(row.log.scope.name.as_ref(), "dispatcher");
            assert!(row.labels().any(|pair| pair == ("queue", "exports")));
            assert!(row.resource().eq([("service.name", Value::Text("worker"))]));
            let declaration = row.template.as_ref().expect("declaration");
            assert_eq!(declaration.id.as_ref(), COMPLETE.id);
            assert_eq!(declaration.parameters[1].unit.as_deref(), Some("ms"));
            let (duration, text) = if ordinal == 0 {
                (EdenLogValue::Missing, "unknown")
            } else {
                (EdenLogValue::U64(15), "15")
            };
            assert_eq!(row.arguments, [EdenLogValue::U64(job), duration]);
            assert_eq!(
                row.log.message.as_ref(),
                format!("completed job {job:016x} in {text}ms")
            );
        }
    }
    reader.drain().expect("close reader");
}

#[test]
fn changing_request_ids_preserve_one_metric_series() {
    let path = directory();
    check(&path, None);
    std::fs::remove_dir_all(path).expect("clean");
}

#[test]
#[ignore = "requires a disposable S3/MinIO prefix with listing for cleanup"]
fn s3_readback_preserves_log_ids_and_one_metric_series() {
    let fixture = super::super::embedded::Fixture {
        directory: directory(),
        s3: super::super::contract_config(),
    };
    check(&fixture.directory, Some(fixture.s3.clone()));
}
