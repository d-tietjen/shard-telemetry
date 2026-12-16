//! Only public APIs. Also usable from an independent Rust application.

#[path = "mixed.rs"]
mod mixed;

use std::path::{Path, PathBuf};
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use ::eden_logger::declared::{
    Context, Error, Kind, Limits, Outcome, Parameter, Render, Source, Template, Value,
};
use ::eden_logger::{EdenLog, LogAudience, LogContext, LogLevel};
use shard_telemetry::{
    AnalyticsColumn, AnalyticsScanRequest, DurableTelemetryStore, EdenLogAck, EdenLogRecord,
    EdenLogValue, EdenLogger, EdenLoggerConfig, EmbeddedEvictionPolicy, EmbeddedMemoryProfile,
    EmbeddedTelemetryConfig, EmbeddedTelemetryRuntime, LogQuery, LokiStore, MetadataField,
    NativeQuery, NativeQueryDirection, NativeTelemetryAppendAck, S3ObjectStoreConfig, TraceId,
};

const WAIT: Duration = Duration::from_secs(30);
const TRACE: &str = "ABCDEFFE0123456789abcdefabcd1234";
const SPAN: &str = "AABBCCDDEEFF0011";
const LEVEL: LogLevel = LogLevel::Info;
const AUDIENCE: LogAudience = LogAudience::Internal;
const fn slot(name: &'static str, kind: Kind, render: Render) -> Parameter {
    Parameter {
        name,
        kind,
        unit: None,
        missing: None,
        render,
    }
}
static V1: Template = Template {
    id: "work.v1",
    level: LEVEL,
    audience: AUDIENCE,
    literals: &[
        "job#", " ", " value=", " status=", " raw=", " ", " delay=", "ns",
    ],
    parameters: &[
        slot("id", Kind::U64, Render::Hex(16)),
        slot("name", Kind::Text, Render::Quoted),
        slot("delta", Kind::I64, Render::Decimal(8)),
        slot("done", Kind::Bool, Render::Display),
        slot("bytes", Kind::Bytes, Render::Display),
        slot("ratio", Kind::F64, Render::Fixed(3)),
        Parameter {
            unit: Some("ns"),
            missing: Some("none"),
            ..slot("delay", Kind::U64, Render::Display)
        },
    ],
};
static V2: Template = Template {
    id: "work.v2",
    level: LEVEL,
    audience: AUDIENCE,
    literals: &["job#", " done"],
    parameters: &[slot("id", Kind::Text, Render::Display)],
};
static SIZE: Template = Template {
    id: "size",
    level: LEVEL,
    audience: AUDIENCE,
    literals: &["size=", "B"],
    parameters: &[slot("bytes", Kind::U64, Render::Hex(16))],
};

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_nanos() as u64
}

pub fn directory() -> PathBuf {
    let path = std::env::temp_dir().join(format!("logger-{}-{}", std::process::id(), now()));
    std::fs::create_dir(&path).expect("unique test directory");
    path
}

fn config() -> EdenLoggerConfig {
    let limits = Limits {
        templates: 2,
        batches: 1,
        records: 5,
        values: 70,
        bytes: 4096,
    };
    EdenLoggerConfig {
        tenant: "demo".into(),
        limits,
        max_buffer_bytes: EdenLoggerConfig::buffer_bytes(limits).expect("finite pool"),
        max_batch_bytes: 64 << 10,
        wait_for_index: true,
    }
}

fn submit(
    writer: &Arc<EmbeddedTelemetryRuntime>,
    clock: u64,
    ordinary: &EdenLog,
) -> (NativeTelemetryAppendAck, Vec<String>) {
    let (tx, rx) = mpsc::sync_channel(0);
    let logger = EdenLogger::start(Arc::clone(writer), config(), move |id, batch, ack| {
        tx.send((id, batch.records().len(), ack))
            .expect("settlement");
    })
    .expect("start logger");
    let work = logger.register(&V1).expect("register work");
    let source = Source {
        resource: &[
            ("service.name", Value::Text("worker")),
            ("counter", Value::U64(u64::MAX)),
        ],
        resource_schema_url: "resource/v1",
        scope_name: "scheduler",
        scope_version: "1.2",
        scope: &[("kind", Value::Bytes(&[0, 0xff]))],
        scope_schema_url: "scope/v1",
    };
    let mut batch = logger.batch(101, source).expect("lease");
    for i in 0..3 {
        let ctx = Context {
            timestamp_unix_nanos: clock + 3 - i,
            observed_timestamp_unix_nanos: clock + 6 + i,
            trace_id: Some(TRACE),
            span_id: Some(SPAN),
            flags: 0xfedcba98,
            labels: &[("app", "worker"), ("zone", "x"), ("zone", "y")],
            attributes: &[("done", Value::Missing), ("done", Value::Bool(true))],
        };
        let args = [
            Value::U64(u64::MAX - i),
            Value::Text("π\" \n"),
            Value::I64(i64::MIN + i as i64),
            Value::Bool(i == 0),
            Value::Bytes(&[0, 255, 127]),
            Value::F64Bits(0x7ff8_1234_5678_9abc + i),
            Value::Missing,
        ];
        assert_eq!(batch.push(&work, ctx, &args), Ok(Outcome::Staged));
    }
    let raw = Context {
        timestamp_unix_nanos: clock,
        observed_timestamp_unix_nanos: clock + 10,
        trace_id: Some("noncanonical"),
        span_id: Some(""),
        ..Context::default()
    };
    assert_eq!(
        batch.push_raw(LEVEL, AUDIENCE, raw, "raw\nvalue 🦀"),
        Ok(Outcome::Staged)
    );
    batch
        .push_log(ordinary, clock + 11)
        .expect("existing structured log");
    let expected = batch
        .records()
        .map(|row| row.to_string())
        .collect::<Vec<_>>();
    batch.submit().expect("queue");
    // The worker cannot finish settlement until this thread receives the ACK.
    assert_eq!(logger.batch(102, source).unwrap_err(), Error::Full);
    let (id, count, ack) = rx.recv_timeout(WAIT).expect("worker reply");
    assert_eq!((id, count), (101, 5));
    let EdenLogAck::Indexed(ack) = ack else {
        panic!("indexed settlement: {ack:?}")
    };
    let deadline = Instant::now() + WAIT;
    loop {
        match logger.batch(102, source) {
            Ok(returned) => {
                assert_eq!(returned.records().len(), 0);
                break;
            }
            Err(Error::Full) if Instant::now() < deadline => std::thread::yield_now(),
            other => panic!("expected recycled storage: {other:?}"),
        }
    }
    logger.shutdown().expect("join");
    let rows = writer
        .query_eden_batch("demo", 101, 5)
        .expect("indexed readback");
    assert_eq!(
        rows.iter()
            .map(|r| r.log.message.as_ref())
            .collect::<Vec<_>>(),
        expected
    );
    (ack, expected)
}

fn verify(rows: &[EdenLogRecord], clock: u64, ordinary: &EdenLog, expected: &[String]) {
    assert_eq!(rows.len(), 5);
    for (i, row) in rows.iter().enumerate() {
        assert_eq!(row.ordinal as usize, i);
        assert_eq!(row.log.message.as_ref(), expected[i]);
        assert_eq!(row.log.severity_text.as_ref(), "INFO");
        assert_eq!(row.audience, AUDIENCE);
        assert_eq!(
            row.resource().collect::<Vec<_>>(),
            [
                ("service.name", Value::Text("worker")),
                ("counter", Value::U64(u64::MAX))
            ]
        );
        assert_eq!(row.log.resource.schema_url.as_ref(), "resource/v1");
        assert_eq!(
            row.scope().collect::<Vec<_>>(),
            [("kind", Value::Bytes(&[0, 255]))]
        );
        assert_eq!(row.log.scope.name.as_ref(), "scheduler");
        assert_eq!(row.log.scope.version.as_ref(), "1.2");
        assert_eq!(row.log.scope.schema_url.as_ref(), "scope/v1");
    }
    for (i, row) in rows.iter().take(3).enumerate() {
        let i = i as u64;
        assert_eq!(row.log.timestamp_unix_nanos, clock + 3 - i);
        assert_eq!(row.log.observed_timestamp_unix_nanos, clock + 6 + i);
        assert_eq!(row.trace_id(), Some(TRACE));
        assert_eq!(row.span_id(), Some(SPAN));
        assert_eq!(
            row.log.trace_id.expect("typed trace").to_string(),
            TRACE.to_lowercase()
        );
        assert_eq!(
            row.log.span_id.expect("typed span").to_string(),
            SPAN.to_lowercase()
        );
        assert_eq!(row.log.flags, 0xfedcba98);
        assert_eq!(
            row.labels().collect::<Vec<_>>(),
            [("app", "worker"), ("zone", "x"), ("zone", "y")]
        );
        assert_eq!(
            row.attributes().collect::<Vec<_>>(),
            [("done", Value::Missing), ("done", Value::Bool(true))]
        );
        let template = row.template.as_ref().expect("declared");
        assert_eq!(template.id.as_ref(), V1.id);
        assert_eq!(
            template
                .literals
                .iter()
                .map(AsRef::as_ref)
                .collect::<Vec<&str>>(),
            V1.literals
        );
        assert_eq!(template.parameters.len(), V1.parameters.len());
        for (p, expected) in template.parameters.iter().zip(V1.parameters) {
            assert_eq!(
                (
                    p.name.as_ref(),
                    p.kind,
                    p.unit.as_deref(),
                    p.missing.as_deref(),
                    p.render
                ),
                (
                    expected.name,
                    expected.kind,
                    expected.unit,
                    expected.missing,
                    expected.render
                )
            );
        }
        assert_eq!(
            row.arguments,
            [
                EdenLogValue::U64(u64::MAX - i),
                EdenLogValue::Text("π\" \n".into()),
                EdenLogValue::I64(i64::MIN + i as i64),
                EdenLogValue::Bool(i == 0),
                EdenLogValue::Bytes(Arc::from([0, 255, 127])),
                EdenLogValue::F64Bits(0x7ff8_1234_5678_9abc + i),
                EdenLogValue::Missing,
            ]
        );
    }
    assert!(rows[3].template.is_none());
    assert_eq!(rows[3].log.timestamp_unix_nanos, clock);
    assert_eq!(rows[3].log.observed_timestamp_unix_nanos, clock + 10);
    assert_eq!(rows[3].trace_id(), Some("noncanonical"));
    assert_eq!(rows[3].span_id(), Some(""));
    assert!(rows[3].log.trace_id.is_none());
    assert_eq!(rows[3].log.message.as_ref(), "raw\nvalue 🦀");
    assert_eq!(rows[4].log.message.as_ref(), ordinary.message);
    assert_eq!(
        rows[4].log.timestamp_unix_nanos,
        ordinary
            .timestamp
            .timestamp_nanos_opt()
            .expect("event timestamp") as u64
    );
    assert_eq!(rows[4].log.observed_timestamp_unix_nanos, clock + 11);
    assert_eq!(
        rows[4].attributes().collect::<Vec<_>>(),
        [
            ("code.file.path", Value::Text("example.rs")),
            ("code.line.number", Value::U64(87))
        ]
    );
}

pub fn run(directory: &Path, remote: Option<S3ObjectStoreConfig>) {
    let settings = |name: &str, profile| {
        let mut config = EmbeddedTelemetryConfig::bounded(
            directory.join(name),
            Duration::from_secs(3600),
            remote.clone().map_or(
                EmbeddedEvictionPolicy::Delete,
                EmbeddedEvictionPolicy::OffloadToS3,
            ),
        );
        if remote.is_none() {
            config.store.object_store_directory = Some(directory.join("archive"));
        }
        config.store.tenant_partitions = 2;
        config.object_tier.log_seal_interval = Duration::from_millis(200);
        config.with_memory_profile(profile, 256 << 20)
    };
    let open = |name: &str, profile| {
        // The publisher keeps its exclusive directory lease while its
        // background thread exits. Wait only for that lease on restart.
        let deadline = Instant::now() + WAIT;
        let runtime = loop {
            match EmbeddedTelemetryRuntime::open(settings(name, profile)) {
                Ok(runtime) => break Arc::new(runtime),
                Err(error)
                    if name == "source"
                        && error
                            .to_string()
                            .contains("already in use or cannot be locked")
                        && Instant::now() < deadline =>
                {
                    std::thread::sleep(Duration::from_millis(10));
                }
                Err(error) => panic!("open {name}: {error}"),
            }
        };
        runtime.mark_ready().expect("ready");
        runtime
    };
    let clock = now();
    let mut ordinary = EdenLog::new(LEVEL, "ordinary", &LogContext::<()>::default(), AUDIENCE)
        .with_location("example.rs", 87);
    // Exercise routing by trace independently of the resource and event time.
    let router = shard_telemetry::TelemetryRouter::new(std::num::NonZeroU16::new(2).expect("two"));
    let reference =
        TraceId::from_bytes(0xabcdeffe0123456789abcdefabcd1234u128.to_be_bytes()).expect("id");
    let other = (1..=255)
        .map(|b| TraceId::from_bytes([b; 16]).expect("valid id"))
        .find(|id| router.log("demo", Some(*id), &[]) != router.log("demo", Some(reference), &[]))
        .expect("other partition");
    ordinary.trace_id = Some(other.to_string().into());
    let (first, expected, mixed_ack) = {
        let writer = open("source", EmbeddedMemoryProfile::Writer);
        let (ack, expected) = submit(&writer, clock, &ordinary);
        assert_eq!(ack.partitions.len(), 2);
        if remote.is_some() {
            let deadline = Instant::now() + WAIT;
            while writer
                .publication_stats()
                .expect("S3 publisher")
                .published_groups
                < 2
            {
                assert!(Instant::now() < deadline, "quiet shards failed to publish");
                std::thread::sleep(Duration::from_millis(20));
            }
            let cold = open("quiet", EmbeddedMemoryProfile::Reader);
            assert!(cold.is_read_only());
            verify(
                &cold.query_eden_batch("demo", 101, 5).expect("quiet read"),
                clock,
                &ordinary,
                &expected,
            );
            cold.drain().expect("close quiet reader");
        }
        let mixed_ack = mixed::submit(&writer, clock, other);
        writer.drain().expect("first drain");
        (ack, expected, mixed_ack)
    };
    {
        let writer = open("source", EmbeddedMemoryProfile::Writer);
        let (retry, replayed) = submit(&writer, clock, &ordinary);
        assert_eq!(retry, first);
        assert_eq!(replayed, expected);
        assert_eq!(mixed::submit(&writer, clock, other), mixed_ack);
        let (tx, rx) = mpsc::sync_channel(1);
        let mut options = config();
        options.wait_for_index = false;
        let logger = EdenLogger::start(Arc::clone(&writer), options, move |_, _, ack| {
            tx.send(ack).expect("send WAL acknowledgement");
        })
        .expect("restart logger");
        let work = logger.register(&V2).expect("new schema");
        let mut batch = logger
            .batch(
                102,
                Source {
                    resource_schema_url: "resource/v2",
                    ..Source::default()
                },
            )
            .expect("batch");
        assert_eq!(
            batch.push(
                &work,
                Context {
                    timestamp_unix_nanos: clock + 15,
                    ..Context::default()
                },
                &[Value::Text("δ")]
            ),
            Ok(Outcome::Staged)
        );
        batch.submit().expect("partial batch");
        logger.shutdown().expect("drain queued work");
        let ack = rx.recv_timeout(WAIT).expect("WAL result");
        assert!(matches!(ack, EdenLogAck::Wal(_)), "{ack:?}");

        // Every record in this partition has a different declaration.
        // One searchable message must use the reserved raw layout.
        let (tx, rx) = mpsc::sync_channel(1);
        let logger = EdenLogger::start(Arc::clone(&writer), config(), move |_, _, ack| {
            tx.send(ack).expect("all distinct");
        })
        .expect("distinct logger");
        let job = logger.register(&V2).expect("job");
        let size = logger.register(&SIZE).expect("size");
        let mut batch = logger.batch(103, Source::default()).expect("lease");
        let context = Context {
            timestamp_unix_nanos: clock + 16,
            ..Context::default()
        };
        assert_eq!(
            batch.push(&job, context, &[Value::Text("🦀")]),
            Ok(Outcome::Staged)
        );
        assert_eq!(
            batch.push(&size, context, &[Value::U64(u64::MAX)]),
            Ok(Outcome::Staged)
        );
        batch.submit().expect("distinct batch");
        logger.shutdown().expect("settle distinct");
        let ack = rx.recv_timeout(WAIT).expect("settled");
        assert!(
            matches!(ack, EdenLogAck::Indexed(ref a) if a.partitions.len() == 1),
            "{ack:?}"
        );
        writer.drain().expect("publish new schema");
    }
    let reader = open("independent", EmbeddedMemoryProfile::Reader);
    assert!(reader.is_read_only());
    mixed::verify(&reader, clock, other);
    assert!(reader.query_eden_batch("demo", 101, 4).is_err());
    assert!(
        reader
            .query_eden_batch("other", 101, 5)
            .expect("tenant")
            .is_empty()
    );
    let rows = reader
        .query_eden_batch("demo", 101, 5)
        .expect("old declaration");
    verify(&rows, clock, &ordinary, &expected);
    assert_eq!(rows[4].log.trace_id, Some(other));
    let changed = reader
        .query_eden_batch("demo", 102, 1)
        .expect("new declaration");
    assert_eq!(changed.len(), 1);
    assert_eq!(changed[0].log.message.as_ref(), "job#δ done");
    assert_eq!(changed[0].arguments, [EdenLogValue::Text("δ".into())]);
    assert_eq!(changed[0].log.resource.schema_url.as_ref(), "resource/v2");
    let pair = reader.query_eden_batch("demo", 103, 2).expect("distinct");
    assert_eq!(pair.len(), 2);
    for (row, source) in pair.iter().zip([&V2, &SIZE]) {
        let template = row.template.as_ref().expect("typed declaration");
        assert_eq!(template.id.as_ref(), source.id);
        assert_eq!(
            template.parameters[0].name.as_ref(),
            source.parameters[0].name
        );
        assert_eq!(template.parameters[0].kind, source.parameters[0].kind);
        assert_eq!(template.parameters[0].render, source.parameters[0].render);
    }
    assert_eq!(pair[0].arguments, [EdenLogValue::Text("🦀".into())]);
    assert_eq!(pair[0].log.message.as_ref(), "job#🦀 done");
    assert_eq!(pair[1].arguments, [EdenLogValue::U64(u64::MAX)]);
    assert_eq!(pair[1].log.message.as_ref(), "size=ffffffffffffffffB");
    let hits = reader
        .query_native(&NativeQuery {
            tenant: "demo".into(),
            labels: [("app".to_owned(), "worker".to_owned())].into(),
            terms: vec!["status".into()],
            start_timestamp_unix_nanos: None,
            end_timestamp_unix_nanos: None,
            limit: 10,
            direction: NativeQueryDirection::OldestFirst,
        })
        .expect("ordinary text index");
    assert_eq!(hits.len(), 3);
    assert_eq!(hits[0].line, rows[2].log.message.as_ref());
    reader.drain().expect("reader close");
    drop(reader);

    // A fresh analytical reader must find this service through the
    // normalized resource field. None of the labels names the service.
    let config = settings("service", EmbeddedMemoryProfile::Reader);
    let store = DurableTelemetryStore::open_with_object_tier_config_and_local_limits(
        config.store,
        config.object_tier,
        config.local_limits,
    )
    .expect("service reader");
    assert!(store.is_read_only());
    for (service, expected) in [("worker", 1), ("absent", 0)] {
        let mut request = AnalyticsScanRequest::new("demo");
        request.columns = vec![AnalyticsColumn::Offset];
        request.cardinality_only = true;
        request.labels.push(MetadataField::new("app", "worker"));
        request.trace_join_service = Some(service.into());
        let mut count = 0;
        store
            .scan_analytics_cardinality(&request, &mut |matches| {
                count += matches;
                Ok(())
            })
            .expect("indexed service lookup");
        assert_eq!(count, expected, "trace join for {service}");
    }
    for row in &rows {
        let query = LogQuery::new(row.log.record_ref.topic_partition)
            .with_field("resource.service.name", "worker")
            .with_field("service.name", "worker")
            .with_field("otel.resource.id", row.log.resource.id().to_string());
        assert!(query.matches(&row.log));
    }
}
