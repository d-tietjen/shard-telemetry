//! The numeric predicate must also find rows whose severity lives only in typed metadata.
use std::path::Path;
use std::sync::{Arc, mpsc};
use std::time::Duration;

use ::eden_logger::declared::{
    Context, Kind, Limits, Outcome, Parameter, Render, Source, Template, Value,
};
use ::eden_logger::{LogAudience, LogLevel};
use shard_telemetry::{
    AnalyticsColumn, AnalyticsScanOrder, AnalyticsScanRequest, CaseSensitivity,
    DurableTelemetryStore, EdenLogAck, EdenLogger, EdenLoggerConfig, EmbeddedEvictionPolicy,
    EmbeddedMemoryProfile, EmbeddedTelemetryConfig, EmbeddedTelemetryRuntime, LogPredicate,
    LokiStore, MetadataField, NumericComparison, OtlpLogEvent, S3ObjectStoreConfig,
};

const START: u64 = 1_758_585_600_000_000_000;
const KEY: &str = "otel.severity_number";

const fn template(level: LogLevel) -> Template {
    Template {
        id: level.as_str(),
        level,
        audience: LogAudience::Internal,
        literals: &["declared ", ""],
        parameters: &[Parameter {
            name: "word",
            kind: Kind::Text,
            unit: None,
            missing: None,
            render: Render::Display,
        }],
    }
}

// Three copies of each case, interleaved by event time across the two batches.
static CASES: [(Template, i32, &str); 4] = [
    (template(LogLevel::Info), 9, "error"),
    (template(LogLevel::Warn), 13, "failed"),
    (template(LogLevel::Error), 17, "charge"),
    (template(LogLevel::Error), 17, "different"),
];

type Hit = (i64, Arc<str>);

fn write(writer: &Arc<EmbeddedTelemetryRuntime>) -> Vec<Hit> {
    let limits = Limits {
        templates: 3,
        batches: 1,
        records: 8,
        values: 8,
        bytes: 4096,
    };
    let options = EdenLoggerConfig {
        tenant: "demo".into(),
        limits,
        max_buffer_bytes: EdenLoggerConfig::buffer_bytes(limits).expect("finite pool"),
        max_batch_bytes: 64 << 10,
        wait_for_index: true,
    };
    let (tx, rx) = mpsc::sync_channel(1);
    let logger = EdenLogger::start(Arc::clone(writer), options, move |_, _, ack| {
        tx.send(ack).expect("settlement");
    })
    .expect("logger");
    let mut batch = logger.batch(1, Source::default()).expect("batch");
    let mut direct = Vec::new();
    let mut expected = Vec::new();
    for (template, number, word) in &CASES {
        let time = START + expected.len() as u64;
        direct.push(OtlpLogEvent {
            timestamp_unix_nanos: time,
            message: format!("direct {word}").into(),
            fields: Arc::new(vec![MetadataField::new(KEY, number.to_string())]),
            severity_number: *number,
            severity_text: template.level.as_str().into(),
            ..Default::default()
        });
        let context = |timestamp_unix_nanos| Context {
            timestamp_unix_nanos,
            ..Context::default()
        };
        assert_eq!(
            batch.push_raw(
                template.level,
                template.audience,
                context(time + 1),
                &format!("raw {word}")
            ),
            Ok(Outcome::Staged)
        );
        let registered = logger.register(template).expect("template");
        assert_eq!(
            batch.push(&registered, context(time + 2), &[Value::Text(word)]),
            Ok(Outcome::Staged)
        );
        for (offset, source) in ["direct", "raw", "declared"].into_iter().enumerate() {
            expected.push((
                time as i64 + offset as i64,
                format!("{source} {word}").into(),
            ));
        }
    }
    writer
        .append_log_events("demo", direct, true)
        .expect("direct");
    batch.submit().expect("submit");
    logger.shutdown().expect("settle");
    let ack = rx.recv().expect("ack");
    assert!(matches!(ack, EdenLogAck::Indexed(_)), "{ack:?}");
    let hot = writer.query_eden_batch("demo", 1, 8).expect("hot rows");
    assert_eq!(hot.len(), 8);
    for (i, row) in hot.iter().enumerate() {
        assert_eq!(row.template.is_some(), i % 2 == 1);
        assert_eq!(row.log.severity_number, CASES[i / 2].1);
    }
    expected
}

fn verify(reader: &DurableTelemetryStore, rows: &[Hit]) {
    let terms = LogPredicate::or(
        ["error", "failed", "charge"]
            .map(|word| LogPredicate::message_token(word, CaseSensitivity::Insensitive))
            .to_vec(),
    );
    let severity = LogPredicate::field_numeric(KEY, NumericComparison::GreaterThanOrEqual, 13);
    let mut request = AnalyticsScanRequest::new("demo");
    request.start_timestamp_unix_nanos = Some(START);
    request.end_timestamp_unix_nanos = Some(START + 12);
    request.limit = Some(100);
    // Predicate evaluation must work even when no typed column is projected.
    request.columns = vec![AnalyticsColumn::Timestamp, AnalyticsColumn::Message];

    // The first triple matches only text, the last only severity. WARN is inclusive.
    for (predicate, matches) in [
        (severity.clone(), &rows[3..]),
        (terms.clone(), &rows[..9]),
        (
            LogPredicate::and(vec![severity.clone(), terms.clone()]),
            &rows[3..9],
        ),
        (LogPredicate::and(vec![terms, severity]), &rows[3..9]),
    ] {
        request.predicate = predicate;
        for order in [
            Some(AnalyticsScanOrder::TimestampDescending),
            None,
            Some(AnalyticsScanOrder::TimestampAscending),
        ] {
            request.order = order;
            let mut expected = matches.to_vec();
            if order == Some(AnalyticsScanOrder::TimestampDescending) {
                expected.reverse();
            }
            for _ in 0..2 {
                let mut actual = Vec::new();
                reader
                    .scan_analytics(&request, &mut |batch| {
                        for row in batch {
                            let message = row.message.clone().expect("message");
                            actual.push((row.timestamp_unix_nanos, message));
                        }
                        Ok(())
                    })
                    .expect("scan");
                if order.is_none() {
                    actual.sort_unstable();
                }
                assert_eq!(actual, expected, "{:?} {order:?}", request.predicate);
            }
        }
    }
}

fn run(directory: &Path, remote: Option<S3ObjectStoreConfig>) {
    let settings = |name: &str, profile| {
        let mut config = EmbeddedTelemetryConfig::bounded(
            directory.join(name),
            Duration::from_secs(3600),
            remote.clone().map_or(
                EmbeddedEvictionPolicy::Delete,
                EmbeddedEvictionPolicy::OffloadToS3,
            ),
        );
        config.store.retention = None;
        if remote.is_none() {
            config.store.object_store_directory = Some(directory.join("archive"));
        }
        config.with_memory_profile(profile, 256 << 20)
    };
    let config = settings("writer", EmbeddedMemoryProfile::Writer);
    let writer = Arc::new(EmbeddedTelemetryRuntime::open(config).expect("writer"));
    writer.mark_ready().expect("ready");
    let expected = write(&writer);
    writer.drain().expect("publish");
    drop(writer);

    // Each open starts with an empty directory, including an empty payload cache.
    for name in ["fresh", "restarted"] {
        let config = settings(name, EmbeddedMemoryProfile::Reader);
        let reader = DurableTelemetryStore::open_with_object_tier_config_and_local_limits(
            config.store,
            config.object_tier,
            config.local_limits,
        )
        .expect("archive reader");
        assert!(reader.is_read_only());
        verify(&reader, &expected);
        let stats = reader.object_store_stats().expect("archive");
        assert_eq!(stats.put_requests, 0);
        assert_eq!(stats.delete_requests, 0);
        assert_eq!(stats.compare_and_swaps, 0);
    }
}

#[test]
fn mixed_severity_after_local_restart() {
    let directory = super::contract::directory();
    run(&directory, None);
    std::fs::remove_dir_all(directory).expect("remove local fixture");
}

#[test]
#[ignore = "requires a disposable S3/MinIO prefix with listing for cleanup"]
fn mixed_severity_after_s3_restart() {
    let fixture = super::super::embedded::Fixture {
        directory: super::contract::directory(),
        s3: super::super::contract_config(),
    };
    run(&fixture.directory, Some(fixture.s3.clone()));
}
