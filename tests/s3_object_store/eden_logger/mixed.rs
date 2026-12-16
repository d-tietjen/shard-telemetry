//! Both source dictionaries occur in each partition, in descending time order.
use super::*;
use ::eden_logger::declared::Sink;
use shard_telemetry::{EdenLogGroup, EdenLogOrigin, EdenLogSeverity};

const BATCH: u128 = 104;
const SERVICES: [&str; 2] = ["api", "jobs"];
const SOURCES: [Source<'static>; 2] = [
    Source {
        resource: &[("service.name", Value::Text(SERVICES[0]))],
        resource_schema_url: "r/1",
        scope_name: "front",
        scope_version: "12",
        scope: &[("n", Value::I64(-1))],
        scope_schema_url: "s/1",
    },
    Source {
        resource: &[("service.name", Value::Text(SERVICES[1]))],
        resource_schema_url: "r/2",
        scope_name: "queue",
        scope_version: "3",
        scope: &[("n", Value::U64(u64::MAX))],
        scope_schema_url: "s/2",
    },
];
const SEVERITIES: [(i32, &str); 4] = [(0, ""), (21, "Fatal"), (9, "notice"), (9, "INFO")];
const ATTRS: [(&str, Value<'static>); 2] =
    [("repeat", Value::I64(-2)), ("repeat", Value::Text("Ω"))];

pub(super) fn submit(
    db: &EmbeddedTelemetryRuntime,
    clock: u64,
    other: TraceId,
) -> NativeTelemetryAppendAck {
    let options = config();
    let (sink, _reader) = Sink::new(options.limits).expect("pool");
    let job = sink.register(&V2).expect("template");
    let mut batch = sink.batch(Source::default()).expect("one lease");
    let other = other.to_string();
    let mut origins = Vec::with_capacity(4);
    for (i, (number, text)) in SEVERITIES.into_iter().enumerate() {
        let context = Context {
            timestamp_unix_nanos: clock + 24 - i as u64,
            observed_timestamp_unix_nanos: clock + 30 + i as u64,
            trace_id: Some(if i < 2 { TRACE } else { &other }),
            span_id: Some(SPAN),
            flags: 1 << i,
            attributes: &ATTRS,
            ..Context::default()
        };
        let staged = if i == 0 || i == 3 {
            batch.push_raw(LEVEL, AUDIENCE, context, "plain")
        } else {
            batch.push(&job, context, &[Value::Text("α")])
        };
        assert_eq!(staged, Ok(Outcome::Staged));
        origins.push(EdenLogOrigin {
            source: (i % 2) as u32,
            severity: (i != 3).then_some(EdenLogSeverity { number, text }),
        });
    }
    assert_eq!(
        sink.batch(Source::default()).expect_err("held"),
        Error::Full
    );
    assert!(batch.records().all(|record| record.level == LEVEL));
    let group = EdenLogGroup::new(&batch, &SOURCES, &origins).expect("valid group");
    let ack = db.append_eden_group(&options, BATCH, group);
    let EdenLogAck::Indexed(confirmed) = ack else {
        panic!("unexpected {ack:?}")
    };
    assert_eq!(confirmed.partitions.len(), 2);
    assert!(
        confirmed
            .partitions
            .iter()
            .all(|p| p.last_offset == p.first_offset + 1)
    );

    // Even a change confined to a later partition must conflict before
    // acknowledging any of this attempt. The first receipt covers both.
    origins[3].severity = Some(EdenLogSeverity {
        number: 9,
        text: "changed",
    });
    let changed = EdenLogGroup::new(&batch, &SOURCES, &origins).expect("changed");
    assert!(matches!(
        db.append_eden_group(&options, BATCH, changed),
        EdenLogAck::Rejected(_)
    ));
    drop(batch);
    drop(sink.batch(Source::default()).expect("lease returned"));
    confirmed
}

pub(super) fn verify(db: &EmbeddedTelemetryRuntime, clock: u64, other: TraceId) {
    let rows = db
        .query_eden_batch("demo", BATCH, 4)
        .expect("mixed archive");
    assert_eq!(rows.len(), 4);
    let other = other.to_string();
    for (i, row) in rows.iter().enumerate() {
        let source = SOURCES[i % 2];
        let log = &row.log;
        assert_eq!(row.ordinal, i as u32);
        assert_eq!(
            (log.severity_number, log.severity_text.as_ref()),
            SEVERITIES[i]
        );
        assert_eq!(log.timestamp_unix_nanos, clock + 24 - i as u64);
        assert_eq!(log.observed_timestamp_unix_nanos, clock + 30 + i as u64);
        assert_eq!(log.flags, 1 << i);
        assert_eq!(
            row.trace_id(),
            Some(if i < 2 { TRACE } else { other.as_str() })
        );
        assert_eq!(row.span_id(), Some(SPAN));
        assert!(row.attributes().eq(ATTRS));
        assert!(row.resource().eq(source.resource.iter().copied()));
        assert!(row.scope().eq(source.scope.iter().copied()));
        assert_eq!(log.resource.schema_url.as_ref(), source.resource_schema_url);
        assert_eq!(log.scope.schema_url.as_ref(), source.scope_schema_url);
        assert_eq!(log.scope.name.as_ref(), source.scope_name);
        assert_eq!(log.scope.version.as_ref(), source.scope_version);
        let filter = LogQuery::new(log.record_ref.topic_partition)
            .with_field("service.name", SERVICES[i % 2])
            .with_field("resource.service.name", SERVICES[i % 2])
            .with_field("otel.resource.id", log.resource.id().to_string())
            .with_field("otel.scope.id", log.scope.id().to_string());
        assert!(filter.matches(log));
        if i == 0 || i == 3 {
            assert_eq!(log.message.as_ref(), "plain");
            assert!(row.template.is_none());
        } else {
            assert_eq!(log.message.as_ref(), "job#α done");
            assert_eq!(row.arguments, [EdenLogValue::Text("α".into())]);
        }
    }
}
