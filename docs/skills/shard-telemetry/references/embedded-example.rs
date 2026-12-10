use std::collections::BTreeMap;
use std::error::Error;
use std::io;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use opentelemetry_proto::tonic::{
    collector::trace::v1::ExportTraceServiceRequest,
    common::v1::{AnyValue, KeyValue, any_value::Value},
    trace::v1::{ResourceSpans, ScopeSpans, Span},
};
use prost::Message;
use shard_stream_core::{LogicalOffset, LogicalPartitionId, ShardId, TopicPartition};
use shard_telemetry::{
    DurableMetricPoint, EmbeddedTelemetryConfig, EmbeddedTelemetryRuntime, EmbeddedTelemetryState, METRICS_TOPIC_ID, MetricIdentity,
    MetricKind, MetricQuery, MetricValue, NativeQuery, NativeQueryDirection, NumberValue, OtlpLogEvent, OtlpTelemetryDecoder,
    ResourceContext, ScopeContext, SpanId, TelemetryAttribute, TelemetryRecordRef, TelemetrySignal, TelemetryValue, TraceId, TraceQuery,
};

fn main() -> Result<(), Box<dyn Error>> {
    const TENANT: &str = "demo";
    const LINE: &str = "embedded request completed";
    const METRIC: &str = "demo.queue.depth";
    const SPAN: &str = "demo.request";
    const MIB: u64 = 1024 * 1024;

    let directory = std::env::args_os()
        .nth(1)
        .map(PathBuf::from)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "pass a new, empty data directory"))?;
    if directory.read_dir()?.next().transpose()?.is_some() {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "data directory must be empty").into());
    }

    let config =
        EmbeddedTelemetryConfig::bounded_local(directory, Duration::from_secs(15 * 60)).with_storage_budgets(256 * MIB, 1024 * MIB);
    let runtime = EmbeddedTelemetryRuntime::open(config)?;
    runtime.mark_ready()?;

    // Current Unix nanoseconds keep the records inside the retention window.
    let now = u64::try_from(SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos())?;
    let trace_id = TraceId::from_bytes([7; 16])?;
    let span_id = SpanId::from_bytes([8; 8])?;

    let log_ack = runtime.append_log_events(
        TENANT,
        vec![OtlpLogEvent {
            timestamp_unix_nanos: now,
            observed_timestamp_unix_nanos: now,
            message: Arc::from(LINE),
            body: Some(TelemetryValue::String(Arc::from(LINE))),
            trace_id: Some(trace_id),
            span_id: Some(span_id),
            ..OtlpLogEvent::default()
        }],
        true,
    )?;
    assert_eq!(log_ack.partitions.len(), 1);
    assert_eq!(log_ack.partitions[0].first_offset, log_ack.partitions[0].last_offset);

    let identity = Arc::new(MetricIdentity {
        tenant: Arc::from(TENANT),
        resource: Arc::new(ResourceContext::default()),
        scope: Arc::new(ScopeContext::default()),
        name: Arc::from(METRIC),
        unit: Arc::from("1"),
        kind: MetricKind::Gauge,
        point_attributes: Arc::new(vec![TelemetryAttribute::new("queue", TelemetryValue::String(Arc::from("default")))]),
    });
    let value = MetricValue::Gauge(NumberValue::Integer(42));
    let metric_ack = runtime.append_metric_point(
        DurableMetricPoint {
            // The runtime replaces this placeholder shard, partition and offset on append.
            stream_shard_id: ShardId::new(0),
            record_ref: TelemetryRecordRef::for_signal(
                TelemetrySignal::Metrics,
                TopicPartition::new(METRICS_TOPIC_ID, LogicalPartitionId::new(0)),
                LogicalOffset::new(0),
            ),
            identity: Arc::clone(&identity),
            description: Arc::from("Current queue depth"),
            metadata: Arc::new(Vec::new()),
            start_time_unix_nanos: 0,
            timestamp_unix_nanos: now,
            flags: 0,
            value: value.clone(),
            exemplars: Arc::new(Vec::new()),
        },
        true,
    )?;
    assert_eq!(metric_ack.partitions.len(), 1);
    assert_eq!(metric_ack.partitions[0].first_offset, metric_ack.partitions[0].last_offset);

    // The public decoder creates the validated span events accepted by the runtime.
    let request = ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            scope_spans: vec![ScopeSpans {
                spans: vec![Span {
                    trace_id: trace_id.as_bytes().to_vec(),
                    span_id: span_id.as_bytes().to_vec(),
                    name: SPAN.into(),
                    start_time_unix_nano: now,
                    end_time_unix_nano: now + 1_000,
                    attributes: vec![KeyValue {
                        key: "attempt".into(),
                        value: Some(AnyValue { value: Some(Value::IntValue(7)) }),
                        ..KeyValue::default()
                    }],
                    ..Span::default()
                }],
                ..ScopeSpans::default()
            }],
            ..ResourceSpans::default()
        }],
    };
    let spans = OtlpTelemetryDecoder.decode_traces(TENANT, &request.encode_to_vec())?;
    let trace_ack = runtime.append_trace_events(spans, true)?;
    assert_eq!(trace_ack.partitions.len(), 1);
    assert_eq!(trace_ack.partitions[0].first_offset, trace_ack.partitions[0].last_offset);

    let logs = runtime.query_native(&NativeQuery {
        tenant: TENANT.into(),
        labels: BTreeMap::new(),
        terms: vec!["embedded".into()],
        start_timestamp_unix_nanos: Some(now),
        end_timestamp_unix_nanos: Some(now + 1),
        limit: 2,
        direction: NativeQueryDirection::OldestFirst,
    })?;
    assert_eq!(logs.len(), 1);
    assert_eq!(logs[0].timestamp_unix_nanos, i64::try_from(now)?);
    assert_eq!(logs[0].line, LINE);

    let points = runtime.query_metrics(&MetricQuery {
        tenant: Arc::from(TENANT),
        name: Some(Arc::from(METRIC)),
        series: Some(identity.fingerprint()),
        start_time_unix_nanos: Some(now),
        end_time_unix_nanos: Some(now),
        limit: 2,
        ..MetricQuery::default()
    })?;
    assert_eq!(points.len(), 1);
    assert_eq!(points[0].identity, identity);
    assert_eq!(points[0].timestamp_unix_nanos, now);
    assert_eq!(points[0].value, value);
    assert_eq!(points[0].record_ref.topic_partition, metric_ack.partitions[0].topic_partition);
    assert_eq!(points[0].record_ref.offset.get(), metric_ack.partitions[0].last_offset);

    let traces = runtime.query_traces(&TraceQuery {
        tenant: Arc::from(TENANT),
        trace_id: Some(trace_id),
        start_time_unix_nanos: Some(now),
        end_time_unix_nanos: Some(now + 1),
        limit: 2,
        ..TraceQuery::default()
    })?;
    assert_eq!(traces.len(), 1);
    assert_eq!(traces[0].trace_id, trace_id);
    assert_eq!(traces[0].span_id, span_id);
    assert_eq!(traces[0].name.as_ref(), SPAN);
    assert_eq!(traces[0].start_time_unix_nanos, now);
    assert_eq!(traces[0].duration_nanos, 1_000);
    assert_eq!(traces[0].attributes.as_slice(), &[TelemetryAttribute::new("attempt", TelemetryValue::Integer(7))]);
    assert_eq!(traces[0].record_ref.topic_partition, trace_ack.partitions[0].topic_partition);
    assert_eq!(traces[0].record_ref.offset.get(), trace_ack.partitions[0].last_offset);

    runtime.drain()?;
    assert_eq!(runtime.state(), EmbeddedTelemetryState::Stopped);
    println!("verified one log, one integer gauge and one span");
    Ok(())
}
