//! Isolate protobuf parsing, conversion to typed events, routing and trace encoding.
//! The prepared path starts with owned events. The full path also builds them from OTLP.
//! Input bytes and digests cover the OTLP spans, excluding the shared request wrapper.

use std::collections::BTreeMap;
use std::num::NonZeroU16;

use opentelemetry_proto::tonic::{
    collector::trace::v1::ExportTraceServiceRequest,
    common::v1::{AnyValue, InstrumentationScope, KeyValue, any_value::Value},
    resource::v1::Resource,
    trace::v1::{ResourceSpans, ScopeSpans, Span, Status, span},
};
use prost::Message;
use shard_stream_core::{LogicalOffset, LogicalPartitionId, ShardId, TopicPartition};
use shard_telemetry::{
    DurableSpan, OtlpSpanEvent, OtlpTelemetryDecoder, TRACES_TOPIC_ID, TelemetryEnvelope,
    TelemetryRouter, TelemetrySignal, TraceId, decode_trace_block, encode_trace_block,
    prepare_trace_envelope,
};

use super::{BResult, Prepared, Proof, Window, Work};

pub(super) const STAGES: &[&str] = &[
    "span-protobuf",
    "span-prepared-encode",
    "span-build",
    "span-route",
    "span-encode",
    "span-build-encode",
    "span-protobuf-skewed",
    "span-prepared-encode-skewed",
    "span-build-skewed",
    "span-route-skewed",
    "span-encode-skewed",
    "span-build-encode-skewed",
];

const TENANT: &str = "production-example";
const PARTITIONS: NonZeroU16 = NonZeroU16::new(8).expect("eight partitions");

fn partition(index: usize, skewed: bool) -> TopicPartition {
    let group = index / 8;
    let id = match (skewed, group % 8) {
        (false, id) => id,
        (true, 7) => 1 + group / 8 % 7,
        (true, _) => 0,
    };
    TopicPartition::new(TRACES_TOPIC_ID, LogicalPartitionId::new(id as u32))
}

// Choose IDs during setup using the public router. Each trace has eight spans.
// Descending trace IDs, late arrivals and equal starts exercise all three sort keys.
fn trace_id(index: usize, skewed: bool, router: TelemetryRouter) -> BResult<TraceId> {
    let target = partition(index, skewed);
    let prefix = u128::from(u64::MAX - (index / 8) as u64) << 64;
    for nonce in 0..=u16::MAX {
        let trace = TraceId::from_bytes((prefix | u128::from(nonce)).to_be_bytes())?;
        if router.trace(TENANT, trace) == target {
            return Ok(trace);
        }
    }
    Err("could not place fixture trace".into())
}

// Keep the signal benchmark's checkout routes, HTTP statuses and duration series.
fn fixture(index: usize, trace: TraceId) -> Span {
    let n = index as u64;
    let millis = n / 8 * 8 + [0, 3, 1, 1, 4, 2, 3, 2][index % 8];
    let start = 1_785_700_000_000_000_000 + millis * 1_000_000;
    let status = [200, 200, 200, 400, 404, 500, 502, 503][index % 8];
    let route = ["/checkout", "/cart", "/products", "/payment"][index % 4];
    Span {
        trace_id: trace.as_bytes().to_vec(),
        span_id: (u64::MAX - n).to_be_bytes().to_vec(),
        parent_span_id: if n.is_multiple_of(8) {
            vec![]
        } else {
            (u64::MAX - n / 8 * 8).to_be_bytes().to_vec()
        },
        trace_state: "vendor=production".into(),
        flags: 1,
        name: format!("{} {route}", ["POST", "GET", "GET", "POST"][index % 4]),
        kind: 2,
        start_time_unix_nano: start,
        end_time_unix_nano: start + (4 + n % 91) * 1_000_000,
        attributes: vec![
            attribute("http.route", Value::StringValue(route.into())),
            attribute("http.response.status_code", Value::IntValue(status)),
            attribute("request.id", Value::StringValue(format!("{n:016x}"))),
        ],
        dropped_attributes_count: u32::from(status == 404),
        events: vec![span::Event {
            time_unix_nano: start + 1,
            name: "dispatch".into(),
            attributes: vec![attribute("retry", Value::BoolValue(status >= 500))],
            dropped_attributes_count: 0,
        }],
        dropped_events_count: u32::from(status == 502),
        links: vec![span::Link {
            trace_id: (u128::from(n) + 1).to_be_bytes().to_vec(),
            span_id: (n + 1).to_be_bytes().to_vec(),
            flags: 1,
            ..Default::default()
        }],
        dropped_links_count: u32::from(status == 503),
        status: (status != 400).then(|| Status {
            code: if status >= 500 { 2 } else { 1 },
            message: if status >= 500 {
                "upstream failure"
            } else {
                ""
            }
            .into(),
        }),
    }
}

fn attribute(key: &str, value: Value) -> KeyValue {
    KeyValue {
        key: key.into(),
        value: Some(AnyValue { value: Some(value) }),
        key_strindex: 0,
    }
}

fn request(spans: Vec<Span>) -> Vec<u8> {
    ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: Some(Resource {
                attributes: vec![attribute(
                    "service.name",
                    Value::StringValue("checkout-api".into()),
                )],
                ..Default::default()
            }),
            schema_url: "https://opentelemetry.io/schemas/1.37.0".into(),
            scope_spans: vec![ScopeSpans {
                scope: Some(InstrumentationScope {
                    name: "checkout/http".into(),
                    version: "2026.8.3".into(),
                    ..Default::default()
                }),
                spans,
                ..Default::default()
            }],
        }],
    }
    .encode_to_vec()
}

enum Stage {
    Protobuf,
    PreparedEncode,
    Build,
    Route,
    Encode,
    BuildEncode,
}

enum Output {
    Parsed(ExportTraceServiceRequest),
    Built(Vec<OtlpSpanEvent>),
    Routed(BTreeMap<TopicPartition, Vec<OtlpSpanEvent>>),
    Encoded(Vec<Vec<u8>>),
}

struct Spans {
    stage: Stage,
    router: TelemetryRouter,
    rows: Vec<Span>,
    payload: Vec<u8>,
    events: Vec<OtlpSpanEvent>,
    blocks: BTreeMap<TopicPartition, Vec<DurableSpan>>,
    output: Option<Output>,
}

pub(super) fn prepare(stage: &str, window: Window) -> BResult<Prepared> {
    let skewed = stage.ends_with("-skewed");
    let stage = match stage.strip_suffix("-skewed").unwrap_or(stage) {
        "span-protobuf" => Stage::Protobuf,
        "span-prepared-encode" => Stage::PreparedEncode,
        "span-build" => Stage::Build,
        "span-route" => Stage::Route,
        "span-encode" => Stage::Encode,
        "span-build-encode" => Stage::BuildEncode,
        _ => return Err("unknown span stage".into()),
    };
    let router = TelemetryRouter::new(PARTITIONS);
    let mut trace = trace_id(window.first, skewed, router)?;
    let (rows, bytes) = window.collect(|index| {
        if index != window.first && index.is_multiple_of(8) {
            trace = trace_id(index, skewed, router)?;
        }
        Ok(fixture(index, trace))
    })?;
    let payload = request(rows.clone());
    // Compare batched construction with independent single-span requests. The
    // isolated stages start from a real batch with shared resource and scope.
    let mut events = if matches!(stage, Stage::Protobuf) {
        Vec::new()
    } else if matches!(stage, Stage::Build | Stage::BuildEncode) {
        let mut events = Vec::with_capacity(rows.len());
        for row in &rows {
            let mut one =
                OtlpTelemetryDecoder.decode_traces(TENANT, &request(vec![row.clone()]))?;
            if one.len() != 1 {
                return Err("expected one reference span".into());
            }
            events.append(&mut one);
        }
        events
    } else {
        OtlpTelemetryDecoder.decode_traces(TENANT, &payload)?
    };
    // The protobuf-only case checks the entire re-encoded request instead.
    if !matches!(stage, Stage::Protobuf) && events.len() != rows.len() {
        return Err("span input count changed".into());
    }
    let mut blocks = BTreeMap::<_, Vec<DurableSpan>>::new();
    if !matches!(stage, Stage::Build | Stage::Protobuf) {
        let next = if matches!(stage, Stage::PreparedEncode) {
            // Prepare independent input so the reference blocks do not
            // keep the timed worker's event allocations alive.
            OtlpTelemetryDecoder.decode_traces(TENANT, &payload)?
        } else if matches!(stage, Stage::Route) {
            events.clone()
        } else {
            Vec::new()
        };
        for (i, event) in events.into_iter().enumerate() {
            let key = partition(window.first + i, skewed);
            let block = blocks.entry(key).or_default();
            block.push(event.into_durable(
                ShardId::new(0),
                key,
                LogicalOffset::new(block.len() as u64),
            ));
        }
        events = next;
    }
    let payload = if matches!(stage, Stage::Encode) {
        vec![]
    } else {
        payload
    };
    Prepared::new(
        rows.len(),
        bytes,
        Spans {
            stage,
            router,
            rows,
            payload,
            events,
            blocks,
            output: None,
        },
    )
}

impl Work for Spans {
    fn run(&mut self) -> BResult<()> {
        self.output = Some(match self.stage {
            Stage::Protobuf => {
                Output::Parsed(ExportTraceServiceRequest::decode(self.payload.as_slice())?)
            }
            Stage::Build => {
                Output::Built(OtlpTelemetryDecoder.decode_traces(TENANT, &self.payload)?)
            }
            Stage::Route => Output::Routed(
                OtlpTelemetryDecoder
                    .partition_traces(&self.router, std::mem::take(&mut self.events)),
            ),
            Stage::Encode => {
                let mut frames = Vec::with_capacity(self.blocks.len());
                for block in self.blocks.values() {
                    frames.push(encode_trace_block(block)?);
                }
                Output::Encoded(frames)
            }
            Stage::BuildEncode | Stage::PreparedEncode => {
                let events = if matches!(self.stage, Stage::PreparedEncode) {
                    std::mem::take(&mut self.events)
                } else {
                    OtlpTelemetryDecoder.decode_traces(TENANT, &self.payload)?
                };
                let groups = OtlpTelemetryDecoder.partition_traces(&self.router, events);
                let mut frames = Vec::with_capacity(groups.len());
                for (key, group) in groups {
                    frames.push(prepare_trace_envelope(key, group)?.encode()?);
                }
                Output::Encoded(frames)
            }
        });
        Ok(())
    }

    fn check(&mut self, proof: &mut Proof) -> BResult<usize> {
        let mut bytes = 0;
        match self.output.take().ok_or("missing span output")? {
            Output::Parsed(request) => {
                if request.encode_to_vec() != self.payload {
                    return Err("protobuf round trip changed the request".into());
                }
            }
            Output::Built(events) => {
                if events != self.events {
                    return Err("batched spans differ from single-span requests".into());
                }
            }
            Output::Routed(groups) => {
                if groups.len() != self.blocks.len() {
                    return Err("wrong trace partition count".into());
                }
                for (key, group) in groups {
                    let expected = self.blocks.get(&key).ok_or("unexpected trace partition")?;
                    let actual = group.into_iter().enumerate().map(|(i, event)| {
                        event.into_durable(ShardId::new(0), key, LogicalOffset::new(i as u64))
                    });
                    if !actual.eq(expected.iter().cloned()) {
                        return Err("routed spans changed partition, fields or order".into());
                    }
                }
                self.events = OtlpTelemetryDecoder.decode_traces(TENANT, &self.payload)?;
            }
            Output::Encoded(frames) => {
                if frames.len() != self.blocks.len() {
                    return Err("wrong trace block count".into());
                }
                for (frame, (key, block)) in frames.iter().zip(&self.blocks) {
                    bytes += frame.len();
                    let decoded =
                        if matches!(self.stage, Stage::BuildEncode | Stage::PreparedEncode) {
                            let envelope = TelemetryEnvelope::decode(frame)?;
                            if envelope.signal != TelemetrySignal::Traces
                                || envelope.tenant.as_ref() != TENANT
                                || envelope.item_count as usize != block.len()
                                || envelope.routing_metadata.as_ref()
                                    != key.partition_id.get().to_le_bytes()
                            {
                                return Err("wrong trace envelope metadata".into());
                            }
                            decode_trace_block(&envelope.payload)?
                        } else {
                            decode_trace_block(frame)?
                        };
                    let mut expected = block.iter().collect::<Vec<_>>();
                    expected.sort_unstable_by_key(|span| {
                        (
                            span.trace_id,
                            span.start_time_unix_nanos,
                            span.record_ref.offset,
                        )
                    });
                    if !decoded.iter().eq(expected) {
                        return Err("trace fields, offsets or sort order changed".into());
                    }
                }
            }
        }
        if matches!(self.stage, Stage::PreparedEncode) {
            self.events = OtlpTelemetryDecoder.decode_traces(TENANT, &self.payload)?;
        }
        // The checked offsets are local to each frame. Hash only the original logical rows.
        for row in &self.rows {
            proof.row(row)?;
        }
        Ok(bytes)
    }
}
