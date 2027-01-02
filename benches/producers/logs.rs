//! Use identical checkout events for raw, declared and structural inputs.
//! The structural codec accepts explicit byte ranges in the rendered body.
//! Registration, formatting and compression can each be timed independently.

use std::{num::NonZeroU16, ops::Range, sync::Arc};

use eden_logger::declared::{
    Batch, Context, Kind, Limits, Outcome, Parameter, Receiver, Registered, Render, Sink, Source,
    Template, Value,
};
use eden_logger::{LogAudience, LogLevel};
use serde::Serialize;
use shard_stream_core::{LogicalOffset, TopicPartition};
use shard_telemetry::{
    DecodedStructuralRecord, MetadataField, StructuralLogMetadataRef, StructuralRecordView,
    TelemetryAttribute, TelemetryRouter, TelemetryValue, decode_structural_block,
    encode_structural_records,
};

use super::{BResult, Prepared, Proof, Window, Work};

pub(super) const STAGES: &[&str] = &[
    "log-register",
    "log-raw",
    "log-format-raw",
    "log-declared",
    "log-declared-handoff",
    "log-route",
    "log-columns",
    "log-columns-declared",
    "log-columns-by-route",
    "log-zstd",
    "log-encode",
    "log-encode-declared",
    "log-encode-by-route",
];

const fn param(name: &'static str, kind: Kind, render: Render) -> Parameter {
    Parameter {
        name,
        kind,
        render,
        unit: None,
        missing: None,
    }
}

static REQUEST: Template = Template {
    id: "checkout.request.v1",
    level: LogLevel::Info,
    audience: LogAudience::Internal,
    literals: &["completed POST ", " status=", " request_id=", ""],
    parameters: &[
        param("route", Kind::Text, Render::Display),
        param("status", Kind::U64, Render::Display),
        param("request", Kind::U64, Render::Hex(16)),
    ],
};

#[derive(Serialize)]
struct Event {
    ordinal: usize,
    time: u64,
    route: &'static str,
    status: u64,
    request: u64,
}

impl Event {
    fn new(i: usize) -> Self {
        Self {
            ordinal: i,
            time: 1_785_700_000_000_000_000 + 10_000 * i as u64,
            route: ["/checkout", "/cart", "/products", "/payment"][i & 3],
            status: [200, 200, 200, 400, 404, 500, 502, 503][i & 7],
            request: (i as u64).wrapping_mul(0x9e3779b97f4a7c15).rotate_right(17),
        }
    }

    fn render(&self) -> String {
        format!(
            "completed POST {} status={} request_id={:016x}",
            self.route, self.status, self.request
        )
    }

    fn arguments(&self) -> [Value<'_>; 3] {
        [
            Value::Text(self.route),
            Value::U64(self.status),
            Value::U64(self.request),
        ]
    }
}

pub(super) fn prepare(stage: &str, window: Window) -> BResult<Prepared> {
    let (events, bytes) = window.collect(|i| Ok(Event::new(i)))?;
    let rows = events.len();
    match stage {
        "log-route" => {
            let router = TelemetryRouter::new(NonZeroU16::new(16).ok_or("zero partitions")?);
            let expected = events
                .iter()
                .map(|e| router.log("checkout", None, e.route.as_bytes()))
                .collect();
            Prepared::new(
                rows,
                bytes,
                Routing {
                    router,
                    events,
                    expected,
                    partitions: Vec::with_capacity(rows),
                },
            )
        }
        "log-columns"
        | "log-columns-declared"
        | "log-columns-by-route"
        | "log-zstd"
        | "log-encode"
        | "log-encode-declared"
        | "log-encode-by-route" => {
            let layout = if stage.ends_with("-declared") {
                Layout::Shared
            } else if stage.ends_with("-by-route") {
                Layout::RouteLiteral
            } else {
                Layout::Inferred
            };
            let records = events
                .iter()
                .map(|e| Record::new(e, layout))
                .collect::<Vec<_>>();
            let block = encode_structural_records(&records)?;
            let mode = if stage == "log-zstd" {
                Mode::Compress
            } else if stage.starts_with("log-columns") {
                Mode::Columns
            } else {
                Mode::Both
            };
            Prepared::new(
                rows,
                bytes,
                Encoder {
                    mode,
                    events,
                    records,
                    block,
                    output: Vec::new(),
                    compressor: zstd::bulk::Compressor::new(1)?,
                },
            )
        }
        _ => {
            let (sink, reader) = Sink::new(Limits {
                templates: 1,
                batches: 1,
                records: rows,
                values: 3 * rows,
                bytes: 128 * rows,
            })?;
            let handle = sink.register(&REQUEST)?;
            let kind = match stage {
                "log-register" => KindOfWork::Register(Vec::with_capacity(rows)),
                "log-raw" => KindOfWork::Raw,
                "log-format-raw" => KindOfWork::Format,
                "log-declared" => KindOfWork::Declared,
                "log-declared-handoff" => KindOfWork::Submit,
                _ => return Err("unknown log stage".into()),
            };
            let rendered = events.iter().map(Event::render).collect();
            Prepared::new(
                rows,
                bytes,
                Logger {
                    events,
                    rendered,
                    sink,
                    reader,
                    handle,
                    kind,
                    batch: None,
                },
            )
        }
    }
}

struct Routing {
    router: TelemetryRouter,
    events: Vec<Event>,
    expected: Vec<TopicPartition>,
    partitions: Vec<TopicPartition>,
}

impl Work for Routing {
    fn run(&mut self) -> BResult<()> {
        self.partitions.extend(
            self.events
                .iter()
                .map(|e| self.router.log("checkout", None, e.route.as_bytes())),
        );
        Ok(())
    }

    fn check(&mut self, proof: &mut Proof) -> BResult<usize> {
        if self.partitions != self.expected {
            return Err("log partition sequence changed".into());
        }
        self.partitions.clear();
        for e in &self.events {
            proof.row(e)?;
        }
        Ok(0)
    }
}

enum KindOfWork {
    Register(Vec<Registered>),
    Raw,
    Format,
    Declared,
    Submit,
}

struct Logger {
    events: Vec<Event>,
    rendered: Vec<String>,
    sink: Sink,
    reader: Receiver,
    handle: Registered,
    kind: KindOfWork,
    batch: Option<Batch>,
}

impl Work for Logger {
    fn run(&mut self) -> BResult<()> {
        if let KindOfWork::Register(handles) = &mut self.kind {
            for _ in &self.events {
                handles.push(self.sink.register(&REQUEST)?);
            }
            return Ok(());
        }
        let mut batch = self.sink.batch(Source::default())?;
        for (i, event) in self.events.iter().enumerate() {
            let ctx = Context {
                timestamp_unix_nanos: event.time,
                ..Context::default()
            };
            let outcome = match self.kind {
                KindOfWork::Raw => {
                    batch.push_raw(REQUEST.level, REQUEST.audience, ctx, &self.rendered[i])?
                }
                KindOfWork::Format => {
                    batch.push_raw(REQUEST.level, REQUEST.audience, ctx, &event.render())?
                }
                _ => batch.push(&self.handle, ctx, &event.arguments())?,
            };
            if outcome != Outcome::Staged {
                return Err("logger filtered a row".into());
            }
        }
        if matches!(self.kind, KindOfWork::Submit) {
            batch.submit().map_err(|(err, _)| err)?;
        } else {
            self.batch = Some(batch);
        }
        Ok(())
    }

    fn check(&mut self, proof: &mut Proof) -> BResult<usize> {
        if let KindOfWork::Register(handles) = &mut self.kind {
            if handles.len() != self.events.len()
                || handles
                    .iter()
                    .any(|h| !std::ptr::eq(h.template(), &REQUEST))
            {
                return Err("template lookup mismatch".into());
            }
            handles.clear();
        } else {
            let batch = match self.kind {
                KindOfWork::Submit => self.reader.try_recv()?,
                _ => self.batch.take().ok_or("missing log batch")?,
            };
            if batch.records().len() != self.events.len() {
                return Err("incomplete log batch".into());
            }
            let raw = matches!(self.kind, KindOfWork::Raw | KindOfWork::Format);
            for (i, r) in batch.records().enumerate() {
                let e = &self.events[i];
                let body = &self.rendered[i];
                let shape = if raw {
                    r.template().is_none()
                        && r.raw() == Some(body.as_str())
                        && r.arguments().len() == 0
                } else {
                    r.template().is_some_and(|t| std::ptr::eq(t, &REQUEST))
                        && r.raw().is_none()
                        && r.arguments()
                            .eq(REQUEST.parameters.iter().zip(e.arguments()))
                };
                if !shape
                    || r.timestamp_unix_nanos != e.time
                    || r.level != REQUEST.level
                    || r.audience != REQUEST.audience
                    || r.to_string() != *body
                {
                    return Err("logger changed message or arguments".into());
                }
            }
        }
        for e in &self.events {
            proof.row(e)?;
        }
        Ok(0)
    }
}

#[derive(Clone, Copy)]
enum Layout {
    Inferred,
    Shared,
    RouteLiteral,
}

struct Record {
    data: DecodedStructuralRecord,
    slots: [Range<usize>; 3],
    layout: Layout,
}

impl Record {
    fn new(e: &Event, layout: Layout) -> Self {
        let message = e.render();
        let a = REQUEST.literals[0].len();
        let b = a + e.route.len() + REQUEST.literals[1].len();
        let c = b + 3 + REQUEST.literals[2].len();
        let slots = [a..a + e.route.len(), b..b + 3, c..message.len()];
        let data = DecodedStructuralRecord {
            offset: LogicalOffset::new(e.ordinal as u64),
            timestamp_unix_nanos: e.time,
            message: message.into(),
            fields: Arc::new(vec![MetadataField::new("attr.http.route", e.route)]),
            observed_timestamp_unix_nanos: e.time + 1,
            body: None,
            attributes: Arc::new(vec![TelemetryAttribute::new(
                "http.response.status_code",
                TelemetryValue::Integer(e.status as i64),
            )]),
            resource: Arc::default(),
            scope: Arc::default(),
            severity_number: 9,
            severity_text: Arc::from("INFO"),
            dropped_attributes_count: 0,
            flags: 0,
            trace_id: None,
            span_id: None,
            event_name: Arc::from("checkout.request"),
        };
        Self {
            data,
            slots,
            layout,
        }
    }
}

impl StructuralRecordView for Record {
    fn structural_offset(&self) -> LogicalOffset {
        self.data.offset
    }
    fn structural_timestamp_unix_nanos(&self) -> u64 {
        self.data.timestamp_unix_nanos
    }
    fn structural_message(&self) -> &str {
        &self.data.message
    }
    fn structural_slots(&self) -> Option<&[Range<usize>]> {
        match self.layout {
            Layout::Inferred => None,
            Layout::Shared => Some(&self.slots),
            Layout::RouteLiteral => Some(&self.slots[1..]),
        }
    }
    fn structural_field_count(&self) -> usize {
        self.data.fields.len()
    }
    fn structural_field(&self, i: usize) -> Option<(&str, &str)> {
        self.data.structural_field(i)
    }
    fn structural_log_metadata(&self) -> Option<StructuralLogMetadataRef<'_>> {
        self.data.structural_log_metadata()
    }
}

enum Mode {
    Columns,
    Compress,
    Both,
}
struct Encoder {
    mode: Mode,
    events: Vec<Event>,
    records: Vec<Record>,
    block: Vec<u8>,
    output: Vec<u8>,
    compressor: zstd::bulk::Compressor<'static>,
}

impl Work for Encoder {
    fn run(&mut self) -> BResult<()> {
        self.output = match self.mode {
            Mode::Columns => encode_structural_records(&self.records)?,
            Mode::Compress => self.compressor.compress(&self.block)?,
            Mode::Both => self
                .compressor
                .compress(&encode_structural_records(&self.records)?)?,
        };
        Ok(())
    }

    fn check(&mut self, proof: &mut Proof) -> BResult<usize> {
        let bytes = self.output.len();
        let output = std::mem::take(&mut self.output);
        let plain = match self.mode {
            Mode::Columns => output,
            _ => zstd::bulk::decompress(&output, self.block.len())?,
        };
        if plain != self.block
            || decode_structural_block(&plain)?
                .iter()
                .ne(self.records.iter().map(|r| &r.data))
        {
            return Err("structural block did not reproduce every log".into());
        }
        for e in &self.events {
            proof.row(e)?;
        }
        Ok(bytes)
    }
}
