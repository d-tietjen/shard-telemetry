//! Direct structural input. Only ordinary text needs template inference.

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};
use std::fmt::{self, Write};
use std::ops::Range;

use ::eden_logger::declared::{Attribute, Render};
use shard_stream_core::{LogicalOffset, TopicPartition};

mod bounded;
use bounded::Definitions;
pub(crate) use bounded::with_bounded_rows;
#[cfg(test)]
mod tests;

use super::*;
use crate::ingest_pack::prepare_single_cohort_ingest_pack;
use crate::signal_ingest::{LABEL_PREFIX, TENANT_FIELD, decode_hex_id};
use crate::{
    CompressionCohortId, NativePartitionAppend, ResourceContext, ScopeContext, SpanId,
    StructuralLogMetadataRef, StructuralRecordView, TelemetryAttribute, TelemetryEnvelope,
    TelemetryRouter, TelemetrySignal, TelemetryValue, TraceId,
};

const TOO_LARGE: &str = "Eden Logger batch exceeds conversion budget";

fn too_large() -> LokiApiError {
    LokiApiError::bad_request(TOO_LARGE)
}

struct Budget<'grant> {
    remaining: usize,
    heap: Option<bounded::Heap<'grant>>,
}

impl Budget<'_> {
    fn logical(remaining: usize) -> Self {
        Self {
            remaining,
            heap: None,
        }
    }

    fn charge(&mut self, bytes: usize) -> Result<(), LokiApiError> {
        self.remaining = self.remaining.checked_sub(bytes).ok_or_else(too_large)?;
        Ok(())
    }

    fn attribute(
        &mut self,
        (key, value): Attribute<'_>,
        declared: bool,
    ) -> Result<(), LokiApiError> {
        self.charge(size_of::<TelemetryAttribute>())?;
        self.charge(key.len())?;
        if !declared {
            self.arc(key.len())?;
        }
        match value {
            Value::Bytes(bytes) => {
                self.charge(bytes.len())?;
                self.arc(bytes.len())
            }
            Value::Text(text) => {
                self.charge(text.len())?;
                self.arc(text.len())
            }
            Value::U64(_) if !declared => {
                self.heap(crate::telemetry::estimated_arc_vec_storage::<TelemetryValue>(1))
            }
            _ => Ok(()),
        }
    }

    fn definition(&mut self, t: &Template) -> Result<(), LokiApiError> {
        self.charge(t.id.len())?;
        let cells = t
            .parameters
            .len()
            .checked_mul(model::SLOT_CELLS)
            .and_then(|slots| slots.checked_add(1))
            .ok_or_else(too_large)?;
        self.array::<Arc<str>>(t.parameters.len())?;
        self.heap(crate::telemetry::estimated_arc_vec_storage::<TelemetryValue>(cells))?;
        for literal in t.literals {
            self.charge(literal.len())?;
            self.arc(literal.len())?;
        }
        for p in t.parameters {
            self.charge(p.name.len())?;
            self.charge(p.unit.map_or(0, str::len))?;
            self.charge(p.missing.map_or(0, str::len))?;
            self.charge(model::SLOT_CELLS * size_of::<TelemetryValue>())?;
            self.arc(p.name.len())?;
            for optional in [p.unit, p.missing].into_iter().flatten() {
                self.arc(optional.len())?;
            }
        }
        Ok(())
    }
}

// Charge first, including expansion from static literals, padding and escaping.
// Keep the boundaries while producing the one searchable UTF-8 projection.
struct Message<'a, 'grant> {
    text: String,
    budget: &'a mut Budget<'grant>,
}

impl Write for Message<'_, '_> {
    fn write_str(&mut self, s: &str) -> fmt::Result {
        if self.budget.heap.is_some() && s.len() > self.text.capacity() - self.text.len() {
            return Err(fmt::Error);
        }
        self.budget.remaining = self
            .budget
            .remaining
            .checked_sub(s.len())
            .ok_or(fmt::Error)?;
        self.text.push_str(s);
        Ok(())
    }
}

fn write_value(
    out: &mut impl Write,
    render: Render,
    missing: Option<&str>,
    value: Value<'_>,
) -> fmt::Result {
    match (render, value) {
        (_, Value::Missing) => out.write_str(missing.ok_or(fmt::Error)?),
        (Render::Quoted, Value::Text(s)) => write!(out, "{s:?}"),
        (Render::Decimal(w), Value::I64(v)) => write!(out, "{v:0width$}", width = w as usize),
        (Render::Decimal(w), Value::U64(v)) => write!(out, "{v:0width$}", width = w as usize),
        (Render::Hex(w), Value::I64(v)) => write!(out, "{v:0width$x}", width = w as usize),
        (Render::Hex(w), Value::U64(v)) => write!(out, "{v:0width$x}", width = w as usize),
        (Render::Fixed(n), Value::F64Bits(v)) => {
            write!(out, "{:.*}", n as usize, f64::from_bits(v))
        }
        (Render::Display, Value::Text(s)) => out.write_str(s),
        (Render::Display, Value::Bool(v)) => write!(out, "{v}"),
        (Render::Display, Value::I64(v)) => write!(out, "{v}"),
        (Render::Display, Value::U64(v)) => write!(out, "{v}"),
        (Render::Display, Value::F64Bits(v)) => write!(out, "{}", f64::from_bits(v)),
        (Render::Display, Value::Bytes(bytes)) => {
            for byte in bytes {
                write!(out, "{byte:02x}")?;
            }
            Ok(())
        }
        _ => Err(fmt::Error),
    }
}

fn attributes<'a>(
    input: impl ExactSizeIterator<Item = Attribute<'a>>,
    budget: &mut Budget,
) -> Result<Vec<TelemetryAttribute>, LokiApiError> {
    if input.len() > budget.remaining / size_of::<TelemetryAttribute>() {
        return Err(too_large());
    }
    let mut result = budget.vector(input.len())?;
    for (key, value) in input {
        budget.attribute((key, value), false)?;
        result.push(TelemetryAttribute::new(key, model::cell(value, false)));
    }
    Ok(result)
}

const SERVICE_KEYS: [&str; 2] = ["resource.service.name", "service.name"];

fn hex_id(id: u128) -> String {
    let mut result = String::with_capacity(32);
    write!(&mut result, "{id:032x}").expect("writing to String");
    result
}

fn label_name(key: &str) -> String {
    let mut name = String::with_capacity(LABEL_PREFIX.len() + key.len());
    name.push_str(LABEL_PREFIX);
    name.push_str(key);
    name
}

struct OriginFields<'a> {
    resource: ResourceContext,
    scope: ScopeContext,
    identity: u128,
    resource_id: String,
    scope_id: String,
    services: Vec<Cow<'a, str>>,
    service_bytes: usize,
}

impl<'a> OriginFields<'a> {
    fn new<R: ExactSizeIterator<Item = Attribute<'a>>>(
        resource_attrs: impl Fn() -> R,
        scope_attrs: impl ExactSizeIterator<Item = Attribute<'a>>,
        [resource_url, name, version, scope_url]: [&str; 4],
        budget: &mut Budget,
    ) -> Result<Self, LokiApiError> {
        for part in [resource_url, name, version, scope_url] {
            budget.charge(part.len())?;
        }
        budget.arc(resource_url.len())?;
        budget.heap(crate::telemetry::arc_storage::<Vec<TelemetryAttribute>>())?;
        budget.heap(crate::telemetry::arc_storage::<
            Vec<crate::TelemetryEntityRef>,
        >())?;
        let resource = ResourceContext {
            attributes: Arc::new(attributes(resource_attrs(), budget)?),
            schema_url: resource_url.into(),
            dropped_attributes_count: 0,
            entity_refs: Arc::new(Vec::new()),
        };
        let scratch = budget.scratch(&resource.attributes)?;
        let resource_id = resource
            .try_id(scratch)
            .ok_or_else(|| budget.allocation_failed())?;
        for part in [name, version, scope_url] {
            budget.arc(part.len())?;
        }
        budget.heap(crate::telemetry::arc_storage::<Vec<TelemetryAttribute>>())?;
        let scope = ScopeContext {
            name: name.into(),
            version: version.into(),
            attributes: Arc::new(attributes(scope_attrs, budget)?),
            schema_url: scope_url.into(),
            dropped_attributes_count: 0,
        };
        let scratch = budget.scratch(&scope.attributes)?;
        let scope_id = scope
            .try_id(scratch)
            .ok_or_else(|| budget.allocation_failed())?;
        // Project both OTLP service keys from the original typed resource.
        // All rows borrow the batch's strings. A non-text service uses the
        // same scalar spelling as OTLP and is rendered once, including duplicates.
        let count = resource_attrs()
            .filter(|(key, _)| *key == "service.name")
            .count();
        if count > budget.remaining / size_of::<Cow<'_, str>>() {
            return Err(too_large());
        }
        let mut services = budget.vector(count)?;
        let mut service_bytes = 0usize;
        for (_, value) in resource_attrs().filter(|(key, _)| *key == "service.name") {
            budget.charge(size_of::<Cow<'_, str>>())?;
            let name = if let Value::Text(text) = value {
                Cow::Borrowed(text)
            } else {
                let mut display = Message {
                    text: String::new(),
                    budget,
                };
                display.reserve_values(0, 1, 0, [(Render::Display, Some("null"), value)])?;
                write_value(&mut display, Render::Display, Some("null"), value)
                    .map_err(|_| too_large())?;
                Cow::Owned(display.text)
            };
            for key in SERVICE_KEYS {
                service_bytes = service_bytes
                    .saturating_add(key.len())
                    .saturating_add(name.len());
            }
            services.push(name);
        }
        budget.heap(2 * 32)?;
        Ok(Self {
            identity: resource_id.get(),
            resource_id: hex_id(resource_id.get()),
            scope_id: hex_id(scope_id.get()),
            services,
            service_bytes,
            resource,
            scope,
        })
    }
}

enum Origins<'a> {
    One(OriginFields<'a>),
    Table(Vec<OriginFields<'a>>, &'a [EdenLogOrigin<'a>]),
}

struct SourceFields<'a> {
    origins: Origins<'a>,
    batch_id: String,
    labels: Vec<(&'a str, String)>,
}

impl<'a> SourceFields<'a> {
    fn new(
        input: impl Into<EdenLogGroup<'a>>,
        id: u128,
        budget: &mut Budget,
    ) -> Result<Self, LokiApiError> {
        let EdenLogGroup {
            batch,
            sources,
            origins,
        } = input.into();
        let origins = if origins.is_empty() {
            Origins::One(OriginFields::new(
                || batch.resource(),
                batch.scope(),
                [
                    batch.resource_schema_url(),
                    batch.scope_name(),
                    batch.scope_version(),
                    batch.scope_schema_url(),
                ],
                budget,
            )?)
        } else {
            // Charge both the borrowed descriptors and the materialized table
            // before reserving. An unreferenced source still costs space.
            budget.charge(size_of_val(origins))?;
            budget.charge(size_of_val(sources))?;
            // Both context IDs are 128-bit values rendered as 32 hex digits.
            let width = size_of::<OriginFields<'_>>() + 2 * 32;
            budget.charge(sources.len().saturating_mul(width))?;
            let mut table = budget.vector(sources.len())?;
            for src in sources {
                table.push(OriginFields::new(
                    || src.resource.iter().copied(),
                    src.scope.iter().copied(),
                    [
                        src.resource_schema_url,
                        src.scope_name,
                        src.scope_version,
                        src.scope_schema_url,
                    ],
                    budget,
                )?);
            }
            Origins::Table(table, origins)
        };
        // Most batches repeat their label layout. Keep one bounded set of
        // prefixed keys and verify the real key at every position. Changed
        // rows need no cache mutation and do not grow a dictionary.
        let mut labels = Vec::new();
        if let Some(first) = batch.records().next() {
            let entries = first.labels();
            budget.charge(entries.len().saturating_mul(size_of::<(&str, String)>()))?;
            labels = budget.vector(entries.len())?;
            for (name, _) in entries {
                budget.charge(LABEL_PREFIX.len().saturating_add(name.len()))?;
                budget.heap(LABEL_PREFIX.len().saturating_add(name.len()))?;
                labels.push((name, label_name(name)));
            }
        }
        budget.heap(32)?;
        Ok(Self {
            origins,
            batch_id: hex_id(id),
            labels,
        })
    }

    fn at(&self, position: usize) -> (&OriginFields<'a>, Option<EdenLogSeverity<'a>>) {
        match &self.origins {
            Origins::One(source) => (source, None),
            Origins::Table(sources, origins) => {
                // EdenLogGroup validated the immutable slices against the batch.
                let origin = origins[position];
                (&sources[origin.source as usize], origin.severity)
            }
        }
    }

    fn cohort(&self) -> CompressionCohortId {
        match &self.origins {
            Origins::One(source) => CompressionCohortId::new(source.identity as u64),
            // A mixed pack has no single service identity. The structural
            // dictionary still stores the exact resource and scope per row.
            Origins::Table(..) => CompressionCohortId::UNCLASSIFIED,
        }
    }
}

type Field<'a> = (Cow<'a, str>, Cow<'a, str>);

// Only used for successfully decoded, nonzero hexadecimal IDs. Keep the
// original field intact and normalize case only for the typed projection.
fn canonical_hex<'a>(id: &'a str, budget: &mut Budget) -> Result<Cow<'a, str>, LokiApiError> {
    if id.bytes().any(|byte| byte.is_ascii_uppercase()) {
        budget.heap(id.len())?;
        Ok(Cow::Owned(id.to_ascii_lowercase()))
    } else {
        Ok(Cow::Borrowed(id))
    }
}

// Emit the fixed prefix directly from the batch and record. This also keeps
// the source ordinal inline through encoding, avoiding a string per row.
const PREFIX_FIELDS: usize = 6;
// Batch ordinals are u32 on disk. Keep the lookup index beside its decimal
// representation so rows do not need a second copy of the origin metadata.
const ORDINAL_WIDTH: usize = u32::MAX.ilog10() as usize + 1;

struct SourceOrdinal {
    index: u32,
    digits: [u8; ORDINAL_WIDTH],
    len: u8,
}

impl SourceOrdinal {
    fn new(position: usize) -> Result<Self, LokiApiError> {
        let index = u32::try_from(position).map_err(|_| too_large())?;
        let mut digits = [0; ORDINAL_WIDTH];
        let mut rest = digits.as_mut_slice();
        std::io::Write::write_fmt(&mut rest, format_args!("{position}"))
            .map_err(|_| too_large())?;
        let len = (ORDINAL_WIDTH - rest.len()) as u8;
        Ok(Self { index, digits, len })
    }

    fn as_str(&self) -> &str {
        std::str::from_utf8(&self.digits[..usize::from(self.len)]).expect("decimal ASCII")
    }
}

pub(crate) struct Row<'a> {
    timestamp: u64,
    observed: u64,
    flags: u32,
    level: LogLevel,
    audience: LogAudience,
    template: Option<&'static Template>,
    raw: Option<&'a str>,
    batch: &'a SourceFields<'a>,
    ordinal: LogicalOffset,
    position: SourceOrdinal,
    tenant: &'a str,
    trace_id: Option<TraceId>,
    span_id: Option<SpanId>,
    fields: Vec<Field<'a>>,
    attributes: Vec<TelemetryAttribute>,
    body: TelemetryValue,
    message: String,
    slots: Vec<Range<usize>>,
}

impl<'a> Row<'a> {
    fn source(&self) -> &OriginFields<'a> {
        self.batch.at(self.position.index as usize).0
    }

    fn new(
        record: &Record<'a>,
        batch: &'a SourceFields<'a>,
        tenant: &'a str,
        position: usize,
        definitions: &mut Definitions,
        budget: &mut Budget,
    ) -> Result<Self, LokiApiError> {
        budget.charge(size_of::<Self>())?;
        budget.charge(tenant.len())?;
        let (source, original) = batch.at(position);
        if let Some(original) = original {
            budget.charge(original.text.len())?;
        }
        budget.charge(source.service_bytes)?;
        let trace_id = record
            .trace_id
            .and_then(decode_hex_id)
            .and_then(|bytes| TraceId::from_bytes(bytes).ok());
        let span_id = record
            .span_id
            .and_then(decode_hex_id)
            .and_then(|bytes| SpanId::from_bytes(bytes).ok());
        let field_count = usize::from(record.trace_id.is_some())
            + usize::from(record.span_id.is_some())
            + usize::from(trace_id.is_some())
            + usize::from(span_id.is_some())
            + record.labels().len();
        // Retain the conservative charge for all six normalized entries even
        // though they no longer occupy six owned pairs in the row.
        budget.charge(
            field_count
                .saturating_add(PREFIX_FIELDS)
                .saturating_mul(size_of::<Field<'_>>()),
        )?;
        let mut fields = budget.vector(field_count)?;
        for (key, id) in [(TRACE, record.trace_id), (SPAN, record.span_id)] {
            if let Some(id) = id {
                budget.charge(id.len())?;
                fields.push((key.into(), id.into()));
            }
        }
        if let (Some(id), Some(_)) = (record.trace_id, trace_id) {
            fields.push(("otel.trace_id".into(), canonical_hex(id, budget)?));
        }
        if let (Some(id), Some(_)) = (record.span_id, span_id) {
            fields.push(("otel.span_id".into(), canonical_hex(id, budget)?));
        }
        for (index, (key, value)) in record.labels().enumerate() {
            budget.charge(LABEL_PREFIX.len())?;
            budget.charge(key.len())?;
            budget.charge(value.len())?;
            let name = match batch.labels.get(index) {
                Some((known, name)) if *known == key => Cow::Borrowed(name.as_str()),
                _ => {
                    budget.heap(LABEL_PREFIX.len().saturating_add(key.len()))?;
                    Cow::Owned(label_name(key))
                }
            };
            fields.push((name, value.into()));
        }
        debug_assert_eq!(field_count, fields.len());

        // The declaration already fixes these two vector lengths. Check the
        // minimum cost before reserving. The per-value checks below also
        // charge variable data and the actual rendered argument lengths.
        let arguments = record.arguments().len();
        let attributes = arguments
            .checked_add(record.attributes().len())
            .ok_or_else(too_large)?;
        let minimum = attributes
            .saturating_mul(size_of::<TelemetryAttribute>())
            .saturating_add(arguments.saturating_mul(size_of::<Range<usize>>()));
        if minimum > budget.remaining {
            return Err(too_large());
        }
        let mut slots = budget.vector(arguments)?;
        let mut attrs = budget.vector(attributes)?;
        let mut message = Message {
            text: String::new(),
            budget,
        };
        let body = if let Some(t) = record.template() {
            let definition = definitions.get(t, message.budget)?;
            message.reserve_values(
                definition.literal_bytes,
                arguments,
                minimum,
                record.arguments().map(|(p, v)| (p.render, p.missing, v)),
            )?;
            message.write_str(t.literals[0]).map_err(|_| too_large())?;
            for (i, ((p, value), literal)) in record.arguments().zip(&t.literals[1..]).enumerate() {
                message.budget.attribute((p.name, value), true)?;
                message.budget.charge(size_of::<Range<usize>>())?;
                let start = message.text.len();
                write_value(&mut message, p.render, p.missing, value).map_err(|_| too_large())?;
                slots.push(start..message.text.len());
                message.write_str(literal).map_err(|_| too_large())?;
                attrs.push(TelemetryAttribute::new(
                    Arc::clone(&definition.names[i]),
                    model::cell(value, true),
                ));
            }
            definition.body.clone()
        } else {
            let raw = record.raw().expect("ordinary logger record");
            message.budget.charge(raw.len())?;
            message.budget.arc(raw.len())?;
            TelemetryValue::String(raw.into())
        };
        for (key, value) in record.attributes() {
            message.budget.attribute((key, value), false)?;
            attrs.push(TelemetryAttribute::new(key, model::cell(value, false)));
        }
        Ok(Self {
            timestamp: record.timestamp_unix_nanos,
            observed: record.observed_timestamp_unix_nanos,
            flags: record.flags,
            level: record.level,
            audience: record.audience,
            template: record.template(),
            raw: record.raw(),
            batch,
            ordinal: LogicalOffset::new(0),
            position: SourceOrdinal::new(position)?,
            tenant,
            trace_id,
            span_id,
            fields,
            attributes: attrs,
            body,
            message: message.text,
            slots,
        })
    }
}

impl StructuralRecordView for Row<'_> {
    fn structural_offset(&self) -> LogicalOffset {
        self.ordinal
    }

    fn structural_timestamp_unix_nanos(&self) -> u64 {
        self.timestamp
    }

    fn structural_message(&self) -> &str {
        self.raw.unwrap_or(&self.message)
    }

    fn structural_slots(&self) -> Option<&[Range<usize>]> {
        self.template.map(|_| self.slots.as_slice())
    }

    fn structural_field_count(&self) -> usize {
        PREFIX_FIELDS + self.fields.len() + SERVICE_KEYS.len() * self.source().services.len()
    }

    fn structural_field(&self, index: usize) -> Option<(&str, &str)> {
        if index < PREFIX_FIELDS {
            return Some(match index {
                0 => (TENANT_FIELD, self.tenant),
                1 => (BATCH_FIELD, &self.batch.batch_id),
                2 => (ORDINAL, self.position.as_str()),
                3 => (AUDIENCE, self.audience.as_str()),
                4 => ("otel.resource.id", self.source().resource_id.as_str()),
                _ => ("otel.scope.id", self.source().scope_id.as_str()),
            });
        }
        let index = index - PREFIX_FIELDS;
        if let Some((key, value)) = self.fields.get(index) {
            return Some((key.as_ref(), value.as_ref()));
        }
        let projection = index - self.fields.len();
        let name = self
            .source()
            .services
            .get(projection / SERVICE_KEYS.len())?;
        Some((SERVICE_KEYS[projection % SERVICE_KEYS.len()], name.as_ref()))
    }

    fn structural_log_metadata(&self) -> Option<StructuralLogMetadataRef<'_>> {
        let (source, original) = self.batch.at(self.position.index as usize);
        let severity = original.unwrap_or_else(|| EdenLogSeverity {
            number: match self.level {
                LogLevel::Trace => 1,
                LogLevel::Debug => 5,
                LogLevel::Info => 9,
                LogLevel::Warn => 13,
                LogLevel::Error => 17,
            },
            text: self.level.as_str(),
        });
        Some(StructuralLogMetadataRef {
            observed_timestamp_unix_nanos: self.observed,
            body: Some(&self.body),
            attributes: &self.attributes,
            resource: &source.resource,
            scope: &source.scope,
            severity_number: severity.number,
            severity_text: severity.text,
            dropped_attributes_count: 0,
            flags: self.flags,
            trace_id: self.trace_id,
            span_id: self.span_id,
            event_name: self.template.map_or("", |t| t.id),
        })
    }
}

pub(crate) fn prepare<'a>(
    router: TelemetryRouter,
    config: &EdenLoggerConfig,
    id: u128,
    input: impl Into<EdenLogGroup<'a>>,
) -> Result<Vec<NativePartitionAppend>, LokiApiError> {
    with_rows(router, config, id, input.into(), |cohort, routed| {
        let invalid = |e: crate::TelemetryError| LokiApiError::bad_request(e.to_string());
        routed
            .into_iter()
            .map(|(topic_partition, projection)| {
                let rows = projection.rows;
                let count = u32::try_from(rows.len()).map_err(|_| too_large())?;
                let pack = prepare_single_cohort_ingest_pack(&rows, cohort).map_err(invalid)?;
                let envelope = TelemetryEnvelope::new(
                    TelemetrySignal::Logs,
                    Arc::clone(&config.tenant),
                    count,
                    Arc::<[u8]>::from([]),
                    Arc::<[u8]>::from(pack.payload),
                )
                .map_err(invalid)?;
                Ok(NativePartitionAppend {
                    topic_partition,
                    envelope,
                    transient_context: Some(pack.transient_context.into()),
                })
            })
            .collect()
    })
}

#[derive(Default)]
pub(crate) struct Projection<'a> {
    pub(crate) rows: Vec<Row<'a>>,
    charge: usize,
}

impl Projection<'_> {
    pub(crate) fn retained(&self) -> usize {
        let spare = self.rows.capacity() - self.rows.len();
        self.charge
            .saturating_add(spare.saturating_mul(size_of::<Row<'_>>()))
    }
}

// The logger pool retains the input, declaration and source tables until
// every interested owner has finished borrowing its typed projection.
pub(crate) fn with_rows<T>(
    router: TelemetryRouter,
    config: &EdenLoggerConfig,
    id: u128,
    input: EdenLogGroup<'_>,
    consume: impl FnOnce(
        CompressionCohortId,
        BTreeMap<TopicPartition, Projection<'_>>,
    ) -> Result<T, LokiApiError>,
) -> Result<T, LokiApiError> {
    input.validate_projection(config)?;
    let batch = input.batch;
    let mut budget = Budget::logical(config.max_batch_bytes);
    let source = SourceFields::new(input, id, &mut budget)?;
    let cohort = source.cohort();
    let mut before = config.max_batch_bytes;
    let mut definitions = Definitions::Dynamic(HashMap::new());
    let mut routed = BTreeMap::<TopicPartition, Projection<'_>>::new();
    for (position, record) in batch.records().enumerate() {
        let mut row = Row::new(
            &record,
            &source,
            &config.tenant,
            position,
            &mut definitions,
            &mut budget,
        )?;
        let partition = router.log(
            &config.tenant,
            row.trace_id,
            &row.source().identity.to_le_bytes(),
        );
        let projection = routed.entry(partition).or_default();
        projection.charge += before - budget.remaining;
        before = budget.remaining;
        row.ordinal = LogicalOffset::new(projection.rows.len() as u64);
        projection.rows.push(row);
    }
    consume(cohort, routed)
}

/// A transfer keeps only borrowed records, route keys and original ordinals
/// across chunks. The same projection used by the embedded worker is paid for
/// one partition slice at a time. Splitting never changes a source ordinal.
pub(crate) struct RoutedLogs<'a> {
    source: SourceFields<'a>,
    tenant: &'a str,
    records: Vec<(TopicPartition, usize, Record<'a>)>,
    pub(crate) retained: usize,
}

impl<'a> RoutedLogs<'a> {
    pub(crate) fn new(
        router: TelemetryRouter,
        tenant: &'a str,
        id: u128,
        input: impl Into<EdenLogGroup<'a>>,
        maximum: usize,
    ) -> Result<Self, LokiApiError> {
        let input = input.into();
        let mut budget = Budget::logical(maximum);
        budget.charge(size_of::<Self>())?;
        let source = SourceFields::new(input, id, &mut budget)?;
        let count = input.record_count();
        let width = size_of::<(TopicPartition, usize, Record<'_>)>();
        budget.charge(count.saturating_mul(width))?;
        let mut records = Vec::new();
        records.try_reserve_exact(count).map_err(|_| too_large())?;
        budget.charge((records.capacity() - count).saturating_mul(width))?;
        for (ordinal, record) in input.batch.records().enumerate() {
            let trace = record
                .trace_id
                .and_then(decode_hex_id)
                .and_then(|bytes| TraceId::from_bytes(bytes).ok());
            // Routing and encoding both index the borrowed table by the
            // original ordinal, even after partition sorting and frame splits.
            let identity = source.at(ordinal).0.identity.to_le_bytes();
            records.push((router.log(tenant, trace, &identity), ordinal, record));
        }
        records.sort_unstable_by_key(|(topic, ordinal, _)| (*topic, *ordinal));
        Ok(Self {
            source,
            tenant,
            records,
            retained: maximum - budget.remaining,
        })
    }

    pub(crate) fn cohort(&self) -> CompressionCohortId {
        self.source.cohort()
    }

    pub(crate) fn slice(&self, start: usize) -> (TopicPartition, usize, usize) {
        let (topic, ordinal, _) = &self.records[start];
        let len = self.records[start..].partition_point(|(t, _, _)| t == topic);
        (*topic, *ordinal, len)
    }

    /// Convert a bounded prefix once. Keep the same bisection boundaries
    /// used for framing so a retry gets identical bytes and ordinals.
    pub(crate) fn rows(
        &self,
        range: Range<usize>,
        bytes: usize,
    ) -> Result<Vec<impl StructuralRecordView + '_>, LokiApiError> {
        let mut budget = Budget::logical(bytes);
        let mut count = range.len();
        let limit = bytes / size_of::<Row<'_>>();
        if limit == 0 || count == 0 {
            return Err(too_large());
        }
        while count > limit {
            count = count.div_ceil(2);
        }
        let mut definitions = Definitions::Dynamic(HashMap::new());
        let mut rows = Vec::new();
        rows.try_reserve_exact(count).map_err(|_| too_large())?;
        for (_, ordinal, record) in &self.records[range][..count] {
            let mut row = match Row::new(
                record,
                &self.source,
                self.tenant,
                *ordinal,
                &mut definitions,
                &mut budget,
            ) {
                Ok(row) => row,
                Err(error) if rows.is_empty() => return Err(error),
                Err(_) => break,
            };
            row.ordinal = LogicalOffset::new(rows.len() as u64);
            rows.push(row);
        }
        while count > rows.len() {
            count = count.div_ceil(2);
        }
        rows.truncate(count);
        Ok(rows)
    }
}
