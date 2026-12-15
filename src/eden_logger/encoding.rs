//! Direct structural input. Only ordinary text needs template inference.

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};
use std::fmt::{self, Write};
use std::ops::Range;

use ::eden_logger::declared::{Attribute, Render};
use shard_stream_core::{LogicalOffset, TopicPartition};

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

fn too_large() -> LokiApiError {
    LokiApiError::bad_request("Eden Logger batch exceeds conversion budget")
}

struct Budget(usize);

impl Budget {
    fn charge(&mut self, bytes: usize) -> Result<(), LokiApiError> {
        self.0 = self.0.checked_sub(bytes).ok_or_else(too_large)?;
        Ok(())
    }

    fn attribute(&mut self, (key, value): Attribute<'_>) -> Result<(), LokiApiError> {
        self.charge(size_of::<TelemetryAttribute>())?;
        self.charge(key.len())?;
        match value {
            Value::Bytes(bytes) => self.charge(bytes.len()),
            Value::Text(text) => self.charge(text.len()),
            _ => Ok(()),
        }
    }

    fn definition(&mut self, t: &Template) -> Result<(), LokiApiError> {
        self.charge(t.id.len())?;
        for literal in t.literals {
            self.charge(literal.len())?;
        }
        for p in t.parameters {
            self.charge(p.name.len())?;
            self.charge(p.unit.map_or(0, str::len))?;
            self.charge(p.missing.map_or(0, str::len))?;
            self.charge(model::SLOT_CELLS * size_of::<TelemetryValue>())?;
        }
        Ok(())
    }
}

// Charge first, including expansion from static literals, padding and escaping.
// Keep the boundaries while producing the one searchable UTF-8 projection.
struct Message<'a> {
    text: String,
    budget: &'a mut Budget,
}

impl Write for Message<'_> {
    fn write_str(&mut self, s: &str) -> fmt::Result {
        self.budget.charge(s.len()).map_err(|_| fmt::Error)?;
        self.text.push_str(s);
        Ok(())
    }
}

fn write_value(
    out: &mut Message<'_>,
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
    input: impl Iterator<Item = Attribute<'a>>,
    budget: &mut Budget,
) -> Result<Vec<TelemetryAttribute>, LokiApiError> {
    input
        .map(|(k, v)| {
            budget.attribute((k, v))?;
            Ok(TelemetryAttribute::new(k, model::cell(v, false)))
        })
        .collect()
}

const SERVICE_KEYS: [&str; 2] = ["resource.service.name", "service.name"];

fn label_name(key: &str) -> String {
    let mut name = String::with_capacity(LABEL_PREFIX.len() + key.len());
    name.push_str(LABEL_PREFIX);
    name.push_str(key);
    name
}

struct SourceFields<'a> {
    resource: ResourceContext,
    scope: ScopeContext,
    identity: u128,
    resource_id: String,
    scope_id: String,
    batch_id: String,
    services: Vec<Cow<'a, str>>,
    service_bytes: usize,
    labels: Vec<(&'a str, String)>,
}

impl<'a> SourceFields<'a> {
    fn new(batch: &'a Batch, id: u128, budget: &mut Budget) -> Result<Self, LokiApiError> {
        for part in [
            batch.resource_schema_url(),
            batch.scope_name(),
            batch.scope_version(),
            batch.scope_schema_url(),
        ] {
            budget.charge(part.len())?;
        }
        let resource = ResourceContext {
            attributes: Arc::new(attributes(batch.resource(), budget)?),
            schema_url: batch.resource_schema_url().into(),
            ..ResourceContext::default()
        };
        let scope = ScopeContext {
            name: batch.scope_name().into(),
            version: batch.scope_version().into(),
            attributes: Arc::new(attributes(batch.scope(), budget)?),
            schema_url: batch.scope_schema_url().into(),
            ..ScopeContext::default()
        };
        let resource_id = resource.id();
        // Project both OTLP service keys from the original typed resource.
        // All rows borrow the batch's strings. A non-text service uses the
        // same scalar spelling as OTLP and is rendered once, including duplicates.
        let mut services = Vec::new();
        let mut service_bytes = 0usize;
        for (_, value) in batch.resource().filter(|(key, _)| *key == "service.name") {
            budget.charge(size_of::<Cow<'_, str>>())?;
            let name = if let Value::Text(text) = value {
                Cow::Borrowed(text)
            } else {
                let mut display = Message {
                    text: String::new(),
                    budget,
                };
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
        // Most batches repeat their label layout. Keep one bounded set of
        // prefixed keys and verify the real key at every position. Changed
        // rows need no cache mutation and do not grow a dictionary.
        let mut labels = Vec::new();
        if let Some(first) = batch.records().next() {
            let entries = first.labels();
            budget.charge(entries.len().saturating_mul(size_of::<(&str, String)>()))?;
            labels
                .try_reserve_exact(entries.len())
                .map_err(|_| too_large())?;
            for (name, _) in entries {
                budget.charge(LABEL_PREFIX.len().saturating_add(name.len()))?;
                labels.push((name, label_name(name)));
            }
        }
        Ok(Self {
            identity: resource_id.get(),
            resource_id: resource_id.to_string(),
            scope_id: scope.id().to_string(),
            batch_id: format!("{id:032x}"),
            services,
            service_bytes,
            labels,
            resource,
            scope,
        })
    }
}

type Field<'a> = (Cow<'a, str>, Cow<'a, str>);

// Only used for successfully decoded, nonzero hexadecimal IDs. Keep the
// original field intact and normalize case only for the typed projection.
fn canonical_hex(id: &str) -> Cow<'_, str> {
    if id.bytes().any(|byte| byte.is_ascii_uppercase()) {
        Cow::Owned(id.to_ascii_lowercase())
    } else {
        Cow::Borrowed(id)
    }
}

// Emit the fixed prefix directly from the batch and record. This also keeps
// the source ordinal inline through encoding, avoiding a string per row.
const PREFIX_FIELDS: usize = 6;
const ORDINAL_WIDTH: usize = u64::MAX.ilog10() as usize + 1;

struct SourceOrdinal {
    digits: [u8; ORDINAL_WIDTH],
    len: u8,
}

impl SourceOrdinal {
    fn new(position: usize) -> Result<Self, LokiApiError> {
        let mut digits = [0; ORDINAL_WIDTH];
        let mut rest = digits.as_mut_slice();
        std::io::Write::write_fmt(&mut rest, format_args!("{position}"))
            .map_err(|_| too_large())?;
        let len = (ORDINAL_WIDTH - rest.len()) as u8;
        Ok(Self { digits, len })
    }

    fn as_str(&self) -> &str {
        std::str::from_utf8(&self.digits[..usize::from(self.len)]).expect("decimal ASCII")
    }
}

struct Row<'a> {
    timestamp: u64,
    observed: u64,
    flags: u32,
    level: LogLevel,
    audience: LogAudience,
    template: Option<&'static Template>,
    raw: Option<&'a str>,
    source: &'a SourceFields<'a>,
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
    fn new(
        record: &Record<'a>,
        source: &'a SourceFields<'a>,
        tenant: &'a str,
        position: usize,
        definitions: &mut HashMap<&'static str, model::Declaration>,
        budget: &mut Budget,
    ) -> Result<Self, LokiApiError> {
        budget.charge(size_of::<Self>())?;
        budget.charge(tenant.len())?;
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
        let mut fields = Vec::with_capacity(field_count);
        for (key, id) in [(TRACE, record.trace_id), (SPAN, record.span_id)] {
            if let Some(id) = id {
                budget.charge(id.len())?;
                fields.push((key.into(), id.into()));
            }
        }
        if let (Some(id), Some(_)) = (record.trace_id, trace_id) {
            fields.push(("otel.trace_id".into(), canonical_hex(id)));
        }
        if let (Some(id), Some(_)) = (record.span_id, span_id) {
            fields.push(("otel.span_id".into(), canonical_hex(id)));
        }
        for (index, (key, value)) in record.labels().enumerate() {
            budget.charge(LABEL_PREFIX.len())?;
            budget.charge(key.len())?;
            budget.charge(value.len())?;
            let name = match source.labels.get(index) {
                Some((known, name)) if *known == key => Cow::Borrowed(name.as_str()),
                _ => Cow::Owned(label_name(key)),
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
        if minimum > budget.0 {
            return Err(too_large());
        }
        let mut slots = Vec::with_capacity(arguments);
        let mut attrs = Vec::with_capacity(attributes);
        let mut message = Message {
            text: String::new(),
            budget,
        };
        let body = if let Some(t) = record.template() {
            let definition = match definitions.entry(t.id) {
                std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::hash_map::Entry::Vacant(entry) => {
                    message.budget.definition(t)?;
                    entry.insert(model::declaration(t))
                }
            };
            // Reserve the literal portion once. Include the available space
            // for short arguments so tiny fragments do not repeatedly grow
            // the buffer. Never size a later row from an earlier outlier.
            let room = message
                .budget
                .0
                .checked_sub(minimum)
                .ok_or_else(too_large)?;
            if definition.literal_bytes > room {
                return Err(too_large());
            }
            let capacity = definition
                .literal_bytes
                .saturating_add(arguments.saturating_mul(4));
            message
                .text
                .try_reserve_exact(capacity.min(room))
                .map_err(|_| too_large())?;
            message.write_str(t.literals[0]).map_err(|_| too_large())?;
            for (i, ((p, value), literal)) in record.arguments().zip(&t.literals[1..]).enumerate() {
                message.budget.attribute((p.name, value))?;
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
            TelemetryValue::String(raw.into())
        };
        for (key, value) in record.attributes() {
            message.budget.attribute((key, value))?;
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
            source,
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
        PREFIX_FIELDS + self.fields.len() + SERVICE_KEYS.len() * self.source.services.len()
    }

    fn structural_field(&self, index: usize) -> Option<(&str, &str)> {
        if index < PREFIX_FIELDS {
            return Some(match index {
                0 => (TENANT_FIELD, self.tenant),
                1 => (BATCH_FIELD, self.source.batch_id.as_str()),
                2 => (ORDINAL, self.position.as_str()),
                3 => (AUDIENCE, self.audience.as_str()),
                4 => ("otel.resource.id", self.source.resource_id.as_str()),
                _ => ("otel.scope.id", self.source.scope_id.as_str()),
            });
        }
        let index = index - PREFIX_FIELDS;
        if let Some((key, value)) = self.fields.get(index) {
            return Some((key.as_ref(), value.as_ref()));
        }
        let projection = index - self.fields.len();
        let name = self.source.services.get(projection / SERVICE_KEYS.len())?;
        Some((SERVICE_KEYS[projection % SERVICE_KEYS.len()], name.as_ref()))
    }

    fn structural_log_metadata(&self) -> Option<StructuralLogMetadataRef<'_>> {
        Some(StructuralLogMetadataRef {
            observed_timestamp_unix_nanos: self.observed,
            body: Some(&self.body),
            attributes: &self.attributes,
            resource: &self.source.resource,
            scope: &self.source.scope,
            severity_number: match self.level {
                LogLevel::Trace => 1,
                LogLevel::Debug => 5,
                LogLevel::Info => 9,
                LogLevel::Warn => 13,
                LogLevel::Error => 17,
            },
            severity_text: self.level.as_str(),
            dropped_attributes_count: 0,
            flags: self.flags,
            trace_id: self.trace_id,
            span_id: self.span_id,
            event_name: self.template.map_or("", |t| t.id),
        })
    }
}

pub(crate) fn prepare(
    router: TelemetryRouter,
    config: &EdenLoggerConfig,
    id: u128,
    batch: &Batch,
) -> Result<Vec<NativePartitionAppend>, LokiApiError> {
    let mut budget = Budget(config.max_batch_bytes);
    let source = SourceFields::new(batch, id, &mut budget)?;
    let identity = source.identity.to_le_bytes();
    let cohort = CompressionCohortId::new(source.identity as u64);
    let mut definitions = HashMap::new();
    let mut routed = BTreeMap::<TopicPartition, Vec<Row<'_>>>::new();
    for (position, record) in batch.records().enumerate() {
        let mut row = Row::new(
            &record,
            &source,
            &config.tenant,
            position,
            &mut definitions,
            &mut budget,
        )?;
        let partition = router.log(&config.tenant, row.trace_id, &identity);
        let rows = routed.entry(partition).or_default();
        row.ordinal = LogicalOffset::new(rows.len() as u64);
        rows.push(row);
    }
    let invalid = |e: crate::TelemetryError| LokiApiError::bad_request(e.to_string());
    routed
        .into_iter()
        .map(|(topic_partition, rows)| {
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
        batch: &'a Batch,
        maximum: usize,
    ) -> Result<Self, LokiApiError> {
        let mut budget = Budget(maximum);
        budget.charge(size_of::<Self>())?;
        let source = SourceFields::new(batch, id, &mut budget)?;
        let identity = source.identity.to_le_bytes();
        let count = batch.records().len();
        let width = size_of::<(TopicPartition, usize, Record<'_>)>();
        budget.charge(count.saturating_mul(width))?;
        let mut records = Vec::new();
        records.try_reserve_exact(count).map_err(|_| too_large())?;
        budget.charge((records.capacity() - count).saturating_mul(width))?;
        for (ordinal, record) in batch.records().enumerate() {
            let trace = record
                .trace_id
                .and_then(decode_hex_id)
                .and_then(|bytes| TraceId::from_bytes(bytes).ok());
            records.push((router.log(tenant, trace, &identity), ordinal, record));
        }
        records.sort_unstable_by_key(|(topic, ordinal, _)| (*topic, *ordinal));
        Ok(Self {
            source,
            tenant,
            records,
            retained: maximum - budget.0,
        })
    }

    pub(crate) fn cohort(&self) -> CompressionCohortId {
        CompressionCohortId::new(self.source.identity as u64)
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
        let mut budget = Budget(bytes);
        let mut count = range.len();
        let limit = bytes / size_of::<Row<'_>>();
        if limit == 0 || count == 0 {
            return Err(too_large());
        }
        while count > limit {
            count = count.div_ceil(2);
        }
        let mut definitions = HashMap::new();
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
