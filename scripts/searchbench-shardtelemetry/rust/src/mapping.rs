//! Map only values the public integrations can actually carry.
use std::collections::{BTreeMap, HashSet};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::Arc;

use eden_logger::declared::{
    self, Attribute, Context, Outcome, Registered, Source, Template, Value,
};
use eden_logger::{EdenLog, LogAudience, LogContext, LogLevel};
use eden_logger_export::EdenLogOtlpMapper;
use fast_telemetry::otlp::pb;
use prost::Message;
use serde::Serialize;
use shard_telemetry::{
    CompressionCohortId, EdenLogBatch, MetadataField, OtlpLogEvent, ResourceContext, ScopeContext,
    SpanId, TelemetryAttribute, TelemetryValue, TraceId,
};

use crate::Result;
use crate::input::{Pairs, Row, id};

mod shapes;

#[derive(Serialize, Default)]
pub struct Mapping {
    pub changed_rows: u64,
    pub transformed_fields: BTreeMap<&'static str, u64>,
}

const AUDIENCE: LogAudience = LogAudience::Internal;

fn level(number: i32) -> Result<(LogLevel, i32)> {
    match number {
        1..=4 => Ok((LogLevel::Trace, 1)),
        5..=8 => Ok((LogLevel::Debug, 5)),
        0 | 9..=12 => Ok((LogLevel::Info, 9)),
        13..=16 => Ok((LogLevel::Warn, 13)),
        17..=24 => Ok((LogLevel::Error, 17)),
        _ => Err("unsupported severity number for Eden Logger".into()),
    }
}

impl Mapping {
    /// Inspect every row before sending any part of this source batch.
    pub fn inspect(&mut self, rows: &[Row], mapper: bool, allow_mapped: bool) -> Result<()> {
        for row in rows {
            let (level, number) = level(row.number)?;
            let mut changed = false;
            let mut mark = |name| {
                *self.transformed_fields.entry(name).or_default() += 1;
                changed = true;
            };
            if row.number != number {
                mark("severity_number");
            }
            if row.severity != level.as_str() {
                mark("severity_text");
            }
            if mapper {
                if row.flags != 0 {
                    mark("flags_cleared");
                }
                if row.trace.is_empty() && !row.span.is_empty() {
                    mark("span_id_to_attribute");
                }
                let mut keys = HashSet::with_capacity(row.attributes.len());
                if row.attributes.iter().any(|(key, _)| !keys.insert(key)) {
                    mark("duplicate_log_keys_collapsed");
                }
                if !row
                    .attributes
                    .iter()
                    .any(|(key, value)| key == "eden.audience" && value == AUDIENCE.as_str())
                {
                    mark("eden.audience_added_or_overwritten");
                }
                if row.timestamp > i64::MAX as u64 {
                    return Err("unsupported event timestamp for Eden Logger OTLP".into());
                }
            }
            self.changed_rows += u64::from(changed);
        }
        if self.changed_rows != 0 && !allow_mapped {
            return Err("unsupported lossless mapping, inspect transformed_fields or explicitly use --allow-mapped for an unscored run".into());
        }
        Ok(())
    }
}

fn attrs(pairs: &Pairs) -> impl ExactSizeIterator<Item = Attribute<'_>> {
    pairs
        .iter()
        .map(|(key, value)| (key.as_str(), Value::Text(value)))
}

pub fn with_source<T>(row: &Row, borrow: impl FnOnce(Source<'_>) -> Result<T>) -> Result<T> {
    let resource: Vec<_> = attrs(&row.resource).collect();
    let scope: Vec<_> = attrs(&row.scope).collect();
    borrow(Source {
        resource: &resource,
        resource_schema_url: &row.resource_url,
        scope_name: &row.scope_name,
        scope_version: &row.scope_version,
        scope: &scope,
        scope_schema_url: &row.scope_url,
    })
}

pub const TEMPLATE_COUNT: usize = shapes::COUNT;

#[derive(Default)]
pub struct Templates {
    entries: Vec<Registered>,
    pool_bytes: usize,
}

#[derive(Default)]
pub struct Coverage {
    declared_rows: u64,
    raw_rows: u64,
    declared_body_bytes: u64,
    raw_body_bytes: u64,
    argument_values: u64,
    counts: [u64; TEMPLATE_COUNT],
}

pub enum Output<'a, 'pool> {
    Embedded(&'a mut EdenLogBatch<'pool>),
    Native(&'a mut declared::Batch),
}

impl Templates {
    pub fn new(
        enabled: bool,
        pool_bytes: usize,
        mut register: impl FnMut(&'static Template) -> std::result::Result<Registered, declared::Error>,
    ) -> Result<Self> {
        let mut entries = Vec::new();
        if enabled {
            entries.try_reserve_exact(TEMPLATE_COUNT)?;
            for form in shapes::FORMS.iter().flatten() {
                entries.push(register(form)?);
            }
        }
        Ok(Self {
            entries,
            pool_bytes,
        })
    }

    /// Both destinations receive identical arguments, source metadata and clocks.
    pub fn stage(
        &self,
        rows: &[Row],
        mut batch: Output<'_, '_>,
        counts: &mut Coverage,
    ) -> Result<()> {
        let mut attributes = Vec::new();
        let mut args = [Value::Missing; 8];
        for row in rows {
            attributes.clear();
            attributes.extend(attrs(&row.attributes));
            let context = Context {
                timestamp_unix_nanos: row.timestamp,
                observed_timestamp_unix_nanos: row.observed()?,
                trace_id: (!row.trace.is_empty()).then_some(row.trace.as_str()),
                span_id: (!row.span.is_empty()).then_some(row.span.as_str()),
                flags: row.flags,
                attributes: &attributes,
                labels: &[],
            };
            let level = level(row.number)?.0;
            let bytes = row.body.len() as u64;
            let index = if self.entries.is_empty() {
                None
            } else {
                shapes::index(level, &row.body, &mut args)
            };
            if let Some(index) = index {
                let entry = &self.entries[index];
                let values = &args[..entry.template().parameters.len()];
                let outcome = match &mut batch {
                    Output::Embedded(b) => b.push(entry, context, values),
                    Output::Native(b) => b.push(entry, context, values),
                }?;
                if outcome != Outcome::Staged {
                    return Err("logger filtered a source row".into());
                }
                counts.declared_rows += 1;
                counts.counts[index] += 1;
                counts.argument_values += values.len() as u64;
                counts.declared_body_bytes += bytes;
            } else {
                let outcome = match &mut batch {
                    Output::Embedded(b) => b.push_raw(level, AUDIENCE, context, &row.body),
                    Output::Native(b) => b.push_raw(level, AUDIENCE, context, &row.body),
                }?;
                if outcome != Outcome::Staged {
                    return Err("logger filtered a source row".into());
                }
                counts.raw_rows += 1;
                counts.raw_body_bytes += bytes;
            }
        }
        Ok(())
    }

    // Build the named report once after settlement. Staging uses only fixed counters.
    pub fn receipt(&self, counts: &Coverage) -> Option<serde_json::Value> {
        if self.pool_bytes == 0 {
            return None;
        }
        let per_id: BTreeMap<_, _> = self
            .entries
            .iter()
            .zip(counts.counts)
            .map(|(entry, count)| (entry.template().id, count))
            .collect();
        Some(serde_json::json!({
            "registry":(!self.entries.is_empty()).then_some("log-body-v1"),
            "registered_templates":self.entries.len(),
            "producer_pool_bytes":self.pool_bytes,
            "registry_handle_bytes":self.entries.capacity() * size_of::<Registered>(),
            "declared_rows":counts.declared_rows,"raw_rows":counts.raw_rows,
            "argument_values":counts.argument_values,
            "declared_body_bytes":counts.declared_body_bytes,"raw_body_bytes":counts.raw_body_bytes,
            "rows_by_template":per_id,
        }))
    }
}

fn key_values(pairs: &Pairs) -> impl Iterator<Item = pb::KeyValue> + '_ {
    pairs.iter().map(|(k, v)| pb::KeyValue {
        key: k.clone(),
        value: Some(pb::AnyValue {
            value: Some(pb::any_value::Value::StringValue(v.clone())),
        }),
    })
}

fn mapped(row: &Row) -> Result<pb::LogRecord> {
    let mut log = EdenLog::new(
        level(row.number)?.0,
        &row.body,
        &LogContext::<()>::default(),
        AUDIENCE,
    );
    log.timestamp = chrono::DateTime::from_timestamp_nanos(row.timestamp.try_into()?);
    log.trace_id = (!row.trace.is_empty()).then(|| row.trace.as_str().into());
    log.span_id = (!row.span.is_empty()).then(|| row.span.as_str().into());
    Ok(EdenLogOtlpMapper.map_with_attributes(&log, row.observed()?, key_values(&row.attributes)))
}

pub fn otlp(rows: &[Row], max_bytes: usize) -> Result<Vec<u8>> {
    let mut request = pb::ExportLogsServiceRequest::default();
    // Only adjacent equal contexts share an envelope. A global grouping would
    // change A, B, A into A, A, B before the receiver even saw the input.
    for group in rows.chunk_by(Row::same_context) {
        let row = &group[0];
        request.resource_logs.push(pb::ResourceLogs {
            schema_url: row.resource_url.clone(),
            resource: Some(pb::Resource {
                attributes: key_values(&row.resource).collect(),
                ..Default::default()
            }),
            scope_logs: vec![pb::ScopeLogs {
                schema_url: row.scope_url.clone(),
                scope: Some(pb::InstrumentationScope {
                    name: row.scope_name.clone(),
                    version: row.scope_version.clone(),
                    attributes: key_values(&row.scope).collect(),
                    ..Default::default()
                }),
                log_records: group.iter().map(mapped).collect::<Result<_>>()?,
            }],
        });
    }
    if request.encoded_len() > max_bytes {
        return Err("mapped OTLP request exceeds byte limit".into());
    }
    Ok(request.encode_to_vec())
}

// Match the public decoder's service/scope cohort without building any protobuf.
fn cohort(row: &Row) -> CompressionCohortId {
    let mut hash = 0xcbf2_9ce4_8422_2325_u64;
    for part in [&row.service, &row.scope_name, &row.scope_version] {
        for byte in part.bytes().chain([0xff]) {
            hash = (hash ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01b3);
        }
    }
    CompressionCohortId::new(hash)
}

// Entries name a completed event and the length of its shared metadata prefix.
// The table never owns a row or survives a call to direct_batch.
const SOURCE_SLOTS: usize = 1024;
type SourceIndex = [Option<(usize, usize)>; SOURCE_SLOTS];
pub const SOURCE_INDEX_BYTES: usize = size_of::<SourceIndex>();

fn source_slot(row: &Row) -> usize {
    let mut hasher = DefaultHasher::new();
    row.resource.hash(&mut hasher);
    row.scope.hash(&mut hasher);
    row.scope_name.hash(&mut hasher);
    row.scope_version.hash(&mut hasher);
    row.resource_url.hash(&mut hasher);
    row.scope_url.hash(&mut hasher);
    hasher.finish() as usize % SOURCE_SLOTS
}

/// Convert a bounded input batch in order. A collision only loses reuse.
pub fn direct_batch(rows: &[Row]) -> Result<Vec<OtlpLogEvent>> {
    let mut sources: SourceIndex = [None; SOURCE_SLOTS];
    let mut events = Vec::new();
    events.try_reserve_exact(rows.len())?;
    for row in rows {
        let slot = &mut sources[source_slot(row)];
        let prior = slot.and_then(|(index, prefix)| {
            let other = &rows[index];
            (row.service == other.service && row.same_context(other))
                .then(|| (&events[index], prefix))
        });
        let (event, prefix) = project(row, prior)?;
        *slot = Some((events.len(), prefix));
        events.push(event);
    }
    Ok(events)
}

#[cfg(test)]
pub fn direct(row: &Row) -> Result<OtlpLogEvent> {
    Ok(project(row, None)?.0)
}

fn attributes(
    pairs: &Pairs,
    prefix: &str,
    projected: &mut Vec<MetadataField>,
) -> Arc<Vec<TelemetryAttribute>> {
    Arc::new(
        pairs
            .iter()
            .map(|(key, text)| {
                let value = Arc::<str>::from(text.as_str());
                if !key.is_empty() {
                    projected.push(MetadataField::new(format!("{prefix}{key}"), value.clone()));
                }
                TelemetryAttribute::new(key.as_str(), TelemetryValue::String(value))
            })
            .collect(),
    )
}

fn project_source(
    row: &Row,
    projected: &mut Vec<MetadataField>,
) -> (Arc<ResourceContext>, Arc<ScopeContext>) {
    let resource = Arc::new(ResourceContext {
        schema_url: row.resource_url.as_str().into(),
        attributes: attributes(&row.resource, "resource.", projected),
        ..Default::default()
    });
    if row.resource.iter().any(|(k, _)| k == "service.name") {
        projected.push(MetadataField::new("service.name", row.service.as_str()));
    }
    if !row.scope_name.is_empty() {
        projected.push(MetadataField::new(
            "otel.scope.name",
            row.scope_name.as_str(),
        ));
    }
    if !row.scope_version.is_empty() {
        projected.push(MetadataField::new(
            "otel.scope.version",
            row.scope_version.as_str(),
        ));
    }
    let scope = Arc::new(ScopeContext {
        name: row.scope_name.as_str().into(),
        version: row.scope_version.as_str().into(),
        schema_url: row.scope_url.as_str().into(),
        attributes: attributes(&row.scope, "scope.", projected),
        ..Default::default()
    });
    projected.push(MetadataField::new(
        "otel.resource.id",
        resource.id().to_string(),
    ));
    projected.push(MetadataField::new("otel.scope.id", scope.id().to_string()));
    (resource, scope)
}

fn project(row: &Row, prior: Option<(&OtlpLogEvent, usize)>) -> Result<(OtlpLogEvent, usize)> {
    // Five source fields, four event fields, and at most one field per attribute.
    let mut projected = Vec::new();
    projected.try_reserve_exact(row.resource.len() + row.scope.len() + row.attributes.len() + 9)?;
    let (resource, scope, compression_cohort) = if let Some((source, prefix)) = prior {
        projected.extend_from_slice(&source.fields[..prefix]);
        (
            source.resource.clone(),
            source.scope.clone(),
            source.compression_cohort,
        )
    } else {
        let (resource, scope) = project_source(row, &mut projected);
        (resource, scope, cohort(row))
    };
    let prefix = projected.len();
    if row.number != 0 {
        projected.push(MetadataField::new(
            "otel.severity_number",
            row.number.to_string(),
        ));
    }
    let severity_text = Arc::<str>::from(row.severity.as_str());
    if !severity_text.is_empty() {
        projected.push(MetadataField::new(
            "otel.severity_text",
            severity_text.clone(),
        ));
    }
    for (name, text) in [("otel.trace_id", &row.trace), ("otel.span_id", &row.span)] {
        if !text.is_empty() {
            projected.push(MetadataField::new(name, text.as_str()));
        }
    }
    let attributes = attributes(&row.attributes, "attr.", &mut projected);
    let message = Arc::<str>::from(row.body.as_str());
    let event = OtlpLogEvent {
        timestamp_unix_nanos: row.timestamp,
        observed_timestamp_unix_nanos: row.observed()?,
        body: Some(TelemetryValue::String(message.clone())),
        message,
        fields: Arc::new(projected),
        attributes,
        resource,
        scope,
        severity_number: row.number,
        severity_text,
        flags: row.flags,
        trace_id: id(&row.trace)?.map(TraceId::from_bytes).transpose()?,
        span_id: id(&row.span)?.map(SpanId::from_bytes).transpose()?,
        compression_cohort,
        event_name: "".into(),
        dropped_attributes_count: 0,
    };
    Ok((event, prefix))
}
