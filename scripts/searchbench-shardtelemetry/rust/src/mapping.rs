//! Map only values the public integrations can actually carry.
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use eden_logger::declared::{self, Attribute, Context, Outcome, Source, Value};
use eden_logger::{EdenLog, LogAudience, LogContext, LogLevel};
use eden_logger_export::EdenLogOtlpMapper;
use fast_telemetry::otlp::pb;
use prost::Message;
use serde::Serialize;
use shard_telemetry::{
    CompressionCohortId, MetadataField, OtlpLogEvent, ResourceContext, ScopeContext, SpanId,
    TelemetryAttribute, TelemetryValue, TraceId,
};

use crate::Result;
use crate::input::{Pairs, Row, id};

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

fn attrs(pairs: &Pairs) -> Vec<Attribute<'_>> {
    pairs
        .iter()
        .map(|(key, value)| (key.as_str(), Value::Text(value)))
        .collect()
}

pub fn with_source<T>(row: &Row, borrow: impl FnOnce(Source<'_>) -> Result<T>) -> Result<T> {
    let resource = attrs(&row.resource);
    let scope = attrs(&row.scope);
    borrow(Source {
        resource: &resource,
        resource_schema_url: &row.resource_url,
        scope_name: &row.scope_name,
        scope_version: &row.scope_version,
        scope: &scope,
        scope_schema_url: &row.scope_url,
    })
}

/// Identical declared input for the embedded worker and negotiated transfer.
/// Preserve an ordinary text body instead of inventing a template for a string.
pub fn stage(
    rows: &[Row],
    mut push: impl FnMut(
        LogLevel,
        LogAudience,
        Context<'_>,
        &str,
    ) -> std::result::Result<Outcome, declared::Error>,
) -> Result<()> {
    for row in rows {
        let attributes = attrs(&row.attributes);
        let context = Context {
            timestamp_unix_nanos: row.timestamp,
            observed_timestamp_unix_nanos: row.observed()?,
            trace_id: (!row.trace.is_empty()).then_some(row.trace.as_str()),
            span_id: (!row.span.is_empty()).then_some(row.span.as_str()),
            flags: row.flags,
            attributes: &attributes,
            labels: &[],
        };
        if push(level(row.number)?.0, AUDIENCE, context, &row.body)? != Outcome::Staged {
            return Err("logger filtered a source row".into());
        }
    }
    Ok(())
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

fn typed(pairs: &Pairs) -> Arc<Vec<TelemetryAttribute>> {
    Arc::new(
        pairs
            .iter()
            .map(|(k, v)| {
                TelemetryAttribute::new(k.as_str(), TelemetryValue::String(v.as_str().into()))
            })
            .collect(),
    )
}

fn fields(out: &mut Vec<MetadataField>, prefix: &str, attrs: &Pairs) {
    out.extend(
        attrs
            .iter()
            .filter(|(key, _)| !key.is_empty())
            .map(|(key, value)| MetadataField::new(format!("{prefix}{key}"), value.as_str())),
    );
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

/// Lossless typed control using the normalized event API.
pub fn direct(row: &Row) -> Result<OtlpLogEvent> {
    let resource = ResourceContext {
        schema_url: row.resource_url.as_str().into(),
        attributes: typed(&row.resource),
        ..Default::default()
    };
    let scope = ScopeContext {
        name: row.scope_name.as_str().into(),
        version: row.scope_version.as_str().into(),
        schema_url: row.scope_url.as_str().into(),
        attributes: typed(&row.scope),
        ..Default::default()
    };
    let mut projected = Vec::new();
    fields(&mut projected, "resource.", &row.resource);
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
    fields(&mut projected, "scope.", &row.scope);
    projected.push(MetadataField::new(
        "otel.resource.id",
        resource.id().to_string(),
    ));
    projected.push(MetadataField::new("otel.scope.id", scope.id().to_string()));
    if row.number != 0 {
        projected.push(MetadataField::new(
            "otel.severity_number",
            row.number.to_string(),
        ));
    }
    for (name, text) in [
        ("otel.severity_text", &row.severity),
        ("otel.trace_id", &row.trace),
        ("otel.span_id", &row.span),
    ] {
        if !text.is_empty() {
            projected.push(MetadataField::new(name, text.as_str()));
        }
    }
    fields(&mut projected, "attr.", &row.attributes);
    let message = Arc::<str>::from(row.body.as_str());
    Ok(OtlpLogEvent {
        timestamp_unix_nanos: row.timestamp,
        observed_timestamp_unix_nanos: row.observed()?,
        body: Some(TelemetryValue::String(message.clone())),
        message,
        fields: Arc::new(projected),
        attributes: typed(&row.attributes),
        resource: Arc::new(resource),
        scope: Arc::new(scope),
        severity_number: row.number,
        severity_text: row.severity.as_str().into(),
        flags: row.flags,
        trace_id: id(&row.trace)?.map(TraceId::from_bytes).transpose()?,
        span_id: id(&row.span)?.map(SpanId::from_bytes).transpose()?,
        compression_cohort: cohort(row),
        event_name: "".into(),
        dropped_attributes_count: 0,
    })
}
