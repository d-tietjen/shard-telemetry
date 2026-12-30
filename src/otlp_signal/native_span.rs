//! A typed producer can transfer its existing span without a protobuf round trip.

use super::*;
use crate::{TelemetryAttribute, TelemetryValue};

impl OtlpSpanEvent {
    /// Take ownership of a typed span without serializing it or copying its fields.
    /// The new writer replaces the previous shard, partition and logical offset.
    ///
    /// Requires the trace signal, a tenant, an operation name, valid identifiers,
    /// a representable end time and unique literal attribute keys. Attribute
    /// containers can be nested up to 64 levels.
    pub fn from_durable(span: DurableSpan) -> TelemetryResult<Self> {
        if span.record_ref.signal != TelemetrySignal::Traces
            || span.tenant.is_empty()
            || span.name.is_empty()
            || span.end_time_unix_nanos().is_none()
        {
            return Err(TelemetryError::InvalidOtlpPayload(
                "typed span requires a trace record, tenant, name and valid time range".into(),
            ));
        }
        // The serde representation can have originated outside the constructors.
        TraceId::from_bytes(*span.trace_id.as_bytes())?;
        SpanId::from_bytes(*span.span_id.as_bytes())?;
        if let Some(id) = span.parent_span_id {
            SpanId::from_bytes(*id.as_bytes())?;
        }
        attributes(&span.attributes, 0)?;
        attributes(&span.resource.attributes, 0)?;
        attributes(&span.scope.attributes, 0)?;
        for event in span.events.iter() {
            attributes(&event.attributes, 0)?;
        }
        for link in span.links.iter() {
            TraceId::from_bytes(*link.trace_id.as_bytes())?;
            SpanId::from_bytes(*link.span_id.as_bytes())?;
            attributes(&link.attributes, 0)?;
        }
        Ok(Self { span })
    }
}

fn attributes(fields: &[TelemetryAttribute], depth: usize) -> TelemetryResult<()> {
    // Most projections have just a handful of fields. Compare those keys in
    // place. Use a borrowed set for wider records to avoid quadratic work.
    let mut keys = (fields.len() > 16).then(HashSet::new);
    for (i, field) in fields.iter().enumerate() {
        if field.key.is_empty() {
            if field.key_strindex == 0 {
                return Err(TelemetryError::InvalidOtlpPayload(
                    "attribute key must not be empty".into(),
                ));
            }
        } else {
            let unique = match &mut keys {
                Some(keys) => keys.insert(field.key.as_ref()),
                None => fields[..i].iter().all(|prev| prev.key != field.key),
            };
            if !unique {
                return Err(TelemetryError::InvalidOtlpPayload(
                    "attribute keys must be unique".into(),
                ));
            }
        }
        if let Some(value) = &field.value {
            validate(value, depth)?;
        }
    }
    Ok(())
}

fn validate(value: &TelemetryValue, depth: usize) -> TelemetryResult<()> {
    match value {
        TelemetryValue::Map(_) | TelemetryValue::Array(_) if depth >= 64 => Err(
            TelemetryError::InvalidOtlpPayload("span attribute nesting exceeds 64".into()),
        ),
        TelemetryValue::Map(fields) => attributes(fields, depth + 1),
        TelemetryValue::Array(values) => values.iter().try_for_each(|v| validate(v, depth + 1)),
        _ => Ok(()),
    }
}
