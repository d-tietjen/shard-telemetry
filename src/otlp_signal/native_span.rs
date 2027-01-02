//! A typed producer can share an existing span without a protobuf round trip.

use super::*;
use crate::{TelemetryAttribute, TelemetryValue};

impl OtlpSpanEvent {
    pub(crate) fn check_object_slot(
        &self,
        bytes: usize,
    ) -> Result<(), crate::telemetry::object_depth::Limit> {
        crate::telemetry::object_depth::span(&self.span, Some(bytes))
    }

    /// Check a typed span before sharing its fields without serialization.
    /// The caller retains ownership of the input, including on rejection.
    /// The new writer replaces the previous shard, partition and logical offset.
    ///
    /// Requires the trace signal, a tenant, an operation name, valid identifiers,
    /// a representable end time and unique literal attribute keys. Attribute
    /// containers can be nested up to 64 levels.
    pub fn from_durable(span: &DurableSpan) -> TelemetryResult<Self> {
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
        use crate::telemetry::object_depth::{self, Limit};
        object_depth::span(span, None).map_err(|limit| match limit {
            Limit::Nesting => {
                TelemetryError::InvalidOtlpPayload("span attribute nesting exceeds 64".into())
            }
            Limit::Bytes => TelemetryError::RecordTooLarge,
        })?;
        attributes(&span.attributes)?;
        attributes(&span.resource.attributes)?;
        attributes(&span.scope.attributes)?;
        for event in span.events.iter() {
            attributes(&event.attributes)?;
        }
        for link in span.links.iter() {
            TraceId::from_bytes(*link.trace_id.as_bytes())?;
            SpanId::from_bytes(*link.span_id.as_bytes())?;
            attributes(&link.attributes)?;
        }
        Ok(Self { span: span.clone() })
    }
}

fn attributes(fields: &[TelemetryAttribute]) -> TelemetryResult<()> {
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
            validate(value)?;
        }
    }
    Ok(())
}

// Depth and expansion have already been checked on this immutable span.
fn validate(value: &TelemetryValue) -> TelemetryResult<()> {
    match value {
        TelemetryValue::Map(fields) => attributes(fields),
        TelemetryValue::Array(values) => values.iter().try_for_each(validate),
        _ => Ok(()),
    }
}
