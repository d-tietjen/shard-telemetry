//! Encode into the final WAL frame on the owner. Only the live index
//! sidecar needs a separate allocation and lifetime.
use super::*;
use crate::telemetry::*;
use crate::{MetricIngestProtocol, TelemetryEnvelope, TelemetryResult};

pub(super) struct Encoded {
    pub(super) count: u32,
    pub(super) payload: Bytes,
    pub(super) context: Option<Bytes>,
    bytes: usize,
}

impl Encoded {
    pub(super) fn native(partition: &crate::NativePartitionAppend) -> Result<Self, LokiApiError> {
        let payload = partition.envelope.encode().map_err(invalid)?;
        let context = partition
            .transient_context
            .as_ref()
            .filter(|v| !v.is_empty())
            .map(|v| Bytes::from_owner(Arc::clone(v)));
        let bytes = payload
            .capacity()
            .saturating_add(context.as_ref().map_or(0, Bytes::len));
        Ok(Self {
            count: partition.envelope.item_count,
            payload: Bytes::from(payload),
            context,
            bytes,
        })
    }

    pub(super) fn build(
        signal: TelemetrySignal,
        tenant: &str,
        len: usize,
        routing: &[u8],
        encode: impl FnOnce(&mut Vec<u8>) -> TelemetryResult<Vec<u8>>,
    ) -> Result<Self, LokiApiError> {
        let count = u32::try_from(len).map_err(|_| full())?;
        let (payload, context) =
            TelemetryEnvelope::frame(signal, tenant, count, routing, 0, encode).map_err(invalid)?;
        let bytes = payload.capacity().saturating_add(context.capacity());
        Ok(Self {
            count,
            bytes,
            payload: Bytes::from(payload),
            context: (!context.is_empty()).then(|| Bytes::from(context)),
        })
    }

    // A borrowed projection must become owned before its producer can reuse
    // the logger slot. An object archive never needs a WAL envelope.
    #[cfg(feature = "eden-logger")]
    pub(super) fn projected(
        records: &[impl crate::StructuralRecordView],
        cohort: crate::CompressionCohortId,
        limit: usize,
    ) -> Result<Self, WorkerError> {
        let mut payload = Vec::new();
        let context =
            crate::ingest_pack::append_object_projection(&mut payload, records, cohort, limit)?;
        Ok(Self {
            count: u32::try_from(records.len()).map_err(|_| WorkerError::LoggerFormat)?,
            bytes: payload.capacity().saturating_add(context.capacity()),
            payload: payload.into(),
            context: (!context.is_empty()).then(|| context.into()),
        })
    }

    pub(super) fn bytes(&self) -> usize {
        self.bytes
    }
}

impl Rows {
    pub(super) fn encode(
        &mut self,
        topic: TopicPartition,
        tenant: &str,
        limit: usize,
    ) -> Result<Encoded, LokiApiError> {
        let partition = topic.partition_id.get().to_le_bytes();
        match self {
            Self::Logs(events) => {
                crate::signal_ingest::normalize_log_fields(tenant, events).map_err(invalid)?;
                Encoded::build(TelemetrySignal::Logs, tenant, events.len(), &[], |out| {
                    crate::ingest_pack::append_ingest_pack(out, events, limit)
                })
            }
            Self::Spans(events) => Encoded::build(
                TelemetrySignal::Traces,
                &events[0].tenant,
                events.len(),
                &partition,
                |out| {
                    crate::trace::append_trace_block(out, events, limit)?;
                    Ok(Vec::new())
                },
            ),
            Self::Metrics(series, events) => {
                let mut routing = [0; 5];
                routing[..4].copy_from_slice(&partition);
                routing[4] = MetricIngestProtocol::Otlp.to_wire();
                Encoded::build(
                    TelemetrySignal::Metrics,
                    &events[0].identity.tenant,
                    events.len(),
                    &routing,
                    |out| {
                        crate::metric::append_metric_chunk(out, events, Some(*series), limit)?;
                        Ok(Vec::new())
                    },
                )
            }
            Self::Borrowed(_) => unreachable!("borrowed inputs use a scoped encoder"),
        }
    }
}

pub(super) fn log_heap(event: &OtlpLogEvent, tenant: &str) -> usize {
    // Reserve for the tenant, trace and span fields normalization may add.
    // Include potential Vec growth and charge shared strings conservatively.
    let promoted = 1 + usize::from(event.trace_id.is_some()) + usize::from(event.span_id.is_some());
    let normalized = event.fields.len().saturating_add(promoted);
    let capacity = normalized
        .saturating_mul(2)
        .max(4)
        .max(event.fields.capacity());
    let mut bytes = estimated_arc_vec_storage::<MetadataField>(capacity);
    bytes = bytes
        .saturating_add(tenant.len())
        .saturating_add(promoted * (2 * 2 * size_of::<usize>() + 32 + 24));
    for field in event.fields.iter() {
        bytes = bytes
            .saturating_add(estimated_arc_str_bytes(&field.key))
            .saturating_add(estimated_arc_str_bytes(&field.value));
    }
    bytes
        .saturating_add(estimated_arc_str_bytes(&event.message))
        .saturating_add(estimated_arc_str_bytes(&event.severity_text))
        .saturating_add(estimated_arc_str_bytes(&event.event_name))
        .saturating_add(estimated_telemetry_attributes_bytes(&event.attributes))
        .saturating_add(estimated_resource_context_bytes(&event.resource))
        .saturating_add(estimated_scope_context_bytes(&event.scope))
        .saturating_add(
            event
                .body
                .as_ref()
                .map_or(0, estimated_telemetry_value_heap_bytes),
        )
}
