//! Decode each committed input once. Expand child rows on demand, keeping
//! durable offsets and child ordinals even for late arrivals or new versions.

use super::*;
use crate::{
    AnalyticsColumn, AnalyticsRow, DurableLog, DurableMetricPoint, DurableSpan,
    NativeQueryWorkLimits, analytics,
};
use shard_stream_core::{LogicalOffset, ShardId};

pub(in crate::projection) enum Block {
    Logs(Arc<str>, Vec<DurableLog>),
    Traces(Vec<DurableSpan>),
    Metrics(Vec<DurableMetricPoint>),
}

impl Block {
    pub(super) fn decode(
        tenant: &str,
        ack: NativePartitionAck,
        count: u32,
        payload: &[u8],
        work: NativeQueryWorkLimits,
    ) -> TelemetryResult<Self> {
        let partition = ack.topic_partition;
        let offset = |ordinal: usize| LogicalOffset::new(ack.first_offset + ordinal as u64);
        work.encoded(payload.len())?;
        work.rows(count as usize)?;
        let result = if partition.topic_id == crate::LOGS_TOPIC_ID {
            crate::ingest_pack::validate_publishable_ingest_pack(
                payload,
                count,
                Some(work),
                None,
                tenant.len(),
                0,
            )?;
            let logs = crate::ingest_pack::decode_ingest_pack(payload)?;
            if logs.len() != count as usize {
                return Err(corrupt());
            }
            Self::Logs(
                tenant.into(),
                logs.into_iter()
                    .enumerate()
                    .map(|(i, event)| event.into_durable(ShardId::new(0), partition, offset(i)))
                    .collect(),
            )
        } else if partition.topic_id == crate::TRACES_TOPIC_ID {
            let mut spans =
                crate::trace::decode_trace_block_with_work_limits(payload, None, Some(work))?;
            if spans.len() != count as usize || spans.iter().any(|span| &*span.tenant != tenant) {
                return Err(corrupt());
            }
            for (i, span) in spans.iter_mut().enumerate() {
                span.record_ref.topic_partition = partition;
                span.record_ref.offset = offset(i);
            }
            Self::Traces(spans)
        } else {
            let mut points =
                crate::metric::decode_metric_chunk_with_work_limits(payload, Some(work))?;
            if points.len() != count as usize
                || points.iter().any(|point| &*point.identity.tenant != tenant)
            {
                return Err(corrupt());
            }
            for (i, point) in points.iter_mut().enumerate() {
                point.record_ref.topic_partition = partition;
                point.record_ref.offset = offset(i);
            }
            Self::Metrics(points)
        };
        Ok(result)
    }

    pub(in crate::projection) fn visit(
        &self,
        relation: AnalyticsRelation,
        columns: &[AnalyticsColumn],
        mut offer: impl FnMut(AnalyticsRow) -> Result<bool, LokiApiError>,
    ) -> Result<(), LokiApiError> {
        match self {
            Self::Logs(tenant, logs) => {
                for log in logs {
                    if offer(analytics::projected_log_row(tenant, log, columns)?)? {
                        break;
                    }
                }
            }
            Self::Traces(spans) => {
                for span in spans {
                    let (len, row) = match relation {
                        AnalyticsRelation::SpanEvents => {
                            (span.events.len(), analytics::event_row as fn(_, _, _) -> _)
                        }
                        AnalyticsRelation::SpanLinks => {
                            (span.links.len(), analytics::link_row as fn(_, _, _) -> _)
                        }
                        _ => {
                            if offer(analytics::projected_span_row(span, columns)?)? {
                                break;
                            }
                            continue;
                        }
                    };
                    for ordinal in 0..len {
                        if offer(row(span, ordinal, Some(columns))?)? {
                            return Ok(());
                        }
                    }
                }
            }
            Self::Metrics(points) => {
                for point in points {
                    if relation == AnalyticsRelation::MetricPoints {
                        if offer(analytics::projected_metric_row(point, columns)?)? {
                            break;
                        }
                    } else {
                        for ordinal in 0..point.exemplars.len() {
                            if offer(analytics::exemplar_row(point, ordinal, Some(columns))?)? {
                                return Ok(());
                            }
                        }
                    }
                }
            }
        }
        Ok(())
    }
}

impl Bound {
    fn extras(&self) -> impl Iterator<Item = &ProjectionColumn> + Clone {
        self.layout
            .schema
            .columns
            .iter()
            .zip(&self.layout.order)
            .filter_map(|(field, &slot)| (slot >= self.output.columns.len()).then_some(field))
    }

    pub(super) fn evaluate(
        &self,
        block: &Block,
        work: NativeQueryWorkLimits,
    ) -> Result<Vec<Vec<ProjectionValue>>, LokiApiError> {
        let view = &self.definition.view;
        // The column mapping already lives on this view. Keep the result
        // in place without copying column names into each block.
        let mut rows = self.source.execute(view, block, work)?;
        if view.owned() {
            return Ok(rows);
        }
        let extra = self.layout.order.len() - self.output.columns.len();
        // Empty states and other defaults fit the cell slot. Charge only
        // additional owned buffers before expanding the destination.
        let mut expansion = 0usize;
        for row in &rows {
            let slots = self.layout.order.len().max(row.capacity());
            expansion =
                expansion.saturating_add(slots.saturating_mul(size_of::<ProjectionValue>()));
            for value in row {
                expansion = expansion.saturating_add(match value {
                    ProjectionValue::String(text) => text.capacity(),
                    ProjectionValue::State(state) => state.heap_bytes(),
                    _ => 0,
                });
            }
        }
        let fits = |slots: usize| {
            expansion.saturating_add(slots.saturating_mul(size_of::<Vec<ProjectionValue>>()))
                <= work.max_winner_bytes
        };
        // Scalar winners can reuse the heap allocation for the outer vector.
        // Release spare slots only if doing so could make the target fit.
        if !fits(rows.capacity()) && fits(rows.len()) {
            rows.shrink_to_fit();
        }
        if !fits(rows.capacity()) {
            return Err(api_error(invalid(
                "view target rows exceed winner capacity",
            )));
        }
        for row in &mut rows {
            for (value, column) in row.iter_mut().zip(&self.output.columns) {
                if *value == ProjectionValue::Null && !column.nullable {
                    *value = column.default_value();
                }
            }
            if extra != 0 {
                row.reserve_exact(extra);
                row.extend(self.extras().map(ProjectionColumn::default_value));
            }
        }
        Ok(rows)
    }
}

impl ProjectionColumn {
    fn default_value(&self) -> ProjectionValue {
        if self.nullable {
            return ProjectionValue::Null;
        }
        self.kind.default_value()
    }
}
