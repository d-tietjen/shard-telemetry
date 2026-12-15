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
        let defaults = size_of::<Vec<ProjectionValue>>()
            .saturating_add(extra.saturating_mul(size_of::<ProjectionValue>()));
        let expansion = rows
            .iter()
            .flatten()
            .fold(rows.len().saturating_mul(defaults), |bytes, value| {
                bytes.saturating_add(value.cell().bytes())
            });
        if expansion > work.max_winner_bytes {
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
        match self.kind {
            ProjectionType::Bool => ProjectionValue::Bool(false),
            ProjectionType::Int32 => ProjectionValue::Int32(0),
            ProjectionType::UInt32 => ProjectionValue::UInt32(0),
            ProjectionType::Int64 => ProjectionValue::Int64(0),
            ProjectionType::UInt64 => ProjectionValue::UInt64(0),
            ProjectionType::Float64 => ProjectionValue::Float64(0.0),
            ProjectionType::String => ProjectionValue::String(String::new()),
        }
    }
}
