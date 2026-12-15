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
        ctx: read::Evaluation<'_>,
        block: read::InputBlock<'_>,
    ) -> Result<Vec<Vec<ProjectionValue>>, LokiApiError> {
        let view = &self.definition.view;
        let work = ctx.work;
        let mut rows = if let Some(relations) = &self.relations {
            relations.execute(ctx, view, &self.source, block)?
        } else if let read::InputBlock::Signal(block) = block {
            self.source.execute(view, block, work)?
        } else {
            return Err(api_error(corrupt()));
        };
        if view.owned() {
            return Ok(rows);
        }
        complete_rows(
            &mut rows,
            self.output.columns.iter().chain(self.extras()),
            self.output.columns.len(),
            &self.defaults,
            work.max_winner_bytes,
        )
        .map_err(api_error)?;
        Ok(rows)
    }
}

impl ProjectionColumn {
    pub(in crate::projection) fn default_value(&self) -> ProjectionValue {
        if self.nullable {
            return ProjectionValue::Null;
        }
        self.kind.default_value()
    }
}

/// Complete rows in SELECT order, followed by missing fields in storage order.
/// Account for the entire batch before growing a row or copying a default.
pub(in crate::projection) fn complete_rows<'a>(
    rows: &mut Vec<Vec<ProjectionValue>>,
    fields: impl Iterator<Item = &'a ProjectionColumn> + Clone,
    provided: usize,
    defaults: &ColumnDefaults,
    limit: usize,
) -> TelemetryResult<()> {
    let width = fields.clone().count();
    let extra = width.checked_sub(provided).ok_or_else(corrupt)?;
    let mut retained = 0usize;
    let mut added = 0usize;
    for row in rows.iter() {
        if row.len() != provided {
            return Err(corrupt());
        }
        let slots = row.capacity().max(width);
        retained = retained.saturating_add(slots.saturating_mul(size_of::<ProjectionValue>()));
        for (i, field) in fields.clone().enumerate() {
            match row.get(i) {
                Some(ProjectionValue::String(text)) => {
                    retained = retained.saturating_add(text.capacity());
                    continue;
                }
                Some(ProjectionValue::State(state)) => {
                    retained = retained.saturating_add(state.heap_bytes());
                    continue;
                }
                Some(ProjectionValue::Null) if !field.nullable => {}
                Some(_) => continue,
                None => {}
            }
            added = added.saturating_add(match defaults.get(&field.name) {
                Some(ProjectionValue::String(text)) => text.len(),
                Some(ProjectionValue::State(state)) => state.heap_bytes(),
                // Empty states and other implicit defaults fit their cell.
                _ => 0,
            });
        }
    }
    let charged = |slots: usize| {
        retained.saturating_add(slots.saturating_mul(size_of::<Vec<ProjectionValue>>()))
    };
    let fits = |slots| charged(slots).saturating_add(added) <= limit;
    // Scalar winners can reuse the heap allocation for the outer vector.
    // Release spare slots only if doing so could make the target fit.
    if !fits(rows.capacity()) && fits(rows.len()) {
        rows.shrink_to_fit();
    }
    let retained = charged(rows.capacity());
    if retained > limit {
        return Err(invalid("view target rows exceed winner capacity"));
    }
    if added > limit - retained {
        return Err(invalid("view target defaults exceed winner capacity"));
    }
    for row in rows {
        row.reserve_exact(extra);
        for (i, field) in fields.clone().enumerate() {
            if i >= provided || (row[i] == ProjectionValue::Null && !field.nullable) {
                let value = defaults
                    .get(&field.name)
                    .cloned()
                    .unwrap_or_else(|| field.default_value());
                if i >= provided {
                    row.push(value);
                } else {
                    row[i] = value;
                }
            }
        }
    }
    Ok(())
}
