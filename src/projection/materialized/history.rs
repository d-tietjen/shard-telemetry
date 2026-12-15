//! Historical SELECT uses the retained, delete-aware analytical source.
//! Each request holds one bounded evaluator across all emitted source batches.

use super::*;
use crate::{
    AnalyticsRow, AnalyticsScanRequest, DurableTelemetryStore, LokiStore, MetricQuery, TraceQuery,
};
use shard_stream_core::{LogicalOffset, LogicalPartitionId};

impl Storage {
    fn historical_rows(
        &self,
        store: &DurableTelemetryStore,
        tenant: &str,
        view: &MaterializedView,
        plan: &read::ViewPlan,
        cutoff: &[u64],
    ) -> Result<Vec<Vec<ProjectionValue>>, LokiApiError> {
        let _slot = self.reader()?;
        plan.evaluate(view, self.work, |columns, offer| {
            let mut request = AnalyticsScanRequest::for_relation(tenant, view.source);
            request.columns = columns.to_vec();
            if request.relation != AnalyticsRelation::Logs {
                let limit = self
                    .work
                    .max_winner_records
                    .min(crate::analytics::DEFAULT_SCAN_BATCH_ROWS);
                visit_versions(store, &request, view.topic(), cutoff, limit, offer)?;
                // A concurrent replacement can hide an earlier winner below
                // the fence. Never publish a mixture of two version sets.
                if store.materialized_positions(view.topic(), false)? != cutoff {
                    return Err(LokiApiError::backend_unavailable(
                        "source changed during versioned SELECT, retry at a stable cutoff",
                    ));
                }
                return Ok(());
            }
            let mut complete = false;
            let result = store.scan_analytics(&request, &mut |rows| {
                for row in rows {
                    let end = cutoff
                        .get(row.partition as usize)
                        .ok_or_else(|| api_error(corrupt()))?;
                    if row.offset < *end && offer(row)? {
                        // Stop the streaming callback as soon as an unordered
                        // LIMIT is full. Only our own completion is swallowed.
                        complete = true;
                        return Err(LokiApiError::internal("historical SELECT complete"));
                    }
                }
                Ok(())
            });
            if complete { Ok(()) } else { result }
        })
    }

    pub(crate) fn prepare_population(
        &self,
        store: &DurableTelemetryStore,
        tenant: &str,
        view: &MaterializedView,
        if_not_exists: bool,
    ) -> Result<Option<ProjectionBatch>, LokiApiError> {
        if !view.owned() {
            return Err(api_error(invalid("TO and POPULATE are incompatible")));
        }
        let (plan, output) = view.validate(self.work).map_err(api_error)?;
        let cutoff = {
            let catalog = self.views.fence()?;
            if catalog.find(tenant, &view.name).is_some() {
                return if if_not_exists {
                    Ok(None)
                } else {
                    Err(api_error(invalid("materialized view already exists")))
                };
            }
            if catalog.detached(tenant, &view.name).is_some() || self.exists(tenant, &view.name)? {
                return Err(api_error(invalid(
                    "materialized view name already reserved",
                )));
            }
            store.materialized_positions(view.topic(), true)?
        };
        let rows = self.historical_rows(store, tenant, view, &plan, &cutoff)?;
        Ok(Some(ProjectionBatch {
            columns: output.columns.into_iter().map(|c| c.name).collect(),
            rows,
        }))
    }

    pub(crate) fn backfill(
        &self,
        store: &DurableTelemetryStore,
        tenant: &str,
        name: &str,
        columns: &[String],
        query: ProjectionSelect,
    ) -> Result<ProjectionVersion, LokiApiError> {
        validate_name(name).map_err(api_error)?;
        let select = query.bind(
            "backfill".into(),
            ViewTarget::MergeTree {
                order_by: Vec::new(),
            },
        );
        let (plan, output) = select.validate(self.work).map_err(api_error)?;
        let (cutoff, revision) = {
            let fence = self.views.fence()?;
            (
                store.materialized_positions(select.topic(), true)?,
                fence.revision,
            )
        };
        // Freeze target identity and schema, but allow new source blocks to
        // commit. The target publication will append after any such blocks.
        let catalog = self.views.read()?;
        if catalog.revision != revision {
            return Err(LokiApiError::backend_unavailable(
                "view catalog changed before INSERT SELECT, retry",
            ));
        }
        if catalog.detached(tenant, name).is_some() {
            return Err(api_error(invalid("unknown materialized view")));
        }
        let view = catalog.find(tenant, name);
        let physical = view.map_or(name, |v| &v.layout.schema.name);
        let owned = view.is_some_and(|v| v.definition.view.owned());
        let mut target = self.open_physical(tenant, physical, owned, None)?;
        let visible = view.map_or_else(|| target.schema(), |v| &v.output);
        let width = output.columns.len();
        let destinations = if columns.is_empty() {
            visible.columns.len()
        } else {
            columns.len()
        };
        if destinations != width {
            return Err(api_error(invalid("INSERT SELECT column count mismatch")));
        }
        let mut fields = Vec::with_capacity(target.schema.columns.len());
        for (i, source) in output.columns.iter().enumerate() {
            let dest = if columns.is_empty() {
                &visible.columns[i]
            } else {
                &visible.columns[visible.index(&columns[i]).map_err(api_error)?]
            };
            if fields.contains(dest) || dest.kind != source.kind {
                return Err(api_error(invalid(
                    "duplicate or incompatible INSERT SELECT destination",
                )));
            }
            fields.push(dest.clone());
        }
        for col in &target.schema.columns {
            if !fields.contains(col) {
                fields.push(col.clone());
            }
        }
        // The catalog guard protects this schema. Release the snapshot
        // allowance before scanning or waiting on the publication lock.
        let defaults = std::mem::take(&mut target.defaults);
        drop(target);
        let mut rows = self.historical_rows(store, tenant, &select, &plan, &cutoff)?;
        rows::complete_rows(
            &mut rows,
            fields.iter(),
            width,
            &defaults,
            self.work.max_winner_bytes,
        )
        .map_err(api_error)?;
        let mut batch = ProjectionBatch {
            columns: fields.into_iter().map(|c| c.name).collect(),
            rows,
        };
        if let Some(view) = view {
            view.source.sort_target(&mut batch).map_err(api_error)?;
        }
        let _serial = self.views.applying.lock().map_err(poisoned)?;
        let _slot = self.writer()?;
        let selected = self
            .publish(
                tenant,
                physical,
                Intent::Backfill(view, &batch.columns),
                &batch.rows,
            )
            .map_err(api_error)?;
        for bound in &catalog.views {
            if bound.definition.tenant == tenant
                && bound.layout.schema.name == physical
                && bound.definition.view.owned() == owned
            {
                bound.progress()?.target = selected;
            }
        }
        Ok(selected)
    }
}

/// Winner resolution precedes the offset cursor. A global unordered trace
/// query has only one page, so use partition cursors even for a short SELECT.
/// Reuse the inserted-block projector to expand child fields one at a time.
fn visit_versions(
    store: &DurableTelemetryStore,
    request: &AnalyticsScanRequest,
    topic: TopicId,
    cutoff: &[u64],
    limit: usize,
    offer: &mut dyn FnMut(&AnalyticsRow) -> Result<bool, LokiApiError>,
) -> Result<(), LokiApiError> {
    for (id, &end) in cutoff.iter().enumerate() {
        let partition = Some(TopicPartition::new(
            topic,
            LogicalPartitionId::new(id as u32),
        ));
        let mut offset = 0u64;
        while offset < end {
            let start_offset = Some(LogicalOffset::new(offset));
            let (block, count, last) = if topic == crate::TRACES_TOPIC_ID {
                let spans = store.query_traces(&TraceQuery {
                    tenant: Arc::clone(&request.tenant),
                    partition,
                    start_offset,
                    limit,
                    ..Default::default()
                })?;
                let Some(last) = spans.last().map(|s| s.record_ref.offset.get()) else {
                    break;
                };
                let count = spans.len();
                (Block::Traces(spans), count, last)
            } else {
                let points = store.query_metrics(&MetricQuery {
                    tenant: Arc::clone(&request.tenant),
                    partition,
                    start_offset,
                    limit,
                    ..Default::default()
                })?;
                let Some(last) = points.last().map(|p| p.record_ref.offset.get()) else {
                    break;
                };
                let count = points.len();
                (Block::Metrics(points), count, last)
            };
            if last < offset {
                return Err(api_error(corrupt()));
            }
            let mut complete = false;
            block.visit(request.relation, &request.columns, |row| {
                complete = row.offset < end && offer(&row)?;
                Ok(complete)
            })?;
            if complete {
                return Ok(());
            }
            if count < limit || last >= end {
                break;
            }
            offset = last + 1;
        }
    }
    Ok(())
}
