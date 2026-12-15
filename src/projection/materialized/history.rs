//! Historical SELECT uses the retained, delete-aware analytical source.
//! Each request holds one bounded evaluator across all emitted source batches.

use super::*;
use crate::{
    AnalyticsRow, AnalyticsScanRequest, DurableTelemetryStore, LokiStore, MetricQuery, TraceQuery,
};
use shard_stream_core::{LogicalOffset, LogicalPartitionId};

impl Storage {
    pub(super) fn selection<'a>(
        &'a self,
        store: &'a DurableTelemetryStore,
        tenant: &'a str,
    ) -> read::Evaluation<'a> {
        read::Evaluation {
            storage: self,
            store: Some(store),
            tenant,
            work: self.work,
            check_refresh: None,
            previous: None,
        }
    }

    pub(super) fn historical_rows(
        &self,
        ctx: read::Evaluation<'_>,
        view: &MaterializedView<ViewSource>,
        plan: &read::ViewPlan,
        relations: Option<&read::Relations>,
        cutoff: &[u64],
    ) -> Result<Vec<Vec<ProjectionValue>>, LokiApiError> {
        if let Some(relations) = relations {
            relations.execute(ctx, view, plan, read::InputBlock::History)
        } else {
            let ViewSource::Signal(signal) = view.source else {
                return Err(api_error(corrupt()));
            };
            let store = ctx.store.ok_or_else(|| api_error(corrupt()))?;
            let _slot = ctx.reader()?;
            plan.evaluate(view, ctx.work, |columns, offer| {
                let mut count = 0;
                self.visit_history(store, ctx.tenant, signal, columns, cutoff, &mut |row| {
                    if let Some(check) = ctx.check_refresh {
                        check()?;
                        count += 1;
                        ctx.work.rows(count).map_err(api_error)?;
                    }
                    offer(row)
                })
            })
        }
    }

    pub(in crate::projection) fn visit_history(
        &self,
        store: &DurableTelemetryStore,
        tenant: &str,
        signal: AnalyticsRelation,
        columns: &[crate::AnalyticsColumn],
        cutoff: &[u64],
        offer: &mut dyn FnMut(&AnalyticsRow) -> Result<bool, LokiApiError>,
    ) -> Result<(), LokiApiError> {
        let mut request = AnalyticsScanRequest::for_relation(tenant, signal);
        request.columns = columns.to_vec();
        if request.relation != AnalyticsRelation::Logs {
            let limit = self
                .work
                .max_winner_records
                .min(crate::analytics::DEFAULT_SCAN_BATCH_ROWS);
            visit_versions(store, &request, signal.topic(), cutoff, limit, offer)?;
            // A concurrent replacement can hide an earlier winner below
            // the fence. Never publish a mixture of two version sets.
            if store.materialized_positions(signal.topic(), false)? != cutoff {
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
    }

    pub(crate) fn prepare_population<S: Clone + Into<ViewSource>>(
        &self,
        store: &DurableTelemetryStore,
        tenant: &str,
        view: &MaterializedView<S>,
        if_not_exists: bool,
    ) -> Result<Option<ProjectionBatch>, LokiApiError> {
        if !view.owned() {
            return Err(api_error(invalid("TO and POPULATE are incompatible")));
        }
        let view = view.registered();
        let (plan, output, relations, cutoff) = {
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
            let (plan, output, relations) = self.bind_inputs(&catalog, tenant, &view)?;
            let cutoff = if let ViewSource::Signal(signal) = view.source {
                store.materialized_positions(signal.topic(), true)?
            } else {
                Vec::new()
            };
            (plan, output, relations, cutoff)
        };
        let rows = self.historical_rows(
            self.selection(store, tenant),
            &view,
            &plan,
            relations.as_ref(),
            &cutoff,
        )?;
        Ok(Some(ProjectionBatch {
            columns: output.columns.into_iter().map(|c| c.name).collect(),
            rows,
        }))
    }

    pub(crate) fn backfill<S: Clone + Into<ViewSource>>(
        &self,
        store: &DurableTelemetryStore,
        tenant: &str,
        name: &str,
        columns: &[String],
        query: ProjectionSelect<S>,
    ) -> Result<ProjectionVersion, LokiApiError> {
        validate_name(name).map_err(api_error)?;
        let select = query
            .bind(
                "backfill".into(),
                ViewTarget::MergeTree {
                    order_by: Vec::new(),
                },
            )
            .registered();
        let (plan, output, relations, cutoff, revision) = {
            let fence = self.views.fence()?;
            let (plan, output, relations) = self.bind_inputs(&fence, tenant, &select)?;
            let cutoff = if let ViewSource::Signal(signal) = select.source {
                store.materialized_positions(signal.topic(), true)?
            } else {
                Vec::new()
            };
            (plan, output, relations, cutoff, fence.revision)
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
        if view.is_some_and(|v| v.task.is_some()) {
            return Err(api_error(invalid("cannot backfill a refreshable view")));
        }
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
        let mut rows = self.historical_rows(
            self.selection(store, tenant),
            &select,
            &plan,
            relations.as_ref(),
            &cutoff,
        )?;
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
        let (selected, inserted) = self
            .publish(
                tenant,
                physical,
                Intent::Backfill(view, &batch.columns),
                &batch.rows,
            )
            .map_err(api_error)?;
        catalog.observed(tenant, physical, owned, selected)?;
        drop(_slot);
        if inserted {
            chain::Flow::new(self, &catalog, Some(store)).forward(
                tenant,
                physical,
                owned,
                selected.generation,
                read::Published::Batch(&batch),
            )?;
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
