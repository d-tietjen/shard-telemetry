//! Reuse the projection comparison and bounded winner heap on insert.
//! DISTINCT keeps exact tuples only for the lifetime of the current block.

use std::collections::BTreeSet;

use super::*;
use crate::projection::materialized::Block;
use crate::{AnalyticsColumn, AnalyticsRelation, AnalyticsRow};

#[derive(Debug)]
pub(in crate::projection) struct ViewPlan {
    pub(super) schema: ProjectionSchema,
    pub(super) query: ProjectionQuery,
    inputs: Vec<AnalyticsColumn>,
    keys: Vec<(usize, ProjectionOrder)>,
    grouped: Option<group::GroupPlan>,
}

impl AnalyticsRelation {
    pub(in crate::projection) fn scalar_schema(self) -> ProjectionSchema {
        ProjectionSchema {
            name: self.name().into(),
            columns: self
                .columns()
                .iter()
                .filter_map(|c| c.projected_field())
                .collect(),
        }
    }
}

impl<S> MaterializedView<S> {
    pub(in crate::projection) fn validate_source(
        &self,
        work: NativeQueryWorkLimits,
        schema: ProjectionSchema,
        signal: Option<AnalyticsRelation>,
    ) -> TelemetryResult<(ViewPlan, ProjectionSchema)> {
        validate_name(&self.name)?;
        if AnalyticsRelation::parse(&self.name).is_some() {
            return Err(invalid("view name conflicts with an input relation"));
        }
        if self.columns.is_empty()
            || self.columns.len() > MAX_COLUMNS
            || self.filters.len() > MAX_COLUMNS
            || self.order_by.len() > MAX_COLUMNS
        {
            return Err(invalid("invalid materialized view term count"));
        }
        let literal_bytes = self.filters.iter().fold(0usize, |size, filter| {
            size.saturating_add(filter.value.cell().bytes())
        });
        if literal_bytes > work.max_control_object_bytes.min(MAX_SCHEMA) {
            return Err(invalid("view literals exceed definition capacity"));
        }
        for filter in &self.filters {
            validate_field(&filter.column)?;
            if matches!(&filter.value, ProjectionValue::String(value) if value.contains('\\')) {
                return Err(invalid("unsupported projection string escape"));
            }
        }
        for term in &self.order_by {
            validate_field(&term.column)?;
        }

        let mut output = ProjectionSchema {
            name: self.name.clone(),
            columns: Vec::new(),
        };
        let grouped = if self.columns.iter().any(ViewColumn::computed) {
            let grouped = group::GroupPlan::bind(&schema, &self.columns, &self.order_by)?;
            output.columns.clone_from(&grouped.output);
            Some(grouped)
        } else {
            for field in &self.columns {
                let mut column = schema.columns[schema.index(&field.source)?].clone();
                if field.source != field.name
                    && schema
                        .columns
                        .iter()
                        .any(|column| column.name == field.name)
                {
                    return Err(invalid("view alias shadows an input field"));
                }
                column.name.clone_from(&field.name);
                output.columns.push(column);
            }
            None
        };
        output.validate()?;
        let mut keys = Vec::new();
        match &self.target {
            ViewTarget::To(name) => {
                validate_name(name)?;
                if name == &self.name || AnalyticsRelation::parse(name).is_some() {
                    return Err(invalid("TO requires an independent named projection"));
                }
            }
            ViewTarget::MergeTree { order_by }
            | ViewTarget::SummingMergeTree { order_by }
            | ViewTarget::AggregatingMergeTree { order_by } => {
                if order_by.len() > MAX_COLUMNS {
                    return Err(invalid("too many MergeTree order keys"));
                }
                for (i, column) in order_by.iter().enumerate() {
                    if order_by[..i].contains(column) {
                        return Err(invalid("duplicate MergeTree order key"));
                    }
                    let slot = output.index(column)?;
                    if matches!(
                        output.columns[slot].kind,
                        ProjectionType::AggregateFunction(_)
                    ) {
                        return Err(invalid("MergeTree order keys must be scalar"));
                    }
                    keys.push((
                        slot,
                        ProjectionOrder {
                            column: column.clone(),
                            descending: false,
                            nulls_first: false,
                        },
                    ));
                }
            }
        }
        let states = matches!(self.target, ViewTarget::AggregatingMergeTree { .. });
        if (states || matches!(self.target, ViewTarget::SummingMergeTree { .. }))
            && (grouped.is_none()
                || keys.len() != self.columns.iter().filter(|c| c.is_key()).count()
                || self
                    .columns
                    .iter()
                    .zip(&output.columns)
                    .any(|(expr, field)| {
                        !expr.is_key()
                            && matches!(field.kind, ProjectionType::AggregateFunction(_)) != states
                    })
                || keys
                    .iter()
                    .any(|(i, _)| !self.columns[*i].is_key() || output.columns[*i].nullable))
        {
            return Err(invalid(
                "aggregate targets require matching measures and exactly the non-nullable GROUP BY keys",
            ));
        }
        let mut query = ProjectionQuery {
            columns: match &grouped {
                Some(plan) => plan.inputs.clone(),
                None => self
                    .columns
                    .iter()
                    .map(|column| column.source.clone())
                    .collect(),
            },
            filters: self.filters.clone(),
            order_by: if grouped.is_some() {
                Vec::new()
            } else {
                self.order_by.clone()
            },
            limit: self.limit.unwrap_or(work.max_winner_records),
        };
        for filter in &mut query.filters {
            if let Some(column) = self
                .columns
                .iter()
                .find(|column| !column.computed() && column.name == filter.column)
            {
                filter.column.clone_from(&column.source);
            }
        }
        for term in &mut query.order_by {
            if let Some(column) = self
                .columns
                .iter()
                .find(|column| column.name == term.column)
            {
                term.column.clone_from(&column.source);
            }
        }
        let plan = Plan::bind(&schema, &query, work)?;
        let mut inputs = Vec::new();
        if let Some(signal) = signal {
            for &i in &plan.needed {
                inputs.push(
                    signal
                        .columns()
                        .iter()
                        .find(|c| c.name() == schema.columns[i].name)
                        .copied()
                        .ok_or_else(corrupt)?,
                );
            }
        }
        Ok((
            ViewPlan {
                schema,
                query,
                inputs,
                keys,
                grouped,
            },
            output,
        ))
    }
}

impl ViewPlan {
    pub(in crate::projection) fn execute(
        &self,
        view: &MaterializedView<ViewSource>,
        block: &Block,
        work: NativeQueryWorkLimits,
    ) -> Result<Vec<Vec<ProjectionValue>>, LokiApiError> {
        self.evaluate(view, work, None, |columns, offer| {
            let mut count = 0;
            let ViewSource::Signal(signal) = view.source else {
                return Err(api_error(corrupt()));
            };
            block.visit(signal, columns, |row| {
                count += 1;
                work.rows(count).map_err(api_error)?;
                offer(&row)
            })
        })
    }

    pub(in crate::projection) fn evaluate<S>(
        &self,
        view: &MaterializedView<S>,
        work: NativeQueryWorkLimits,
        observe: Option<ObserveRefresh<'_>>,
        visit: impl FnOnce(
            &[AnalyticsColumn],
            &mut dyn FnMut(&AnalyticsRow) -> Result<bool, LokiApiError>,
        ) -> Result<(), LokiApiError>,
    ) -> Result<Vec<Vec<ProjectionValue>>, LokiApiError> {
        self.evaluate_cells(view, work, |needed, offer| {
            visit(&self.inputs, &mut |row| {
                let mut cells = [Cell::Null; MAX_COLUMNS];
                for (&i, &field) in needed.iter().zip(&self.inputs) {
                    cells[i] = field.projected_cell(row, self.schema.columns[i].kind);
                }
                if let Some(check) = observe {
                    check(needed.iter().map(|&i| cells[i].encoded_bytes()).sum())?;
                }
                offer(&cells)
            })
        })
    }

    pub(super) fn evaluate_cells<S>(
        &self,
        view: &MaterializedView<S>,
        work: NativeQueryWorkLimits,
        visit: impl FnOnce(
            &[usize],
            &mut dyn FnMut(&[Cell<'_>]) -> Result<bool, LokiApiError>,
        ) -> Result<(), LokiApiError>,
    ) -> Result<Vec<Vec<ProjectionValue>>, LokiApiError> {
        if self.query.limit == 0 {
            return Ok(Vec::new());
        }
        let plan = Plan::bind(&self.schema, &self.query, work).map_err(api_error)?;
        let mut groups = self.grouped.as_ref().map(|plan| plan.rows(work));
        let mut winners = Winners::new(&plan, work.max_winner_bytes);
        let mut seen = BTreeSet::new();
        let mut key = Vec::new();
        let mut visited = 0u64;
        let mut selected = 0usize;
        visit(&plan.needed, &mut |cells| {
            visited = visited.checked_add(1).ok_or_else(|| api_error(corrupt()))?;
            if !plan
                .filters
                .iter()
                .all(|&(i, filter)| cells[i].matches(filter))
            {
                return Ok(false);
            }
            if let Some(groups) = &mut groups {
                // GROUP BY already makes the complete key tuple unique.
                groups.add(cells).map_err(api_error)?;
                return Ok(false);
            }
            if view.distinct {
                key.clear();
                let fields = &plan.retained[..plan.width];
                let width = fields
                    .iter()
                    .fold(0usize, |n, &i| n.saturating_add(cells[i].key_bytes()));
                if width > key.capacity() {
                    winners
                        .retain_key(width - key.capacity())
                        .map_err(api_error)?;
                    key.try_reserve_exact(width)
                        .map_err(|_| api_error(invalid("unable to reserve DISTINCT key")))?;
                }
                for &i in fields {
                    cells[i].append_key(&mut key);
                }
                debug_assert_eq!(key.len(), width);
                if seen.contains(&key) {
                    return Ok(false);
                }
                if seen.len() >= work.max_winner_records {
                    return Err(api_error(invalid("DISTINCT exceeds view capacity")));
                }
                winners
                    .retain_key(key.len().saturating_add(12 * size_of::<Vec<u8>>()))
                    .map_err(api_error)?;
                seen.insert(key.clone());
            }
            selected += 1;
            if view.limit.is_none() {
                work.winners(selected).map_err(api_error)?;
            }
            let complete = winners.offer_matching(visited, cells).map_err(api_error)?;
            Ok(complete && view.limit.is_some())
        })?;
        drop(seen);
        drop(key);
        let mut rows = if let Some(groups) = groups {
            groups.finish(plan.limit, false).map_err(api_error)?
        } else {
            winners.finish()
        };
        group::sort_rows(&mut rows, &self.keys);
        Ok(rows)
    }
}

impl Cell<'_> {
    pub(super) fn key_bytes(self) -> usize {
        1 + match self {
            Self::Null => 0,
            Self::Bool(_) => 1,
            Self::Int32(_) | Self::UInt32(_) => 4,
            Self::Int64(_) | Self::UInt64(_) | Self::Float64(_) => 8,
            Self::String(s) => size_of::<usize>() + s.len(),
            Self::State(raw) => size_of::<usize>() + raw.len(),
        }
    }

    // Per-position types are fixed. Frame strings and NULLs so no two
    // unequal tuples can collide, even when strings contain zero bytes.
    pub(super) fn append_key(self, key: &mut impl bytes::BufMut) {
        key.put_u8(u8::from(self != Self::Null));
        match self {
            Self::Null => {}
            Self::Bool(value) => key.put_u8(u8::from(value)),
            Self::Int32(value) => key.put_i32_le(value),
            Self::UInt32(value) => key.put_u32_le(value),
            Self::Int64(value) => key.put_i64_le(value),
            Self::UInt64(value) => key.put_u64_le(value),
            Self::Float64(value) => key.put_f64_le(if value == 0.0 { 0.0 } else { value }),
            Self::String(value) => {
                key.put_slice(&value.len().to_le_bytes());
                key.put_slice(value.as_bytes());
            }
            Self::State(value) => {
                key.put_slice(&value.len().to_le_bytes());
                key.put_slice(value);
            }
        }
    }
}

impl ViewPlan {
    pub(in crate::projection) fn sort_target(
        &self,
        batch: &mut ProjectionBatch,
    ) -> TelemetryResult<()> {
        let keys = self
            .keys
            .iter()
            .map(|(_, term)| {
                let i = batch
                    .columns
                    .iter()
                    .position(|c| c == &term.column)
                    .ok_or_else(corrupt)?;
                Ok((i, term.clone()))
            })
            .collect::<TelemetryResult<Vec<_>>>()?;
        group::sort_rows(&mut batch.rows, &keys);
        Ok(())
    }
}
