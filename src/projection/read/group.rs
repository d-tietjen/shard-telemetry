//! One accumulator for inserted blocks, pinned target SELECT and consolidation.
//! The map indexes length-framed typed keys. It compares all bytes even when
//! hashes collide. Each group owns its keys, counters and winning text extrema.

use std::collections::HashMap;

#[cfg(test)]
mod tests;

use super::*;
use crate::projection::aggregate::Expression;
use crate::projection::state::Accumulator;
use ProjectionType as Type;
use ProjectionValue as Value;

#[derive(Clone, Copy, Debug)]
enum Op {
    Key(usize),
    Bucket(usize, ProjectionBucket),
    Count(Option<usize>),
    Sum(usize),
    Aggregate(ProjectionStateType, Input),
}

#[derive(Clone, Copy, Debug)]
enum Input {
    Sample(Option<usize>),
    Partial(usize),
}

#[derive(Debug)]
pub(super) struct GroupPlan {
    ops: Vec<Op>,
    pub(super) output: Vec<ProjectionColumn>,
    pub(super) inputs: Vec<String>,
    order: Vec<(usize, ProjectionOrder)>,
    global: bool,
    row_charge: usize,
}

impl GroupPlan {
    pub(super) fn bind(
        schema: &ProjectionSchema,
        columns: &[ViewColumn],
        order: &[ProjectionOrder],
    ) -> TelemetryResult<Self> {
        Self::bind_for(schema, columns, order, false)?.with_row_input(schema)
    }

    fn bind_for(
        schema: &ProjectionSchema,
        columns: &[ViewColumn],
        order: &[ProjectionOrder],
        consolidating: bool,
    ) -> TelemetryResult<Self> {
        if columns.is_empty() || columns.len() > MAX_COLUMNS || order.len() > MAX_COLUMNS {
            return Err(invalid("invalid grouping term count"));
        }
        let mut ops = Vec::with_capacity(columns.len());
        let mut inputs = Vec::new();
        let mut output = Vec::with_capacity(columns.len());
        let mut input = |name: &str| -> TelemetryResult<usize> {
            let i = schema.index(name)?;
            if !inputs.iter().any(|field| field == name) {
                inputs.push(name.to_owned());
            }
            Ok(i)
        };
        for column in columns {
            validate_name(&column.name)?;
            if output
                .iter()
                .any(|old: &ProjectionColumn| old.name == column.name)
            {
                return Err(invalid("duplicate grouped output name"));
            }
            let expr = column.expression()?;
            let (op, kind, nullable) = match expr {
                Expression::Key(name) | Expression::Bucket(_, name) => {
                    let i = input(name)?;
                    let field = &schema.columns[i];
                    if matches!(field.kind, Type::AggregateFunction(_)) {
                        return Err(invalid("GROUP BY requires scalar keys"));
                    }
                    let op = if let Expression::Bucket(unit, _) = expr {
                        if field.kind != Type::Int64 {
                            return Err(invalid("time buckets require Int64 nanoseconds"));
                        }
                        Op::Bucket(i, unit)
                    } else {
                        Op::Key(i)
                    };
                    (op, field.kind, field.nullable)
                }
                Expression::Count(name) => {
                    let i = name.map(&mut input).transpose()?;
                    if i.is_some_and(|i| {
                        matches!(schema.columns[i].kind, Type::AggregateFunction(_))
                    }) {
                        return Err(invalid("count requires a scalar input"));
                    }
                    (Op::Count(i), Type::UInt64, false)
                }
                Expression::Sum(name) => {
                    let i = input(name)?;
                    let field = &schema.columns[i];
                    let kind = match field.kind {
                        Type::Int32 | Type::Int64 => Type::Int64,
                        Type::UInt32 | Type::UInt64 => Type::UInt64,
                        _ => return Err(invalid("sum requires a signed or unsigned integer")),
                    };
                    (Op::Sum(i), kind, field.nullable)
                }
                Expression::State(function, name) => {
                    let i = name.map(&mut input).transpose()?;
                    let signature =
                        ProjectionStateType::bind(function, i.map(|i| &schema.columns[i]))?;
                    (
                        Op::Aggregate(signature, Input::Sample(i)),
                        Type::AggregateFunction(signature),
                        false,
                    )
                }
                Expression::Merge(function, name) => {
                    let i = input(name)?;
                    let Type::AggregateFunction(signature) = schema.columns[i].kind else {
                        return Err(invalid("Merge requires a stored aggregate state"));
                    };
                    if function != signature.function() {
                        return Err(invalid("Merge function does not match the state"));
                    }
                    let (kind, nullable) = if consolidating {
                        (Type::AggregateFunction(signature), false)
                    } else {
                        signature.result()
                    };
                    (Op::Aggregate(signature, Input::Partial(i)), kind, nullable)
                }
            };
            if schema.columns.iter().any(|c| c.name == column.name)
                && column.source != column.name
                && !matches!(expr, Expression::Sum(name) | Expression::Merge(_, name) if name == column.name)
            {
                return Err(invalid("grouped alias shadows an input field"));
            }
            ops.push(op);
            output.push(ProjectionColumn {
                name: column.name.clone(),
                kind,
                nullable,
            });
        }
        let keys = columns.iter().filter(|c| c.is_key()).count();
        if keys == columns.len()
            || (keys == 0 && !ops.iter().all(|op| matches!(op, Op::Aggregate(..))))
        {
            return Err(invalid("GROUP BY requires keys and an aggregate"));
        }
        let order = order
            .iter()
            .map(|term| {
                let slot = output
                    .iter()
                    .position(|field| field.name == term.column)
                    .ok_or_else(|| invalid("grouped ORDER BY requires an output name"))?;
                if matches!(output[slot].kind, Type::AggregateFunction(_)) {
                    return Err(invalid("ORDER BY requires a scalar"));
                }
                Ok((slot, term.clone()))
            })
            .collect::<TelemetryResult<_>>()?;
        // A global reduction needs only one row slot and one result slot.
        // Keyed reductions allow for table and row growth. Release the index
        // before reusing that allowance for result slots and stable sorting.
        let headers = if keys == 0 {
            size_of::<Vec<State>>() + size_of::<Vec<Value>>()
        } else {
            4 * size_of::<(Vec<u8>, usize)>() + 4 * size_of::<Vec<State>>()
        };
        // The accumulator and the output slot can coexist. Text and keys
        // are charged separately, as their lengths are only known at runtime.
        let encoded = output
            .iter()
            .map(|c| match c.kind {
                Type::AggregateFunction(signature) => signature.fixed_heap_bytes(),
                _ => 0,
            })
            .sum::<usize>();
        let row_charge = headers + ops.len() * (size_of::<State>() + size_of::<Value>()) + encoded;
        Ok(Self {
            ops,
            output,
            inputs,
            order,
            global: keys == 0,
            row_charge,
        })
    }

    fn with_row_input(mut self, visible: &ProjectionSchema) -> TelemetryResult<Self> {
        if self.inputs.is_empty() {
            // A global countState() needs row boundaries but no values.
            // Read a single visible lane, even on a view over a wider TO target.
            let field = visible
                .columns
                .iter()
                .find(|field| !matches!(field.kind, Type::String | Type::AggregateFunction(_)))
                .or_else(|| visible.columns.first())
                .ok_or_else(corrupt)?;
            self.inputs.push(field.name.clone());
        }
        Ok(self)
    }

    pub(super) fn rows(&self, work: NativeQueryWorkLimits) -> Groups<'_> {
        Groups {
            plan: self,
            work,
            index: HashMap::new(),
            rows: Vec::new(),
            key: Vec::new(),
            charged: 0,
        }
    }
}

// Accumulate in a wider type so the answer is independent of input order.
// Range-check the final value before handing a single row to the publisher.
enum State {
    Key(Value),
    Total(Option<i128>),
    Aggregate(Accumulator<'static>),
}

pub(super) struct Groups<'a> {
    plan: &'a GroupPlan,
    work: NativeQueryWorkLimits,
    index: HashMap<Vec<u8>, usize>,
    rows: Vec<Vec<State>>,
    key: Vec<u8>,
    charged: usize,
}

impl Groups<'_> {
    fn slot(&mut self, cells: &[Cell<'_>]) -> TelemetryResult<usize> {
        if self.plan.global {
            if self.rows.is_empty() {
                self.insert_group(&[])?;
            }
            return Ok(0);
        }
        self.key.clear();
        let mut keys = [Cell::Null; MAX_COLUMNS];
        for (slot, op) in self.plan.ops.iter().enumerate() {
            let cell = match *op {
                Op::Key(i) => cells[i],
                Op::Bucket(i, unit) => match cells[i] {
                    Cell::Null => Cell::Null,
                    Cell::Int64(time) => Cell::Int64(
                        time.checked_sub(time.rem_euclid(unit.nanos()))
                            .ok_or_else(|| invalid("time bucket is outside Int64 nanoseconds"))?,
                    ),
                    _ => return Err(corrupt()),
                },
                _ => continue,
            };
            let width = cell.key_bytes();
            let required = self.key.len().saturating_add(width);
            if required.saturating_add(self.charged) > self.work.max_winner_bytes {
                return Err(invalid("GROUP BY key exceeds byte capacity"));
            }
            if required > self.key.capacity() {
                self.key
                    .try_reserve_exact(width)
                    .map_err(|_| invalid("unable to reserve GROUP BY key"))?;
            }
            cell.append_key(&mut self.key);
            keys[slot] = cell;
        }
        if let Some(&slot) = self.index.get(&self.key) {
            Ok(slot)
        } else {
            self.insert_group(&keys)
        }
    }

    pub(super) fn add(&mut self, cells: &[Cell<'_>]) -> TelemetryResult<()> {
        let slot = self.slot(cells)?;
        let row = &mut self.rows[slot];
        for ((op, field), state) in self.plan.ops.iter().zip(&self.plan.output).zip(row) {
            if let (Op::Aggregate(signature, source), State::Aggregate(accumulator)) =
                (*op, &mut *state)
            {
                let incoming = match source {
                    Input::Sample(i) => signature.sample(i.map(|i| cells[i]))?,
                    Input::Partial(i) => {
                        let Cell::State(raw) = cells[i] else {
                            return Err(corrupt());
                        };
                        signature.decode(raw)?
                    }
                };
                let old = accumulator.text_charge(field.kind);
                let available = self
                    .work
                    .max_winner_bytes
                    .saturating_sub(self.charged.saturating_add(self.key.capacity()));
                accumulator.merge(signature, incoming, field.kind, available)?;
                self.charged = self.charged - old + accumulator.text_charge(field.kind);
                continue;
            }
            let State::Total(total) = state else { continue };
            let add = match *op {
                Op::Count(i) => i128::from(i.is_none_or(|i| cells[i] != Cell::Null)),
                Op::Sum(i) => match cells[i] {
                    Cell::Null => continue,
                    Cell::Int32(n) => i128::from(n),
                    Cell::Int64(n) => i128::from(n),
                    Cell::UInt32(n) => i128::from(n),
                    Cell::UInt64(n) => i128::from(n),
                    _ => return Err(corrupt()),
                },
                _ => return Err(corrupt()),
            };
            *total = Some(
                total
                    .unwrap_or_default()
                    .checked_add(add)
                    .ok_or_else(overflow)?,
            );
        }
        Ok(())
    }

    fn insert_group(&mut self, keys: &[Cell<'_>]) -> TelemetryResult<usize> {
        let index = self.rows.len();
        self.work.winners(index + 1)?;
        let charged = self
            .charged
            .saturating_add(self.plan.row_charge)
            .saturating_add(self.key.len().saturating_mul(2));
        if charged.saturating_add(self.key.capacity()) > self.work.max_winner_bytes {
            return Err(invalid("GROUP BY exceeds byte capacity"));
        }
        self.charged = charged;
        let row = self
            .plan
            .ops
            .iter()
            .enumerate()
            .map(|(slot, op)| match op {
                Op::Key(_) | Op::Bucket(..) => State::Key(keys[slot].owned()),
                Op::Count(_) => State::Total(Some(0)),
                Op::Sum(_) => State::Total(None),
                Op::Aggregate(..) => State::Aggregate(Accumulator::default()),
            })
            .collect();
        if self.plan.global {
            self.rows.reserve_exact(1);
        } else {
            self.index.insert(self.key.clone(), index);
        }
        self.rows.push(row);
        Ok(index)
    }

    pub(super) fn finish(
        mut self,
        limit: usize,
        merging: bool,
    ) -> TelemetryResult<Vec<Vec<Value>>> {
        if self.plan.global && self.rows.is_empty() && limit != 0 {
            // A global reduction has one result even on an empty stream.
            // Initialize without adding a synthetic row to countState().
            self.insert_group(&[])?;
        }
        // Keys in the accumulator rows move into their outputs. Their lookup
        // copies and the largest scratch key have no role in conversion.
        drop(self.index);
        drop(self.key);
        let mut result = Vec::with_capacity(self.rows.len());
        for row in self.rows {
            let mut all_default = true;
            let mut output = Vec::with_capacity(row.len());
            for ((state, field), op) in row.into_iter().zip(&self.plan.output).zip(&self.plan.ops) {
                output.push(match state {
                    State::Key(value) => value,
                    State::Aggregate(accumulator) => {
                        // A zero or an all-NULL partial is still a real group.
                        all_default = false;
                        let Op::Aggregate(signature, _) = *op else {
                            return Err(corrupt());
                        };
                        if matches!(field.kind, Type::AggregateFunction(_)) {
                            signature.encode(&accumulator)
                        } else {
                            accumulator.finalize(signature)?
                        }
                    }
                    State::Total(None) if field.nullable => Value::Null,
                    State::Total(Some(n)) => {
                        // The default of Nullable(T) is NULL. A present zero
                        // in a nullable column is distinct from that default.
                        all_default &= n == 0 && !field.nullable;
                        match field.kind {
                            Type::UInt64 => Value::UInt64(n.try_into().map_err(|_| overflow())?),
                            Type::Int64 => Value::Int64(n.try_into().map_err(|_| overflow())?),
                            _ => return Err(corrupt()),
                        }
                    }
                    _ => return Err(corrupt()),
                });
            }
            if !merging || !all_default {
                result.push(output);
            }
        }
        sort_rows(&mut result, &self.plan.order);
        result.truncate(limit);
        // Do not carry the discarded groups' row headers into a TO expansion.
        result.shrink_to_fit();
        Ok(result)
    }
}

fn overflow() -> TelemetryError {
    invalid("integer aggregate exceeds its 64-bit result type")
}

pub(super) fn sort_rows(rows: &mut [Vec<Value>], order: &[(usize, ProjectionOrder)]) {
    if !order.is_empty() {
        rows.sort_by(|left, right| {
            for (i, term) in order {
                let cmp = left[*i].cell().compare(right[*i].cell(), term);
                if !cmp.is_eq() {
                    return cmp;
                }
            }
            std::cmp::Ordering::Equal
        });
    }
}

impl ProjectionSnapshot<'_> {
    /// Aggregate the selected generation directly from bounded column frames.
    pub fn aggregate(&self, query: &ProjectionAggregate) -> Result<ProjectionResult, LokiApiError> {
        let _slot = self.storage.reader()?;
        self.scan_groups(query, false, |_, _| Ok(()))
            .map_err(api_error)
    }

    pub(in crate::projection) fn consolidate(
        &self,
        query: &ProjectionAggregate,
    ) -> Result<(ProjectionResult, Vec<String>), LokiApiError> {
        let _slot = self.storage.reader()?;
        let mut retired = self.tier.summing_retirements().map_err(api_error)?;
        let result = self
            .scan_groups(query, true, |entry, manifest| {
                retired.group(entry, manifest)
            })
            .map_err(api_error)?;
        Ok((result, retired.finish().map_err(api_error)?))
    }

    fn scan_groups(
        &self,
        query: &ProjectionAggregate,
        merging: bool,
        inspect: impl FnMut(&CatalogGroupEntry, &TierGroupManifest) -> TelemetryResult<()>,
    ) -> TelemetryResult<ProjectionResult> {
        let work = self.storage.work;
        if query.filters.len() > MAX_COLUMNS {
            return Err(invalid("too many group predicates"));
        }
        let grouped = GroupPlan::bind_for(&self.schema, &query.columns, &query.order_by, merging)?
            .with_row_input(self.schema())?;
        if let Some(logical) = &self.logical {
            for name in grouped
                .inputs
                .iter()
                .chain(query.filters.iter().map(|term| &term.column))
            {
                logical.index(name)?;
            }
        }
        let plan = Plan::terms(
            &self.schema,
            &grouped.inputs,
            &query.filters,
            &[],
            query.limit.unwrap_or(work.max_winner_records),
            work,
        )?;
        let mut groups = grouped.rows(work);
        if plan.limit != 0 && self.version.rows != 0 {
            self.visit_groups(&plan, inspect, |_, cells| {
                if plan
                    .filters
                    .iter()
                    .all(|&(i, filter)| cells[i].matches(filter))
                {
                    groups.add(cells)?;
                }
                Ok(false)
            })?;
        }
        let rows = groups.finish(plan.limit, merging)?;
        Ok(ProjectionResult {
            version: self.version,
            columns: grouped.output,
            rows,
        })
    }
}
