//! Bind scalar fields once and stream the new left rows through one immutable
//! dimension index. Never materialize a Cartesian product or retain left rows.

use super::*;
use crate::projection::materialized::Block;
use crate::{AnalyticsColumn, AnalyticsRelation, AnalyticsRow, DurableTelemetryStore};
use std::collections::HashMap;

mod scan;

/// Physical identity includes the owned namespace. Alias names are for binding
/// only. Multiple triggers writing the same TO projection share its identity.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::projection) enum Relation {
    Signal(AnalyticsRelation),
    Projection {
        physical: String,
        owned: bool,
        summing: bool,
    },
}

impl Relation {
    pub(in crate::projection) fn matches(&self, name: &str, owned: bool) -> bool {
        matches!(self, Self::Projection {physical, owned: namespace, ..} if physical == name && *namespace == owned)
    }
}

pub(in crate::projection) enum InputBlock<'a> {
    Signal(&'a Block),
    History,
    Published(Published<'a>),
    Replay(&'a ProjectionSnapshot<'a>, u64),
}

#[derive(Debug)]
pub(in crate::projection) struct Relations {
    left: Table,
    right: Option<(ViewJoinKind, Table)>,
}

#[derive(Debug)]
struct Table {
    relation: Relation,
    // Only inputs used by the key, predicates or SELECT are requested.
    fields: Vec<ProjectionColumn>,
    signal: Vec<AnalyticsColumn>,
    filters: Vec<(usize, ProjectionFilter)>,
    keys: Vec<usize>,
    output: Vec<(usize, usize)>,
}

struct InputSchema<'a> {
    table: &'a ViewTable,
    relation: Relation,
    schema: ProjectionSchema,
    visible: Vec<ProjectionColumn>,
}

impl<'a> InputSchema<'a> {
    fn bind(
        table: &'a ViewTable,
        (relation, schema): (Relation, ProjectionSchema),
    ) -> TelemetryResult<Self> {
        let visible = table.projected(&schema)?;
        Ok(Self {
            table,
            relation,
            schema,
            visible,
        })
    }

    fn key(&self, name: &str) -> TelemetryResult<usize> {
        validate_name(name)?;
        self.visible
            .iter()
            .position(|field| field.name == name)
            .ok_or_else(|| invalid("unknown join key"))
    }

    fn compile(
        self,
        start: usize,
        needed: &[usize],
        keys: &[usize],
        work: NativeQueryWorkLimits,
    ) -> TelemetryResult<Table> {
        let mut fields = Vec::new();
        let mut take = |i: usize| {
            let field = &self.schema.columns[i];
            fields.iter().position(|c| c == field).unwrap_or_else(|| {
                fields.push(field.clone());
                fields.len() - 1
            })
        };
        let mut filters = Vec::new();
        let mut bytes = 0usize;
        for filter in &self.table.filters {
            validate_name(&filter.column)?;
            let i = self.schema.index(&filter.column)?;
            if matches!(
                self.schema.columns[i].kind,
                ProjectionType::AggregateFunction(_)
            ) {
                return Err(invalid("WHERE requires a scalar"));
            }
            let is_null = matches!(filter.op, ProjectionOp::IsNull | ProjectionOp::IsNotNull);
            bytes = bytes.saturating_add(filter.value.cell().bytes());
            if (filter.value != ProjectionValue::Null
                && (is_null || !filter.value.valid_for(&self.schema.columns[i])))
                || matches!(&filter.value, ProjectionValue::String(value) if value.contains('\\'))
                || bytes > work.max_control_object_bytes.min(MAX_SCHEMA)
            {
                return Err(invalid("invalid subquery predicate"));
            }
            filters.push((take(i), filter.clone()));
        }
        let mut field = |i: usize| -> TelemetryResult<usize> {
            let name = if self.table.columns.is_empty() {
                &self.visible[i].name
            } else {
                &self.table.columns[i].source
            };
            Ok(take(self.schema.index(name)?))
        };
        let mut output = Vec::new();
        for &i in needed {
            if (start..start + self.visible.len()).contains(&i) {
                output.push((field(i - start)?, i));
            }
        }
        let keys = keys
            .iter()
            .map(|&i| field(i))
            .collect::<TelemetryResult<_>>()?;
        let mut signal = Vec::new();
        if let Relation::Signal(relation) = &self.relation {
            for f in &fields {
                signal.push(
                    relation
                        .columns()
                        .iter()
                        .copied()
                        .find(|c| c.name() == f.name)
                        .ok_or_else(corrupt)?,
                );
            }
        }
        Ok(Table {
            relation: self.relation,
            fields,
            signal,
            filters,
            keys,
            output,
        })
    }
}

impl Relations {
    pub(in crate::projection) fn bind(
        view: &MaterializedView<ViewSource>,
        work: NativeQueryWorkLimits,
        mut resolve: impl FnMut(&str) -> Result<(Relation, ProjectionSchema), LokiApiError>,
    ) -> Result<(ViewPlan, ProjectionSchema, Option<Self>), LokiApiError> {
        let (left, join) = match &view.source {
            ViewSource::Tables { left, join } => (left, join),
            ViewSource::Signal(signal) => {
                let (plan, output) = view
                    .validate_source(work, signal.scalar_schema(), Some(*signal))
                    .map_err(api_error)?;
                return Ok((plan, output, None));
            }
        };
        let left = InputSchema::bind(left, resolve(&left.name)?).map_err(api_error)?;
        let mut left_keys = Vec::new();
        let mut right_keys = Vec::new();
        let right = if let Some(join) = join {
            let right =
                InputSchema::bind(&join.right, resolve(&join.right.name)?).map_err(api_error)?;
            if left.table.alias == right.table.alias
                || join.keys.is_empty()
                || join.keys.len() > MAX_COLUMNS
            {
                return Err(api_error(invalid(
                    "expected distinct table aliases and join keys",
                )));
            }
            for (a, b) in &join.keys {
                let l = left.key(a).map_err(api_error)?;
                let r = right.key(b).map_err(api_error)?;
                if matches!(left.visible[l].kind, ProjectionType::AggregateFunction(_))
                    || left.visible[l].kind != right.visible[r].kind
                    || left_keys
                        .iter()
                        .zip(&right_keys)
                        .any(|(&x, &y)| x == l && y == r)
                {
                    return Err(api_error(invalid("duplicate or incompatible join key")));
                }
                left_keys.push(l);
                right_keys.push(r);
            }
            Some((join.kind, right))
        } else {
            None
        };
        let mut schema = ProjectionSchema {
            name: view.name.clone(),
            columns: Vec::new(),
        };
        for input in std::iter::once(&left).chain(right.as_ref().map(|(_, r)| r)) {
            for col in &input.visible {
                schema.columns.push(ProjectionColumn {
                    name: format!("{}.{}", input.table.alias, col.name),
                    ..col.clone()
                });
            }
        }
        if schema.columns.len() > MAX_COLUMNS {
            return Err(api_error(invalid(
                "project fewer fields in the join inputs",
            )));
        }
        let (plan, output) = view
            .validate_source(work, schema, None)
            .map_err(api_error)?;
        let needed = Plan::bind(&plan.schema, &plan.query, work)
            .map_err(api_error)?
            .needed;
        let right = right
            .map(|(kind, table)| {
                table
                    .compile(left.visible.len(), &needed, &right_keys, work)
                    .map(|table| (kind, table))
            })
            .transpose()
            .map_err(api_error)?;
        let left = left
            .compile(0, &needed, &left_keys, work)
            .map_err(api_error)?;
        Ok((plan, output, Some(Self { left, right })))
    }

    pub(in crate::projection) fn left(&self) -> &Relation {
        &self.left.relation
    }

    pub(in crate::projection) fn uses(&self, name: &str, owned: bool) -> bool {
        self.left.relation.matches(name, owned)
            || self
                .right
                .as_ref()
                .is_some_and(|(_, r)| r.relation.matches(name, owned))
    }
}

/// One buffer for both sides of a join. A single string can borrow the
/// input bytes. Scalar keys and short tuples fit on the stack.
#[derive(Default)]
struct JoinKey {
    inline: [u8; 32],
    spill: Vec<u8>,
}

fn charge(remaining: &mut usize, bytes: usize) -> TelemetryResult<()> {
    *remaining = remaining
        .checked_sub(bytes)
        .ok_or_else(|| invalid("join dimension exceeds view byte capacity"))?;
    Ok(())
}

impl Table {
    fn matches(&self, cells: &[Cell<'_>]) -> bool {
        self.filters
            .iter()
            .all(|(i, filter)| cells[*i].matches(filter))
    }

    fn key<'a>(
        &self,
        cells: &[Cell<'a>],
        scratch: &'a mut JoinKey,
        building: Option<&mut usize>,
    ) -> TelemetryResult<Option<&'a [u8]>> {
        if let [i] = self.keys.as_slice()
            && let Cell::String(text) = cells[*i]
        {
            return Ok(Some(text.as_bytes()));
        }
        let mut width = 0usize;
        for &i in &self.keys {
            let value = cells[i];
            if value == Cell::Null {
                return Ok(None);
            }
            width = width.saturating_add(value.key_bytes());
        }
        if width <= scratch.inline.len() {
            let mut out = &mut scratch.inline[..width];
            for &i in &self.keys {
                cells[i].append_key(&mut out);
            }
            return Ok(Some(&scratch.inline[..width]));
        }
        let key = &mut scratch.spill;
        key.clear();
        if width > key.capacity() {
            // Only dimension rows can grow the buffer. A wider probe
            // cannot equal any stored key, even for a LEFT join.
            let Some(remaining) = building else {
                return Ok(None);
            };
            charge(remaining, width - key.capacity())?;
            key.try_reserve_exact(width)
                .map_err(|_| invalid("unable to reserve join key"))?;
            charge(remaining, key.capacity() - width)?;
        }
        for &i in &self.keys {
            cells[i].append_key(key);
        }
        Ok(Some(key))
    }
}

#[derive(Default)]
struct Index {
    matches: HashMap<Vec<u8>, Vec<Vec<ProjectionValue>>>,
    widest: usize,
    defaults: Vec<ProjectionValue>,
}

impl Table {
    fn index(
        &self,
        ctx: &Evaluation<'_>,
        historical: bool,
        kind: ViewJoinKind,
        key: &mut JoinKey,
        remaining: &mut usize,
    ) -> Result<Index, LokiApiError> {
        let work = ctx.work;
        let mut index = Index::default();
        if kind == ViewJoinKind::Left {
            // Empty states and strings have no separate payload.
            charge(remaining, self.output.len() * size_of::<ProjectionValue>())
                .map_err(api_error)?;
            index.defaults = self
                .output
                .iter()
                .map(|&(i, _)| self.fields[i].default_value())
                .collect();
        }
        let mut visited = 0usize;
        let mut retained = 0usize;
        self.snapshot(ctx, historical, &mut |cells| {
            if let Some(check) = ctx.check_refresh {
                check(
                    cells[..self.fields.len()]
                        .iter()
                        .map(|c| c.encoded_bytes())
                        .sum(),
                )?;
            }
            visited += 1;
            work.rows(visited).map_err(api_error)?;
            if !self.matches(cells) {
                return Ok(false);
            }
            let Some(encoded) = self.key(cells, key, Some(remaining)).map_err(api_error)? else {
                return Ok(false);
            };
            retained += 1;
            work.winners(retained).map_err(api_error)?;
            // Charge every row as a new bucket. Covers spare map and vector
            // capacity even when a key has thousands of identical matches.
            let mut bytes = encoded.len().saturating_add(8 * size_of::<Vec<u8>>());
            for &(i, _) in &self.output {
                bytes = bytes.saturating_add(cells[i].bytes());
            }
            charge(remaining, bytes).map_err(api_error)?;
            index.widest = index.widest.max(encoded.len());
            let row = self.output.iter().map(|&(i, _)| cells[i].owned()).collect();
            if let Some(rows) = index.matches.get_mut(encoded) {
                rows.push(row);
            } else {
                index.matches.insert(encoded.to_vec(), vec![row]);
            }
            Ok(false)
        })?;
        Ok(index)
    }
}

/// One evaluation context for a writer, including replay of selected groups.
pub(in crate::projection) struct Evaluation<'a> {
    pub storage: &'a Storage,
    pub store: Option<&'a DurableTelemetryStore>,
    pub tenant: &'a str,
    pub work: NativeQueryWorkLimits,
    pub check_refresh: Option<ObserveRefresh<'a>>,
    pub previous: Option<&'a ProjectionSnapshot<'a>>,
}

impl Evaluation<'_> {
    // The background worker is its own bounded lane. Never hold the single
    // foreground read permit while evaluating an entire refresh.
    pub(in crate::projection) fn reader(
        &self,
    ) -> Result<Option<SemaphorePermit<'_>>, LokiApiError> {
        if self.check_refresh.is_some() {
            Ok(None)
        } else {
            self.storage.reader().map(Some)
        }
    }
}

impl Relations {
    pub(in crate::projection) fn execute(
        &self,
        ctx: Evaluation<'_>,
        view: &MaterializedView<ViewSource>,
        plan: &ViewPlan,
        block: InputBlock<'_>,
    ) -> Result<Vec<Vec<ProjectionValue>>, LokiApiError> {
        if plan.query.limit == 0 {
            return Ok(Vec::new());
        }
        let mut work = ctx.work;
        let mut key = JoinKey::default();
        let lookup = if let Some((kind, right)) = &self.right {
            let index = right.index(
                &ctx,
                matches!(&block, InputBlock::History),
                *kind,
                &mut key,
                &mut work.max_winner_bytes,
            )?;
            Some((*kind, right, index))
        } else {
            None
        };
        let mut visited = 0usize;
        let mut expanded = 0usize;
        plan.evaluate_cells(view, work, |_, offer| {
            self.left.inserted(block, &ctx, &mut |left| {
                if let Some(check) = ctx.check_refresh {
                    check(
                        left[..self.left.fields.len()]
                            .iter()
                            .map(|c| c.encoded_bytes())
                            .sum(),
                    )?;
                }
                visited += 1;
                work.rows(visited).map_err(api_error)?;
                if !self.left.matches(left) {
                    return Ok(false);
                }
                let mut cells = [Cell::Null; MAX_COLUMNS];
                for &(i, dest) in &self.left.output {
                    cells[dest] = left[i];
                }
                let Some((kind, right, index)) = &lookup else {
                    return offer(&cells);
                };
                let matches = self
                    .left
                    .key(left, &mut key, None)
                    .map_err(api_error)?
                    .filter(|bytes| bytes.len() <= index.widest)
                    .and_then(|bytes| index.matches.get(bytes));
                let rows = match matches {
                    Some(rows) => rows.as_slice(),
                    None if *kind == ViewJoinKind::Left => std::slice::from_ref(&index.defaults),
                    None => return Ok(false),
                };
                for row in rows {
                    expanded += 1;
                    work.rows(expanded).map_err(api_error)?;
                    for ((_, dest), value) in right.output.iter().zip(row) {
                        cells[*dest] = value.cell();
                    }
                    if offer(&cells)? {
                        return Ok(true);
                    }
                }
                Ok(false)
            })
        })
    }
}

/// A live parent borrows its prebound physical-to-SELECT mapping. Direct
/// appends and backfills supply their own column order instead.
#[derive(Clone, Copy)]
pub(in crate::projection) enum Published<'a> {
    View(&'a pack::Layout, &'a Vec<Vec<ProjectionValue>>),
    Batch(&'a ProjectionBatch),
}

impl<'a> Published<'a> {
    fn index(self, name: &str) -> Option<usize> {
        match self {
            Self::Batch(batch) => batch.columns.iter().position(|c| c == name),
            Self::View(layout, _) => layout
                .schema
                .columns
                .iter()
                .position(|c| c.name == name)
                .map(|i| layout.order[i]),
        }
    }

    fn rows(self) -> &'a [Vec<ProjectionValue>] {
        match self {
            Self::Batch(batch) => &batch.rows,
            Self::View(_, rows) => rows,
        }
    }

    pub(in crate::projection) fn retained_bytes(self) -> usize {
        // Hidden sort fields can leave spare capacity in a projected row.
        // The bound layout already lives in the catalog, independent of
        // this insert. Only explicit batches retain extra column names.
        let (rows, mut bytes) = match self {
            Self::View(_, rows) => (rows, 0),
            Self::Batch(batch) => {
                let mut bytes = batch.columns.capacity().saturating_mul(size_of::<String>());
                for name in &batch.columns {
                    bytes = bytes.saturating_add(name.capacity());
                }
                (&batch.rows, bytes)
            }
        };
        bytes = bytes.saturating_add(
            rows.capacity()
                .saturating_mul(size_of::<Vec<ProjectionValue>>()),
        );
        for row in rows {
            bytes =
                bytes.saturating_add(row.capacity().saturating_mul(size_of::<ProjectionValue>()));
            for value in row {
                bytes = bytes.saturating_add(match value {
                    ProjectionValue::String(text) => text.capacity(),
                    ProjectionValue::State(state) => state.heap_bytes(),
                    _ => 0,
                });
            }
        }
        bytes
    }
}
