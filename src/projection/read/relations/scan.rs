//! Read the required fields of one signal block, one inserted target group,
//! or a complete dimension. Replay locates its exact group in the pinned root.

use super::*;

type Offer<'a> = dyn FnMut(&[Cell<'_>]) -> Result<bool, LokiApiError> + 'a;

impl Table {
    fn signal_row(&self, row: &AnalyticsRow, offer: &mut Offer<'_>) -> Result<bool, LokiApiError> {
        let mut cells = [Cell::Null; MAX_COLUMNS];
        for (i, field) in self.signal.iter().enumerate() {
            cells[i] = field.projected_cell(row, self.fields[i].kind);
        }
        offer(&cells)
    }

    pub(super) fn inserted(
        &self,
        block: InputBlock<'_>,
        ctx: &Evaluation<'_>,
        offer: &mut Offer<'_>,
    ) -> Result<(), LokiApiError> {
        match block {
            InputBlock::History => self.snapshot(ctx, true, offer),
            InputBlock::Signal(block) => {
                let Relation::Signal(relation) = self.relation else {
                    return Err(api_error(corrupt()));
                };
                block.visit(relation, &self.signal, |row| self.signal_row(&row, offer))
            }
            InputBlock::Published(batch) => {
                let mut indices = [0; MAX_COLUMNS];
                for (i, field) in self.fields.iter().enumerate() {
                    indices[i] = batch
                        .index(&field.name)
                        .ok_or_else(|| api_error(corrupt()))?;
                }
                for row in batch.rows() {
                    let mut cells = [Cell::Null; MAX_COLUMNS];
                    for i in 0..self.fields.len() {
                        cells[i] = row[indices[i]].cell();
                    }
                    if offer(&cells)? {
                        break;
                    }
                }
                Ok(())
            }
            InputBlock::Replay(snapshot, generation) => {
                let _slot = ctx.reader()?;
                self.scan(snapshot, Some(generation), offer)
            }
        }
    }

    pub(super) fn snapshot(
        &self,
        ctx: &Evaluation<'_>,
        historical: bool,
        offer: &mut Offer<'_>,
    ) -> Result<(), LokiApiError> {
        let _slot = ctx.reader()?;
        let (tenant, storage) = (ctx.tenant, ctx.storage);
        match &self.relation {
            Relation::Projection {
                physical,
                owned,
                summing,
            } => {
                if *owned
                    && let Some(previous) = ctx.previous
                    && previous.schema.name == *physical
                {
                    return self.scan(previous, None, offer);
                }
                // Historical reads allow writes during the scan. Unlike live
                // dispatch they need a lease across a concurrent consolidation.
                let snapshot =
                    storage.pin_physical(tenant, physical, *owned, None, historical && *summing)?;
                self.scan(&snapshot, None, offer)
            }
            Relation::Signal(signal) => {
                let store = ctx.store.ok_or_else(|| api_error(corrupt()))?;
                let end = store.materialized_positions(signal.topic(), true)?;
                storage.visit_history(store, tenant, *signal, &self.signal, &end, &mut |row| {
                    self.signal_row(row, offer)
                })
            }
        }
    }

    fn scan(
        &self,
        snapshot: &ProjectionSnapshot<'_>,
        generation: Option<u64>,
        offer: &mut Offer<'_>,
    ) -> Result<(), LokiApiError> {
        let mut needed = Vec::with_capacity(self.fields.len());
        for field in &self.fields {
            let i = snapshot.schema.index(&field.name).map_err(api_error)?;
            if snapshot.schema.columns[i] != *field {
                return Err(api_error(corrupt()));
            }
            needed.push(i);
        }
        let mut sorted = needed.clone();
        sorted.sort_unstable();
        let plan = Plan {
            width: 0,
            retained: Vec::new(),
            needed: sorted,
            filters: Vec::new(),
            order: Vec::new(),
            limit: 0,
        };
        let mut failure = None;
        let mut visit = |_: u64, raw: &[Cell<'_>]| {
            let mut cells = [Cell::Null; MAX_COLUMNS];
            for (i, &position) in needed.iter().enumerate() {
                cells[i] = raw[position];
            }
            match offer(&cells) {
                Ok(done) => Ok(done),
                Err(error) => {
                    failure = Some(error);
                    Ok(true)
                }
            }
        };
        if let Some(generation) = generation {
            snapshot
                .visit_insert(generation, &plan, &mut visit)
                .map_err(api_error)?;
        } else {
            snapshot.visit(&plan, visit).map_err(api_error)?;
        }
        failure.map_or(Ok(()), Err)
    }
}

impl ProjectionSnapshot<'_> {
    fn visit_insert(
        &self,
        generation: u64,
        plan: &Plan<'_>,
        offer: &mut impl FnMut(u64, &[Cell<'_>]) -> TelemetryResult<bool>,
    ) -> TelemetryResult<()> {
        let pages = &self.tier.root().pages;
        let i = pages.partition_point(|page| page.last_group_sequence < generation);
        let reference = pages.get(i).ok_or_else(corrupt)?;
        let page = if i + 1 == pages.len() {
            Arc::clone(self.tail.as_ref().ok_or_else(corrupt)?)
        } else {
            self.tier
                .load_page_cached(reference, &self.storage.control)?
        };
        let entry = page
            .groups
            .iter()
            .find(|entry| entry.group_sequence == generation)
            .ok_or_else(corrupt)?;
        if entry.checkpoint.next_placement_sequence != generation
            || entry.last_offset.checked_add(1) != Some(entry.checkpoint.next_offset)
            || entry.checkpoint.next_offset > self.version.rows
        {
            return Err(corrupt());
        }
        let mut scratch = Scratch::new()?;
        scratch.check()?;
        self.group(entry, plan, &mut |_, _| Ok(()), offer, &mut scratch)?;
        Ok(())
    }
}
