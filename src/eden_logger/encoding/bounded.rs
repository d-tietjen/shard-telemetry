//! The object writer lends a heap allowance until every destination owner
//! finishes borrowing the rows. Keep the logical size check independent.
//! Both limits must hold, including while building a sorted identity.
use super::*;

// The lender returns the actual number of bytes it has reserved. Cache
// that count to keep small allocations and renderer writes off the atomics.
type Resize<'a> = dyn FnMut(usize) -> Result<usize, LokiApiError> + 'a;

pub(super) struct Heap<'a> {
    used: usize,
    held: usize,
    resize: &'a mut Resize<'a>,
}

impl Heap<'_> {
    fn set_reservation(&mut self, needed: usize) -> Result<(), LokiApiError> {
        self.held = (self.resize)(needed)?;
        if self.held < needed {
            return Err(LokiApiError::unavailable(
                "logger projection grant too small",
            ));
        }
        Ok(())
    }

    fn ensure(&mut self, bytes: usize) -> Result<usize, LokiApiError> {
        let needed = self.used.checked_add(bytes).ok_or_else(too_large)?;
        if needed > self.held {
            self.set_reservation(needed)?;
        }
        Ok(needed)
    }

    fn charge(&mut self, bytes: usize) -> Result<(), LokiApiError> {
        self.used = self.ensure(bytes)?;
        Ok(())
    }
}

impl<'a> Budget<'a> {
    fn bounded(remaining: usize, resize: &'a mut Resize<'a>) -> Result<Self, LokiApiError> {
        // Keep room for the owned refusal message while unwinding a fill.
        let mut heap = Heap {
            used: 0,
            held: 0,
            resize,
        };
        heap.charge(TOO_LARGE.len())?;
        Ok(Self {
            remaining,
            heap: Some(heap),
        })
    }

    // An allocator refusal after charging a request can be temporary.
    // Keep legacy encoder errors unchanged.
    pub(super) fn allocation_failed(&self) -> LokiApiError {
        if self.heap.is_some() {
            LokiApiError::unavailable("logger allocation unavailable")
        } else {
            too_large()
        }
    }

    pub(super) fn heap(&mut self, bytes: usize) -> Result<(), LokiApiError> {
        if let Some(heap) = &mut self.heap {
            heap.charge(bytes)?;
        }
        Ok(())
    }

    pub(super) fn scratch(&mut self, attrs: &[TelemetryAttribute]) -> Result<usize, LokiApiError> {
        let Some(heap) = &mut self.heap else {
            return Ok(usize::MAX);
        };
        let bytes = crate::telemetry::attribute_sort_bytes(attrs);
        heap.ensure(bytes)?;
        Ok(bytes)
    }

    fn finish(self) -> Result<(), LokiApiError> {
        if let Some(mut heap) = self.heap
            && heap.held > heap.used
        {
            heap.set_reservation(heap.used)?;
        }
        Ok(())
    }

    pub(super) fn arc(&mut self, len: usize) -> Result<(), LokiApiError> {
        self.heap(crate::telemetry::arc_slice_bytes(len))
    }

    pub(super) fn array<T>(&mut self, count: usize) -> Result<(), LokiApiError> {
        self.heap(count.checked_mul(size_of::<T>()).ok_or_else(too_large)?)
    }

    pub(super) fn vector<T>(&mut self, count: usize) -> Result<Vec<T>, LokiApiError> {
        self.array::<T>(count)?;
        let mut values = Vec::new();
        values
            .try_reserve_exact(count)
            .map_err(|_| self.allocation_failed())?;
        Ok(values)
    }
}

struct Space<'a, 'grant> {
    left: usize,
    heap: &'a mut Heap<'grant>,
    failure: Option<LokiApiError>,
}

impl Write for Space<'_, '_> {
    fn write_str(&mut self, s: &str) -> fmt::Result {
        self.left = self.left.checked_sub(s.len()).ok_or(fmt::Error)?;
        self.heap.charge(s.len()).map_err(|error| {
            self.failure = Some(error);
            fmt::Error
        })?;
        Ok(())
    }
}

impl Message<'_, '_> {
    // Format to a counter first. Escaping, precision, padding and binary
    // display all use the same renderer as the final write.
    pub(super) fn reserve_values<'a>(
        &mut self,
        literals: usize,
        arguments: usize,
        minimum: usize,
        values: impl IntoIterator<Item = (Render, Option<&'static str>, Value<'a>)>,
    ) -> Result<(), LokiApiError> {
        let room = self
            .budget
            .remaining
            .checked_sub(minimum)
            .ok_or_else(too_large)?;
        if literals > room {
            return Err(too_large());
        }
        let capacity = if let Some(heap) = &mut self.budget.heap {
            heap.charge(literals)?;
            let mut space = Space {
                left: room - literals,
                heap,
                failure: None,
            };
            for (render, missing, value) in values {
                if write_value(&mut space, render, missing, value).is_err() {
                    return Err(space.failure.unwrap_or_else(too_large));
                }
            }
            room - space.left
        } else {
            // Non-object encoders use their existing single-pass renderer.
            literals
                .saturating_add(arguments.saturating_mul(4))
                .min(room)
        };
        self.text
            .try_reserve_exact(capacity)
            .map_err(|_| self.budget.allocation_failed())
    }
}

pub(super) enum Definitions {
    Dynamic(HashMap<&'static str, model::Declaration>),
    Fixed {
        ids: Vec<&'static str>,
        values: Vec<Option<model::Declaration>>,
    },
}

impl Definitions {
    fn fixed(batch: &Batch, budget: &mut Budget) -> Result<Self, LokiApiError> {
        let templates = || batch.records().filter_map(|row| row.template());
        let mut ids = budget.vector(templates().count())?;
        for t in templates() {
            ids.push(t.id);
        }
        ids.sort_unstable();
        ids.dedup();
        let mut values = budget.vector(ids.len())?;
        values.resize_with(ids.len(), || None);
        Ok(Self::Fixed { ids, values })
    }

    pub(super) fn get(
        &mut self,
        t: &Template,
        budget: &mut Budget,
    ) -> Result<&model::Declaration, LokiApiError> {
        match self {
            Self::Dynamic(map) => match map.entry(t.id) {
                std::collections::hash_map::Entry::Occupied(entry) => Ok(entry.into_mut()),
                std::collections::hash_map::Entry::Vacant(entry) => {
                    budget.definition(t)?;
                    Ok(entry.insert(model::declaration(t)))
                }
            },
            Self::Fixed { ids, values } => {
                let i = ids.binary_search(&t.id).expect("registered template");
                if values[i].is_none() {
                    budget.definition(t)?;
                }
                Ok(values[i].get_or_insert_with(|| model::declaration(t)))
            }
        }
    }
}

// Count by destination before constructing rows. A sorted table has a fixed
// layout, unlike tree nodes, and preserves the existing partition order.
pub(crate) fn with_bounded_rows<T>(
    router: TelemetryRouter,
    config: &EdenLoggerConfig,
    id: u128,
    input: EdenLogGroup<'_>,
    mut resize: impl FnMut(usize) -> Result<usize, LokiApiError>,
    consume: impl FnOnce(
        CompressionCohortId,
        Vec<(TopicPartition, Projection<'_>)>,
    ) -> Result<T, LokiApiError>,
) -> Result<T, LokiApiError> {
    let mut before = config.max_batch_bytes;
    if input.record_count() > before / size_of::<Row<'_>>() {
        return Err(too_large());
    }
    let mut budget = Budget::bounded(before, &mut resize)?;
    let source = SourceFields::new(input, id, &mut budget)?;
    let batch = input.batch;
    let mut definitions = Definitions::fixed(batch, &mut budget)?;
    let partitions = usize::from(router.logical_partition_count(TelemetrySignal::Logs));
    let mut routed =
        budget.vector::<(TopicPartition, Projection<'_>)>(partitions.min(input.record_count()))?;
    let route = |position: usize, trace| {
        let identity = source.at(position).0.identity.to_le_bytes();
        router.log(&config.tenant, trace, &identity)
    };
    for (position, record) in batch.records().enumerate() {
        let trace = record
            .trace_id
            .and_then(decode_hex_id)
            .and_then(|bytes| TraceId::from_bytes(bytes).ok());
        let topic = route(position, trace);
        let i = match routed.binary_search_by_key(&topic, |(t, _)| *t) {
            Ok(i) => i,
            Err(i) => {
                routed.insert(i, (topic, Projection::default()));
                i
            }
        };
        // During planning this counts rows. Reset before adding logical
        // charges for the destination slot.
        routed[i].1.charge += 1;
    }
    for (_, projection) in &mut routed {
        projection.rows = budget.vector(std::mem::take(&mut projection.charge))?;
    }
    for (position, record) in batch.records().enumerate() {
        let mut row = Row::new(
            &record,
            &source,
            &config.tenant,
            position,
            &mut definitions,
            &mut budget,
        )?;
        let topic = route(position, row.trace_id);
        let i = routed
            .binary_search_by_key(&topic, |(t, _)| *t)
            .expect("planned route");
        let projection = &mut routed[i].1;
        row.ordinal = LogicalOffset::new(projection.rows.len() as u64);
        projection.rows.push(row);
        projection.charge += before - budget.remaining;
        before = budget.remaining;
    }
    budget.finish()?;
    consume(source.cohort(), routed)
}
