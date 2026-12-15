//! Publish exactly one partition block at a time. Distinct views can succeed
//! independently, including when their target happens to be shared.

use super::rows::Block;
use super::*;
use std::collections::BTreeMap;

impl Definition {
    /// A refresh or owned consolidation has one cursor, including when
    /// the result is empty. Only a new target can start at activation.
    /// Independent TO triggers can share a physical target.
    pub(super) fn check_cursor(
        &self,
        generation: u64,
        positions: Option<&BTreeMap<String, Vec<u64>>>,
    ) -> TelemetryResult<()> {
        if (self.refresh.is_some() || self.view.consolidates())
            && (generation != 0 || positions.is_some())
            && positions.is_none_or(|map| map.len() != 1 || !map.contains_key(&self.id))
        {
            return Err(corrupt());
        }
        Ok(())
    }
}

impl Bound {
    pub(super) fn position(&self, partition: usize) -> Result<(u64, bool), LokiApiError> {
        let state = self.progress()?;
        let next = *state
            .next
            .get(partition)
            .ok_or_else(|| api_error(corrupt()))?;
        Ok((next, state.errors.contains_key(&partition)))
    }
}

#[derive(Clone, Copy)]
pub(in crate::projection) struct Cursor {
    pub(super) partition: usize,
    pub(super) first: u64,
    pub(super) next: u64,
}

pub(in crate::projection) enum Intent<'a> {
    Manual(u64, &'a [String]),
    Backfill(Option<&'a Bound>, &'a [String]),
    Populate(&'a Bound),
    View {
        view: &'a Bound,
        catalog: &'a Catalog,
        cursor: Cursor,
    },
}

impl Intent<'_> {
    pub(in crate::projection) fn owned(&self) -> bool {
        match self {
            Self::View { view, .. } | Self::Populate(view) => view.definition.view.owned(),
            Self::Backfill(view, _) => view.is_some_and(|v| v.definition.view.owned()),
            Self::Manual(..) => false,
        }
    }

    pub(in crate::projection) fn advance(
        &self,
        positions: &mut Option<Arc<BTreeMap<String, Vec<u64>>>>,
        previous: ProjectionVersion,
    ) -> TelemetryResult<bool> {
        let (view, catalog, cursor) = match self {
            Self::Backfill(view, _) => {
                if let Some(view) = view
                    && view.definition.view.owned()
                {
                    view.definition
                        .check_cursor(previous.generation, positions.as_deref())?;
                    Arc::make_mut(positions.get_or_insert_with(Default::default))
                        .entry(view.definition.id.clone())
                        .or_insert_with(|| view.definition.start.clone());
                }
                return Ok(true);
            }
            Self::Populate(view) => {
                if previous != ProjectionVersion::default() || positions.is_some() || !self.owned()
                {
                    return Err(invalid("POPULATE requires a fresh owned target"));
                }
                *positions = Some(Arc::new(BTreeMap::from([(
                    view.definition.id.clone(),
                    view.definition.start.clone(),
                )])));
                return Ok(true);
            }
            Self::Manual(generation, _) if *generation == previous.generation => return Ok(true),
            Self::Manual(..) => {
                return Err(invalid(format!(
                    "projection generation changed to {}",
                    previous.generation
                )));
            }
            Self::View {
                view,
                catalog,
                cursor,
            } => (view, catalog, cursor),
        };
        view.definition
            .check_cursor(previous.generation, positions.as_deref())?;
        let positions = Arc::make_mut(positions.get_or_insert_with(Default::default));
        if !view.definition.view.consolidates() {
            positions.retain(|id, _| catalog.owns_cursor(id));
        }
        // Existing cursors borrow their key. Allocate it only once.
        let next = if let Some(next) = positions.get_mut(&view.definition.id) {
            next
        } else {
            positions
                .entry(view.definition.id.clone())
                .or_insert_with(|| view.definition.start.clone())
        };
        let offset = next.get_mut(cursor.partition).ok_or_else(corrupt)?;
        if *offset >= cursor.next {
            return Ok(false);
        }
        if *offset != cursor.first {
            return Err(invalid(
                "source block disagrees with materialized view position",
            ));
        }
        *offset = cursor.next;
        Ok(true)
    }
}

/// Hold DDL stable across the actual source append. Never allocate a second
/// payload or inspect any rows if the signal has no active consumers.
pub(crate) struct Dispatch<'a> {
    storage: &'a Storage,
    store: Option<&'a crate::DurableTelemetryStore>,
    partition: TopicPartition,
    catalog: RwLockReadGuard<'a, Catalog>,
    serial: Option<MutexGuard<'a, ()>>,
}

impl Storage {
    pub(crate) fn dispatch(&self, partition: TopicPartition) -> Result<Dispatch<'_>, LokiApiError> {
        let catalog = self.views.read()?;
        let active = catalog.views.iter().any(|v| {
            v.task.is_none() && v.definition.view.source.topic() == Some(partition.topic_id)
        });
        let serial = if active {
            Some(self.views.applying.lock().map_err(poisoned)?)
        } else {
            None
        };
        Ok(Dispatch {
            storage: self,
            store: None,
            partition,
            catalog,
            serial,
        })
    }

    // Errors are advisory. An outage can also prevent persisting this marker,
    // in which case WAL recovery still starts at the last selected cursor.
    // A stale marker cannot turn a successfully advanced target into an error.
    pub(super) fn load_view_errors(
        &self,
        id: &str,
        next: &[u64],
    ) -> Result<BTreeMap<usize, String>, LokiApiError> {
        let key = format!("catalog/materialized-v1/errors/{id}");
        let mut errors = BTreeMap::new();
        if self.objects.head(&key).map_err(api_error)?.is_some() {
            let body = self
                .objects
                .get(&key, self.work.max_control_object_bytes as u64)
                .map_err(api_error)?;
            let entries: Vec<(usize, u64, String)> =
                serde_json::from_slice(&body).map_err(|_| api_error(corrupt()))?;
            for (partition, offset, message) in entries {
                if next.get(partition) == Some(&offset) {
                    errors.insert(partition, message);
                }
            }
        }
        Ok(errors)
    }

    pub(super) fn mark_failed(
        &self,
        view: &Bound,
        partition: usize,
        message: &str,
    ) -> Result<(), LokiApiError> {
        let state = &mut *view.progress()?;
        let offset = state.next[partition];
        let message = format!(
            "partition {partition} at {offset}: {}",
            message.chars().take(256).collect::<String>()
        );
        if state.errors.get(&partition) == Some(&message) {
            return Ok(());
        }
        state.errors.insert(partition, message);
        let key = format!("catalog/materialized-v1/errors/{}", view.definition.id);
        let entries = state
            .errors
            .iter()
            .map(|(&i, error)| (i, state.next[i], error))
            .collect::<Vec<_>>();
        if let Ok(body) = serde_json::to_vec(&entries)
            && body.len() <= self.work.max_control_object_bytes
            && let Ok(current) = self.objects.head(&key)
        {
            let _ = self.objects.compare_and_swap(
                &key,
                current.as_ref().map(|meta| meta.version_token.as_str()),
                &body,
            );
        }
        Ok(())
    }
}

impl<'a> Dispatch<'a> {
    pub(crate) fn with_store(mut self, store: &'a crate::DurableTelemetryStore) -> Self {
        self.store = Some(store);
        self
    }

    pub(crate) fn active(&self) -> bool {
        self.serial.is_some()
    }

    fn views(&self) -> impl Iterator<Item = &Bound> {
        self.catalog.views.iter().filter(|v| {
            v.task.is_none() && v.definition.view.source.topic() == Some(self.partition.topic_id)
        })
    }

    fn index(&self) -> usize {
        self.partition.partition_id.get() as usize
    }

    /// Replay walks forward once under the same dispatch guard. A view
    /// still at an attempted offset must wait for the next retry.
    pub(crate) fn next_from(&self, floor: u64) -> Result<Option<u64>, LokiApiError> {
        self.views().try_fold(None, |minimum: Option<u64>, view| {
            let next = *view
                .progress()?
                .next
                .get(self.index())
                .ok_or_else(|| api_error(corrupt()))?;
            Ok(if next < floor {
                minimum
            } else {
                Some(minimum.map_or(next, |previous| previous.min(next)))
            })
        })
    }

    pub(crate) fn unavailable(&self, next: u64, reason: &str) -> LokiApiError {
        for view in self.views() {
            if view
                .progress()
                .is_ok_and(|state| state.next.get(self.index()) == Some(&next))
            {
                let _ = self.storage.mark_failed(view, self.index(), reason);
            }
        }
        LokiApiError::backend_unavailable(format!(
            "materialized view behind at source offset {next}: {reason}"
        ))
    }

    // A matching retry receipt can arrive after the parent CURRENT was
    // selected and before any child could publish. Keep both guards and
    // resume only the graph reachable from this tenant's left signal.
    pub(crate) fn receipt(
        &self,
        ack: NativePartitionAck,
        bytes: &[u8],
    ) -> Result<(), LokiApiError> {
        let envelope = TelemetryEnvelope::decode_view(bytes)
            .map_err(|_| self.unavailable(ack.first_offset, "invalid source envelope"))?;
        self.apply(ack, envelope.tenant, envelope.item_count, envelope.payload)?;
        if !self
            .catalog
            .views
            .iter()
            .any(|v| v.task.is_none() && v.definition.view.source.topic().is_none())
        {
            return Ok(());
        }
        let mut pending = self
            .views()
            .filter(|view| view.definition.tenant == envelope.tenant)
            .collect::<Vec<_>>();
        let mut selected = std::collections::BTreeSet::new();
        while let Some(parent) = pending.pop() {
            for child in self.catalog.children(
                envelope.tenant,
                &parent.layout.schema.name,
                parent.definition.view.owned(),
            ) {
                if selected.insert(child.definition.id.as_str()) {
                    pending.push(child);
                }
            }
        }
        self.storage
            .retry_selected(&self.catalog, self.store, 128, |child| {
                selected.contains(child.definition.id.as_str())
            })?;
        Ok(())
    }

    pub(crate) fn encoded(
        &self,
        ack: NativePartitionAck,
        bytes: &[u8],
    ) -> Result<(), LokiApiError> {
        let envelope = TelemetryEnvelope::decode_view(bytes)
            .map_err(|_| self.unavailable(ack.first_offset, "invalid source envelope"))?;
        self.apply(ack, envelope.tenant, envelope.item_count, envelope.payload)
    }

    pub(crate) fn apply(
        &self,
        ack: NativePartitionAck,
        tenant: &str,
        count: u32,
        payload: &[u8],
    ) -> Result<(), LokiApiError> {
        self.apply_block::<false>(ack, tenant, count, payload)
    }

    pub(crate) fn replay(
        &self,
        ack: NativePartitionAck,
        envelope: &TelemetryEnvelope,
    ) -> Result<(), LokiApiError> {
        self.apply_block::<true>(
            ack,
            &envelope.tenant,
            envelope.item_count,
            &envelope.payload,
        )
    }

    fn apply_block<const REPLAY: bool>(
        &self,
        ack: NativePartitionAck,
        tenant: &str,
        count: u32,
        payload: &[u8],
    ) -> Result<(), LokiApiError> {
        if ack.topic_partition != self.partition
            || count == 0
            || ack.last_offset.checked_add(1).is_none()
            || ack.first_offset.checked_add(u64::from(count)) != ack.last_offset.checked_add(1)
        {
            return Err(self.unavailable(ack.first_offset, "invalid source block range"));
        }
        let flow = chain::Flow::new(self.storage, &self.catalog, self.store);
        let cursor = Cursor {
            partition: self.index(),
            first: ack.first_offset,
            next: ack.last_offset + 1,
        };
        let mut decoded = None;
        let mut failure = None;
        for view in self.views() {
            let (position, failed) = view.position(self.index())?;
            if position > ack.last_offset || (REPLAY && position != ack.first_offset) {
                continue;
            }
            let matching = view.definition.tenant == tenant;
            let mut publish = || -> Result<_, LokiApiError> {
                if position != ack.first_offset {
                    return Err(LokiApiError::backend_unavailable(
                        "waiting for an earlier source block",
                    ));
                }
                if failed && flow.reconcile(view, cursor)? {
                    return Ok((Vec::new(), None));
                }
                let rows = if matching {
                    let block = decoded.get_or_insert_with(|| {
                        Block::decode(tenant, ack, count, payload, self.storage.work)
                    });
                    let block = block
                        .as_ref()
                        .map_err(|error| LokiApiError::internal(error.to_string()))?;
                    view.evaluate(flow.evaluation(tenant), read::InputBlock::Signal(block))?
                } else {
                    // A physical partition can interleave tenants. Advance only
                    // the cursor, without exposing the other tenant's payload.
                    Vec::new()
                };
                let generation = flow.advance(view, cursor, &rows)?;
                Ok((rows, generation))
            };
            match publish() {
                Ok((rows, Some(generation))) => {
                    if let Err(error) = flow.forward(
                        tenant,
                        &view.layout.schema.name,
                        view.definition.view.owned(),
                        generation,
                        read::Published::View(&view.layout, &rows),
                    ) {
                        failure.get_or_insert(error);
                    }
                }
                Ok((_, None)) => {}
                Err(error) => {
                    self.storage
                        .mark_failed(view, self.index(), &error.to_string())?;
                    // A live append reports only its tenant's failures.
                    // Recovery also owns cursor-only writes for other tenants.
                    if (matching || REPLAY) && failure.is_none() {
                        failure = Some(LokiApiError::backend_unavailable(format!(
                            "source committed but materialized view {} failed: {error}",
                            view.definition.view.name
                        )));
                    }
                }
            }
        }
        failure.map_or(Ok(()), Err)
    }
}
