//! Propagate selected insert blocks under the existing dispatch fence. Keep
//! the parent cursor committed if any later stage fails. Recovery reads exact
//! parent groups from object storage and does not invoke an earlier SELECT.

use super::publish::Cursor;
use super::*;
use crate::{DurableTelemetryStore, NativeQueryWorkLimits};
use std::cell::Cell;

const MAX_CHILD_BLOCKS: usize = 128;

pub(super) struct Flow<'a> {
    storage: &'a Storage,
    catalog: &'a Catalog,
    store: Option<&'a DurableTelemetryStore>,
    remaining: Cell<usize>,
}

impl<'a> Flow<'a> {
    pub(super) fn new(
        storage: &'a Storage,
        catalog: &'a Catalog,
        store: Option<&'a DurableTelemetryStore>,
    ) -> Self {
        Self {
            storage,
            catalog,
            store,
            remaining: Cell::new(MAX_CHILD_BLOCKS),
        }
    }

    pub(super) fn evaluation<'b>(&'b self, tenant: &'b str) -> read::Evaluation<'b> {
        read::Evaluation {
            storage: self.storage,
            store: self.store,
            tenant,
            work: self.storage.work,
            check_refresh: None,
            previous: None,
        }
    }

    /// Return a generation only for a newly selected non-empty group. A
    /// duplicate cursor must never propagate a newly evaluated JOIN.
    pub(super) fn advance(
        &self,
        view: &Bound,
        cursor: Cursor,
        rows: &[Vec<ProjectionValue>],
    ) -> Result<Option<u64>, LokiApiError> {
        let _slot = self.storage.writer()?;
        let intent = Intent::View {
            view,
            catalog: self.catalog,
            cursor,
        };
        let (version, inserted) = self
            .storage
            .publish(
                &view.definition.tenant,
                &view.layout.schema.name,
                intent,
                rows,
            )
            .map_err(api_error)?;
        self.record(view, cursor, version, inserted)?;
        Ok(inserted.then_some(version.generation))
    }

    // A lost CURRENT reply and failed confirmation leave the local cursor
    // behind. Check only failed positions, before decoding input or opening
    // a dimension that may have changed since the original SELECT.
    pub(super) fn reconcile(&self, view: &Bound, cursor: Cursor) -> Result<bool, LokiApiError> {
        let _slot = self.storage.writer()?;
        let owned = view.definition.view.owned();
        let (tier, version) = self
            .storage
            .publication_root(&view.definition.tenant, &view.layout.schema.name, owned)
            .map_err(api_error)?;
        if tier
            .projection_schema_revision
            .is_some_and(|digest| digest != view.layout.digest)
        {
            return Err(api_error(corrupt()));
        }
        let positions = tier.view_positions.as_deref();
        view.definition
            .check_cursor(version.generation, positions)
            .map_err(api_error)?;
        let selected = positions
            .and_then(|map| map.get(&view.definition.id))
            .unwrap_or(&view.definition.start);
        let next = *selected
            .get(cursor.partition)
            .ok_or_else(|| api_error(corrupt()))?;
        if next == cursor.first {
            return Ok(false);
        }
        if next != cursor.next {
            return Err(api_error(corrupt()));
        }
        // The committed group already belongs to the parent. Children catch
        // up from that exact group in retry_selected, never from new rows.
        self.record(view, cursor, version, true)?;
        Ok(true)
    }

    fn record(
        &self,
        view: &Bound,
        cursor: Cursor,
        version: ProjectionVersion,
        observe: bool,
    ) -> Result<(), LokiApiError> {
        if observe && !view.definition.view.owned() {
            self.catalog.observed(
                &view.definition.tenant,
                &view.layout.schema.name,
                false,
                version,
            )?;
        }
        let mut progress = view.progress()?;
        progress.next[cursor.partition] = cursor.next;
        progress.target = version;
        progress.errors.remove(&cursor.partition);
        Ok(())
    }

    pub(super) fn forward(
        &self,
        tenant: &str,
        physical: &str,
        owned: bool,
        generation: u64,
        batch: read::Published<'_>,
    ) -> Result<(), LokiApiError> {
        self.children(
            tenant,
            physical,
            owned,
            generation,
            batch,
            self.storage.work,
        )
    }

    fn children(
        &self,
        tenant: &str,
        physical: &str,
        owned: bool,
        generation: u64,
        batch: read::Published<'_>,
        mut work: NativeQueryWorkLimits,
    ) -> Result<(), LokiApiError> {
        let mut children = self.catalog.children(tenant, physical, owned).peekable();
        if children.peek().is_none() {
            return Ok(());
        }
        work.max_winner_bytes = work.max_winner_bytes.saturating_sub(batch.retained_bytes());
        let mut failure = None;
        for child in children {
            let input = Some(read::InputBlock::Published(batch));
            if let Err(error) = self.apply(child, generation, input, work) {
                failure.get_or_insert(error);
            }
        }
        failure.map_or(Ok(()), Err)
    }

    fn apply(
        &self,
        child: &Bound,
        generation: u64,
        input: Option<read::InputBlock<'_>>,
        work: NativeQueryWorkLimits,
    ) -> Result<(), LokiApiError> {
        let (position, failed) = child.position(0)?;
        if position >= generation {
            return Ok(());
        }
        let tenant = &child.definition.tenant;
        let publish = || -> Result<_, LokiApiError> {
            if position.checked_add(1) != Some(generation) {
                return Err(LokiApiError::backend_unavailable(
                    "waiting for an earlier parent group",
                ));
            }
            self.remaining
                .set(self.remaining.get().checked_sub(1).ok_or_else(|| {
                    LokiApiError::backend_unavailable("chain work limit reached, retry to continue")
                })?);
            let cursor = Cursor {
                partition: 0,
                first: position,
                next: generation,
            };
            if failed && self.reconcile(child, cursor)? {
                return Ok((None, Vec::new()));
            }
            let rows = if let Some(input) = input {
                child.evaluate(
                    read::Evaluation {
                        work,
                        ..self.evaluation(tenant)
                    },
                    input,
                )?
            } else {
                // A rewrite moves the selected generation without inserting rows.
                Vec::new()
            };
            let selected = self.advance(child, cursor, &rows)?;
            Ok((selected, rows))
        };
        match publish() {
            Ok((Some(next), rows)) => self.children(
                tenant,
                &child.layout.schema.name,
                child.definition.view.owned(),
                next,
                read::Published::View(&child.layout, &rows),
                work,
            ),
            Ok((None, _)) => Ok(()),
            Err(error) => {
                self.storage.mark_failed(child, 0, &error.to_string())?;
                Err(LokiApiError::backend_unavailable(format!(
                    "parent committed but materialized view {} failed at generation {generation}: {error}",
                    child.definition.view.name
                )))
            }
        }
    }
}

impl Storage {
    #[cfg(test)]
    pub(crate) fn append(
        &self,
        tenant: &str,
        name: &str,
        expected: u64,
        batch: &ProjectionBatch,
    ) -> Result<ProjectionVersion, LokiApiError> {
        self.append_with_store(None, tenant, name, expected, batch)
    }

    pub(crate) fn append_with_store(
        &self,
        store: Option<&DurableTelemetryStore>,
        tenant: &str,
        name: &str,
        expected: u64,
        batch: &ProjectionBatch,
    ) -> Result<ProjectionVersion, LokiApiError> {
        let catalog = self.views.check_target(tenant, name)?;
        let related = catalog.views.iter().any(|v| {
            v.task.is_none()
                && v.definition.tenant == tenant
                && v.relations.as_ref().is_some_and(|r| r.uses(name, false))
        });
        let _serial = if related {
            Some(self.views.applying.lock().map_err(poisoned)?)
        } else {
            None
        };
        let (version, inserted) = {
            let _slot = self.writer()?;
            let result = self
                .publish(
                    tenant,
                    name,
                    Intent::Manual(expected, &batch.columns),
                    &batch.rows,
                )
                .map_err(api_error)?;
            catalog.observed(tenant, name, false, result.0)?;
            result
        };
        if inserted && related {
            Flow::new(self, &catalog, store).forward(
                tenant,
                name,
                false,
                version.generation,
                read::Published::Batch(batch),
            )?;
        }
        Ok(version)
    }

    pub(crate) fn retry_chains(
        &self,
        store: Option<&DurableTelemetryStore>,
        allowance: usize,
    ) -> Result<usize, LokiApiError> {
        let catalog = self.views.read()?;
        if !catalog
            .views
            .iter()
            .any(|v| v.task.is_none() && v.definition.view.source.topic().is_none())
        {
            return Ok(0);
        }
        let _serial = self.views.applying.lock().map_err(poisoned)?;
        self.retry_selected(&catalog, store, allowance, |_| true)
    }

    pub(super) fn retry_selected(
        &self,
        catalog: &Catalog,
        store: Option<&DurableTelemetryStore>,
        allowance: usize,
        selected: impl Fn(&Bound) -> bool,
    ) -> Result<usize, LokiApiError> {
        let views = catalog
            .views
            .iter()
            .filter(|v| v.task.is_none() && selected(v))
            .filter_map(|child| match child.relations.as_ref()?.left() {
                read::Relation::Projection {
                    physical, owned, ..
                } => Some((child, physical, *owned)),
                read::Relation::Signal(_) => None,
            });
        let flow = Flow::new(self, catalog, store);
        flow.remaining.set(allowance);
        let mut failure = None;
        for (child, physical, owned) in views {
            let tenant = &child.definition.tenant;
            // Both retry callers hold views.applying. Keep the same parent
            // snapshot through every group read under that rewrite fence.
            let snapshot = match self.open_physical(tenant, physical, owned, None) {
                Ok(snapshot) => snapshot,
                Err(error) => {
                    // A discovery error does not prove that any insert is
                    // missing. Keep the last real delivery result intact.
                    failure.get_or_insert(error);
                    continue;
                }
            };
            let end = snapshot.version().generation;
            let mut position = child.progress()?.next[0];
            if position > end
                || snapshot
                    .tier
                    .view_rewrite_generation
                    .is_some_and(|g| position.saturating_add(1) < g)
            {
                let message = "exact parent insert group unavailable";
                self.mark_failed(child, 0, message)?;
                failure.get_or_insert_with(|| LokiApiError::backend_unavailable(message));
                continue;
            }
            while position < end {
                let generation = position + 1;
                let input = (snapshot.tier.view_rewrite_generation != Some(generation))
                    .then_some(read::InputBlock::Replay(&snapshot, generation));
                if let Err(error) = flow.apply(child, generation, input, self.work) {
                    failure.get_or_insert(error);
                    break;
                }
                position = generation;
            }
        }
        failure.map_or(Ok(allowance - flow.remaining.get()), Err)
    }

    pub(super) fn skip_rewrite(
        &self,
        catalog: &Catalog,
        view: &Bound,
        generation: u64,
    ) -> Result<(), LokiApiError> {
        let flow = Flow::new(self, catalog, None);
        let mut failure = None;
        for child in catalog.children(&view.definition.tenant, &view.layout.schema.name, true) {
            if let Err(error) = flow.apply(child, generation, None, self.work) {
                failure.get_or_insert(error);
            }
        }
        failure.map_or(Ok(()), Err)
    }
}
