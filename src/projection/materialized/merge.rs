//! Consolidate a pinned generation without holding the writer during its scan.
//! Dispatch can keep publishing. A changed CURRENT makes the merge retryable.

use super::*;

fn admit(lock: &Mutex<()>) -> Result<MutexGuard<'_, ()>, LokiApiError> {
    lock.try_lock().map_err(|error| match error {
        std::sync::TryLockError::Poisoned(error) => poisoned(error),
        std::sync::TryLockError::WouldBlock => {
            LokiApiError::too_many_requests("view publication in progress, retry OPTIMIZE")
        }
    })
}

fn changed() -> LokiApiError {
    LokiApiError::backend_unavailable("view changed during consolidation, retry OPTIMIZE")
}

impl Storage {
    pub(crate) fn optimize_view(
        &self,
        tenant: &str,
        name: &str,
    ) -> Result<ProjectionVersion, LokiApiError> {
        let _merge = admit(&self.views.merging)?;
        let catalog = self.views.read()?;
        let view = catalog
            .find(tenant, name)
            .ok_or_else(|| api_error(invalid("unknown materialized view")))?;
        let (ViewTarget::SummingMergeTree { order_by }
        | ViewTarget::AggregatingMergeTree { order_by }) = &view.definition.view.target
        else {
            return Err(api_error(invalid(
                "OPTIMIZE requires an owned SummingMergeTree or AggregatingMergeTree view",
            )));
        };
        let mut target = self.open_physical(tenant, &view.layout.schema.name, true, None)?;
        target.tier.view_cleanup = view.cleanup();
        let old = target.version();
        let positions = target
            .tier
            .view_positions
            .as_ref()
            .and_then(|map| map.get(&view.definition.id));
        {
            let mut progress = view.progress()?;
            let previous = progress.target;
            if previous != old {
                // A lost CAS reply followed by a failed readback leaves only
                // the durable rewrite. An append changes the source cursor.
                // An empty rewrite anchors at its own generation, a nonempty
                // one at the predecessor of the single replacement part.
                let base = if old.rows == 0 {
                    old.generation
                } else {
                    previous.generation
                };
                if previous.generation.checked_add(1) != Some(old.generation)
                    || previous.rows == 0
                    || old.rows > previous.rows
                    || positions != Some(&progress.next)
                    || target.tier.view_base_generation != Some(base)
                {
                    return Err(changed());
                }
                // The prior attempt stopped before forwarding the cursor.
                // Hold the same dispatch fence as a normal rewrite, without
                // keeping a parent progress lock during child publication.
                let _serial = admit(&self.views.applying)?;
                progress.target = old;
                drop(progress);
                self.skip_rewrite(&catalog, view, old.generation)?;
                return Ok(old);
            }
        }
        if old.rows == 0 {
            if target.tier.pending_view_cleanup() {
                // Revalidate the root before giving up the writer slot.
                // A cancelled result has no next part to rewrite. Explicit
                // OPTIMIZE still retries cleanup once its old readers leave.
                let _serial = admit(&self.views.applying)?;
                let _slot = self.writer()?;
                target.tier.confirm_empty_view().map_err(api_error)?;
                drop(_slot);
                drop(_serial);
                target.tier.reclaim_retired_objects().map_err(api_error)?;
            }
            return Ok(old);
        }
        let columns = target
            .schema()
            .columns
            .iter()
            .map(|c| {
                if order_by.contains(&c.name) {
                    ViewColumn::key(&c.name)
                } else if let ProjectionType::AggregateFunction(signature) = c.kind {
                    ViewColumn::merge(signature.function(), &c.name, &c.name)
                } else {
                    ViewColumn::sum(&c.name, &c.name)
                }
            })
            .collect();
        let order_by = order_by
            .iter()
            .map(|key| ProjectionOrder {
                column: key.clone(),
                descending: false,
                nulls_first: false,
            })
            .collect();
        let query = ProjectionAggregate {
            columns,
            order_by,
            ..Default::default()
        };
        let (result, retired) = target.consolidate(&query)?;
        if result.columns != target.schema().columns || target.digest != view.layout.digest {
            return Err(api_error(corrupt()));
        }
        // Consolidation emits physical order. Reuse the trigger's mapping
        // when it matches. A reordered SELECT needs only an identity map.
        let physical;
        let width = result.columns.len();
        let layout = if view.layout.order.iter().copied().eq(0..width) {
            &view.layout
        } else {
            physical = pack::Layout {
                schema: target.schema,
                digest: target.digest,
                order: (0..width).collect(),
            };
            &physical
        };
        drop(result.columns);
        drop(query);
        let next = ProjectionVersion {
            generation: old
                .generation
                .checked_add(1)
                .ok_or_else(|| api_error(corrupt()))?,
            rows: result.rows.len() as u64,
        };
        let _serial = admit(&self.views.applying)?;
        let _slot = self.writer()?;
        {
            let progress = view.progress()?;
            if progress.target != old || positions != Some(&progress.next) {
                return Err(changed());
            }
        }
        for child in catalog.children(tenant, &view.layout.schema.name, true) {
            if child.progress()?.next[0] != old.generation {
                return Err(LokiApiError::backend_unavailable(
                    "catch up dependent views before rewriting their input",
                ));
            }
        }
        let staged = pack::stage(
            self,
            layout,
            &result.rows,
            ProjectionVersion {
                generation: old.generation,
                rows: 0,
            },
            target.tier.root().next_block_id,
        )
        .map_err(api_error)?;
        drop(result.rows);
        let (source, _files) = staged.unzip();
        let mut selected = target
            .tier
            .replace_view_rows(source, retired)
            .map_err(api_error)?;
        // The staging filenames belong to the writer permit.
        drop(_files);
        view.progress()?.target = next;
        // Children acquire their own writer permits under the dispatch fence.
        drop(_slot);
        let forwarded = self.skip_rewrite(&catalog, view, next.generation);
        drop(_serial);
        selected.reclaim_after_selection();
        forwarded?;
        Ok(next)
    }
}
