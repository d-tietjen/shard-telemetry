//! Scheduled SELECTs operate on retained rows, never on the insert path.
//! Hold a shared catalog fence to keep source and target identities stable.
//! Ordinary ingestion can advance during evaluation. The only publication
//! point is the replacement target's conditional CURRENT switch.

use super::*;
use crate::DurableTelemetryStore;
use std::sync::atomic::AtomicBool;
use std::time::{SystemTime, UNIX_EPOCH};

mod schedule;
pub use schedule::{RefreshEvery, RefreshSchedule};
mod task;
pub(super) use task::Task;

pub(super) fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

impl Storage {
    /// Run at most one ready task. Rotate the starting position to keep a
    /// slow, overdue view from starving other schedules. A zero deadline
    /// asks the worker to look for more work before parking.
    pub(crate) fn run_refresh(
        &self,
        store: &DurableTelemetryStore,
        cursor: &mut usize,
        stop: &AtomicBool,
    ) -> Result<Option<u64>, LokiApiError> {
        let catalog = self.views.read()?;
        let mut deadline = None;
        let at = now();
        let count = catalog.views.len();
        for step in 0..count {
            let index = (*cursor + step) % count;
            let view = &catalog.views[index];
            let (Some(task), Some(schedule)) = (&view.task, &view.definition.refresh) else {
                continue;
            };
            if let Some(due) = task.start(at, schedule.every)? {
                deadline = Some(deadline.map_or(due, |next: u64| next.min(due)));
                continue;
            }
            *cursor = index + 1;
            let result = self.replace_selection(store, view, task, stop, at);
            match result {
                Ok(version) => task.finish(Ok(version))?,
                Err(error) => {
                    let message = error.to_string().chars().take(256).collect::<String>();
                    let recorded = self.mark_failed(view, 0, &message);
                    task.finish(Err(message))?;
                    recorded?;
                }
            }
            return Ok(Some(0));
        }
        Ok(deadline)
    }

    fn replace_selection(
        &self,
        store: &DurableTelemetryStore,
        view: &Bound,
        task: &Task,
        stop: &AtomicBool,
        at: u64,
    ) -> Result<ProjectionVersion, LokiApiError> {
        let check = || task.check(stop).map_err(api_error);
        check()?;
        let tenant = &view.definition.tenant;
        let query = &view.definition.view;
        // OPTIMIZE and refresh share the single full-result allowance.
        // Acquire it before discovery or scan, leaving the foreground reader
        // and source dispatch free while a background GET is stalled.
        let work = self.views.merging.try_lock().map_err(|err| match err {
            std::sync::TryLockError::Poisoned(err) => poisoned(err),
            std::sync::TryLockError::WouldBlock => {
                LokiApiError::too_many_requests("view replacement capacity in use")
            }
        })?;
        let mut target = self.pin_physical(tenant, &view.layout.schema.name, true, None, false)?;
        if target.digest != view.layout.digest {
            return Err(api_error(corrupt()));
        }
        let old = target.version();
        view.definition
            .check_cursor(old.generation, target.tier.view_positions.as_deref())
            .map_err(api_error)?;
        if let Some(mut receipt) = task.pending()? {
            let opened = target.tier.object_store().opening_digest();
            let confirmed = match target.tier.confirm_refresh(&mut receipt, opened) {
                Ok(confirmed) => confirmed,
                Err(error) => {
                    // Preserve any fence sent before the failed response or
                    // cleanup. The target handle itself is about to be dropped.
                    task.retain_pending(receipt)?;
                    return Err(api_error(error));
                }
            };
            if confirmed {
                let position = target
                    .tier
                    .view_positions
                    .as_ref()
                    .and_then(|map| map.get(&view.definition.id))
                    .ok_or_else(|| api_error(corrupt()))?;
                let mut progress = view.progress()?;
                progress.next.clone_from(position);
                progress.target = old;
                progress.errors.clear();
                return Ok(old);
            }
            task.clear_pending()?;
        }
        if view.progress()?.target != old {
            return Err(LokiApiError::backend_unavailable(
                "refresh target changed outside its owner, reopen the writer",
            ));
        }
        // The writer owns the current selection under the catalog guard.
        // Only independent readers should block reclamation of older parts.
        drop(target._summing.take());
        target.tier.view_cleanup = view.cleanup();
        target.tier.reclaim_refresh().map_err(api_error)?;
        check()?;
        let cutoff = if let ViewSource::Signal(signal) = query.source {
            store.materialized_positions(signal.topic(), true)?
        } else {
            Vec::new()
        };
        let mut ctx = self.selection(store, tenant);
        ctx.check_refresh = Some(&check);
        ctx.previous = Some(&target);
        let rows =
            self.historical_rows(ctx, query, &view.source, view.relations.as_ref(), &cutoff)?;
        check()?;
        let next = ProjectionVersion {
            generation: old
                .generation
                .checked_add(1)
                .ok_or_else(|| api_error(corrupt()))?,
            rows: rows.len() as u64,
        };
        // Validate the exact manifest and two artifacts against this
        // selected page. Self-reads can reuse the cached group.
        let mut retired = target.tier.summing_retirements().map_err(api_error)?;
        if let Some(page) = &target.tail {
            let [entry] = page.groups.as_slice() else {
                return Err(api_error(corrupt()));
            };
            let manifest = target
                .tier
                .load_group_cached(entry, &self.control)
                .map_err(api_error)?;
            retired.group(entry, &manifest).map_err(api_error)?;
        }
        let retired = retired.finish().map_err(api_error)?;
        check()?;
        let slot = self.writer()?;
        let staged = pack::stage(
            self,
            &view.layout,
            &rows,
            ProjectionVersion {
                generation: old.generation,
                rows: 0,
            },
            target.tier.root().next_block_id,
        )
        .map_err(api_error)?;
        drop(rows);
        drop(work);
        check()?;
        let (source, files) = staged.unzip();
        let mut tier = target.tier;
        let position = vec![next.generation, at.max(view.progress()?.next[1])];
        tier.view_positions = Some(Arc::new(std::collections::BTreeMap::from([(
            view.definition.id.clone(),
            position.clone(),
        )])));
        // A cancellation during upload aborts the staged transaction. Once
        // selection starts, resolve the exact candidate even on a lost reply.
        let mut selected = tier
            .replace_refresh_rows(source, retired, &|receipt| task.selecting(stop, receipt))
            .map_err(api_error)?;
        drop(files);
        drop(slot);
        let mut progress = view.progress()?;
        progress.target = next;
        progress.next = position;
        progress.errors.clear();
        drop(progress);
        selected.reclaim_after_selection();
        Ok(next)
    }
}
