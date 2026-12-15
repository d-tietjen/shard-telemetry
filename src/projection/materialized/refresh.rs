//! One bounded scheduler per writer, independent of inserts. Keep a shared
//! catalog fence while selecting a complete result. Replacement has one
//! commit point. APPEND publishes each packed group independently.

use super::*;
use crate::DurableTelemetryStore;
use std::sync::atomic::AtomicBool;
use std::time::{SystemTime, UNIX_EPOCH};

mod recovery;
pub(super) use recovery::POSITION_WIDTH;
pub(super) use recovery::Upcoming;
use recovery::{Outcome, Position};
mod schedule;
pub use schedule::{RefreshEvery, RefreshInterval, RefreshSchedule, RefreshSettings};
mod task;
pub(super) use task::Task;

#[derive(Clone, Copy)]
struct Attempt {
    at: u64,
    // At least the nominal slot even when jitter triggered an early run.
    anchor: u64,
    failures: u64,
    manual_slot: Option<u64>,
    manual_due: u64,
    manual_origin: Option<u64>,
}

const DEADLINE_ERROR: &str = "next refresh deadline is out of range";

enum Poll {
    Busy,
    Due(u64),
    Ready(Attempt),
}

impl Registry {
    pub(super) fn clock_ms(&self) -> u64 {
        #[cfg(test)]
        if let at @ 1.. = self
            .refresh_clock_ms
            .load(std::sync::atomic::Ordering::Acquire)
        {
            return at;
        }
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis()
            .try_into()
            .unwrap_or(u64::MAX)
    }

    #[cfg(test)]
    pub(crate) fn set_refresh_time(&self, at: u64) {
        self.refresh_clock_ms
            .store(at, std::sync::atomic::Ordering::Release);
    }
}

impl Storage {
    /// Run at most one ready task. Rotate ready views. Return the next UTC
    /// millisecond deadline or zero when the worker should immediately recheck.
    pub(crate) fn run_refresh(
        &self,
        store: &DurableTelemetryStore,
        cursor: &mut usize,
        stop: &AtomicBool,
    ) -> Result<Option<u64>, LokiApiError> {
        let catalog = self.views.read()?;
        let mut deadline = None;
        let at = self.views.clock_ms();
        let count = catalog.views.len();
        for step in 0..count {
            let index = (*cursor + step) % count;
            let view = &catalog.views[index];
            let (Some(task), Some(schedule)) = (&view.task, &view.definition.refresh) else {
                continue;
            };
            let attempt = match task.start(at, &catalog, &view.definition.tenant, schedule)? {
                Poll::Busy => continue,
                Poll::Due(due) => {
                    deadline = Some(deadline.map_or(due, |next: u64| next.min(due)));
                    continue;
                }
                Poll::Ready(attempt) => attempt,
            };
            *cursor = index + 1;
            let result = self.refresh_selection(store, view, task, stop, attempt, schedule);
            self.complete_refresh(view, task, schedule, attempt, result)?;
            return Ok(Some(0));
        }
        Ok(deadline)
    }

    fn refresh_selection(
        &self,
        store: &DurableTelemetryStore,
        view: &Bound,
        task: &Task,
        stop: &AtomicBool,
        attempt: Attempt,
        schedule: &RefreshSchedule,
    ) -> Result<ProjectionVersion, LokiApiError> {
        let append = schedule.append;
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
        let mut version = target.version();
        view.definition
            .check_selection(&target)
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
                let selected = target
                    .tier
                    .view_positions
                    .as_ref()
                    .and_then(|map| map.get(&view.definition.id))
                    .ok_or_else(|| api_error(corrupt()))?;
                view.selected_refresh(selected.clone(), version)?;
                // A confirmed final block (even a zero-row APPEND) completes
                // the prior SELECT. A prefix only anchors the next eligible
                // attempt, which runs the full query against that prefix.
                if !Position::from(&*view.progress()?)?.partial {
                    return Ok(version);
                }
            }
            task.clear_pending()?;
            check()?;
        }
        let mut position = {
            let progress = view.progress()?;
            let selected = target
                .tier
                .view_positions
                .as_deref()
                .and_then(|map| map.get(&view.definition.id))
                .unwrap_or(&view.definition.start);
            if progress.target != version || *selected != progress.next {
                return Err(LokiApiError::backend_unavailable(
                    "refresh target changed outside its owner, reopen the writer",
                ));
            }
            Position::from(&progress)?
        };
        position.serial = position
            .serial
            .checked_add(1)
            .ok_or_else(|| api_error(corrupt()))?;
        position.start = (attempt.at / 1000).max(position.start);
        // A manual refresh between an early jittered run and its nominal
        // slot must never make that slot eligible again.
        position.anchor = attempt.anchor.max(position.anchor);
        // Release only the replacement owner's pin. A history pin contains
        // its decoded tail and never takes the single-group replacement lease.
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
        let observe = |bytes| {
            check()?;
            task.read_row(bytes);
            Ok(())
        };
        ctx.check_refresh = Some(&observe);
        ctx.previous = Some(&target);
        let rows =
            self.historical_rows(ctx, query, &view.source, view.relations.as_ref(), &cutoff)?;
        check()?;
        task.scanned()?;
        // Only a replacement retires data. APPEND keeps every prior group.
        let retired = if append {
            Vec::new()
        } else {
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
            retired.finish().map_err(api_error)?
        };
        let mut tier = target.tier;
        let mut start = 0;
        loop {
            check()?;
            // Borrow one slice of the bounded SELECT. Release the full
            // result allowance as soon as the final slice is staged.
            let end = if append {
                (start + pack::ROWS).min(rows.len())
            } else {
                rows.len()
            };
            let slot = self.writer()?;
            let base = ProjectionVersion {
                generation: version.generation,
                rows: if append { version.rows } else { 0 },
            };
            let staged = pack::stage(
                self,
                &view.layout,
                &rows[start..end],
                base,
                tier.root().next_block_id,
            )
            .map_err(api_error)?;
            let (source, files) = staged.unzip();
            let bytes = source
                .iter()
                .flat_map(|s| &s.blocks)
                .map(|block| block.source_bytes)
                .sum();
            check()?;
            version = ProjectionVersion {
                generation: base
                    .generation
                    .checked_add(u64::from(!append || source.is_some()))
                    .ok_or_else(|| api_error(corrupt()))?,
                rows: base
                    .rows
                    .checked_add((end - start) as u64)
                    .ok_or_else(|| api_error(corrupt()))?,
            };
            position.generation = version.generation;
            position.partial = end < rows.len();
            let next = if schedule.legacy_replacement() {
                vec![position.generation, position.start]
            } else {
                position.encode(attempt)
            };
            tier.view_positions = Some(Arc::new(std::collections::BTreeMap::from([(
                view.definition.id.clone(),
                next.clone(),
            )])));
            let before = |receipt| task.selecting(stop, receipt, position.partial);
            if position.partial {
                tier.append_refresh_block(source.ok_or_else(|| api_error(corrupt()))?, &before)
                    .map_err(api_error)?;
                drop(files);
                drop(slot);
                view.selected_refresh(next, version)?;
                task.published((end - start) as u64, bytes)?;
                task.clear_pending()?;
                tier.reclaim_refresh().map_err(api_error)?;
                start = end;
                continue;
            }
            drop(rows);
            drop(work);
            if append {
                if let Some(source) = source {
                    tier.append_refresh_block(source, &before)
                } else {
                    tier.publish_positions(Some(&before))
                }
                .map_err(api_error)?;
            } else {
                tier = tier
                    .replace_refresh_rows(source, retired, &before)
                    .map_err(api_error)?;
            }
            drop(files);
            drop(slot);
            view.selected_refresh(next, version)?;
            task.published((end - start) as u64, bytes)?;
            tier.reclaim_after_selection();
            return Ok(version);
        }
    }
}

impl Bound {
    fn selected_refresh(
        &self,
        next: Vec<u64>,
        version: ProjectionVersion,
    ) -> Result<(), LokiApiError> {
        let mut progress = self.progress()?;
        progress.target = version;
        progress.next = next;
        progress.errors.clear();
        Ok(())
    }
}
