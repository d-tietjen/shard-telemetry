//! The owner pauses task dispatch under the task mutex. STOP additionally
//! cancels in-flight work. ALTER uses the same directory CAS as CREATE.

use super::*;

impl Task {
    pub(in crate::projection::materialized) fn replan(&self, upcoming: Upcoming, due: bool) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.upcoming = upcoming;
        state.waiting = false;
        state.requested = state.manual || due;
        self.completion.notify_all();
    }
}

impl Registry {
    pub(crate) fn close_refreshes(&self) {
        let catalog = self
            .catalog
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for task in catalog
            .views
            .iter()
            .chain(catalog.pending_creation())
            .filter_map(|view| view.task.as_ref())
        {
            task.close("refresh scheduler stopped, reopen the writer");
        }
    }

    fn refresh_task(&self, tenant: &str, name: &str) -> Result<Arc<Task>, LokiApiError> {
        self.read()?
            .find(tenant, name)
            .and_then(|view| view.task.clone())
            .ok_or_else(|| api_error(invalid("expected a refreshable materialized view")))
    }

    pub(crate) fn has_refreshes(&self) -> Result<bool, LokiApiError> {
        Ok(self.read()?.views.iter().any(|view| view.task.is_some()))
    }

    pub(crate) fn request_refresh(&self, tenant: &str, name: &str) -> Result<(), LokiApiError> {
        let task = self.refresh_task(tenant, name)?;
        let mut state = task.state.lock().map_err(poisoned)?;
        if let Some(reason) = state.closed {
            return Err(LokiApiError::backend_unavailable(reason));
        }
        state.requested = true;
        state.manual = true;
        Ok(())
    }

    pub(crate) fn wait_refresh(
        &self,
        tenant: &str,
        name: &str,
    ) -> Result<ProjectionVersion, LokiApiError> {
        let task = self.refresh_task(tenant, name)?;
        let state = task.state.lock().map_err(poisoned)?;
        // Include the one request already queued behind an active attempt.
        // A blocked or disabled task has no runnable work. Do not wait for
        // an unrelated future START, dependency or retry timer.
        let start = state.attempts;
        let pending = u64::from(state.requested) + u64::from(state.running.is_some());
        let state = task
            .completion
            .wait_while(state, |s| {
                s.closed.is_none()
                    && s.attempts.wrapping_sub(start) < pending
                    && (s.running.is_some() || (!s.disabled && s.requested))
            })
            .map_err(poisoned)?;
        if let Some(reason) = state.closed {
            return Err(LokiApiError::backend_unavailable(reason));
        }
        if let Some(error) = &state.outcome.error {
            return Err(LokiApiError::backend_unavailable(error.clone()));
        }
        Ok(state.target)
    }

    pub(crate) fn cancel_refresh(&self, tenant: &str, name: &str) -> Result<bool, LokiApiError> {
        let task = self.refresh_task(tenant, name)?;
        let state = task.state.lock().map_err(poisoned)?;
        if state.running.is_none() || state.pending.is_some_and(|selection| !selection.partial) {
            return Ok(false);
        }
        Ok(!task.cancelled.swap(true, Ordering::AcqRel))
    }

    pub(crate) fn set_refresh_enabled(
        &self,
        tenant: &str,
        name: &str,
        enabled: bool,
    ) -> Result<bool, LokiApiError> {
        let task = self.refresh_task(tenant, name)?;
        let mut state = task.state.lock().map_err(poisoned)?;
        if let Some(reason) = state.closed {
            return Err(LokiApiError::backend_unavailable(reason));
        }
        let changed = state.disabled == enabled;
        state.disabled = !enabled;
        if !enabled && state.running.is_some() {
            // An in-flight final selection may commit. If an unresolved
            // receipt instead permits a new SELECT, STOP must prevent it.
            task.cancelled.store(true, Ordering::Release);
        }
        task.completion.notify_all();
        Ok(changed)
    }
}

impl Storage {
    pub(crate) fn modify_refresh(
        &self,
        tenant: &str,
        name: &str,
        schedule: &RefreshSchedule,
        wake: impl FnOnce() -> Result<(), LokiApiError>,
    ) -> Result<(), LokiApiError> {
        schedule
            .validate(self.views.clock_ms())
            .map_err(api_error)?;
        // A refresh owns the shared fence from source cutoff through target
        // selection. An ALTER observes its complete result or precedes it.
        let mut catalog = self.views.fence()?;
        let _slot = self.writer()?;
        let index = catalog
            .views
            .iter()
            .position(|view| view.definition.tenant == tenant && view.definition.view.name == name)
            .ok_or_else(|| api_error(invalid("unknown materialized view")))?;
        let view = &catalog.views[index];
        let mut definition = view.definition.clone();
        let Some(old) = &mut definition.refresh else {
            return Err(api_error(invalid(
                "MODIFY REFRESH requires a scheduled view",
            )));
        };
        if old.append != schedule.append {
            return Err(api_error(invalid(
                "MODIFY REFRESH cannot add or remove APPEND",
            )));
        }
        if (schedule.empty && !old.empty)
            || (!schedule.columns.is_empty() && schedule.columns != old.columns)
        {
            return Err(api_error(invalid(
                "MODIFY REFRESH cannot alter creation options",
            )));
        }
        let was_after = matches!(old.every, RefreshEvery::After(_));
        let mut next = schedule.clone();
        next.empty = old.empty;
        next.columns.clone_from(&old.columns);
        *old = next.clone();
        let task = view.task.clone().ok_or_else(|| api_error(corrupt()))?;
        let state = task.state.lock().map_err(poisoned)?;
        if let Some(reason) = state.closed {
            return Err(LokiApiError::backend_unavailable(reason));
        }
        let outcome = &state.outcome;
        let upcoming = outcome.upcoming(&definition.id, &next).map_err(api_error)?;
        if !matches!(next.every, RefreshEvery::After(_)) {
            definition.refresh_completion = None;
        } else if !was_after && outcome.serial != 0 && outcome.error.is_none() {
            // EVERY needs no completion marker. Carry the observed time in
            // the same CAS that selects AFTER, without changing the target.
            definition.refresh_completion =
                Some((outcome.generation, outcome.serial, outcome.completed));
        }
        drop(state);
        let directory = catalog.changed(Some(definition.clone()), Some(&definition.id))?;
        let bytes = self.directory_bytes(&directory)?;
        let edit = catalog::Edit::Refresh {
            index,
            definition,
            task,
            upcoming,
            due: upcoming.due <= self.views.clock_ms(),
        };
        // Like CREATE, wake under the directory fence. The worker cannot
        // inspect it until we release the fence, even if the write commits
        // and both its reply and the confirmation read fail.
        wake()?;
        self.select_directory(&mut catalog, directory.revision, bytes, edit)
    }
}
