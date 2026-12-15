//! Settle an ambiguous conditional write before using any cached definition.

use super::*;
use crate::ObjectMetadata;

impl Storage {
    pub(in crate::projection::materialized) fn select_directory(
        &self,
        catalog: &mut Catalog,
        revision: u64,
        bytes: Vec<u8>,
        edit: Edit,
    ) -> Result<(), LokiApiError> {
        match self
            .objects
            .compare_and_swap(KEY, catalog.version.as_deref(), &bytes)
        {
            Ok(meta) => catalog.install(meta, revision, Some(edit)),
            Err(error) => {
                // Even the confirmation read can fail. Record the operation
                // before that read and clear it only at a known outcome.
                catalog.pending = Some(Box::new(Pending {
                    objects: self.objects.clone(),
                    budget: self.directory_budget(),
                    revision,
                    bytes,
                    edit,
                }));
                if !catalog.confirm()? {
                    return Err(api_error(error));
                }
            }
        }
        Ok(())
    }
}

impl Catalog {
    fn install(&mut self, meta: ObjectMetadata, revision: u64, edit: Option<Edit>) {
        self.version = Some(meta.version_token);
        self.revision = revision;
        self.loaded = true;
        let active = match edit {
            None => return,
            Some(Edit::Drop(id)) => {
                self.views.retain(|view| {
                    if view.definition.id != id {
                        return true;
                    }
                    if let Some(task) = &view.task {
                        task.close("refreshable view dropped");
                    }
                    false
                });
                return;
            }
            Some(Edit::Detach(record)) => {
                self.views.retain(|view| view.definition.id != record.id);
                self.detached.push(record);
                return;
            }
            Some(Edit::Attach(view)) => {
                self.detached
                    .retain(|record| record.id != view.definition.id);
                view
            }
            Some(Edit::Modify(view)) => {
                self.views
                    .retain(|old| old.definition.id != view.definition.id);
                view
            }
            Some(Edit::Refresh {
                index,
                definition,
                task,
                upcoming,
                due,
            }) => {
                // The directory fence excludes all edits until confirmation.
                // Keep the live task, its queued work and the target pin.
                self.views[index].definition = definition;
                task.replan(upcoming, due);
                return;
            }
            Some(Edit::Create(view)) => view,
        };
        self.views.push(active);
        self.sort();
    }

    /// Return true if the proposed edit won, false if the prior definitions won.
    pub(in crate::projection::materialized) fn confirm(&mut self) -> Result<bool, LokiApiError> {
        let pending = self.pending.as_ref().ok_or_else(|| api_error(corrupt()))?;
        let (meta, applied) = pending.selected(self)?;
        let pending = self.pending.take().ok_or_else(|| api_error(corrupt()))?;
        self.install(meta, pending.revision, applied.then_some(pending.edit));
        Ok(applied)
    }
}

impl Pending {
    fn selected(&self, catalog: &Catalog) -> Result<(ObjectMetadata, bool), LokiApiError> {
        let mut current = self.objects.head(KEY).map_err(api_error)?;
        let unchanged = |meta: &Option<ObjectMetadata>| {
            meta.as_ref().map(|m| &m.version_token) == catalog.version.as_ref()
        };
        if unchanged(&current) {
            // The timed-out request may still be in flight, even on the first
            // CREATE. Compete under the same token with the prior definitions
            // at a fresh revision. Equal bytes can have equal version tokens.
            let prior = catalog.changed(None, None)?.encode(self.budget)?;
            // A wider revision can push a previously full directory over the
            // limit. In that case only the original, bounded edit may be retried.
            let bytes = prior.as_deref().unwrap_or(&self.bytes);
            match self
                .objects
                .compare_and_swap(KEY, catalog.version.as_deref(), bytes)
            {
                Ok(meta) => return Ok((meta, prior.is_none())),
                Err(error) => {
                    // The original may have won the race, or the fence's
                    // response may itself have been lost.
                    current = self.objects.head(KEY).map_err(api_error)?;
                    if unchanged(&current) {
                        return Err(api_error(error));
                    }
                }
            }
        }
        let conflict =
            || LokiApiError::unavailable("materialized view directory changed during recovery");
        let meta = current.ok_or_else(conflict)?;
        let bytes = self
            .objects
            .get(KEY, self.budget as u64)
            .map_err(api_error)?;
        if bytes.len() as u64 != meta.bytes
            || self
                .objects
                .head(KEY)
                .map_err(api_error)?
                .is_none_or(|now| now.version_token != meta.version_token)
        {
            return Err(conflict());
        }
        if bytes == self.bytes {
            return Ok((meta, true));
        }
        if catalog.changed(None, None)?.encode(self.budget)?.as_deref() == Some(bytes.as_slice()) {
            return Ok((meta, false));
        }
        Err(conflict())
    }
}
