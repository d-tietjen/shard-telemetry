//! The directory switch controls trigger visibility. Removing or replacing
//! a trigger never rewrites the rows selected by an earlier INSERT.

use super::*;
use catalog::Edit;

impl Registry {
    pub(in crate::projection) fn schema_change(
        &self,
        tenant: &str,
        name: &str,
    ) -> Result<impl Drop + '_, LokiApiError> {
        let catalog = self.fence()?;
        if catalog.find(tenant, name).is_some() || catalog.detached(tenant, name).is_some() {
            return Err(api_error(invalid("ADD COLUMN requires a named projection")));
        }
        if catalog.views.iter().any(|v| {
            v.definition.tenant == tenant
                && (matches!(&v.definition.view.target,ViewTarget::To(target) if target==name)
                    || v.relations.as_ref().is_some_and(|r| r.uses(name, false)))
        }) {
            return Err(api_error(invalid(
                "detach dependent views before ADD COLUMN",
            )));
        }
        Ok(catalog)
    }

    pub(crate) fn temporary(&self) -> Result<Vec<(String, String)>, LokiApiError> {
        Ok(self
            .read()?
            .detached
            .iter()
            .filter(|d| d.detached == Some(DetachMode::Temporary))
            .map(|d| (d.tenant.clone(), d.view.name.clone()))
            .collect())
    }
}

impl Bound {
    fn synchronized(&self, end: Vec<u64>) -> Result<(), LokiApiError> {
        let progress = self.progress()?;
        if !progress.errors.is_empty() || progress.next != end {
            return Err(LokiApiError::backend_unavailable(
                "catch up the materialized view before changing its trigger",
            ));
        }
        Ok(())
    }
}

impl Storage {
    pub(crate) fn detach_view(
        &self,
        tenant: &str,
        name: &str,
        permanent: bool,
        if_exists: bool,
        position: impl FnOnce(TopicId) -> Result<Vec<u64>, LokiApiError>,
    ) -> Result<bool, LokiApiError> {
        validate_name(name).map_err(api_error)?;
        let mut catalog = self.views.fence()?;
        let _slot = self.writer()?;
        let Some(view) = catalog.find(tenant, name) else {
            return if if_exists {
                Ok(false)
            } else {
                Err(api_error(invalid("unknown materialized view")))
            };
        };
        if view.task.is_some() {
            return Err(api_error(invalid("cannot detach a refreshable view")));
        }
        view.synchronized(self.input_position(
            &catalog,
            tenant,
            &view.definition.view.source,
            position,
        )?)?;
        let mut detached = view.definition.clone();
        detached.detached = Some(if permanent {
            DetachMode::Permanent
        } else {
            DetachMode::Temporary
        });
        let directory = catalog.changed(Some(detached.clone()), Some(&detached.id))?;
        let bytes = self.directory_bytes(&directory)?;
        self.select_directory(
            &mut catalog,
            directory.revision,
            bytes,
            Edit::Detach(detached),
        )?;
        Ok(true)
    }

    pub(crate) fn attach_view(
        &self,
        tenant: &str,
        name: &str,
        if_not_exists: bool,
        position: impl FnOnce(TopicId) -> Result<Vec<u64>, LokiApiError>,
    ) -> Result<bool, LokiApiError> {
        validate_name(name).map_err(api_error)?;
        let mut catalog = self.views.fence()?;
        let _slot = self.writer()?;
        if if_not_exists && catalog.find(tenant, name).is_some() {
            return Ok(false);
        }
        let mut record = catalog
            .detached(tenant, name)
            .cloned()
            .ok_or_else(|| api_error(invalid("unknown detached materialized view")))?;
        record.detached = None;
        let (mut view, mut tier) = self.bind_target(&catalog, record, false)?;
        let next = self.input_position(&catalog, tenant, &view.definition.view.source, position)?;
        if next.len() != view.definition.start.len()
            || next
                .iter()
                .zip(&view.progress()?.next)
                .any(|(end, old)| end < old)
        {
            return Err(api_error(corrupt()));
        }
        view.definition.start.clone_from(&next);
        let id = &view.definition.id;
        let directory = catalog.changed(Some(view.definition.clone()), Some(id))?;
        let bytes = self.directory_bytes(&directory)?;
        // The target is still detached. A failure here never enables the
        // trigger. A retry records a new fence before making it visible.
        let map = Arc::make_mut(tier.view_positions.get_or_insert_with(Default::default));
        map.retain(|id, _| catalog.owns_cursor(id));
        map.insert(id.clone(), next.clone());
        tier.publish_view_positions().map_err(api_error)?;
        let progress = view.progress.get_mut().map_err(poisoned)?;
        progress.next = next;
        progress.errors.clear();
        self.select_directory(&mut catalog, directory.revision, bytes, Edit::Attach(view))?;
        Ok(true)
    }

    pub(crate) fn modify_view<S: Clone + Into<ViewSource>>(
        &self,
        tenant: &str,
        name: &str,
        query: ProjectionSelect<S>,
        position: impl FnOnce(TopicId) -> Result<Vec<u64>, LokiApiError>,
    ) -> Result<(), LokiApiError> {
        validate_name(name).map_err(api_error)?;
        let mut catalog = self.views.fence()?;
        let _slot = self.writer()?;
        let old = catalog
            .find(tenant, name)
            .ok_or_else(|| api_error(invalid("unknown materialized view")))?;
        if old.task.is_some() {
            return Err(api_error(invalid("cannot modify a refreshable view query")));
        }
        if query.source.clone().into() != old.definition.view.source
            || catalog
                .views
                .iter()
                .any(|v| v.definition.reads(tenant, name))
        {
            return Err(api_error(invalid(
                "MODIFY QUERY must preserve the input relation",
            )));
        }
        old.synchronized(self.input_position(
            &catalog,
            tenant,
            &old.definition.view.source,
            position,
        )?)?;
        let mut record = old.definition.clone();
        record.view = query.bind(name.into(), record.view.target).registered();
        let directory = catalog.changed(Some(record.clone()), Some(&record.id))?;
        let bytes = self.directory_bytes(&directory)?;
        let replacement = self.bind_view(&catalog, record, false)?;
        self.select_directory(
            &mut catalog,
            directory.revision,
            bytes,
            Edit::Modify(replacement),
        )
    }
}
