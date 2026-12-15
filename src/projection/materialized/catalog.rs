//! One bounded CAS directory for DDL. Its immutable definitions pin activation
//! positions. Normal inserts only touch their own target CURRENT objects.

use super::*;
use crate::SharedTelemetryObjectStore;

mod encoding;
mod selection;

/// The only unconfirmed edit. Keep all live cursors in place until the
/// selected bytes say whether to apply this change.
#[derive(Debug)]
pub(super) struct Pending {
    objects: SharedTelemetryObjectStore,
    budget: usize,
    revision: u64,
    bytes: Vec<u8>,
    edit: Edit,
}

/// Transfer the already validated trigger across the conditional write.
/// Siblings retain their live cursors and error state in either outcome.
#[derive(Debug)]
pub(super) enum Edit {
    Create(Bound),
    Drop(String),
    Detach(Definition),
    Attach(Bound),
    Modify(Bound),
    Refresh {
        index: usize,
        definition: Definition,
        task: Arc<refresh::Task>,
        upcoming: refresh::Upcoming,
        due: bool,
    },
}

const KEY: &str = "catalog/materialized-v1/CURRENT";
const MAX_CATALOG: usize = 256 * 1024;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Directory {
    pub(super) revision: u64,
    pub(super) definitions: Vec<Definition>,
}

impl Directory {
    // A writer must be able to publish every temporary ATTACH on restart.
    // Reserve decimal growth on every directory edit, including unrelated
    // changes while the trigger is detached. No new source probes are needed.
    fn restart_growth(&self) -> Option<usize> {
        let mut revision = self.revision;
        let mut growth = 0usize;
        for definition in &self.definitions {
            if definition.detached != Some(DetachMode::Temporary) {
                continue;
            }
            revision = revision.checked_add(1)?;
            for offset in &definition.start {
                growth =
                    growth.saturating_add((u64::MAX.ilog10() - (*offset).max(1).ilog10()) as usize);
            }
        }
        Some(growth.saturating_add((revision.ilog10() - self.revision.ilog10()) as usize))
    }
}

enum Activation<'a> {
    Trigger(Option<ProjectionBatch>),
    Scheduled(
        &'a RefreshSchedule,
        &'a dyn Fn() -> Result<(), LokiApiError>,
    ),
}

impl Definition {
    pub(super) fn check_selection(&self, target: &ProjectionSnapshot<'_>) -> TelemetryResult<()> {
        let positions = target.tier.view_positions.as_deref();
        self.check_cursor(target.version().generation, positions)?;
        // Only activation or a synthetic first fence can lack an APPEND
        // serial. A real zero-row publication already consumed its slot.
        if self
            .refresh
            .as_ref()
            .is_some_and(|schedule| schedule.append)
            && target.tier.has_selected_root()
            && positions
                .and_then(|map| map.get(&self.id))
                .is_none_or(|next| next.len() == 2)
        {
            return Err(corrupt());
        }
        Ok(())
    }
}

impl Catalog {
    // A detached trigger still owns the last selected offset. Only DROP
    // releases its identity for removal from a shared target.
    pub(super) fn owns_cursor(&self, id: &str) -> bool {
        self.views.iter().any(|v| v.definition.id == id) || self.detached.iter().any(|v| v.id == id)
    }

    // A lost directory reply can leave a new refresh task outside `views`.
    // It may still become visible to a waiter after worker shutdown.
    pub(super) fn pending_creation(&self) -> Option<&Bound> {
        match &self.pending.as_ref()?.edit {
            Edit::Create(view) => Some(view),
            _ => None,
        }
    }

    pub(super) fn find(&self, tenant: &str, name: &str) -> Option<&Bound> {
        self.views
            .iter()
            .find(|v| v.definition.tenant == tenant && v.definition.view.name == name)
    }

    pub(super) fn detached(&self, tenant: &str, name: &str) -> Option<&Definition> {
        self.detached
            .iter()
            .find(|d| d.tenant == tenant && d.view.name == name)
    }

    pub(super) fn sort(&mut self) {
        self.views.sort_by(|a, b| {
            (&a.definition.tenant, &a.definition.view.name)
                .cmp(&(&b.definition.tenant, &b.definition.view.name))
        });
    }

    pub(super) fn changed(
        &self,
        insert: Option<Definition>,
        remove: Option<&str>,
    ) -> Result<Directory, LokiApiError> {
        let revision = self
            .revision
            .checked_add(1)
            .ok_or_else(|| api_error(corrupt()))?;
        let definitions = self
            .views
            .iter()
            .filter(|bound| Some(bound.definition.id.as_str()) != remove)
            .map(|bound| bound.definition.clone())
            .chain(
                self.detached
                    .iter()
                    .filter(|d| Some(d.id.as_str()) != remove)
                    .cloned(),
            )
            .chain(insert)
            .collect();
        Ok(Directory {
            revision,
            definitions,
        })
    }
}

impl Registry {
    pub(in crate::projection) fn resolve(
        &self,
        tenant: &str,
        name: &str,
    ) -> Result<Option<(String, bool, target::LogicalView)>, LokiApiError> {
        let catalog = self.read()?;
        if catalog.detached(tenant, name).is_some() {
            return Err(api_error(invalid("unknown materialized view")));
        }
        Ok(catalog.find(tenant, name).map(|view| {
            (
                view.layout.schema.name.clone(),
                view.definition.view.owned(),
                target::LogicalView {
                    schema: view.output.clone(),
                    summing: view.definition.view.consolidates(),
                },
            )
        }))
    }

    pub(in crate::projection) fn check_target(
        &self,
        tenant: &str,
        name: &str,
    ) -> Result<RwLockReadGuard<'_, Catalog>, LokiApiError> {
        let catalog = self.read()?;
        if catalog.find(tenant, name).is_some() || catalog.detached(tenant, name).is_some() {
            return Err(api_error(invalid(
                "cannot write directly to a materialized view",
            )));
        }
        Ok(catalog)
    }
}

impl<S> MaterializedView<S> {
    pub(super) fn consolidates(&self) -> bool {
        matches!(
            &self.target,
            ViewTarget::SummingMergeTree { .. } | ViewTarget::AggregatingMergeTree { .. }
        )
    }

    pub(super) fn owned(&self) -> bool {
        !matches!(&self.target, ViewTarget::To(_))
    }
}

impl Storage {
    fn directory_budget(&self) -> usize {
        self.work.max_control_object_bytes.min(MAX_CATALOG)
    }

    pub(crate) fn load_views(&self, partitions: usize) -> Result<(), LokiApiError> {
        if self.views.read()?.loaded {
            return Ok(());
        }
        let mut selected = self.views.write()?;
        if selected.loaded {
            return Ok(());
        }
        let Some(meta) = self.objects.head(KEY).map_err(api_error)? else {
            selected.loaded = true;
            return Ok(());
        };
        // Install a complete directory only. A transient failed read leaves
        // discovery retryable without exposing a partial set of definitions.
        let mut catalog = Catalog::default();
        let body = self
            .objects
            .get(KEY, self.directory_budget() as u64)
            .map_err(api_error)?;
        let (digest, bytes) = body
            .split_first_chunk::<32>()
            .ok_or_else(|| api_error(corrupt()))?;
        if body.len() as u64 != meta.bytes || digest != blake3::hash(bytes).as_bytes() {
            return Err(api_error(corrupt()));
        }
        let directory: Directory =
            serde_json::from_slice(bytes).map_err(|_| api_error(corrupt()))?;
        if directory.definitions.len() > MAX_VIEWS || directory.revision == 0 {
            return Err(api_error(corrupt()));
        }
        for i in directory.ordered()? {
            let record = directory.definitions[i].clone();
            if record.start.len()
                != if record.refresh.is_some() {
                    2
                } else if record.view.source.topic().is_some() {
                    partitions
                } else {
                    1
                }
                || record.id.len() != 64
                || !record.id.bytes().all(|b| b.is_ascii_hexdigit())
                || catalog.find(&record.tenant, &record.view.name).is_some()
                || catalog
                    .detached(&record.tenant, &record.view.name)
                    .is_some()
                || catalog.detached.iter().any(|old| old.id == record.id)
                || catalog
                    .views
                    .iter()
                    .any(|old| old.definition.id == record.id)
            {
                return Err(api_error(corrupt()));
            }
            if record.refresh.is_some() && (record.detached.is_some() || record.start[0] != 0) {
                return Err(api_error(corrupt()));
            }
            if record.detached.is_some() {
                if matches!(record.view.source, ViewSource::Signal(_)) {
                    self.bind_inputs(&catalog, &record.tenant, &record.view)?;
                }
                catalog.detached.push(record);
                continue;
            }
            let bound = self.bind_view(&catalog, record, false)?;
            catalog.views.push(bound);
        }
        catalog.revision = directory.revision;
        catalog.version = Some(meta.version_token);
        catalog.sort();
        catalog.loaded = true;
        *selected = catalog;
        Ok(())
    }

    pub(super) fn directory_bytes(&self, directory: &Directory) -> Result<Vec<u8>, LokiApiError> {
        if directory.definitions.len() > MAX_VIEWS {
            return Err(api_error(invalid("materialized view catalog is full")));
        }
        directory.ordered()?;
        directory.encode(self.directory_budget())?.ok_or_else(|| {
            api_error(invalid(
                "materialized view catalog exceeds control capacity",
            ))
        })
    }

    pub(super) fn bind_view(
        &self,
        catalog: &Catalog,
        definition: Definition,
        create: bool,
    ) -> Result<Bound, LokiApiError> {
        self.bind_target(catalog, definition, create)
            .map(|(view, _)| view)
    }

    // ATTACH advances the same selection that passed schema and cursor
    // validation. Reopening it would double the metadata reads.
    pub(super) fn bind_target(
        &self,
        catalog: &Catalog,
        definition: Definition,
        create: bool,
    ) -> Result<(Bound, TelemetryObjectTier<TargetStore<'_>>), LokiApiError> {
        let view = &definition.view;
        let owned = view.owned();
        let physical = match &view.target {
            ViewTarget::To(name) => name.clone(),
            ViewTarget::MergeTree { .. }
            | ViewTarget::SummingMergeTree { .. }
            | ViewTarget::AggregatingMergeTree { .. } => {
                let prefix = match &definition.refresh {
                    Some(schedule) if schedule.append => "history",
                    Some(_) => "refresh",
                    None => "part",
                };
                format!("{prefix}_{}", definition.id)
            }
        };
        let (source, mut output, relations) = if let Some(schedule) = &definition.refresh {
            if !matches!(view.target, ViewTarget::MergeTree { .. }) {
                return Err(api_error(invalid(
                    "REFRESH requires an owned MergeTree target",
                )));
            }
            let created = definition.start[1]
                .checked_mul(1000)
                .ok_or_else(|| api_error(corrupt()))?;
            schedule.validate(created).map_err(api_error)?;
            // Recheck persisted declarations before binding a self-read.
            schedule.validate_columns().map_err(api_error)?;
            let result = self.bind_relations(
                catalog,
                &definition.tenant,
                view,
                Some((&physical, &schedule.columns)),
            )?;
            if !schedule.columns.is_empty() && schedule.columns != result.1.columns {
                return Err(api_error(invalid(
                    "declared refresh columns must match SELECT exactly",
                )));
            }
            result
        } else {
            self.bind_inputs(catalog, &definition.tenant, view)?
        };
        if create && owned {
            let mut schema = output.clone();
            schema.name.clone_from(&physical);
            self.create_physical(&definition.tenant, &schema, true)?;
        }
        let target = self.open_physical(&definition.tenant, &physical, owned, None)?;
        let schema = target.schema();
        for column in &mut output.columns {
            let found = &schema.columns[schema.index(&column.name).map_err(api_error)?];
            if found.kind != column.kind || owned && found.nullable != column.nullable {
                return Err(api_error(invalid(
                    "incompatible materialized view target type",
                )));
            }
            column.nullable = found.nullable;
        }
        // Physical fields can be in a different order from the SELECT. The
        // unprojected defaults follow the projected values in storage order.
        let mut extra = output.columns.len();
        let order = schema
            .columns
            .iter()
            .map(|field| {
                output
                    .columns
                    .iter()
                    .position(|p| p.name == field.name)
                    .unwrap_or_else(|| {
                        let index = extra;
                        extra += 1;
                        index
                    })
            })
            .collect();
        definition.check_selection(&target).map_err(api_error)?;
        if owned && schema.columns.len() != view.columns.len() {
            return Err(api_error(invalid(
                "MODIFY QUERY must preserve owned view columns",
            )));
        }
        // MODIFY QUERY rebuilds a TO view's logical columns from its SELECT.
        // An owned view always exposes the order of its existing storage.
        if owned {
            output.columns.clone_from(&schema.columns);
        }
        let next = target
            .tier
            .view_positions
            .as_deref()
            .and_then(|map| map.get(&definition.id))
            .unwrap_or(&definition.start);
        if (next.len() != definition.start.len()
            && !(definition.refresh.is_some() && matches!(next.len(), 5 | refresh::POSITION_WIDTH)))
            || next
                .iter()
                .zip(&definition.start)
                .any(|(offset, start)| offset < start)
        {
            return Err(api_error(corrupt()));
        }
        let mut progress = Progress {
            next: next.clone(),
            target: target.version(),
            errors: Default::default(),
        };
        let task = if let Some(schedule) = &definition.refresh {
            Some(self.load_refresh(&definition, schedule, &mut progress)?)
        } else {
            progress.errors = self.load_view_errors(&definition.id, next)?;
            None
        };
        let bound = Bound {
            definition,
            cleanup: Default::default(),
            layout: pack::Layout {
                schema: target.schema,
                digest: target.digest,
                order,
            },
            defaults: target.defaults,
            output,
            source,
            relations,
            progress: Mutex::new(progress),
            task,
        };
        Ok((bound, target.tier))
    }

    pub(crate) fn create_view<S: Clone + Into<ViewSource>>(
        &self,
        tenant: &str,
        view: &MaterializedView<S>,
        if_not_exists: bool,
        position: impl FnOnce() -> Result<Vec<u64>, LokiApiError>,
    ) -> Result<bool, LokiApiError> {
        self.create_with_rows(tenant, view, if_not_exists, position, None)
    }

    pub(crate) fn create_with_rows<S: Clone + Into<ViewSource>>(
        &self,
        tenant: &str,
        view: &MaterializedView<S>,
        if_not_exists: bool,
        position: impl FnOnce() -> Result<Vec<u64>, LokiApiError>,
        seed: Option<ProjectionBatch>,
    ) -> Result<bool, LokiApiError> {
        self.register_view(
            tenant,
            view,
            if_not_exists,
            position,
            Activation::Trigger(seed),
        )
    }

    pub(crate) fn create_scheduled<S: Clone + Into<ViewSource>>(
        &self,
        tenant: &str,
        view: &MaterializedView<S>,
        schedule: &RefreshSchedule,
        if_not_exists: bool,
        wake: impl Fn() -> Result<(), LokiApiError>,
    ) -> Result<bool, LokiApiError> {
        // The typed caller owns these fields. Bound them before cloning a
        // schedule or looking up its target in object storage.
        schedule.validate_columns().map_err(api_error)?;
        schedule
            .validate(self.views.clock_ms())
            .map_err(api_error)?;
        self.register_view(
            tenant,
            view,
            if_not_exists,
            || {
                let now = self.views.clock_ms();
                // Validate before rounding the legacy directory cursor to seconds.
                schedule.validate(now).map_err(api_error)?;
                Ok(vec![0, now / 1000])
            },
            Activation::Scheduled(schedule, &wake),
        )
    }

    fn register_view<S: Clone + Into<ViewSource>>(
        &self,
        tenant: &str,
        view: &MaterializedView<S>,
        if_not_exists: bool,
        position: impl FnOnce() -> Result<Vec<u64>, LokiApiError>,
        activation: Activation<'_>,
    ) -> Result<bool, LokiApiError> {
        validate_name(&view.name).map_err(api_error)?;
        let view = view.registered();
        let mut catalog = self.views.fence()?;
        let _slot = self.writer()?;
        if catalog.find(tenant, &view.name).is_some() {
            return if if_not_exists {
                Ok(false)
            } else {
                Err(api_error(invalid("materialized view already exists")))
            };
        }
        if catalog.detached(tenant, &view.name).is_some() || self.exists(tenant, &view.name)? {
            return Err(api_error(invalid(
                "materialized view name conflicts with a projection",
            )));
        }
        // Capture the end while appends are fenced for this DDL. A later
        // retry on the same name after DROP must never adopt an old cursor.
        let (start, refresh, seed) = match &activation {
            Activation::Scheduled(schedule, _) => (position()?, Some((*schedule).clone()), None),
            Activation::Trigger(seed) => (
                self.input_position(&catalog, tenant, &view.source, |_| position())?,
                None,
                seed.as_ref(),
            ),
        };
        // Leave room for a full-width u64 in every partition, even if the
        // initial vector consists entirely of zeros. A shared target stores
        // each trigger's cursor in the same 64 KiB selection.
        let charge = |width: usize| 72usize.saturating_add(width.saturating_mul(21));
        let mut bytes = charge(if refresh.is_some() {
            refresh::POSITION_WIDTH
        } else {
            start.len()
        });
        if let ViewTarget::To(name) = &view.target {
            for old in catalog
                .views
                .iter()
                .map(|v| &v.definition)
                .chain(&catalog.detached)
            {
                if old.tenant == tenant
                    && matches!(&old.view.target,ViewTarget::To(target) if target==name)
                {
                    // Named inputs have one generation cursor even when a
                    // sibling on this target has many signal partitions.
                    bytes = bytes.saturating_add(charge(old.start.len()));
                }
            }
        }
        if start.is_empty() || bytes > crate::tier::VIEW_POSITION_BYTES {
            return Err(api_error(invalid(
                "view source positions exceed target pointer capacity",
            )));
        }
        // Joined inputs can contain two full sets of projections and filters.
        // Stream their canonical bytes without retaining a second definition.
        let mut hash = blake3::Hasher::new();
        serde_json::to_writer(&mut hash, &(tenant, &view, catalog.revision, &start))
            .map_err(|_| api_error(corrupt()))?;
        if seed.is_some() || refresh.is_some() {
            // A failed directory selection may leave a complete hidden
            // result. A later SELECT may see different retained source rows.
            static ATTEMPTS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
            let attempt = ATTEMPTS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default();
            hash.update(&std::process::id().to_le_bytes());
            hash.update(&now.as_nanos().to_le_bytes());
            hash.update(&attempt.to_le_bytes());
        }
        let id = hash.finalize().to_hex().to_string();
        let record = Definition {
            id,
            tenant: tenant.into(),
            view,
            start,
            detached: None,
            refresh,
            refresh_completion: None,
        };
        let directory = catalog.changed(Some(record.clone()), None)?;
        let bytes = self.directory_bytes(&directory)?;
        let bound = self.bind_view(&catalog, record, true)?;
        if let Some(batch) = seed {
            let (selected, _) = self
                .publish(
                    tenant,
                    &bound.layout.schema.name,
                    Intent::Populate(&bound),
                    &batch.rows,
                )
                .map_err(api_error)?;
            bound.progress()?.target = selected;
        }
        // The worker cannot inspect this catalog until the DDL fence drops.
        if let Activation::Scheduled(_, wake) = activation {
            wake()?;
        }
        self.select_directory(&mut catalog, directory.revision, bytes, Edit::Create(bound))?;
        Ok(true)
    }

    pub(crate) fn drop_view(
        &self,
        tenant: &str,
        name: &str,
        if_exists: bool,
    ) -> Result<bool, LokiApiError> {
        validate_name(name).map_err(api_error)?;
        let mut catalog = self.views.write()?;
        let _slot = self.writer()?;
        let Some(bound) = catalog.find(tenant, name) else {
            return if if_exists {
                Ok(false)
            } else {
                Err(api_error(invalid("unknown materialized view")))
            };
        };
        if catalog
            .views
            .iter()
            .map(|v| &v.definition)
            .chain(&catalog.detached)
            .any(|d| d.id != bound.definition.id && d.reads(tenant, name))
        {
            return Err(api_error(invalid(
                "remove dependent views before dropping their input",
            )));
        }
        let id = bound.definition.id.clone();
        let directory = catalog.changed(None, Some(&id))?;
        let bytes = self.directory_bytes(&directory)?;
        self.select_directory(&mut catalog, directory.revision, bytes, Edit::Drop(id))?;
        Ok(true)
    }
}
