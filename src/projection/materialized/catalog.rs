//! One bounded CAS directory for DDL. Its immutable definitions pin activation
//! positions. Normal inserts only touch their own target CURRENT objects.

use super::*;
use crate::SharedTelemetryObjectStore;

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
}

const KEY: &str = "catalog/materialized-v1/CURRENT";
const VIEWS: usize = 64;
const MAX_CATALOG: usize = 256 * 1024;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Directory {
    pub(super) revision: u64,
    definitions: Vec<Definition>,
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

    fn encode(&self, budget: usize) -> Result<Option<Vec<u8>>, LokiApiError> {
        // A recovery fence also advances the revision. Reserve the same
        // bytes and revision numbers as a user-initiated edit.
        let Some(growth) = self.restart_growth() else {
            return Ok(None);
        };
        let body = serde_json::to_vec(self).map_err(|_| api_error(corrupt()))?;
        if body.len().saturating_add(32).saturating_add(growth) > budget {
            return Ok(None);
        }
        let mut bytes = Vec::from(*blake3::hash(&body).as_bytes());
        bytes.extend(body);
        Ok(Some(bytes))
    }
}

impl Catalog {
    // A detached trigger still owns the last selected offset. Only DROP
    // releases its identity for removal from a shared target.
    pub(super) fn owns_cursor(&self, id: &str) -> bool {
        self.views.iter().any(|v| v.definition.id == id) || self.detached.iter().any(|v| v.id == id)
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
    ) -> Result<impl Drop + '_, LokiApiError> {
        let catalog = self.read()?;
        if catalog.find(tenant, name).is_some() || catalog.detached(tenant, name).is_some() {
            return Err(api_error(invalid(
                "cannot write directly to a materialized view",
            )));
        }
        Ok(catalog)
    }
}

impl MaterializedView {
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
        if directory.definitions.len() > VIEWS || directory.revision == 0 {
            return Err(api_error(corrupt()));
        }
        for record in directory.definitions {
            if record.start.len() != partitions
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
            if record.detached.is_some() {
                record.view.validate(self.work).map_err(api_error)?;
                catalog.detached.push(record);
                continue;
            }
            let bound = self.bind_view(record, false)?;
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
        if directory.definitions.len() > VIEWS {
            return Err(api_error(invalid("materialized view catalog is full")));
        }
        directory.encode(self.directory_budget())?.ok_or_else(|| {
            api_error(invalid(
                "materialized view catalog exceeds control capacity",
            ))
        })
    }

    pub(super) fn bind_view(
        &self,
        definition: Definition,
        create: bool,
    ) -> Result<Bound, LokiApiError> {
        self.bind_target(definition, create).map(|(view, _)| view)
    }

    // ATTACH advances the same selection that passed schema and cursor
    // validation. Reopening it would double the metadata reads.
    pub(super) fn bind_target(
        &self,
        definition: Definition,
        create: bool,
    ) -> Result<(Bound, TelemetryObjectTier<TargetStore<'_>>), LokiApiError> {
        let view = &definition.view;
        let (source, mut output) = view.validate(self.work).map_err(api_error)?;
        let owned = view.owned();
        let physical = match &view.target {
            ViewTarget::To(name) => name.clone(),
            ViewTarget::MergeTree { .. }
            | ViewTarget::SummingMergeTree { .. }
            | ViewTarget::AggregatingMergeTree { .. } => {
                format!("part_{}", definition.id)
            }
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
        definition
            .check_cursor(
                target.version().generation,
                target.tier.view_positions.as_deref(),
            )
            .map_err(api_error)?;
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
        if next.len() != definition.start.len()
            || next
                .iter()
                .zip(&definition.start)
                .any(|(offset, start)| offset < start)
        {
            return Err(api_error(corrupt()));
        }
        let errors = self.load_view_errors(&definition.id, next)?;
        let progress = Mutex::new(Progress {
            next: next.clone(),
            target: target.version(),
            errors,
        });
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
            progress,
        };
        Ok((bound, target.tier))
    }

    pub(crate) fn create_view(
        &self,
        tenant: &str,
        view: &MaterializedView,
        if_not_exists: bool,
        position: impl FnOnce() -> Result<Vec<u64>, LokiApiError>,
    ) -> Result<bool, LokiApiError> {
        self.create_with_rows(tenant, view, if_not_exists, position, None)
    }

    pub(crate) fn create_with_rows(
        &self,
        tenant: &str,
        view: &MaterializedView,
        if_not_exists: bool,
        position: impl FnOnce() -> Result<Vec<u64>, LokiApiError>,
        seed: Option<ProjectionBatch>,
    ) -> Result<bool, LokiApiError> {
        view.validate(self.work).map_err(api_error)?;
        let mut catalog = self.views.write()?;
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
        let start = position()?;
        // Leave room for a full-width u64 in every partition, even if the
        // initial vector consists entirely of zeros. A shared target stores
        // each trigger's cursor in the same 64 KiB selection.
        let cursors = if let ViewTarget::To(name) = &view.target {
            1 + catalog
                .views
                .iter()
                .map(|v| &v.definition)
                .chain(&catalog.detached)
                .filter(|old| {
                    old.tenant == tenant
                        && matches!(&old.view.target,ViewTarget::To(target) if target == name)
                })
                .count()
        } else {
            1
        };
        let bytes = cursors.saturating_mul(72usize.saturating_add(start.len().saturating_mul(21)));
        if start.is_empty() || bytes > crate::tier::VIEW_POSITION_BYTES {
            return Err(api_error(invalid(
                "view source positions exceed target pointer capacity",
            )));
        }
        let identity = serde_json::to_vec(&(tenant, view, catalog.revision, &start))
            .map_err(|_| api_error(corrupt()))?;
        let mut hash = blake3::Hasher::new();
        hash.update(&identity);
        if seed.is_some() {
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
            view: view.clone(),
            start,
            detached: None,
        };
        let directory = catalog.changed(Some(record.clone()), None)?;
        let bytes = self.directory_bytes(&directory)?;
        let bound = self.bind_view(record, true)?;
        if let Some(batch) = seed {
            let selected = self
                .publish(
                    tenant,
                    &bound.layout.schema.name,
                    Intent::Populate(&bound),
                    &batch.rows,
                )
                .map_err(api_error)?;
            bound.progress()?.target = selected;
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
        let id = bound.definition.id.clone();
        let directory = catalog.changed(None, Some(&id))?;
        let bytes = self.directory_bytes(&directory)?;
        self.select_directory(&mut catalog, directory.revision, bytes, Edit::Drop(id))?;
        Ok(true)
    }
}
