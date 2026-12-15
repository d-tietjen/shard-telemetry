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
    insert: Option<Bound>,
    remove: Option<String>,
}

const KEY: &str = "catalog/materialized-v1/CURRENT";
const VIEWS: usize = 64;
const MAX_CATALOG: usize = 256 * 1024;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Directory {
    revision: u64,
    definitions: Vec<Definition>,
}

impl Directory {
    fn encode(&self, budget: usize) -> Result<Option<Vec<u8>>, LokiApiError> {
        let body = serde_json::to_vec(self).map_err(|_| api_error(corrupt()))?;
        if body.len().saturating_add(32) > budget {
            return Ok(None);
        }
        let mut bytes = Vec::from(*blake3::hash(&body).as_bytes());
        bytes.extend(body);
        Ok(Some(bytes))
    }
}

impl Catalog {
    pub(super) fn find(&self, tenant: &str, name: &str) -> Option<&Bound> {
        self.views
            .iter()
            .find(|v| v.definition.tenant == tenant && v.definition.view.name == name)
    }

    fn sort(&mut self) {
        self.views.sort_by(|a, b| {
            (&a.definition.tenant, &a.definition.view.name)
                .cmp(&(&b.definition.tenant, &b.definition.view.name))
        });
    }

    fn changed(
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
        Ok(self.read()?.find(tenant, name).map(|view| {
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
        if catalog.find(tenant, name).is_some() {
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
                    .views
                    .iter()
                    .any(|old| old.definition.id == record.id)
            {
                return Err(api_error(corrupt()));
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

    fn directory_bytes(&self, directory: &Directory) -> Result<Vec<u8>, LokiApiError> {
        if directory.definitions.len() > VIEWS {
            return Err(api_error(invalid("materialized view catalog is full")));
        }
        directory.encode(self.directory_budget())?.ok_or_else(|| {
            api_error(invalid(
                "materialized view catalog exceeds control capacity",
            ))
        })
    }

    fn bind_view(&self, definition: Definition, create: bool) -> Result<Bound, LokiApiError> {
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
            if found.kind != column.kind {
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
        Ok(Bound {
            definition,
            cleanup: Default::default(),
            layout: pack::Layout {
                schema: target.schema,
                digest: target.digest,
                order,
            },
            output,
            source,
            progress,
        })
    }

    pub(crate) fn create_view(
        &self,
        tenant: &str,
        view: &MaterializedView,
        if_not_exists: bool,
        position: impl FnOnce() -> Result<Vec<u64>, LokiApiError>,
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
        if self.exists(tenant, &view.name)? {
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
            1 + catalog.views.iter().filter(|old|old.definition.tenant == tenant
                && matches!(&old.definition.view.target,ViewTarget::To(target) if target == name)).count()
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
        let id = blake3::hash(&identity).to_hex().to_string();
        let record = Definition {
            id,
            tenant: tenant.into(),
            view: view.clone(),
            start,
        };
        let directory = catalog.changed(Some(record.clone()), None)?;
        let bytes = self.directory_bytes(&directory)?;
        let bound = self.bind_view(record, true)?;
        self.select_directory(&mut catalog, directory.revision, bytes, Some(bound), None)?;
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
        self.select_directory(&mut catalog, directory.revision, bytes, None, Some(id))?;
        Ok(true)
    }
}
