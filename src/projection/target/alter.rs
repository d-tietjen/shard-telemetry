//! An ADD COLUMN publishes one replacement generation. The old and new
//! definitions are immutable, so a pinned reader always decodes the matching
//! packs, even if a writer loses its acknowledgement or crashes during ALTER.

use super::*;

impl Storage {
    pub(crate) fn add_column(
        &self,
        tenant: &str,
        name: &str,
        column: ProjectionColumn,
        default: Option<ProjectionValue>,
    ) -> Result<ProjectionVersion, LokiApiError> {
        validate_name(&column.name).map_err(api_error)?;
        if !matches!(
            column.kind,
            ProjectionType::Bool
                | ProjectionType::Int32
                | ProjectionType::Int64
                | ProjectionType::UInt32
                | ProjectionType::UInt64
                | ProjectionType::String
                | ProjectionType::Float64
        ) || default.as_ref().is_some_and(|value| {
            !value.valid_for(&column)
                || matches!(value, ProjectionValue::String(text) if text.len()>MAX_SCHEMA)
        }) {
            return Err(api_error(invalid(
                "unsupported column or incompatible default",
            )));
        }
        let _catalog = self.views.schema_change(tenant, name)?;
        let _slot = self.writer()?;
        let target = self.open_physical(tenant, name, false, None)?;
        let old = target.version();
        let generation = old
            .generation
            .checked_add(1)
            .ok_or_else(|| api_error(invalid("projection generation exhausted")))?;
        let mut schema = target.schema().clone();
        let mut defaults = target.defaults.clone();
        if let Some(value) = default {
            defaults.insert(column.name.clone(), value);
        }
        let width = schema.columns.len();
        schema.columns.push(column);
        schema.validate().map_err(api_error)?;
        let definition = Definition {
            format: FORMAT,
            tenant: tenant.into(),
            schema,
            defaults,
        };
        let (digest, bytes) = definition.encode(self.work.max_control_object_bytes)?;

        // Preflight the complete rewrite under the ordinary row, winner-byte
        // and pack limits before publishing anything.
        let limit = usize::try_from(old.rows)
            .map_err(|_| api_error(invalid("projection is too large to alter")))?;
        let mut rows = target
            .select(&ProjectionQuery {
                limit,
                ..Default::default()
            })?
            .rows;
        let fields = &definition.schema.columns;
        materialized::complete_rows(
            &mut rows,
            fields.iter(),
            width,
            &definition.defaults,
            self.work.max_winner_bytes,
        )
        .map_err(api_error)?;
        let layout = pack::Layout {
            order: (0..fields.len()).collect(),
            schema: definition.schema,
            digest,
        };
        let staged = pack::stage(
            self,
            &layout,
            &rows,
            ProjectionVersion {
                generation: old.generation,
                rows: 0,
            },
            target.tier.root().next_block_id,
        )
        .map_err(api_error)?;
        drop(rows);
        let mut tier = target.tier;
        tier.projection_schema_revision = Some(digest);
        if layout
            .schema
            .prepare_snapshot(&definition.defaults, &mut tier)
            > self.work.max_control_object_bytes
        {
            return Err(api_error(invalid(
                "projection revision exceeds fresh snapshot capacity",
            )));
        }
        let store = tier.object_store();
        store
            .put_bytes_if_absent(&store.revision_key(digest), &bytes)
            .map_err(api_error)?;
        let (source, _files) = staged.unzip();
        let mut selected = tier
            .replace_view_rows(source, Vec::new())
            .map_err(api_error)?;
        drop(_files);
        drop(_slot);
        drop(_catalog);
        selected.reclaim_after_selection();
        Ok(ProjectionVersion {
            generation,
            rows: old.rows,
        })
    }
}
