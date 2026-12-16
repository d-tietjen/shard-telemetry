//! Bounded borrowed source dictionary shared by the two logger destinations.
use eden_logger::declared::{Attribute, Source};
use shard_telemetry::{EdenLogOrigin, EdenLogSeverity};

use super::{SOURCE_SLOTS, SourceIndex, attrs, source_slot};
use crate::{Result, input::Row};

/// At most one source and one origin per accepted row. Source attributes
/// are borrowed from the pinned batch and packed into a single flat array.
pub struct Sources<'a> {
    entries: Vec<&'a Row>,
    fields: Vec<Attribute<'a>>,
    pub origins: Vec<EdenLogOrigin<'a>>,
}

pub const BYTES_PER_ROW: usize =
    size_of::<&Row>() + size_of::<Source<'static>>() + size_of::<EdenLogOrigin<'static>>();

impl<'a> Sources<'a> {
    pub fn index(rows: &'a [Row]) -> Result<Self> {
        let mut slots: SourceIndex = [None; SOURCE_SLOTS];
        let mut entries = Vec::new();
        let mut origins = Vec::new();
        entries.try_reserve_exact(rows.len())?;
        origins.try_reserve_exact(rows.len())?;
        let mut pairs = 0;
        for (ordinal, row) in rows.iter().enumerate() {
            let slot = &mut slots[source_slot(row)];
            // A collision can only create another entry. Never infer
            // resource or scope equality from the hash alone.
            let source = match *slot {
                Some((prior, source)) if row.same_context(&rows[prior]) => source,
                _ => {
                    let source = entries.len();
                    *slot = Some((ordinal, source));
                    entries.push(row);
                    pairs += row.resource.len() + row.scope.len();
                    source
                }
            };
            origins.push(EdenLogOrigin {
                source: source.try_into()?,
                severity: Some(EdenLogSeverity {
                    number: row.number,
                    text: &row.severity,
                }),
            });
        }
        let mut fields = Vec::new();
        fields.try_reserve_exact(pairs)?;
        for row in &entries {
            fields.extend(attrs(&row.resource));
            fields.extend(attrs(&row.scope));
        }
        Ok(Self {
            entries,
            fields,
            origins,
        })
    }

    pub fn views(&self) -> Result<Vec<Source<'_>>> {
        let mut sources = Vec::new();
        sources.try_reserve_exact(self.entries.len())?;
        let mut tail = self.fields.as_slice();
        for row in &self.entries {
            let (resource, more) = tail.split_at(row.resource.len());
            let (scope, rest) = more.split_at(row.scope.len());
            tail = rest;
            sources.push(Source {
                resource,
                resource_schema_url: &row.resource_url,
                scope_name: &row.scope_name,
                scope_version: &row.scope_version,
                scope,
                scope_schema_url: &row.scope_url,
            });
        }
        debug_assert!(tail.is_empty());
        Ok(sources)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::row;

    #[test]
    fn collisions_and_repeated_sources_keep_each_rows_original_context() -> Result<()> {
        let original = row();
        let mut collision = row();
        for i in 0..100_000 {
            collision.scope_url = i.to_string();
            if source_slot(&original) == source_slot(&collision) {
                break;
            }
        }
        assert_eq!(source_slot(&original), source_slot(&collision));
        assert_ne!(original.scope_url, collision.scope_url);
        let rows = [original, row(), collision, row()];
        let table = Sources::index(&rows)?;
        let views = table.views()?;
        assert_eq!(views.len(), 3);
        for (entry, row) in table.origins.iter().zip(&rows) {
            let source = &views[entry.source as usize];
            assert_eq!(source.scope_schema_url, row.scope_url);
            assert!(source.resource.iter().copied().eq(attrs(&row.resource)));
            assert!(source.scope.iter().copied().eq(attrs(&row.scope)));
        }
        Ok(())
    }
}
