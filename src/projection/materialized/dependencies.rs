//! Resolve aliases under the existing catalog fence. Dependencies are tenant
//! local and follow the physical destination, including shared TO tables.

use super::catalog::Directory;
use super::*;

const MAX_DEPTH: usize = 8;

impl Definition {
    fn destination(&self) -> (&str, bool) {
        match &self.view.target {
            ViewTarget::To(name) => (name, false),
            _ => (&self.view.name, true),
        }
    }

    pub(super) fn reads(&self, tenant: &str, name: &str) -> bool {
        self.tenant == tenant
            && (self.view.source.tables().any(|t| t.name == name)
                || self
                    .refresh
                    .as_ref()
                    .is_some_and(|s| s.depends_on.iter().any(|d| d == name)))
    }
}

impl Directory {
    // Sort the full directory before activation. A cycle can be introduced by
    // adding a second TO writer even when every named alias is distinct.
    pub(super) fn ordered(&self) -> Result<Vec<usize>, LokiApiError> {
        let mut edges = Vec::new();
        for def in &self.definitions {
            let mut parents = Vec::new();
            for table in def.view.source.tables() {
                if AnalyticsRelation::parse(&table.name).is_some() {
                    continue;
                }
                if def.refresh.is_some() && table.name == def.view.name {
                    continue;
                }
                let alias = self
                    .definitions
                    .iter()
                    .find(|other| other.tenant == def.tenant && other.view.name == table.name);
                if def.refresh.is_none()
                    && alias.is_some_and(|d| d.refresh.is_some())
                    && matches!(&def.view.source, ViewSource::Tables { left, .. } if left.name == table.name)
                {
                    return Err(api_error(invalid(
                        "replacement views do not emit inserted blocks",
                    )));
                }
                if alias.is_some_and(|d| match def.detached {
                    None => d.detached.is_some(),
                    Some(DetachMode::Temporary) => d.detached == Some(DetachMode::Permanent),
                    Some(DetachMode::Permanent) => false,
                }) {
                    return Err(api_error(invalid("view input is detached")));
                }
                let destination =
                    alias.map_or((table.name.as_str(), false), Definition::destination);
                for (i, writer) in self.definitions.iter().enumerate() {
                    if writer.tenant == def.tenant && writer.destination() == destination {
                        parents.push(i);
                    }
                }
            }
            if let Some(schedule) = &def.refresh {
                // A scheduling edge need not be a FROM input. Validate both
                // graphs together before the first DDL write or reader open.
                for name in &schedule.depends_on {
                    let i = self
                        .definitions
                        .iter()
                        .position(|other| {
                            other.tenant == def.tenant
                                && other.view.name == *name
                                && other.refresh.is_some()
                                && other.detached.is_none()
                        })
                        .ok_or_else(|| {
                            api_error(invalid(
                                "DEPENDS ON requires an existing tenant-local refreshable view",
                            ))
                        })?;
                    parents.push(i);
                }
            }
            edges.push(parents);
        }
        let mut depths = vec![0; edges.len()];
        let mut order = Vec::with_capacity(edges.len());
        while order.len() < edges.len() {
            let before = order.len();
            for (i, parents) in edges.iter().enumerate() {
                if depths[i] != 0 || parents.iter().any(|&p| depths[p] == 0) {
                    continue;
                }
                depths[i] = 1 + parents.iter().map(|&p| depths[p]).max().unwrap_or_default();
                if depths[i] > MAX_DEPTH {
                    return Err(api_error(invalid(
                        "materialized view chain exceeds eight stages",
                    )));
                }
                order.push(i);
            }
            if order.len() == before {
                return Err(api_error(invalid("cyclic materialized view dependency")));
            }
        }
        Ok(order)
    }
}

impl Catalog {
    pub(super) fn named(&self, tenant: &str, name: &str) -> Result<(String, bool), LokiApiError> {
        validate_name(name).map_err(api_error)?;
        if self.detached(tenant, name).is_some() {
            return Err(api_error(invalid("view input is detached")));
        }
        Ok(self.find(tenant, name).map_or_else(
            || (name.to_owned(), false),
            |v| (v.layout.schema.name.clone(), v.definition.view.owned()),
        ))
    }

    pub(super) fn observed(
        &self,
        tenant: &str,
        physical: &str,
        owned: bool,
        selected: ProjectionVersion,
    ) -> Result<(), LokiApiError> {
        for bound in &self.views {
            if bound.definition.tenant == tenant
                && bound.layout.schema.name == physical
                && bound.definition.view.owned() == owned
            {
                bound.progress()?.target = selected;
            }
        }
        Ok(())
    }

    pub(super) fn children<'a>(
        &'a self,
        tenant: &'a str,
        physical: &'a str,
        owned: bool,
    ) -> impl Iterator<Item = &'a Bound> {
        self.views.iter().filter(move |v| {
            v.task.is_none()
                && v.definition.tenant == tenant
                && v.relations
                    .as_ref()
                    .is_some_and(|r| r.left().matches(physical, owned))
        })
    }
}

impl Storage {
    pub(super) fn bind_inputs(
        &self,
        catalog: &Catalog,
        tenant: &str,
        view: &MaterializedView<ViewSource>,
    ) -> Result<(read::ViewPlan, ProjectionSchema, Option<read::Relations>), LokiApiError> {
        self.bind_relations(catalog, tenant, view, None)
    }

    pub(super) fn bind_relations(
        &self,
        catalog: &Catalog,
        tenant: &str,
        view: &MaterializedView<ViewSource>,
        previous: Option<(&str, &[ProjectionColumn])>,
    ) -> Result<(read::ViewPlan, ProjectionSchema, Option<read::Relations>), LokiApiError> {
        read::Relations::bind(view, self.work, |name| {
            if let Some((physical, columns)) = previous
                && name == view.name
            {
                if columns.is_empty() {
                    return Err(api_error(invalid(
                        "self-read requires declared result columns",
                    )));
                }
                return Ok((
                    read::Relation::Projection {
                        physical: physical.into(),
                        owned: true,
                        summing: false,
                    },
                    ProjectionSchema {
                        name: name.into(),
                        columns: columns.to_vec(),
                    },
                ));
            }
            if let Some(signal) = AnalyticsRelation::parse(name) {
                return Ok((read::Relation::Signal(signal), signal.scalar_schema()));
            }
            let (physical, owned) = catalog.named(tenant, name)?;
            let (schema, summing) = if let Some(view) = catalog.find(tenant, name) {
                (view.output.clone(), view.definition.view.consolidates())
            } else if let Some(parent) = catalog.views.iter().find(|parent| {
                parent.definition.tenant == tenant
                    && matches!(&parent.definition.view.target, ViewTarget::To(to) if to == name)
            }) {
                // Parents bind first. Their active TO binding prevents schema
                // changes and includes the target's unprojected defaults. Only
                // reuse that schema. Each scan still pins its own generation.
                (parent.layout.schema.clone(), false)
            } else {
                let target = self.open_physical(tenant, &physical, owned, None)?;
                (target.schema().clone(), false)
            };
            Ok((
                read::Relation::Projection {
                    physical,
                    owned,
                    summing,
                },
                schema,
            ))
        })
    }

    pub(super) fn input_position(
        &self,
        catalog: &Catalog,
        tenant: &str,
        source: &ViewSource,
        position: impl FnOnce(TopicId) -> Result<Vec<u64>, LokiApiError>,
    ) -> Result<Vec<u64>, LokiApiError> {
        if let Some(topic) = source.topic() {
            return position(topic);
        }
        let ViewSource::Tables { left, .. } = source else {
            return Err(api_error(corrupt()));
        };
        let (physical, owned) = catalog.named(tenant, &left.name)?;
        Ok(vec![
            self.open_physical(tenant, &physical, owned, None)?
                .version()
                .generation,
        ])
    }
}
