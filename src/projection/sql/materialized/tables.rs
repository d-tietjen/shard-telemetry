//! Parse the extended FROM clause separately from the direct signal path.
//! Bind literals against visible scalar fields, then recheck the complete
//! typed definition with the catalog fenced before selecting it.

use super::*;

impl Parser<'_> {
    pub(super) fn table_view(
        &mut self,
        store: &DurableTelemetryStore,
        tenant: &str,
        name: String,
        target: ViewTarget,
    ) -> TelemetryResult<MaterializedView<ViewSource>> {
        self.table_selection(store, tenant, name, target, None)
    }

    pub(super) fn table_selection(
        &mut self,
        store: &DurableTelemetryStore,
        tenant: &str,
        name: String,
        target: ViewTarget,
        previous: Option<&ProjectionSchema>,
    ) -> TelemetryResult<MaterializedView<ViewSource>> {
        let distinct = self.keyword("DISTINCT");
        let mut columns = self.fields()?;
        self.expect("FROM")?;
        let (left, mut schema) = self.table_input(store, tenant, previous)?;
        let kind = if self.keyword("LEFT") {
            self.keyword("OUTER");
            self.expect("JOIN")?;
            Some(ViewJoinKind::Left)
        } else if self.keyword("INNER") {
            self.expect("JOIN")?;
            Some(ViewJoinKind::Inner)
        } else if self.keyword("JOIN") {
            Some(ViewJoinKind::Inner)
        } else {
            None
        };
        let join = if let Some(kind) = kind {
            let (right, rhs) = self.table_input(store, tenant, previous)?;
            schema.columns.extend(rhs.columns);
            let keys = if self.keyword("USING") {
                self.require_symbol("(")?;
                let names = self.names()?;
                for field in &mut columns {
                    if names.contains(&field.source) {
                        field.source = format!("{}.{}", left.alias, field.source);
                    }
                }
                names.into_iter().map(|key| (key.clone(), key)).collect()
            } else {
                self.expect("ON")?;
                self.equality(&left.alias, &right.alias)?
            };
            Some(Box::new(ViewJoin { kind, right, keys }))
        } else {
            None
        };
        for field in &columns {
            if !field.computed() && field.source != field.name {
                let mut alias = schema.columns[schema.index(&field.source)?].clone();
                alias.name.clone_from(&field.name);
                schema.columns.push(alias);
            }
        }
        let (filters, order_by, limit) = self.clauses(&schema, &columns)?;
        Ok(MaterializedView {
            name,
            target,
            source: ViewSource::Tables { left, join },
            columns,
            filters,
            distinct,
            order_by,
            limit,
        })
    }

    fn fields(&mut self) -> TelemetryResult<Vec<ViewColumn>> {
        let mut columns = Vec::new();
        loop {
            if columns.len() >= MAX_COLUMNS {
                return Err(invalid("too many view fields"));
            }
            columns.push(self.select_column()?);
            if !self.symbol(",") {
                break;
            }
        }
        Ok(columns)
    }

    fn table_input(
        &mut self,
        store: &DurableTelemetryStore,
        tenant: &str,
        previous: Option<&ProjectionSchema>,
    ) -> TelemetryResult<(ViewTable, ProjectionSchema)> {
        let derived = self.symbol("(");
        let mut columns = Vec::new();
        if derived {
            self.expect("SELECT")?;
            if !self.symbol("*") {
                columns = self.fields()?;
            }
            self.expect("FROM")?;
        }
        let name = self.name()?;
        let schema = if let Some(signal) = AnalyticsRelation::parse(&name) {
            signal.scalar_schema()
        } else if let Some(schema) = previous.filter(|s| s.name == name) {
            if schema.columns.is_empty() {
                return Err(invalid("self-read requires declared result columns"));
            }
            schema.clone()
        } else {
            store
                .open_projection(tenant, &name)
                .map_err(|e| {
                    if e.is_bad_request() {
                        invalid(e.to_string())
                    } else {
                        TelemetryError::ObjectStoreUnavailable(e.to_string())
                    }
                })?
                .schema()
                .clone()
        };
        let filters = if derived {
            let predicates = self.predicates(&schema)?;
            self.require_symbol(")")?;
            predicates
        } else {
            Vec::new()
        };
        let alias = if self.keyword("AS") || self.bare_alias() {
            self.name()?
        } else {
            name.clone()
        };
        let table = ViewTable {
            name,
            alias,
            columns,
            filters,
        };
        let mut fields = table.projected(&schema)?;
        for field in &mut fields {
            field.name = format!("{}.{}", table.alias, field.name);
        }
        Ok((
            table,
            ProjectionSchema {
                name: schema.name,
                columns: fields,
            },
        ))
    }

    fn bare_alias(&self) -> bool {
        self.0
            .trim_start()
            .starts_with(|c: char| c.is_ascii_alphabetic() || c == '_' || c == '`' || c == '"')
            && ![
                "WHERE", "ORDER", "LIMIT", "GROUP", "INNER", "JOIN", "LEFT", "RIGHT", "FULL",
                "CROSS", "ANY", "ALL", "ASOF", "ON", "USING", "FINAL", "SETTINGS", "FORMAT",
                "UNION",
            ]
            .iter()
            .any(|word| Parser(self.0).keyword(word))
    }

    fn equality(&mut self, left: &str, right: &str) -> TelemetryResult<Vec<(String, String)>> {
        let mut keys = Vec::new();
        loop {
            if keys.len() >= MAX_COLUMNS {
                return Err(invalid("too many join keys"));
            }
            let first = self.name()?;
            self.require_symbol(".")?;
            let a = self.name()?;
            self.require_symbol("=")?;
            let second = self.name()?;
            self.require_symbol(".")?;
            let b = self.name()?;
            keys.push(if first == left && second == right {
                (a, b)
            } else if first == right && second == left {
                (b, a)
            } else {
                return Err(invalid("JOIN must compare one field from each input"));
            });
            if !self.keyword("AND") {
                break;
            }
        }
        Ok(keys)
    }

    pub(super) fn values(
        &mut self,
        store: &DurableTelemetryStore,
        tenant: &str,
        name: &str,
        mut columns: Vec<String>,
    ) -> Result<ProjectionVersion, LokiApiError> {
        let target = store.open_projection(tenant, name)?;
        let expected = target.version().generation;
        if columns.is_empty() {
            columns = target
                .schema()
                .columns
                .iter()
                .map(|field| field.name.clone())
                .collect();
        }
        let kinds = columns
            .iter()
            .map(|name| {
                target
                    .schema()
                    .index(name)
                    .map(|i| target.schema().columns[i].kind)
            })
            .collect::<TelemetryResult<Vec<_>>>()
            .map_err(api_error)?;
        drop(target);
        let mut rows = Vec::new();
        loop {
            self.require_symbol("(").map_err(api_error)?;
            let mut row = Vec::with_capacity(kinds.len());
            for (i, &kind) in kinds.iter().enumerate() {
                if i != 0 {
                    self.require_symbol(",").map_err(api_error)?;
                }
                row.push(self.literal(kind).map_err(api_error)?);
            }
            self.require_symbol(")").map_err(api_error)?;
            rows.push(row);
            if !self.symbol(",") {
                break;
            }
        }
        self.end().map_err(api_error)?;
        store.append_projection(tenant, name, expected, &ProjectionBatch { columns, rows })
    }
}
