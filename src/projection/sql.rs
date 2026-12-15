//! Restricted single-target SQL. Parse one statement, bind literals against
//! the pinned schema, then use the exact same scanner as typed queries.

use super::*;
mod materialized;
pub(crate) use materialized::{execute, mutating};

impl Storage {
    #[cfg(test)]
    pub(crate) fn sql(&self, tenant: &str, sql: &str) -> Result<ProjectionResult, LokiApiError> {
        self.query_sql(tenant, sql, None)
    }

    pub(crate) fn query_sql(
        &self,
        tenant: &str,
        sql: &str,
        detached: Option<usize>,
    ) -> Result<ProjectionResult, LokiApiError> {
        let mut statement = Statement::parse(sql).map_err(api_error)?;
        if statement.name == "system.view_refreshes" {
            let schema = super::materialized::Registry::refresh_schema();
            if statement.describe {
                statement.tail.end().map_err(api_error)?;
                if let Some(partitions) = detached {
                    self.load_views(partitions)?;
                }
                let version = self
                    .views
                    .visit_refreshes(tenant, detached.is_some(), |_, _| Ok(true))?;
                return schema.describe(self.work, version).map_err(api_error);
            }
            return statement.row_query(&schema, Some(super::materialized::MAX_VIEWS), |query| {
                self.select_refreshes(tenant, query, detached, &schema)
            });
        }
        if let Some(partitions) = detached {
            self.load_views(partitions)?;
        }
        let snapshot = self.open(tenant, &statement.name)?;
        statement.execute(&snapshot)
    }
}

impl ProjectionSnapshot<'_> {
    /// Run one SELECT or DESCRIBE against the already pinned target. The
    /// statement must name this target, even if another generation now exists.
    pub fn select_sql(&self, sql: &str) -> Result<ProjectionResult, LokiApiError> {
        Statement::parse(sql).map_err(api_error)?.execute(self)
    }
}

impl ProjectionSchema {
    fn describe(
        &self,
        work: crate::NativeQueryWorkLimits,
        version: ProjectionVersion,
    ) -> TelemetryResult<ProjectionResult> {
        work.winners(self.columns.len())?;
        let columns = ["name", "type"]
            .map(|name| ProjectionColumn {
                name: name.into(),
                kind: ProjectionType::String,
                nullable: false,
            })
            .to_vec();
        let mut bytes = 0usize;
        let mut rows = Vec::new();
        for field in &self.columns {
            let signature;
            let kind = match field.kind {
                ProjectionType::Bool => "Bool",
                ProjectionType::Int32 => "Int32",
                ProjectionType::UInt32 => "UInt32",
                ProjectionType::Int64 => "Int64",
                ProjectionType::UInt64 => "UInt64",
                ProjectionType::Float64 => "Float64",
                ProjectionType::String => "String",
                ProjectionType::AggregateFunction(state) => {
                    signature = state.to_string();
                    &signature
                }
            };
            let kind = if field.nullable {
                format!("Nullable({kind})")
            } else {
                kind.to_owned()
            };
            bytes += size_of::<Vec<ProjectionValue>>()
                + 2 * size_of::<ProjectionValue>()
                + field.name.len()
                + kind.len();
            if bytes > work.max_winner_bytes {
                return Err(invalid("projection schema exceeds query result capacity"));
            }
            rows.push(vec![
                ProjectionValue::String(field.name.clone()),
                ProjectionValue::String(kind),
            ]);
        }
        Ok(ProjectionResult {
            version,
            columns,
            rows,
        })
    }
}

struct Statement<'a> {
    name: String,
    describe: bool,
    columns: Vec<ViewColumn>,
    tail: Parser<'a>,
}

impl<'a> Statement<'a> {
    fn parse(sql: &'a str) -> TelemetryResult<Self> {
        if sql.len() > 16 * 1024 {
            return Err(invalid("projection SQL exceeds 16 KiB"));
        }
        let mut parser = Parser(sql);
        let describe = parser.keyword("DESCRIBE");
        let mut columns = Vec::new();
        if describe {
            parser.keyword("TABLE");
        } else {
            parser.expect("SELECT")?;
            if !parser.symbol("*") {
                loop {
                    if columns.len() >= MAX_COLUMNS {
                        return Err(invalid("too many projection columns"));
                    }
                    let column = parser.select_column()?;
                    if columns
                        .iter()
                        .any(|old: &ViewColumn| old.name == column.name)
                    {
                        return Err(invalid("duplicate projection output name"));
                    }
                    columns.push(column);
                    if !parser.symbol(",") {
                        break;
                    }
                }
            }
            parser.expect("FROM")?;
        }
        let mut name = parser.name()?;
        if name.eq_ignore_ascii_case("system") && parser.symbol(".") {
            parser.expect("view_refreshes")?;
            name = "system.view_refreshes".into();
        }
        Ok(Self {
            name,
            describe,
            columns,
            tail: parser,
        })
    }

    fn execute(
        mut self,
        snapshot: &ProjectionSnapshot<'_>,
    ) -> Result<ProjectionResult, LokiApiError> {
        if snapshot.schema().name != self.name {
            return Err(api_error(invalid("query does not name the pinned target")));
        }
        if self.describe {
            self.tail.end().map_err(api_error)?;
            return snapshot
                .schema()
                .describe(snapshot.storage.work, snapshot.version)
                .map_err(api_error);
        }
        if self.columns.iter().any(ViewColumn::computed) {
            let (filters, order_by, limit) = self
                .tail
                .clauses(snapshot.schema(), &self.columns)
                .map_err(api_error)?;
            return snapshot.aggregate(&ProjectionAggregate {
                columns: self.columns,
                filters,
                order_by,
                limit,
            });
        }
        self.row_query(snapshot.schema(), None, |query| snapshot.select(query))
    }

    fn row_query(
        mut self,
        schema: &ProjectionSchema,
        default_limit: Option<usize>,
        run: impl FnOnce(&ProjectionQuery) -> Result<ProjectionResult, LokiApiError>,
    ) -> Result<ProjectionResult, LokiApiError> {
        for column in &self.columns {
            if column.source != column.name
                && schema.columns.iter().any(|field| field.name == column.name)
            {
                return Err(api_error(invalid(
                    "projection alias shadows a stored column",
                )));
            }
        }
        let (columns, output): (Vec<_>, Vec<_>) =
            self.columns.into_iter().map(|c| (c.source, c.name)).unzip();
        let query = self
            .tail
            .query(schema, columns, default_limit)
            .map_err(api_error)?;
        let mut result = run(&query)?;
        for (field, name) in result.columns.iter_mut().zip(output) {
            field.name = name;
        }
        Ok(result)
    }
}

struct Parser<'a>(&'a str);

impl Parser<'_> {
    fn field(&mut self) -> TelemetryResult<String> {
        let left = self.name()?;
        if self.symbol(".") {
            return Ok(format!("{left}.{}", self.name()?));
        }
        Ok(left)
    }

    fn predicates(&mut self, schema: &ProjectionSchema) -> TelemetryResult<Vec<ProjectionFilter>> {
        let mut filters = Vec::new();
        if self.keyword("WHERE") {
            loop {
                if filters.len() >= MAX_COLUMNS {
                    return Err(invalid("too many projection predicates"));
                }
                let column = self.field()?;
                let kind = schema.columns[schema.index(&column)?].kind;
                let (op, value) = if self.keyword("IS") {
                    let negated = self.keyword("NOT");
                    self.expect("NULL")?;
                    (
                        if negated {
                            ProjectionOp::IsNotNull
                        } else {
                            ProjectionOp::IsNull
                        },
                        ProjectionValue::Null,
                    )
                } else {
                    let op = [
                        ("!=", ProjectionOp::Ne),
                        ("<>", ProjectionOp::Ne),
                        ("<=", ProjectionOp::Le),
                        (">=", ProjectionOp::Ge),
                        ("=", ProjectionOp::Eq),
                        ("<", ProjectionOp::Lt),
                        (">", ProjectionOp::Gt),
                    ]
                    .into_iter()
                    .find(|(symbol, _)| self.symbol(symbol))
                    .ok_or_else(|| invalid("unsupported projection predicate"))?
                    .1;
                    (op, self.literal(kind)?)
                };
                filters.push(ProjectionFilter { column, op, value });
                if !self.keyword("AND") {
                    break;
                }
            }
        }
        Ok(filters)
    }

    fn select_column(&mut self) -> TelemetryResult<ViewColumn> {
        let source = self.field()?;
        if !self.symbol("(") {
            let name = if self.keyword("AS") {
                self.name()?
            } else {
                source
                    .rsplit_once('.')
                    .map_or_else(|| source.clone(), |(_, field)| field.to_owned())
            };
            return Ok(ViewColumn { source, name });
        }
        let function = source.to_ascii_lowercase();
        let field = if (function == "count" && self.symbol("*"))
            || (matches!(function.as_str(), "count" | "countstate")
                && self.0.trim_start().starts_with(')'))
        {
            None
        } else {
            Some(self.field()?)
        };
        self.require_symbol(")")?;
        self.expect("AS")?;
        let name = self.name()?;
        Ok(match (function.as_str(), field.as_deref()) {
            ("count", None) => ViewColumn::count(&name),
            ("count", Some(field)) => ViewColumn::count_non_null(field, &name),
            ("sum", Some(field)) => ViewColumn::sum(field, &name),
            ("countstate", None) => ViewColumn::count_state(&name),
            ("tostartofminute", Some(field)) => {
                ViewColumn::bucket(ProjectionBucket::Minute, field, &name)
            }
            ("tostartofhour", Some(field)) => {
                ViewColumn::bucket(ProjectionBucket::Hour, field, &name)
            }
            ("tostartofday", Some(field)) => {
                ViewColumn::bucket(ProjectionBucket::Day, field, &name)
            }
            (function, Some(field)) => {
                if let Some(base) = function.strip_suffix("state") {
                    ViewColumn::state(ProjectionFunction::parse(base)?, field, &name)
                } else if let Some(base) = function.strip_suffix("merge") {
                    ViewColumn::merge(ProjectionFunction::parse(base)?, field, &name)
                } else {
                    return Err(invalid("unsupported grouped expression"));
                }
            }
            _ => return Err(invalid("unsupported grouped expression")),
        })
    }

    fn group_by(&mut self, columns: &[ViewColumn]) -> TelemetryResult<()> {
        let mut keys: Vec<_> = columns.iter().filter(|c| c.is_key()).collect();
        self.expect("GROUP")?;
        self.expect("BY")?;
        loop {
            let name = self.field()?;
            let i = keys
                .iter()
                .position(|key| key.name == name || key.source == name)
                .ok_or_else(|| invalid("duplicate or unselected GROUP BY key"))?;
            keys.swap_remove(i);
            if !self.symbol(",") {
                break;
            }
        }
        if !keys.is_empty() {
            return Err(invalid("every non-aggregate output must be a GROUP BY key"));
        }
        Ok(())
    }

    fn query(
        &mut self,
        schema: &ProjectionSchema,
        columns: Vec<String>,
        default_limit: Option<usize>,
    ) -> TelemetryResult<ProjectionQuery> {
        let (filters, order_by, limit) = self.clauses(schema, &[])?;
        let limit = limit
            .or(default_limit)
            .ok_or_else(|| invalid("expected LIMIT in projection query"))?;
        Ok(ProjectionQuery {
            columns,
            filters,
            order_by,
            limit,
        })
    }

    fn clauses(
        &mut self,
        schema: &ProjectionSchema,
        columns: &[ViewColumn],
    ) -> TelemetryResult<(Vec<ProjectionFilter>, Vec<ProjectionOrder>, Option<usize>)> {
        let filters = self.predicates(schema)?;
        if columns.iter().any(ViewColumn::computed) && columns.iter().any(ViewColumn::is_key) {
            self.group_by(columns)?;
        }
        let mut order_by = Vec::new();
        if self.keyword("ORDER") {
            self.expect("BY")?;
            loop {
                if order_by.len() >= MAX_COLUMNS {
                    return Err(invalid("too many projection order terms"));
                }
                let column = self.field()?;
                let descending = self.keyword("DESC");
                if !descending {
                    self.keyword("ASC");
                }
                let nulls_first = if self.keyword("NULLS") {
                    if self.keyword("FIRST") {
                        true
                    } else {
                        self.expect("LAST")?;
                        false
                    }
                } else {
                    false
                };
                order_by.push(ProjectionOrder {
                    column,
                    descending,
                    nulls_first,
                });
                if !self.symbol(",") {
                    break;
                }
            }
        }
        if !self.keyword("LIMIT") {
            self.end()?;
            return Ok((filters, order_by, None));
        }
        self.0 = self.0.trim_start();
        let digits = self.0.bytes().take_while(u8::is_ascii_digit).count();
        let limit = self.0[..digits]
            .parse()
            .map_err(|_| invalid("expected an unsigned projection LIMIT"))?;
        self.0 = &self.0[digits..];
        self.end()?;
        Ok((filters, order_by, Some(limit)))
    }

    fn symbol(&mut self, symbol: &str) -> bool {
        if let Some(rest) = self.0.trim_start().strip_prefix(symbol) {
            self.0 = rest;
            return true;
        }
        false
    }

    fn keyword(&mut self, word: &str) -> bool {
        let next = self.0.trim_start();
        if let Some((prefix, tail)) = next.split_at_checked(word.len())
            && prefix.eq_ignore_ascii_case(word)
            && !tail.starts_with(identifier_char)
        {
            self.0 = tail;
            return true;
        }
        false
    }

    fn expect(&mut self, word: &str) -> TelemetryResult<()> {
        if !self.keyword(word) {
            return Err(invalid(format!("expected {word} in projection query")));
        }
        Ok(())
    }

    fn end(&mut self) -> TelemetryResult<()> {
        self.symbol(";");
        if !self.0.trim().is_empty() {
            return Err(invalid(
                "unsupported projection clause or multiple statements",
            ));
        }
        Ok(())
    }

    fn name(&mut self) -> TelemetryResult<String> {
        self.0 = self.0.trim_start();
        let quote = if self.symbol("`") {
            Some('`')
        } else if self.symbol("\"") {
            Some('"')
        } else {
            None
        };
        let length = self.0.chars().take_while(|&c| identifier_char(c)).count();
        let name = &self.0[..length];
        validate_name(name)?;
        self.0 = &self.0[length..];
        if let Some(quote) = quote {
            self.0 = self
                .0
                .strip_prefix(quote)
                .ok_or_else(|| invalid("invalid quoted projection identifier"))?;
        }
        Ok(name.to_owned())
    }

    fn literal(&mut self, kind: ProjectionType) -> TelemetryResult<ProjectionValue> {
        let bad = || invalid("expected a literal of the projection column type");
        if self.keyword("NULL") {
            return Ok(ProjectionValue::Null);
        }
        match kind {
            ProjectionType::Bool => {
                if self.keyword("TRUE") {
                    return Ok(ProjectionValue::Bool(true));
                }
                if self.keyword("FALSE") {
                    return Ok(ProjectionValue::Bool(false));
                }
                return Err(bad());
            }
            ProjectionType::String => {
                if !self.symbol("'") {
                    return Err(bad());
                }
                let mut value = String::new();
                loop {
                    let (part, rest) = self.0.split_once('\'').ok_or_else(bad)?;
                    if part.contains('\\') {
                        return Err(invalid("unsupported projection string escape"));
                    }
                    value.push_str(part);
                    if let Some(tail) = rest.strip_prefix('\'') {
                        value.push('\'');
                        self.0 = tail;
                    } else {
                        self.0 = rest;
                        return Ok(ProjectionValue::String(value));
                    }
                }
            }
            _ => {}
        }
        self.0 = self.0.trim_start();
        let digits = self
            .0
            .bytes()
            .take_while(|b| b.is_ascii_digit() || matches!(b, b'+' | b'-' | b'.' | b'e' | b'E'))
            .count();
        let literal = &self.0[..digits];
        self.0 = &self.0[digits..];
        if self.0.starts_with(identifier_char) {
            return Err(bad());
        }
        Ok(match kind {
            ProjectionType::Int32 => ProjectionValue::Int32(literal.parse().map_err(|_| bad())?),
            ProjectionType::UInt32 => ProjectionValue::UInt32(literal.parse().map_err(|_| bad())?),
            ProjectionType::Int64 => ProjectionValue::Int64(literal.parse().map_err(|_| bad())?),
            ProjectionType::UInt64 => ProjectionValue::UInt64(literal.parse().map_err(|_| bad())?),
            ProjectionType::Float64 => {
                ProjectionValue::Float64(literal.parse().map_err(|_| bad())?)
            }
            _ => return Err(bad()),
        })
    }
}

fn identifier_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == '_'
}
