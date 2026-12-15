//! Parse the supported incremental DDL and explicit log inserts completely
//! before mutating either the catalog or a source partition.

use super::*;
use crate::{AnalyticsRelation, DurableTelemetryStore, OtlpLogEvent};

mod display;
mod lifecycle;
mod refresh;
mod tables;

enum Command {
    Create(MaterializedView, bool, bool),
    Scheduled(String, ViewTarget, bool, RefreshSchedule, String),
    Refresh(String),
    Wait(String),
    Cancel(String),
    Stop(String),
    Start(String),
    ModifyRefresh(String, RefreshSchedule),
    Tables(String, ViewTarget, bool, bool, String),
    Values(String, Vec<String>, String),
    Detach(String, bool, bool),
    Attach(String, bool),
    Modify(String, ProjectionSelect),
    Add(String, ProjectionColumn, Option<ProjectionValue>),
    Backfill(String, Vec<String>, ProjectionSelect),
    Derived(String, Option<Vec<String>>, String),
    Drop(String, bool),
    Optimize(String),
    Show(String),
    List,
    Query,
    Insert(Vec<OtlpLogEvent>, InsertSettings),
}

pub(crate) fn mutating(sql: &str) -> bool {
    [
        "CREATE", "DROP", "INSERT", "OPTIMIZE", "DETACH", "ATTACH", "ALTER", "SYSTEM",
    ]
    .iter()
    .any(|verb| Parser(sql).keyword(verb))
}

pub(crate) fn execute(
    store: &DurableTelemetryStore,
    tenant: &str,
    sql: &str,
) -> Result<ViewStatement, LokiApiError> {
    if sql.len() > 16 * 1024 {
        return Err(api_error(invalid("materialized view SQL exceeds 16 KiB")));
    }
    Ok(match Parser(sql).command().map_err(api_error)? {
        Command::Create(view, if_not_exists, populate) => ViewStatement::Created(if populate {
            store.populate_materialized_view(tenant, &view, if_not_exists)?
        } else {
            store.create_materialized_view(tenant, &view, if_not_exists)?
        }),
        Command::Tables(name, target, if_not_exists, populate, sql) => {
            let view = Parser(&sql)
                .table_view(store, tenant, name, target)
                .map_err(api_error)?;
            ViewStatement::Created(if populate {
                store.populate_materialized_view(tenant, &view, if_not_exists)?
            } else {
                store.create_materialized_view(tenant, &view, if_not_exists)?
            })
        }
        Command::Scheduled(name, target, if_not_exists, schedule, sql) => {
            let view = if let Ok(query) = Parser(&sql).selection() {
                query.bind(name, target).registered()
            } else {
                let previous = ProjectionSchema {
                    name: name.clone(),
                    columns: schedule.columns.clone(),
                };
                Parser(&sql)
                    .table_selection(store, tenant, name, target, Some(&previous))
                    .map_err(api_error)?
            };
            ViewStatement::Created(store.create_refreshable_view(
                tenant,
                &view,
                &schedule,
                if_not_exists,
            )?)
        }
        Command::Refresh(name) => {
            store.refresh_materialized_view(tenant, &name)?;
            ViewStatement::RefreshRequested
        }
        Command::Stop(name) => ViewStatement::Stopped(store.stop_materialized_view(tenant, &name)?),
        Command::Start(name) => {
            ViewStatement::Started(store.start_materialized_view(tenant, &name)?)
        }
        Command::ModifyRefresh(name, schedule) => {
            store.modify_materialized_view_refresh(tenant, &name, &schedule)?;
            ViewStatement::Altered
        }
        Command::Wait(name) => ViewStatement::Waited(store.wait_materialized_view(tenant, &name)?),
        Command::Cancel(name) => {
            ViewStatement::Cancelled(store.cancel_materialized_view(tenant, &name)?)
        }
        Command::Values(name, columns, values) => {
            ViewStatement::Appended(Parser(&values).values(store, tenant, &name, columns)?)
        }
        Command::Detach(name, permanent, if_exists) => ViewStatement::Detached(
            store.detach_materialized_view(tenant, &name, permanent, if_exists)?,
        ),
        Command::Attach(name, if_not_exists) => {
            ViewStatement::Attached(store.attach_materialized_view(tenant, &name, if_not_exists)?)
        }
        Command::Modify(name, query) => {
            store.modify_materialized_view_query(tenant, &name, query)?;
            ViewStatement::Altered
        }
        Command::Add(name, column, default) => {
            store.add_projection_column(tenant, &name, column, default)?;
            ViewStatement::Altered
        }
        Command::Backfill(name, columns, select) => ViewStatement::Backfilled(
            store.insert_projection_select(tenant, &name, &columns, select)?,
        ),
        Command::Derived(name, columns, source) => {
            let view = Parser(&source)
                .table_view(
                    store,
                    tenant,
                    name.clone(),
                    ViewTarget::MergeTree {
                        order_by: Vec::new(),
                    },
                )
                .map_err(api_error)?;
            let query = ProjectionSelect::from(&view);
            if let Some(columns) = columns {
                ViewStatement::Backfilled(
                    store.insert_projection_select(tenant, &name, &columns, query)?,
                )
            } else {
                store.modify_materialized_view_query(tenant, &name, query)?;
                ViewStatement::Altered
            }
        }
        Command::Drop(name, if_exists) => {
            ViewStatement::Dropped(store.drop_materialized_view(tenant, &name, if_exists)?)
        }
        Command::List => ViewStatement::Tables(
            store
                .materialized_views(tenant)?
                .into_iter()
                .map(|status| status.definition.name)
                .collect(),
        ),
        Command::Show(name) => {
            let status = store
                .materialized_views(tenant)?
                .into_iter()
                .find(|status| status.definition.name == name)
                .ok_or_else(|| api_error(invalid("unknown materialized view")))?;
            ViewStatement::Definition(status.to_string())
        }
        Command::Optimize(name) => {
            ViewStatement::Optimized(store.optimize_materialized_view(tenant, &name)?)
        }
        Command::Query => ViewStatement::Rows(store.query_projection_sql(tenant, sql)?),
        Command::Insert(events, settings) => ViewStatement::Inserted(
            store.append_log_events_with_settings(tenant, events, true, settings)?,
        ),
    })
}

impl Parser<'_> {
    fn command(&mut self) -> TelemetryResult<Command> {
        if self.keyword("CREATE") {
            return self.create();
        }
        if self.keyword("SYSTEM") {
            return self.system();
        }
        if self.keyword("ALTER") {
            return self.alter();
        }
        if self.keyword("DETACH") {
            return self.detach();
        }
        if self.keyword("ATTACH") {
            return self.attach();
        }
        if self.keyword("OPTIMIZE") {
            self.expect("TABLE")?;
            let name = self.name()?;
            self.expect("FINAL")?;
            self.end()?;
            return Ok(Command::Optimize(name));
        }
        if self.keyword("DROP") {
            self.view_kind()?;
            let if_exists = self.keyword("IF");
            if if_exists {
                self.expect("EXISTS")?;
            }
            let name = self.name()?;
            self.end()?;
            return Ok(Command::Drop(name, if_exists));
        }
        if self.keyword("SHOW") {
            if self.keyword("TABLES") {
                self.end()?;
                return Ok(Command::List);
            }
            self.expect("CREATE")?;
            self.view_kind()?;
            let name = self.name()?;
            self.end()?;
            return Ok(Command::Show(name));
        }
        if self.keyword("INSERT") {
            return self.insert();
        }
        if self.keyword("SELECT") || self.keyword("DESCRIBE") {
            return Ok(Command::Query);
        }
        Err(invalid("unsupported materialized view statement"))
    }

    fn view_kind(&mut self) -> TelemetryResult<()> {
        if !self.keyword("TABLE") {
            self.keyword("MATERIALIZED");
            self.expect("VIEW")?;
        }
        Ok(())
    }

    fn create(&mut self) -> TelemetryResult<Command> {
        self.expect("MATERIALIZED")?;
        self.expect("VIEW")?;
        let if_not_exists = self.keyword("IF");
        if if_not_exists {
            self.expect("NOT")?;
            self.expect("EXISTS")?;
        }
        let name = self.name()?;
        let schedule = self
            .keyword("REFRESH")
            .then(|| self.schedule())
            .transpose()?;
        let target = if self.keyword("TO") {
            ViewTarget::To(self.name()?)
        } else {
            self.expect("ENGINE")?;
            self.symbol("=");
            let summing = self.keyword("SummingMergeTree");
            let aggregating = !summing && self.keyword("AggregatingMergeTree");
            if !summing && !aggregating {
                self.expect("MergeTree")?;
            }
            if self.symbol("(") {
                self.require_symbol(")")?;
            }
            self.expect("ORDER")?;
            self.expect("BY")?;
            let order_by = if self.keyword("tuple") {
                self.require_symbol("(")?;
                self.require_symbol(")")?;
                Vec::new()
            } else if self.symbol("(") {
                self.names()?
            } else {
                vec![self.name()?]
            };
            if summing {
                ViewTarget::SummingMergeTree { order_by }
            } else if aggregating {
                ViewTarget::AggregatingMergeTree { order_by }
            } else {
                ViewTarget::MergeTree { order_by }
            }
        };
        if let Some(mut schedule) = schedule {
            if !matches!(target, ViewTarget::MergeTree { .. }) {
                return Err(invalid("REFRESH requires an owned MergeTree target"));
            }
            schedule.empty = self.keyword("EMPTY");
            self.expect("AS")?;
            self.expect("SELECT")?;
            return Ok(Command::Scheduled(
                name,
                target,
                if_not_exists,
                schedule,
                self.0.to_owned(),
            ));
        }
        let populate = self.keyword("POPULATE");
        if populate && matches!(&target, ViewTarget::To(_)) {
            return Err(invalid("TO and POPULATE are incompatible"));
        }
        self.expect("AS")?;
        self.expect("SELECT")?;
        if let Ok(query) = Parser(self.0).selection() {
            return Ok(Command::Create(
                query.bind(name, target),
                if_not_exists,
                populate,
            ));
        }
        Ok(Command::Tables(
            name,
            target,
            if_not_exists,
            populate,
            self.0.to_owned(),
        ))
    }

    fn selection(&mut self) -> TelemetryResult<ProjectionSelect> {
        let distinct = self.keyword("DISTINCT");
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
        self.expect("FROM")?;
        let source = AnalyticsRelation::parse(&self.name()?)
            .ok_or_else(|| invalid("view requires a telemetry input relation"))?;
        let mut schema = source.scalar_schema();
        for field in &columns {
            if !field.computed() && field.source != field.name {
                let mut alias = schema.columns[schema.index(&field.source)?].clone();
                alias.name.clone_from(&field.name);
                schema.columns.push(alias);
            }
        }
        let (filters, order_by, limit) = self.clauses(&schema, &columns)?;
        Ok(ProjectionSelect {
            source,
            columns,
            filters,
            distinct,
            order_by,
            limit,
        })
    }

    pub(super) fn require_symbol(&mut self, symbol: &str) -> TelemetryResult<()> {
        if self.symbol(symbol) {
            Ok(())
        } else {
            Err(invalid(format!(
                "expected {symbol} in materialized view statement"
            )))
        }
    }

    fn names(&mut self) -> TelemetryResult<Vec<String>> {
        let mut names = Vec::new();
        loop {
            let name = self.name()?;
            if names.len() >= MAX_COLUMNS || names.contains(&name) {
                return Err(invalid("duplicate or excessive column names"));
            }
            names.push(name);
            if !self.symbol(",") {
                break;
            }
        }
        self.require_symbol(")")?;
        Ok(names)
    }

    fn insert(&mut self) -> TelemetryResult<Command> {
        self.expect("INTO")?;
        let target = self.name()?;
        let names = if self.symbol("(") {
            self.names()?
        } else {
            Vec::new()
        };
        if self.keyword("SELECT") {
            return Ok(if let Ok(query) = Parser(self.0).selection() {
                Command::Backfill(target, names, query)
            } else {
                Command::Derived(target, Some(names), self.0.to_owned())
            });
        }
        if AnalyticsRelation::parse(&target).is_none() {
            self.expect("VALUES")?;
            return Ok(Command::Values(target, names, self.0.to_owned()));
        }
        if target != "logs" || names.is_empty() {
            return Err(invalid(
                "explicit VALUES inserts require logs and a column list",
            ));
        }
        let schema = AnalyticsRelation::Logs.scalar_schema();
        let mut settings = InsertSettings::default();
        if self.keyword("SETTINGS") {
            self.expect("materialized_views_ignore_errors")?;
            self.require_symbol("=")?;
            settings.materialized_views_ignore_errors = if self.keyword("TRUE") {
                true
            } else if self.keyword("FALSE") {
                false
            } else {
                match self.literal(ProjectionType::UInt32)? {
                    ProjectionValue::UInt32(0) => false,
                    ProjectionValue::UInt32(1) => true,
                    _ => {
                        return Err(invalid(
                            "expected materialized_views_ignore_errors = 0 or 1",
                        ));
                    }
                }
            };
        }
        self.expect("VALUES")?;
        let mut events = Vec::new();
        loop {
            self.require_symbol("(")?;
            let mut event = OtlpLogEvent::default();
            for (i, name) in names.iter().enumerate() {
                if i != 0 {
                    self.require_symbol(",")?;
                }
                let value = self.literal(schema.columns[schema.index(name)?].kind)?;
                match (name.as_str(), value) {
                    ("message", ProjectionValue::String(value)) => event.message = value.into(),
                    ("timestamp", ProjectionValue::Int64(value)) if value >= 0 => {
                        event.timestamp_unix_nanos = value as u64
                    }
                    ("observed_timestamp", ProjectionValue::Int64(value)) if value >= 0 => {
                        event.observed_timestamp_unix_nanos = value as u64
                    }
                    ("severity_number", ProjectionValue::Int32(value)) => {
                        event.severity_number = value
                    }
                    ("severity_text", ProjectionValue::String(value)) => {
                        event.severity_text = value.into()
                    }
                    ("event_name", ProjectionValue::String(value)) => {
                        event.event_name = value.into()
                    }
                    ("flags", ProjectionValue::UInt32(value)) => event.flags = value,
                    _ => return Err(invalid("unsupported log insert column or value")),
                }
            }
            self.require_symbol(")")?;
            events.push(event);
            if !self.symbol(",") {
                break;
            }
        }
        self.end()?;
        Ok(Command::Insert(events, settings))
    }
}
