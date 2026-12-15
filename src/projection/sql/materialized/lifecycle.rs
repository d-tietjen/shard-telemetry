//! Accept only compatible, bounded changes, parsing the entire statement
//! before the caller enters the publication path.

use super::*;

impl Parser<'_> {
    pub(super) fn detach(&mut self) -> TelemetryResult<Command> {
        if !self.keyword("TABLE") {
            self.expect("VIEW")?;
        }
        let if_exists = self.keyword("IF");
        if if_exists {
            self.expect("EXISTS")?;
        }
        let name = self.name()?;
        let permanent = self.keyword("PERMANENTLY");
        self.keyword("SYNC");
        self.end()?;
        Ok(Command::Detach(name, permanent, if_exists))
    }

    pub(super) fn attach(&mut self) -> TelemetryResult<Command> {
        self.expect("TABLE")?;
        let if_not_exists = self.keyword("IF");
        if if_not_exists {
            self.expect("NOT")?;
            self.expect("EXISTS")?;
        }
        let name = self.name()?;
        self.end()?;
        Ok(Command::Attach(name, if_not_exists))
    }

    pub(super) fn alter(&mut self) -> TelemetryResult<Command> {
        self.expect("TABLE")?;
        let target = self.name()?;
        if self.keyword("MODIFY") {
            if self.keyword("REFRESH") {
                let schedule = self.schedule()?;
                if !schedule.columns.is_empty() {
                    return Err(invalid("MODIFY REFRESH cannot declare output columns"));
                }
                self.end()?;
                return Ok(Command::ModifyRefresh(target, schedule));
            }
            self.expect("QUERY")?;
            self.expect("SELECT")?;
            return Ok(if let Ok(query) = Parser(self.0).selection() {
                Command::Modify(target, query)
            } else {
                Command::Derived(target, None, self.0.to_owned())
            });
        }
        self.expect("ADD")?;
        self.expect("COLUMN")?;
        let column = self.declared_column()?;
        let default = if self.keyword("DEFAULT") {
            Some(self.literal(column.kind)?)
        } else {
            None
        };
        self.end()?;
        Ok(Command::Add(target, column, default))
    }

    pub(super) fn declared_column(&mut self) -> TelemetryResult<ProjectionColumn> {
        let name = self.name()?;
        let nullable = self.keyword("Nullable");
        if nullable {
            self.require_symbol("(")?;
        }
        let kind = match self.name()?.as_str() {
            "Bool" => ProjectionType::Bool,
            "Int32" => ProjectionType::Int32,
            "UInt32" => ProjectionType::UInt32,
            "Int64" => ProjectionType::Int64,
            "UInt64" => ProjectionType::UInt64,
            "Float64" => ProjectionType::Float64,
            "String" => ProjectionType::String,
            _ => return Err(invalid("expected a supported projection scalar type")),
        };
        if nullable {
            self.require_symbol(")")?;
        }
        Ok(ProjectionColumn {
            name,
            kind,
            nullable,
        })
    }
}
