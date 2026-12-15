//! Render the validated definition rather than retaining caller SQL text.

use super::*;
use std::fmt::{self, Display, Formatter};

impl<S: Clone + Into<ViewSource>> Display for MaterializedView<S> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        self.render(f, None)
    }
}

impl Display for MaterializedViewStatus {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        self.definition.render(f, self.refresh.as_ref())
    }
}

impl<S: Clone + Into<ViewSource>> MaterializedView<S> {
    fn render(&self, f: &mut Formatter<'_>, schedule: Option<&RefreshSchedule>) -> fmt::Result {
        write!(f, "CREATE MATERIALIZED VIEW {} ", self.name)?;
        if let Some(schedule) = schedule {
            write!(f, "{schedule} ")?;
        }
        match &self.target {
            ViewTarget::To(name) => write!(f, "TO {name}")?,
            ViewTarget::MergeTree { order_by }
            | ViewTarget::SummingMergeTree { order_by }
            | ViewTarget::AggregatingMergeTree { order_by } => {
                let engine = if matches!(self.target, ViewTarget::SummingMergeTree { .. }) {
                    "SummingMergeTree"
                } else if matches!(self.target, ViewTarget::AggregatingMergeTree { .. }) {
                    "AggregatingMergeTree"
                } else {
                    "MergeTree"
                };
                write!(f, "ENGINE = {engine} ORDER BY ")?;
                if order_by.is_empty() {
                    write!(f, "tuple()")?;
                } else {
                    write!(f, "({})", order_by.join(", "))?;
                }
            }
        }
        if schedule.is_some_and(|s| s.empty) {
            write!(f, " EMPTY")?;
        }
        write!(f, " AS SELECT ")?;
        if self.distinct {
            write!(f, "DISTINCT ")?;
        }
        for (i, column) in self.columns.iter().enumerate() {
            if i > 0 {
                write!(f, ", ")?;
            }
            write!(f, "{}", column.source)?;
            if column.source != column.name {
                write!(f, " AS {}", column.name)?;
            }
        }
        write!(f, " FROM ")?;
        match self.source.clone().into() {
            ViewSource::Signal(signal) => write!(f, "{}", signal.name())?,
            ViewSource::Tables { left, join } => {
                write!(f, "{left}")?;
                if let Some(join) = join {
                    let kind = if join.kind == ViewJoinKind::Inner {
                        "INNER"
                    } else {
                        "LEFT"
                    };
                    write!(f, " {kind} JOIN {} ON ", join.right)?;
                    for (i, (a, b)) in join.keys.iter().enumerate() {
                        if i > 0 {
                            write!(f, " AND ")?;
                        }
                        write!(f, "{}.{a} = {}.{b}", left.alias, join.right.alias)?;
                    }
                }
            }
        }
        predicates(f, &self.filters)?;
        if self.columns.iter().any(ViewColumn::computed)
            && self.columns.iter().any(ViewColumn::is_key)
        {
            let keys = self
                .columns
                .iter()
                .filter(|c| c.is_key())
                .map(|c| c.name.as_str())
                .collect::<Vec<_>>();
            if !keys.is_empty() {
                write!(f, " GROUP BY {}", keys.join(", "))?;
            }
        }
        for (i, term) in self.order_by.iter().enumerate() {
            let prefix = if i == 0 { " ORDER BY " } else { ", " };
            let direction = if term.descending { "DESC" } else { "ASC" };
            let nulls = if term.nulls_first { "FIRST" } else { "LAST" };
            write!(f, "{prefix} {} {direction} NULLS {nulls}", term.column)?;
        }
        if let Some(limit) = self.limit {
            write!(f, " LIMIT {limit}")?;
        }
        Ok(())
    }
}

fn predicates(f: &mut Formatter<'_>, filters: &[ProjectionFilter]) -> fmt::Result {
    for (i, filter) in filters.iter().enumerate() {
        let conjunction = if i == 0 { "WHERE" } else { "AND" };
        let op = match filter.op {
            ProjectionOp::Eq => "=",
            ProjectionOp::Ne => "!=",
            ProjectionOp::Le => "<=",
            ProjectionOp::Lt => "<",
            ProjectionOp::Ge => ">=",
            ProjectionOp::Gt => ">",
            ProjectionOp::IsNull => "IS",
            ProjectionOp::IsNotNull => "IS NOT",
        };
        write!(f, " {conjunction} {} {op} ", filter.column)?;
        match &filter.value {
            ProjectionValue::Null => write!(f, "NULL")?,
            ProjectionValue::Bool(v) => write!(f, "{v}")?,
            ProjectionValue::Int32(v) => write!(f, "{v}")?,
            ProjectionValue::UInt32(v) => write!(f, "{v}")?,
            ProjectionValue::Int64(v) => write!(f, "{v}")?,
            ProjectionValue::UInt64(v) => write!(f, "{v}")?,
            ProjectionValue::Float64(v) => write!(f, "{v}")?,
            ProjectionValue::State(_) => return Err(fmt::Error),
            ProjectionValue::String(v) => write!(f, "'{}'", v.replace('\'', "''"))?,
        }
    }
    Ok(())
}

impl Display for ViewTable {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        if self.columns.is_empty() && self.filters.is_empty() {
            write!(f, "{}", self.name)?;
        } else {
            write!(f, "(SELECT ")?;
            if self.columns.is_empty() {
                write!(f, "*")?;
            }
            for (i, field) in self.columns.iter().enumerate() {
                if i != 0 {
                    write!(f, ", ")?;
                }
                write!(f, "{}", field.source)?;
                if field.name != field.source {
                    write!(f, " AS {}", field.name)?;
                }
            }
            write!(f, " FROM {}", self.name)?;
            predicates(f, &self.filters)?;
            write!(f, ")")?;
        }
        write!(f, " AS {}", self.alias)
    }
}
