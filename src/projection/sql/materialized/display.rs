//! Render the validated definition rather than retaining caller SQL text.

use super::*;
use std::fmt::{self, Display, Formatter};

impl Display for MaterializedView {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "CREATE MATERIALIZED VIEW {} ", self.name)?;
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
        write!(f, " FROM {}", self.source.name())?;
        for (i, filter) in self.filters.iter().enumerate() {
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
                ProjectionValue::String(v) => write!(f, "'{}'", v.replace('\'', "''"))?,
                ProjectionValue::State(_) => return Err(fmt::Error),
            }
        }
        if self.columns.iter().any(ViewColumn::computed)
            && self.columns.iter().any(ViewColumn::is_key)
        {
            let keys = self
                .columns
                .iter()
                .filter(|c| c.is_key())
                .map(|c| c.name.as_str())
                .collect::<Vec<_>>();
            write!(f, " GROUP BY {}", keys.join(", "))?;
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
