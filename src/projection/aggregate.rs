//! Canonical expressions shared by the persisted definition, native API and SQL.
//! No general expression evaluator runs on incoming telemetry.

use super::*;

/// Fixed UTC buckets for signed Unix nanoseconds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProjectionBucket {
    /// Beginning of the UTC minute.
    Minute,
    /// Beginning of the UTC hour.
    Hour,
    /// Beginning of the UTC day.
    Day,
}

impl ProjectionBucket {
    pub(super) fn nanos(self) -> i64 {
        match self {
            Self::Minute => 60_000_000_000,
            Self::Hour => 3_600_000_000_000,
            Self::Day => 86_400_000_000_000,
        }
    }
}

/// A grouped SELECT on a named target. All non-aggregate outputs are keys.
/// The row and byte limits bound distinct groups even with a small LIMIT.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ProjectionAggregate {
    /// Keys, buckets and aggregates in output order. State and Merge can also
    /// reduce the entire filtered input without keys.
    pub columns: Vec<ViewColumn>,
    /// Conjunctive predicates on the stored columns, before grouping.
    pub filters: Vec<ProjectionFilter>,
    /// Output aliases, evaluated after the complete input has been grouped.
    pub order_by: Vec<ProjectionOrder>,
    /// Optional final limit. None returns every group or a capacity error.
    pub limit: Option<usize>,
}

pub(super) enum Expression<'a> {
    Key(&'a str),
    Bucket(ProjectionBucket, &'a str),
    Count(Option<&'a str>),
    Sum(&'a str),
    State(ProjectionFunction, Option<&'a str>),
    Merge(ProjectionFunction, &'a str),
}

impl ViewColumn {
    /// Group by a field under its stored name.
    #[must_use]
    pub fn key(field: &str) -> Self {
        Self {
            source: field.into(),
            name: field.into(),
        }
    }

    /// Group by the start of a UTC time bucket.
    #[must_use]
    pub fn bucket(unit: ProjectionBucket, field: &str, name: &str) -> Self {
        let function = match unit {
            ProjectionBucket::Minute => "toStartOfMinute",
            ProjectionBucket::Hour => "toStartOfHour",
            ProjectionBucket::Day => "toStartOfDay",
        };
        Self {
            source: format!("{function}({field})"),
            name: name.into(),
        }
    }

    /// Count every matching row, including duplicates.
    #[must_use]
    pub fn count(name: &str) -> Self {
        Self {
            source: "count()".into(),
            name: name.into(),
        }
    }

    /// Count matching rows with a non-NULL value in this field.
    #[must_use]
    pub fn count_non_null(field: &str, name: &str) -> Self {
        Self {
            source: format!("count({field})"),
            name: name.into(),
        }
    }

    /// Sum the present values of one integer field, widening to 64 bits.
    #[must_use]
    pub fn sum(field: &str, name: &str) -> Self {
        Self {
            source: format!("sum({field})"),
            name: name.into(),
        }
    }

    /// Accumulate every row, including rows with NULL fields.
    #[must_use]
    pub fn count_state(name: &str) -> Self {
        Self {
            source: "countState()".into(),
            name: name.into(),
        }
    }

    /// Produce one mergeable partial from the present values of a scalar field.
    #[must_use]
    pub fn state(function: ProjectionFunction, field: &str, name: &str) -> Self {
        Self {
            source: format!("{}State({field})", function.name()),
            name: name.into(),
        }
    }

    /// Finalize a field of matching aggregate states.
    #[must_use]
    pub fn merge(function: ProjectionFunction, field: &str, name: &str) -> Self {
        Self {
            source: format!("{}Merge({field})", function.name()),
            name: name.into(),
        }
    }

    pub(super) fn expression(&self) -> TelemetryResult<Expression<'_>> {
        use Expression::*;
        let Some((function, argument)) = self.source.split_once('(') else {
            validate_field(&self.source)?;
            return Ok(Key(&self.source));
        };
        let argument = argument
            .strip_suffix(')')
            .ok_or_else(|| invalid("invalid view expression"))?;
        if function == "count" && argument.is_empty() {
            return Ok(Count(None));
        }
        if function == "countState" && argument.is_empty() {
            return Ok(State(ProjectionFunction::Count, None));
        }
        validate_field(argument)?;
        if let Some(name) = function.strip_suffix("State") {
            return Ok(State(ProjectionFunction::parse(name)?, Some(argument)));
        }
        if let Some(name) = function.strip_suffix("Merge") {
            return Ok(Merge(ProjectionFunction::parse(name)?, argument));
        }
        match function {
            "count" => Ok(Count(Some(argument))),
            "sum" => Ok(Sum(argument)),
            "toStartOfMinute" => Ok(Bucket(ProjectionBucket::Minute, argument)),
            "toStartOfHour" => Ok(Bucket(ProjectionBucket::Hour, argument)),
            "toStartOfDay" => Ok(Bucket(ProjectionBucket::Day, argument)),
            _ => Err(invalid("unsupported grouping function")),
        }
    }

    pub(super) fn is_key(&self) -> bool {
        matches!(
            self.expression(),
            Ok(Expression::Key(_) | Expression::Bucket(_, _))
        )
    }

    pub(super) fn computed(&self) -> bool {
        self.source.contains('(')
    }
}
