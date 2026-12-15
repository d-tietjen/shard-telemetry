//! Typed inputs for block-local joins. The left table alone receives inserts.

use super::*;

/// A telemetry relation or a relational FROM clause. The untagged signal form
/// preserves definitions written before named projection inputs were available.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged, deny_unknown_fields)]
pub enum ViewSource {
    /// A direct physical telemetry input.
    Signal(AnalyticsRelation),
    /// An aliased table, optionally joined to one snapshot per inserted block.
    Tables {
        /// Only inserts into this relation invoke the trigger.
        left: ViewTable,
        /// Optional dimension lookup. Changes alone never invoke the trigger.
        join: Option<Box<ViewJoin>>,
    },
}

/// A typed relation or named target, optionally filtered and projected.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ViewTable {
    /// Exact tenant-local table or telemetry relation name.
    pub name: String,
    /// Qualifier used by the outer SELECT, or the table name.
    pub alias: String,
    /// Scalar fields and aliases. Empty exposes all visible fields.
    pub columns: Vec<ViewColumn>,
    /// Conjunctive filters evaluated before the join, on the underlying table.
    pub filters: Vec<ProjectionFilter>,
}

/// A block-local equijoin. Equal right keys contribute all their rows.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ViewJoin {
    /// Match policy for absent keys.
    pub kind: ViewJoinKind,
    /// Snapshot evaluated once per inserted block.
    pub right: ViewTable,
    /// Pairs of left and right field names after subquery projection.
    pub keys: Vec<(String, String)>,
}

/// Match behavior with ClickHouse's default join_use_nulls setting.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ViewJoinKind {
    /// Omit unmatched rows.
    Inner,
    /// Fill missing right fields with their type defaults.
    Left,
}

impl ViewTable {
    /// Expose all visible fields of this relation under its own name.
    #[must_use]
    pub fn named(name: &str) -> Self {
        Self {
            name: name.into(),
            alias: name.into(),
            columns: Vec::new(),
            filters: Vec::new(),
        }
    }

    pub(in crate::projection) fn projected(
        &self,
        schema: &ProjectionSchema,
    ) -> TelemetryResult<Vec<ProjectionColumn>> {
        validate_name(&self.name)?;
        validate_name(&self.alias)?;
        if self.columns.len() > MAX_COLUMNS || self.filters.len() > MAX_COLUMNS {
            return Err(invalid("too many view input terms"));
        }
        if self.columns.is_empty() {
            return Ok(schema.columns.clone());
        }
        let mut fields = Vec::with_capacity(self.columns.len());
        for field in &self.columns {
            validate_name(&field.source)?;
            validate_name(&field.name)?;
            if fields
                .iter()
                .any(|f: &ProjectionColumn| f.name == field.name)
            {
                return Err(invalid("duplicate subquery output name"));
            }
            let mut column = schema.columns[schema.index(&field.source)?].clone();
            column.name.clone_from(&field.name);
            fields.push(column);
        }
        Ok(fields)
    }
}

impl From<AnalyticsRelation> for ViewSource {
    fn from(value: AnalyticsRelation) -> Self {
        Self::Signal(value)
    }
}

impl ViewSource {
    pub(crate) fn topic(&self) -> Option<TopicId> {
        match self {
            Self::Signal(signal) => Some(signal.topic()),
            Self::Tables { left, .. } => AnalyticsRelation::parse(&left.name).map(|s| s.topic()),
        }
    }

    pub(super) fn tables(&self) -> impl Iterator<Item = &ViewTable> {
        let (left, right) = match self {
            Self::Signal(_) => (None, None),
            Self::Tables { left, join } => (Some(left), join.as_deref().map(|j| &j.right)),
        };
        left.into_iter().chain(right)
    }
}

impl<S: Clone + Into<ViewSource>> MaterializedView<S> {
    pub(in crate::projection) fn registered(&self) -> MaterializedView<ViewSource> {
        MaterializedView {
            name: self.name.clone(),
            target: self.target.clone(),
            source: self.source.clone().into(),
            columns: self.columns.clone(),
            filters: self.filters.clone(),
            distinct: self.distinct,
            order_by: self.order_by.clone(),
            limit: self.limit,
        }
    }
}
