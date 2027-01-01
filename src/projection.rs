//! Named, tenant-local result sets in the existing immutable object tier.
//! Each append advances one target generation. Reading never opens a source stripe.

use std::sync::Arc;

use serde::{Deserialize, Serialize};
use tokio::sync::SemaphorePermit;

use crate::{CatalogPage, LokiApiError, TelemetryError, TelemetryObjectTier, TelemetryResult};

pub(crate) mod materialized;
pub use materialized::{
    InsertSettings, MaterializedView, MaterializedViewStatus, ProjectionSelect, RefreshEvery,
    RefreshInterval, RefreshSchedule, RefreshSettings, ViewColumn, ViewJoin, ViewJoinKind,
    ViewSource, ViewStatement, ViewTable, ViewTarget,
};
mod aggregate;
pub use aggregate::{ProjectionAggregate, ProjectionBucket};
mod pack;
pub(crate) mod read;
pub(crate) mod sql;
mod state;
pub use state::{ProjectionFunction, ProjectionState, ProjectionStateType};
mod target;
#[cfg(test)]
mod tests;

pub(crate) use target::Storage;
use target::TargetStore;
type ColumnDefaults = std::collections::BTreeMap<String, ProjectionValue>;

const MAX_COLUMNS: usize = 64;
const MAX_NAME: usize = 128;
const MAX_SCHEMA: usize = 32 * 1024;

/// Types stored losslessly in a named projection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ProjectionType {
    /// Boolean.
    Bool,
    /// Signed 32-bit integer.
    Int32,
    /// Unsigned 32-bit integer.
    UInt32,
    /// Signed 64-bit integer.
    Int64,
    /// Unsigned 64-bit integer.
    UInt64,
    /// Finite IEEE 754 double.
    Float64,
    /// UTF-8 text.
    String,
    /// A mergeable state with a fixed input signature.
    AggregateFunction(ProjectionStateType),
}

impl ProjectionType {
    // Shared default for a required destination and an empty reduction.
    fn default_value(self) -> ProjectionValue {
        match self {
            Self::Bool => ProjectionValue::Bool(false),
            Self::Int32 => ProjectionValue::Int32(0),
            Self::UInt32 => ProjectionValue::UInt32(0),
            Self::Int64 => ProjectionValue::Int64(0),
            Self::UInt64 => ProjectionValue::UInt64(0),
            Self::Float64 => ProjectionValue::Float64(0.0),
            Self::String => ProjectionValue::String(String::new()),
            Self::AggregateFunction(signature) => signature.encode(&state::Accumulator::default()),
        }
    }
}

/// A field in a target schema or SELECT result. Names are case-sensitive.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProjectionColumn {
    /// Unique column identifier.
    pub name: String,
    /// Required type for every present value.
    pub kind: ProjectionType,
    /// Whether SQL NULL is permitted.
    pub nullable: bool,
}

/// Schema of one immutable target generation within a tenant.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProjectionSchema {
    /// Target identifier.
    pub name: String,
    /// Stored columns in SELECT * order.
    pub columns: Vec<ProjectionColumn>,
}

/// Exactly typed input, predicate literal or output cell. No implicit casts.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ProjectionValue {
    /// SQL NULL.
    Null,
    /// Boolean.
    Bool(bool),
    /// Signed 32-bit integer.
    Int32(i32),
    /// Unsigned 32-bit integer.
    UInt32(u32),
    /// Signed 64-bit integer.
    Int64(i64),
    /// Unsigned 64-bit integer.
    UInt64(u64),
    /// IEEE 754 double. Stored values must be finite. An empty non-nullable
    /// average can return NaN on finalization.
    Float64(f64),
    /// UTF-8 text.
    String(String),
    /// Opaque state. Use a matching Merge expression to get the scalar result.
    State(ProjectionState),
}

impl ProjectionValue {
    fn valid_for(&self, column: &ProjectionColumn) -> bool {
        let kind = match self {
            Self::Null => return column.nullable,
            Self::Bool(_) => ProjectionType::Bool,
            Self::Int32(_) => ProjectionType::Int32,
            Self::UInt32(_) => ProjectionType::UInt32,
            Self::Int64(_) => ProjectionType::Int64,
            Self::UInt64(_) => ProjectionType::UInt64,
            Self::Float64(value) if value.is_finite() => ProjectionType::Float64,
            Self::Float64(_) => return false,
            Self::String(_) => ProjectionType::String,
            Self::State(value) => {
                return matches!(
                    column.kind,
                    ProjectionType::AggregateFunction(signature) if signature.decode(value.as_bytes()).is_ok()
                );
            }
        };
        kind == column.kind
    }
}

/// A batch binds every destination column exactly once by name, in any order.
#[derive(Debug, Clone, PartialEq)]
pub struct ProjectionBatch {
    /// Field order in each input row.
    pub columns: Vec<String>,
    /// Values in append order.
    pub rows: Vec<Vec<ProjectionValue>>,
}

/// Committed position of one target. An empty target starts at generation zero.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ProjectionVersion {
    /// Advances on each nonempty batch, schema change or target consolidation.
    pub generation: u64,
    /// Total visible rows through that generation.
    pub rows: u64,
}

/// Comparison operator for a projected field. Ordinary comparisons reject NULL.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ProjectionOp {
    /// Equal.
    Eq,
    /// Unequal.
    Ne,
    /// Less than.
    Lt,
    /// Less than or equal.
    Le,
    /// Greater than.
    Gt,
    /// Greater than or equal.
    Ge,
    /// NULL test with a NULL operand.
    IsNull,
    /// Non-NULL test with a NULL operand.
    IsNotNull,
}

/// One typed comparison. The tested column can be absent from the output.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ProjectionFilter {
    /// Stored field name.
    pub column: String,
    /// Predicate.
    pub op: ProjectionOp,
    /// Exact typed literal, or NULL for a null test.
    pub value: ProjectionValue,
}

/// One ORDER BY term. Ties across all terms retain append order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProjectionOrder {
    /// Stored field name, independent of the result column list.
    pub column: String,
    /// Descending order for non-NULL values.
    pub descending: bool,
    /// Place NULL before all other values, regardless of direction.
    pub nulls_first: bool,
}

/// A bounded SELECT. An empty ordering uses append order.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ProjectionQuery {
    /// Output column names in order. Empty means all columns.
    pub columns: Vec<String>,
    /// All predicates must match.
    pub filters: Vec<ProjectionFilter>,
    /// Lexicographic sort keys.
    pub order_by: Vec<ProjectionOrder>,
    /// Hard result row limit. Zero returns schema only.
    pub limit: usize,
}

/// A typed result from a single committed generation.
#[derive(Debug, Clone, PartialEq)]
pub struct ProjectionResult {
    /// Source target position, independent of the number of matches.
    pub version: ProjectionVersion,
    /// Output schema in SELECT order.
    pub columns: Vec<ProjectionColumn>,
    /// Bounded projected rows.
    pub rows: Vec<Vec<ProjectionValue>>,
}

/// An immutable reader pinned to one published generation.
///
/// Pin the decoded tail page alongside the selected root. Consolidation
/// also protects the selected pages and parts across same-process handles.
/// Release the snapshot when done to return its bounded catalog slot.
pub struct ProjectionSnapshot<'a> {
    storage: &'a Storage,
    schema: ProjectionSchema,
    logical: Option<ProjectionSchema>,
    defaults: ColumnDefaults,
    digest: [u8; 32],
    version: ProjectionVersion,
    tier: TelemetryObjectTier<TargetStore<'a>>,
    tail: Option<Arc<CatalogPage>>,
    _summing: Option<crate::tier::SummingLease>,
    _slot: SemaphorePermit<'a>,
}

/// Forward-only append order on a single immutable projection snapshot.
/// A cursor holds no reader permit or decoded rows between calls.
pub struct ProjectionCursor<'snapshot, 'storage> {
    snapshot: &'snapshot ProjectionSnapshot<'storage>,
    next: u64,
}

impl<'storage> ProjectionSnapshot<'storage> {
    /// Start at a zero-based physical row position in this generation.
    /// The end position is valid. Offsets are not transferable between generations.
    pub fn cursor(&self, first: u64) -> Result<ProjectionCursor<'_, 'storage>, LokiApiError> {
        if first > self.version.rows {
            return Err(api_error(invalid("cursor starts past the snapshot")));
        }
        self.validate_cursor_ranges().map_err(api_error)?;
        Ok(ProjectionCursor {
            snapshot: self,
            next: first,
        })
    }
}

impl ProjectionCursor<'_, '_> {
    /// Position of the first unconsumed row, including after a failed read.
    #[must_use]
    pub fn position(&self) -> u64 {
        self.next
    }

    /// Read up to `limit` complete visible rows, or None at the end.
    /// A zero limit, cancellation, corrupt data or capacity error leaves the
    /// cursor unchanged. Drop each page before fetching another to bound caller memory.
    pub fn next_page(&mut self, limit: usize) -> Result<Option<ProjectionResult>, LokiApiError> {
        if limit == 0 {
            return Err(api_error(invalid("cursor page limit must be positive")));
        }
        if self.next == self.snapshot.version.rows {
            return Ok(None);
        }
        let storage = self.snapshot.storage;
        let _slot = storage.reader()?;
        let query = ProjectionQuery {
            columns: self
                .snapshot
                .schema()
                .columns
                .iter()
                .map(|c| c.name.clone())
                .collect(),
            limit,
            ..Default::default()
        };
        let result = self
            .snapshot
            .scan_from(&query, Some(self.next))
            .map_err(api_error)?;
        self.commit_page(limit, result)
    }

    fn commit_page(
        &mut self,
        limit: usize,
        result: ProjectionResult,
    ) -> Result<Option<ProjectionResult>, LokiApiError> {
        let expected = (self.snapshot.version.rows - self.next).min(limit as u64);
        if result.version != self.snapshot.version || result.rows.len() as u64 != expected {
            return Err(api_error(corrupt()));
        }
        // The deadline can expire while the final winners are materialized.
        read::check_admission().map_err(api_error)?;
        self.next += expected;
        Ok(Some(result))
    }
}

impl ProjectionSnapshot<'_> {
    /// Stored columns and their original names.
    #[must_use]
    pub fn schema(&self) -> &ProjectionSchema {
        self.logical.as_ref().unwrap_or(&self.schema)
    }

    /// Position selected at open, unaffected by later appends.
    #[must_use]
    pub fn version(&self) -> ProjectionVersion {
        self.version
    }

    /// Run a bounded typed query on this snapshot.
    pub fn select(&self, query: &ProjectionQuery) -> Result<ProjectionResult, LokiApiError> {
        let _slot = self.storage.reader()?;
        if let Some(logical) = &self.logical {
            for name in query
                .columns
                .iter()
                .chain(query.filters.iter().map(|term| &term.column))
                .chain(query.order_by.iter().map(|term| &term.column))
            {
                logical.index(name).map_err(api_error)?;
            }
            if query.columns.is_empty() {
                let mut query = query.clone();
                query.columns = logical
                    .columns
                    .iter()
                    .map(|field| field.name.clone())
                    .collect();
                return self.scan(&query).map_err(api_error);
            }
        }
        self.scan(query).map_err(api_error)
    }
}

fn invalid(message: impl Into<String>) -> TelemetryError {
    TelemetryError::InvalidQuery(message.into())
}

fn corrupt() -> TelemetryError {
    TelemetryError::CorruptTier("invalid named projection layout or identity".into())
}

fn api_error(error: TelemetryError) -> LokiApiError {
    match error {
        TelemetryError::InvalidQuery(_) | TelemetryError::RecordTooLarge => {
            LokiApiError::bad_request(error.to_string())
        }
        TelemetryError::ObjectStoreUnavailable(_) => {
            LokiApiError::backend_unavailable(error.to_string())
        }
        _ => LokiApiError::internal(error.to_string()),
    }
}

fn validate_name(name: &str) -> TelemetryResult<()> {
    if name.len() > MAX_NAME
        || !name.starts_with(|c: char| c == '_' || c.is_ascii_alphabetic())
        || !name.bytes().all(|c| c == b'_' || c.is_ascii_alphanumeric())
    {
        return Err(invalid("invalid projection identifier"));
    }
    Ok(())
}

fn validate_field(name: &str) -> TelemetryResult<()> {
    if let Some((qualifier, field)) = name.split_once('.') {
        validate_name(qualifier)?;
        validate_name(field)
    } else {
        validate_name(name)
    }
}

impl ProjectionSchema {
    fn validate(&self) -> TelemetryResult<()> {
        validate_name(&self.name)?;
        Self::validate_columns(&self.columns)
    }

    fn validate_columns(columns: &[ProjectionColumn]) -> TelemetryResult<()> {
        if columns.is_empty() || columns.len() > MAX_COLUMNS {
            return Err(invalid("expected 1 to 64 projection columns"));
        }
        for (i, col) in columns.iter().enumerate() {
            validate_name(&col.name)?;
            if let ProjectionType::AggregateFunction(signature) = col.kind {
                signature.validate()?;
                if col.nullable {
                    return Err(invalid("only the aggregate input may be Nullable"));
                }
            }
            if columns[..i].iter().any(|other| other.name == col.name) {
                return Err(invalid("duplicate projection column"));
            }
        }
        Ok(())
    }

    fn index(&self, name: &str) -> TelemetryResult<usize> {
        validate_field(name)?;
        if let Some(position) = self.columns.iter().position(|col| col.name == name) {
            return Ok(position);
        }
        let mut fields = self.columns.iter().enumerate().filter(|(_, col)| {
            col.name
                .split_once('.')
                .is_some_and(|(_, field)| field == name)
        });
        let (index, _) = fields
            .next()
            .ok_or_else(|| invalid(format!("unknown projection column {name}")))?;
        if fields.next().is_some() {
            return Err(invalid(format!("ambiguous projection column {name}")));
        }
        Ok(index)
    }
}
