//! Incremental SELECTs over committed physical telemetry batches.
//! DDL fences source appends. Only the target CURRENT switch advances a cursor.

use std::sync::atomic::AtomicUsize;
use std::sync::{Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard};

use shard_stream_core::{TopicId, TopicPartition};

use super::*;
use crate::{
    AnalyticsRelation, NativePartitionAck, NativeTelemetryAppendAck, TelemetryEnvelope,
    TelemetryObjectStore,
};

mod catalog;
mod history;
mod lifecycle;
mod merge;
mod publish;
mod rows;
pub(in crate::projection) use publish::Intent;
pub(in crate::projection) use rows::Block;
pub(in crate::projection) use rows::complete_rows;

/// Name one source field and the field it populates in the target.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ViewColumn {
    /// Source identifier or canonical bucket or aggregate expression.
    pub source: String,
    /// SELECT alias or the source name when no alias was supplied.
    pub name: String,
}

/// Lifecycle and storage of an incremental view.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ViewTarget {
    /// An existing named projection, independent of the view's lifetime.
    To(String),
    /// An owned append-only target. Empty keys represent ORDER BY tuple().
    MergeTree {
        /// Keys used for stable sorting within each output part.
        order_by: Vec<String>,
    },
    /// An owned part per insert. Consolidation sums all integer measures.
    SummingMergeTree {
        /// Every grouping key in physical sort order. Keys must be non-nullable.
        order_by: Vec<String>,
    },
    /// An owned part per insert. Consolidation combines states without finalizing them.
    AggregatingMergeTree {
        /// Every non-nullable grouping key in physical order, empty for global states.
        order_by: Vec<String>,
    },
}

/// A block-local SELECT. Creation starts at the source's current stable end.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MaterializedView {
    /// Tenant-local view identifier.
    pub name: String,
    /// Existing projection or view-owned storage.
    pub target: ViewTarget,
    /// Physical telemetry relation receiving inserted blocks.
    pub source: AnalyticsRelation,
    /// Output fields, matched to the target by name.
    pub columns: Vec<ViewColumn>,
    /// Conjunctive predicates on the input.
    pub filters: Vec<ProjectionFilter>,
    /// Remove equal projected tuples independently in every input block.
    pub distinct: bool,
    /// Block-local order, applied after DISTINCT.
    pub order_by: Vec<ProjectionOrder>,
    /// Maximum selected rows per block. Omitting LIMIT never silently truncates.
    pub limit: Option<usize>,
}

/// Historical SELECT and replacement trigger expression. Grouping, DISTINCT,
/// ordering and LIMIT apply once across the historical selection.
#[derive(Clone, Debug, PartialEq)]
pub struct ProjectionSelect {
    /// Retained telemetry relation.
    pub source: AnalyticsRelation,
    /// Source expressions and output names.
    pub columns: Vec<ViewColumn>,
    /// Predicates on the source.
    pub filters: Vec<ProjectionFilter>,
    /// Keep each selected tuple once.
    pub distinct: bool,
    /// Ordering after grouping and DISTINCT.
    pub order_by: Vec<ProjectionOrder>,
    /// Optional output cap. The runtime bounds apply even without LIMIT.
    pub limit: Option<usize>,
}

impl From<&MaterializedView> for ProjectionSelect {
    fn from(view: &MaterializedView) -> Self {
        Self {
            source: view.source,
            columns: view.columns.clone(),
            filters: view.filters.clone(),
            distinct: view.distinct,
            order_by: view.order_by.clone(),
            limit: view.limit,
        }
    }
}

impl ProjectionSelect {
    pub(crate) fn bind(self, name: String, target: ViewTarget) -> MaterializedView {
        MaterializedView {
            name,
            target,
            source: self.source,
            columns: self.columns,
            filters: self.filters,
            distinct: self.distinct,
            order_by: self.order_by,
            limit: self.limit,
        }
    }
}

/// Last complete publication and any outstanding failure for one view.
#[derive(Clone, Debug, PartialEq)]
pub struct MaterializedViewStatus {
    /// Persisted, validated SELECT and target.
    pub definition: MaterializedView,
    /// First input offset at CREATE or the latest ATTACH, fixed while the trigger runs.
    pub activation_offsets: Vec<u64>,
    /// Exclusive source position indexed by logical partition.
    pub next_offsets: Vec<u64>,
    /// Generation and total rows at the last observed target publication.
    pub target: ProjectionVersion,
    /// Outstanding insert or recovery error, if any.
    pub last_error: Option<String>,
}

/// Options for a single insert. The source remains committed on a view error.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct InsertSettings {
    /// Return the source ACK even on view failure. Status still reports the error.
    pub materialized_views_ignore_errors: bool,
}

/// Result of one native materialized view SQL statement.
#[derive(Clone, Debug, PartialEq)]
pub enum ViewStatement {
    /// CREATE changed the catalog.
    Created(bool),
    /// DROP changed the catalog.
    Dropped(bool),
    /// DETACH changed visibility.
    Detached(bool),
    /// ATTACH reactivated a stored definition.
    Attached(bool),
    /// ALTER changed the trigger or target schema.
    Altered,
    /// Target generation after an explicit INSERT SELECT.
    Backfilled(ProjectionVersion),
    /// Canonical CREATE statement from SHOW CREATE.
    Definition(String),
    /// Visible materialized view names for this tenant, sorted by name.
    Tables(Vec<String>),
    /// Committed source ranges for an explicit INSERT.
    Inserted(NativeTelemetryAppendAck),
    /// Target position selected by OPTIMIZE TABLE ... FINAL.
    Optimized(ProjectionVersion),
    /// SELECT or DESCRIBE on an immutable snapshot.
    Rows(ProjectionResult),
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Definition {
    id: String,
    tenant: String,
    view: MaterializedView,
    start: Vec<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    detached: Option<DetachMode>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum DetachMode {
    Temporary,
    Permanent,
}

#[derive(Debug)]
pub(in crate::projection) struct Bound {
    definition: Definition,
    pub(in crate::projection) layout: pack::Layout,
    // Only the writer initializes delete progress. Detached readers never do.
    cleanup: std::sync::OnceLock<crate::tier::ViewCleanup>,
    pub(in crate::projection) defaults: ColumnDefaults,
    output: ProjectionSchema,
    source: read::ViewPlan,
    progress: Mutex<Progress>,
}

#[derive(Debug)]
struct Progress {
    next: Vec<u64>,
    target: ProjectionVersion,
    errors: std::collections::BTreeMap<usize, String>,
}

#[derive(Debug, Default)]
pub(in crate::projection) struct Catalog {
    loaded: bool,
    revision: u64,
    version: Option<String>,
    views: Vec<Bound>,
    detached: Vec<Definition>,
    pending: Option<Box<catalog::Pending>>,
}

#[derive(Debug, Default)]
pub(crate) struct Registry {
    catalog: RwLock<Catalog>,
    // The physical source commit and the matching view dispatch must observe
    // the same order. No publication lock is taken without a matching view.
    applying: Mutex<()>,
    // Scheduling hint only. The selected target positions remain the
    // authority for every block, including after a restart.
    pub(crate) replay_start: AtomicUsize,
    // A grouped batch outlives its read permit until CURRENT is selected.
    merging: Mutex<()>,
}

fn poisoned<T>(_: std::sync::PoisonError<T>) -> LokiApiError {
    LokiApiError::internal("materialized view state lock poisoned")
}

impl Bound {
    pub(in crate::projection) fn cleanup(&self) -> Option<crate::tier::ViewCleanup> {
        self.definition
            .view
            .consolidates()
            .then(|| self.cleanup.get_or_init(Default::default).clone())
    }

    fn progress(&self) -> Result<MutexGuard<'_, Progress>, LokiApiError> {
        self.progress.lock().map_err(poisoned)
    }
}

impl MaterializedView {
    pub(crate) fn topic(&self) -> TopicId {
        match self.source {
            AnalyticsRelation::Logs => crate::LOGS_TOPIC_ID,
            AnalyticsRelation::Spans
            | AnalyticsRelation::SpanEvents
            | AnalyticsRelation::SpanLinks => crate::TRACES_TOPIC_ID,
            AnalyticsRelation::MetricPoints | AnalyticsRelation::MetricExemplars => {
                crate::METRICS_TOPIC_ID
            }
        }
    }
}

impl Registry {
    // Dispatch holds the shared catalog guard until its source commit is
    // visible. Even a read-only cutoff needs the exclusive side of this fence.
    fn fence(&self) -> Result<RwLockWriteGuard<'_, Catalog>, LokiApiError> {
        self.write()
    }

    fn read(&self) -> Result<RwLockReadGuard<'_, Catalog>, LokiApiError> {
        loop {
            let catalog = self.catalog.read().map_err(poisoned)?;
            if catalog.pending.is_none() {
                return Ok(catalog);
            }
            // Release the shared guard before recovering. Another DDL may
            // run between locks, so check again under the returned guard.
            drop(catalog);
            drop(self.write()?);
        }
    }

    fn write(&self) -> Result<RwLockWriteGuard<'_, Catalog>, LokiApiError> {
        let mut catalog = self.catalog.write().map_err(poisoned)?;
        if catalog.pending.is_some() {
            catalog.confirm()?;
        }
        Ok(catalog)
    }

    pub(crate) fn is_empty(&self) -> Result<bool, LokiApiError> {
        Ok(self.read()?.views.is_empty())
    }

    pub(crate) fn list(&self, tenant: &str) -> Result<Vec<MaterializedViewStatus>, LokiApiError> {
        self.read()?
            .views
            .iter()
            .filter(|view| view.definition.tenant == tenant)
            .map(|view| {
                let state = view.progress()?;
                Ok(MaterializedViewStatus {
                    definition: view.definition.view.clone(),
                    activation_offsets: view.definition.start.clone(),
                    next_offsets: state.next.clone(),
                    target: state.target,
                    last_error: state.errors.values().next().cloned(),
                })
            })
            .collect()
    }

    pub(crate) fn next(&self, partition: TopicPartition) -> Result<Option<u64>, LokiApiError> {
        self.read()?
            .views
            .iter()
            .filter(|view| view.definition.view.topic() == partition.topic_id)
            .try_fold(None, |minimum: Option<u64>, view| {
                let next = *view
                    .progress()?
                    .next
                    .get(partition.partition_id.get() as usize)
                    .ok_or_else(|| api_error(corrupt()))?;
                Ok(Some(minimum.map_or(next, |previous| previous.min(next))))
            })
    }
}
