//! Durable sink ownership: factory and worker lifecycle, signal and log reads, and object-tier work.
//! The root keeps shared state and public configuration; child modules own execution paths.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::fmt;
use std::fs;
use std::num::NonZeroU32;
use std::path::PathBuf;
use std::sync::mpsc::{Receiver, SyncSender, sync_channel};
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::thread::{self, JoinHandle};

use bytes::Bytes;
use foldhash::HashSet;
use shard_stream_core::{LogicalOffset, ShardId, TopicId, TopicPartition};
use shard_stream_engine::{
    DurableAppend, DurableAppendSink, DurableAppendSinkFactory, DurableSinkApply,
    DurableSinkCheckpoint, EngineError, EngineResult,
};

use crate::analytics::RelevanceScorer;
use crate::correlation::{
    correlation_record_is_retained, log_matches_correlation, metric_matches_correlation,
    span_matches_correlation,
};
use crate::ingest_pack::validate_ingest_pack;
use crate::metric::decode_metric_chunk_with_work_limits;
use crate::metric::{metric_exact_series_point_matches, metric_query_matches};
use crate::sink_journal::{SinkJournal, checkpoint_allows_lane_gap};
use crate::stripe::LogMessageMatch;
use crate::tier::CatalogStartup;
use crate::trace::{TraceProjection, decode_trace_block_with_work_limits};
use crate::{
    CorrelationConfig, CorrelationIndex, CorrelationQuery, DictionaryCatalog, DurableMetricPoint,
    DurableSpan, LogMatch, LogPredicate, LogQuery, LogStripe, MetricApplyOutcome,
    MetricIngestProtocol, MetricQuery, MetricStripe, ObjectMetadata, ObjectStoreStats,
    ObjectTierConfig, RealtimeDictionaryObserver, RealtimeDictionaryTrainer, ShardTelemetryConfig,
    SharedTelemetryObjectStore, SsdCacheConfig, SsdCacheStats, SsdObjectCache, StripeConfig,
    TelemetryEnvelope, TelemetryError, TelemetryObjectTier, TelemetryRecordRef, TelemetryResult,
    TelemetryRouter, TelemetrySignal, TierArtifactKind, TierCheckpoint, TierQueryRange,
    TierRetentionReport, TraceApplyOutcome, TraceId, TraceQuery, TraceStripe, decode_metric_chunk,
    decode_trace_block,
};

#[cfg(unix)]
mod bounded_apply;
#[cfg(unix)]
pub(crate) use bounded_apply::ApplicationJournalEdge;
#[cfg(unix)]
mod bounded_callback;
#[cfg(unix)]
pub(crate) use bounded_callback::{
    JournalCallbackReceipt, append_application_journal_until, append_journal_until,
};
#[cfg(unix)]
pub(crate) mod owned_log;
#[cfg(unix)]
pub use owned_log::{
    OwnedLogApplyLimits, OwnedLogDecompressionLimits, OwnedLogFactoryLimits, OwnedLogReplayLimits,
    OwnedLogReplayPlan, OwnedLogShard, OwnedLogSinkFactory, RetainedOwnedLogFactoryError,
};
mod factory;
mod indexing;
mod object_tier;
mod publication;
#[cfg(test)]
mod publication_qualification;
pub use publication::PublicationStats;
use publication::{Finished, Publisher, Transfer};
#[cfg(test)]
mod outage_qualification;
mod service_logs;
mod service_routing;
mod service_signals;
mod service_tier;
mod signal_query;
#[cfg(test)]
mod tests;
mod utilities;
mod worker;
use indexing::*;
use object_tier::*;
use signal_query::*;
use utilities::*;
use worker::*;

/// Immutable object-tier and bounded SSD-cache settings shared by sink stripes.
#[derive(Debug, Clone)]
pub struct SinkObjectTierConfig {
    /// Object-store adapter used for immutable data and catalog publication.
    pub store: SharedTelemetryObjectStore,
    /// Local crash-safe staging directory for artifacts being published.
    pub spool_directory: PathBuf,
    /// Local SSD directory reserved for catalog, manifest, and index objects.
    pub control_cache_directory: PathBuf,
    /// Local SSD directory reserved for compressed payload ranges.
    pub payload_cache_directory: PathBuf,
    /// Logical partitions to open. Writers use exact keys. A detached S3
    /// reader can skip empty partitions with bounded topic discovery.
    pub partitions: Vec<TopicPartition>,
    /// Immutable group and catalog bounds.
    pub tier: ObjectTierConfig,
    /// Recoverable control/index cache bounds.
    pub control_cache: SsdCacheConfig,
    /// Recoverable payload cache bounds.
    pub payload_cache: SsdCacheConfig,
    /// Admit newly published payloads and indexes to the local caches.
    ///
    /// Best effort, after catalog selection and only with spare local capacity.
    /// Embedded S3 writers using the Writer profile disable this work.
    pub warm_local_cache_on_publish: bool,
}

/// Cache occupancy and object-read counters for the isolated cold tiers.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ObjectTierCacheStats {
    /// Catalog, manifest, recovery, and query-index cache.
    pub control: SsdCacheStats,
    /// Compressed log, trace, and metric payload cache.
    pub payload: SsdCacheStats,
}

/// Exact timestamp probes used by serialized Remote Write conflict checks.
#[derive(Debug, Clone)]
pub(crate) struct MetricTimestampQuery {
    pub(crate) tenant: Arc<str>,
    pub(crate) partition: TopicPartition,
    pub(crate) series: crate::SeriesFingerprint,
    pub(crate) timestamps: Arc<[u64]>,
}

/// Configuration for shard-telemetry's per-shard native and OTLP index sinks.
#[derive(Debug, Clone)]
pub struct OtlpSinkConfig {
    /// Hot index and dictionary-cache limits for each physical shard.
    pub stripe: StripeConfig,
    /// Per-signal partition, retention, head-memory, and query limits.
    pub signals: ShardTelemetryConfig,
    /// Bounded stripe-local links across signal metadata and labels.
    pub correlations: CorrelationConfig,
    /// Optional native query working-set ceilings on each owner.
    pub native_query_work: Option<crate::NativeQueryWorkLimits>,
    /// Optional per-partition resident payload and append-admission ceilings.
    pub native_resident: Option<crate::NativeResidentLimits>,
    /// Number of durable append batches waiting to be indexed per shard.
    pub queue_slots: usize,
    /// Directory containing crash-safe stripe-local sink journals.
    ///
    /// `None` is intended only for tests and embedded ephemeral operation.
    pub state_directory: Option<PathBuf>,
    /// Maximum bytes retained in each physical stripe's sink journal.
    pub max_journal_bytes: u64,
    /// Sync every journal transaction when the journal is needed to survive
    /// source-WAL reclamation. Non-retention stores batch journal barriers so
    /// the authoritative WAL remains the fast durable path.
    pub journal_sync_each_append: bool,
    /// Optional immutable object tier for bounded recovery and cold queries.
    pub object_tier: Option<SinkObjectTierConfig>,
}

impl Default for OtlpSinkConfig {
    fn default() -> Self {
        Self {
            stripe: StripeConfig::default(),
            signals: ShardTelemetryConfig::default(),
            correlations: CorrelationConfig::default(),
            native_query_work: None,
            native_resident: None,
            queue_slots: 256,
            state_directory: None,
            max_journal_bytes: 64 * 1024 * 1024 * 1024,
            journal_sync_each_append: true,
            object_tier: None,
        }
    }
}

impl OtlpSinkConfig {
    fn validate(&self) -> TelemetryResult<()> {
        self.signals.validate()?;
        if let Some(resident) = self.native_resident {
            resident.validate()?;
            let tier = self
                .object_tier
                .as_ref()
                .ok_or(TelemetryError::InvalidConfig(
                    "native resident limits require an immutable tier",
                ))?;
            if tier.tier.max_group_payload_bytes < resident.max_payload_bytes_per_partition
                || resident.append_work.max_winner_bytes
                    > self
                        .signals
                        .traces
                        .head_memory_bytes_per_stripe
                        .min(self.signals.metrics.head_memory_bytes_per_stripe)
            {
                return Err(TelemetryError::InvalidConfig(
                    "native resident append allowance exceeds group or head capacity",
                ));
            }
            for (signal, count) in [
                (
                    TelemetrySignal::Traces,
                    self.signals.traces.logical_partitions.get(),
                ),
                (
                    TelemetrySignal::Metrics,
                    self.signals.metrics.logical_partitions.get(),
                ),
            ] {
                for id in 0..count {
                    if !tier.partitions.contains(&TopicPartition::new(
                        signal.topic_id(),
                        shard_stream_core::LogicalPartitionId::new(u32::from(id)),
                    )) {
                        return Err(TelemetryError::InvalidConfig(
                            "native resident policy requires every admitted signal partition to have a tier",
                        ));
                    }
                }
            }
        }
        if let Some(limits) = self.native_query_work {
            limits.validate()?;
            if self.correlations != CorrelationConfig::disabled() {
                return Err(TelemetryError::InvalidConfig(
                    "native query work limits require disabled retained correlation navigation",
                ));
            }
            if self.object_tier.as_ref().is_some_and(|tier| {
                tier.payload_cache.chunk_bytes
                    > u64::try_from(limits.max_encoded_block_bytes).unwrap_or(u64::MAX)
                    || tier.control_cache.chunk_bytes
                        > u64::try_from(limits.max_control_object_bytes).unwrap_or(u64::MAX)
            }) {
                return Err(TelemetryError::InvalidConfig(
                    "cache chunks exceed native query work ceilings",
                ));
            }
        }
        if self.correlations != CorrelationConfig::disabled() && !self.correlations.is_enabled() {
            return Err(TelemetryError::InvalidConfig(
                "correlation index bounds must be all nonzero or all zero to disable navigation",
            ));
        }
        if self.queue_slots == 0 {
            return Err(TelemetryError::InvalidConfig(
                "log sink queue_slots must be nonzero",
            ));
        }
        if self.max_journal_bytes < 8 {
            return Err(TelemetryError::InvalidConfig(
                "log sink max_journal_bytes must fit its header",
            ));
        }
        if self.object_tier.as_ref().is_some_and(|tier| {
            tier.partitions.is_empty() || tier.partitions.windows(2).any(|pair| pair[0] >= pair[1])
        }) {
            return Err(TelemetryError::InvalidConfig(
                "object-tier partitions must be nonempty, sorted, and unique",
            ));
        }
        if self
            .object_tier
            .as_ref()
            .is_some_and(|tier| tier.control_cache_directory == tier.payload_cache_directory)
        {
            return Err(TelemetryError::InvalidConfig(
                "control and payload caches require separate directories",
            ));
        }
        Ok(())
    }
}

fn checkpoint_covers(checkpoint: DurableSinkCheckpoint, candidate: DurableSinkCheckpoint) -> bool {
    checkpoint.topic_partition == candidate.topic_partition
        && checkpoint.next_placement_sequence >= candidate.next_placement_sequence
        && checkpoint.next_offset >= candidate.next_offset
}

fn merge_recovered_checkpoint(
    checkpoints: &mut HashMap<TopicPartition, DurableSinkCheckpoint>,
    candidate: DurableSinkCheckpoint,
) -> TelemetryResult<()> {
    match checkpoints.get(&candidate.topic_partition).copied() {
        None => {
            checkpoints.insert(candidate.topic_partition, candidate);
        }
        Some(current) if checkpoint_covers(current, candidate) => {}
        Some(current) if checkpoint_covers(candidate, current) => {
            checkpoints.insert(candidate.topic_partition, candidate);
        }
        Some(_) => {
            return Err(TelemetryError::CorruptTier(
                "object-tier checkpoints are not monotonically comparable".into(),
            ));
        }
    }
    Ok(())
}

/// Builds one owner-only log index worker for every shard-stream physical shard.
///
/// The factory validates each grouped native batch or OTLP protobuf before
/// shard-stream reserves an offset range. Once the primary append is durable,
/// shard-stream delivers the batch to the matching sink, whose dedicated
/// worker owns the mutable [`LogStripe`] without a shared-map lock on the
/// indexing path.
#[derive(Debug)]
pub struct TelemetrySinkFactory {
    pub(crate) writer: Option<Arc<crate::EmbeddedWriterPlan>>,
    config: OtlpSinkConfig,
    available: Mutex<HashMap<ShardId, TelemetryStripeState>>,
    checkpoints: Arc<Mutex<HashMap<TopicPartition, DurableSinkCheckpoint>>>,
    journals: Mutex<HashMap<ShardId, Arc<SinkJournal>>>,
    query_workers: Arc<RwLock<QueryWorkerRegistry>>,
    correlation_buffers: Arc<Mutex<CorrelationBufferPool>>,
    active_log_partition_cache: Option<Arc<Mutex<ActiveLogPartitionCache>>>,
    checkpoint_affinity: Arc<OnceLock<CheckpointAffinity>>,
    validated_signal_cache: Arc<ValidatedSignalCache>,
    native_validation: Mutex<()>,
    journal_max_append_bytes: Option<usize>,
    tier_caches: Option<TierCaches>,
    object_store: Option<SharedTelemetryObjectStore>,
    publisher: Option<Arc<Publisher>>,
}

const MAX_VALIDATED_SIGNAL_CACHE_ENTRIES: usize = 32;
const MAX_VALIDATED_SIGNAL_CACHE_BYTES: usize = 8 * 1024 * 1024;
const VALIDATED_SIGNAL_CACHE_SHARDS: usize = 8;
const MAX_VALIDATED_SIGNAL_CACHE_ENTRIES_PER_SHARD: usize =
    MAX_VALIDATED_SIGNAL_CACHE_ENTRIES / VALIDATED_SIGNAL_CACHE_SHARDS;
const MAX_VALIDATED_SIGNAL_CACHE_BYTES_PER_SHARD: usize =
    MAX_VALIDATED_SIGNAL_CACHE_BYTES / VALIDATED_SIGNAL_CACHE_SHARDS;
const MAX_CORRELATION_BUFFER_POOL_ENTRIES: usize = 64;
const MAX_CORRELATION_BUFFER_CAPACITY: usize = 16_384;
const MAX_FANOUT_RESULT_PREALLOC: usize = 64 * 1024;

type ProjectedQueryResponse = (ShardId, TelemetryResult<Vec<LogMatch>>);

#[derive(Clone)]
struct IndexedProjectedQuery {
    index: usize,
    query: LogQuery,
}

thread_local! {
    static TARGETED_PROJECTED_QUERY_RESPONSE: RefCell<Option<(
        SyncSender<ProjectedQueryResponse>,
        Receiver<ProjectedQueryResponse>,
    )>> = const { RefCell::new(None) };
}

fn fanout_result_capacity(limit: Option<usize>, workers: usize) -> usize {
    limit
        .map(|limit| {
            limit
                .saturating_mul(workers)
                .min(MAX_FANOUT_RESULT_PREALLOC)
        })
        .unwrap_or_default()
}

fn sort_and_limit<T>(
    values: &mut Vec<T>,
    limit: Option<usize>,
    mut compare: impl FnMut(&T, &T) -> std::cmp::Ordering,
) {
    let Some(limit) = limit else {
        values.sort_unstable_by(compare);
        return;
    };
    if values.len() > limit {
        {
            let (selected, _, _) = values.select_nth_unstable_by(limit, &mut compare);
            selected.sort_unstable_by(&mut compare);
        }
        values.truncate(limit);
    } else {
        values.sort_unstable_by(compare);
    }
}

#[derive(Debug, Default)]
struct CorrelationBufferPool {
    buffers: Vec<Vec<TelemetryRecordRef>>,
}

impl CorrelationBufferPool {
    fn take(&mut self) -> Vec<TelemetryRecordRef> {
        self.buffers.pop().unwrap_or_default()
    }

    fn recycle(&mut self, mut buffer: Vec<TelemetryRecordRef>) {
        if buffer.capacity() > MAX_CORRELATION_BUFFER_CAPACITY
            || self.buffers.len() >= MAX_CORRELATION_BUFFER_POOL_ENTRIES
        {
            return;
        }
        buffer.clear();
        self.buffers.push(buffer);
    }
}

#[derive(Debug)]
enum ValidatedSignalPayload {
    Traces(Vec<DurableSpan>),
    Metrics(Vec<DurableMetricPoint>),
}

#[derive(Debug, Default)]
struct ValidatedSignalCacheShard {
    entries: HashMap<[u8; 32], (usize, ValidatedSignalPayload)>,
    order: VecDeque<[u8; 32]>,
    bytes: usize,
    max_bytes: Option<usize>,
}

impl ValidatedSignalCacheShard {
    fn insert(&mut self, key: [u8; 32], payload_bytes: usize, payload: ValidatedSignalPayload) {
        let maximum = self
            .max_bytes
            .unwrap_or(MAX_VALIDATED_SIGNAL_CACHE_BYTES_PER_SHARD);
        if payload_bytes > maximum {
            return;
        }
        self.remove(key);
        while (self.entries.len() >= MAX_VALIDATED_SIGNAL_CACHE_ENTRIES_PER_SHARD
            || self.bytes.saturating_add(payload_bytes) > maximum)
            && !self.entries.is_empty()
        {
            let Some(oldest) = self.order.pop_front() else {
                break;
            };
            if let Some((oldest_bytes, _)) = self.entries.remove(&oldest) {
                self.bytes = self.bytes.saturating_sub(oldest_bytes);
            }
        }
        self.bytes = self.bytes.saturating_add(payload_bytes);
        self.order.push_back(key);
        self.entries.insert(key, (payload_bytes, payload));
    }

    fn take(&mut self, key: [u8; 32]) -> Option<ValidatedSignalPayload> {
        let (payload_bytes, payload) = self.entries.remove(&key)?;
        self.bytes = self.bytes.saturating_sub(payload_bytes);
        if let Some(position) = self.order.iter().position(|queued| *queued == key) {
            self.order.remove(position);
        }
        Some(payload)
    }

    fn remove(&mut self, key: [u8; 32]) {
        if let Some((payload_bytes, _)) = self.entries.remove(&key) {
            self.bytes = self.bytes.saturating_sub(payload_bytes);
            if let Some(position) = self.order.iter().position(|queued| *queued == key) {
                self.order.remove(position);
            }
        }
    }
}

#[derive(Debug)]
struct ValidatedSignalCache {
    shards: Box<[Mutex<ValidatedSignalCacheShard>]>,
}

impl Default for ValidatedSignalCache {
    fn default() -> Self {
        Self {
            shards: (0..VALIDATED_SIGNAL_CACHE_SHARDS)
                .map(|_| Mutex::new(ValidatedSignalCacheShard::default()))
                .collect(),
        }
    }
}

impl ValidatedSignalCache {
    fn bounded(max_bytes: usize) -> Self {
        Self {
            shards: (0..VALIDATED_SIGNAL_CACHE_SHARDS)
                .map(|_| {
                    Mutex::new(ValidatedSignalCacheShard {
                        max_bytes: Some(max_bytes / VALIDATED_SIGNAL_CACHE_SHARDS),
                        ..Default::default()
                    })
                })
                .collect(),
        }
    }
    fn shard(&self, key: [u8; 32]) -> &Mutex<ValidatedSignalCacheShard> {
        let shard =
            usize::from(u16::from_le_bytes([key[0], key[1]])) % VALIDATED_SIGNAL_CACHE_SHARDS;
        &self.shards[shard]
    }

    fn insert(&self, key: [u8; 32], payload_bytes: usize, payload: ValidatedSignalPayload) {
        if let Ok(mut shard) = self.shard(key).lock() {
            shard.insert(key, payload_bytes, payload);
        }
    }

    fn take(&self, key: [u8; 32]) -> Option<ValidatedSignalPayload> {
        self.shard(key).lock().ok()?.take(key)
    }
}

/// Legacy readers cache tenant discovery. Bounded stores always consult the
/// active roots and can omit the shared cache from the write path entirely.
#[derive(Debug, Default)]
struct ActiveLogPartitionCache {
    generation: u64,
    entries: HashMap<Arc<str>, Vec<TopicPartition>>,
}

impl ActiveLogPartitionCache {
    fn invalidate(&mut self) {
        self.generation = self.generation.saturating_add(1);
        self.entries.clear();
    }
}

#[derive(Debug, Default)]
struct QueryWorkerRegistry {
    by_shard: HashMap<ShardId, SinkCommandSender>,
    ordered: Vec<(ShardId, SinkCommandSender)>,
}

impl QueryWorkerRegistry {
    fn insert(&mut self, shard_id: ShardId, sender: SinkCommandSender) {
        self.by_shard.insert(shard_id, sender);
        self.rebuild_ordered();
    }

    fn remove(&mut self, shard_id: ShardId) {
        self.by_shard.remove(&shard_id);
        self.rebuild_ordered();
    }

    fn rebuild_ordered(&mut self) {
        self.ordered = self
            .by_shard
            .iter()
            .map(|(shard_id, sender)| (*shard_id, sender.clone()))
            .collect();
        self.ordered.sort_unstable_by_key(|(shard_id, _)| *shard_id);
    }
}

#[derive(Debug, Clone)]
struct TierCaches {
    control: Arc<SsdObjectCache>,
    payload: Arc<SsdObjectCache>,
}

#[derive(Debug)]
struct TelemetryStripeState {
    stream_shard_id: ShardId,
    logs: LogStripe,
    traces: TraceStripe,
    metrics: MetricStripe,
    correlations: CorrelationIndex,
    log_partitions: u16,
    signal_tiers: HashMap<TelemetrySignal, SignalTierState>,
    indexed_publications: HashMap<TopicPartition, IndexedPublication>,
    incomplete_signal_index: HashSet<TopicPartition>,
    checkpoint_affinity: Arc<OnceLock<CheckpointAffinity>>,
    router: TelemetryRouter,
    native_query_work: Option<crate::NativeQueryWorkLimits>,
    native_resident: Option<crate::NativeResidentLimits>,
}

#[derive(Debug)]
struct CheckpointAffinity {
    shard_count: NonZeroU32,
    topics: BTreeSet<TopicId>,
}

impl CheckpointAffinity {
    fn owns(&self, partition: TopicPartition, shard: ShardId) -> bool {
        self.topics.contains(&partition.topic_id)
            && partition.partition_id.get() % self.shard_count.get() == shard.get()
    }
}

/// One fully indexed boundary whose publication has not yet succeeded.
/// Payloads share the engine's charged pending buffers rather than copying
/// their bytes. A retry must match the complete original durable descriptors.
#[derive(Debug)]
struct IndexedPublication {
    expected: DurableSinkCheckpoint,
    next: DurableSinkCheckpoint,
    appends: Vec<DurableAppend>,
}

impl IndexedPublication {
    fn matches(
        &self,
        expected: DurableSinkCheckpoint,
        appends: &[DurableAppend],
        next: DurableSinkCheckpoint,
    ) -> bool {
        self.expected == expected
            && self.next == next
            && self.appends.len() == appends.len()
            && self.appends.iter().zip(appends).all(|(previous, retry)| {
                previous.event_id == retry.event_id
                    && previous.physical_shard_id == retry.physical_shard_id
                    && previous.reservation == retry.reservation
                    && previous.producer_event_id == retry.producer_event_id
                    && previous.atomic_group == retry.atomic_group
                    && previous.delivery == retry.delivery
                    && previous.payload == retry.payload
                    && previous.transient_context == retry.transient_context
            })
    }
}

#[derive(Debug)]
struct SignalTierState {
    signal: TelemetrySignal,
    tiers: HashMap<TopicPartition, TelemetryObjectTier<SharedTelemetryObjectStore>>,
    spool_directory: PathBuf,
    control_cache: Arc<SsdObjectCache>,
    payload_cache: Arc<SsdObjectCache>,
    warm_local_cache_on_publish: bool,
    config: ObjectTierConfig,
}

struct OpenedSignalTier {
    state: SignalTierState,
    checkpoints: Vec<DurableSinkCheckpoint>,
}

impl SignalTierState {
    fn open(
        signal: TelemetrySignal,
        shard_id: ShardId,
        startup: &CatalogStartup,
        object_tier: &SinkObjectTierConfig,
        caches: &TierCaches,
        config: ObjectTierConfig,
        metrics: &mut MetricStripe,
    ) -> TelemetryResult<Option<OpenedSignalTier>> {
        let partitions = object_tier
            .partitions
            .iter()
            .copied()
            .filter(|partition| partition.topic_id == signal.topic_id())
            .collect::<Vec<_>>();
        if partitions.is_empty() {
            return Ok(None);
        }
        let mut tiers = HashMap::with_capacity(partitions.len());
        let mut checkpoints = Vec::new();
        for opened in startup.open(shard_id, &partitions, config)? {
            let (partition, mut tier) = opened?;
            if let Some(checkpoint) = tier.durable_checkpoint() {
                checkpoints.push(DurableSinkCheckpoint {
                    topic_partition: partition,
                    next_placement_sequence: shard_stream_core::PlacementSequence::new(
                        checkpoint.next_placement_sequence,
                    ),
                    next_offset: shard_stream_core::LogicalOffset::new(checkpoint.next_offset),
                });
            }
            if signal == TelemetrySignal::Metrics
                && let Some(recovery_state) =
                    startup.metric_recovery_state(&mut tier, &caches.control)?
            {
                metrics.restore_accumulator_checkpoints(&recovery_state)?;
            }
            if tiers.insert(partition, tier).is_some() {
                return Err(TelemetryError::InvalidConfig(
                    "signal object tier contains a duplicate partition",
                ));
            }
        }
        let signal_name = match signal {
            TelemetrySignal::Traces => "traces",
            TelemetrySignal::Metrics => "metrics",
            TelemetrySignal::Logs => {
                return Err(TelemetryError::InvalidConfig(
                    "logs use the log-native object tier",
                ));
            }
        };
        Ok(Some(OpenedSignalTier {
            state: Self {
                signal,
                tiers,
                spool_directory: object_tier
                    .spool_directory
                    .join(format!("shard-{}", shard_id.get()))
                    .join(signal_name),
                control_cache: Arc::clone(&caches.control),
                payload_cache: Arc::clone(&caches.payload),
                warm_local_cache_on_publish: object_tier.warm_local_cache_on_publish,
                config,
            },
            checkpoints,
        }))
    }
}

struct SinkApplyCommand {
    expected: DurableSinkCheckpoint,
    appends: Vec<DurableAppend>,
    next: DurableSinkCheckpoint,
    response: SyncSender<EngineResult<DurableSinkApply>>,
}

#[allow(clippy::type_complexity)]
enum SinkCommand {
    #[cfg(test)]
    VisitOwner(Box<dyn FnOnce() + Send>),
    Apply(SinkApplyCommand),
    Query {
        queries: Arc<[LogQuery]>,
        response: SyncSender<(ShardId, TelemetryResult<Vec<LogMatch>>)>,
    },
    QueryProjected {
        queries: Arc<[LogQuery]>,
        include_typed_metadata: bool,
        include_fields: bool,
        response: SyncSender<(ShardId, TelemetryResult<Vec<LogMatch>>)>,
    },
    ScanLogs {
        request: crate::stripe::ScanRequest,
        response: SyncSender<TelemetryResult<crate::stripe::ScanWindow>>,
    },
    ExchangeLogTier {
        partition: TopicPartition,
        returning: Option<Box<TelemetryObjectTier<SharedTelemetryObjectStore>>>,
        response: SyncSender<
            TelemetryResult<Option<Box<TelemetryObjectTier<SharedTelemetryObjectStore>>>>,
        >,
    },
    QueryProjectedSingle {
        query: LogQuery,
        include_typed_metadata: bool,
        include_fields: bool,
        response: SyncSender<ProjectedQueryResponse>,
    },
    QueryProjectedEach {
        queries: Arc<[IndexedProjectedQuery]>,
        include_typed_metadata: bool,
        include_fields: bool,
        response: SyncSender<(ShardId, TelemetryResult<Vec<(usize, Vec<LogMatch>)>>)>,
    },
    QueryMessagesTopK {
        queries: Arc<[LogQuery]>,
        scorer: RelevanceScorer,
        limit: usize,
        response: SyncSender<(ShardId, TelemetryResult<Vec<LogMessageMatch>>)>,
    },
    QueryTraceIds {
        queries: Arc<[LogQuery]>,
        response: SyncSender<(ShardId, TelemetryResult<Vec<TraceId>>)>,
    },
    CountQueries {
        queries: Vec<LogQuery>,
        response: SyncSender<(ShardId, TelemetryResult<u64>)>,
    },
    GroupQueries {
        queries: Vec<LogQuery>,
        keys: Vec<crate::AnalyticsGroupKey>,
        response: SyncSender<(
            ShardId,
            TelemetryResult<BTreeMap<Vec<Option<Arc<str>>>, u64>>,
        )>,
    },
    CountLogs {
        tenant: Arc<str>,
        partitions: Vec<TopicPartition>,
        response: SyncSender<(ShardId, TelemetryResult<u64>)>,
    },
    ActiveLogPartitions {
        tenant: Arc<str>,
        range: TierQueryRange,
        stop: Option<tokio::sync::watch::Receiver<()>>,
        response: SyncSender<(ShardId, TelemetryResult<Vec<TopicPartition>>)>,
    },
    QueryTraces {
        query: TraceQuery,
        response: SyncSender<TelemetryResult<Vec<DurableSpan>>>,
    },
    QueryTraceProjected {
        query: TraceQuery,
        response: SyncSender<TelemetryResult<Vec<TraceProjection>>>,
    },
    QueryMetrics {
        query: MetricQuery,
        response: SyncSender<TelemetryResult<Vec<DurableMetricPoint>>>,
    },
    QueryMetricTimestamps {
        query: MetricTimestampQuery,
        response: SyncSender<TelemetryResult<Vec<DurableMetricPoint>>>,
    },
    Correlate {
        query: CorrelationQuery,
        signal_cutoffs: [u64; 3],
        buffer: Vec<TelemetryRecordRef>,
        response: SyncSender<TelemetryResult<Vec<TelemetryRecordRef>>>,
    },
    Flush {
        response: SyncSender<TelemetryResult<usize>>,
    },
    SelectedSourceOffsets {
        shard_count: NonZeroU32,
        response: SyncSender<TelemetryResult<Vec<(TopicPartition, LogicalOffset)>>>,
    },
    RetainObjectTier {
        signal_cutoffs: [u64; 3],
        max_payload_bytes_per_partition: Option<u64>,
        response: SyncSender<TelemetryResult<TierRetentionReport>>,
    },
    RetainedPayloadBytes {
        response: SyncSender<TelemetryResult<u64>>,
    },
}

struct SinkState {
    shard_id: ShardId,
    sender: Mutex<Option<SinkCommandSender>>,
    worker: Mutex<Option<JoinHandle<()>>>,
    query_workers: Arc<RwLock<QueryWorkerRegistry>>,
}

impl Drop for SinkState {
    fn drop(&mut self) {
        if let Ok(mut workers) = self.query_workers.write() {
            workers.remove(self.shard_id);
        }
        if let Ok(sender) = self.sender.get_mut() {
            sender.take();
        }
        if let Ok(worker) = self.worker.get_mut()
            && let Some(worker) = worker.take()
        {
            let _ = worker.join();
        }
    }
}

#[derive(Clone)]
enum ShardSinkOwner {
    Legacy(Arc<SinkState>),
    #[cfg(unix)]
    Owned(Arc<owned_log::OwnedLogWorker>),
}
#[derive(Clone)]
struct ShardTelemetryStripeSink {
    state: ShardSinkOwner,
}

impl fmt::Debug for ShardTelemetryStripeSink {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ShardTelemetryStripeSink")
            .field(
                "shard_id",
                &match &self.state {
                    ShardSinkOwner::Legacy(s) => s.shard_id,
                    #[cfg(unix)]
                    ShardSinkOwner::Owned(s) => s.shard_id(),
                },
            )
            .finish_non_exhaustive()
    }
}

impl DurableAppendSink for ShardTelemetryStripeSink {
    fn apply(
        &self,
        expected: DurableSinkCheckpoint,
        appends: &[DurableAppend],
        next: DurableSinkCheckpoint,
    ) -> EngineResult<DurableSinkApply> {
        let state = match &self.state {
            ShardSinkOwner::Legacy(state) => state,
            #[cfg(unix)]
            ShardSinkOwner::Owned(_) => {
                return Err(EngineError::UnsupportedDurability(
                    "owned log worker requires original native work",
                ));
            }
        };
        let (response, receiver) = sync_channel(1);
        let sender = state
            .sender
            .lock()
            .map_err(|_| EngineError::CorruptState("shard-telemetry sink lock poisoned".into()))?
            .as_ref()
            .cloned()
            .ok_or(EngineError::WorkerStopped(state.shard_id))?;
        sender
            .send(SinkCommand::Apply(SinkApplyCommand {
                expected,
                appends: appends.to_vec(),
                next,
                response,
            }))
            .map_err(|_| EngineError::WorkerStopped(state.shard_id))?;
        receiver
            .recv()
            .map_err(|_| EngineError::WorkerStopped(state.shard_id))?
    }
    #[cfg(unix)]
    fn apply_until(
        &self,
        expected: DurableSinkCheckpoint,
        appends: &[DurableAppend],
        next: DurableSinkCheckpoint,
        work: &shard_stream_engine::NativeResumeWork,
    ) -> shard_stream_engine::NativeResumeCallbackResult<DurableSinkApply> {
        match &self.state {
            ShardSinkOwner::Owned(worker) => worker.apply_until(expected, appends, next, work),
            ShardSinkOwner::Legacy(_) => {
                Err(shard_stream_engine::NativeResumeCallbackError::unsupported(
                    "durable sink has no bounded apply producer",
                ))
            }
        }
    }
}

/// Cloneable read service for the stripes owned by durable sink workers.
///
/// Global queries are sent to every active owner thread so bounded stripe
/// lookups can execute in parallel. Partition-affine queries are routed to
/// their owner before the result is merged in the deterministic order used by
/// [`crate::ShardTelemetry`].
#[derive(Debug, Clone)]
pub struct TelemetryService {
    pub(crate) projections: Option<Arc<crate::projection::Storage>>,
    workers: Arc<RwLock<QueryWorkerRegistry>>,
    correlation_buffers: Arc<Mutex<CorrelationBufferPool>>,
    active_log_partition_cache: Option<Arc<Mutex<ActiveLogPartitionCache>>>,
    checkpoint_affinity: Arc<OnceLock<CheckpointAffinity>>,
    tier_caches: Option<TierCaches>,
    object_store: Option<SharedTelemetryObjectStore>,
    publisher: Option<Arc<Publisher>>,
    router: TelemetryRouter,
    max_ingest_bytes: usize,
    native_query_work: Option<crate::NativeQueryWorkLimits>,
    native_resident: Option<crate::NativeResidentLimits>,
}
