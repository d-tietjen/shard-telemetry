//! Signal-native logs, traces, and metrics storage for shard-stream.
//!
//! A [`ShardTelemetry`] owns one single-writer [`LogStripe`] per shard-stream
//! physical shard. Call [`ShardTelemetry::apply_durable`] from the owning
//! shard-stream worker only after the associated append is durable. This keeps
//! the append log authoritative while allowing term and metadata indexes to be
//! queried through a per-partition indexed watermark.

#![warn(missing_docs)]

mod analytics;
mod block;
mod correlation;
mod deletion;
mod dictionary;
#[cfg(feature = "eden-logger")]
mod eden_logger;
mod embedded;
mod encoding_work;
mod envelope;
mod error;
mod evidence;
#[cfg(feature = "fast-telemetry")]
mod fast_telemetry;
mod ingest_pack;
mod locality;
mod loki_api;
mod metric;
mod native_client;
mod native_log_page;
mod native_protocol;
mod native_server;
mod offload;
mod otlp;
mod otlp_server;
mod otlp_signal;
mod owned_append_pool;
mod production;
mod projection;
mod prometheus_api;
mod prometheus_protocol;
mod prometheus_xor;
mod promql;
mod provider_status;
mod query;
mod query_index;
mod query_work;
mod realtime_dictionary;
mod recovery;
mod remote_write;
mod resident;
mod rollup;
mod s3_object_store;
#[cfg(feature = "s3-read-observations")]
pub(crate) use s3_object_store::read_profile;
mod signal_ingest;
mod sink;
mod sink_journal;
mod storage_format;
mod stripe;
mod structural;
mod telemetry;
mod telemetry_store;
pub use telemetry_store::ObjectAdmissionStats;
mod tempo_api;
mod tempo_protocol;
mod tier;
mod tier_ingest;
mod trace;
mod traceql;
mod types;
mod usage_ledger;

pub use analytics::{
    ANALYTICS_SCHEMA_VERSION, AnalyticsColumn, AnalyticsGroupKey, AnalyticsGroupOrder,
    AnalyticsGroupRow, AnalyticsRelation, AnalyticsRow, AnalyticsScanOrder, AnalyticsScanRequest,
    AnalyticsWireFormat, CLICKHOUSE_COMPATIBILITY_TARGET,
};
pub use block::{BlockCatalog, BlockDescriptor, BlockId, CompressionCodec};
pub use correlation::{
    CorrelationBlockFilter, CorrelationConfig, CorrelationIndex, CorrelationQuery, CorrelationStats,
};
pub use deletion::DeleteRequest;
pub use dictionary::{
    CompressionCohortId, DictionaryCache, DictionaryCatalog, DictionaryCatalogSnapshot,
    DictionaryId, DictionaryInsert, DictionaryPublication,
};
#[cfg(feature = "eden-logger")]
pub use eden_logger::{
    EdenLogAck, EdenLogBatch, EdenLogGroup, EdenLogOrigin, EdenLogParameter, EdenLogRecord,
    EdenLogSeverity, EdenLogTemplate, EdenLogValue, EdenLogger, EdenLoggerConfig,
};
pub use embedded::{
    EmbeddedEvictionPolicy, EmbeddedMaintenanceWorker, EmbeddedMemoryPlan, EmbeddedMemoryProfile,
    EmbeddedStorageHealth, EmbeddedTelemetryConfig, EmbeddedTelemetryRuntime,
    EmbeddedTelemetryState, EmbeddedWriterBatch, EmbeddedWriterConfig, EmbeddedWriterOptions,
    EmbeddedWriterPlan, WriterPlacement,
};
pub use envelope::{MAX_TELEMETRY_ENVELOPE_BYTES, TelemetryEnvelope};
pub use error::{TelemetryError, TelemetryResult};
pub use evidence::{
    EVIDENCE_DATASET_VERSION, EvidenceAdmission, EvidenceBatchContext, EvidenceClock,
    EvidenceCommitReference, EvidenceCompleteness, EvidenceEventIdentity, EvidenceExportError,
    EvidenceExportLimits, EvidenceLossInterval, EvidenceLossReason, EvidenceLossStatus,
    EvidenceOwner, EvidencePublication, MAX_EVIDENCE_EVENTS, MAX_EVIDENCE_MANIFEST_BYTES,
    MAX_EVIDENCE_OBJECT_BYTES, PreparedEvidenceBatch,
};
#[cfg(feature = "fast-telemetry")]
pub use fast_telemetry::{
    FastTelemetryConfig, FastTelemetryExportReport, FastTelemetryExporter,
    FastTelemetryObjectSource, ObjectMetricSubmission,
};
#[cfg(unix)]
pub use ingest_pack::{
    PreparedRecoveredLogFrame, PreparedRecoveredMessages, PreparedRecoveredPackedMetadata,
    PreparedRecoveredStructuralIndex, PreparedRecoveredStructuralMetadataBytes,
    PreparedRecoveredStructuralOffsets, PreparedRecoveredStructuralSections,
    PreparedRecoveredStructuralTimestamps, RecoveredMessageBytes, RecoveredMessageLimits,
    RecoveredMessageUsage, RecoveredPackedInput, RecoveredPackedMetadataLimits,
    RecoveredPackedMetadataUsage, RecoveredPackedNode, RecoveredPackedNodeKind,
    RecoveredPackedRecord, RecoveredPackedRejection, RecoveredPackedValue,
    RecoveredStructuralIndexLimits, RecoveredStructuralIndexUsage,
    RecoveredStructuralMetadataByteUsage, RecoveredStructuralOffsetLimits,
    RecoveredStructuralOffsetUsage, RecoveredStructuralSection, RecoveredStructuralSectionLimits,
    RecoveredStructuralSectionUsage, RecoveredStructuralTimestampLimits,
    RecoveredStructuralTimestampUsage, RetainedRecoveredLogFrameError,
    RetainedRecoveredMessageError, RetainedRecoveredPackedMetadataError,
    RetainedRecoveredStructuralIndexError, RetainedRecoveredStructuralMetadataByteError,
    RetainedRecoveredStructuralOffsetError, RetainedRecoveredStructuralSectionError,
    RetainedRecoveredStructuralTimestampError, decompress_recovered_log_frame_until,
};
pub use locality::{
    CompressionBlockAssignment, CompressionBlockCollator, CompressionBlockScore,
    CompressionLocalityConfig, CompressionLocalityRecord, CompressionLocalityStats,
    CompressionPlacement, CompressionPlacementId, CompressionShardProfile, CompressionTemperature,
    LocalityGranularity, MessageFingerprint, analyze_message, fingerprint_message,
    scan_message_terms,
};
pub use loki_api::{
    LokiApiConfig, LokiApiError, LokiApiStore, LokiEntry, LokiStore, ObjectWriterStartupFailure,
    StoreHealth, StoreMetrics, loki_router, loki_router_with_clickhouse, serve_bounded_query_http,
    single_tenant_loki_api_router, single_tenant_loki_router,
};
pub use metric::{
    DurableMetricPoint, ExplicitHistogramValue, ExponentialHistogramBuckets,
    ExponentialHistogramValue, HistogramBucketSpan, HistogramCount, MetricApplyOutcome,
    MetricExemplar, MetricIdentity, MetricIngestProtocol, MetricKind, MetricQuery, MetricStripe,
    MetricValue, NumberValue, SeriesAccumulatorCheckpoint, SummaryQuantileValue, SummaryValue,
    decode_metric_chunk, encode_metric_chunk, prometheus_string_labels,
};
pub use native_client::{NativeClientConfig, NativeClientError, ShardTelemetryClient};
#[cfg(feature = "native-client-observations")]
pub use native_client::{NativeExchange, NativeExchangeKind, NativeExchangeObserver};
#[cfg(feature = "eden-logger")]
pub use native_client::{
    NativeLogTransferConfig, NativeLogTransferError, NativeLogTransferFormat,
    NativeLogTransferReport,
};
pub use native_log_page::{
    MAX_NATIVE_LOG_PAGE_BYTES, NativeLogPageQuery, NativeLogQueryPage,
    decode_native_log_page_query, decode_native_log_query_page, encode_native_log_page_query,
    encode_native_log_query_page, native_log_entry_bytes,
};
pub use native_protocol::{
    MAX_NATIVE_FRAME_BYTES, NATIVE_FRAME_HEADER_BYTES, NativeCapabilities, NativeFrame,
    NativeFrameHeader, NativeLogQueryResult, NativeOpcode, NativePartitionAck,
    NativePartitionAppend, NativeProtocolError, NativeQuery, NativeQueryDirection, NativeStatus,
    NativeTelemetryAppendAck, NativeTelemetryBatch, decode_native_capabilities,
    decode_native_log_query_result, decode_native_metric_query, decode_native_metric_query_result,
    decode_native_query, decode_native_trace_query, decode_native_trace_query_result,
    encode_native_capabilities, encode_native_log_query_result, encode_native_metric_query,
    encode_native_metric_query_result, encode_native_query, encode_native_trace_query,
    encode_native_trace_query_result, is_native_telemetry_batch,
};
pub use native_server::{NativeRequestGate, NativeServerConfig, serve_native};
pub use offload::{
    OffloadCheckpoint, OffloadError, OffloadLoopReport, OffloadReport, UpstreamOffloadConfig,
    UpstreamOffloadLoopConfig, UpstreamOffloader,
};
pub use otlp::{OtlpLogDecoder, OtlpLogEvent};
pub use otlp_server::{OtlpIngestService, OtlpReceiverConfig, otlp_http_router, serve_otlp_grpc};
pub use otlp_signal::{OtlpMetricEvent, OtlpSpanEvent, OtlpTelemetryDecoder};
pub use owned_append_pool::{
    TelemetryAppendPool, TelemetryAppendPoolLimits, TelemetryAppendPoolSetupError,
    TelemetryAppendPoolSetupFailure, TelemetryTaskRegistry,
};
pub use production::{
    ProductionMetricsSnapshot, ProductionRuntime, ServiceLifecycle, ServiceState,
    SingleTenantConfig,
};
pub use projection::{
    InsertSettings, MaterializedView, MaterializedViewStatus, ProjectionAggregate, ProjectionBatch,
    ProjectionBucket, ProjectionColumn, ProjectionFilter, ProjectionFunction, ProjectionOp,
    ProjectionOrder, ProjectionQuery, ProjectionResult, ProjectionSchema, ProjectionSelect,
    ProjectionSnapshot, ProjectionState, ProjectionStateType, ProjectionType, ProjectionValue,
    ProjectionVersion, RefreshEvery, RefreshInterval, RefreshSchedule, RefreshSettings, ViewColumn,
    ViewJoin, ViewJoinKind, ViewSource, ViewStatement, ViewTable, ViewTarget,
};
pub use prometheus_api::{PrometheusApiConfig, PrometheusService, prometheus_router};
pub use promql::{
    PromqlEngine, PromqlError, PromqlLimits, PromqlSample, PromqlSeries, PromqlValue,
};
pub use provider_status::{
    LocalPartitionPopulation, LocalPartitionProgress, LocalPartitionStatus,
    MAX_PROVIDER_STATUS_PARTITIONS, MAX_PROVIDER_STATUS_REQUEST_BYTES,
    MAX_PROVIDER_STATUS_RESPONSE_BYTES, ProviderCoverage, ProviderStatusPartition,
    ProviderStatusRequest, ProviderStatusResponse, decode_native_provider_status_request,
    decode_native_provider_status_response, encode_native_provider_status_request,
    encode_native_provider_status_response,
};
pub use query_index::{BlockQueryIndex, PersistentQueryIndex, QueryBlockMetadata, QueryHit};
pub use query_work::NativeQueryWorkLimits;
pub use realtime_dictionary::{
    RealtimeDictionaryConfig, RealtimeDictionaryObserver, RealtimeDictionaryStats,
    RealtimeDictionaryTrainer,
};
pub use recovery::{
    TelemetryRecoveryBudget, TelemetryRecoveryBuffer, TelemetryRecoveryError,
    TelemetryRecoveryLimits, TelemetryRecoveryUsage,
};
pub use remote_write::{
    DecodedRemoteWrite, METRIC_FLAG_STALE, PROMETHEUS_STALE_NAN_BITS, RemoteWriteDecoder,
    RemoteWriteStats, RemoteWriteVersion,
};
pub use resident::NativeResidentLimits;
pub use rollup::LifetimeMetricRollup;
pub use s3_object_store::{
    S3ObjectStore, S3ObjectStoreConfig, S3ObjectStorePublicationLimits,
    S3ObjectStoreTransportLimits,
};
pub use signal_ingest::{
    DockerLogRecord, DockerLogStream, decode_log_envelope, prepare_docker_log_envelope,
    prepare_docker_log_envelope_with_context, prepare_log_envelope,
    prepare_log_envelope_with_context, prepare_loki_log_envelope, prepare_metric_envelope,
    prepare_metric_envelope_with_protocol, prepare_trace_envelope,
};
pub use sink::{
    OtlpSinkConfig, PublicationStats, SinkObjectTierConfig, TelemetryService, TelemetrySinkFactory,
};
#[cfg(unix)]
pub use sink::{
    OwnedLogApplyLimits, OwnedLogDecompressionLimits, OwnedLogFactoryLimits, OwnedLogReplayLimits,
    OwnedLogReplayPlan, OwnedLogShard, OwnedLogSinkFactory, RetainedOwnedLogFactoryError,
};
#[cfg(unix)]
pub use sink_journal::{AnchoredJournalLimits, AnchoredSinkJournal, RetainedAnchoredJournalError};
pub use stripe::{
    IndexReceipt, LogStripe, LogStripeSetupFailure, LogStripeSetupLimits,
    LogStripeSetupObservation, PreparedLogStripe, RetainedLogStripeSetupError,
    ShardStreamDurableSink, ShardTelemetry, StripeConfig,
};
pub use structural::{
    DecodedStructuralRecord, EmbeddedFrameIndex, IndexedStructuralBlock, StructuralLogMetadataRef,
    StructuralRecordView, decode_embedded_frame_index, decode_structural_block,
    decode_structural_records, encode_indexed_structural_records, encode_structural_block,
    encode_structural_records, message_pattern,
};
pub use telemetry::{
    AttributeFingerprint, LOGS_TOPIC_ID, METRICS_TOPIC_ID, ResourceContext, ResourceContextId,
    ScopeContext, ScopeContextId, SeriesFingerprint, ShardTelemetryConfig, SignalConfig, SpanId,
    TRACES_TOPIC_ID, TelemetryAttribute, TelemetryEntityRef, TelemetryRouter, TelemetrySignal,
    TelemetryValue, TraceId,
};
pub(crate) use telemetry::{
    estimated_arc_str_bytes, estimated_arc_vec_storage, estimated_resource_context_bytes,
    estimated_scope_context_bytes, estimated_telemetry_attribute_bytes,
};
pub use telemetry_store::{
    DurableTelemetryConfig, DurableTelemetryLimits, DurableTelemetryStore, FetchedTelemetryBatch,
    LifetimeRollupReport, ObjectDisposition, ObjectExportRefusals, ObjectLossStats,
    ObjectPartitionResult, ObjectReceipt, ObjectWriter, ObjectWriterBatch, ObjectWriterCapacity,
    ObjectWriterConfig, ObjectWriterShutdown, ObjectWriterStats, RetentionReport,
    TelemetryAppendDurability, TelemetryAppendGate, TelemetryEngineAttachment,
    TelemetryHostAttachment, TelemetryRecoveredCatalogs,
};
pub use tempo_api::{TempoApiConfig, TempoService, tempo_router};
pub use tier::repack::{LogRepackPolicy, LogRepackStats};
pub use tier::{
    CachedObjectRange, CachedRangeBatch, CatalogGroupEntry, CatalogLease, CatalogPage,
    CatalogPageRef, CatalogPointer, CatalogRoot, LocalObjectStore, ObjectMetadata,
    ObjectStoreStats, ObjectTierConfig, RetiredObject, SharedTelemetryObjectStore,
    SignalTierPayload, SsdCacheConfig, SsdCacheStats, SsdObjectCache, TelemetryObjectStore,
    TelemetryObjectTier, TierArtifact, TierArtifactKind, TierArtifactSource, TierBlockEntry,
    TierCheckpoint, TierGroupManifest, TierGroupSource, TierQueryRange, TierRetentionReport,
    decode_signal_recovery_state, mark_group_offloaded, stage_signal_group,
    write_staged_payload_pack,
};
pub use trace::{
    DurableSpan, SpanEvent, SpanLink, SpanStatus, TraceApplyOutcome, TraceDirectory, TraceQuery,
    TraceStripe, TraceSummary, decode_trace_block, encode_trace_block,
};
pub use traceql::{
    TraceqlEngine, TraceqlError, TraceqlLimits, TraceqlMetricExemplar, TraceqlMetricSample,
    TraceqlMetricSeries, TraceqlTrace,
};
pub use types::{
    CaseSensitivity, DurableLog, LogMatch, LogPredicate, LogQuery, LogRegex, MetadataField,
    NumericComparison, QueryCursor, QueryOrder, QuerySort, TelemetryRecordRef, TextMatchKind,
    TextMatcher,
};
pub use usage_ledger::{
    EmbeddedUsageHealth, EmbeddedUsageLedger, EmbeddedUsageLedgerConfig, EmbeddedUsageSnapshot,
    FeatureUsage, MonthlyUsage, UnknownFeaturePolicy,
};
