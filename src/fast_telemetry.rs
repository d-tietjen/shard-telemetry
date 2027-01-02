//! Direct metric snapshots from `fast-telemetry` into an embedded store.
//!
//! Metric recording remains entirely inside `fast-telemetry`. A host-owned
//! background task calls [`FastTelemetryExporter::export_once`] at a bounded
//! interval; only that snapshot path allocates storage-native points or waits
//! for the local durable WAL.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex, TryLockError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use ::fast_telemetry::{
    DistributionSnapshot, HistogramSnapshot, MetricLabels, MetricMeta, MetricVisitor, Runtime,
};
use shard_stream_core::{LogicalOffset, LogicalPartitionId, ShardId, TopicPartition};

use crate::{
    DurableMetricPoint, EmbeddedTelemetryRuntime, ExplicitHistogramValue,
    ExponentialHistogramBuckets, ExponentialHistogramValue, HistogramBucketSpan, HistogramCount,
    LokiApiError, METRICS_TOPIC_ID, MetricIdentity, MetricKind, MetricValue, NumberValue,
    ResourceContext, ScopeContext, TelemetryAttribute, TelemetryRecordRef, TelemetrySignal,
    TelemetryValue,
};

const CUMULATIVE_TEMPORALITY: i32 = 2;
const DEFAULT_EXPORT_INTERVAL: Duration = Duration::from_secs(5);
const DEFAULT_MAX_POINTS_PER_EXPORT: usize = 65_536;
const DEFAULT_MAX_SERIES: usize = 65_536;

/// Bounded configuration for a periodic `fast-telemetry` snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FastTelemetryConfig {
    /// Tenant attached to every exported metric series.
    pub tenant: Arc<str>,
    /// Resource attributes attached to every exported metric series.
    pub resource_attributes: Arc<Vec<TelemetryAttribute>>,
    /// Version attached to each registered `fast-telemetry` scope.
    pub scope_version: Arc<str>,
    /// Recommended interval for the host-owned export timer.
    pub interval: Duration,
    /// Maximum points emitted by one runtime snapshot.
    pub max_points_per_export: usize,
    /// Maximum distinct metric identities admitted over this exporter's
    /// lifetime, including arbitrary label combinations.
    pub max_series: usize,
    /// Whether zero counters and empty histograms/distributions are skipped.
    pub skip_empty_cumulative: bool,
    /// Whether an export waits until the local query index has applied its WAL
    /// append.
    pub wait_for_index: bool,
}

impl FastTelemetryConfig {
    /// Creates a conventional configuration with one `service.name` resource
    /// attribute.
    #[must_use]
    pub fn new(tenant: impl Into<Arc<str>>, service_name: impl Into<Arc<str>>) -> Self {
        Self {
            tenant: tenant.into(),
            resource_attributes: Arc::new(vec![TelemetryAttribute::new(
                "service.name",
                TelemetryValue::String(service_name.into()),
            )]),
            scope_version: Arc::from("fast-telemetry"),
            interval: DEFAULT_EXPORT_INTERVAL,
            max_points_per_export: DEFAULT_MAX_POINTS_PER_EXPORT,
            max_series: DEFAULT_MAX_SERIES,
            skip_empty_cumulative: true,
            wait_for_index: true,
        }
    }

    /// Adds one typed resource attribute to every exported series.
    #[must_use]
    pub fn with_resource_attribute(mut self, attribute: TelemetryAttribute) -> Self {
        Arc::make_mut(&mut self.resource_attributes).push(attribute);
        self
    }

    /// Sets the recommended host-owned export interval.
    #[must_use]
    pub const fn with_interval(mut self, interval: Duration) -> Self {
        self.interval = interval;
        self
    }

    /// Sets the maximum points accepted from one snapshot.
    #[must_use]
    pub const fn with_max_points_per_export(mut self, max_points: usize) -> Self {
        self.max_points_per_export = max_points;
        self
    }

    /// Sets the lifetime bound for distinct exported metric identities.
    #[must_use]
    pub const fn with_max_series(mut self, max_series: usize) -> Self {
        self.max_series = max_series;
        self
    }

    /// Sets whether empty cumulative instruments are omitted.
    #[must_use]
    pub const fn with_skip_empty_cumulative(mut self, skip: bool) -> Self {
        self.skip_empty_cumulative = skip;
        self
    }

    /// Chooses between query-visible and WAL-only local acknowledgement.
    #[must_use]
    pub const fn with_wait_for_index(mut self, wait_for_index: bool) -> Self {
        self.wait_for_index = wait_for_index;
        self
    }

    fn validate(&self) -> Result<(), LokiApiError> {
        if self.tenant.is_empty() {
            return Err(LokiApiError::configuration(
                "fast-telemetry tenant must not be empty",
            ));
        }
        if self.interval.is_zero() {
            return Err(LokiApiError::configuration(
                "fast-telemetry export interval must be nonzero",
            ));
        }
        if self.max_points_per_export == 0 {
            return Err(LokiApiError::configuration(
                "fast-telemetry export point limit must be nonzero",
            ));
        }
        if self.max_series == 0 {
            return Err(LokiApiError::configuration(
                "fast-telemetry export series limit must be nonzero",
            ));
        }
        Ok(())
    }
}

/// Counters returned by one embedded snapshot export.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FastTelemetryExportReport {
    /// Points observed after empty-cumulative filtering and before the cap.
    pub observed_points: usize,
    /// Points omitted by either the per-export point cap or lifetime series
    /// admission cap.
    pub dropped_points: usize,
    /// Points omitted because their distinct identity exceeded the lifetime
    /// series cap.
    pub dropped_cardinality_points: usize,
    /// Distinct identities currently admitted by this exporter.
    pub admitted_series: usize,
    /// Points acknowledged by the embedded store.
    pub appended_points: usize,
    /// Per-series durable envelopes appended by the store.
    pub append_batches: usize,
    /// Whether another export was already active.
    pub skipped_busy: bool,
}

/// A reusable, caller-owned visitor for an object writer. Keep this with the
/// application's metric registry. The visitor's point and series limits cap
/// its own descriptor cache independently of the writer's fixed-size slots.
pub struct FastTelemetryObjectSource {
    runtime: Arc<Runtime>,
    config: FastTelemetryConfig,
    snapshot: snapshot::Snapshot,
}

/// Counts for one metric observation. Queue admission is not durability.
pub struct ObjectMetricSubmission {
    /// Points observed after empty-cumulative filtering.
    pub observed_points: usize,
    /// Points excluded by configured point or series limits.
    pub dropped_points: usize,
    /// Points handed to the writer, pending catalog selection.
    pub queued_points: usize,
    /// No receipt is necessary for an empty snapshot.
    pub receipt: Option<crate::ObjectReceipt>,
}

impl FastTelemetryObjectSource {
    /// Attach to an existing registry without adding work to counter updates.
    /// Resource values allow at most 64 nested arrays or maps.
    /// A successful source retains shared handles to the checked values.
    /// An invalid resource remains entirely with the caller.
    pub fn new(runtime: Arc<Runtime>, config: &FastTelemetryConfig) -> Result<Self, LokiApiError> {
        // These are the only caller-supplied typed values in a snapshot.
        // Validate before collect() can fingerprint the first series.
        use crate::telemetry::object_depth::{self, Limit};
        object_depth::snapshot(&config.resource_attributes).map_err(|limit| {
            LokiApiError::configuration(match limit {
                Limit::Nesting => "object snapshot resource value nesting exceeds 64 containers",
                Limit::Bytes => "object snapshot resource exceeds metric sidecar limit",
            })
        })?;
        config.validate()?;
        Ok(Self {
            runtime,
            snapshot: snapshot::Snapshot::new(config),
            config: config.clone(),
        })
    }

    /// Use an increasing timestamp across all metric sources in this archive.
    /// Replay the latest timestamp only with the same snapshot values.
    /// Visit once on the host's export tick. The object writer has no local
    /// index, so the caller uses the returned receipt for durable completion.
    /// On admission failure the writer counts every observed point as refused,
    /// including those that would have appeared in the report as dropped.
    pub fn submit_at(
        &mut self,
        writer: &crate::ObjectWriter,
        timestamp_unix_nanos: u64,
    ) -> Result<ObjectMetricSubmission, LokiApiError> {
        self.snapshot
            .object(&self.runtime, writer, &self.config, timestamp_unix_nanos)
    }
}

/// Background-driven bridge from a `fast-telemetry` runtime to local durable
/// storage.
pub struct FastTelemetryExporter {
    runtime: Arc<Runtime>,
    embedded: Arc<EmbeddedTelemetryRuntime>,
    config: FastTelemetryConfig,
    snapshot: Mutex<snapshot::Snapshot>,
}

impl FastTelemetryExporter {
    /// Creates an exporter for one runtime and embedded store.
    ///
    /// Construct this through [`EmbeddedTelemetryRuntime::attach`] before
    /// marking the embedded runtime ready. Call [`Self::export_once`] only
    /// from a background worker, never from an application metric update.
    pub fn new(
        runtime: Arc<Runtime>,
        embedded: Arc<EmbeddedTelemetryRuntime>,
        config: FastTelemetryConfig,
    ) -> Result<Self, LokiApiError> {
        config.validate()?;
        embedded.require_writable_source()?;
        Ok(Self {
            runtime,
            embedded,
            snapshot: Mutex::new(snapshot::Snapshot::new(&config)),
            config,
        })
    }

    /// Returns the recommended interval for a host-owned periodic task.
    #[must_use]
    pub const fn interval(&self) -> Duration {
        self.config.interval
    }

    /// Snapshots registered metric groups at the current wall-clock time.
    pub fn export_once(&self) -> Result<FastTelemetryExportReport, LokiApiError> {
        self.export_once_at(unix_nanos_now())
    }

    /// Snapshots registered metric groups at an explicit timestamp.
    pub fn export_once_at(
        &self,
        timestamp_unix_nanos: u64,
    ) -> Result<FastTelemetryExportReport, LokiApiError> {
        let mut snapshot = match self.snapshot.try_lock() {
            Ok(snapshot) => snapshot,
            Err(TryLockError::WouldBlock) => {
                return Ok(FastTelemetryExportReport {
                    skipped_busy: true,
                    ..FastTelemetryExportReport::default()
                });
            }
            Err(TryLockError::Poisoned(_)) => {
                return Err(LokiApiError::internal(
                    "fast-telemetry snapshot lock poisoned",
                ));
            }
        };
        snapshot.export(
            &self.runtime,
            &self.embedded,
            &self.config,
            timestamp_unix_nanos,
        )
    }
}

mod snapshot;

/// First failure while projecting a snapshot for an object writer.
#[derive(Clone, Copy)]
pub(crate) enum SnapshotLimit {
    Slot,
    Projection,
    Busy,
}

impl MetricVisitor for snapshot::Visitor<'_> {
    fn counter(&mut self, meta: MetricMeta<'_>, labels: MetricLabels<'_>, value: i64) {
        if self.config.skip_empty_cumulative && value == 0 {
            return;
        }
        self.push(
            meta,
            labels,
            MetricKind::Sum {
                temporality: CUMULATIVE_TEMPORALITY,
                monotonic: true,
            },
            || MetricValue::Sum(NumberValue::Integer(value)),
        );
    }

    fn gauge_i64(&mut self, meta: MetricMeta<'_>, labels: MetricLabels<'_>, value: i64) {
        self.push(meta, labels, MetricKind::Gauge, || {
            MetricValue::Gauge(NumberValue::Integer(value))
        });
    }

    fn gauge_f64(&mut self, meta: MetricMeta<'_>, labels: MetricLabels<'_>, value: f64) {
        self.push(meta, labels, MetricKind::Gauge, || {
            MetricValue::Gauge(NumberValue::from_f64(value))
        });
    }

    fn histogram(
        &mut self,
        meta: MetricMeta<'_>,
        labels: MetricLabels<'_>,
        histogram: &dyn HistogramSnapshot,
    ) {
        if self.config.skip_empty_cumulative && histogram.count() == 0 {
            return;
        }
        self.push(
            meta,
            labels,
            MetricKind::ExplicitHistogram {
                temporality: CUMULATIVE_TEMPORALITY,
            },
            || {
                let mut explicit_bounds_bits = Vec::new();
                let mut bucket_counts = Vec::new();
                let mut previous = 0_u64;
                histogram.visit_buckets(&mut |bound, cumulative_count| {
                    explicit_bounds_bits.push((bound as f64).to_bits());
                    bucket_counts.push(HistogramCount::Integer(
                        cumulative_count.saturating_sub(previous),
                    ));
                    previous = cumulative_count;
                });
                bucket_counts.push(HistogramCount::Integer(
                    histogram.count().saturating_sub(previous),
                ));
                MetricValue::ExplicitHistogram(ExplicitHistogramValue {
                    count: HistogramCount::Integer(histogram.count()),
                    sum_bits: Some((histogram.sum() as f64).to_bits()),
                    bucket_counts: Arc::new(bucket_counts),
                    explicit_bounds_bits: Arc::new(explicit_bounds_bits),
                    min_bits: None,
                    max_bits: None,
                    reset_hint: 0,
                })
            },
        );
    }

    fn distribution(
        &mut self,
        meta: MetricMeta<'_>,
        labels: MetricLabels<'_>,
        distribution: &dyn DistributionSnapshot,
    ) {
        if self.config.skip_empty_cumulative && distribution.count() == 0 {
            return;
        }
        self.push(
            meta,
            labels,
            MetricKind::ExponentialHistogram {
                temporality: CUMULATIVE_TEMPORALITY,
            },
            || {
                let mut sparse = Vec::new();
                distribution
                    .visit_positive_buckets(&mut |index, count| sparse.push((index, count)));
                sparse.sort_unstable_by_key(|(index, _)| *index);
                let positive = (!sparse.is_empty()).then(|| {
                    let mut spans = Vec::<HistogramBucketSpan>::new();
                    let mut counts = Vec::with_capacity(sparse.len());
                    let mut prior_end = 0_i64;
                    for (index, count) in sparse {
                        let index = i64::from(index);
                        if let Some(span) = spans.last_mut()
                            && index == prior_end
                        {
                            span.length = span.length.saturating_add(1);
                        } else {
                            let offset = if spans.is_empty() {
                                index
                            } else {
                                index.saturating_sub(prior_end)
                            };
                            spans.push(HistogramBucketSpan {
                                offset: i32::try_from(offset).unwrap_or(i32::MAX),
                                length: 1,
                            });
                        }
                        counts.push(HistogramCount::Integer(count));
                        prior_end = index.saturating_add(1);
                    }
                    ExponentialHistogramBuckets {
                        spans: Arc::new(spans),
                        bucket_counts: Arc::new(counts),
                    }
                });
                MetricValue::ExponentialHistogram(ExponentialHistogramValue {
                    count: HistogramCount::Integer(distribution.count()),
                    sum_bits: Some((distribution.sum() as f64).to_bits()),
                    scale: 0,
                    zero_count: HistogramCount::Integer(distribution.zero_count()),
                    positive,
                    negative: None,
                    // The visitor only reports bucket bounds. Exact sample extrema are unknown.
                    min_bits: None,
                    max_bits: None,
                    zero_threshold_bits: 0.0_f64.to_bits(),
                    reset_hint: 0,
                })
            },
        );
    }
}

fn unix_nanos_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::ZERO)
        .as_nanos()
        .try_into()
        .unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use std::time::{SystemTime, UNIX_EPOCH};

    use ::fast_telemetry::{
        Counter, Distribution, ExportMetrics, Gauge, Histogram, MetricKind as FastMetricKind,
        MetricLabel, MetricLabels, MetricMeta, MetricScope, RuntimeConfig,
    };

    use super::*;
    use crate::{EmbeddedTelemetryConfig, MetricQuery};

    struct TestMetrics {
        requests: Counter,
        in_flight: Gauge,
        latency: Histogram,
        payload: Distribution,
    }

    impl TestMetrics {
        fn new() -> Self {
            Self {
                requests: Counter::new(4),
                in_flight: Gauge::new(),
                latency: Histogram::new(&[10, 100], 4),
                payload: Distribution::new(4),
            }
        }
    }

    impl ExportMetrics for TestMetrics {
        fn visit_metrics<V: MetricVisitor + ?Sized>(&self, visitor: &mut V) {
            let route = [MetricLabel {
                name: "route",
                value: "/health",
            }];
            visitor.counter(
                MetricMeta {
                    name: "requests_total",
                    help: "Total requests.",
                    kind: FastMetricKind::Counter,
                    unit: Some("1"),
                },
                MetricLabels::slice(&route),
                self.requests.sum() as i64,
            );
            visitor.gauge_i64(
                MetricMeta {
                    name: "in_flight",
                    help: "In-flight requests.",
                    kind: FastMetricKind::Gauge,
                    unit: Some("1"),
                },
                MetricLabels::none(),
                self.in_flight.get(),
            );
            visitor.histogram(
                MetricMeta {
                    name: "latency_us",
                    help: "Request latency.",
                    kind: FastMetricKind::Histogram,
                    unit: Some("us"),
                },
                MetricLabels::none(),
                &self.latency,
            );
            visitor.distribution(
                MetricMeta {
                    name: "payload_bytes",
                    help: "Payload size.",
                    kind: FastMetricKind::Distribution,
                    unit: Some("By"),
                },
                MetricLabels::none(),
                &self.payload,
            );
        }
    }

    #[test]
    fn runtime_snapshot_is_queryable_from_the_embedded_store() {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_nanos();
        let directory = std::env::temp_dir().join(format!(
            "shard-telemetry-fast-runtime-{}-{nonce}",
            std::process::id()
        ));
        let embedded = Arc::new(
            EmbeddedTelemetryRuntime::open(EmbeddedTelemetryConfig::bounded_local(
                directory.clone(),
                Duration::from_secs(60),
            ))
            .expect("embedded runtime"),
        );
        let runtime = Runtime::new(RuntimeConfig::default());
        let registered = runtime.register_metrics(MetricScope::new("api"), TestMetrics::new());
        registered.requests.add(3);
        registered.in_flight.set(1);
        registered.latency.record(10);
        for bytes in [0, 1, 2, 3, 4, 5, 16, 17] {
            registered.payload.record(bytes);
        }

        let exporter = embedded
            .attach(|| {
                FastTelemetryExporter::new(
                    runtime,
                    Arc::clone(&embedded),
                    FastTelemetryConfig::new("tenant-a", "embedded-test"),
                )
            })
            .expect("exporter attachment");
        assert!(exporter.export_once().is_err());
        registered.in_flight.set(7);
        registered.latency.record(100);
        registered.latency.record(200);
        embedded.mark_ready().expect("ready");
        let report = exporter.export_once().expect("snapshot export");
        assert_eq!(report.observed_points, 4);
        assert_eq!(report.dropped_points, 0);
        assert_eq!(report.dropped_cardinality_points, 0);
        assert_eq!(report.admitted_series, 4);
        assert_eq!(report.appended_points, 4);
        assert!(!report.skipped_busy);

        let points = embedded
            .query_metrics(&MetricQuery {
                tenant: Arc::from("tenant-a"),
                limit: 10,
                ..MetricQuery::default()
            })
            .expect("local metric query");
        assert_eq!(points.len(), 4);
        let requests = points
            .iter()
            .find(|point| point.identity.name.as_ref() == "requests_total")
            .expect("counter");
        assert_eq!(requests.identity.scope.name.as_ref(), "api");
        assert_eq!(requests.identity.resource.attributes.len(), 1);
        assert_eq!(requests.identity.point_attributes.len(), 1);
        assert!(matches!(
            requests.value,
            MetricValue::Sum(NumberValue::Integer(3))
        ));
        assert!(
            points
                .iter()
                .any(|point| point.identity.name.as_ref() == "in_flight"
                    && matches!(point.value, MetricValue::Gauge(NumberValue::Integer(7))))
        );
        let histogram = points
            .iter()
            .find(|point| point.identity.name.as_ref() == "latency_us")
            .expect("histogram");
        let MetricValue::ExplicitHistogram(value) = &histogram.value else {
            panic!("expected explicit histogram");
        };
        assert_eq!(value.count, HistogramCount::Integer(3));
        assert_eq!(value.sum_bits, Some(310.0_f64.to_bits()));
        // The visitor exposes its final u64::MAX bucket. The stored layout
        // keeps that bound and the extra open-ended OTLP bucket for rollups.
        assert_eq!(
            value.explicit_bounds_bits.as_slice(),
            &[
                10.0_f64.to_bits(),
                100.0_f64.to_bits(),
                (u64::MAX as f64).to_bits()
            ]
        );
        assert_eq!(
            value.bucket_counts.as_slice(),
            &[
                HistogramCount::Integer(1),
                HistogramCount::Integer(1),
                HistogramCount::Integer(1),
                HistogramCount::Integer(0)
            ]
        );
        let distribution = points
            .iter()
            .find(|point| point.identity.name.as_ref() == "payload_bytes")
            .expect("distribution");
        let MetricValue::ExponentialHistogram(value) = &distribution.value else {
            panic!("expected exponential histogram");
        };
        assert_eq!(value.scale, 0);
        assert_eq!(value.count, HistogramCount::Integer(8));
        assert_eq!(value.sum_bits, Some(48.0_f64.to_bits()));
        assert_eq!(value.zero_count, HistogramCount::Integer(1));
        assert_eq!((value.min_bits, value.max_bits), (None, None));
        let positive = value.positive.as_ref().expect("positive buckets");
        assert_eq!(
            positive.spans.as_slice(),
            &[HistogramBucketSpan {
                offset: -1,
                length: 6,
            }]
        );
        assert_eq!(
            positive.bucket_counts.as_slice(),
            &[1, 1, 2, 1, 1, 1].map(HistogramCount::Integer)
        );

        registered.requests.add(2);
        registered.payload.record(4_096);
        let second = exporter.export_once().expect("second snapshot export");
        assert_eq!(second.appended_points, 4);
        let rollups = embedded
            .query_lifetime_metric_rollups("tenant-a", None)
            .expect("lifetime outcomes");
        assert_eq!(rollups.len(), 4);
        let latency = rollups
            .iter()
            .find(|rollup| rollup.identity.name.as_ref() == "latency_us")
            .expect("latency rollup");
        assert_eq!(latency.observed_points, 2);
        assert_eq!(latency.outcome, histogram.value);
        let requests = rollups
            .iter()
            .find(|rollup| rollup.identity.name.as_ref() == "requests_total")
            .expect("request lifetime outcome");
        assert_eq!(requests.observed_points, 2);
        assert!(matches!(
            requests.outcome,
            MetricValue::Sum(NumberValue::Integer(5))
        ));

        embedded.compact_retention().expect("retention pass");
        let health = embedded.storage_health().expect("storage health");
        assert_eq!(health.state, crate::EmbeddedTelemetryState::Ready);
        assert!(health.data_directory_bytes > 0);
        assert!(health.allocated_data_directory_bytes > 0);
        assert_eq!(health.backlog_items, 0);
        assert!(health.lifetime_rollup_bytes > 0);
        assert_eq!(health.lifetime_rollup_series, 4);
        assert_eq!(health.retention_runs, 1);
        assert!(health.last_successful_maintenance_unix_seconds.is_some());
        embedded.drain().expect("drain");
        drop(exporter);
        drop(embedded);
        std::fs::remove_dir_all(directory).expect("cleanup");
    }

    #[test]
    fn exporter_enforces_a_lifetime_distinct_series_cap() {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_nanos();
        let directory = std::env::temp_dir().join(format!(
            "shard-telemetry-fast-cardinality-{}-{nonce}",
            std::process::id()
        ));
        let embedded = Arc::new(
            EmbeddedTelemetryRuntime::open(EmbeddedTelemetryConfig::bounded_local(
                directory.clone(),
                Duration::from_secs(60),
            ))
            .expect("embedded runtime"),
        );
        let runtime = Runtime::new(RuntimeConfig::default());
        let registered = runtime.register_metrics(MetricScope::new("api"), TestMetrics::new());
        registered.requests.add(1);
        registered.in_flight.set(1);
        registered.latency.record(1);
        registered.payload.record(1);
        let exporter = embedded
            .attach(|| {
                FastTelemetryExporter::new(
                    runtime,
                    Arc::clone(&embedded),
                    FastTelemetryConfig::new("tenant-a", "cardinality-test").with_max_series(2),
                )
            })
            .expect("exporter attachment");
        embedded.mark_ready().expect("ready");

        let first = exporter.export_once().expect("first export");
        assert_eq!(first.observed_points, 4);
        assert_eq!(first.appended_points, 2);
        assert_eq!(first.dropped_points, 2);
        assert_eq!(first.dropped_cardinality_points, 2);
        assert_eq!(first.admitted_series, 2);
        let second = exporter.export_once().expect("second export");
        assert_eq!(second.appended_points, 2);
        assert_eq!(second.dropped_cardinality_points, 2);
        assert_eq!(second.admitted_series, 2);

        embedded.drain().expect("drain");
        drop(exporter);
        drop(embedded);
        std::fs::remove_dir_all(directory).expect("cleanup");
    }
}
