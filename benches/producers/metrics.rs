//! Metric points use the signal benchmark's HTTP duration series. Each encoded
//! chunk holds one series. The churn cases change the instance label on every row.

use std::sync::Arc;

use shard_stream_core::{LogicalOffset, ShardId, TopicPartition};
use shard_telemetry::{
    DurableMetricPoint, ExplicitHistogramValue, ExponentialHistogramBuckets,
    ExponentialHistogramValue, HistogramBucketSpan, HistogramCount::Integer, MetricExemplar,
    MetricIdentity, MetricKind, MetricValue, NumberValue, OtlpMetricEvent, ResourceContext,
    ScopeContext, SeriesFingerprint, ShardTelemetryConfig, TelemetryAttribute, TelemetryRecordRef,
    TelemetryRouter, TelemetrySignal, TelemetryValue, decode_metric_chunk, encode_metric_chunk,
};

use super::{BResult, Prepared, Proof, Window, Work};

pub(super) const STAGES: &[&str] = &[
    "metric-fingerprint-stable",
    "metric-fingerprint-churn",
    "metric-cached-stable",
    "metric-cached-churn",
    "metric-route-stable",
    "metric-route-churn",
    "metric-fingerprint-route-stable",
    "metric-fingerprint-route-churn",
    "metric-point-stable",
    "metric-point-explicit",
    "metric-point-sparse",
    "metric-chunk-stable",
    "metric-chunk-explicit",
    "metric-chunk-sparse",
    "metric-point-chunk-stable",
    "metric-point-chunk-explicit",
    "metric-point-chunk-sparse",
];

pub(super) fn prepare(stage: &str, window: Window) -> BResult<Prepared> {
    let (operation, profile) = stage.rsplit_once('-').ok_or("missing metric profile")?;
    let router = TelemetryRouter::from_config(&ShardTelemetryConfig::default());
    let source = Source::new(profile, router)?;
    let (points, bytes) = window.collect(|ordinal| {
        let mut point = source.point(ordinal);
        if profile == "churn" {
            Arc::make_mut(&mut point.identity).point_attributes = labels(ordinal);
            point.record_ref.topic_partition =
                router.metric(&point.identity.tenant, point.series_fingerprint());
        }
        Ok(point)
    })?;
    let rows = points.len();
    let action = match operation {
        "metric-fingerprint" => Action::Fingerprint(Vec::with_capacity(rows)),
        "metric-cached" => Action::Cached(Vec::with_capacity(rows)),
        "metric-route" => Action::Route(Vec::with_capacity(rows)),
        "metric-fingerprint-route" => Action::FingerprintRoute(Vec::with_capacity(rows)),
        "metric-point" | "metric-chunk" | "metric-point-chunk" => {
            return Prepared::new(
                rows,
                bytes,
                Chunk {
                    source,
                    first: window.first,
                    points,
                    built: (operation != "metric-chunk").then(|| Vec::with_capacity(rows)),
                    encoded: (operation != "metric-point").then(Vec::new),
                },
            );
        }
        _ => return Err("unknown metric operation".into()),
    };
    let events = points
        .iter()
        .cloned()
        .map(OtlpMetricEvent::from_durable)
        .collect::<Result<_, _>>()?;
    Prepared::new(
        rows,
        bytes,
        Series {
            points,
            events,
            router,
            action,
        },
    )
}

enum Action {
    Fingerprint(Vec<SeriesFingerprint>),
    Cached(Vec<SeriesFingerprint>),
    Route(Vec<TopicPartition>),
    FingerprintRoute(Vec<TopicPartition>),
}

struct Series {
    points: Vec<DurableMetricPoint>,
    events: Vec<OtlpMetricEvent>,
    router: TelemetryRouter,
    action: Action,
}

impl Work for Series {
    fn run(&mut self) -> BResult<()> {
        match &mut self.action {
            Action::Fingerprint(ids) => {
                ids.extend(
                    self.points
                        .iter()
                        .map(DurableMetricPoint::series_fingerprint),
                );
            }
            Action::Cached(ids) => {
                ids.extend(self.events.iter().map(OtlpMetricEvent::series_fingerprint));
            }
            Action::Route(routes) => routes.extend(self.events.iter().map(|event| {
                self.router
                    .metric(event.tenant(), event.series_fingerprint())
            })),
            Action::FingerprintRoute(routes) => routes.extend(self.points.iter().map(|point| {
                self.router
                    .metric(&point.identity.tenant, point.series_fingerprint())
            })),
        }
        Ok(())
    }

    fn check(&mut self, proof: &mut Proof) -> BResult<usize> {
        let valid = match &mut self.action {
            Action::Fingerprint(ids) => ids
                .drain(..)
                .eq(self.events.iter().map(OtlpMetricEvent::series_fingerprint)),
            Action::Cached(ids) => ids.drain(..).eq(self
                .points
                .iter()
                .map(DurableMetricPoint::series_fingerprint)),
            Action::Route(routes) | Action::FingerprintRoute(routes) => routes.drain(..).eq(self
                .points
                .iter()
                .map(|point| point.record_ref.topic_partition)),
        };
        if !valid {
            return Err("metric series or route mismatch".into());
        }
        for point in &self.points {
            proof.row(point)?;
        }
        Ok(0)
    }
}

struct Chunk {
    source: Source,
    first: usize,
    points: Vec<DurableMetricPoint>,
    built: Option<Vec<DurableMetricPoint>>,
    encoded: Option<Vec<u8>>,
}

impl Work for Chunk {
    fn run(&mut self) -> BResult<()> {
        let input: &[DurableMetricPoint] = if let Some(built) = &mut self.built {
            built.extend((0..self.points.len()).map(|i| self.source.point(self.first + i)));
            built
        } else {
            &self.points
        };
        if let Some(bytes) = &mut self.encoded {
            *bytes = encode_metric_chunk(input)?;
        }
        Ok(())
    }

    fn check(&mut self, proof: &mut Proof) -> BResult<usize> {
        if let Some(built) = &mut self.built {
            if *built != self.points {
                return Err("typed metric points changed".into());
            }
            built.clear();
        }
        let mut emitted = 0;
        if let Some(bytes) = &mut self.encoded {
            emitted = bytes.len();
            if decode_metric_chunk(bytes)? != self.points {
                return Err("metric chunk fields or ordering changed".into());
            }
            *bytes = Vec::new();
        }
        for point in &self.points {
            proof.row(point)?;
        }
        Ok(emitted)
    }
}

fn labels(instance: usize) -> Arc<Vec<TelemetryAttribute>> {
    Arc::new(vec![
        TelemetryAttribute::new("http.route", TelemetryValue::String("/checkout".into())),
        TelemetryAttribute::new("http.response.status_code", TelemetryValue::Integer(200)),
        TelemetryAttribute::new(
            "instance",
            TelemetryValue::String(format!("node-{instance}").into()),
        ),
    ])
}

struct Source {
    identity: Arc<MetricIdentity>,
    partition: TopicPartition,
    description: Arc<str>,
    metadata: Arc<Vec<TelemetryAttribute>>,
    exemplars: Arc<Vec<MetricExemplar>>,
}

impl Source {
    fn new(profile: &str, router: TelemetryRouter) -> BResult<Self> {
        let identity = Arc::new(MetricIdentity {
            tenant: "tenant-a".into(),
            resource: Arc::new(ResourceContext {
                attributes: Arc::new(vec![TelemetryAttribute::new(
                    "service.name",
                    TelemetryValue::String("checkout-api".into()),
                )]),
                ..ResourceContext::default()
            }),
            scope: Arc::new(ScopeContext {
                name: "checkout/http".into(),
                ..ScopeContext::default()
            }),
            name: "http.server.request.duration".into(),
            unit: "ms".into(),
            kind: match profile {
                "stable" | "churn" => MetricKind::Gauge,
                "explicit" => MetricKind::ExplicitHistogram { temporality: 2 },
                "sparse" => MetricKind::ExponentialHistogram { temporality: 2 },
                _ => return Err("unknown metric profile".into()),
            },
            point_attributes: labels(0),
        });
        Ok(Self {
            partition: router.metric(&identity.tenant, identity.fingerprint()),
            identity,
            description: "HTTP server request duration".into(),
            metadata: Arc::default(),
            exemplars: Arc::default(),
        })
    }

    fn point(&self, ordinal: usize) -> DurableMetricPoint {
        const BASE: u64 = 1_785_700_000_000_000_000;
        let offset = ordinal as u64;
        // Both cumulative histograms add observations of 0, 3, 5 and 65 ms per tick.
        let n = offset + 1;
        let value = match self.identity.kind {
            MetricKind::Gauge => MetricValue::Gauge(NumberValue::from_f64(
                4.0 + ((offset * 17) % 910) as f64 / 10.0,
            )),
            MetricKind::ExplicitHistogram { .. } => {
                MetricValue::ExplicitHistogram(ExplicitHistogramValue {
                    count: Integer(4 * n),
                    sum_bits: Some((73.0 * n as f64).to_bits()),
                    bucket_counts: Arc::new(vec![Integer(n); 4]),
                    explicit_bounds_bits: Arc::new(vec![
                        1.0_f64.to_bits(),
                        4.0_f64.to_bits(),
                        8.0_f64.to_bits(),
                    ]),
                    min_bits: Some(0),
                    max_bits: Some(65.0_f64.to_bits()),
                    reset_hint: 0,
                })
            }
            MetricKind::ExponentialHistogram { .. } => {
                MetricValue::ExponentialHistogram(ExponentialHistogramValue {
                    count: Integer(4 * n),
                    sum_bits: Some((73.0 * n as f64).to_bits()),
                    scale: 0,
                    zero_count: Integer(n),
                    positive: Some(ExponentialHistogramBuckets {
                        spans: Arc::new(vec![
                            HistogramBucketSpan {
                                offset: 1,
                                length: 2,
                            },
                            HistogramBucketSpan {
                                offset: 3,
                                length: 1,
                            },
                        ]),
                        bucket_counts: Arc::new(vec![Integer(n); 3]),
                    }),
                    negative: None,
                    min_bits: Some(0),
                    max_bits: Some(65.0_f64.to_bits()),
                    zero_threshold_bits: 0,
                    reset_hint: 0,
                })
            }
            _ => unreachable!("only gauges and histograms are prepared"),
        };
        DurableMetricPoint {
            stream_shard_id: ShardId::new(0),
            record_ref: TelemetryRecordRef::for_signal(
                TelemetrySignal::Metrics,
                self.partition,
                LogicalOffset::new(offset),
            ),
            identity: Arc::clone(&self.identity),
            description: Arc::clone(&self.description),
            metadata: Arc::clone(&self.metadata),
            start_time_unix_nanos: BASE,
            timestamp_unix_nanos: BASE + n * 1_000_000,
            flags: 0,
            value,
            exemplars: Arc::clone(&self.exemplars),
        }
    }
}
