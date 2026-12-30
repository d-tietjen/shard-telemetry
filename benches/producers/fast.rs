//! One worker owns each batch and its single-shard counters. Recording counts
//! increments and series lookup counts returned handles. Each snapshot counts
//! cumulative points in one scoped runtime traversal. The adjacent stages do
//! both operations per row. No stage writes a wire frame or appends data.

use std::sync::Arc;

use fast_telemetry::{
    Counter, DistributionSnapshot, DynamicCounter, DynamicCounterSeries, ExportMetrics,
    HistogramSnapshot, MetricKind, MetricLabel, MetricLabels, MetricMeta, MetricScope,
    MetricVisitor, RegisteredMetrics, Runtime, RuntimeConfig,
};

use super::{BResult, Prepared, Proof, Window, Work};

pub(super) const STAGES: &[&str] = &[
    "fast-record-hot",
    "fast-series-stable",
    "fast-series-churn",
    "fast-series-record-stable",
    "fast-series-record-churn",
    "fast-record",
    "fast-visit",
    "fast-record-visit",
];

pub(super) fn prepare(stage: &str, window: Window) -> BResult<Prepared> {
    if !STAGES.contains(&stage) {
        return Err(format!("unknown fast telemetry stage {stage}").into());
    }
    if stage == "fast-record-hot" {
        let (increments, bytes) = window.collect(|_| Ok(1_u8))?;
        let rows = increments.len();
        return Prepared::new(
            rows,
            bytes,
            Hot {
                rows,
                counter: Counter::new(1),
            },
        );
    }
    if stage.starts_with("fast-series-") {
        let stable = stage.ends_with("-stable");
        let (routes, bytes) = window.collect(|i| Ok(route(if stable { 0 } else { i })))?;
        let rows = routes.len();
        return Prepared::new(
            rows,
            bytes,
            Lookup {
                counter: series_index(&routes, stable),
                handles: Vec::with_capacity(rows),
                routes,
                stable,
                record: stage.contains("-record-"),
            },
        );
    }

    // Different initial values expose crossed samples even when every update is +1.
    let record = stage != "fast-visit";
    let visit = stage != "fast-record";
    let (points, bytes) = window.collect(|i| {
        Ok(Point {
            route: route(i),
            total: (i % 65_536) as isize + 1,
            counter: Counter::new(1),
        })
    })?;
    let rows = points.len();
    for point in &points {
        point.counter.add(point.total - isize::from(record));
    }
    let runtime = Runtime::new(RuntimeConfig::default());
    let group = runtime.register_metrics(MetricScope::new("http"), Requests(points));
    let sink = visit.then(|| {
        let mut sink = Sink::default();
        // Reserve storage for borrowed fields before timing the counted sink.
        group.visit_metrics(&mut sink);
        sink.seen = 0;
        sink
    });
    Prepared::new(
        rows,
        bytes,
        Snapshot {
            runtime,
            group,
            record,
            sink,
        },
    )
}

fn route(i: usize) -> String {
    format!("/items/{i:016x}")
}

struct Hot {
    rows: usize,
    counter: Counter,
}

impl Work for Hot {
    fn run(&mut self) -> BResult<()> {
        for _ in 0..self.rows {
            self.counter.inc();
        }
        Ok(())
    }

    fn check(&mut self, proof: &mut Proof) -> BResult<usize> {
        // A single counter preserves only the multiplicity of identical increments.
        if self.counter.swap() != self.rows as isize {
            return Err("wrong hot counter total".into());
        }
        for _ in 0..self.rows {
            proof.row(&1_u8)?;
        }
        Ok(0)
    }
}

struct Lookup {
    counter: DynamicCounter,
    routes: Vec<String>,
    handles: Vec<DynamicCounterSeries>,
    stable: bool,
    record: bool,
}

fn series_index(routes: &[String], stable: bool) -> DynamicCounter {
    let counter = DynamicCounter::with_max_series(1, routes.len());
    if stable {
        counter.series(&[("route", &routes[0])]);
    }
    counter
}

impl Work for Lookup {
    fn run(&mut self) -> BResult<()> {
        for route in &self.routes {
            let handle = self.counter.series(&[("route", route)]);
            if self.record {
                handle.inc();
            }
            self.handles.push(handle);
        }
        Ok(())
    }

    fn check(&mut self, proof: &mut Proof) -> BResult<usize> {
        let n = self.routes.len();
        if self.handles.len() != n
            || self.counter.cardinality() != if self.stable { 1 } else { n }
            || self.counter.overflow_count() != 0
        {
            return Err("wrong series count or overflow".into());
        }
        let total = isize::from(self.record) * if self.stable { n as isize } else { 1 };
        for (handle, route) in self.handles.drain(..).zip(&self.routes) {
            // Probe identity through the independent label lookup. Equal totals alone
            // would accept duplicate handles or handles in the wrong order.
            let labels = [("route", route.as_str())];
            if handle.get() != total || self.counter.get(&labels) != total {
                return Err(format!("wrong series total for {route}").into());
            }
            handle.inc();
            if self.counter.get(&labels) != total + 1 {
                return Err(format!("wrong series handle for {route}").into());
            }
            handle.add(-1);
            proof.row(route)?;
        }
        // Keep churn cold even when the harness repeats this prepared batch.
        self.counter = series_index(&self.routes, self.stable);
        Ok(0)
    }
}

#[derive(serde::Serialize)]
struct Point {
    route: String,
    total: isize,
    #[serde(skip)]
    counter: Counter,
}

struct Requests(Vec<Point>);

const REQUESTS: MetricMeta<'static> = MetricMeta {
    name: "requests_total",
    help: "Total requests.",
    kind: MetricKind::Counter,
    unit: Some("1"),
};

impl ExportMetrics for Requests {
    fn visit_metrics<V: MetricVisitor + ?Sized>(&self, visitor: &mut V) {
        for point in &self.0 {
            let label = MetricLabel {
                name: "route",
                value: &point.route,
            };
            visitor.counter(
                REQUESTS,
                MetricLabels::one(label),
                point.counter.sum() as i64,
            );
        }
    }
}

struct Snapshot {
    runtime: Arc<Runtime>,
    group: RegisteredMetrics<Requests>,
    record: bool,
    sink: Option<Sink>,
}

impl Work for Snapshot {
    fn run(&mut self) -> BResult<()> {
        if self.record {
            for point in &self.group.0 {
                point.counter.inc();
            }
        }
        if let Some(sink) = &mut self.sink {
            self.runtime
                .visit_metrics_for_scope(self.group.scope(), sink);
        }
        Ok(())
    }

    fn check(&mut self, proof: &mut Proof) -> BResult<usize> {
        if let Some(sink) = &mut self.sink {
            if sink.seen != self.group.0.len() || sink.unexpected {
                return Err("missing or unexpected runtime observations".into());
            }
            sink.seen = 0;
        }
        for (i, point) in self.group.0.iter().enumerate() {
            if let Some(sink) = &self.sink {
                let sample = &sink.samples[i];
                if sample.kind != Some(REQUESTS.kind)
                    || sample.name != REQUESTS.name
                    || sample.help != REQUESTS.help
                    || Some(sample.unit.as_str()) != REQUESTS.unit
                    || sample.labels != 1
                    || sample.key != "route"
                    || sample.route != point.route
                    || sample.value != point.total as i64
                {
                    return Err(format!("wrong runtime observation at {i}").into());
                }
            }
            if self.record {
                if point.counter.swap() != point.total {
                    return Err(format!("wrong recorded count at {i}").into());
                }
                point.counter.add(point.total - 1);
            }
            proof.row(point)?;
        }
        Ok(0)
    }
}

#[derive(Default)]
struct Sink {
    samples: Vec<Sample>,
    seen: usize,
    unexpected: bool,
}

#[derive(Default)]
struct Sample {
    name: String,
    help: String,
    unit: String,
    kind: Option<MetricKind>,
    labels: usize,
    key: String,
    route: String,
    value: i64,
}

impl MetricVisitor for Sink {
    fn counter(&mut self, meta: MetricMeta<'_>, labels: MetricLabels<'_>, value: i64) {
        if self.seen == self.samples.len() {
            self.samples.push(Sample::default());
        }
        let sample = &mut self.samples[self.seen];
        self.seen += 1;
        meta.name.clone_into(&mut sample.name);
        meta.help.clone_into(&mut sample.help);
        meta.unit.unwrap_or_default().clone_into(&mut sample.unit);
        sample.kind = Some(meta.kind);
        sample.labels = labels.iter().len();
        if let Some(label) = labels.iter().next() {
            label.name.clone_into(&mut sample.key);
            label.value.clone_into(&mut sample.route);
        }
        sample.value = value;
    }

    fn gauge_i64(&mut self, _: MetricMeta<'_>, _: MetricLabels<'_>, _: i64) {
        self.unexpected = true;
    }

    fn gauge_f64(&mut self, _: MetricMeta<'_>, _: MetricLabels<'_>, _: f64) {
        self.unexpected = true;
    }

    fn histogram(&mut self, _: MetricMeta<'_>, _: MetricLabels<'_>, _: &dyn HistogramSnapshot) {
        self.unexpected = true;
    }

    fn distribution(
        &mut self,
        _: MetricMeta<'_>,
        _: MetricLabels<'_>,
        _: &dyn DistributionSnapshot,
    ) {
        self.unexpected = true;
    }

    fn dynamic_overflow(&mut self, _: MetricMeta<'_>, _: u64) {
        self.unexpected = true;
    }
}
