use super::*;
use crate::{EmbeddedTelemetryConfig, MetricQuery};
use ::fast_telemetry::{
    Counter, ExportMetrics, MetricKind as FastKind, MetricLabel, RuntimeConfig,
};
use std::sync::atomic::{AtomicBool, Ordering};

struct Requests {
    blue: AtomicBool,
    count: Counter,
}

impl Requests {
    fn new() -> Self {
        Self {
            blue: AtomicBool::new(false),
            count: Counter::new(1),
        }
    }
}

impl ExportMetrics for Requests {
    fn visit_metrics<V: MetricVisitor + ?Sized>(&self, visitor: &mut V) {
        let blue = self.blue.load(Ordering::Relaxed);
        visitor.counter(
            MetricMeta {
                name: "requests",
                help: "requests",
                kind: FastKind::Counter,
                unit: None,
            },
            MetricLabels::one(MetricLabel {
                name: "color",
                value: if blue { "blue" } else { "red" },
            }),
            self.count.sum() as i64,
        );
    }
}

#[test]
fn reuse_and_revalidate_positions_on_retry_registration_and_shutdown() {
    verify_snapshot(false);
}

#[test]
fn one_snapshot_across_placed_owners() {
    verify_snapshot(true);
}

fn verify_snapshot(placed: bool) {
    let t = unix_nanos_now();
    let path = std::env::temp_dir().join(format!("snapshot-{}-{t}", std::process::id()));
    let embedded = Arc::new(if placed {
        crate::EmbeddedWriterConfig::bounded(
            &path,
            Duration::from_secs(300),
            crate::EmbeddedEvictionPolicy::Delete,
            crate::EmbeddedWriterOptions::new(
                128 << 20,
                crate::WriterPlacement::Automatic { max_cores: 2 },
            ),
        )
        .expect("plan")
        .open()
        .expect("writer")
    } else {
        EmbeddedTelemetryRuntime::open(EmbeddedTelemetryConfig::bounded_local(
            &path,
            Duration::from_secs(300),
        ))
        .expect("open")
    });
    let runtime = Runtime::new(RuntimeConfig::default());
    let a = runtime.register_metrics(MetricScope::new("api"), Requests::new());
    let exporter = embedded
        .attach(|| {
            FastTelemetryExporter::new(
                Arc::clone(&runtime),
                Arc::clone(&embedded),
                FastTelemetryConfig::new("tenant", "svc")
                    .with_max_points_per_export(2)
                    .with_max_series(3),
            )
        })
        .expect("attach");
    a.count.inc();
    assert!(exporter.export_once_at(t).is_err());
    let (buffer, initial) = {
        let snapshot = exporter.snapshot.lock().expect("state");
        assert!(snapshot.batch.points.is_empty());
        assert!(exporter.export_once_at(t).expect("busy").skipped_busy);
        (
            snapshot.batch.points.as_ptr(),
            Arc::clone(&snapshot.batch.slots[0].identity),
        )
    };
    embedded.mark_ready().expect("ready");
    a.count.inc();
    let first = exporter.export_once_at(t).expect("retry");
    assert_eq!((first.appended_points, first.append_batches), (1, 1));
    {
        let snapshot = exporter.snapshot.lock().expect("state");
        assert_eq!(buffer, snapshot.batch.points.as_ptr());
        assert!(Arc::ptr_eq(&initial, &snapshot.batch.slots[0].identity));
    }
    a.blue.store(true, Ordering::Relaxed);
    let b = runtime.register_metrics(MetricScope::new("worker"), Requests::new());
    b.count.add(4);
    let second = exporter
        .export_once_at(t + 1)
        .expect("scope and label change");
    assert_eq!((second.appended_points, second.admitted_series), (2, 3));
    let c = runtime.register_metrics(MetricScope::new("api"), Requests::new());
    c.count.add(7);
    let third = exporter
        .export_once_at(t + 2)
        .expect("bounded deduplicated scopes");
    assert_eq!(
        (
            third.observed_points,
            third.appended_points,
            third.dropped_points
        ),
        (3, 2, 1)
    );
    let points = embedded
        .query_metrics(&MetricQuery {
            tenant: Arc::from("tenant"),
            limit: 16,
            ..MetricQuery::default()
        })
        .expect("read");
    assert_eq!(points.len(), 5);
    assert!(points.iter().any(|p| p.timestamp_unix_nanos == t
        && matches!(p.value, MetricValue::Sum(NumberValue::Integer(2)))
        && p.identity == initial));
    assert!(
        points
            .iter()
            .any(|p| p.identity.scope.name.as_ref() == "worker"
                && matches!(p.value, MetricValue::Sum(NumberValue::Integer(4))))
    );
    assert!(
        points
            .iter()
            .any(|p| p.identity.scope.name.as_ref() == "api"
                && p.identity.point_attributes[0].value
                    == Some(TelemetryValue::String(Arc::from("blue"))))
    );
    embedded.drain().expect("shutdown");
    assert!(exporter.export_once_at(t + 3).is_err());
    assert!(
        exporter
            .snapshot
            .lock()
            .expect("state")
            .batch
            .points
            .is_empty()
    );
    drop(exporter);
    drop(embedded);
    std::fs::remove_dir_all(path).expect("cleanup");
}

#[test]
fn capped_visitor_never_materializes_a_rejected_value() {
    let config = FastTelemetryConfig::new("tenant", "service").with_max_series(1);
    let mut snapshot = Snapshot::new(&config);
    let mut report = FastTelemetryExportReport::default();
    let mut visitor = Visitor {
        batch: &mut snapshot.batch,
        config: &config,
        scope: &Arc::new(ScopeContext::default()),
        timestamp: 12,
        report: &mut report,
    };
    let meta = MetricMeta {
        name: "g",
        help: "",
        kind: FastKind::Gauge,
        unit: None,
    };
    visitor.gauge_i64(meta, MetricLabels::none(), 3);
    visitor.push(
        MetricMeta {
            name: "new",
            ..meta
        },
        MetricLabels::none(),
        MetricKind::Gauge,
        || panic!("rejected point materialized"),
    );
    assert_eq!(report.dropped_cardinality_points, 1);
    assert_eq!(snapshot.batch.points.len(), 1);
    assert_eq!(snapshot.batch.slots.len(), 1);
}
