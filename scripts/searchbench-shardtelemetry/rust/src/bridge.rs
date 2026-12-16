//! A separate process and directory for each recording control.
use std::sync::Arc;

use fast_telemetry::{
    Counter, ExportMetrics, MetricKind, MetricLabels, MetricMeta, MetricScope, MetricVisitor,
    Runtime, RuntimeConfig,
};
use serde_json::json;
use shard_telemetry::{FastTelemetryConfig, FastTelemetryExporter};

use crate::{
    Result,
    config::Config,
    counters::{Clock, Stage},
};

struct Recorded(Counter);

impl ExportMetrics for Recorded {
    fn visit_metrics<V: MetricVisitor + ?Sized>(&self, visitor: &mut V) {
        visitor.counter(
            MetricMeta {
                name: "recorded_total",
                kind: MetricKind::Counter,
                help: "Recorded operations.",
                unit: Some("1"),
            },
            MetricLabels::none(),
            self.0.sum() as i64,
        );
    }
}

pub fn run(config: &Config, enabled: bool, count: u32) -> Result<()> {
    if config.s3 {
        return Err("bridge controls require independent local directories".into());
    }
    let clock = Clock::start();
    let db = config.open()?;
    let metrics = Runtime::new(RuntimeConfig::default());
    let counter = metrics.register_metrics(
        MetricScope::new("loader-control"),
        Recorded(Counter::new(1)),
    );
    let exporter = enabled
        .then(|| {
            db.attach(|| {
                FastTelemetryExporter::new(
                    metrics,
                    Arc::clone(&db),
                    FastTelemetryConfig::new(config.tenant.as_str(), "recording-control")
                        .with_max_points_per_export(1)
                        .with_max_series(1),
                )
            })
        })
        .transpose()?;
    db.mark_ready()?;
    let mut recording = Stage::default();
    recording.measure(|| {
        for _ in 0..count {
            counter.0.add(1);
        }
        Ok(())
    })?;
    if counter.0.sum() != isize::try_from(count)? {
        return Err("recording counter mismatch".into());
    }
    let mut export = Stage::default();
    let mut appended = 0;
    if let Some(exporter) = exporter {
        let receipt = export.measure(|| Ok(exporter.export_once()?))?;
        if receipt.skipped_busy
            || receipt.dropped_points != 0
            || receipt.observed_points != 1
            || receipt.appended_points != 1
            || receipt.append_batches != 1
        {
            return Err("bridge did not durably export exactly one point".into());
        }
        appended = receipt.appended_points;
    }
    let mut flush = Stage::default();
    flush.measure(|| Ok(db.drain()?))?;
    println!(
        "{}",
        json!({"arm":"bridge","enabled":enabled,"settings":config,"recorded":count,
        "appended_points":appended,"recording":recording.report(),"export":export.report(),
        "flush":flush.report(),"process":clock.report()})
    );
    Ok(())
}
