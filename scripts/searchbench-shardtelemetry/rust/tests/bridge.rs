//! Exercise the actual recording controls and query each store only after its writer exits.
use std::process::Command;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::Value;
use shard_telemetry::{
    EmbeddedMemoryProfile, EmbeddedTelemetryConfig, EmbeddedTelemetryRuntime, MetricIdentity,
    MetricKind, MetricQuery, MetricValue, NumberValue, ResourceContext, ScopeContext,
    TelemetryAttribute, TelemetryValue,
};

const COUNT: u32 = 17;
const RAM: u64 = 256 << 20;
const TENANT: &str = "bridge-test";

struct Directory(std::path::PathBuf);

impl Drop for Directory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn check_stage(stage: &Value, ran: bool) -> u64 {
    let samples = u64::from(ran);
    assert_eq!(stage["samples"], samples);
    let buckets = stage["counts_by_ceil_log2_ns"]
        .as_array()
        .expect("histogram");
    assert_eq!(
        buckets
            .iter()
            .map(|n| n.as_u64().expect("count"))
            .sum::<u64>(),
        samples
    );
    let elapsed = stage["elapsed_ns"].as_u64().expect("duration");
    assert_eq!(stage["maximum_ns"], elapsed);
    if ran {
        assert!(elapsed > 0);
        assert_eq!(stage["p50_upper_ns"], elapsed);
        assert_eq!(stage["p99_upper_ns"], elapsed);
    } else {
        assert_eq!(elapsed, 0);
        assert_eq!(stage.get("p50_upper_ns"), Some(&Value::Null));
        assert_eq!(stage.get("p99_upper_ns"), Some(&Value::Null));
    }
    elapsed
}

fn recorded_counter() -> MetricIdentity {
    MetricIdentity {
        tenant: TENANT.into(),
        name: "recorded_total".into(),
        unit: "1".into(),
        kind: MetricKind::Sum {
            temporality: 2,
            monotonic: true,
        },
        resource: ResourceContext {
            attributes: vec![TelemetryAttribute::new(
                "service.name",
                TelemetryValue::String("recording-control".into()),
            )]
            .into(),
            ..ResourceContext::default()
        }
        .into(),
        scope: ScopeContext {
            name: "loader-control".into(),
            version: "fast-telemetry".into(),
            ..ScopeContext::default()
        }
        .into(),
        point_attributes: Default::default(),
    }
}

#[test]
fn only_the_enabled_bridge_persists_the_recorded_counter() -> Result<(), Box<dyn std::error::Error>>
{
    let nonce = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let root = std::env::temp_dir().join(format!("bridge-{}-{nonce}", std::process::id()));
    std::fs::create_dir(&root)?;
    let temp = Directory(root);
    for enabled in [false, true] {
        let run = if enabled { "enabled" } else { "disabled" };
        let directory = temp.0.join(run);
        std::fs::create_dir(&directory)?;
        let mut command = Command::new(env!("CARGO_BIN_EXE_shard-telemetry-loader"));
        command
            .env_clear()
            .env("TMPDIR", &directory)
            .env("ST_ENGINE_DATA_DIR", &directory)
            .env("ST_TENANT", TENANT)
            .env("ST_SHARDS", "1")
            .env("ST_TENANT_PARTITIONS", "1")
            .env("ST_MAX_RAM_BYTES", RAM.to_string())
            .env("ST_CPU_SET", "fixture")
            .env("ST_REVISION", "0".repeat(40))
            .env("ST_RUN_ID", run)
            .args(["--cores", "1", "--profile", "writer", "bridge", "--count"])
            .arg(COUNT.to_string());
        if enabled {
            command.arg("--enabled");
        }
        let output = command.output()?;
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let report: Value = serde_json::from_slice(&output.stdout)?;
        assert_eq!(report["arm"], "bridge");
        assert_eq!(report["settings"]["s3"], false);
        assert_eq!(report["settings"]["run"], run);
        assert_eq!(report["enabled"], enabled);
        assert_eq!(report["recorded"], COUNT);
        assert_eq!(report["appended_points"], u64::from(enabled));
        let stages = check_stage(&report["recording"], true)
            + check_stage(&report["export"], enabled)
            + check_stage(&report["flush"], true);
        assert!(
            report["process"]["elapsed_ns"]
                .as_u64()
                .expect("process duration")
                >= stages
        );

        // Reopen the writer's actual directory without a metric-name filter.
        // A second point, including one from another series, must be visible.
        let data = directory.join("data");
        assert!(data.is_dir());
        let mut config = EmbeddedTelemetryConfig::bounded_local(data, Duration::from_secs(86400));
        config.store.retention = None;
        let reader = EmbeddedTelemetryRuntime::open(
            config.with_memory_profile(EmbeddedMemoryProfile::Reader, RAM),
        )?;
        reader.mark_ready()?;
        let points = reader.query_metrics(&MetricQuery {
            tenant: TENANT.into(),
            limit: 2,
            ..MetricQuery::default()
        })?;
        // Reconcile the recovered series across the entire store as well as
        // this tenant. The rollup counts accepted snapshots across appends.
        let rollups = reader.query_lifetime_metric_rollups(TENANT, None)?;
        let series = reader.storage_health()?.lifetime_rollup_series;
        reader.drain()?;
        assert_eq!(series, usize::from(enabled));
        assert_eq!(rollups.len(), series);
        assert_eq!(points.len(), series);
        if enabled {
            let point = &points[0];
            assert_eq!(point.identity.as_ref(), &recorded_counter());
            assert_eq!(rollups[0].observed_points, 1);
            assert_eq!(rollups[0].identity, point.identity);
            assert_eq!(rollups[0].outcome, point.value);
            assert_eq!(
                point.value,
                MetricValue::Sum(NumberValue::Integer(COUNT.into()))
            );
        }
        eprintln!(
            "{run} recorded {} export samples {} recovered series {series} points {} value {:?}",
            report["recorded"],
            report["export"]["samples"],
            points.len(),
            points.first().map(|point| &point.value)
        );
    }
    Ok(())
}
