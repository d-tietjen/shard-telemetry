//! The same public contract runs locally on every test invocation and against
//! a disposable S3-compatible bucket in the object-store CI job.

use super::*;
use shard_telemetry::{
    ObjectStoreStats, ProjectionBatch, ProjectionColumn, ProjectionFilter, ProjectionOp,
    ProjectionOrder, ProjectionQuery, ProjectionSchema, ProjectionType, ProjectionValue as V,
    ProjectionVersion,
};
use std::path::PathBuf;
use std::time::Instant;

const SQL: &str = "SELECT host AS service, detail FROM Errors WHERE active = true AND hits >= 9007199254740993 ORDER BY hits DESC LIMIT 3";
const HIGH: u64 = 9_007_199_254_740_993;

struct Local(PathBuf);

impl Drop for Local {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn directory() -> PathBuf {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("time")
        .as_nanos();
    std::env::temp_dir().join(format!("projection-{}-{now}", std::process::id()))
}

#[test]
fn projection_local_reader() {
    let fixture = Local(directory());
    contract(|name, profile| {
        let mut config =
            EmbeddedTelemetryConfig::bounded_local(fixture.0.join(name), Duration::from_secs(3600))
                .with_memory_profile(profile, 256 << 20);
        config.store.object_store_directory = Some(fixture.0.join("objects"));
        config.object_tier.retirement_grace = Duration::ZERO;
        config.object_tier.target_group_payload_bytes = 1;
        let runtime = EmbeddedTelemetryRuntime::open(config).expect("open");
        runtime.mark_ready().expect("ready");
        runtime
    })
}

#[test]
#[ignore = "requires a disposable S3/MinIO prefix with listing for cleanup"]
fn projection_s3_reader() {
    let fixture = Fixture {
        directory: directory(),
        s3: super::super::contract_config(),
    };
    contract(|name, profile| fixture.open(name, profile));
}

fn text(value: &str) -> V {
    V::String(value.into())
}

fn row(host: &str, hits: u64, detail: Option<&str>, active: bool) -> Vec<V> {
    vec![
        V::UInt64(hits),
        V::Bool(active),
        text(host),
        detail.map_or(V::Null, text),
    ]
}

fn batch(rows: Vec<Vec<V>>) -> ProjectionBatch {
    ProjectionBatch {
        columns: ["hits", "active", "host", "detail"]
            .map(String::from)
            .to_vec(),
        rows,
    }
}

fn stats(runtime: &EmbeddedTelemetryRuntime) -> (ObjectStoreStats, ObjectStoreStats) {
    (
        runtime.object_store_stats().expect("tier"),
        runtime.projection_object_stats().expect("targets"),
    )
}

fn record(
    label: &str,
    before: (ObjectStoreStats, ObjectStoreStats),
    after: (ObjectStoreStats, ObjectStoreStats),
    start: Instant,
) {
    let delta = |a: ObjectStoreStats, b: ObjectStoreStats| {
        [
            b.get_requests - a.get_requests,
            b.range_requests - a.range_requests,
            b.head_requests - a.head_requests,
            b.get_bytes - a.get_bytes,
            b.range_bytes - a.range_bytes,
        ]
    };
    let target = delta(before.1, after.1);
    assert_eq!(delta(before.0, after.0), target, "zero source reads");
    assert_eq!(after.0.put_requests, before.0.put_requests);
    assert_eq!(after.0.compare_and_swaps, before.0.compare_and_swaps);
    assert_eq!(after.0.delete_requests, before.0.delete_requests);
    eprintln!(
        "{label} {:?} GET/range/HEAD/bytes/range_bytes={target:?} source_GET=0 writes=0",
        start.elapsed()
    );
}

fn contract(open: impl Fn(&str, EmbeddedMemoryProfile) -> EmbeddedTelemetryRuntime) {
    let schema = ProjectionSchema {
        name: "Errors".into(),
        columns: [
            ("host", ProjectionType::String, false),
            ("hits", ProjectionType::UInt64, false),
            ("detail", ProjectionType::String, true),
            ("active", ProjectionType::Bool, false),
        ]
        .map(|(name, kind, nullable)| ProjectionColumn {
            name: name.into(),
            kind,
            nullable,
        })
        .to_vec(),
    };
    let first = batch(vec![
        row("alpha", HIGH, None, true),
        row("too low", HIGH - 1, None, true),
        row("filtered", u64::MAX, Some("hidden"), false),
    ]);
    let second = batch(vec![
        row("later", HIGH, Some("O'Brien"), true),
        row("peak", u64::MAX, None, true),
        row("small", 22, Some("✓"), true),
    ]);
    let writer = open("writer", EmbeddedMemoryProfile::Writer);
    writer.create_projection("demo", &schema).expect("create");
    writer
        .create_projection("demo", &schema)
        .expect("idempotent");
    assert!(writer.open_projection("other", "Errors").is_err());
    let old = writer.open_projection("demo", "Errors").expect("empty");
    assert_eq!(old.version(), ProjectionVersion::default());
    assert_eq!(old.schema(), &schema);
    let before = stats(&writer).1;
    let start = Instant::now();
    writer
        .append_projection("demo", "Errors", 0, &first)
        .expect("first");
    let pinned = writer.open_projection("demo", "Errors").expect("pin");
    let version = writer
        .append_projection("demo", "Errors", 1, &second)
        .expect("second");
    let after = stats(&writer).1;
    eprintln!(
        "publish two batches incl pin {:?} puts={} bytes={} CAS={}",
        start.elapsed(),
        after.put_requests - before.put_requests,
        after.put_bytes - before.put_bytes,
        after.compare_and_swaps - before.compare_and_swaps
    );
    assert_eq!(
        version,
        ProjectionVersion {
            generation: 2,
            rows: 6
        }
    );
    assert!(
        writer
            .append_projection("demo", "Errors", 1, &second)
            .is_err()
    );
    assert!(old.select_sql(SQL).expect("still empty").rows.is_empty());
    assert_eq!(
        pinned.select_sql(SQL).expect("old").rows,
        vec![vec![text("alpha"), V::Null]]
    );
    drop((pinned, old));
    writer
        .create_projection("other", &schema)
        .expect("second tenant");
    writer
        .append_projection(
            "other",
            "Errors",
            0,
            &batch(vec![row("private", HIGH, None, true)]),
        )
        .expect("isolated");
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("time")
        .as_nanos() as u64;
    writer
        .append_log_events(
            "demo",
            vec![OtlpLogEvent {
                timestamp_unix_nanos: now,
                message: "source-only data".into(),
                ..Default::default()
            }],
            true,
        )
        .expect("real source");
    writer.drain().expect("seal source");
    drop(writer);

    let reader = open("empty-reader", EmbeddedMemoryProfile::Reader);
    assert!(reader.is_read_only());
    let before = stats(&reader);
    let start = Instant::now();
    let snapshot = reader.open_projection("demo", "Errors").expect("discover");
    assert_eq!(snapshot.schema(), &schema);
    assert_eq!(snapshot.version(), version);
    let discovered = stats(&reader);
    record("discovery", before, discovered, start);
    let start = Instant::now();
    let result = snapshot.select_sql(SQL).expect("cold SQL");
    let cold = stats(&reader);
    record("cold SELECT", discovered, cold, start);
    let mut buffers = 2 + result.columns.len() + result.rows.len();
    let mut allocated = result.rows.capacity() * size_of::<Vec<V>>()
        + result.columns.capacity() * size_of::<ProjectionColumn>()
        + result
            .columns
            .iter()
            .map(|column| column.name.capacity())
            .sum::<usize>();
    let mut useful = 0;
    for row in &result.rows {
        allocated += row.capacity() * size_of::<V>();
        for value in row {
            if let V::String(text) = value {
                buffers += usize::from(text.capacity() != 0);
                allocated += text.capacity();
                useful += text.len();
            }
        }
    }
    eprintln!(
        "returned_utf8_bytes={useful} owned_result_buffers={buffers} result_capacity_bytes={allocated}"
    );
    #[cfg(target_os = "linux")]
    if let Ok(status) = std::fs::read_to_string("/proc/self/status")
        && let Some(peak) = status.lines().find(|line| line.starts_with("VmHWM:"))
    {
        eprintln!("contract process high-water {peak}");
    }
    assert!(cold.1.range_requests > discovered.1.range_requests);
    assert_eq!(
        result
            .columns
            .iter()
            .map(|c| c.name.as_str())
            .collect::<Vec<_>>(),
        ["service", "detail"]
    );
    assert_eq!(
        result.rows,
        vec![
            vec![text("peak"), V::Null],
            vec![text("alpha"), V::Null],
            vec![text("later"), text("O'Brien")],
        ]
    );
    let start = Instant::now();
    assert_eq!(snapshot.select_sql(SQL).expect("warm"), result);
    let warm = stats(&reader);
    record("warm SELECT", cold, warm, start);
    assert_eq!(warm.1.range_requests, cold.1.range_requests);
    let typed = ProjectionQuery {
        columns: vec!["host".into(), "detail".into()],
        filters: vec![
            ProjectionFilter {
                column: "active".into(),
                op: ProjectionOp::Eq,
                value: V::Bool(true),
            },
            ProjectionFilter {
                column: "hits".into(),
                op: ProjectionOp::Ge,
                value: V::UInt64(HIGH),
            },
        ],
        order_by: vec![ProjectionOrder {
            column: "hits".into(),
            descending: true,
            nulls_first: false,
        }],
        limit: 3,
    };
    assert_eq!(snapshot.select(&typed).expect("typed").rows, result.rows);
    assert_eq!(
        reader.query_projection_sql("demo", SQL).expect("fresh SQL"),
        result
    );
    assert_eq!(
        reader
            .query_projection_sql("other", SQL)
            .expect("isolated")
            .rows,
        vec![vec![text("private"), V::Null]]
    );
    assert!(reader.open_projection("demo", "errors").is_err());
    assert!(snapshot.select_sql("SELECT * FROM Other LIMIT 1").is_err());
    assert_eq!(
        snapshot
            .select_sql("DESCRIBE TABLE Errors")
            .expect("schema")
            .rows[2],
        vec![text("detail"), text("Nullable(String)")]
    );
    assert_eq!(
        snapshot
            .select_sql("SELECT host FROM Errors WHERE detail IS NULL ORDER BY hits ASC LIMIT 3")
            .expect("null")
            .rows,
        vec![
            vec![text("too low")],
            vec![text("alpha")],
            vec![text("peak")]
        ]
    );
    assert_eq!(
        snapshot
            .select_sql("SELECT host FROM Errors WHERE detail = 'O''Brien' LIMIT 1")
            .expect("text")
            .rows,
        vec![vec![text("later")]]
    );
    assert!(
        snapshot
            .select_sql("SELECT * FROM Errors WHERE detail != NULL LIMIT 9")
            .expect("unknown")
            .rows
            .is_empty()
    );
    assert_eq!(
        snapshot
            .select_sql("SELECT host FROM Errors LIMIT 2")
            .expect("append order")
            .rows,
        vec![vec![text("alpha")], vec![text("too low")]]
    );
    assert!(
        reader
            .append_projection("demo", "Errors", 2, &first)
            .is_err()
    );
    // The pinned stock ClickHouse check runs these same SELECTs and compares
    // each value to this shared control. Explicit tie keys keep it deterministic.
    let mut control = String::new();
    for query in include_str!("../data/named-projections/control.sql")
        .lines()
        .filter(|line| line.starts_with("SELECT "))
    {
        for row in snapshot.select_sql(query).expect(query).rows {
            let fields = row
                .iter()
                .map(|v| match v {
                    V::Null => None,
                    V::String(value) => Some(value.as_str()),
                    _ => panic!("expected only nullable text in control output"),
                })
                .collect::<Vec<_>>();
            control.push_str(&serde_json::to_string(&fields).expect("JSON row"));
            control.push('\n');
        }
    }
    assert_eq!(
        control,
        include_str!("../data/named-projections/expected.jsonl")
    );
    record("all reads", before, stats(&reader), start);
}
