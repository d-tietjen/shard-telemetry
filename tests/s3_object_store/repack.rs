//! Use the same public API and order checks for the filesystem and MinIO.
use std::path::Path;
use std::time::Instant;

use super::*;
use shard_telemetry::LogRepackPolicy;

fn exercise(root: &Path, eviction: EmbeddedEvictionPolicy, now: u64) {
    let config = |name: &str| {
        let mut config = EmbeddedTelemetryConfig::bounded(
            root.join(name),
            Duration::from_secs(3600),
            eviction.clone(),
        );
        if config.store.s3_object_store.is_none() {
            config.store.object_store_directory = Some(root.join("archive"));
        }
        config.object_tier.retirement_grace = Duration::from_secs(600);
        config.object_tier.log_seal_interval = Duration::from_secs(300);
        config
    };
    let store = |name: &str| {
        let mut config = config(name);
        // Build a fragmented group of independently submitted frames. Leave
        // grouping for the reader with a larger append allowance.
        if name != "writer" {
            config = config.with_memory_profile(EmbeddedMemoryProfile::Reader, 256 << 20);
        }
        let plan = config.memory_plan().expect("memory plan");
        DurableTelemetryStore::open_with_storage_limits(
            config.store,
            config.object_tier,
            config.local_limits,
            plan.filter(|plan| plan.publication > 0).map(|plan| {
                shard_telemetry::S3ObjectStorePublicationLimits {
                    max_upload_bytes: plan.publication as usize,
                    max_concurrent_uploads: 1,
                }
            }),
        )
        .expect("store")
    };
    let writer = store("writer");
    let append = |i: u64| {
        let ack = writer
            .append_log_events(
                "demo",
                vec![OtlpLogEvent {
                    timestamp_unix_nanos: now + i / 2,
                    message: format!(
                        "checkout request completed for customer {i} with result success"
                    )
                    .into(),
                    ..Default::default()
                }],
                true,
            )
            .expect("edge append");
        assert_eq!(ack.partitions[0].first_offset, i);
    };
    for i in 0..96 {
        append(i);
    }
    let timeout = Duration::from_secs(60);
    writer.flush(timeout).expect("publish seed");
    let query = NativeQuery {
        tenant: "demo".into(),
        labels: Default::default(),
        terms: vec![],
        start_timestamp_unix_nanos: None,
        end_timestamp_unix_nanos: None,
        limit: 2048,
        direction: NativeQueryDirection::OldestFirst,
    };
    let ordinary = store("ordinary");
    let original = ordinary.query_native(&query).expect("seed rows");
    assert!(ordinary.is_read_only());
    assert_eq!(original.len(), 96);
    let reader = Arc::new(
        EmbeddedTelemetryRuntime::open(
            config("maintainer").with_memory_profile(EmbeddedMemoryProfile::Reader, 256 << 20),
        )
        .expect("maintenance reader"),
    );
    reader.mark_ready().expect("ready");
    assert!(reader.is_read_only());
    for floor in [128 * 1024, 0] {
        let policy = LogRepackPolicy {
            minimum_scans: 12,
            request_cost_bytes: 1024,
            minimum_billable_object_bytes: floor,
            retention_horizon: Duration::from_secs(3600),
        };
        let worker = reader
            .spawn_log_repacking(Duration::from_millis(25), policy)
            .expect("opt in");
        let started = Instant::now();
        for _ in 0..policy.minimum_scans {
            assert_eq!(
                reader.query_native(&query).expect("observed query"),
                original
            );
        }
        if floor == 0 {
            // A successful local append may overlap a physical rewrite. The
            // same owner must be able to select that prefix after repacking.
            append(96);
        }
        loop {
            let stats = worker.log_repack_stats().expect("stats");
            assert_eq!((stats.failures, stats.stale), (0, 0), "{stats:?}");
            if stats.skipped + stats.published != 0 {
                eprintln!(
                    "repack floor={floor} elapsed={:?} {stats:?}",
                    started.elapsed()
                );
                if floor == 0 {
                    assert_eq!(stats.published, 1);
                    assert!(stats.group_bytes_saved > 0);
                } else {
                    assert_eq!((stats.skipped, stats.published), (1, 0));
                }
                break;
            }
            assert!(
                started.elapsed() < timeout,
                "maintenance timed out: {stats:?}"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        worker.shutdown().expect("settle");
    }
    reader.drain().expect("drain reader");
    drop(reader);
    let cold = store("repacked");
    assert_eq!(cold.query_native(&query).expect("cold repack"), original);
    writer.flush(timeout).expect("publish next edge append");
    let latest = store("latest");
    let rows = latest.query_native(&query).expect("latest");
    assert_eq!(rows.len(), 97);
    assert_eq!(&rows[..96], original.as_slice());
    assert!(rows[96].line.contains("customer 96"));
    assert_eq!(
        ordinary.query_native(&query).expect("old snapshot"),
        original
    );
    for reader in [&ordinary, &cold, &latest] {
        let ops = reader
            .operational_metrics()
            .object_store
            .expect("object traffic");
        eprintln!("ordinary reader {ops:?}");
        assert_eq!(
            (ops.put_requests, ops.compare_and_swaps, ops.delete_requests),
            (0, 0, 0)
        );
    }
    if let Ok(status) = std::fs::read_to_string("/proc/self/status") {
        for line in status
            .lines()
            .filter(|line| line.starts_with("VmHWM:") || line.starts_with("VmRSS:"))
        {
            eprintln!("repack process {line}");
        }
    }
}

fn timestamp() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_nanos() as u64
}

#[test]
fn local_repack_preserves_the_edge_prefix_and_cold_order() {
    struct Local(std::path::PathBuf);
    impl Drop for Local {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    let now = timestamp();
    let root =
        Local(std::env::temp_dir().join(format!("local-repack-{}-{now}", std::process::id())));
    exercise(&root.0, EmbeddedEvictionPolicy::Delete, now);
}

#[test]
#[ignore = "requires a disposable S3/MinIO prefix with listing for cleanup"]
fn s3_repack_preserves_the_edge_prefix_and_cold_order() {
    let now = timestamp();
    let fixture = Fixture {
        directory: std::env::temp_dir().join(format!("s3-repack-{}-{now}", std::process::id())),
        s3: super::super::contract_config(),
    };
    exercise(
        &fixture.directory,
        EmbeddedEvictionPolicy::OffloadToS3(fixture.s3.clone()),
        now,
    );
}
