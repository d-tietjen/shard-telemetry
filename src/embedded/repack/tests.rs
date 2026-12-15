//! Separate directories, services, caches and counters share only the object
//! store. Counters cover the exact engine boundary used by the S3 adapter.
use super::*;
use crate::{LokiEntry, NativeQuery, NativeQueryDirection, ObjectStoreStats};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

struct Archive {
    root: PathBuf,
    stamp: u64,
}

impl Archive {
    fn new() -> Self {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_nanos() as u64;
        Self {
            root: std::env::temp_dir().join(format!("log-repack-{}-{stamp}", std::process::id())),
            stamp,
        }
    }

    fn open(&self, name: &str) -> Arc<EmbeddedTelemetryRuntime> {
        let mut config =
            EmbeddedTelemetryConfig::bounded_local(self.root.join(name), Duration::from_secs(3600));
        config.store.object_store_directory = Some(self.root.join("archive"));
        config.object_tier.retirement_grace = Duration::from_secs(60);
        if name != "writer" {
            config = config.with_memory_profile(EmbeddedMemoryProfile::Reader, 256 << 20);
        }
        let runtime = Arc::new(EmbeddedTelemetryRuntime::open(config).expect("open"));
        runtime.mark_ready().expect("ready");
        runtime
    }

    fn append(&self, writer: &EmbeddedTelemetryRuntime, first: u64, count: u64) {
        let rows = (first..first + count)
            .map(|i| OtlpLogEvent {
                timestamp_unix_nanos: self.stamp + i / 2,
                message: format!("checkout request completed for customer {i} with result success")
                    .into(),
                ..Default::default()
            })
            .collect();
        let ack = writer
            .append_log_events("demo", rows, true)
            .expect("edge write");
        assert_eq!(ack.partitions[0].first_offset, first);
    }

    fn publish(&self, writer: &EmbeddedTelemetryRuntime) {
        writer
            .store
            .log_repack_service()
            .flush_object_tier()
            .expect("publish");
    }
}

impl Drop for Archive {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

fn policy() -> LogRepackPolicy {
    LogRepackPolicy {
        minimum_scans: 12,
        request_cost_bytes: 1024,
        minimum_billable_object_bytes: 0,
        retention_horizon: Duration::from_secs(3600),
    }
}

fn query(reader: &EmbeddedTelemetryRuntime) -> Vec<LokiEntry> {
    reader
        .query_native(&NativeQuery {
            tenant: "demo".into(),
            labels: Default::default(),
            terms: Vec::new(),
            start_timestamp_unix_nanos: None,
            end_timestamp_unix_nanos: None,
            limit: 2048,
            direction: NativeQueryDirection::OldestFirst,
        })
        .expect("native log query")
}

fn counters(reader: &EmbeddedTelemetryRuntime) -> ObjectStoreStats {
    reader
        .store
        .log_repack_service()
        .object_store_stats()
        .expect("object storage")
}

fn measured<T>(
    name: &str,
    reader: &EmbeddedTelemetryRuntime,
    run: impl FnOnce() -> T,
) -> (T, ObjectStoreStats) {
    let a = counters(reader);
    let start = Instant::now();
    let result = run();
    let us = start.elapsed().as_micros();
    let b = counters(reader);
    let delta = ObjectStoreStats {
        put_requests: b.put_requests - a.put_requests,
        put_bytes: b.put_bytes - a.put_bytes,
        get_requests: b.get_requests - a.get_requests,
        get_bytes: b.get_bytes - a.get_bytes,
        range_requests: b.range_requests - a.range_requests,
        range_bytes: b.range_bytes - a.range_bytes,
        head_requests: b.head_requests - a.head_requests,
        compare_and_swaps: b.compare_and_swaps - a.compare_and_swaps,
        delete_requests: b.delete_requests - a.delete_requests,
        failures: b.failures - a.failures,
    };
    eprintln!("repack stage={name} elapsed_us={us} {delta:?}");
    (result, delta)
}

fn no_mutations(stats: ObjectStoreStats) {
    assert_eq!(
        (
            stats.put_requests,
            stats.compare_and_swaps,
            stats.delete_requests
        ),
        (0, 0, 0)
    );
}

fn during_publication<T>(
    reader: &EmbeddedTelemetryRuntime,
    queue: &Queue,
    action: impl FnOnce() -> T,
) -> T {
    let (ready, encoded) = mpsc::sync_channel(1);
    let (resume, released) = mpsc::sync_channel(1);
    *queue.pause.lock().expect("test interleaving") = Some((ready, released));
    std::thread::scope(|scope| {
        scope.spawn(|| reader.repack_one(queue));
        encoded
            .recv_timeout(Duration::from_secs(15))
            .expect("reached publication");
        let result = action();
        resume.send(()).expect("continue");
        result
    })
}

#[test]
fn repack_reuses_query_observations_and_preserves_the_next_edge_append() {
    let archive = Archive::new();
    let writer = archive.open("writer");
    for i in 0..96 {
        archive.append(&writer, i, 1);
    }
    archive.publish(&writer);
    let ordinary = archive.open("ordinary");
    let reader = archive.open("maintenance");
    assert!(reader.is_read_only() && ordinary.is_read_only());
    let interval = Duration::from_secs(3600);
    assert!(writer.spawn_log_repacking(interval, policy()).is_err());
    let worker = reader
        .spawn_log_repacking(interval, policy())
        .expect("opt in");
    assert!(reader.spawn_log_repacking(interval, policy()).is_err());
    assert!(reader.compact_retention().is_err());
    let queue = worker.repack.as_deref().expect("observations");
    let (expected, ordinary_calls) = measured("ordinary", &ordinary, || query(&ordinary));
    let (observed, observed_calls) = measured("observing", &reader, || query(&reader));
    assert_eq!(expected.len(), 96);
    assert_eq!(expected, observed);
    assert_eq!(ordinary_calls, observed_calls);
    no_mutations(observed_calls);
    for _ in 1..policy().minimum_scans {
        assert_eq!(query(&reader), expected);
    }
    assert_eq!(queue.stats().queued, 1);
    no_mutations(counters(&reader));
    // A new foreground scan after encoding consumes this trial's historical
    // observations. An idle tick cannot spend those four GETs a second time.
    let foreground = during_publication(&reader, queue, || {
        crate::tier::repack::Scan::new(Arc::clone(worker.repack.as_ref().expect("queue")))
    });
    drop(foreground);
    assert_eq!((queue.stats().deferred, queue.stats().queued), (1, 0));
    let before = counters(&reader);
    reader.repack_one(queue);
    assert_eq!(counters(&reader), before);
    for _ in 0..policy().minimum_scans {
        assert_eq!(query(&reader), expected);
    }
    let (writer_idle, operations) = measured("publish", &reader, || {
        during_publication(&reader, queue, || {
            archive.append(&writer, 96, 1);
            counters(&writer)
        })
    });
    let stats = worker.log_repack_stats().expect("stats");
    eprintln!("repack {stats:?}");
    assert_eq!(stats.published, 1);
    assert!(stats.group_bytes_saved > 0);
    assert_eq!(
        (
            operations.put_requests,
            operations.compare_and_swaps,
            operations.delete_requests
        ),
        (5, 2, 0)
    );
    assert_eq!(counters(&writer), writer_idle);
    assert_eq!(expected, query(&reader));
    assert_eq!(expected, query(&ordinary));
    no_mutations(counters(&ordinary));
    let cold = archive.open("after");
    let (readback, cold_calls) = measured("cold", &cold, || query(&cold));
    assert_eq!(expected, readback);
    assert!(
        cold_calls.get_bytes + cold_calls.range_bytes
            < ordinary_calls.get_bytes + ordinary_calls.range_bytes
    );
    no_mutations(counters(&cold));
    archive.publish(&writer);
    let latest = archive.open("latest");
    let rows = query(&latest);
    assert_eq!(rows.len(), 97);
    assert_eq!(&rows[..96], expected.as_slice());
    assert!(rows[96].line.contains("customer 96"));
    assert_eq!(query(&ordinary), expected);
    no_mutations(counters(&ordinary));
    worker.shutdown().expect("join worker");
    assert!(!reader.data_directory.join("repack.payload").exists());
    assert!(!reader.data_directory.join("repack.sltqix").exists());
}

#[test]
fn repack_defers_expensive_requests_and_skips_a_stale_catalog_after_edge_publication() {
    let archive = Archive::new();
    let writer = archive.open("writer");
    for i in 0..80 {
        archive.append(&writer, i, 1);
    }
    archive.publish(&writer);
    let ordinary = archive.open("ordinary");
    let reader = archive.open("maintenance");
    let expected = query(&ordinary);
    let expensive = LogRepackPolicy {
        minimum_scans: 2,
        request_cost_bytes: u64::MAX,
        ..policy()
    };
    let worker = reader
        .spawn_log_repacking(Duration::from_millis(10), expensive)
        .expect("worker");
    let (_, calls) = measured("unprofitable", &reader, || {
        for _ in 0..2 {
            assert_eq!(query(&reader), expected);
        }
        let start = Instant::now();
        while worker.log_repack_stats().expect("active").skipped == 0 {
            assert!(
                start.elapsed() < Duration::from_secs(10),
                "worker did not skip"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
    });
    no_mutations(calls);
    worker.shutdown().expect("stop");
    // Two observations can justify measuring a trial, but the small scan
    // saving cannot pay for the full page, catalog and grace-period cost.
    let marginal = LogRepackPolicy {
        minimum_scans: 2,
        request_cost_bytes: 256,
        ..policy()
    };
    let worker = reader
        .spawn_log_repacking(Duration::from_secs(3600), marginal)
        .expect("trial worker");
    let queue = worker.repack.as_deref().expect("queue");
    for _ in 0..2 {
        assert_eq!(query(&reader), expected);
    }
    let (_, trial_calls) = measured("marginal", &reader, || reader.repack_one(queue));
    assert_eq!((trial_calls.get_requests, queue.stats().skipped), (4, 1));
    no_mutations(trial_calls);
    worker.shutdown().expect("stop trial worker");
    let billed = LogRepackPolicy {
        minimum_billable_object_bytes: 128 * 1024,
        ..policy()
    };
    let worker = reader
        .spawn_log_repacking(Duration::from_secs(3600), billed)
        .expect("floor");
    let queue = worker.repack.as_deref().expect("queue");
    for _ in 0..billed.minimum_scans {
        assert_eq!(query(&reader), expected);
    }
    let (_, trial_calls) = measured("128KiB minimum", &reader, || reader.repack_one(queue));
    assert_eq!((trial_calls.get_requests, queue.stats().skipped), (4, 1));
    no_mutations(trial_calls);
    worker.shutdown().expect("stop floor trial");
    let worker = reader
        .spawn_log_repacking(Duration::from_secs(3600), policy())
        .expect("cancellable");
    let queue = worker.repack.as_deref().expect("queue");
    for _ in 0..policy().minimum_scans {
        assert_eq!(query(&reader), expected);
    }
    let (_, cancelled) = measured("stopped", &reader, || {
        during_publication(&reader, queue, || queue.stop())
    });
    assert_eq!((queue.stats().deferred, queue.stats().queued), (1, 0));
    no_mutations(cancelled);
    worker.shutdown().expect("join cancelled trial");
    let worker = reader
        .spawn_log_repacking(Duration::from_secs(3600), policy())
        .expect("restart");
    let queue = worker.repack.as_deref().expect("queue");
    assert_eq!(queue.stats().queued, 0);
    for _ in 0..policy().minimum_scans {
        assert_eq!(query(&reader), expected);
    }
    let (_, calls) = measured("stale", &reader, || {
        during_publication(&reader, queue, || {
            archive.append(&writer, 80, 1);
            archive.publish(&writer);
            assert_eq!(expected, query(&reader));
        });
    });
    assert_eq!(queue.stats().stale, 1);
    no_mutations(calls);
    no_mutations(counters(&reader));
    no_mutations(counters(&ordinary));
    let latest = archive.open("latest");
    let rows = query(&latest);
    assert_eq!(rows.len(), 81);
    assert_eq!(expected, rows[..80]);
    assert!(rows[80].line.contains("customer 80"));
    assert_eq!(query(&ordinary), expected);
}
