use super::*;
use crate::{NativeQuery, NativeQueryDirection};
use std::sync::Barrier;
use std::thread;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

// Use the same durable append and restart checks for each shutdown sequence.
fn check_shutdown(
    exercise: impl FnOnce(&mut EmbeddedTelemetryRuntime, Vec<OtlpLogEvent>) -> NativeTelemetryAppendAck,
) {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).expect("clock");
    let stamp = now.as_nanos() as u64;
    let dir = std::env::temp_dir().join(format!("drain-{}-{stamp}", std::process::id()));
    let config = EmbeddedTelemetryConfig::bounded_local(&dir, Duration::from_secs(600));
    let open = || {
        let runtime = EmbeddedTelemetryRuntime::open(config.clone()).expect("open store");
        runtime.mark_ready().expect("ready");
        runtime
    };
    let event = |i: u64, message: &'static str| OtlpLogEvent {
        timestamp_unix_nanos: stamp + i,
        message: message.into(),
        ..Default::default()
    };
    let mut runtime = open();
    let ack = exercise(&mut runtime, vec![event(0, "first"), event(1, "second")]);
    assert_eq!(ack.partitions.len(), 1);
    let partition = ack.partitions[0];
    assert_eq!((partition.first_offset, partition.last_offset), (0, 1));
    assert_eq!(runtime.state(), EmbeddedTelemetryState::Stopped);
    assert_eq!(runtime.successful_drain_flushes.load(Ordering::Relaxed), 1);
    assert!(runtime.mark_ready().is_err());
    assert!(
        runtime
            .append_log_events("demo", vec![event(2, "late")], true)
            .is_err()
    );
    drop(runtime);

    let reopened = open();
    let rows = reopened
        .query_native(&NativeQuery {
            tenant: "demo".into(),
            labels: Default::default(),
            terms: Vec::new(),
            start_timestamp_unix_nanos: None,
            end_timestamp_unix_nanos: None,
            limit: 4,
            direction: NativeQueryDirection::OldestFirst,
        })
        .expect("read recovered logs");
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].line, "first");
    assert_eq!(rows[1].line, "second");
    let resumed = reopened
        .append_log_events("demo", vec![event(2, "next")], true)
        .expect("resume after the acknowledged batch");
    assert_eq!(
        resumed.partitions[0].topic_partition,
        partition.topic_partition
    );
    assert_eq!(
        resumed.partitions[0].first_offset,
        partition.last_offset + 1
    );
    reopened.drain().expect("close reopened store");
    drop(reopened);
    std::fs::remove_dir_all(dir).expect("cleanup");
}

#[test]
fn repeated_drain_stays_stopped() {
    check_shutdown(|runtime, events| {
        let ack = runtime
            .append_log_events("demo", events, true)
            .expect("append");
        for _ in 0..4 {
            runtime.drain().expect("drain");
            assert_eq!(runtime.state(), EmbeddedTelemetryState::Stopped);
        }
        ack
    });
}

#[test]
fn concurrent_drains_wait_for_an_admitted_writer() {
    check_shutdown(|runtime, events| {
        let runtime = &*runtime;
        let start = Barrier::new(3);
        let drain = || {
            start.wait();
            runtime.drain().expect("drain");
            runtime.state()
        };
        thread::scope(|scope| {
            // Pause a real log append between admission and submission to the store.
            let lease = runtime.begin_ingest().expect("writer admitted");
            let first = scope.spawn(drain);
            let second = scope.spawn(drain);
            start.wait();
            let deadline = Instant::now() + Duration::from_secs(10);
            while runtime.state() == EmbeddedTelemetryState::Ready {
                assert!(Instant::now() < deadline, "drain did not start");
                thread::yield_now();
            }
            assert_eq!(runtime.state(), EmbeddedTelemetryState::Draining);
            assert_eq!(runtime.successful_drain_flushes.load(Ordering::Relaxed), 0);
            let ack = runtime
                .store
                .append_log_events("demo", events, true)
                .expect("append");
            drop(lease);
            for caller in [first, second] {
                assert_eq!(
                    caller.join().expect("join"),
                    EmbeddedTelemetryState::Stopped
                );
            }
            ack
        })
    });
}

#[test]
fn failed_drain_can_retry_without_reopening_ingestion() {
    check_shutdown(|runtime, events| {
        let ack = runtime
            .append_log_events("demo", events.clone(), true)
            .expect("append");
        // Exercise the real flush error path without racing a wall-clock timeout.
        let timeout = runtime.shutdown_flush_timeout;
        runtime.shutdown_flush_timeout = Duration::MAX;
        let err = runtime.drain().expect_err("flush deadline overflows");
        assert!(err.to_string().contains("flush deadline overflow"), "{err}");
        assert_eq!(runtime.state(), EmbeddedTelemetryState::Draining);
        assert_eq!(runtime.successful_drain_flushes.load(Ordering::Relaxed), 0);
        assert!(runtime.append_log_events("demo", events, true).is_err());
        runtime.shutdown_flush_timeout = timeout;
        runtime.drain().expect("retry the failed flush");
        ack
    });
}
