//! Keep the counting allocator and process samples isolated from other writer tests.
#![cfg(target_os = "linux")]

use shard_stream_core::{LogicalPartitionId, TopicPartition};
use shard_telemetry::{
    EmbeddedWriterOptions, ObjectDisposition, ObjectLossStats, ObjectPartitionResult,
    ObjectReceipt, ObjectWriter, ObjectWriterBatch, ObjectWriterConfig, ObjectWriterStats,
    OtlpLogEvent, TelemetryRouter, TelemetrySignal, TraceId, WriterPlacement,
};
use std::num::NonZeroU16;
use std::process::Command;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Weak, mpsc::TryRecvError};
use std::time::Duration;

#[path = "../benches/support/endpoint.rs"]
#[allow(dead_code)]
mod endpoint;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
type Pending = (ObjectReceipt, Weak<str>);

// Give each submitted slot its own backing allocation. The probe holds no
// strong reference once the producer returns.
fn submit(mut fill: ObjectWriterBatch<'_>, log: &OtlpLogEvent) -> Result<Pending> {
    let row = OtlpLogEvent {
        message: Arc::from(log.message.as_ref()),
        ..log.clone()
    };
    fill.push_log(&row)?;
    Ok((fill.submit()?, Arc::downgrade(&row.message)))
}

fn saturate(
    writer: &ObjectWriter,
    server: &endpoint::Server,
    log: &OtlpLogEvent,
    request_timeout: Duration,
) -> Result<[Pending; 3]> {
    let uploading = submit(writer.best_effort_batch("demo")?, log)?;
    // Wait for this owner's actual PUT before starting the next owner.
    server.waiting.recv_timeout(request_timeout)?;
    let queued = submit(writer.best_effort_batch("demo")?, log)?;
    let mut low = writer.best_effort_batch("demo")?;
    assert!(
        low.push_log(log)
            .expect_err("reserve")
            .is_backend_unavailable()
    );
    assert!(low.submit().is_err());
    let priority = submit(writer.batch("demo")?, log)?;
    Ok([uploading, queued, priority])
}

fn check_drain(pending: [[Pending; 3]; 2], cycle: u64) {
    let selected = |offset| ObjectDisposition::Selected {
        group_sequence: offset,
        first_offset: offset,
        next_offset: offset + 1,
    };
    let expected = [
        selected(2 * cycle),
        ObjectDisposition::Refused("best-effort partition preempted at capacity"),
        selected(2 * cycle + 1),
    ];
    for (owner, slots) in pending.into_iter().enumerate() {
        let partition = TopicPartition::new(
            TelemetrySignal::Logs.topic_id(),
            LogicalPartitionId::new(owner as u32),
        );
        for ((receipt, message), outcome) in slots.into_iter().zip(expected) {
            assert_eq!(message.strong_count(), 0);
            assert_eq!(
                receipt.wait(),
                [ObjectPartitionResult {
                    partition,
                    rows: 1,
                    outcome,
                }]
            );
        }
    }
}

#[test]
#[ignore = "requires two permitted physical cores"]
fn two_owner_upload_pressure() -> Result<()> {
    const DRAINED: &str = "two-owner loopback drained";
    if std::env::var("WRITER_PRESSURE_CASE").as_deref() != Ok("loopback") {
        let child = Command::new(std::env::current_exe()?)
            .env_clear()
            .env("WRITER_PRESSURE_CASE", "loopback")
            .env("AWS_SKIP_SIGNATURE", "true")
            .args([
                "--ignored",
                "--exact",
                "two_owner_upload_pressure",
                "--nocapture",
            ])
            .output()?;
        let report = String::from_utf8_lossy(&child.stderr);
        eprint!("{report}");
        assert!(child.status.success(), "loopback child failed");
        // The test harness exits successfully even when its filter matches nothing.
        assert!(
            report.lines().any(|line| line.starts_with(DRAINED)),
            "missing loopback drain"
        );
        return Ok(());
    }

    let server = endpoint::Server::start(endpoint::Behavior::default())?;
    // The first transfer can reserve 56 MiB. The shared publication
    // allowance must still have 24 MiB available for the second PUT.
    let mut buffers =
        EmbeddedWriterOptions::new(512 << 20, WriterPlacement::Automatic { max_cores: 2 });
    buffers.slabs_per_owner = 3;
    let mut config = ObjectWriterConfig::new(server.config.clone(), buffers);
    config.seal_bytes = 1;
    config.transport.max_retries = 0;
    let request_timeout = Duration::from_millis(config.transport.request_timeout_ms);
    let plan = config.plan()?;
    assert_eq!(
        plan.owner_cpus.len(),
        2,
        "requires two permitted physical cores"
    );
    assert!(plan.charged_bytes() <= config.buffers.max_ram_bytes);
    let capacity = config.capacity.clone();
    let writer = config.open()?;
    assert_eq!(writer.plan(), &plan);
    let router = TelemetryRouter::new(NonZeroU16::new(2).expect("two"));
    let message_bytes = plan.slab_bytes / 4;
    let logs = [0, 1].map(|owner| OtlpLogEvent {
        timestamp_unix_nanos: 1,
        message: "x".repeat(message_bytes).into(),
        trace_id: (1_u128..500)
            .map(|n| TraceId::from_bytes(n.to_be_bytes()).expect("nonzero"))
            .find(|&id| router.log("demo", Some(id), &[]).partition_id.get() == owner),
        ..Default::default()
    });
    assert!(logs.iter().all(|log| log.trace_id.is_some()));
    let mut totals = ObjectWriterStats::default();
    let mut loss = ObjectLossStats::default();
    let mut peak = None;
    for cycle in 0..3 {
        server.backend.pause_uploads.store(true, Ordering::Release);
        let pending = [
            saturate(&writer, &server, &logs[0], request_timeout)?,
            saturate(&writer, &server, &logs[1], request_timeout)?,
        ];
        totals.pending = 6;
        totals.refused += 2;
        loss.admission.best_effort_reserved += 2;
        let stalled = server.backend.snapshot()?.0;
        assert_eq!(stalled.payload_puts, 4 * cycle as usize + 2);
        for rounds in [1, 32, 256, 2048] {
            // Only the producer can open the gates, after all attempts return.
            // Count Rust allocations on this thread during refusals only.
            let measured = allocation_counter::measure(|| {
                for _ in 0..rounds {
                    for log in &logs {
                        for mut fill in [
                            writer.best_effort_batch("demo").expect("background"),
                            writer.batch("demo").expect("priority"),
                        ] {
                            let error = fill.push_log(log).expect_err("full owner");
                            assert!(error.is_backend_unavailable());
                            assert!(fill.submit().is_err());
                        }
                    }
                }
            });
            assert_eq!((measured.count_current, measured.bytes_current), (0, 0));
            assert!(measured.bytes_max <= *peak.get_or_insert(measured.bytes_max));
            assert!(logs.iter().all(|log| Arc::strong_count(&log.message) == 1));
            let mut held_bytes = 0;
            for (receipt, message) in pending.iter().flatten() {
                assert_eq!(message.strong_count(), 1);
                held_bytes += message.upgrade().expect("pending message").len();
                assert_eq!(receipt.try_next(), Err(TryRecvError::Empty));
            }
            assert_eq!(held_bytes, 6 * message_bytes);
            totals.refused += 4 * rounds;
            loss.admission.best_effort_full += 2 * rounds;
            loss.admission.priority_full += 2 * rounds;
            assert_eq!(writer.stats(), totals);
            assert_eq!(writer.admission_stats(), loss.admission);
            assert_eq!(writer.loss_stats(TelemetrySignal::Logs), loss);
            assert_eq!(capacity.charged_bytes(), plan.charged_bytes());
            assert_eq!(server.backend.snapshot()?.0.requests, stalled.requests);

            // RSS includes workers, allocator and loopback object storage.
            // Compare samples within a stall, while the fixture is unchanged.
            let status = std::fs::read_to_string("/proc/self/status")?;
            let rss = status
                .lines()
                .find(|s| s.starts_with("VmRSS:"))
                .ok_or("missing RSS")?;
            eprintln!(
                "loopback cycle={cycle} rounds={rounds} pending={} refused={} \
                 reserved_bytes={} held_message_bytes={held_bytes} \
                 producer_peak_bytes={} producer_net_bytes={} process {rss}",
                totals.pending,
                totals.refused,
                capacity.charged_bytes(),
                measured.bytes_max,
                measured.bytes_current
            );
        }

        server.backend.pause_uploads.store(false, Ordering::Release);
        server.backend.release.notify_waiters();
        totals.pending = 0;
        totals.confirmed += 4;
        totals.packs += 4;
        totals.refused += 2;
        totals.best_effort_preempted += 2;
        loss.best_effort_export.preempted += 2;
        assert_eq!(writer.flush()?, totals);
        check_drain(pending, cycle);
        assert_eq!(writer.loss_stats(TelemetrySignal::Logs), loss);
    }
    for signal in [TelemetrySignal::Traces, TelemetrySignal::Metrics] {
        assert_eq!(writer.loss_stats(signal), ObjectLossStats::default());
    }
    assert_eq!(writer.shutdown().wait()?, totals);
    assert_eq!(capacity.charged_bytes(), 0);
    eprintln!("{DRAINED} {totals:?}");
    Ok(())
}
