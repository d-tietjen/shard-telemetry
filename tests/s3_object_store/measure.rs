//! Shared object request deltas and retained output measurements for projection contracts.
use super::*;
use shard_telemetry::{ObjectStoreStats, ProjectionColumn, ProjectionResult, ProjectionValue as V};
use std::path::PathBuf;
use std::time::Instant;

pub(super) struct Local(pub(super) PathBuf);

impl Drop for Local {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

pub(super) fn directory() -> PathBuf {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("time")
        .as_nanos();
    std::env::temp_dir().join(format!("projection-{}-{now}", std::process::id()))
}

pub(super) fn stats(runtime: &EmbeddedTelemetryRuntime) -> (ObjectStoreStats, ObjectStoreStats) {
    (
        runtime.object_store_stats().expect("tier"),
        runtime.projection_object_stats().expect("targets"),
    )
}

pub(super) fn record(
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

pub(super) fn output(result: &ProjectionResult) {
    let mut buffers = 2 + result.columns.len() + result.rows.len();
    let mut allocated = result.rows.capacity() * size_of::<Vec<V>>()
        + result.columns.capacity() * size_of::<ProjectionColumn>()
        + result
            .columns
            .iter()
            .map(|column| column.name.capacity())
            .sum::<usize>();
    let mut utf8 = 0;
    let mut useful = 0;
    for row in &result.rows {
        allocated += row.capacity() * size_of::<V>();
        for value in row {
            useful += match value {
                V::Null => 0,
                V::Bool(_) => 1,
                V::UInt32(_) | V::Int32(_) => 4,
                V::UInt64(_) | V::Int64(_) | V::Float64(_) => 8,
                V::State(_) => panic!("measure finalized scalars only"),
                V::String(text) => {
                    buffers += usize::from(text.capacity() != 0);
                    allocated += text.capacity();
                    utf8 += text.len();
                    text.len()
                }
            };
        }
    }
    eprintln!(
        "useful_scalar_bytes={useful} returned_utf8_bytes={utf8} owned_result_buffers={buffers} result_capacity_bytes={allocated}"
    );
    #[cfg(target_os = "linux")]
    if let Ok(status) = std::fs::read_to_string("/proc/self/status")
        && let Some(peak) = status.lines().find(|line| line.starts_with("VmHWM:"))
    {
        eprintln!("contract process high-water {peak}");
    }
}

// A detached publisher owns the directory until its worker exits, which
// can be later than drain returning and the caller dropping the runtime.
// Only wait for a prior owner's file lock. Never retry a failed store open.
pub(super) fn wait_for_publisher(path: &std::path::Path) {
    use std::fs::{OpenOptions, TryLockError};
    let file = match OpenOptions::new()
        .read(true)
        .write(true)
        .open(path.join("LOCK"))
    {
        Ok(file) => file,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return,
        Err(e) => panic!("inspect directory lock: {e}"),
    };
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        match file.try_lock() {
            Ok(()) => return,
            Err(TryLockError::WouldBlock) if std::time::Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(10));
            }
            Err(e) => panic!("publisher did not release {}: {e}", path.display()),
        }
    }
}

impl Local {
    pub(super) fn open(
        &self,
        name: &str,
        profile: EmbeddedMemoryProfile,
    ) -> EmbeddedTelemetryRuntime {
        let runtime = self.open_unready(name, profile);
        runtime.mark_ready().expect("ready");
        runtime
    }

    pub(super) fn open_unready(
        &self,
        name: &str,
        profile: EmbeddedMemoryProfile,
    ) -> EmbeddedTelemetryRuntime {
        let mut config =
            EmbeddedTelemetryConfig::bounded_local(self.0.join(name), Duration::from_secs(3600))
                .with_memory_profile(profile, 256 << 20);
        config.store.object_store_directory = Some(self.0.join("objects"));
        config.object_tier.retirement_grace = Duration::ZERO;
        config.object_tier.target_group_payload_bytes = 1;
        wait_for_publisher(&config.store.data_directory);
        EmbeddedTelemetryRuntime::open(config).expect("open")
    }
}

pub(super) fn publication(
    label: &str,
    before: ObjectStoreStats,
    after: ObjectStoreStats,
    start: Instant,
) {
    eprintln!(
        "{label} {:?} target_GET={} range={} HEAD={} bytes={} PUT={} put_bytes={} CAS={}",
        start.elapsed(),
        after.get_requests - before.get_requests,
        after.range_requests - before.range_requests,
        after.head_requests - before.head_requests,
        (after.get_bytes - before.get_bytes) + (after.range_bytes - before.range_bytes),
        after.put_requests - before.put_requests,
        after.put_bytes - before.put_bytes,
        after.compare_and_swaps - before.compare_and_swaps,
    );
}

type Counters = (ObjectStoreStats, ObjectStoreStats);

pub(super) fn report(label: &str, before: Counters, after: Counters, start: Instant) {
    publication(label, before.1, after.1, start);
    let source = |field: fn(ObjectStoreStats) -> u64| {
        (field(after.0) - field(before.0)) - (field(after.1) - field(before.1))
    };
    eprintln!(
        "{label} source_GET={} range={} HEAD={} bytes={} PUT={} put_bytes={} CAS={}",
        source(|x| x.get_requests),
        source(|x| x.range_requests),
        source(|x| x.head_requests),
        source(|x| x.get_bytes + x.range_bytes),
        source(|x| x.put_requests),
        source(|x| x.put_bytes),
        source(|x| x.compare_and_swaps)
    );
}
