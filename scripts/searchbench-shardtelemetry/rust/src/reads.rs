//! Optional bounded read pressure. Its own client never shares a sender lease.
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU64, Ordering},
    mpsc,
};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use shard_telemetry::{
    EmbeddedTelemetryRuntime, NativeLogPageQuery, NativeQuery, NativeQueryDirection,
    ShardTelemetryClient,
};

use crate::{Result, counters::Stage};

/// Select once per load. The unobserved sender has no per-call tracking.
pub trait Ingestion {
    fn call<T>(&self, submit: impl FnOnce() -> T) -> T;
}

impl Ingestion for () {
    fn call<T>(&self, submit: impl FnOnce() -> T) -> T {
        submit()
    }
}

// One sequential sender. Keep only the open and most recently closed call.
// A delayed sample can miss an older overlap. Never extend the read interval
// to wait for the sender clock. Neither side holds the mutex during I/O.
#[derive(Default)]
struct Calls {
    active: Option<Instant>,
    previous: Option<(Instant, Instant)>,
}

impl Calls {
    fn overlap(&self, start: Instant, end: Instant) -> u64 {
        let active = self.active.map_or(Duration::ZERO, |begin| {
            end.saturating_duration_since(start.max(begin))
        });
        let previous = self.previous.map_or(Duration::ZERO, |(begin, finish)| {
            end.min(finish).saturating_duration_since(start.max(begin))
        });
        active.max(previous).as_nanos() as u64
    }
}

pub enum Reader {
    Embedded(Arc<EmbeddedTelemetryRuntime>),
    Remote(ShardTelemetryClient),
}

pub struct Probe {
    calls: Arc<Mutex<Calls>>,
    stop: mpsc::Sender<()>,
    join: JoinHandle<Value>,
}

impl Ingestion for Probe {
    fn call<T>(&self, submit: impl FnOnce() -> T) -> T {
        {
            let mut calls = self.calls.lock().expect("sender clock");
            calls.active = Some(Instant::now());
        }
        let result = submit();
        let mut calls = self.calls.lock().expect("sender clock");
        let end = Instant::now();
        calls.previous = calls.active.take().map(|start| (start, end));
        result
    }
}

impl Probe {
    pub fn start(
        interval_ms: u64,
        tenant: &str,
        total_rows: u64,
        committed: Arc<AtomicU64>,
        reader: Reader,
    ) -> Result<Self> {
        let runtime = matches!(&reader, Reader::Remote(_))
            .then(crate::config::runtime)
            .transpose()?;
        let query = NativeLogPageQuery {
            query: NativeQuery {
                tenant: tenant.into(),
                labels: Default::default(),
                terms: Vec::new(),
                start_timestamp_unix_nanos: None,
                end_timestamp_unix_nanos: None,
                limit: 1,
                direction: NativeQueryDirection::NewestFirst,
            },
            max_bytes: 65536,
            cursor: None,
        };
        let (stop, rx) = mpsc::channel();
        let calls = Arc::new(Mutex::new(Calls::default()));
        let clock = calls.clone();
        let join = std::thread::Builder::new()
            .name("loader-reader".into())
            .spawn(move || {
                let mut latency = Stage::default();
                let (mut successes, mut failures, mut nonempty, mut spanning) =
                    (0_u64, 0_u64, 0_u64, 0_u64);
                let mut nonempty_during_load = 0_u64;
                let (mut overlapping, mut nonempty_overlapping, mut settled) = (0_u64, 0_u64, 0_u64);
                let mut nonempty_overlap_ns = 0;
                let mut first_error = None;
                loop {
                    let before = committed.load(Ordering::Acquire);
                    let start = Instant::now();
                    let result = match &reader {
                        Reader::Embedded(db) => db.query_native_page(&query).map_err(|e| e.to_string()),
                        Reader::Remote(client) => runtime.as_ref().expect("remote reader runtime")
                            .block_on(client.query_logs_page(&query))
                            .map_err(|e| e.to_string()),
                    };
                    let end = Instant::now();
                    let after = committed.load(Ordering::Acquire);
                    let overlap = clock.lock().expect("reader clock").overlap(start, end);
                    latency.record(end.duration_since(start).as_nanos() as u64);
                    match result {
                        Ok(page) => {
                            successes += 1;
                            spanning += u64::from(after > before);
                            settled += u64::from(before == total_rows);
                            overlapping += u64::from(overlap > 0);
                            if !page.entries.is_empty() {
                                nonempty += 1;
                                nonempty_during_load += u64::from(before < total_rows && after > 0);
                                nonempty_overlapping += u64::from(overlap > 0);
                                nonempty_overlap_ns = nonempty_overlap_ns.max(overlap);
                            }
                        }
                        Err(e) => {
                            failures += 1;
                            first_error.get_or_insert(e);
                        }
                    }
                    if !matches!(
                        rx.recv_timeout(Duration::from_millis(interval_ms)),
                        Err(mpsc::RecvTimeoutError::Timeout)
                    ) {
                        break;
                    }
                }
                json!({"interval_ms":interval_ms,"successes":successes,"failures":failures,
                "nonempty":nonempty,"reads_spanning_an_ack":spanning,"first_error":first_error,
                "reads_overlapping_ingest":overlapping,"reads_after_last_ack":settled,
                "nonempty_overlapping_ingest":nonempty_overlapping,"nonempty_overlap_ns":nonempty_overlap_ns,
                "nonempty_during_load":nonempty_during_load,"elapsed_histogram":latency.latency()})
            })?;
        Ok(Self { calls, stop, join })
    }

    pub fn finish(self) -> Result<Value> {
        let _ = self.stop.send(());
        self.join.join().map_err(|_| "read worker panicked".into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn positive_intersection_excludes_gaps_and_touching_boundaries() {
        let origin = Instant::now();
        let t = |ns| origin + Duration::from_nanos(ns);
        let calls = Calls {
            previous: Some((t(1), t(5))),
            active: Some(t(10)),
        };
        assert_eq!(calls.overlap(t(6), t(9)), 0);
        assert_eq!(calls.overlap(t(5), t(10)), 0);
        assert_eq!(calls.overlap(t(12), t(12)), 0);
        assert_eq!(calls.overlap(t(12), t(15)), 3);
        assert_eq!(calls.overlap(t(4), t(6)), 1);
        assert_eq!(calls.overlap(t(0), t(12)), 4);
    }

    #[test]
    fn embedded_page_in_a_gap_is_distinct_from_an_overlapping_page() -> Result<()> {
        use shard_telemetry::{EmbeddedMemoryProfile, EmbeddedTelemetryConfig};
        use std::time::{SystemTime, UNIX_EPOCH};

        struct Directory(std::path::PathBuf);
        impl Drop for Directory {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }

        for profile in [EmbeddedMemoryProfile::Reader, EmbeddedMemoryProfile::Writer] {
            let nonce = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
            let path = std::env::temp_dir().join(format!("probe-{}-{nonce}", std::process::id()));
            std::fs::create_dir(&path)?;
            let temp = Directory(path);
            let mut config =
                EmbeddedTelemetryConfig::bounded_local(&temp.0, Duration::from_secs(86400));
            config.store.retention = None;
            let db = Arc::new(EmbeddedTelemetryRuntime::open(
                config.with_memory_profile(profile, 256 << 20),
            )?);
            db.mark_ready()?;
            let event = || crate::mapping::direct(&crate::tests::row());
            db.append_log_events("fixture", vec![event()?], true)?;
            let confirmed = Arc::new(AtomicU64::new(1));
            let probe = || {
                Probe::start(
                    1,
                    "fixture",
                    33,
                    confirmed.clone(),
                    Reader::Embedded(db.clone()),
                )
            };
            let gap = probe()?.finish()?;
            assert_eq!(gap["failures"], 0, "{gap}");
            assert_eq!(gap["nonempty_during_load"], gap["successes"]);
            assert_eq!(gap["nonempty_overlapping_ingest"], 0);
            assert_eq!(gap["nonempty_overlap_ns"], 0);

            let active = probe()?;
            for _ in 0..32 {
                let batch = vec![event()?];
                active.call(|| db.append_log_events("fixture", batch, true))?;
                confirmed.fetch_add(1, Ordering::Release);
            }
            let result = active.finish()?;
            assert_eq!(result["failures"], 0, "{result}");
            assert!(
                result["nonempty_overlapping_ingest"]
                    .as_u64()
                    .is_some_and(|n| n > 0),
                "{result}"
            );
            assert!(
                result["nonempty_overlap_ns"]
                    .as_u64()
                    .is_some_and(|ns| ns > 0),
                "{result}"
            );
            let settled = probe()?.finish()?;
            assert_eq!(settled["failures"], 0, "{settled}");
            assert_eq!(settled["reads_after_last_ack"], settled["successes"]);
            assert_eq!(settled["nonempty_overlapping_ingest"], 0);
            eprintln!(
                "{profile:?} nonempty overlaps in gap / ingest / settled = {} / {} / {}",
                gap["nonempty_overlapping_ingest"],
                result["nonempty_overlapping_ingest"],
                settled["nonempty_overlapping_ingest"]
            );
            db.drain()?;
        }
        Ok(())
    }
}
