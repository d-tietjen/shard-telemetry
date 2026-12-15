//! Optional bounded read pressure. Its own client never shares a sender lease.
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
    mpsc,
};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use shard_telemetry::{
    EmbeddedTelemetryRuntime, NativeLogPageQuery, NativeQuery, NativeQueryDirection,
};

use crate::{Result, config, counters::Stage};

pub struct Probe {
    stop: mpsc::Sender<()>,
    join: JoinHandle<Value>,
}

impl Probe {
    pub fn start(
        interval_ms: u64,
        tenant: &str,
        total_rows: u64,
        committed: Arc<AtomicU64>,
        db: Option<Arc<EmbeddedTelemetryRuntime>>,
    ) -> Result<Self> {
        let wire = if db.is_none() {
            Some((config::runtime()?, config::client()?))
        } else {
            None
        };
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
        let join = std::thread::Builder::new()
            .name("loader-reader".into())
            .spawn(move || {
                let mut latency = Stage::default();
                let (mut successes, mut failures, mut nonempty, mut overlapping) =
                    (0_u64, 0_u64, 0_u64, 0_u64);
                let mut nonempty_during_load = 0_u64;
                let mut first_error = None;
                loop {
                    let before = committed.load(Ordering::Acquire);
                    let start = Instant::now();
                    let result = match (&db, &wire) {
                        (Some(db), _) => db.query_native_page(&query).map_err(|e| e.to_string()),
                        (_, Some((rt, client))) => rt
                            .block_on(client.query_logs_page(&query))
                            .map_err(|e| e.to_string()),
                        _ => unreachable!("one reader was initialized"),
                    };
                    latency.record(start.elapsed().as_nanos() as u64);
                    match result {
                        Ok(page) => {
                            successes += 1;
                            let after = committed.load(Ordering::Acquire);
                            overlapping += u64::from(after > before);
                            if !page.entries.is_empty() {
                                nonempty += 1;
                                // A probe begun after the last ACK only proves
                                // that a settled prefix can be read.
                                nonempty_during_load += u64::from(before < total_rows && after > 0);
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
                "nonempty":nonempty,"reads_spanning_an_ack":overlapping,"first_error":first_error,
                "nonempty_during_load":nonempty_during_load,"elapsed_histogram":latency.latency()})
            })?;
        Ok(Self { stop, join })
    }

    pub fn finish(self) -> Result<Value> {
        let _ = self.stop.send(());
        self.join.join().map_err(|_| "read worker panicked".into())
    }
}
