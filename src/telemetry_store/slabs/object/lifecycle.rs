//! A reservation belongs to the running workers. Neither a producer nor a
//! receipt can release it while accepted slots or the S3 runtime are live.
use super::*;
use std::sync::atomic::AtomicBool;

/// Admission budget for a group of S3-only writers, including those draining
/// after shutdown. Clones share the same accounting. The default admits one
/// writer using its configured buffer plan.
#[derive(Clone, Debug, Default)]
pub struct ObjectWriterCapacity {
    limit: Option<u64>,
    charged: Arc<AtomicU64>,
}

impl ObjectWriterCapacity {
    /// Allow concurrent writers whose combined plans fit in `max_ram_bytes`.
    /// Each writer must also fit its own [crate::EmbeddedWriterOptions].
    pub fn new(max_ram_bytes: u64) -> Self {
        Self {
            limit: Some(max_ram_bytes),
            ..Self::default()
        }
    }

    /// Bytes reserved for opening, active and draining writers in this group.
    pub fn charged_bytes(&self) -> u64 {
        self.charged.load(Ordering::Acquire)
    }

    pub(super) fn check(&self, bytes: u64) -> Result<(), LokiApiError> {
        if self.limit.is_some_and(|limit| bytes > limit) {
            return Err(LokiApiError::configuration(
                "object writer plan exceeds shared capacity",
            ));
        }
        Ok(())
    }

    pub(super) fn reserve(
        &self,
        config: &S3ObjectStoreConfig,
        bytes: u64,
    ) -> Result<Arc<Reservation>, LokiApiError> {
        let destination = Arc::new(Destination {
            endpoint: config.endpoint.clone(),
            bucket: config.bucket.clone(),
            prefix: config.prefix.clone(),
        });
        // Admission and retirement share this short critical section. No
        // allocations of writer buffers, thread starts or I/O run under it.
        let mut active = ACTIVE.lock().unwrap_or_else(|e| e.into_inner());
        let charged = self.charged_bytes();
        let next = charged
            .checked_add(bytes)
            .filter(|&n| self.limit.map_or(charged == 0, |limit| n <= limit))
            .ok_or_else(|| LokiApiError::unavailable("object writer capacity in use"))?;
        if !active.insert(Arc::clone(&destination)) {
            return Err(LokiApiError::unavailable(
                "object writer destination already active or draining",
            ));
        }
        self.charged.store(next, Ordering::Release);
        Ok(Arc::new(Reservation {
            destination,
            capacity: self.clone(),
            bytes,
            exit: Arc::default(),
        }))
    }
}

// Opening an independent capacity group must not race the previous writer's
// last conditional write. This only identifies exact in-process destinations.
#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct Destination {
    endpoint: Option<String>,
    bucket: String,
    prefix: String,
}

static ACTIVE: Mutex<BTreeSet<Arc<Destination>>> = Mutex::new(BTreeSet::new());

pub(super) struct Reservation {
    destination: Arc<Destination>,
    capacity: ObjectWriterCapacity,
    bytes: u64,
    exit: Arc<Exit>,
}

#[derive(Default)]
struct Exit {
    failed: AtomicBool,
    finished: Mutex<bool>,
    ready: Condvar,
}

impl Reservation {
    pub(super) fn worker(self: &Arc<Self>) -> Worker {
        Worker(Arc::clone(self))
    }

    pub(super) fn observe(&self, stats: &Arc<Stats>) -> ObjectWriterShutdown {
        ObjectWriterShutdown {
            exit: Arc::clone(&self.exit),
            stats: Arc::clone(stats),
        }
    }
}

pub(super) struct Worker(Arc<Reservation>);

impl Drop for Worker {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.0.exit.failed.store(true, Ordering::Release);
        }
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        {
            let mut active = ACTIVE.lock().unwrap_or_else(|e| e.into_inner());
            active.remove(&self.destination);
            self.capacity
                .charged
                .fetch_sub(self.bytes, Ordering::Release);
        }
        *self.exit.finished.lock().unwrap_or_else(|e| e.into_inner()) = true;
        self.exit.ready.notify_all();
    }
}

/// Completion of an [ObjectWriter] shutdown. Dropping this handle never
/// waits or cancels work. Each [ObjectReceipt] remains independently usable.
#[must_use = "poll try_finish or explicitly wait for the final counters"]
pub struct ObjectWriterShutdown {
    exit: Arc<Exit>,
    stats: Arc<Stats>,
}

impl ObjectWriterShutdown {
    /// Current counters, including rows still pending during the drain.
    pub fn stats(&self) -> ObjectWriterStats {
        self.stats.snapshot()
    }

    /// Read the same breakdown as [ObjectWriter::loss_stats], including
    /// late export refusals once [Self::wait] or [Self::try_finish] completes.
    pub fn loss_stats(&self, signal: TelemetrySignal) -> ObjectLossStats {
        self.stats.losses(signal)
    }

    /// Return final counters once every worker has retired, or `None` while
    /// draining. A worker panic is reported as a terminal error.
    pub fn try_finish(&self) -> Result<Option<ObjectWriterStats>, LokiApiError> {
        if *self.exit.finished.lock().unwrap_or_else(|e| e.into_inner()) {
            self.result().map(Some)
        } else {
            Ok(None)
        }
    }

    /// Explicit blocking barrier, including transport retries. Use
    /// [Self::try_finish] on latency-sensitive host threads.
    pub fn wait(&self) -> Result<ObjectWriterStats, LokiApiError> {
        let finished = self.exit.finished.lock().unwrap_or_else(|e| e.into_inner());
        let _done = self
            .exit
            .ready
            .wait_while(finished, |done| !*done)
            .unwrap_or_else(|e| e.into_inner());
        self.result()
    }

    fn result(&self) -> Result<ObjectWriterStats, LokiApiError> {
        if self.exit.failed.load(Ordering::Acquire) {
            return Err(LokiApiError::internal(
                "object exporter failed during shutdown",
            ));
        }
        Ok(self.stats())
    }
}
