use std::fmt;
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::time::{Duration, Instant};

use bytes::Bytes;
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, watch};

mod read_scope;

/// Runtime lifecycle exposed by the production HTTP and native servers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum ServiceState {
    /// Durable recovery and listener initialization are still in progress.
    Starting = 0,
    /// The service accepts ingestion and queries.
    Ready = 1,
    /// New ingestion is rejected while accepted work is flushed.
    Draining = 2,
    /// A process shutdown has been requested.
    Stopping = 3,
    /// A durable or operational invariant failed.
    Failed = 4,
}

impl ServiceState {
    fn from_raw(value: u8) -> Self {
        match value {
            0 => Self::Starting,
            1 => Self::Ready,
            2 => Self::Draining,
            3 => Self::Stopping,
            _ => Self::Failed,
        }
    }

    /// Returns the stable lowercase name used by metrics and diagnostics.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Starting => "starting",
            Self::Ready => "ready",
            Self::Draining => "draining",
            Self::Stopping => "stopping",
            Self::Failed => "failed",
        }
    }
}

/// Shared lifecycle controller for HTTP, native TCP, and process shutdown.
pub struct ServiceLifecycle {
    state: AtomicU8,
    failure: RwLock<Option<Arc<str>>>,
    shutdown: watch::Sender<bool>,
    #[cfg(feature = "s3-read-observations")]
    pub(crate) reader: OnceLock<crate::read_profile::Observer>,
}

impl fmt::Debug for ServiceLifecycle {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ServiceLifecycle")
            .field("state", &self.state())
            .field("failure", &self.failure())
            .finish_non_exhaustive()
    }
}

impl Default for ServiceLifecycle {
    fn default() -> Self {
        Self::new()
    }
}

impl ServiceLifecycle {
    /// Creates a lifecycle in the starting state.
    #[must_use]
    pub fn new() -> Self {
        let (shutdown, _) = watch::channel(false);
        Self {
            state: AtomicU8::new(ServiceState::Starting as u8),
            failure: RwLock::new(None),
            shutdown,
            #[cfg(feature = "s3-read-observations")]
            reader: OnceLock::new(),
        }
    }

    /// Returns the current lifecycle state.
    #[must_use]
    pub fn state(&self) -> ServiceState {
        ServiceState::from_raw(self.state.load(Ordering::Acquire))
    }

    /// Attach the opening thread's optional S3 trace to this server before readiness.
    /// The link is weak and cannot keep a closed store or a worker alive.
    #[cfg(feature = "s3-read-observations")]
    pub fn observe_s3_reads(&self) {
        if let Some(source) = crate::read_profile::Observer::bind() {
            source.mark("ready");
            let _ = self.reader.set(source);
        }
    }

    /// Marks successful durable recovery and enables ingestion.
    pub fn mark_ready(&self) {
        let _ = self.state.compare_exchange(
            ServiceState::Starting as u8,
            ServiceState::Ready as u8,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }

    /// Rejects new ingestion while allowing reads and an explicit flush.
    pub fn begin_draining(&self) {
        loop {
            let current = self.state();
            if matches!(
                current,
                ServiceState::Draining | ServiceState::Stopping | ServiceState::Failed
            ) {
                return;
            }
            if self
                .state
                .compare_exchange(
                    current as u8,
                    ServiceState::Draining as u8,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )
                .is_ok()
            {
                #[cfg(feature = "s3-read-observations")]
                if let Some(reader) = self.reader.get() {
                    reader.mark("draining");
                }
                return;
            }
        }
    }

    /// Requests process shutdown after transitioning out of readiness.
    pub fn request_shutdown(&self) {
        #[cfg(feature = "s3-read-observations")]
        if let Some(reader) = self.reader.get() {
            reader.mark("shutdown");
        }
        if self.state() != ServiceState::Failed {
            self.state
                .store(ServiceState::Stopping as u8, Ordering::Release);
        }
        let _ = self.shutdown.send(true);
    }

    /// Fails readiness and preserves a bounded operator-facing reason.
    pub fn mark_failed(&self, reason: impl Into<Arc<str>>) {
        if let Ok(mut failure) = self.failure.write() {
            *failure = Some(reason.into());
        }
        self.state
            .store(ServiceState::Failed as u8, Ordering::Release);
    }

    /// Returns the retained failure reason, when one exists.
    #[must_use]
    pub fn failure(&self) -> Option<Arc<str>> {
        self.failure.read().ok().and_then(|failure| failure.clone())
    }

    /// Returns whether the API may accept a new ingest request.
    #[must_use]
    pub fn accepts_ingest(&self) -> bool {
        self.state() == ServiceState::Ready
    }

    /// Subscribes to the process-shutdown request.
    #[must_use]
    pub fn subscribe_shutdown(&self) -> watch::Receiver<bool> {
        self.shutdown.subscribe()
    }
}

/// Fail-closed limits and credentials for one production tenant.
#[derive(Clone, PartialEq, Eq)]
pub struct SingleTenantConfig {
    /// Tenant identity attached to every accepted HTTP and native operation.
    pub tenant: Arc<str>,
    /// Shared bearer secret required by HTTP and native authentication.
    pub bearer_token: Arc<str>,
    /// Maximum concurrent HTTP requests across the process.
    pub max_http_in_flight: usize,
    /// Maximum concurrent ingest requests across HTTP and native paths.
    pub max_ingest_in_flight: usize,
    /// Maximum concurrent query requests across HTTP and native paths.
    pub max_query_in_flight: usize,
    /// Sustained accepted ingest bytes per second. Zero disables rate limiting.
    pub ingest_bytes_per_second: u64,
    /// Maximum token-bucket burst. Required when rate limiting is enabled.
    pub ingest_burst_bytes: u64,
    /// Maximum simultaneously connected Loki tail subscribers.
    pub max_tail_subscribers: usize,
    /// Maximum simultaneously connected native TCP clients.
    pub max_native_connections: usize,
    /// Maximum wall-clock time for one HTTP or native query response.
    pub query_timeout: Duration,
    /// Maximum time a native connection may remain unauthenticated.
    pub native_auth_timeout: Duration,
}

impl fmt::Debug for SingleTenantConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SingleTenantConfig")
            .field("tenant", &self.tenant)
            .field("bearer_token", &"<redacted>")
            .field("max_http_in_flight", &self.max_http_in_flight)
            .field("max_ingest_in_flight", &self.max_ingest_in_flight)
            .field("max_query_in_flight", &self.max_query_in_flight)
            .field("ingest_bytes_per_second", &self.ingest_bytes_per_second)
            .field("ingest_burst_bytes", &self.ingest_burst_bytes)
            .field("max_tail_subscribers", &self.max_tail_subscribers)
            .field("max_native_connections", &self.max_native_connections)
            .field("query_timeout", &self.query_timeout)
            .field("native_auth_timeout", &self.native_auth_timeout)
            .finish()
    }
}

/// Monotonic protocol counters exposed by the Prometheus endpoint.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ProductionMetricsSnapshot {
    /// HTTP requests admitted after authentication.
    pub http_requests: u64,
    /// Authentication failures across HTTP and native TCP.
    pub authentication_failures: u64,
    /// Requests rejected by concurrency, lifecycle, or rate limits.
    pub rejected_requests: u64,
    /// Accepted ingest operations.
    pub ingest_requests: u64,
    /// Accepted source bytes at protocol boundaries.
    pub ingest_bytes: u64,
    /// Accepted normalized log records.
    pub ingest_records: u64,
    /// Admitted query operations.
    pub query_requests: u64,
    /// Native TCP connections accepted by the listener.
    pub native_connections: u64,
    /// Tail subscriptions admitted by the HTTP API.
    pub tail_subscriptions: u64,
}

#[derive(Debug, Default)]
struct ProductionMetrics {
    http_requests: AtomicU64,
    authentication_failures: AtomicU64,
    rejected_requests: AtomicU64,
    ingest_requests: AtomicU64,
    ingest_bytes: AtomicU64,
    ingest_records: AtomicU64,
    query_requests: AtomicU64,
    native_connections: AtomicU64,
    tail_subscriptions: AtomicU64,
}

impl ProductionMetrics {
    fn snapshot(&self) -> ProductionMetricsSnapshot {
        ProductionMetricsSnapshot {
            http_requests: self.http_requests.load(Ordering::Relaxed),
            authentication_failures: self.authentication_failures.load(Ordering::Relaxed),
            rejected_requests: self.rejected_requests.load(Ordering::Relaxed),
            ingest_requests: self.ingest_requests.load(Ordering::Relaxed),
            ingest_bytes: self.ingest_bytes.load(Ordering::Relaxed),
            ingest_records: self.ingest_records.load(Ordering::Relaxed),
            query_requests: self.query_requests.load(Ordering::Relaxed),
            native_connections: self.native_connections.load(Ordering::Relaxed),
            tail_subscriptions: self.tail_subscriptions.load(Ordering::Relaxed),
        }
    }
}

impl SingleTenantConfig {
    /// Validates the production boundary before listeners are exposed.
    pub fn validate(&self) -> Result<(), &'static str> {
        if self.tenant.is_empty() {
            return Err("single-tenant identity must not be empty");
        }
        if self.bearer_token.len() < 16 {
            return Err("production bearer token must contain at least 16 bytes");
        }
        if self.bearer_token.len() > 4_096 {
            return Err("production bearer token must not exceed 4096 bytes");
        }
        if self.max_http_in_flight == 0
            || self.max_ingest_in_flight == 0
            || self.max_query_in_flight == 0
            || self.max_tail_subscribers == 0
            || self.max_native_connections == 0
        {
            return Err("production concurrency limits must be nonzero");
        }
        if self.max_ingest_in_flight > self.max_http_in_flight
            || self.max_query_in_flight > self.max_http_in_flight
        {
            return Err("ingest and query concurrency cannot exceed the HTTP limit");
        }
        if self.ingest_bytes_per_second > 0 && self.ingest_burst_bytes == 0 {
            return Err("an enabled ingest rate requires a nonzero burst");
        }
        if self.query_timeout.is_zero() {
            return Err("production query timeout must be nonzero");
        }
        if self.native_auth_timeout.is_zero() {
            return Err("native authentication timeout must be nonzero");
        }
        Ok(())
    }

    /// Performs a fixed-work comparison of a supplied bearer token.
    #[must_use]
    pub fn authenticates(&self, observed: &str) -> bool {
        let observed = blake3::hash(observed.as_bytes());
        let expected = blake3::hash(self.bearer_token.as_bytes());
        observed
            .as_bytes()
            .iter()
            .zip(expected.as_bytes())
            .fold(0u8, |difference, (left, right)| difference | (left ^ right))
            == 0
    }
}

#[derive(Debug)]
struct RateState {
    tokens: u64,
    remainder: u128,
    updated: Instant,
}

/// Integer token bucket shared by the single tenant's protocol boundaries.
#[derive(Debug)]
pub(crate) struct IngestRateLimiter {
    bytes_per_second: u64,
    burst_bytes: u64,
    state: Mutex<RateState>,
}

impl IngestRateLimiter {
    pub(crate) fn new(bytes_per_second: u64, burst_bytes: u64) -> Self {
        Self {
            bytes_per_second,
            burst_bytes,
            state: Mutex::new(RateState {
                tokens: burst_bytes,
                remainder: 0,
                updated: Instant::now(),
            }),
        }
    }

    pub(crate) fn try_acquire(&self, bytes: usize) -> bool {
        if self.bytes_per_second == 0 {
            return true;
        }
        let Ok(bytes) = u64::try_from(bytes) else {
            return false;
        };
        if bytes > self.burst_bytes {
            return false;
        }
        let Ok(mut state) = self.state.lock() else {
            return false;
        };
        let now = Instant::now();
        let elapsed = now.duration_since(state.updated).as_nanos();
        state.updated = now;
        let generated = elapsed
            .saturating_mul(u128::from(self.bytes_per_second))
            .saturating_add(state.remainder);
        let added = generated / 1_000_000_000;
        state.remainder = generated % 1_000_000_000;
        state.tokens = state
            .tokens
            .saturating_add(u64::try_from(added).unwrap_or(u64::MAX))
            .min(self.burst_bytes);
        if state.tokens < bytes {
            return false;
        }
        state.tokens -= bytes;
        true
    }
}

#[derive(Debug)]
struct ReadMemoryBudget {
    available: Arc<Semaphore>,
    tail_available: Arc<Semaphore>,
    bytes_per_read: u32,
    non_ingest_http: Arc<Semaphore>,
}

pub(crate) struct HttpAdmission {
    _http: OwnedSemaphorePermit,
    _non_ingest: Option<OwnedSemaphorePermit>,
}

/// Owns a staging slot until the request buffers and append work settle.
#[derive(Clone, Debug)]
pub(crate) struct IngestBufferAdmission {
    _permit: Arc<OwnedSemaphorePermit>,
}

/// Held until both a read worker and its queued output have settled.
#[derive(Debug)]
pub(crate) struct ReadAdmission {
    _query: OwnedSemaphorePermit,
    _bytes: OwnedSemaphorePermit,
    deadline: Instant,
    response_deadline_task: OnceLock<tokio::task::AbortHandle>,
    // The same lease reaches detached stripes, range decoders and the S3 runtime.
    // Signalling them never releases their permits.
    cancelled: AtomicBool,
    cancellation: Notify,
    #[cfg(feature = "s3-read-observations")]
    pub(crate) profile: OnceLock<Arc<crate::read_profile::Query>>,
}

impl Drop for ReadAdmission {
    fn drop(&mut self) {
        if let Some(task) = self.response_deadline_task.get() {
            task.abort();
        }
    }
}

#[derive(Debug)]
pub(crate) enum ReadExecutionError {
    Deadline,
    Worker(tokio::task::JoinError),
}

tokio::task_local! {
    static HTTP_READ_ADMISSION: Arc<ReadAdmission>;
}

struct ReadResponseBytes {
    bytes: Bytes,
    _admission: Arc<ReadAdmission>,
}

impl AsRef<[u8]> for ReadResponseBytes {
    fn as_ref(&self) -> &[u8] {
        self.bytes.as_ref()
    }
}

impl ReadAdmission {
    pub(crate) fn deadline(&self) -> Instant {
        self.deadline
    }

    pub(crate) fn cancel_task_on_drop(&self, task: tokio::task::AbortHandle) {
        if let Err(task) = self.response_deadline_task.set(task) {
            task.abort();
        }
    }

    pub(crate) fn reserved_bytes(&self) -> usize {
        self._bytes.num_permits()
    }

    pub(crate) async fn scope_http<F: Future>(self: &Arc<Self>, future: F) -> F::Output {
        HTTP_READ_ADMISSION.scope(Arc::clone(self), future).await
    }

    pub(crate) fn current_http() -> Option<Arc<Self>> {
        HTTP_READ_ADMISSION.try_with(Arc::clone).ok()
    }

    pub(crate) async fn spawn_blocking<T: Send + 'static>(
        admission: Option<&Arc<Self>>,
        work: impl FnOnce() -> T + Send + 'static,
    ) -> Result<T, ReadExecutionError> {
        let worker_admission = admission.cloned();
        let worker = tokio::task::spawn_blocking(move || {
            Self::with_current(worker_admission.as_ref(), work)
        });
        let result = match admission {
            Some(admission) => tokio::time::timeout_at(admission.deadline.into(), worker)
                .await
                .map_err(|_| ReadExecutionError::Deadline)?,
            None => worker.await,
        };
        result.map_err(ReadExecutionError::Worker)
    }

    pub(crate) fn hold_bytes(self: &Arc<Self>, bytes: Bytes) -> Bytes {
        Bytes::from_owner(ReadResponseBytes {
            bytes,
            _admission: Arc::clone(self),
        })
    }
}

/// Shared single-tenant admission and lifecycle state for every protocol.
#[derive(Debug)]
pub struct ProductionRuntime {
    config: SingleTenantConfig,
    lifecycle: Arc<ServiceLifecycle>,
    http: Arc<Semaphore>,
    ingest: Arc<Semaphore>,
    query: Arc<Semaphore>,
    tail: Arc<Semaphore>,
    native_connections: Arc<Semaphore>,
    read_memory: Option<ReadMemoryBudget>,
    ingest_buffers: Option<Arc<Semaphore>>,
    rate: IngestRateLimiter,
    metrics: ProductionMetrics,
}

impl ProductionRuntime {
    /// Creates a fail-closed runtime after validating credentials and limits.
    pub fn new(
        config: SingleTenantConfig,
        lifecycle: Arc<ServiceLifecycle>,
    ) -> Result<Self, &'static str> {
        config.validate()?;
        Ok(Self {
            http: Arc::new(Semaphore::new(config.max_http_in_flight)),
            ingest: Arc::new(Semaphore::new(config.max_ingest_in_flight)),
            query: Arc::new(Semaphore::new(config.max_query_in_flight)),
            tail: Arc::new(Semaphore::new(config.max_tail_subscribers)),
            native_connections: Arc::new(Semaphore::new(config.max_native_connections)),
            read_memory: None,
            ingest_buffers: None,
            rate: IngestRateLimiter::new(config.ingest_bytes_per_second, config.ingest_burst_bytes),
            config,
            lifecycle,
            metrics: ProductionMetrics::default(),
        })
    }

    /// Adds a shared read allowance and protects HTTP capacity for ingestion.
    /// Callers must fit their query transport work into the per-read allowance.
    pub fn with_read_memory_budget(
        mut self,
        total_bytes: usize,
        bytes_per_read: u32,
    ) -> Result<Self, &'static str> {
        if bytes_per_read == 0
            || (bytes_per_read as usize) > total_bytes
            || total_bytes > Semaphore::MAX_PERMITS
        {
            return Err("query memory must fit at least one nonzero read allowance");
        }
        if self.config.max_http_in_flight < 2 {
            return Err(
                "bounded HTTP admission requires capacity for a read and an ingest request",
            );
        }
        if Instant::now()
            .checked_add(self.config.query_timeout)
            .is_none()
        {
            return Err("query timeout exceeds the supported clock range");
        }
        let write_slots = self
            .config
            .max_ingest_in_flight
            .min(self.config.max_http_in_flight - 1);
        // Live notifications use the read memory left after retaining every
        // full query slot the configured byte and concurrency caps can fund.
        let query_bytes = (total_bytes / bytes_per_read as usize)
            .min(self.config.max_query_in_flight)
            * bytes_per_read as usize;
        self.read_memory = Some(ReadMemoryBudget {
            available: Arc::new(Semaphore::new(query_bytes)),
            tail_available: Arc::new(Semaphore::new(total_bytes - query_bytes)),
            bytes_per_read,
            non_ingest_http: Arc::new(Semaphore::new(self.config.max_http_in_flight - write_slots)),
        });
        Ok(self)
    }

    pub(crate) fn has_read_memory_budget(&self) -> bool {
        self.read_memory.is_some()
    }

    pub(crate) fn try_tail_bytes(&self, bytes: usize) -> Option<OwnedSemaphorePermit> {
        let budget = self.read_memory.as_ref()?;
        let bytes = u32::try_from(bytes).ok()?;
        Arc::clone(&budget.tail_available)
            .try_acquire_many_owned(bytes)
            .ok()
    }

    /// Caps concurrent ingress jobs that stage complete requests before appending.
    /// Pair this with protocol body limits to bound concurrent wire buffers.
    pub fn with_ingest_buffer_slots(mut self, slots: usize) -> Result<Self, &'static str> {
        if slots == 0 || slots > self.config.max_ingest_in_flight {
            return Err("ingress staging slots must fit the ingest concurrency limit");
        }
        self.ingest_buffers = Some(Arc::new(Semaphore::new(slots)));
        Ok(self)
    }

    pub(crate) fn try_ingest_buffer(&self) -> Result<Option<IngestBufferAdmission>, ServiceState> {
        let Some(slots) = &self.ingest_buffers else {
            return Ok(None);
        };
        let state = self.lifecycle.state();
        if state != ServiceState::Ready {
            self.reject();
            return Err(state);
        }
        Arc::clone(slots)
            .try_acquire_owned()
            .map(|permit| {
                Some(IngestBufferAdmission {
                    _permit: Arc::new(permit),
                })
            })
            .map_err(|_| {
                self.reject();
                state
            })
    }

    pub(crate) fn try_http_class(&self, ingest: bool) -> Option<HttpAdmission> {
        let non_ingest = match &self.read_memory {
            Some(budget) if !ingest => {
                let Ok(permit) = Arc::clone(&budget.non_ingest_http).try_acquire_owned() else {
                    self.reject();
                    return None;
                };
                Some(permit)
            }
            _ => None,
        };
        Some(HttpAdmission {
            _http: self.try_http()?,
            _non_ingest: non_ingest,
        })
    }

    pub(crate) fn try_budgeted_read(&self) -> Option<Arc<ReadAdmission>> {
        let budget = self.read_memory.as_ref()?;
        let deadline = Instant::now().checked_add(self.config.query_timeout)?;
        let query = self.try_query()?;
        let Ok(bytes) = Arc::clone(&budget.available).try_acquire_many_owned(budget.bytes_per_read)
        else {
            self.reject();
            return None;
        };
        Some(Arc::new(ReadAdmission {
            _query: query,
            _bytes: bytes,
            deadline,
            response_deadline_task: OnceLock::new(),
            cancelled: AtomicBool::new(false),
            cancellation: Notify::new(),
            #[cfg(feature = "s3-read-observations")]
            profile: OnceLock::new(),
        }))
    }

    /// Returns the configured immutable tenant identity.
    #[must_use]
    pub fn tenant(&self) -> &str {
        &self.config.tenant
    }

    /// Returns the shared lifecycle controller.
    #[must_use]
    pub fn lifecycle(&self) -> &Arc<ServiceLifecycle> {
        &self.lifecycle
    }

    /// Returns the configured query response deadline.
    #[must_use]
    pub fn query_timeout(&self) -> Duration {
        self.config.query_timeout
    }

    /// Returns the native connection authentication deadline.
    #[must_use]
    pub fn native_auth_timeout(&self) -> Duration {
        self.config.native_auth_timeout
    }

    /// Authenticates one protocol credential.
    #[must_use]
    pub fn authenticates(&self, observed: &str) -> bool {
        let accepted = self.config.authenticates(observed);
        if !accepted {
            self.record_authentication_failure();
        }
        accepted
    }

    /// Records a failed authentication that could not supply a valid token.
    pub fn record_authentication_failure(&self) {
        self.metrics
            .authentication_failures
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Tries to reserve one complete HTTP request.
    pub fn try_http(&self) -> Option<OwnedSemaphorePermit> {
        let permit = Arc::clone(&self.http).try_acquire_owned().ok();
        if permit.is_some() {
            self.metrics.http_requests.fetch_add(1, Ordering::Relaxed);
        } else {
            self.reject();
        }
        permit
    }

    /// Tries to reserve an ingest operation and its source bytes.
    pub fn try_ingest(&self, source_bytes: usize) -> Option<OwnedSemaphorePermit> {
        if !self.lifecycle.accepts_ingest() || !self.rate.try_acquire(source_bytes) {
            self.reject();
            return None;
        }
        let permit = Arc::clone(&self.ingest).try_acquire_owned().ok();
        if permit.is_none() {
            self.reject();
        }
        permit
    }

    /// Tries to reserve a bounded query operation.
    pub fn try_query(&self) -> Option<OwnedSemaphorePermit> {
        if matches!(
            self.lifecycle.state(),
            ServiceState::Starting | ServiceState::Stopping | ServiceState::Failed
        ) {
            self.reject();
            return None;
        }
        let permit = Arc::clone(&self.query).try_acquire_owned().ok();
        if permit.is_none() {
            self.reject();
        }
        permit
    }

    /// Tries to reserve one live-tail subscription.
    pub fn try_tail(&self) -> Option<OwnedSemaphorePermit> {
        let permit = Arc::clone(&self.tail).try_acquire_owned().ok();
        if permit.is_some() {
            self.metrics
                .tail_subscriptions
                .fetch_add(1, Ordering::Relaxed);
        } else {
            self.reject();
        }
        permit
    }

    /// Records a successfully decoded ingest operation.
    pub fn record_ingest(&self, source_bytes: usize, records: usize) {
        self.metrics.ingest_requests.fetch_add(1, Ordering::Relaxed);
        self.metrics.ingest_bytes.fetch_add(
            u64::try_from(source_bytes).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        self.metrics.ingest_records.fetch_add(
            u64::try_from(records).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
    }

    /// Records one admitted query.
    pub fn record_query(&self) {
        self.metrics.query_requests.fetch_add(1, Ordering::Relaxed);
    }

    /// Tries to reserve one native TCP connection for its complete lifetime.
    pub fn try_native_connection(&self) -> Option<OwnedSemaphorePermit> {
        let permit = Arc::clone(&self.native_connections)
            .try_acquire_owned()
            .ok();
        if permit.is_some() {
            self.metrics
                .native_connections
                .fetch_add(1, Ordering::Relaxed);
        } else {
            self.reject();
        }
        permit
    }

    /// Records a request rejected after reaching a protocol boundary.
    pub fn reject(&self) {
        self.metrics
            .rejected_requests
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Returns a lock-free operational counter snapshot.
    #[must_use]
    pub fn metrics(&self) -> ProductionMetricsSnapshot {
        self.metrics.snapshot()
    }

    /// Returns current admission usage for metrics.
    #[must_use]
    pub fn admission_in_flight(&self) -> (usize, usize, usize, usize, usize) {
        (
            self.config
                .max_http_in_flight
                .saturating_sub(self.http.available_permits()),
            self.config
                .max_ingest_in_flight
                .saturating_sub(self.ingest.available_permits()),
            self.config
                .max_query_in_flight
                .saturating_sub(self.query.available_permits()),
            self.config
                .max_tail_subscribers
                .saturating_sub(self.tail.available_permits()),
            self.config
                .max_native_connections
                .saturating_sub(self.native_connections.available_permits()),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lifecycle_never_reopens_after_drain() {
        let lifecycle = ServiceLifecycle::new();
        lifecycle.mark_ready();
        assert!(lifecycle.accepts_ingest());
        lifecycle.begin_draining();
        lifecycle.mark_ready();
        assert_eq!(lifecycle.state(), ServiceState::Draining);
        assert!(!lifecycle.accepts_ingest());
        lifecycle.request_shutdown();
        assert_eq!(lifecycle.state(), ServiceState::Stopping);
    }

    #[test]
    fn credentials_and_limits_fail_closed() {
        let config = SingleTenantConfig {
            tenant: Arc::from("production"),
            bearer_token: Arc::from("0123456789abcdef"),
            max_http_in_flight: 64,
            max_ingest_in_flight: 32,
            max_query_in_flight: 32,
            ingest_bytes_per_second: 1_024,
            ingest_burst_bytes: 2_048,
            max_tail_subscribers: 16,
            max_native_connections: 128,
            query_timeout: Duration::from_secs(30),
            native_auth_timeout: Duration::from_secs(5),
        };
        assert_eq!(config.validate(), Ok(()));
        assert!(config.authenticates("0123456789abcdef"));
        assert!(!config.authenticates("0123456789abcdeg"));
    }

    #[test]
    fn integer_rate_limiter_bounds_a_burst() {
        let limiter = IngestRateLimiter::new(1, 8);
        assert!(limiter.try_acquire(8));
        assert!(!limiter.try_acquire(1));
        assert!(!limiter.try_acquire(9));
    }

    #[test]
    fn read_memory_and_http_reservations_protect_writes() {
        let lifecycle = Arc::new(ServiceLifecycle::new());
        let runtime = ProductionRuntime::new(
            SingleTenantConfig {
                tenant: Arc::from("production"),
                bearer_token: Arc::from("0123456789abcdef"),
                max_http_in_flight: 4,
                max_ingest_in_flight: 2,
                max_query_in_flight: 2,
                ingest_bytes_per_second: 0,
                ingest_burst_bytes: 0,
                max_tail_subscribers: 1,
                max_native_connections: 1,
                query_timeout: Duration::from_secs(30),
                native_auth_timeout: Duration::from_secs(5),
            },
            Arc::clone(&lifecycle),
        )
        .expect("runtime")
        .with_read_memory_budget(64, 64)
        .expect("bounded read allowance");
        lifecycle.mark_ready();

        let _read_http = [false; 2].map(|class| runtime.try_http_class(class).expect("read slot"));
        assert!(runtime.try_http_class(false).is_none());
        let _ingest_http =
            [true; 2].map(|class| runtime.try_http_class(class).expect("write reserve"));
        assert!(runtime.try_http_class(true).is_none());

        let read = runtime.try_budgeted_read().expect("read memory");
        let queued_bytes = read.hold_bytes(Bytes::from_static(b"frame"));
        drop(read);
        assert!(runtime.try_budgeted_read().is_none());
        assert!(runtime.try_ingest(1).is_some());
        assert_eq!(queued_bytes.as_ref(), b"frame");
        drop(queued_bytes);
        assert!(runtime.try_budgeted_read().is_some());
    }

    #[test]
    fn runtime_enforces_lifecycle_and_concurrency() {
        let lifecycle = Arc::new(ServiceLifecycle::new());
        let runtime = ProductionRuntime::new(
            SingleTenantConfig {
                tenant: Arc::from("production"),
                bearer_token: Arc::from("0123456789abcdef"),
                max_http_in_flight: 1,
                max_ingest_in_flight: 1,
                max_query_in_flight: 1,
                ingest_bytes_per_second: 0,
                ingest_burst_bytes: 0,
                max_tail_subscribers: 1,
                max_native_connections: 1,
                query_timeout: Duration::from_secs(30),
                native_auth_timeout: Duration::from_secs(5),
            },
            Arc::clone(&lifecycle),
        )
        .expect("runtime");
        assert!(runtime.try_ingest(1).is_none());
        lifecycle.mark_ready();
        let permit = runtime.try_http().expect("first request");
        assert!(runtime.try_http().is_none());
        drop(permit);
        assert!(runtime.try_http().is_some());
        let native = runtime.try_native_connection().expect("native connection");
        assert!(runtime.try_native_connection().is_none());
        drop(native);
        assert!(runtime.try_native_connection().is_some());
        lifecycle.begin_draining();
        assert!(runtime.try_ingest(1).is_none());
        assert!(runtime.try_query().is_some());
    }
}
