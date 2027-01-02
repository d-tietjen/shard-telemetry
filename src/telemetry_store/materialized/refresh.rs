//! One sleeping scheduler per writer, created only for scheduled views.
//! The worker owns a handle to the same store state. The owner joins it
//! before releasing the directory lease or completing an embedded drain.

use super::*;
use crate::{ProjectionVersion, RefreshSchedule, ViewSource};
use std::sync::atomic::AtomicBool;
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, SyncSender, TrySendError};
use std::thread::{self, JoinHandle};
use std::time::{SystemTime, UNIX_EPOCH};

pub(in crate::telemetry_store) struct Worker {
    stopping: Arc<AtomicBool>,
    wake: SyncSender<()>,
    thread: Option<JoinHandle<()>>,
}

// A thread's park permit can be consumed by unrelated blocking code in a
// refresh. Keep scheduler notifications in their own single-slot channel.
fn wait_for_wake(stopping: &AtomicBool, wake: &Receiver<()>, delay: Option<Duration>) -> bool {
    if stopping.load(Ordering::Acquire) {
        return false;
    }
    match delay {
        Some(delay) => !matches!(
            wake.recv_timeout(delay),
            Err(RecvTimeoutError::Disconnected)
        ),
        None => wake.recv().is_ok(),
    }
}

// Release WAIT callers even if an object-store adapter unwinds or the
// scheduler encounters a poisoned catalog.
struct OnExit<'a> {
    storage: &'a crate::projection::Storage,
    stopping: &'a AtomicBool,
}

impl Drop for OnExit<'_> {
    fn drop(&mut self) {
        // Refuse new work before releasing the catalog guard. The thread
        // can still appear live to a concurrent CREATE until Drop returns.
        self.stopping.store(true, Ordering::Release);
        self.storage.views.close_refreshes();
    }
}

impl Worker {
    fn start(owner: &DurableTelemetryStore) -> Result<Self, LokiApiError> {
        let store = DurableTelemetryStore {
            state: Arc::clone(&owner.state),
            tenant_partitions: owner.tenant_partitions,
            detached_source: owner.detached_source,
            refresh: Mutex::default(),
        };
        let stopping = Arc::new(AtomicBool::new(false));
        let stop = Arc::clone(&stopping);
        let (wake, waiting) = mpsc::sync_channel(1);
        let handle = thread::Builder::new()
            .name("telemetry-view-refresh".into())
            .spawn(move || {
                let Some(storage) = store.service.projections.as_deref() else {
                    return;
                };
                let _exit = OnExit {
                    storage,
                    stopping: &stop,
                };
                let mut cursor = 0;
                let mut retries = 0;
                while !stop.load(Ordering::Acquire) {
                    let next = storage.run_refresh(&store, &mut cursor, &stop);
                    if next.is_ok() {
                        retries = 0;
                    }
                    let delay = match next {
                        Ok(Some(0)) => continue,
                        Ok(Some(at)) => {
                            let now = SystemTime::now()
                                .duration_since(UNIX_EPOCH)
                                .unwrap_or_default();
                            let delay = Duration::from_millis(at).saturating_sub(now);
                            Some(delay.min(Duration::from_secs(60)))
                        }
                        Ok(None) => None,
                        // An ambiguous DDL may need another directory read.
                        // SELECT failures already settle their own tasks.
                        // Bound retries so an outage also releases existing
                        // WAIT callers. Shutdown interrupts the channel wait.
                        Err(error) if error.is_backend_unavailable() && retries < 6 => {
                            let delay = Duration::from_millis(100 << retries);
                            retries += 1;
                            Some(delay)
                        }
                        Err(error) => {
                            eprintln!("view refresh scheduler failed: {error}");
                            break;
                        }
                    };
                    if !wait_for_wake(&stop, &waiting, delay) {
                        break;
                    }
                }
            })
            .map_err(|error| {
                LokiApiError::configuration(format!("cannot start view refresh worker: {error}"))
            })?;
        Ok(Self {
            stopping,
            wake,
            thread: Some(handle),
        })
    }

    fn wake(&self) -> Result<(), LokiApiError> {
        if self
            .thread
            .as_ref()
            .is_none_or(|thread| self.stopping.load(Ordering::Acquire) || thread.is_finished())
        {
            return Err(LokiApiError::backend_unavailable(
                "refresh scheduler stopped, reopen the writer",
            ));
        }
        match self.wake.try_send(()) {
            Ok(()) | Err(TrySendError::Full(())) => Ok(()),
            Err(TrySendError::Disconnected(())) => Err(LokiApiError::backend_unavailable(
                "refresh scheduler stopped, reopen the writer",
            )),
        }
    }

    fn stop(&mut self) -> Result<(), LokiApiError> {
        if let Some(handle) = self.thread.take() {
            self.stopping.store(true, Ordering::Release);
            // A full channel already has a wake pending. Either way the
            // worker observes stopping before its next indefinite wait.
            let _ = self.wake.try_send(());
            handle
                .join()
                .map_err(|_| LokiApiError::internal("view refresh worker panicked"))?;
        }
        Ok(())
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}

impl DurableTelemetryStore {
    pub(crate) fn resume_refreshes(&self) -> Result<(), LokiApiError> {
        if !self.is_read_only()
            && let Some(storage) = &self.service.projections
            && storage.views.has_refreshes()?
        {
            self.wake_refreshes()?;
        }
        Ok(())
    }

    pub(crate) fn stop_refreshes(&self) -> Result<(), LokiApiError> {
        if let Some(mut worker) = self
            .refresh
            .lock()
            .map_err(|_| LokiApiError::internal("refresh lock poisoned"))?
            .take()
        {
            worker.stop()?;
        }
        Ok(())
    }

    fn wake_refreshes(&self) -> Result<(), LokiApiError> {
        let mut worker = self
            .refresh
            .lock()
            .map_err(|_| LokiApiError::internal("refresh lock poisoned"))?;
        if let Some(worker) = worker.as_ref() {
            worker.wake()?;
        } else {
            *worker = Some(Worker::start(self)?);
        }
        Ok(())
    }

    /// Create a scheduled full SELECT. Unless EMPTY, an initial refresh is
    /// requested immediately. Use `wait_materialized_view` to await its result.
    pub fn create_refreshable_view<S: Clone + Into<ViewSource>>(
        &self,
        tenant: &str,
        view: &MaterializedView<S>,
        schedule: &RefreshSchedule,
        if_not_exists: bool,
    ) -> Result<bool, LokiApiError> {
        self.projection_writer()?
            .create_scheduled(tenant, view, schedule, if_not_exists, || {
                self.wake_refreshes()
            })
    }

    /// Request an immediate refresh. Duplicate queued requests coalesce.
    /// APPEND repeats the entire SELECT, including any earlier selected prefix.
    pub fn refresh_materialized_view(&self, tenant: &str, name: &str) -> Result<(), LokiApiError> {
        self.projection_writer()?
            .views
            .request_refresh(tenant, name)?;
        self.wake_refreshes()
    }

    /// Wait for a queued or running refresh, returning the last selected
    /// generation. An idle view reports its most recent result immediately.
    pub fn wait_materialized_view(
        &self,
        tenant: &str,
        name: &str,
    ) -> Result<ProjectionVersion, LokiApiError> {
        self.projection_writer()?.views.wait_refresh(tenant, name)
    }

    /// Cancel a running refresh before the final selection. Already published
    /// APPEND groups remain. Returns false when idle or during final selection.
    pub fn cancel_materialized_view(&self, tenant: &str, name: &str) -> Result<bool, LokiApiError> {
        self.projection_writer()?.views.cancel_refresh(tenant, name)
    }

    /// Install a new interval, dependency list and retry policy. The current
    /// data, APPEND mode and declared output schema stay unchanged.
    pub fn modify_materialized_view_refresh(
        &self,
        tenant: &str,
        name: &str,
        schedule: &RefreshSchedule,
    ) -> Result<(), LokiApiError> {
        self.projection_writer()?
            .modify_refresh(tenant, name, schedule, || self.wake_refreshes())
    }

    /// Temporarily disable scheduling and cancel a running refresh before
    /// final selection. False means the schedule was already disabled.
    pub fn stop_materialized_view(&self, tenant: &str, name: &str) -> Result<bool, LokiApiError> {
        self.projection_writer()?
            .views
            .set_refresh_enabled(tenant, name, false)
    }

    /// Re-enable periodic work. Only overdue or explicitly queued work can
    /// start immediately. False means the schedule was already enabled.
    pub fn start_materialized_view(&self, tenant: &str, name: &str) -> Result<bool, LokiApiError> {
        let changed = self
            .projection_writer()?
            .views
            .set_refresh_enabled(tenant, name, true)?;
        if changed {
            self.wake_refreshes()?;
        }
        Ok(changed)
    }

    /// Inspect this tenant's scheduled views using the same bounded query
    /// as SELECT from system.view_refreshes. Detached readers see recovered
    /// state, without live owner progress.
    pub fn view_refreshes(
        &self,
        tenant: &str,
        query: &crate::ProjectionQuery,
    ) -> Result<crate::ProjectionResult, LokiApiError> {
        let (storage, detached) = self.projection_reader()?;
        storage.view_refreshes(tenant, query, detached)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;

    #[test]
    fn idle_wake_survives_consumed_thread_park_token() {
        let stopping = Arc::new(AtomicBool::new(false));
        let worker_stop = Arc::clone(&stopping);
        let (wake, waiting) = mpsc::sync_channel(1);
        let (proceed, proceed_rx) = mpsc::sync_channel(1);
        let (done, done_rx) = mpsc::sync_channel(1);
        let handle = thread::spawn(move || {
            proceed_rx.recv().expect("proceed notification");
            // Simulate blocking work inside run_refresh consuming an unrelated
            // thread unpark token before the scheduler's idle wait.
            thread::current().unpark();
            thread::park();
            let woke = wait_for_wake(&worker_stop, &waiting, None);
            let coalesced = matches!(waiting.try_recv(), Err(mpsc::TryRecvError::Empty));
            done.send((woke, coalesced)).expect("idle result");
        });
        let recovery_thread = handle.thread().clone();
        let mut worker = Worker {
            stopping,
            wake,
            thread: Some(handle),
        };
        worker.wake().expect("first scheduler wake");
        worker.wake().expect("coalesced scheduler wake");
        proceed.send(()).expect("proceed after wake");
        let result = done_rx.recv_timeout(Duration::from_secs(5));
        if result.is_err() {
            worker.stopping.store(true, Ordering::Release);
            let _ = worker.wake.try_send(());
            recovery_thread.unpark();
        }
        worker.stop().expect("worker completed");
        assert_eq!(result.expect("scheduler wake was retained"), (true, true));
    }

    #[test]
    fn timed_wake_timeout_stop_and_disconnect() {
        let (timed_wake, timed_waiting) = mpsc::sync_channel(1);
        let (ready, ready_rx) = mpsc::sync_channel(0);
        let (done, done_rx) = mpsc::sync_channel(1);
        let timed = thread::spawn(move || {
            let stopping = AtomicBool::new(false);
            ready.send(()).expect("timed worker ready");
            done.send(wait_for_wake(
                &stopping,
                &timed_waiting,
                Some(Duration::from_secs(60)),
            ))
            .expect("timed result");
        });
        ready_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("timed worker ready");
        timed_wake.try_send(()).expect("queued timed wake");
        let result = done_rx.recv_timeout(Duration::from_secs(5));
        if result.is_err() {
            let _ = timed_wake.try_send(());
            timed.thread().unpark();
        }
        timed.join().expect("timed worker completed");
        assert!(result.expect("timed wake completed"));

        let stopping = AtomicBool::new(false);
        let (wake, waiting) = mpsc::sync_channel(1);
        assert!(wait_for_wake(&stopping, &waiting, Some(Duration::ZERO)));
        stopping.store(true, Ordering::Release);
        assert!(!wait_for_wake(&stopping, &waiting, None));
        drop(wake);
        assert!(!wait_for_wake(&AtomicBool::new(false), &waiting, None));
    }

    #[test]
    fn stop_joins_in_flight_worker_before_idle_wait() {
        let stopping = Arc::new(AtomicBool::new(false));
        let worker_stop = Arc::clone(&stopping);
        let (wake, waiting) = mpsc::sync_channel(1);
        let recovery_wake = wake.clone();
        let release_stop = Arc::clone(&stopping);
        let (entered, entered_rx) = mpsc::sync_channel(1);
        let (proceed, proceed_rx) = mpsc::sync_channel(1);
        let (done, done_rx) = mpsc::sync_channel(1);
        let handle = thread::spawn(move || {
            // The refresh is still in flight when stop begins. Its unrelated
            // blocking work has already consumed the native park token.
            thread::current().unpark();
            thread::park();
            entered.send(()).expect("refresh in flight");
            proceed_rx.recv().expect("finish in-flight refresh");
            done.send(wait_for_wake(&worker_stop, &waiting, None))
                .expect("stop result");
        });
        let mut worker = Worker {
            stopping,
            wake,
            thread: Some(handle),
        };
        entered_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("refresh is in flight");
        let releaser = thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(5);
            while !release_stop.load(Ordering::Acquire) && Instant::now() < deadline {
                thread::yield_now();
            }
            let observed_stop = release_stop.load(Ordering::Acquire);
            if !observed_stop {
                let _ = recovery_wake.try_send(());
            }
            proceed.send(()).expect("finish refresh");
            observed_stop
        });
        worker.stop().expect("stop joins in-flight worker");
        assert!(releaser.join().expect("in-flight refresh released"));
        assert!(
            !done_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("worker skipped idle wait after stop")
        );
    }
}
