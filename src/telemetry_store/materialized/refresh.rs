//! One sleeping scheduler per writer, created only for scheduled views.
//! The worker owns a handle to the same store state. The owner joins it
//! before releasing the directory lease or completing an embedded drain.

use super::*;
use crate::{ProjectionVersion, RefreshSchedule, ViewSource};
use std::sync::atomic::AtomicBool;
use std::thread::{self, JoinHandle};
use std::time::{SystemTime, UNIX_EPOCH};

pub(in crate::telemetry_store) struct Worker {
    stopping: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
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
                    // unpark keeps one permit, including notifications between
                    // comparing deadlines and actually falling asleep.
                    match next {
                        Ok(Some(0)) => continue,
                        Ok(Some(at)) => {
                            let now = SystemTime::now()
                                .duration_since(UNIX_EPOCH)
                                .unwrap_or_default();
                            let delay = Duration::from_millis(at).saturating_sub(now);
                            thread::park_timeout(delay.min(Duration::from_secs(60)));
                        }
                        Ok(None) => thread::park(),
                        // An ambiguous DDL may need another directory read.
                        // SELECT failures already settle their own tasks.
                        // Bound retries so an outage also releases existing
                        // WAIT callers. Shutdown interrupts the park.
                        Err(error) if error.is_backend_unavailable() && retries < 6 => {
                            thread::park_timeout(Duration::from_millis(100 << retries));
                            retries += 1;
                        }
                        Err(error) => {
                            eprintln!("view refresh scheduler failed: {error}");
                            break;
                        }
                    }
                }
            })
            .map_err(|error| {
                LokiApiError::configuration(format!("cannot start view refresh worker: {error}"))
            })?;
        Ok(Self {
            stopping,
            thread: Some(handle),
        })
    }

    fn wake(&self) -> Result<(), LokiApiError> {
        let Some(handle) = self
            .thread
            .as_ref()
            .filter(|thread| !self.stopping.load(Ordering::Acquire) && !thread.is_finished())
        else {
            return Err(LokiApiError::backend_unavailable(
                "refresh scheduler stopped, reopen the writer",
            ));
        };
        handle.thread().unpark();
        Ok(())
    }

    fn stop(&mut self) -> Result<(), LokiApiError> {
        if let Some(handle) = self.thread.take() {
            self.stopping.store(true, Ordering::Release);
            handle.thread().unpark();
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
