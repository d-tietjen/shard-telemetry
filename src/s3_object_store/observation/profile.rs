//! Optional companion to the unchanged client ledger. The opening thread binds
//! a recorder to one server. Only the existing read lease follows a scan onto
//! other threads. No process-wide current request or lookup by object name.

use super::*;
use serde_json::json;
use std::sync::atomic::{AtomicU64, Ordering};

mod cpu;
pub(crate) use cpu::{Scope, Stage, encoding, enter, frame, selected};

thread_local! {
    static OPENED: RefCell<Weak<Capture>> = const { RefCell::new(Weak::new()) };
}

pub(super) struct Profile {
    start: Instant,
    next: AtomicU64,
    active: AtomicU64,
}

impl Profile {
    pub(super) fn new() -> Self {
        Self {
            start: Instant::now(),
            next: AtomicU64::new(1),
            active: AtomicU64::new(0),
        }
    }

    fn now(&self) -> u64 {
        self.start.elapsed().as_nanos() as u64
    }
}

pub(super) fn register(capture: &Arc<Capture>) {
    OPENED.set(Arc::downgrade(capture));
}

/// Non-owning link between the opening thread and the HTTP router.
pub(crate) struct Observer(Weak<Capture>);

impl Observer {
    pub(crate) fn bind() -> Option<Self> {
        let weak = OPENED.take();
        weak.upgrade()?.profile.as_ref()?;
        Some(Self(weak))
    }

    pub(crate) fn mark(&self, phase: &'static str) {
        if let Some(capture) = self.0.upgrade() {
            capture.event(&json!({"kind":phase, "ns":capture.now()}));
        }
    }

    pub(crate) fn begin(&self) -> Option<Arc<Query>> {
        let capture = self.0.upgrade()?;
        let profile = capture.profile.as_ref()?;
        let id = profile.next.fetch_add(1, Ordering::Relaxed);
        let start = profile.now();
        capture.event(&json!({"kind":"query","id":id,"ns":start}));
        Some(Arc::new(Query {
            id,
            capture,
            cancelled: AtomicU64::new(0),
        }))
    }
}

impl Capture {
    fn now(&self) -> u64 {
        self.profile.as_ref().map_or(0, Profile::now)
    }

    fn event(&self, event: &impl Serialize) {
        if let Ok(mut slot) = self.output.lock()
            && let Some(out) = slot.as_mut()
            && let Some(file) = out.reads.as_mut()
            && write(file, event).is_err()
        {
            *slot = None;
        }
    }
}

pub(super) fn write(file: &mut BufWriter<File>, event: &impl Serialize) -> std::io::Result<()> {
    serde_json::to_writer(&mut *file, event)?;
    file.write_all(b"\n")
}

pub(crate) struct Query {
    id: u64,
    capture: Arc<Capture>,
    cancelled: AtomicU64,
}

impl std::fmt::Debug for Query {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Query")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

impl Query {
    pub(crate) fn status(&self, status: u16) {
        self.capture
            .event(&json!({"kind":"status","id":self.id,"ns":self.capture.now(),"status":status}));
    }

    pub(crate) fn abandon(&self, reason: &'static str) {
        let now = self.capture.now().max(1);
        if self
            .cancelled
            .compare_exchange(0, now, Ordering::Release, Ordering::Relaxed)
            .is_ok()
        {
            self.capture
                .event(&json!({"kind":"abandoned","id":self.id,"ns":now,"reason":reason}));
        }
    }
}

impl Drop for Query {
    fn drop(&mut self) {
        self.capture
            .event(&json!({"kind":"settled","id":self.id,"ns":self.capture.now()}));
    }
}

/// Dropping the HTTP body before its terminal poll abandons the response.
/// The work and query permit may still be held by a detached reader.
pub(crate) struct Response(pub(crate) Option<Arc<Query>>);

impl Drop for Response {
    fn drop(&mut self) {
        if let Some(query) = self.0.take() {
            query.abandon("disconnect");
        }
    }
}

#[derive(Clone)]
pub(in crate::s3_object_store) struct Dispatch {
    start: Instant,
    queued_ns: u64,
    running_ns: u64,
    query: Option<Arc<Query>>,
}

impl Dispatch {
    pub(in crate::s3_object_store) fn queued(
        capture: &Arc<Capture>,
        read: Option<&ReadAdmission>,
    ) -> Option<Self> {
        let start = capture.profile.as_ref()?.start;
        let queued_ns = start.elapsed().as_nanos() as u64;
        let current = ReadAdmission::current();
        let query = read
            .or(current.as_deref())
            .and_then(|r| r.profile.get())
            .filter(|q| Arc::ptr_eq(&q.capture, capture))
            .cloned();
        Some(Self {
            start,
            queued_ns,
            running_ns: 0,
            query,
        })
    }

    pub(super) fn running(mut self) -> Self {
        self.running_ns = self.start.elapsed().as_nanos() as u64;
        self
    }
}

tokio::task_local! {
    pub(super) static DISPATCH: Dispatch;
}

#[derive(Serialize)]
pub(super) struct Timing {
    #[serde(skip)]
    owner: Option<Arc<Query>>,
    id: u64,
    queued_ns: u64,
    running_ns: u64,
    issue_ns: u64,
    headers_ns: Option<u64>,
    first_ns: Option<u64>,
    body_end_ns: Option<u64>,
    end_ns: u64,
    http: Option<&'static str>,
    active_gets: u64,
    abandoned_bytes: u64,
}

impl Timing {
    pub(super) fn begin(capture: &Capture, op: Operation) -> Option<Self> {
        let profile = capture.profile.as_ref()?;
        let issue_ns = profile.now();
        let ctx = DISPATCH.try_with(Clone::clone).ok();
        let owner = ctx.as_ref().and_then(|d| d.query.clone());
        let active_gets = if matches!(op, Operation::Get) {
            profile.active.fetch_add(1, Ordering::Relaxed) + 1
        } else {
            0
        };
        Some(Self {
            id: owner.as_ref().map_or(0, |q| q.id),
            owner,
            queued_ns: ctx.as_ref().map_or(issue_ns, |d| d.queued_ns),
            running_ns: ctx.as_ref().map_or(issue_ns, |d| d.running_ns),
            issue_ns,
            headers_ns: None,
            first_ns: None,
            body_end_ns: None,
            end_ns: 0,
            http: None,
            active_gets,
            abandoned_bytes: 0,
        })
    }

    pub(super) fn headers(&mut self, capture: &Capture, version: axum::http::Version, empty: bool) {
        self.http = Some(match version {
            axum::http::Version::HTTP_11 => "1.1",
            axum::http::Version::HTTP_2 => "2",
            axum::http::Version::HTTP_3 => "3",
            _ => "other",
        });
        self.headers_ns = Some(capture.now());
        if empty {
            self.body_end_ns = self.headers_ns;
        }
    }

    pub(super) fn body(&mut self, capture: &Capture, bytes: usize, ended: bool) {
        if bytes != 0 {
            self.first_ns.get_or_insert_with(|| capture.now());
            if self
                .owner
                .as_ref()
                .is_some_and(|q| q.cancelled.load(Ordering::Acquire) != 0)
            {
                self.abandoned_bytes += bytes as u64;
            }
        }
        if ended {
            self.body_end_ns.get_or_insert_with(|| capture.now());
        }
    }

    pub(super) fn finish(&mut self, capture: &Capture) {
        self.end_ns = capture.now();
        if self.active_gets > 0
            && let Some(p) = &capture.profile
        {
            p.active.fetch_sub(1, Ordering::Relaxed);
        }
        // A final owner may emit the settlement event. Release before taking
        // the file lock, never from a destructor inside the critical section.
        self.owner = None;
    }
}
