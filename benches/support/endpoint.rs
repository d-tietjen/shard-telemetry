//! Only the object operations used by this fixture, on an ephemeral loopback listener.
//! The real writer, S3 client and reader run unchanged. No listing or multipart.
use std::{
    collections::BTreeMap,
    net::TcpListener,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc,
    },
    time::{Duration, Instant},
};

use axum::{
    Router,
    body::{Body, Bytes, to_bytes},
    extract::{Request, State},
    http::{HeaderMap, Method, StatusCode},
    response::Response,
};
use serde::Serialize;
use shard_telemetry::S3ObjectStoreConfig;
use tokio::sync::{Notify, Semaphore};

use super::Result;

#[derive(Default)]
pub(super) struct Behavior {
    pub retry: bool,
    pub hold_upload: bool,
    pub upload_delay: Duration,
}

const LIMIT: usize = 32 << 20;
const CONNECTIONS: u32 = 8;
const META: &str = "x-amz-meta-shard-telemetry-blake3";

#[derive(Clone, Copy, Default, Serialize)]
pub(super) struct Traffic {
    pub requests: usize,
    pub puts: usize,
    pub gets: usize,
    pub ranges: usize,
    pub heads: usize,
    pub deletes: usize,
    pub retries: usize,
    pub put_bytes: usize,
    pub get_bytes: usize,
    pub payload_puts: usize,
    pub payload_bytes: usize,
    #[serde(skip)]
    pub payload_gets: usize,
    #[serde(skip)]
    pub fences: usize,
    pub selections: usize,
    pub failed_bytes: usize,
    pub stored_bytes: usize,
    pub peak_stored_bytes: usize,
}

struct Item {
    bytes: Bytes,
    etag: String,
    digest: String,
}

#[derive(Default)]
struct Data {
    files: BTreeMap<String, Item>,
    traffic: Traffic,
    selection: Option<Instant>,
    retry: Option<(String, Bytes)>,
    failure: Option<&'static str>,
}

pub(super) struct Backend {
    data: Mutex<Data>,
    permits: Semaphore,
    behavior: Behavior,
    pub hold_next_get: AtomicBool,
    pub hold_before_select: AtomicBool,
    pub delay_selection: AtomicUsize,
    pub hold_after_select: AtomicBool,
    pub hide_current: AtomicBool,
    pub fail_fence: AtomicUsize,
    pub fail_upload: AtomicBool,
    // Test controls for committed writes whose response is lost. These
    // stay off for every benchmark.
    pub lose_next_selection: AtomicBool,
    pub disconnect_after_selection: AtomicBool,
    pub offline: AtomicBool,
    notice: mpsc::SyncSender<()>,
    pub release: Notify,
}

impl Backend {
    async fn rendezvous(&self) -> std::result::Result<(), &'static str> {
        self.notice.try_send(()).map_err(|_| "fixture rendezvous")?;
        tokio::time::timeout(Duration::from_secs(10), self.release.notified())
            .await
            .map_err(|_| "fixture gate timeout")?;
        Ok(())
    }

    // A client dropping its body may finish before the loopback handler sees
    // the close. Drain only the fixture work already in flight.
    #[allow(dead_code)]
    pub async fn idle(&self) -> Result<()> {
        let _permit = tokio::time::timeout(
            Duration::from_secs(10),
            self.permits.acquire_many(CONNECTIONS),
        )
        .await??;
        Ok(())
    }

    // Rewrite an isolated test fixture with consistent transport metadata.
    // Recovery must reject the contradictory catalog, not just a torn body.
    #[cfg(test)]
    #[allow(dead_code)]
    pub fn rewrite_current(&self, edit: impl Fn(&mut serde_json::Value)) -> Result<()> {
        let mut data = self.data.lock().expect("fixture state");
        for (key, item) in &mut data.files {
            if leaf(key) != "CURRENT" {
                continue;
            }
            let mut pointer: serde_json::Value = serde_json::from_slice(&item.bytes)?;
            edit(&mut pointer);
            item.bytes = serde_json::to_vec(&pointer)?.into();
            item.digest = blake3::hash(&item.bytes).to_hex().to_string();
            item.etag = format!("\"{}\"", item.digest);
        }
        data.traffic.stored_bytes = data.files.values().map(|item| item.bytes.len()).sum();
        Ok(())
    }

    pub fn snapshot(&self) -> Result<(Traffic, Option<Instant>)> {
        let data = self.data.lock().expect("fixture state");
        if let Some(error) = data.failure {
            return Err(error.into());
        }
        if data.retry.is_some() {
            return Err("the failed payload was never retried".into());
        }
        Ok((data.traffic, data.selection))
    }

    pub fn bodies(&self) -> Result<(String, Bytes, Bytes)> {
        let data = self.data.lock().expect("fixture state");
        let body = |part: &str| {
            data.files
                .iter()
                .filter(|(name, _)| leaf(name).starts_with(part))
                .max_by_key(|(_, item)| item.bytes.len())
                .map(|(key, v)| (key, v.bytes.clone()))
                .ok_or("missing selected artifact")
        };
        let (key, bytes) = body("payload-")?;
        let relative = key
            .strip_prefix("/benchmark/fixture/")
            .ok_or("wrong prefix")?;
        Ok((relative.to_owned(), bytes, body("CURRENT")?.1))
    }
}

pub(super) struct Server {
    pub config: S3ObjectStoreConfig,
    pub backend: Arc<Backend>,
    pub waiting: mpsc::Receiver<()>,
    _runtime: tokio::runtime::Runtime,
}

impl Server {
    pub fn start(behavior: Behavior) -> Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let addr = listener.local_addr()?;
        listener.set_nonblocking(true)?;
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()?;
        let (notice, waiting) = mpsc::sync_channel(1);
        let backend = Arc::new(Backend {
            data: Mutex::default(),
            permits: Semaphore::new(CONNECTIONS as usize),
            behavior,
            hold_next_get: AtomicBool::new(false),
            hold_before_select: AtomicBool::new(false),
            delay_selection: AtomicUsize::new(0),
            hold_after_select: AtomicBool::new(false),
            hide_current: AtomicBool::new(false),
            fail_fence: AtomicUsize::new(0),
            fail_upload: AtomicBool::new(false),
            lose_next_selection: AtomicBool::new(false),
            disconnect_after_selection: AtomicBool::new(false),
            offline: AtomicBool::new(false),
            notice,
            release: Notify::new(),
        });
        let app = Router::new()
            .fallback(handle)
            .with_state(Arc::clone(&backend));
        let listener = {
            let _enter = runtime.enter();
            tokio::net::TcpListener::from_std(listener)?
        };
        runtime.spawn(async move { axum::serve(listener, app).await });
        Ok(Self {
            config: S3ObjectStoreConfig {
                bucket: "benchmark".into(),
                prefix: "fixture".into(),
                endpoint: Some(format!("http://{addr}")),
                region: Some("us-east-1".into()),
                allow_http: true,
                virtual_hosted_style: false,
            },
            backend,
            waiting,
            _runtime: runtime,
        })
    }
}

fn leaf(path: &str) -> &str {
    path.rsplit('/').next().unwrap_or_default()
}

fn status(code: StatusCode) -> Response {
    let mut response = Response::new(Body::empty());
    *response.status_mut() = code;
    response
}

async fn handle(State(server): State<Arc<Backend>>, request: Request) -> Response {
    match request_inner(&server, request).await {
        Ok(response) => response,
        Err(error) => {
            server.data.lock().expect("fixture state").failure = Some(error);
            status(StatusCode::BAD_REQUEST)
        }
    }
}

async fn request_inner(
    server: &Backend,
    request: Request,
) -> std::result::Result<Response, &'static str> {
    let _permit = server
        .permits
        .try_acquire()
        .map_err(|_| "fixture concurrency cap")?;
    let (parts, body) = request.into_parts();
    let key = parts.uri.path();
    let batch_delete =
        parts.method == Method::POST && key == "/benchmark" && parts.uri.query() == Some("delete");
    if !batch_delete
        && (!key.starts_with("/benchmark/fixture/")
            || key.len() > 1024
            || parts.uri.query().is_some())
    {
        return Err("unexpected object path or operation");
    }
    let body = to_bytes(body, if batch_delete { 128 << 10 } else { 8 << 20 })
        .await
        .map_err(|_| "fixture body limit")?;
    let method = parts.method;
    let payload = method == Method::PUT && leaf(key).starts_with("payload-");
    let current = method == Method::PUT && leaf(key) == "CURRENT";
    let fence = current
        && memchr::memmem::find(&body, br#""object_writer":"#).is_some()
        && memchr::memmem::find(&body, br#""fence":"#).is_some();
    let selection = current && !fence;
    let first_payload = {
        let mut data = server.data.lock().expect("fixture state");
        data.traffic.requests += 1;
        if data.traffic.requests > 8192 {
            return Err("fixture request cap");
        }
        if server.offline.load(Ordering::Acquire) {
            return Ok(status(StatusCode::SERVICE_UNAVAILABLE));
        }
        if method == Method::HEAD
            && leaf(key) == "CURRENT"
            && server.hide_current.swap(false, Ordering::AcqRel)
        {
            return Ok(status(StatusCode::NOT_FOUND));
        }
        if fence
            && server
                .fail_fence
                .compare_exchange(
                    data.traffic.fences + 1,
                    0,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )
                .is_ok()
        {
            return Ok(status(StatusCode::SERVICE_UNAVAILABLE));
        }
        if batch_delete {
            return data.delete_batch(&body);
        }
        // Charge arrival even if cancellation drops the future at the gate.
        if method == Method::GET {
            data.traffic.gets += 1;
            if leaf(key).starts_with("payload-") {
                data.traffic.payload_gets += 1;
            }
        }
        if method == Method::PUT {
            data.traffic.puts += 1;
            data.traffic.put_bytes += body.len();
        }
        if payload {
            data.traffic.payload_puts += 1;
            if server.fail_upload.swap(false, Ordering::AcqRel) {
                return Ok(status(StatusCode::SERVICE_UNAVAILABLE));
            }
            if server.behavior.retry && data.traffic.payload_puts == 1 {
                data.traffic.failed_bytes += body.len();
                data.retry = Some((key.to_owned(), body));
                return Ok(status(StatusCode::SERVICE_UNAVAILABLE));
            }
            if let Some((path, previous)) = data.retry.take() {
                if path != key || body != previous {
                    return Err("payload or key changed across retry");
                }
                data.traffic.retries += 1;
            }
        }
        payload && data.traffic.payload_puts == 1
    };
    if (first_payload && server.behavior.hold_upload)
        || (method == Method::GET && server.hold_next_get.swap(false, Ordering::AcqRel))
    {
        server.rendezvous().await?;
    }
    if first_payload && !server.behavior.upload_delay.is_zero() {
        tokio::time::sleep(server.behavior.upload_delay).await;
    }
    match method {
        Method::PUT => {
            if selection
                && server
                    .delay_selection
                    .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_sub(1))
                    == Ok(1)
            {
                server.rendezvous().await?;
            }
            if selection && server.hold_before_select.swap(false, Ordering::AcqRel) {
                server.rendezvous().await?;
                return Ok(status(StatusCode::SERVICE_UNAVAILABLE));
            }
            let response = server.data.lock().expect("fixture state").put(
                key,
                &parts.headers,
                body,
                payload,
                fence,
            )?;
            if selection
                && response.status().is_success()
                && server.hold_after_select.swap(false, Ordering::AcqRel)
            {
                server.rendezvous().await?;
            }
            if selection
                && response.status().is_success()
                && server.lose_next_selection.swap(false, Ordering::AcqRel)
            {
                if server.disconnect_after_selection.load(Ordering::Acquire) {
                    server.offline.store(true, Ordering::Release);
                }
                return Ok(status(StatusCode::SERVICE_UNAVAILABLE));
            }
            Ok(response)
        }
        Method::HEAD | Method::GET => server.data.lock().expect("fixture state").get(
            key,
            &parts.headers,
            method == Method::HEAD,
        ),
        Method::DELETE => {
            let mut data = server.data.lock().expect("fixture state");
            data.traffic.deletes += 1;
            if let Some(removed) = data.files.remove(key) {
                data.traffic.stored_bytes -= removed.bytes.len();
            }
            Ok(status(StatusCode::NO_CONTENT))
        }
        _ => Err("unsupported fixture operation"),
    }
}

type Reply = std::result::Result<Response, &'static str>;
impl Data {
    // The materialized-view writer retires staging objects in a single
    // DeleteObjects request. Count one operation regardless of key count.
    fn delete_batch(&mut self, body: &[u8]) -> Reply {
        #[derive(serde::Deserialize)]
        struct Batch {
            #[serde(rename = "Object")]
            objects: Vec<Object>,
        }
        #[derive(serde::Deserialize)]
        struct Object {
            #[serde(rename = "Key")]
            key: String,
        }
        let batch: Batch = quick_xml::de::from_reader(body).map_err(|_| "invalid delete batch")?;
        if batch.objects.is_empty()
            || batch.objects.len() > 1000
            || batch.objects.iter().any(|v| {
                !v.key.starts_with("fixture/")
                    || v.key.len() > 1000
                    || !v
                        .key
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"-/_.".contains(&b))
            })
        {
            return Err("invalid fixture deletion");
        }
        self.traffic.deletes += 1;
        let mut xml = String::from("<DeleteResult>");
        for object in batch.objects {
            if let Some(item) = self.files.remove(&format!("/benchmark/{}", object.key)) {
                self.traffic.stored_bytes -= item.bytes.len();
            }
            xml.push_str("<Deleted><Key>");
            xml.push_str(&object.key);
            xml.push_str("</Key></Deleted>");
        }
        xml.push_str("</DeleteResult>");
        Ok(Response::new(Body::from(xml)))
    }

    fn put(
        &mut self,
        key: &str,
        headers: &HeaderMap,
        bytes: Bytes,
        payload: bool,
        fence: bool,
    ) -> Reply {
        let existing = self.files.get(key);
        if headers.get("if-none-match").is_some_and(|h| h == "*") {
            if existing.is_some() {
                return Ok(status(StatusCode::PRECONDITION_FAILED));
            }
        } else if let Some(tag) = headers.get("if-match") {
            if existing.is_none_or(|v| tag != v.etag.as_str()) {
                return Ok(status(StatusCode::PRECONDITION_FAILED));
            }
        } else {
            return Err("expected conditional write");
        }
        let digest = blake3::hash(&bytes).to_hex().to_string();
        if headers.get(META).is_none_or(|h| h != digest.as_str()) {
            return Err("payload digest mismatch");
        }
        let stored =
            self.traffic.stored_bytes - existing.map_or(0, |f| f.bytes.len()) + bytes.len();
        if stored > LIMIT || (existing.is_none() && self.files.len() >= 2048) {
            return Err("fixture object budget");
        }
        self.traffic.stored_bytes = stored;
        self.traffic.peak_stored_bytes = self.traffic.peak_stored_bytes.max(stored);
        if payload {
            self.traffic.payload_bytes += bytes.len();
        }
        if fence {
            self.traffic.fences += 1;
        } else if leaf(key) == "CURRENT" {
            self.traffic.selections += 1;
            self.selection = Some(Instant::now());
        }
        let etag = format!("\"{digest}\"");
        let response = Response::builder()
            .header("etag", &etag)
            .body(Body::empty())
            .map_err(|_| "fixture etag")?;
        self.files.insert(
            key.into(),
            Item {
                bytes,
                etag,
                digest,
            },
        );
        Ok(response)
    }

    fn get(&mut self, key: &str, headers: &HeaderMap, head: bool) -> Reply {
        if head {
            self.traffic.heads += 1;
        }
        let Some(item) = self.files.get(key) else {
            return Ok(status(StatusCode::NOT_FOUND));
        };
        if headers
            .get("if-match")
            .is_some_and(|tag| tag != item.etag.as_str())
        {
            return Ok(status(StatusCode::PRECONDITION_FAILED));
        }
        let mut builder = Response::builder()
            .header("etag", &item.etag)
            .header("last-modified", "Wed, 21 Oct 2015 07:28:00 GMT")
            .header(META, &item.digest);
        let len = item.bytes.len();
        let bytes = if let Some(range) = headers.get("range") {
            self.traffic.ranges += 1;
            let (from, to) = range
                .to_str()
                .ok()
                .and_then(|v| v.strip_prefix("bytes="))
                .and_then(|v| v.split_once('-'))
                .ok_or("invalid byte range")?;
            let start: usize = from.parse().map_err(|_| "invalid start")?;
            let last: usize = to.parse().map_err(|_| "invalid end")?;
            if last < start || last >= len {
                return Err("range outside object");
            }
            builder = builder
                .status(206)
                .header("content-range", format!("bytes {start}-{last}/{len}"));
            item.bytes.slice(start..=last)
        } else {
            item.bytes.clone()
        };
        if !head {
            self.traffic.get_bytes += bytes.len();
        }
        builder
            .header("content-length", bytes.len())
            .body(if head {
                Body::empty()
            } else {
                Body::from(bytes)
            })
            .map_err(|_| "invalid response metadata")
    }
}
