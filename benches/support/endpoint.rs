//! Only the object operations used by this fixture, on an ephemeral loopback listener.
//! The real writer, S3 client and reader run unchanged. No listing or multipart.
use std::{
    collections::BTreeMap,
    net::TcpListener,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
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
    deferred_selection: Option<(String, HeaderMap, Bytes)>,
    deferred_control: Option<(String, HeaderMap, Bytes)>,
    deferred_payload: Option<(String, HeaderMap, Bytes)>,
    failure: Option<&'static str>,
}

pub(super) struct Backend {
    data: Mutex<Data>,
    permits: Semaphore,
    behavior: Behavior,
    pub hold_next_get: AtomicBool,
    pub pause_uploads: AtomicBool,
    // Test controls for committed writes whose response is lost. These
    // stay off for every benchmark.
    pub lose_next_selection: AtomicBool,
    pub defer_next_selection: AtomicBool,
    pub defer_next_control: AtomicBool,
    pub defer_next_payload: AtomicBool,
    pub disconnect_after_selection: AtomicBool,
    pub offline: AtomicBool,
    notice: mpsc::SyncSender<()>,
    pub release: Notify,
}

impl Backend {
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

    #[allow(dead_code, reason = "used only by tests/object_writer.rs")]
    pub fn deliver_deferred_selection(&self, wins: bool) -> Result<()> {
        let mut data = self.data.lock().expect("fixture state");
        let (key, headers, bytes) = data
            .deferred_selection
            .take()
            .ok_or("missing deferred selection")?;
        let response = data.put(&key, &headers, bytes, false)?;
        assert_eq!(
            response.status(),
            if wins {
                StatusCode::OK
            } else {
                StatusCode::PRECONDITION_FAILED
            }
        );
        Ok(())
    }

    #[allow(dead_code, reason = "used only by tests/object_writer.rs")]
    pub fn deliver_after_retirement(&self) -> Result<()> {
        let mut data = self.data.lock().expect("fixture state");
        let (key, headers, bytes) = data
            .deferred_control
            .take()
            .ok_or("missing deferred page")?;
        let prefix = key.split_once("/pages/").ok_or("missing transaction")?.0;
        let journal = format!("{prefix}/UNSETTLED");
        let marker: serde_json::Value =
            serde_json::from_slice(&data.files.get(&journal).ok_or("missing ownership")?.bytes)?;
        let relative = key.strip_prefix("/benchmark/fixture/").ok_or("prefix")?;
        assert!(
            marker["owned_objects"]
                .as_array()
                .ok_or("owned objects")?
                .iter()
                .any(|v| v == relative)
        );
        // Advance the fixture beyond the page's retirement grace and GC.
        let previous = data.files.remove(&key).ok_or("retry never selected")?;
        assert_eq!(previous.bytes, bytes);
        data.traffic.stored_bytes -= previous.bytes.len();
        assert!(
            data.put(&key, &headers, bytes, false)?
                .status()
                .is_success()
        );
        assert!(data.files.contains_key(&journal));
        Ok(())
    }

    #[allow(dead_code, reason = "used only by tests/object_writer.rs")]
    pub fn deliver_deferred_payload(&self) -> Result<()> {
        let mut data = self.data.lock().expect("fixture state");
        let (key, headers, bytes) = data
            .deferred_payload
            .take()
            .ok_or("missing deferred upload")?;
        let prefix = key.split_once("/groups/").ok_or("missing transaction")?.0;
        let journal = data
            .files
            .get(&format!("{prefix}/UNSETTLED"))
            .ok_or("lost upload ownership")?;
        let marker: serde_json::Value = serde_json::from_slice(&journal.bytes)?;
        let relative = key.strip_prefix("/benchmark/fixture/").ok_or("prefix")?;
        assert!(
            marker["owned_objects"]
                .as_array()
                .ok_or("owned objects")?
                .iter()
                .any(|value| value == relative)
        );
        assert!(data.put(&key, &headers, bytes, true)?.status().is_success());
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
            pause_uploads: AtomicBool::new(false),
            lose_next_selection: AtomicBool::new(false),
            defer_next_selection: AtomicBool::new(false),
            defer_next_control: AtomicBool::new(false),
            defer_next_payload: AtomicBool::new(false),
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
    let first_payload = {
        let mut data = server.data.lock().expect("fixture state");
        data.traffic.requests += 1;
        if data.traffic.requests > 8192 {
            return Err("fixture request cap");
        }
        if server.offline.load(Ordering::Acquire) {
            return Ok(status(StatusCode::SERVICE_UNAVAILABLE));
        }
        if batch_delete {
            return data.delete_batch(&body);
        }
        // Charge arrival even if cancellation drops the future at the gate.
        if method == Method::GET {
            data.traffic.gets += 1;
        }
        if method == Method::PUT {
            data.traffic.puts += 1;
            data.traffic.put_bytes += body.len();
        }
        if method == Method::PUT
            && leaf(key) == "CURRENT"
            && server.defer_next_selection.swap(false, Ordering::AcqRel)
        {
            data.deferred_selection = Some((key.to_owned(), parts.headers.clone(), body));
            server.offline.store(true, Ordering::Release);
            return Ok(status(StatusCode::SERVICE_UNAVAILABLE));
        }
        if method == Method::PUT
            && leaf(key).starts_with("page-")
            && server.defer_next_control.swap(false, Ordering::AcqRel)
        {
            data.deferred_control = Some((key.to_owned(), parts.headers.clone(), body));
            return Ok(status(StatusCode::SERVICE_UNAVAILABLE));
        }
        if payload {
            data.traffic.payload_puts += 1;
            if server.defer_next_payload.swap(false, Ordering::AcqRel) {
                data.deferred_payload = Some((key.to_owned(), parts.headers.clone(), body));
                server.offline.store(true, Ordering::Release);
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
        || (payload && server.pause_uploads.load(Ordering::Acquire))
        || (method == Method::GET && server.hold_next_get.swap(false, Ordering::AcqRel))
    {
        // Register before announcing arrival so a broadcast can release
        // several paused owners even before the last future is polled.
        let released = server.release.notified();
        server
            .notice
            .try_send(())
            .map_err(|_| "fixture rendezvous")?;
        tokio::time::timeout(Duration::from_secs(10), released)
            .await
            .map_err(|_| "fixture gate timeout")?;
    }
    if first_payload && !server.behavior.upload_delay.is_zero() {
        tokio::time::sleep(server.behavior.upload_delay).await;
    }
    let mut data = server.data.lock().expect("fixture state");
    match method {
        Method::PUT => {
            let response = data.put(key, &parts.headers, body, payload)?;
            if leaf(key) == "CURRENT"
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
        Method::HEAD | Method::GET => data.get(key, &parts.headers, method == Method::HEAD),
        Method::DELETE => {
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

    fn put(&mut self, key: &str, headers: &HeaderMap, bytes: Bytes, payload: bool) -> Reply {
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
        if leaf(key) == "CURRENT" {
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
