//! Only the object operations used by this fixture, on an ephemeral loopback listener.
//! The real writer, S3 client and reader run unchanged. No listing or multipart.
use std::{
    collections::BTreeMap,
    net::TcpListener,
    sync::{Arc, Mutex, mpsc},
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

use super::{Case, Result};

const LIMIT: usize = 32 << 20;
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
    failure: Option<&'static str>,
}

pub(super) struct Backend {
    data: Mutex<Data>,
    permits: Semaphore,
    case: Case,
    delay: Duration,
    notice: mpsc::SyncSender<()>,
    pub release: Notify,
}

impl Backend {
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

    pub fn bodies(&self) -> Result<(Bytes, Bytes)> {
        let data = self.data.lock().expect("fixture state");
        let body = |part: &str| {
            data.files
                .iter()
                .find(|(name, _)| leaf(name).starts_with(part))
                .map(|(_, v)| v.bytes.clone())
                .ok_or("missing selected artifact")
        };
        Ok((body("payload-")?, body("CURRENT")?))
    }
}

pub(super) struct Server {
    pub config: S3ObjectStoreConfig,
    pub backend: Arc<Backend>,
    pub waiting: mpsc::Receiver<()>,
    _runtime: tokio::runtime::Runtime,
}

impl Server {
    pub fn start(case: Case, delay_ms: u64) -> Result<Self> {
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
            permits: Semaphore::new(8),
            case,
            delay: Duration::from_millis(delay_ms),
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
    if !key.starts_with("/benchmark/fixture/") || key.len() > 1024 || parts.uri.query().is_some() {
        return Err("unexpected object path or operation");
    }
    let body = to_bytes(body, 8 << 20)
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
        if method == Method::PUT {
            data.traffic.puts += 1;
            data.traffic.put_bytes += body.len();
        }
        if payload {
            data.traffic.payload_puts += 1;
            if server.case == Case::Retry && data.traffic.payload_puts == 1 {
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
    if first_payload && server.case.overlaps() {
        server
            .notice
            .try_send(())
            .map_err(|_| "maintenance rendezvous")?;
        tokio::time::timeout(Duration::from_secs(10), server.release.notified())
            .await
            .map_err(|_| "maintenance gate timeout")?;
    }
    if first_payload
        && (server.case.overlaps() || matches!(server.case, Case::Delayed | Case::Serial))
    {
        tokio::time::sleep(server.delay).await;
    }
    let mut data = server.data.lock().expect("fixture state");
    match method {
        Method::PUT => data.put(key, &parts.headers, body, payload),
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
        } else {
            self.traffic.gets += 1;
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
