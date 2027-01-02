//! Actual provider tests use an owned unsigned loopback endpoint, never process credentials.

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, channel};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use object_store::aws::{AmazonS3Builder, AmazonS3ConfigKey};
use object_store::{ClientConfigKey, ClientOptions, RetryConfig};
use shard_stream_core::{LogicalOffset, LogicalPartitionId, ShardId, TopicPartition};

use super::super::*;
use super::{ValidatedTransportLimits, apply_transport_limits};
use crate::{
    EvidenceAdmission, EvidenceBatchContext, EvidenceClock, EvidenceCompleteness,
    EvidenceEventIdentity, EvidenceExportLimits, EvidenceLossStatus, EvidenceOwner, OtlpLogEvent,
    PreparedEvidenceBatch, ProductionRuntime, ServiceLifecycle, SingleTenantConfig,
    TelemetryRecordRef, TelemetrySignal, prepare_log_envelope,
};

fn config() -> S3ObjectStoreConfig {
    S3ObjectStoreConfig {
        bucket: "bucket".into(),
        prefix: "writer".into(),
        region: Some("us-east-1".into()),
        endpoint: None,
        allow_http: false,
        virtual_hosted_style: false,
    }
}

fn limits() -> S3ObjectStoreTransportLimits {
    S3ObjectStoreTransportLimits {
        request_timeout_ms: 2_000,
        connect_timeout_ms: 500,
        retry_timeout_ms: 5_000,
        max_retries: 0,
    }
}

#[test]
fn explicit_transport_rejects_invalid_limits_before_client_or_runtime_creation() {
    for invalid in [
        S3ObjectStoreTransportLimits {
            request_timeout_ms: 0,
            ..limits()
        },
        S3ObjectStoreTransportLimits {
            connect_timeout_ms: 0,
            ..limits()
        },
        S3ObjectStoreTransportLimits {
            retry_timeout_ms: 0,
            ..limits()
        },
        S3ObjectStoreTransportLimits {
            connect_timeout_ms: limits().request_timeout_ms + 1,
            ..limits()
        },
        S3ObjectStoreTransportLimits {
            max_retries: usize::MAX,
            ..limits()
        },
    ] {
        assert!(matches!(
            S3ObjectStore::open_with_limits(config(), Some(1), invalid),
            Err(TelemetryError::InvalidConfiguration(_))
        ));
    }
    assert!(S3ObjectStore::open_with_limits(config(), Some(0), limits()).is_err());
    assert!(S3ObjectStore::open_with_limits(config(), Some(65), limits()).is_err());
    let widest = S3ObjectStoreTransportLimits {
        request_timeout_ms: u64::MAX,
        connect_timeout_ms: u64::MAX,
        retry_timeout_ms: u64::MAX,
        max_retries: usize::MAX - 1,
    };
    // Instant ranges differ by platform; compare against the actual monotonic range.
    let representable = Instant::now()
        .checked_add(Duration::from_millis(u64::MAX))
        .is_some();
    assert_eq!(ValidatedTransportLimits::new(widest).is_ok(), representable);
}

#[test]
fn explicit_transport_defaults_match_actual_provider_defaults() {
    let policy = S3ObjectStoreTransportLimits::default();
    let options = ClientOptions::new();
    assert_eq!(policy.request_timeout_ms, 30_000);
    assert_eq!(policy.connect_timeout_ms, 5_000);
    assert_eq!(
        options
            .get_config_value(&ClientConfigKey::Timeout)
            .as_deref(),
        Some("30s")
    );
    assert_eq!(
        options
            .get_config_value(&ClientConfigKey::ConnectTimeout)
            .as_deref(),
        Some("5s")
    );
    assert_eq!(policy.max_retries, RetryConfig::default().max_retries);
    assert_eq!(
        Duration::from_millis(policy.retry_timeout_ms),
        RetryConfig::default().retry_timeout
    );
}

#[test]
fn explicit_transport_preserves_other_real_builder_options_and_legacy_none_path() {
    let options = [
        (ClientConfigKey::ProxyUrl, "http://proxy.invalid:9000"),
        (ClientConfigKey::ProxyExcludes, "localhost,127.0.0.1"),
        (ClientConfigKey::AllowInvalidCertificates, "true"),
        (ClientConfigKey::NoSystemCertificates, "true"),
        (ClientConfigKey::UserAgent, "transport-policy-fixture"),
        (ClientConfigKey::ReadTimeout, "7s"),
        (ClientConfigKey::Timeout, "47s"),
        (ClientConfigKey::ConnectTimeout, "13s"),
    ];
    let builder = options.iter().fold(AmazonS3Builder::new(), |b, (k, v)| {
        b.with_config(AmazonS3ConfigKey::Client(*k), *v)
    });
    let legacy = apply_transport_limits(builder.clone(), None);
    for (key, _) in &options {
        let key = AmazonS3ConfigKey::Client(*key);
        assert_eq!(
            legacy.get_config_value(&key),
            builder.get_config_value(&key)
        );
    }
    let configured = apply_transport_limits(
        builder.clone(),
        Some(ValidatedTransportLimits::new(limits()).expect("finite policy")),
    );
    for (key, _) in &options[..6] {
        let key = AmazonS3ConfigKey::Client(*key);
        assert_eq!(
            configured.get_config_value(&key),
            builder.get_config_value(&key)
        );
    }
    assert_eq!(
        configured
            .get_config_value(&AmazonS3ConfigKey::Client(ClientConfigKey::Timeout))
            .as_deref(),
        Some("2000ms")
    );
    assert_eq!(
        configured
            .get_config_value(&AmazonS3ConfigKey::Client(ClientConfigKey::ConnectTimeout))
            .as_deref(),
        Some("500ms")
    );
}

#[path = "catalog_tests.rs"]
mod catalog_tests;
#[path = "sealed_tests.rs"]
mod sealed_tests;

#[derive(Clone, Copy)]
enum Behavior {
    Catalog(catalog_tests::Fixture),
    #[cfg(feature = "s3-client-observations")]
    Resume,
    ScanRange,
    Fail503,
    Immutable,
    Stall,
    LateManifest(Instant),
    FailMultipartPart,
    Multipart,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Request {
    method: String,
    path: String,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
}

struct Endpoint {
    url: String,
    fresh_catalog: bool,
    stopped: Arc<AtomicBool>,
    requests: Arc<Mutex<Vec<Request>>>,
    received: Receiver<()>,
    worker: Option<JoinHandle<Result<(), String>>>,
}

impl Endpoint {
    fn new(behavior: Behavior) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("owned loopback listener");
        let url = format!("http://{}", listener.local_addr().expect("owned address"));
        listener.set_nonblocking(true).expect("bounded accept loop");
        let stopped = Arc::new(AtomicBool::new(false));
        let requests = Arc::new(Mutex::new(Vec::new()));
        let (notice, received) = channel();
        let stop = stopped.clone();
        let captured = requests.clone();
        let worker = thread::spawn(move || {
            let mut objects = BTreeMap::<String, Request>::new();
            while !stop.load(Ordering::Acquire) {
                let mut stream = match listener.accept() {
                    Ok((stream, _)) => stream,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(2));
                        continue;
                    }
                    Err(error) => return Err(error.to_string()),
                };
                stream.set_nonblocking(false).map_err(|e| e.to_string())?;
                stream
                    .set_read_timeout(Some(Duration::from_secs(2)))
                    .map_err(|e| e.to_string())?;
                stream
                    .set_write_timeout(Some(Duration::from_secs(2)))
                    .map_err(|e| e.to_string())?;
                let request = read_request(&mut stream)?;
                {
                    let mut log = captured.lock().map_err(|e| e.to_string())?;
                    let cap = if matches!(behavior, Behavior::Catalog(_)) {
                        96
                    } else {
                        16
                    };
                    if log.len() >= cap {
                        return Err("fixture request cap exceeded".into());
                    }
                    log.push(request.clone());
                    if let Behavior::Catalog(fixture) = behavior {
                        fixture.reply(&mut stream, &request, &log)?;
                        continue;
                    }
                }
                notice.send(()).map_err(|e| e.to_string())?;
                #[cfg(feature = "s3-client-observations")]
                if matches!(behavior, Behavior::Resume) {
                    let range = request.headers.get("range").map(String::as_str);
                    if range.is_none() {
                        write!(stream, "HTTP/1.1 200 OK\r\nContent-Length: 9\r\nETag: \"immutable\"\r\nLast-Modified: Wed, 21 Oct 2015 07:28:00 GMT\r\nConnection: close\r\n\r\nabc")
                            .map_err(|e| e.to_string())?;
                    } else if range == Some("bytes=3-8") {
                        respond(
                            &mut stream,
                            "206 Partial Content",
                            &[
                                ("Content-Range", "bytes 3-8/9"),
                                ("ETag", "\"immutable\""),
                                ("Last-Modified", "Wed, 21 Oct 2015 07:28:00 GMT"),
                            ],
                            b"defghi",
                        )?;
                    } else {
                        return Err("unexpected resume range".into());
                    }
                    continue;
                }
                if matches!(behavior, Behavior::ScanRange) {
                    let range = match request.headers.get("range").map(String::as_str) {
                        Some("bytes=16-65551") => "bytes 16-65551/131072",
                        Some("bytes=0-65535") => "bytes 1-65536/131072",
                        _ => return Err("unexpected range".into()),
                    };
                    respond(
                        &mut stream,
                        "206 Partial Content",
                        &[
                            ("Content-Range", range),
                            ("ETag", "\"immutable\""),
                            ("Last-Modified", "Wed, 21 Oct 2015 07:28:00 GMT"),
                        ],
                        &vec![9; 65536],
                    )?;
                    continue;
                }
                if matches!(behavior, Behavior::Stall) {
                    let cleanup_cap = Instant::now() + Duration::from_secs(5);
                    while !stop.load(Ordering::Acquire) {
                        if Instant::now() >= cleanup_cap {
                            return Err(
                                "request timeout did not finish before fixture cleanup cap".into(),
                            );
                        }
                        thread::sleep(Duration::from_millis(2));
                    }
                    continue;
                }
                if matches!(behavior, Behavior::Fail503) {
                    respond(
                        &mut stream,
                        "503 Service Unavailable",
                        &[],
                        b"<Error><Code>SlowDown</Code><Message>retry</Message></Error>",
                    )?;
                    continue;
                }
                if matches!(behavior, Behavior::FailMultipartPart | Behavior::Multipart) {
                    match request.method.as_str() {
                        "GET" => respond(
                            &mut stream,
                            "404 Not Found",
                            &[],
                            b"<Error><Code>NoSuchKey</Code></Error>",
                        )?,
                        "POST" if request.path.contains("?uploads") => respond(
                            &mut stream,
                            "200 OK",
                            &[],
                            b"<InitiateMultipartUploadResult><UploadId>fixture-upload</UploadId></InitiateMultipartUploadResult>",
                        )?,
                        "POST" if request.path.contains("uploadId=") => respond(
                            &mut stream,
                            "200 OK",
                            &[],
                            b"<CompleteMultipartUploadResult><ETag>final</ETag></CompleteMultipartUploadResult>",
                        )?,
                        "PUT" if matches!(behavior, Behavior::Multipart) && request.path.contains("partNumber=") => {
                            respond(&mut stream, "200 OK", &[("ETag", "\"part\"")], b"")?;
                        }
                        "PUT" if request.path.contains("partNumber=") => respond(
                            &mut stream,
                            "503 Service Unavailable",
                            &[],
                            b"<Error><Code>SlowDown</Code></Error>",
                        )?,
                        "DELETE" if request.path.contains("uploadId=") => {
                            respond(&mut stream, "204 No Content", &[], b"")?;
                        }
                        _ => return Err("unexpected multipart fixture request".into()),
                    }
                    continue;
                }
                if let Behavior::LateManifest(deadline) = behavior
                    && request.path.contains("/commits/")
                {
                    while Instant::now() <= deadline && !stop.load(Ordering::Acquire) {
                        thread::sleep(Duration::from_millis(2));
                    }
                    if stop.load(Ordering::Acquire) {
                        continue;
                    }
                }
                match request.method.as_str() {
                    "PUT" if objects.contains_key(&request.path) => respond(
                        &mut stream,
                        "412 Precondition Failed",
                        &[],
                        b"<Error><Code>PreconditionFailed</Code></Error>",
                    )?,
                    "PUT" => {
                        if request.headers.get("if-none-match").map(String::as_str) != Some("*") {
                            return Err(
                                "real immutable PUT omitted its create-only precondition".into()
                            );
                        }
                        let expected = blake3::hash(&request.body).to_hex().to_string();
                        if request.headers.get("x-amz-meta-shard-telemetry-blake3")
                            != Some(&expected)
                        {
                            return Err(
                                "real PUT digest attribute does not match exact body".into()
                            );
                        }
                        objects.insert(request.path.clone(), request);
                        respond(&mut stream, "200 OK", &[("ETag", "\"original\"")], b"")?;
                    }
                    "GET" => {
                        let original = objects.get(&request.path).ok_or("unknown object")?;
                        let digest = original
                            .headers
                            .get("x-amz-meta-shard-telemetry-blake3")
                            .ok_or("missing original digest")?;
                        respond(
                            &mut stream,
                            "200 OK",
                            &[
                                ("ETag", "\"original\""),
                                ("Last-Modified", "Wed, 21 Oct 2015 07:28:00 GMT"),
                                ("x-amz-meta-shard-telemetry-blake3", digest),
                            ],
                            &original.body,
                        )?;
                    }
                    _ => return Err("unexpected fixture request method".into()),
                }
            }
            Ok(())
        });
        Self {
            url,
            fresh_catalog: matches!(behavior, Behavior::Catalog(_)),
            stopped,
            requests,
            received,
            worker: Some(worker),
        }
    }

    fn store(&self, limits: S3ObjectStoreTransportLimits) -> S3ObjectStore {
        self.store_with_publication(limits, None)
    }

    fn store_with_publication(
        &self,
        limits: S3ObjectStoreTransportLimits,
        publication: Option<S3ObjectStorePublicationLimits>,
    ) -> S3ObjectStore {
        self.open(
            limits,
            publication,
            #[cfg(feature = "s3-client-observations")]
            None,
        )
    }

    fn open(
        &self,
        limits: S3ObjectStoreTransportLimits,
        publication: Option<S3ObjectStorePublicationLimits>,
        #[cfg(feature = "s3-client-observations")] output: Option<&Path>,
    ) -> S3ObjectStore {
        self.open_recorded(
            limits,
            publication,
            #[cfg(feature = "s3-client-observations")]
            output,
            #[cfg(feature = "s3-read-observations")]
            None,
        )
    }

    fn open_recorded(
        &self,
        limits: S3ObjectStoreTransportLimits,
        publication: Option<S3ObjectStorePublicationLimits>,
        #[cfg(feature = "s3-client-observations")] output: Option<&Path>,
        #[cfg(feature = "s3-read-observations")] reads: Option<&Path>,
    ) -> S3ObjectStore {
        let mut config = config();
        config.endpoint = Some(self.url.clone());
        config.allow_http = true;
        let builder = AmazonS3Builder::new()
            .with_bucket_name(&config.bucket)
            .with_region("us-east-1")
            .with_endpoint(&self.url)
            .with_allow_http(true)
            .with_skip_signature(true)
            .with_virtual_hosted_style_request(false)
            .with_config(
                AmazonS3ConfigKey::Client(ClientConfigKey::Http1Only),
                "true",
            );
        let builder = apply_transport_limits(
            builder,
            Some(ValidatedTransportLimits::new(limits).expect("finite real transport policy")),
        );
        let publication = publication.map(|publication| {
            PublicationBudget::new(
                publication,
                Duration::from_millis(limits.request_timeout_ms),
            )
            .expect("bounded publication fixture")
        });
        S3ObjectStore::start_with_builder(
            config,
            super::RuntimeOptions {
                threads: 1,
                guard: None,
            },
            builder,
            publication,
            self.fresh_catalog,
            #[cfg(feature = "s3-client-observations")]
            output,
            #[cfg(feature = "s3-read-observations")]
            reads,
        )
        .expect("real provider runtime")
    }

    fn snapshot(&self) -> Vec<Request> {
        self.requests.lock().expect("fixture requests").clone()
    }
}

impl Drop for Endpoint {
    fn drop(&mut self) {
        self.stopped.store(true, Ordering::Release);
        if let Some(worker) = self.worker.take() {
            let result = worker.join();
            if !thread::panicking() {
                result
                    .expect("owned HTTP thread join")
                    .expect("owned HTTP fixture");
            }
        }
    }
}

fn read_request(stream: &mut TcpStream) -> Result<Request, String> {
    let mut buffer = Vec::new();
    let mut chunk = [0; 4096];
    let end = loop {
        let n = stream.read(&mut chunk).map_err(|e| e.to_string())?;
        if n == 0 {
            return Err("request ended before headers".into());
        }
        buffer.extend_from_slice(&chunk[..n]);
        if let Some(i) = buffer.windows(4).position(|s| s == b"\r\n\r\n") {
            break i + 4;
        }
        if buffer.len() > 16 * 1024 {
            return Err("fixture header cap".into());
        }
    };
    let text = std::str::from_utf8(&buffer[..end]).map_err(|e| e.to_string())?;
    let mut lines = text.split("\r\n");
    let first = lines.next().ok_or("missing request line")?;
    let parts = first.split_whitespace().collect::<Vec<_>>();
    if parts.len() != 3 {
        return Err("invalid request line".into());
    }
    let method = parts[0].to_owned();
    let path = parts[1].to_owned();
    let mut headers = BTreeMap::new();
    for line in lines.filter(|line| !line.is_empty()) {
        let (name, value) = line.split_once(':').ok_or("invalid fixture header")?;
        headers.insert(name.to_ascii_lowercase(), value.trim().to_owned());
    }
    if headers.contains_key("transfer-encoding") {
        return Err("byte PUT fixture expects the provider's known content length".into());
    }
    let length = headers
        .get("content-length")
        .map(|value| value.parse::<usize>())
        .transpose()
        .map_err(|e| e.to_string())?
        .unwrap_or(0);
    let body_cap = if path.contains("partNumber=") {
        MULTIPART_CHUNK_BYTES
    } else {
        1024 * 1024
    };
    if length > body_cap {
        return Err("fixture body cap".into());
    }
    if headers.get("expect").map(String::as_str) == Some("100-continue") {
        stream
            .write_all(b"HTTP/1.1 100 Continue\r\n\r\n")
            .map_err(|e| e.to_string())?;
    }
    let mut body = buffer[end..].to_vec();
    while body.len() < length {
        let n = stream.read(&mut chunk).map_err(|e| e.to_string())?;
        if n == 0 {
            return Err("request ended before exact body".into());
        }
        body.extend_from_slice(&chunk[..n]);
    }
    if body.len() != length {
        return Err("unexpected extra request bytes".into());
    }
    Ok(Request {
        method,
        path,
        headers,
        body,
    })
}

fn respond(
    stream: &mut TcpStream,
    status: &str,
    headers: &[(&str, &str)],
    body: &[u8],
) -> Result<(), String> {
    let mut response = format!(
        "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n",
        body.len()
    );
    for (name, value) in headers {
        response.push_str(&format!("{name}: {value}\r\n"));
    }
    response.push_str("\r\n");
    stream
        .write_all(response.as_bytes())
        .map_err(|e| e.to_string())?;
    stream.write_all(body).map_err(|e| e.to_string())
}

#[test]
fn explicit_transport_503_retry_count_keeps_exact_original_put_path_and_bytes() {
    for retries in [0, 2] {
        let endpoint = Endpoint::new(Behavior::Fail503);
        let store = endpoint.store(S3ObjectStoreTransportLimits {
            max_retries: retries,
            ..limits()
        });
        let body = b"original immutable bytes, including \0 and \xff";
        assert!(store.put_bytes_if_absent("same", body).is_err());
        let requests = endpoint.snapshot();
        assert_eq!(requests.len(), retries + 1);
        for request in requests {
            assert_eq!(request.method, "PUT");
            assert_eq!(request.path, "/bucket/writer/same");
            assert_eq!(request.body, body);
        }
    }
}

#[test]
fn explicit_transport_stalled_real_request_returns_only_after_actual_transport_outcome() {
    let endpoint = Endpoint::new(Behavior::Stall);
    let store = endpoint.store(S3ObjectStoreTransportLimits {
        request_timeout_ms: 500,
        ..limits()
    });
    let caller = thread::spawn(move || store.put_bytes_if_absent("stalled", b"original"));
    endpoint
        .received
        .recv_timeout(Duration::from_secs(10))
        .expect("actual HTTP request entered");
    // The endpoint remains open and withholds its response. Only the configured
    // real request timeout can finish this controlled unsigned loopback request.
    let result = caller
        .join()
        .expect("own synchronous caller through actual return");
    assert!(matches!(result, Err(TelemetryError::ObjectStore(_))));
    assert_eq!(endpoint.snapshot().len(), 1);
    assert!(!endpoint.stopped.load(Ordering::Acquire));
}

#[test]
fn exact_response_reuses_whole_bodies_and_releases_unused_capacity() {
    let body = Bytes::from(vec![7; 4096]);
    let base = body.as_ptr();
    let complete = exact_response(body);
    assert_eq!(complete.as_ptr(), base);
    let portion = Bytes::from(complete).slice(8..12);
    let exact = exact_response(portion);
    assert_eq!(exact, [7; 4]);
    assert_eq!(exact.capacity(), 4);
}

#[test]
fn dense_scan_streams_ranges_into_the_same_allocation_and_rejects_shifted_data() {
    let endpoint = Endpoint::new(Behavior::ScanRange);
    let store = crate::SharedTelemetryObjectStore::for_s3(endpoint.store(limits()));
    let file = FixtureFile::new();
    let directory = file.0.with_extension("cache");
    let cache =
        crate::SsdObjectCache::open(&directory, crate::SsdCacheConfig::default()).expect("cache");
    let metadata = ObjectMetadata {
        bytes: 131072,
        version_token: "immutable".into(),
        content_digest: String::new(),
    };
    let mut buffer = Vec::with_capacity(128 << 10);
    let original = buffer.as_ptr();
    for key in ["first", "middle", "last"] {
        let bytes = cache
            .payloads(&store, key, &metadata)
            .span(
                16..65552,
                Some(buffer),
                #[cfg(feature = "s3-client-observations")]
                std::slice::from_ref(&(16..65552)),
            )
            .expect("valid range");
        assert_eq!(bytes.as_ptr(), original);
        assert_eq!(bytes.len(), 65536);
        assert!(bytes.iter().all(|&byte| byte == 9));
        buffer = bytes
            .try_into_mut()
            .expect("cache released scan buffer")
            .into();
    }
    assert!(
        cache
            .payloads(&store, "shifted", &metadata)
            .span(
                0..65536,
                Some(buffer),
                #[cfg(feature = "s3-client-observations")]
                std::slice::from_ref(&(0..65536)),
            )
            .is_err()
    );
    let cached = cache
        .payloads(&store, "first", &metadata)
        .single(16..65552)
        .expect("hit");
    assert_ne!(cached.as_ptr(), original);
    assert!(cached.iter().all(|&byte| byte == 9));
    assert_eq!(cache.stats().memory_used_bytes, 3 * 65536);
    assert_eq!(store.stats().range_requests, 4);
    assert_eq!(store.stats().range_bytes, 3 * 65536);
    assert_eq!(store.stats().failures, 1);
    let requests = endpoint.snapshot();
    assert_eq!(requests.len(), 4);
    assert!(requests.iter().all(|r| r.method == "GET"));
    drop(cache);
    std::fs::remove_dir_all(directory).expect("cleanup");
}

#[test]
fn prefetched_ranges_preserve_cache_identity_and_validate_response_bounds() {
    let endpoint = Endpoint::new(Behavior::ScanRange);
    let store = crate::SharedTelemetryObjectStore::for_s3(endpoint.store(limits()));
    let directory = FixtureFile::new().0.with_extension("cache");
    let cache =
        crate::SsdObjectCache::open(&directory, crate::SsdCacheConfig::default()).expect("cache");
    let meta = ObjectMetadata {
        bytes: 131072,
        version_token: "immutable".into(),
        content_digest: String::new(),
    };
    let mut buffer = Vec::with_capacity(131072);
    let pointer = buffer.as_ptr();
    let queue = |key: &str, range: Range<u64>, buffer: &mut Vec<u8>| {
        cache
            .payloads(&store, key, &meta)
            .prefetch(
                range.clone(),
                buffer,
                #[cfg(feature = "s3-client-observations")]
                std::slice::from_ref(&range),
            )
            .expect("prefetch")
    };
    let first = queue("first", 16..65552, &mut buffer).expect("cold miss");
    assert_eq!(buffer.capacity(), 0);
    let second = queue("shifted", 0..65536, &mut buffer).expect("different object");
    let (bytes, timing) = first.finish(&cache).expect("extent");
    assert_eq!(bytes.as_ptr(), pointer);
    assert!(timing.start <= timing.headers && timing.headers <= timing.end);
    assert_eq!(bytes.len(), 65536);
    assert!(bytes.iter().all(|&b| b == 9));
    assert!(second.finish(&cache).is_err());
    assert!(queue("first", 16..65552, &mut buffer).is_none());
    assert!(queue("first", 0..65552, &mut buffer).is_none());
    assert_eq!(cache.stats().memory_used_bytes, 65536);
    assert_eq!(store.stats().range_requests, 2);
    assert_eq!(store.stats().range_bytes, 65536);
    assert_eq!(store.stats().failures, 1);
    drop(cache);
    std::fs::remove_dir_all(directory).expect("cleanup");
}

#[test]
fn dropping_a_prefetch_ticket_stops_the_get_and_releases_its_lease() {
    let endpoint = Endpoint::new(Behavior::Stall);
    let store = endpoint.store(S3ObjectStoreTransportLimits {
        request_timeout_ms: 10_000,
        ..limits()
    });
    let runtime = read_runtime(Duration::from_secs(30));
    let admission = runtime.try_budgeted_read().expect("reserve read");
    let ticket = ReadAdmission::with_current(Some(&admission), || {
        store.prefetch_span("pack", 0..256, Vec::new())
    })
    .expect("submit");
    drop(admission);
    endpoint
        .received
        .recv_timeout(Duration::from_secs(2))
        .expect("started");
    assert!(runtime.try_budgeted_read().is_none());
    drop(ticket);
    let deadline = Instant::now() + Duration::from_secs(1);
    while runtime.try_budgeted_read().is_none() {
        assert!(Instant::now() < deadline, "GET still owns the lease");
        thread::yield_now();
    }
    assert_eq!(endpoint.snapshot().len(), 1);
}

#[test]
fn dropping_a_scan_stops_a_pending_s3_response_before_the_query_deadline() {
    check_dropped_read(|store| store.read_span("pack", 0..256, Vec::new()).map(drop));
}

#[test]
fn dropping_a_catalog_listing_does_not_start_exact_probe_fallback() {
    check_dropped_read(|store| {
        store
            .catalog_partitions("catalog/shard-7/topic-1")
            .map(drop)
    });
}

fn check_dropped_read(read: fn(&S3ObjectStore) -> TelemetryResult<()>) {
    let endpoint = Endpoint::new(Behavior::Stall);
    let store = endpoint.store(limits());
    let runtime = read_runtime(Duration::from_secs(5));
    let admission = runtime.try_budgeted_read().expect("reserve read");
    let (cancel, stop) = tokio::sync::watch::channel(());
    let worker = thread::spawn(move || {
        ReadAdmission::with_current(Some(&admission), || {
            ReadAdmission::with_scan_stop(stop, || read(&store))
        })
    });
    endpoint
        .received
        .recv_timeout(Duration::from_secs(2))
        .expect("read started");
    assert!(runtime.try_budgeted_read().is_none());
    drop(cancel);
    assert!(matches!(
        worker.join().expect("worker finished"),
        Err(TelemetryError::QueryWorkerUnavailable(message)) if message == "scan consumer stopped"
    ));
    let deadline = Instant::now() + Duration::from_secs(1);
    while runtime.try_budgeted_read().is_none() {
        assert!(Instant::now() < deadline, "admission remained occupied");
        thread::yield_now();
    }
    assert_eq!(endpoint.snapshot().len(), 1);
}

#[test]
fn abandoned_read_interrupts_pending_s3_and_refuses_the_next_get() {
    let endpoint = Endpoint::new(Behavior::Stall);
    let store = endpoint.store(S3ObjectStoreTransportLimits {
        request_timeout_ms: 10_000,
        ..limits()
    });
    let runtime = read_runtime(Duration::from_secs(30));
    let admission = runtime.try_budgeted_read().expect("query");
    let worker = Arc::clone(&admission);
    let (ready, result) = channel();
    let caller = thread::spawn(move || {
        // A parallel decoder also has its own, still live, stop channel.
        let (_alive, local) = tokio::sync::watch::channel(());
        ReadAdmission::with_current(Some(&worker), || {
            ReadAdmission::with_scan_stop(local, || {
                ready
                    .send(store.read_span("pack", 0..256, Vec::new()))
                    .expect("span");
                ready.send(store.get_range("pack", 256..512)).expect("next");
            });
        });
    });
    endpoint
        .received
        .recv_timeout(Duration::from_secs(2))
        .expect("stalled GET");
    assert!(runtime.try_budgeted_read().is_none());
    admission.cancel();
    for _ in 0..2 {
        assert!(matches!(
            result.recv_timeout(Duration::from_secs(1)).expect("prompt stop"),
            Err(TelemetryError::QueryWorkerUnavailable(message)) if message == "scan consumer stopped"
        ));
    }
    caller.join().expect("worker settled");
    assert_eq!(endpoint.snapshot().len(), 1);
    drop(admission);
    let deadline = Instant::now() + Duration::from_secs(1);
    while runtime.try_budgeted_read().is_none() {
        assert!(Instant::now() < deadline, "transport retained admission");
        thread::yield_now();
    }
}

fn read_runtime(query_timeout: Duration) -> ProductionRuntime {
    let lifecycle = Arc::new(ServiceLifecycle::new());
    lifecycle.mark_ready();
    ProductionRuntime::new(
        SingleTenantConfig {
            tenant: "s3-deadline-test".into(),
            bearer_token: "loopback-only-query-test-token".into(),
            max_http_in_flight: 2,
            max_ingest_in_flight: 1,
            max_query_in_flight: 1,
            ingest_bytes_per_second: 0,
            ingest_burst_bytes: 0,
            max_tail_subscribers: 1,
            max_native_connections: 1,
            query_timeout,
            native_auth_timeout: Duration::from_secs(1),
        },
        lifecycle,
    )
    .expect("valid test runtime")
    .with_read_memory_budget(4096, 4096)
    .expect("one bounded read")
}

#[test]
fn budgeted_read_deadline_cancels_the_stalled_s3_get_and_releases_admission() {
    let endpoint = Endpoint::new(Behavior::Stall);
    let store = endpoint.store(S3ObjectStoreTransportLimits {
        request_timeout_ms: 3_000,
        max_retries: 1,
        ..limits()
    });
    let runtime = Arc::new(read_runtime(Duration::from_millis(500)));
    let (complete, result) = channel();
    let caller = {
        let runtime = Arc::clone(&runtime);
        thread::spawn(move || {
            let admission = runtime.try_budgeted_read().expect("read admitted");
            complete
                .send(ReadAdmission::with_current(Some(&admission), || {
                    store.get("stalled-read", 32)
                }))
                .expect("return the query outcome");
        })
    };
    endpoint
        .received
        .recv_timeout(Duration::from_secs(2))
        .expect("actual GET entered the stalled endpoint");
    assert!(matches!(
        result.recv_timeout(Duration::from_secs(1)).expect("query deadline"),
        Err(TelemetryError::QueryWorkerUnavailable(message))
            if message == "S3 query read deadline exceeded"
    ));
    caller.join().expect("synchronous read caller joins");
    // The original transport also has to release the permit while the HTTP
    // fixture is still stalled, ahead of the longer provider deadline.
    let release_deadline = Instant::now() + Duration::from_secs(1);
    while runtime.try_budgeted_read().is_none() {
        assert!(
            Instant::now() < release_deadline,
            "S3 read admission stayed occupied"
        );
        thread::sleep(Duration::from_millis(5));
    }
    let requests = endpoint.snapshot();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].method, "GET");
    assert!(!endpoint.stopped.load(Ordering::Acquire));
}

#[test]
fn budgeted_read_deadline_refuses_expired_reads_and_still_permits_writes() {
    let endpoint = Endpoint::new(Behavior::Immutable);
    let store = endpoint.store(limits());
    let runtime = read_runtime(Duration::from_millis(1));
    let file = FixtureFile::new();
    let directory = file.0.with_extension("cache");
    let cache =
        crate::SsdObjectCache::open(&directory, crate::SsdCacheConfig::default()).expect("cache");
    let read = runtime.try_budgeted_read().expect("read admitted");
    thread::sleep(read.deadline().saturating_duration_since(Instant::now()));
    ReadAdmission::with_current(Some(&read), || {
        let metadata = ObjectMetadata {
            bytes: 32,
            version_token: "immutable".into(),
            content_digest: String::new(),
        };
        assert!(matches!(
            cache.read_ranges_with_metadata(&store, "expired", &metadata, &[0..15, 14..20]),
            Err(TelemetryError::QueryWorkerUnavailable(_))
        ));
        assert_eq!(cache.stats(), crate::SsdCacheStats::default());
        std::fs::remove_dir(&directory).expect("no partial file");
        let outcomes = [
            store.head("expired-head").map(|_| ()),
            store.get("expired-get", 32).map(|_| ()),
            store.get_range("expired-range", 0..2).map(|_| ()),
        ];
        for outcome in outcomes {
            assert!(
                matches!(outcome, Err(TelemetryError::QueryWorkerUnavailable(message))
                if message == "S3 query read deadline exceeded")
            );
        }
        store
            .compare_and_swap("still-writable", None, b"next-generation")
            .expect("write uses the ordinary S3 transport policy");
    });
    let requests = endpoint.snapshot();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].method, "PUT");
}

// Keep the actual sealed payload path available to catalog race tests.
// They inject faults separately on the catalog's conditional control keys.
pub(crate) fn loopback_pack_store() -> (impl Drop, crate::SharedTelemetryObjectStore) {
    let endpoint = Endpoint::new(Behavior::Immutable);
    let store = endpoint.store_with_publication(limits(), Some(publication_limits()));
    (endpoint, crate::SharedTelemetryObjectStore::for_s3(store))
}

fn publication_limits() -> S3ObjectStorePublicationLimits {
    S3ObjectStorePublicationLimits {
        max_upload_bytes: S3ObjectStorePublicationLimits::MIN_UPLOAD_BYTES,
        max_concurrent_uploads: 1,
    }
}

#[test]
fn publication_reserve_rejects_unfunded_multipart_and_zero_slots() {
    for invalid in [
        S3ObjectStorePublicationLimits {
            max_upload_bytes: S3ObjectStorePublicationLimits::MIN_UPLOAD_BYTES - 1,
            ..publication_limits()
        },
        S3ObjectStorePublicationLimits {
            max_concurrent_uploads: 0,
            ..publication_limits()
        },
    ] {
        assert!(matches!(
            S3ObjectStore::open_with_publication_limits(config(), Some(1), None, invalid),
            Err(TelemetryError::InvalidConfiguration(_))
        ));
    }
}

#[test]
fn publication_backpressure_precedes_copy_enqueue_and_source_hashing() {
    let endpoint = Endpoint::new(Behavior::Immutable);
    let store = endpoint.store_with_publication(
        S3ObjectStoreTransportLimits {
            connect_timeout_ms: 25,
            request_timeout_ms: 75,
            ..limits()
        },
        Some(publication_limits()),
    );
    let reservation = store
        .reserve_publication(PublicationRequest::File)
        .expect("occupy the only upload slot");
    for refused in [
        store.put_bytes_if_absent("second", b"second"),
        store.compare_and_swap("current", None, b"another generation"),
        store.put_file_if_absent("file", Path::new("/unused-publication-fixture")),
    ] {
        let error = refused.expect_err("occupied reserve");
        assert!(
            matches!(error, TelemetryError::ObjectStoreUnavailable(message)
            if message == "S3 publication backpressure: timed out waiting for upload capacity")
        );
    }
    let oversized = store.reserve_publication(PublicationRequest::Bytes(
        publication_limits().max_upload_bytes + 1,
    ));
    assert!(
        matches!(oversized, Err(TelemetryError::ObjectStore(message))
        if message == "S3 publication backpressure: upload payload exceeds the configured byte reserve")
    );
    assert!(
        endpoint.snapshot().is_empty(),
        "refused writes never reached S3"
    );
    drop(reservation);
    assert!(store.reserve_publication(PublicationRequest::File).is_ok());
}

#[test]
fn publication_waits_for_the_last_buffer_owner_without_blocking_reads() {
    let endpoint = Endpoint::new(Behavior::Immutable);
    let limits = S3ObjectStorePublicationLimits {
        max_concurrent_uploads: 2,
        ..publication_limits()
    };
    let store =
        endpoint.store_with_publication(S3ObjectStoreTransportLimits::default(), Some(limits));
    store
        .put_bytes_if_absent("queryable", b"prior object")
        .expect("actual immutable PUT");
    let permit = store
        .reserve_publication(PublicationRequest::File)
        .expect("min-sized multipart envelope")
        .expect("configured reserve");
    let buffer = permit.retain_payload(b"retained payload".to_vec(), None);
    let provider_copy = buffer.clone();
    drop(buffer);
    drop(permit);
    let (attempting, started) = channel();
    let (complete, result) = channel();
    let writer = {
        let store = store.clone();
        thread::spawn(move || {
            attempting.send(()).expect("signal publisher start");
            complete
                .send(store.compare_and_swap("current", None, b"next"))
                .expect("send publisher result");
        })
    };
    started
        .recv_timeout(Duration::from_secs(5))
        .expect("publisher started");
    assert!(matches!(
        result.recv_timeout(Duration::from_millis(50)),
        Err(std::sync::mpsc::RecvTimeoutError::Timeout)
    ));
    assert_eq!(
        store
            .get("queryable", 32)
            .expect("read through occupied reserve"),
        b"prior object"
    );
    drop(provider_copy);
    result
        .recv_timeout(Duration::from_secs(5))
        .expect("publisher completes after handoff")
        .expect("capacity available after the final buffer owner drops");
    writer.join().expect("publisher joins");
    let requests = endpoint.snapshot();
    assert_eq!(
        requests
            .iter()
            .map(|r| r.method.as_str())
            .collect::<Vec<_>>(),
        ["PUT", "GET", "PUT"]
    );
}

struct FixtureFile(PathBuf);

impl FixtureFile {
    fn new() -> Self {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_nanos();
        let path = std::env::temp_dir().join(format!("shard-file-{}-{nonce}", std::process::id()));
        std::fs::File::create_new(&path).expect("owned file");
        Self(path)
    }
}

impl Drop for FixtureFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

#[test]
fn publication_single_put_reuses_its_body_and_checks_immutable_retries() {
    let endpoint = Endpoint::new(Behavior::Immutable);
    let mut store = endpoint.store_with_publication(limits(), Some(publication_limits()));
    store
        .restrict_transfers(1, MULTIPART_CHUNK_BYTES)
        .expect("one file slot");
    let source = FixtureFile::new();
    let body = vec![19; 128 * 1024 + 1];
    std::fs::write(&source.0, &body).expect("write");
    let meta = store.put_file_if_absent("pack", &source.0).expect("create");
    assert_eq!(meta.bytes, body.len() as u64);
    assert_eq!(meta.content_digest, blake3::hash(&body).to_hex().as_str());
    let permit = store
        .reserve_publication(PublicationRequest::File)
        .expect("available")
        .expect("configured");
    let buffer = permit.file_buffer(body.len());
    let pointer = buffer.as_ptr();
    assert_eq!(buffer, body);
    let request = permit.retain_payload(buffer, None);
    let retry = request.clone();
    drop(request);
    drop(permit);
    let budget = store.publication.as_ref().expect("budget");
    assert_eq!(
        budget.snapshot(),
        (MULTIPART_CHUNK_BYTES, 1, MULTIPART_CHUNK_BYTES)
    );
    drop(retry);
    let next = budget
        .reserve(PublicationRequest::File)
        .expect("slot released");
    let reused = next.file_buffer(32);
    assert_eq!(reused.as_ptr(), pointer);
    drop(reused);
    drop(next);
    store
        .put_file_if_absent("pack", &source.0)
        .expect("identical retry");
    std::fs::write(&source.0, vec![20; body.len()]).expect("replace");
    assert!(
        store
            .put_file_if_absent("pack", &source.0)
            .expect_err("digest conflict")
            .to_string()
            .contains("different bytes")
    );
    let requests = endpoint.snapshot();
    assert_eq!(
        requests
            .iter()
            .map(|r| r.method.as_str())
            .collect::<Vec<_>>(),
        ["PUT", "PUT", "GET", "PUT", "GET"]
    );
    assert_eq!(requests[0].body, body);
    assert_eq!(budget.snapshot(), (0, 0, MULTIPART_CHUNK_BYTES));
}

#[test]
fn publication_serial_parts_use_one_allocation_through_the_final_short_part() {
    let mut budget =
        PublicationBudget::new(publication_limits(), Duration::from_secs(1)).expect("budget");
    budget
        .restrict_transfers(1, MULTIPART_CHUNK_BYTES)
        .expect("lane");
    let budget = Arc::new(budget);
    let source = FixtureFile::new();
    let size = (2 * MULTIPART_CHUNK_BYTES + 37) as u64;
    std::fs::File::options()
        .write(true)
        .open(&source.0)
        .expect("source")
        .set_len(size)
        .expect("length");
    let permit = budget.reserve(PublicationRequest::File).expect("permit");
    let (sender, mut receiver) = tokio::sync::mpsc::channel(1);
    let path = source.0.clone();
    let reader = thread::spawn(move || read_file_chunks(path, size, sender, Some(permit)));
    let first = receiver.blocking_recv().expect("first").bytes;
    let address = first.as_ptr();
    let retry = first.clone();
    drop(first);
    assert!(receiver.try_recv().is_err());
    drop(retry);
    for len in [MULTIPART_CHUNK_BYTES, 37] {
        let body = receiver.blocking_recv().expect("next").bytes;
        assert_eq!(body.len(), len);
        assert_eq!(body.as_ptr(), address);
    }
    reader.join().expect("reader").expect("complete");
    assert_eq!(budget.snapshot(), (0, 0, MULTIPART_CHUNK_BYTES));
}

#[test]
fn publication_failed_multipart_joins_reader_and_aborts_before_releasing() {
    let source = FixtureFile::new();
    std::fs::File::options()
        .write(true)
        .open(&source.0)
        .expect("owned multipart source")
        .set_len((4 * MULTIPART_CHUNK_BYTES) as u64)
        .expect("sparse source longer than the configured window");
    let endpoint = Endpoint::new(Behavior::FailMultipartPart);
    let store = endpoint.store_with_publication(limits(), Some(publication_limits()));
    let error = store
        .put_file_if_absent("payload", &source.0)
        .expect_err("provider rejects the first part");
    assert!(error.to_string().contains("upload multipart part"));
    assert_eq!(
        store.publication.as_ref().expect("budget").snapshot(),
        (0, 0, publication_limits().max_upload_bytes)
    );
    let requests = endpoint.requests.lock().expect("provider requests");
    assert_eq!(
        requests
            .iter()
            .map(|r| r.method.as_str())
            .collect::<Vec<_>>(),
        ["GET", "POST", "PUT", "DELETE"]
    );
    assert_eq!(requests[2].body.len(), MULTIPART_CHUNK_BYTES);
    assert!(
        store.reserve_publication(PublicationRequest::File).is_ok(),
        "aborted multipart and its blocking reader have released the reserve"
    );
}

#[test]
fn explicit_transport_real_immutable_retry_and_conflict_keep_original_remote_bytes() {
    let endpoint = Endpoint::new(Behavior::Immutable);
    let store = endpoint.store(limits());
    let first = store
        .put_bytes_if_absent("immutable", b"original")
        .expect("actual first PUT");
    let retry = store
        .put_bytes_if_absent("immutable", b"original")
        .expect("actual verified GET on412");
    assert_eq!(first, retry);
    assert!(
        store
            .put_bytes_if_absent("immutable", b"different")
            .is_err()
    );
    assert_eq!(
        store.get("immutable", 100).expect("actual GET"),
        b"original"
    );
    let requests = endpoint.snapshot();
    assert_eq!(requests.iter().filter(|r| r.method == "PUT").count(), 3);
    assert_eq!(requests.iter().filter(|r| r.method == "GET").count(), 3);
}

fn prepared_batch() -> PreparedEvidenceBatch {
    let signal = TelemetrySignal::Logs;
    let partition = TopicPartition::new(signal.topic_id(), LogicalPartitionId::new(7));
    let admission = EvidenceAdmission {
        dataset_version: 1,
        owner: EvidenceOwner {
            organization_id: [1; 16],
            plane: "test".into(),
            source_id: [2; 16],
            source_incarnation: [3; 16],
        },
        consent_revision: "fixture-grant".into(),
        allowed_signals: vec![signal],
    };
    let context = EvidenceBatchContext {
        source_sequence: 1,
        source_shard_id: ShardId::new(1),
        source_partition: partition,
        observed_source_next_offset: LogicalOffset::new(2),
        retained_source_start_offset: Some(LogicalOffset::new(0)),
        clock: EvidenceClock {
            domain: None,
            captured_unix_nanos: None,
            uncertainty_nanos: None,
        },
        completeness: EvidenceCompleteness::SelectedRecords,
        loss: EvidenceLossStatus::Unknown,
    };
    let event = EvidenceEventIdentity {
        original: TelemetryRecordRef::for_signal(signal, partition, LogicalOffset::new(1)),
        producer_event_id: Some("original-event".into()),
        process_incarnation: [4; 16],
    };
    let envelope = prepare_log_envelope(
        "test",
        &[OtlpLogEvent {
            timestamp_unix_nanos: 1,
            message: Arc::from("original"),
            ..OtlpLogEvent::default()
        }],
    )
    .expect("real log envelope");
    PreparedEvidenceBatch::prepare(
        &admission,
        &context,
        &[event],
        &envelope.encode().expect("actual STEL bytes"),
        EvidenceExportLimits::default(),
    )
    .expect("real publication primitive; caller admission is fixture input, not a service grant")
}

#[test]
fn explicit_transport_real_verified_final_manifest_success_remains_success_after_caller_deadline() {
    let batch = prepared_batch();
    let deadline = Instant::now() + Duration::from_secs(10);
    let endpoint = Endpoint::new(Behavior::LateManifest(deadline));
    let store = endpoint.store(S3ObjectStoreTransportLimits {
        request_timeout_ms: 20_000,
        retry_timeout_ms: 20_000,
        ..limits()
    });
    let receipt = batch
        .publish_before(&store, deadline)
        .expect("actual late final200 remains committed");
    assert_eq!(receipt.committed, *batch.reference());
    assert!(receipt.completed_after_deadline);
    let requests = endpoint.snapshot();
    assert_eq!(requests.len(), 2);
    assert_eq!(
        requests[0].path,
        format!("/bucket/writer/{}", batch.reference().object_key)
    );
    assert_eq!(
        requests[1].path,
        format!("/bucket/writer/{}", batch.reference().manifest_key)
    );
    assert_eq!(requests[1].body, batch.manifest_bytes());
}

#[test]
fn profiled_uploads_share_one_charge_until_the_last_body_drops() {
    use crate::{EmbeddedEvictionPolicy, EmbeddedMemoryProfile, EmbeddedTelemetryConfig};
    for profile in [EmbeddedMemoryProfile::Writer, EmbeddedMemoryProfile::Reader] {
        let cfg = EmbeddedTelemetryConfig::bounded(
            "unused",
            Duration::from_secs(300),
            EmbeddedEvictionPolicy::OffloadToS3(config()),
        )
        .with_memory_profile(profile, 256 << 20);
        let limits = cfg
            .s3_publication_limits()
            .expect("plan")
            .expect("publication");
        let endpoint = Endpoint::new(Behavior::Immutable);
        let store =
            endpoint.store_with_publication(S3ObjectStoreTransportLimits::default(), Some(limits));
        let budget = store.publication.as_ref().expect("budget");
        for _ in 0..64 {
            let permit = store
                .reserve_publication(PublicationRequest::File)
                .expect("permit")
                .expect("budgeted");
            let body = permit.retain_payload(vec![1; 1024], None);
            let retry = body.clone();
            drop(permit);
            drop(body);
            let (bytes, active, peak) = budget.snapshot();
            assert_eq!(active, 1);
            assert!(bytes > 0 && bytes == peak && peak <= limits.max_upload_bytes);
            drop(retry);
            assert_eq!(budget.snapshot(), (0, 0, peak));
        }
        eprintln!(
            "{profile:?} publication: used, active, peak {:?} cap {}",
            budget.snapshot(),
            limits.max_upload_bytes
        );
    }
}

#[cfg(feature = "s3-client-observations")]
#[path = "observation_tests.rs"]
mod observation_tests;
