//! Opt-in SearchBench evidence at object_store's HTTP service boundary.
//! A task-local scope follows a single SDK operation through retries, including
//! streaming GET resumes. Credential traffic uses a separate, unobserved client.

use std::cell::{Cell, RefCell};
use std::fs::File;
use std::io::{BufWriter, Write};
use std::sync::mpsc::{Receiver, SyncSender};
use std::sync::{Mutex, Weak};
use std::task::{Context, Poll};
use std::time::Duration;

use futures_util::future::Either;
use http_body::{Body, Frame, SizeHint};
use object_store::ClientOptions;
use object_store::aws::{AmazonS3Builder, AmazonS3ConfigKey};
use object_store::client::{
    HttpClient, HttpConnector, HttpError, HttpRequest, HttpResponse, HttpResponseBody, HttpService,
    ReqwestConnector,
};

use super::*;

#[cfg(feature = "s3-read-observations")]
pub(crate) mod profile;

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub(super) enum Operation {
    Get,
    Head,
    List,
    Put,
    Delete,
    MultipartStart,
    MultipartPart,
    MultipartComplete,
    MultipartAbort,
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum Component {
    CatalogControl,
    CatalogRoot,
    CatalogPage,
    Manifest,
    Payload,
    QueryIndex,
    DictionaryCatalog,
    Dictionary,
    Unknown,
}

impl Component {
    // Only emit a fixed label. Neither the path nor identifiers go in the trace.
    fn from_path(path: &str) -> Self {
        match path.rsplit('/').next().unwrap_or_default() {
            "CURRENT" | "PENDING" => Self::CatalogControl,
            s if s.starts_with("root-") => Self::CatalogRoot,
            s if s.starts_with("page-") => Self::CatalogPage,
            s if s.starts_with("manifest-") => Self::Manifest,
            s if s.starts_with("payload-") => Self::Payload,
            s if s.starts_with("query-index-") => Self::QueryIndex,
            s if s.starts_with("dictionary-catalog-") => Self::DictionaryCatalog,
            s if s.starts_with("dictionary-") => Self::Dictionary,
            _ => Self::Unknown,
        }
    }
}

#[derive(Serialize)]
struct Attempt {
    #[cfg(feature = "s3-read-observations")]
    #[serde(skip)]
    timing: Option<profile::Timing>,
    kind: &'static str,
    index: u64,
    operation: Operation,
    retry: bool,
    submitted_body_bytes: usize,
    polled_body_bytes: u64,
    component: Component,
    selected_bytes: Option<u64>,
    response_length: Option<u64>,
    service_ack: bool,
    status: Option<u16>,
    body: &'static str,
    outcome: &'static str,
}

struct Output {
    #[cfg(feature = "s3-read-observations")]
    reads: Option<BufWriter<File>>,
    writer: BufWriter<File>,
    records: u64,
    closed: SyncSender<()>,
}

impl Output {
    fn record(&mut self, mut attempt: Attempt) -> std::io::Result<()> {
        attempt.index = self
            .records
            .checked_add(1)
            .ok_or_else(|| std::io::Error::other("attempt limit"))?;
        serde_json::to_writer(&mut self.writer, &attempt)?;
        self.writer.write_all(b"\n")?;
        #[cfg(feature = "s3-read-observations")]
        if let Some(reads) = &mut self.reads {
            #[derive(Serialize)]
            struct Row<'a> {
                kind: &'static str,
                index: u64,
                #[serde(flatten)]
                timing: &'a profile::Timing,
            }
            let timing = attempt
                .timing
                .as_ref()
                .ok_or_else(|| std::io::Error::other("missing attempt time"))?;
            profile::write(
                reads,
                &Row {
                    kind: "attempt",
                    index: attempt.index,
                    timing,
                },
            )?;
        }
        self.records = attempt.index;
        Ok(())
    }

    fn finish(&mut self) -> std::io::Result<()> {
        #[cfg(feature = "s3-read-observations")]
        if let Some(reads) = &mut self.reads {
            profile::write(
                reads,
                &serde_json::json!({"kind":"end","records":self.records}),
            )?;
            reads.flush()?;
        }
        writeln!(
            self.writer,
            "{{\"kind\":\"s3_client_end\",\"records\":{}}}",
            self.records
        )?;
        self.writer.flush()
    }
}

// The two executables open one observed store on the main thread. The final
// adapter can be released by a detached owner *after* the public store drops.
// Retain only the completion signal here, never an owner of the file.
thread_local! {
    static CLOSING: Cell<Option<Receiver<()>>> = const { Cell::new(None) };
    static SELECTED: Cell<Option<u64>> = const { Cell::new(None) };
}

pub(super) fn selected_bytes() -> Option<u64> {
    SELECTED.get()
}

/// Count the union of sorted requested intervals clipped to this cache miss.
/// Only a byte count crosses into the provider task. A cache hit never enters it.
pub(crate) fn with_selection<T>(
    fetched: &Range<u64>,
    ranges: &[Range<u64>],
    read: impl FnOnce() -> T,
) -> T {
    struct Restore(Option<u64>);
    impl Drop for Restore {
        fn drop(&mut self) {
            SELECTED.set(self.0);
        }
    }
    let mut end = fetched.start;
    let mut total = 0;
    for range in ranges {
        if range.start >= fetched.end || end >= fetched.end {
            break;
        }
        let through = range.end.min(fetched.end);
        total += through.saturating_sub(end.max(range.start));
        end = end.max(through);
    }
    let _restore = Restore(SELECTED.replace(Some(total)));
    read()
}

impl S3ObjectStore {
    /// Wait on the opening thread after releasing the store and its runtime.
    /// Use once per observed launch, before opening another observed store.
    /// A timeout or incomplete file fails observation, never an object write.
    pub fn finish_client_observations() -> TelemetryResult<()> {
        if let Some(closed) = CLOSING.take() {
            closed.recv_timeout(Duration::from_secs(5)).map_err(|_| {
                TelemetryError::ObjectStore("S3 client observations did not finish".into())
            })?;
        }
        Ok(())
    }
}

pub(super) struct Capture {
    output: Mutex<Option<Output>>,
    #[cfg(feature = "s3-read-observations")]
    profile: Option<profile::Profile>,
}

impl Capture {
    fn record(&self, attempt: Attempt) {
        if let Ok(mut slot) = self.output.lock()
            && let Some(out) = slot.as_mut()
            && out.record(attempt).is_err()
        {
            // A failed witness must never turn a delivered write into a retry.
            // Suppress the trailer permanently so the reducer rejects this file.
            *slot = None;
        }
    }
}

impl Drop for Capture {
    fn drop(&mut self) {
        if let Ok(Some(out)) = self.output.get_mut()
            && out.records != 0
            && out.finish().is_ok()
        {
            let _ = out.closed.send(());
        }
    }
}

pub(super) fn configure(
    builder: AmazonS3Builder,
    path: Option<&Path>,
    #[cfg(feature = "s3-read-observations")] read_path: Option<&Path>,
) -> TelemetryResult<(AmazonS3Builder, Option<Arc<Capture>>)> {
    #[cfg(feature = "s3-read-observations")]
    if read_path.is_some() && path.is_none() {
        return Err(TelemetryError::InvalidConfiguration(
            "S3 read observations need a client ledger".into(),
        ));
    }
    let Some(path) = path else {
        return Ok((builder, None));
    };
    // object_store also uses its connector for instance metadata, token
    // refresh and Express sessions. Reuse its normal provider without
    // inspecting it. Express creates an additional client on the second build.
    if builder
        .get_config_value(&AmazonS3ConfigKey::S3Express)
        .as_deref()
        != Some("false")
    {
        return Err(TelemetryError::InvalidConfiguration(
            "S3 Express client observations are unsupported".into(),
        ));
    }
    let plain = builder.clone().build().map_err(|_| {
        TelemetryError::InvalidConfiguration("could not configure S3 client observations".into())
    })?;
    let mut options = File::options();
    options.create_new(true).write(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let file = options.open(path).map_err(|_| {
        TelemetryError::InvalidConfiguration("expected a fresh S3 client observation file".into())
    })?;
    #[cfg(feature = "s3-read-observations")]
    let reads = read_path
        .map(|path| {
            options
                .open(path)
                .map(|f| BufWriter::with_capacity(64 << 10, f))
        })
        .transpose()
        .map_err(|_| {
            TelemetryError::InvalidConfiguration("expected a fresh S3 read observation file".into())
        })?;
    let (closed, completion) = sync_channel(1);
    CLOSING.set(Some(completion));
    let capture = Arc::new(Capture {
        #[cfg(feature = "s3-read-observations")]
        profile: reads.as_ref().map(|_| profile::Profile::new()),
        output: Mutex::new(Some(Output {
            #[cfg(feature = "s3-read-observations")]
            reads,
            writer: BufWriter::with_capacity(64 << 10, file),
            records: 0,
            closed,
        })),
    });
    #[cfg(feature = "s3-read-observations")]
    profile::register(&capture);
    let builder = builder
        .with_credentials(Arc::clone(plain.credentials()))
        .with_http_connector(Connector(Arc::downgrade(&capture)));
    Ok((builder, Some(capture)))
}

struct Request {
    operation: Operation,
    pending: Option<(Arc<Capture>, Attempt)>,
}

impl Request {
    fn begin(&mut self, capture: Arc<Capture>, submitted_body_bytes: usize) {
        let retry = self.pending.is_some();
        self.finish("retried");
        #[cfg(feature = "s3-read-observations")]
        let timing = profile::Timing::begin(&capture, self.operation);
        self.pending = Some((
            capture,
            Attempt {
                #[cfg(feature = "s3-read-observations")]
                timing,
                kind: "s3_client",
                index: 0,
                operation: self.operation,
                retry,
                submitted_body_bytes,
                polled_body_bytes: 0,
                component: Component::Unknown,
                selected_bytes: None,
                response_length: None,
                service_ack: false,
                status: None,
                body: "none",
                outcome: "cancelled",
            },
        ));
    }

    fn finish(&mut self, outcome: &'static str) {
        if let Some((capture, mut attempt)) = self.pending.take() {
            attempt.outcome = outcome;
            #[cfg(feature = "s3-read-observations")]
            if let Some(timing) = attempt.timing.as_mut() {
                timing.finish(&capture);
            }
            capture.record(attempt);
        }
    }
}

impl Drop for Request {
    fn drop(&mut self) {
        self.finish("cancelled");
    }
}

tokio::task_local! {
    static RECORDING: Option<u64>;
    static REQUEST: RefCell<Request>;
}

/// Enter the marker only for stores configured with a recorder.
pub(super) async fn dispatch<F: Future>(
    enabled: bool,
    selected: Option<u64>,
    #[cfg(feature = "s3-read-observations")] dispatch: Option<profile::Dispatch>,
    operation: F,
) -> F::Output {
    if enabled {
        #[cfg(feature = "s3-read-observations")]
        if let Some(dispatch) = dispatch {
            return profile::DISPATCH
                .scope(dispatch.running(), RECORDING.scope(selected, operation))
                .await;
        }
        RECORDING.scope(selected, operation).await
    } else {
        operation.await
    }
}

pub(super) fn track<T, E>(
    operation: Operation,
    future: impl Future<Output = Result<T, E>>,
) -> impl Future<Output = Result<T, E>> {
    // Decide at creation, before a multipart task moves to a different worker.
    if RECORDING.try_with(|_| ()).is_err() {
        return Either::Left(future);
    }
    let request = RefCell::new(Request {
        operation,
        pending: None,
    });
    Either::Right(REQUEST.scope(request, async move {
        let result = future.await;
        // Complete only after the SDK has decided whether a response (even
        // HTTP 200 on multipart completion) was successful or retryable.
        REQUEST.with(|r| {
            r.borrow_mut()
                .finish(if result.is_ok() { "ok" } else { "error" })
        });
        result
    }))
}

#[derive(Debug)]
struct Connector(Weak<Capture>);

impl HttpConnector for Connector {
    fn connect(&self, options: &ClientOptions) -> object_store::Result<HttpClient> {
        Ok(HttpClient::new(Client {
            inner: ReqwestConnector::default().connect(options)?,
            capture: self.0.clone(),
        }))
    }
}

#[derive(Debug)]
struct Client {
    inner: HttpClient,
    capture: Weak<Capture>,
}

#[tonic::async_trait]
impl HttpService for Client {
    async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        let Some(capture) = self.capture.upgrade() else {
            return self.inner.execute(request).await;
        };
        if REQUEST
            .try_with(|r| {
                r.borrow_mut()
                    .begin(capture.clone(), request.body().content_length())
            })
            .is_err()
        {
            // An unscoped data request cannot be classified safely.
            if let Ok(mut out) = capture.output.lock() {
                *out = None;
            }
            return self.inner.execute(request).await;
        }
        update(|a, _capture| {
            a.component = if matches!(a.operation, Operation::List) {
                Component::CatalogControl
            } else {
                Component::from_path(request.uri().path())
            };
            if matches!(a.operation, Operation::Get) {
                a.selected_bytes = RECORDING.try_with(|n| *n).ok().flatten();
            }
        });
        let catalog_page = request.extensions().get::<catalog::Page>().is_some();
        let response = self.inner.execute(request).await?;
        let (parts, body) = response.into_parts();
        update(|a, _capture| {
            #[cfg(feature = "s3-read-observations")]
            if let Some(timing) = &mut a.timing {
                timing.headers(_capture, parts.version, body.is_end_stream());
            }
            a.status = Some(parts.status.as_u16());
            a.service_ack = parts.headers.contains_key("x-amz-request-id");
            // A HEAD Content-Length describes the object, not a response body.
            a.response_length = if matches!(a.operation, Operation::Head) || parts.status == 204 {
                Some(0)
            } else {
                parts
                    .headers
                    .get("content-length")
                    .and_then(|n| n.to_str().ok()?.parse().ok())
            };
            a.body = if body.is_end_stream() {
                "complete"
            } else {
                "incomplete"
            };
        });
        let response = HttpResponse::from_parts(parts, HttpResponseBody::new(Counted(body)));
        if catalog_page {
            catalog::bounded_page(response).await
        } else {
            Ok(response)
        }
    }
}

fn update(f: impl FnOnce(&mut Attempt, &Capture)) {
    let _ = REQUEST.try_with(|r| {
        if let Some((capture, attempt)) = &mut r.borrow_mut().pending {
            f(attempt, capture);
        }
    });
}

struct Counted(HttpResponseBody);

impl Body for Counted {
    type Data = Bytes;
    type Error = HttpError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, HttpError>>> {
        let frame = Pin::new(&mut self.0).poll_frame(cx);
        if let Poll::Ready(result) = &frame {
            update(|a, _capture| match result {
                Some(Ok(frame)) => {
                    if let Some(data) = frame.data_ref() {
                        a.polled_body_bytes += data.len() as u64;
                    }
                    #[cfg(feature = "s3-read-observations")]
                    if let Some(timing) = &mut a.timing {
                        timing.body(
                            _capture,
                            frame.data_ref().map_or(0, Bytes::len),
                            self.0.is_end_stream(),
                        );
                    }
                    if self.0.is_end_stream() {
                        a.body = "complete";
                    }
                }
                Some(Err(_)) => a.body = "error",
                None => {
                    #[cfg(feature = "s3-read-observations")]
                    if let Some(timing) = &mut a.timing {
                        timing.body(_capture, 0, true);
                    }
                    a.body = "complete";
                }
            });
        }
        frame
    }

    fn is_end_stream(&self) -> bool {
        self.0.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.0.size_hint()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn inactive_store_skips_the_request_scope() {
        let active = track(Operation::Get, async {
            Ok::<_, ()>(REQUEST.try_with(|_| ()).is_ok())
        })
        .await
        .expect("operation");
        assert!(!active);
    }

    #[test]
    fn shutdown_waits_for_detached_owner_and_rejects_an_incomplete_file() {
        let path = std::env::temp_dir().join(format!("shard-s3-close-{}", std::process::id()));
        S3ObjectStore::finish_client_observations().expect("disabled");
        for complete in [true, false] {
            let builder = AmazonS3Builder::new()
                .with_bucket_name("fixture")
                .with_skip_signature(true);
            let (_, capture) = configure(
                builder,
                Some(&path),
                #[cfg(feature = "s3-read-observations")]
                None,
            )
            .expect("fresh capture");
            let capture = capture.expect("enabled");
            let mut request = Request {
                operation: Operation::Head,
                pending: None,
            };
            request.begin(Arc::clone(&capture), 0);
            drop(request);
            assert_eq!(std::fs::metadata(&path).expect("file").len(), 0);
            let owner = std::thread::spawn(move || {
                if !complete {
                    // The recorder failed after a buffered attempt.
                    *capture.output.lock().expect("output") = None;
                }
                drop(capture);
            });
            let result = S3ObjectStore::finish_client_observations();
            assert_eq!(result.is_ok(), complete);
            let data = std::fs::read_to_string(&path).expect("settled file");
            assert_eq!(data.lines().count(), 1 + usize::from(complete));
            assert_eq!(
                data.ends_with("{\"kind\":\"s3_client_end\",\"records\":1}\n"),
                complete
            );
            owner.join().expect("owner");
            std::fs::remove_file(&path).expect("cleanup");
        }
    }

    #[test]
    fn bounded_recorder_refuses_reuse_and_does_not_grow_with_retries() {
        let path = std::env::temp_dir().join(format!("shard-s3-capture-{}", std::process::id()));
        let builder = AmazonS3Builder::new()
            .with_bucket_name("fixture")
            .with_skip_signature(true);
        assert!(
            configure(
                builder.clone().with_s3_express(true),
                Some(&path),
                #[cfg(feature = "s3-read-observations")]
                None
            )
            .is_err()
        );
        assert!(
            configure(
                builder.clone(),
                None,
                #[cfg(feature = "s3-read-observations")]
                None
            )
            .expect("disabled")
            .1
            .is_none()
        );
        let (_, capture) = configure(
            builder.clone(),
            Some(&path),
            #[cfg(feature = "s3-read-observations")]
            None,
        )
        .expect("fresh capture");
        let capture = capture.expect("enabled");
        assert!(
            configure(
                builder,
                Some(&path),
                #[cfg(feature = "s3-read-observations")]
                None
            )
            .is_err()
        );
        #[cfg(not(feature = "s3-read-observations"))]
        assert!(size_of::<Request>() <= 128);
        #[cfg(feature = "s3-read-observations")]
        assert!(size_of::<Request>() <= 256);
        let mut request = Request {
            operation: Operation::Put,
            pending: None,
        };
        for _ in 0..4096 {
            request.begin(Arc::clone(&capture), 7);
        }
        drop(request);
        {
            let slot = capture.output.lock().expect("lock");
            let out = slot.as_ref().expect("recording");
            assert_eq!(out.records, 4096);
            assert_eq!(out.writer.capacity(), 64 << 10);
            assert!(out.writer.get_ref().metadata().expect("size").len() > 64 << 10);
        }
        drop(capture);
        use std::io::{BufRead, BufReader};
        let file = File::open(&path).expect("closed capture");
        let mut lines = BufReader::new(file).lines();
        for index in 1..=4096 {
            let line = lines.next().expect("row").expect("read");
            assert!(line.len() < 512);
            assert_eq!(line.contains("\"outcome\":\"cancelled\""), index == 4096);
        }
        assert_eq!(
            lines.next().expect("end").expect("read"),
            "{\"kind\":\"s3_client_end\",\"records\":4096}"
        );
        assert!(lines.next().is_none());
        drop(lines);
        std::fs::remove_file(path).expect("cleanup");
    }
}
