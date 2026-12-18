#[cfg(feature = "s3-client-observations")]
mod observation;
#[cfg(feature = "s3-read-observations")]
pub(crate) use observation::profile as read_profile;
#[cfg(feature = "s3-client-observations")]
pub(crate) use observation::with_selection;
mod transport;
mod transport_publication;

use std::future::Future;
use std::io::Read;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::mpsc::{RecvTimeoutError, sync_channel};
use std::time::Instant;

use bytes::Bytes;
use futures_util::TryStreamExt;
use object_store::aws::AmazonS3;
use object_store::path::Path as ObjectPath;
use object_store::{
    Attribute, AttributeValue, Attributes, DynObjectStore, Error as CloudError, ObjectStore,
    ObjectStoreExt, PutMode, PutOptions, PutPayload, UpdateVersion,
};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc::UnboundedSender;
use tokio::sync::oneshot;
use tokio::task::JoinSet;

use crate::production::ReadAdmission;
use crate::tier::hash_file;
use crate::{ObjectMetadata, TelemetryError, TelemetryObjectStore, TelemetryResult};
use transport_publication::{
    MultipartWindow, PublicationBudget, PublicationRequest, PublicationReservation,
};

// Scope one provider operation through response consumption and retries.
// The normal build passes the original future through unchanged.
#[cfg(feature = "s3-client-observations")]
macro_rules! provider {
    ($operation:ident, $future:expr) => {
        observation::track(observation::Operation::$operation, $future)
    };
}

#[cfg(not(feature = "s3-client-observations"))]
macro_rules! provider {
    ($operation:ident, $future:expr) => {
        $future
    };
}

mod catalog;

/// Caller knowledge about the consistency of this reader's effective S3 endpoint.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum CatalogDiscovery {
    Exact,
    DefaultEndpoint,
    ConsistentListing,
}

const BLAKE3_METADATA_KEY: &str = "shard-telemetry-blake3";
const MULTIPART_CHUNK_BYTES: usize = 8 * 1024 * 1024;
const MULTIPART_CONCURRENCY: usize = 4;
const MULTIPART_QUEUE_CHUNKS: usize = 2;
const DEFAULT_RUNTIME_WORKER_THREADS: usize = 4;
const MAX_RUNTIME_WORKER_THREADS: usize = 64;

type CloudTaskFuture = Pin<Box<dyn Future<Output = ()> + Send + 'static>>;
type CloudTask = Box<dyn FnOnce(Arc<AmazonS3>) -> CloudTaskFuture + Send + 'static>;
type CloudOperationFuture<T> = Pin<Box<dyn Future<Output = TelemetryResult<T>> + Send>>;

/// Production S3 and S3-compatible object-store configuration.
///
/// Credentials are deliberately absent. The adapter uses the standard AWS
/// environment, workload identity, ECS, or instance-metadata credential chain.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct S3ObjectStoreConfig {
    /// S3 bucket name.
    pub bucket: String,
    /// Optional key prefix dedicated to one ShardTelemetry deployment.
    pub prefix: String,
    /// Optional AWS region override.
    pub region: Option<String>,
    /// Optional S3-compatible endpoint override.
    pub endpoint: Option<String>,
    /// Allows an explicitly configured plaintext endpoint.
    pub allow_http: bool,
    /// Uses virtual-hosted-style requests instead of path-style requests.
    pub virtual_hosted_style: bool,
}

/// Explicit HTTP request and provider retry policy for an S3 adapter.
///
/// Defaults match the pinned provider's normal 30s request, 5s connect, 180s
/// retry window and ten retries. Using this value is opt-in; the old constructors
/// continue honoring their environment-derived timeouts. Credentials keep their
/// existing provider chain and may require additional requests or refresh work.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct S3ObjectStoreTransportLimits {
    /// Positive timeout for one HTTP request, including its response body.
    pub request_timeout_ms: u64,
    /// Positive connection timeout, no greater than the request timeout.
    pub connect_timeout_ms: u64,
    /// Positive provider retry window, checked after failures before further retries.
    ///
    /// This does not preempt an in-flight request or clamp a pending backoff.
    pub retry_timeout_ms: u64,
    /// Maximum additional provider requests after the first attempt; zero disables retries.
    pub max_retries: usize,
}

/// Independent publication capacity shared by every clone of an S3 adapter.
///
/// Byte PUTs and conditional replacements charge their copied payload size.
/// File PUTs reserve a reusable transfer window before reading the source.
/// A file fitting that window needs just one conditional request.
/// Reads do not consume this reserve. Admission can wait for available capacity
/// before materializing or queuing the payload. Oversized uploads and admission
/// timeouts return object-store backpressure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct S3ObjectStorePublicationLimits {
    /// Maximum total bytes reserved for concurrent publication payloads.
    pub max_upload_bytes: usize,
    /// Maximum number of concurrently admitted uploads and conditional writes.
    pub max_concurrent_uploads: usize,
}

impl S3ObjectStorePublicationLimits {
    /// Space for one 8 MiB part, one queued chunk and one reader chunk.
    pub const MIN_UPLOAD_BYTES: usize = 3 * MULTIPART_CHUNK_BYTES;
}

impl S3ObjectStoreConfig {
    fn validate(&self) -> TelemetryResult<()> {
        if self.bucket.trim().is_empty() {
            return Err(TelemetryError::InvalidConfiguration(
                "S3 object-store bucket cannot be empty".into(),
            ));
        }
        if !self.prefix.is_empty()
            && (self.prefix.starts_with('/')
                || self.prefix.ends_with('/')
                || self
                    .prefix
                    .split('/')
                    .any(|part| part.is_empty() || matches!(part, "." | "..")))
        {
            return Err(TelemetryError::InvalidConfiguration(
                "S3 object-store prefix must contain safe nonempty path segments".into(),
            ));
        }
        if self.allow_http
            && self
                .endpoint
                .as_deref()
                .is_none_or(|endpoint| !endpoint.starts_with("http://"))
        {
            return Err(TelemetryError::InvalidConfiguration(
                "S3 allow_http requires an explicit http:// endpoint".into(),
            ));
        }
        Ok(())
    }
}

/// Rust-native S3 adapter with conditional publication and streaming uploads.
///
/// The synchronous tier contract is bridged to one asynchronous runtime. Each
/// request is spawned independently, so stripe-local callers retain concurrent
/// network I/O without constructing a Tokio runtime per shard or request.
#[derive(Clone)]
pub struct S3ObjectStore {
    sender: UnboundedSender<CloudTask>,
    #[cfg(feature = "s3-client-observations")]
    capture: Option<Arc<observation::Capture>>,
    prefix: Arc<str>,
    pub(crate) fresh_catalog: bool,
    publication: Option<Arc<PublicationBudget>>,
}

impl std::fmt::Debug for S3ObjectStore {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("S3ObjectStore")
            .field("prefix", &self.prefix)
            .finish_non_exhaustive()
    }
}

impl S3ObjectStore {
    /// Builds an S3 client and starts its shared asynchronous I/O runtime.
    pub fn open(config: S3ObjectStoreConfig) -> TelemetryResult<Self> {
        Self::open_with_threads(config, None)
    }

    /// Builds an S3 client with an optional bounded runtime worker budget.
    ///
    /// The server supplies its configured CPU budget here. Standalone callers
    /// retain the four-worker default because object-store I/O is independent
    /// of the durable store's shard count in that mode.
    pub fn open_with_threads(
        config: S3ObjectStoreConfig,
        configured_threads: Option<usize>,
    ) -> TelemetryResult<Self> {
        Self::open_configured(
            config,
            configured_threads,
            None,
            None,
            CatalogDiscovery::Exact,
        )
    }

    /// Builds an S3 client with explicit HTTP request and provider retry limits.
    ///
    /// Only request/connect timeouts and retry count/window override the standard
    /// environment-derived client. Existing constructors preserve their existing
    /// environment policy. These are per-request controls, not an end-to-end bound
    /// on queue waits, credential refresh, multiple requests or file I/O. Retain
    /// physical upload ownership until the synchronous operation actually returns.
    pub fn open_with_limits(
        config: S3ObjectStoreConfig,
        configured_threads: Option<usize>,
        limits: S3ObjectStoreTransportLimits,
    ) -> TelemetryResult<Self> {
        Self::open_configured(
            config,
            configured_threads,
            Some(limits),
            None,
            CatalogDiscovery::Exact,
        )
    }

    /// Builds an adapter that reserves capacity for PUT and multipart requests
    /// independently of reads, with optional HTTP and provider retry limits.
    ///
    /// Capacity covers upload payloads owned by the adapter. Callers still
    /// account for source buffers, storage and other work in their own budgets.
    /// Publication admission waits up to the explicit per-request timeout, or
    /// 30 seconds with default transport policy.
    pub fn open_with_publication_limits(
        config: S3ObjectStoreConfig,
        configured_threads: Option<usize>,
        transport_limits: Option<S3ObjectStoreTransportLimits>,
        publication_limits: S3ObjectStorePublicationLimits,
    ) -> TelemetryResult<Self> {
        Self::open_configured(
            config,
            configured_threads,
            transport_limits,
            Some(publication_limits),
            CatalogDiscovery::Exact,
        )
    }

    fn reserve_publication(
        &self,
        request: PublicationRequest,
    ) -> TelemetryResult<Option<Arc<PublicationReservation>>> {
        self.publication
            .as_ref()
            .map(|budget| budget.reserve(request))
            .transpose()
    }

    fn object_path(&self, key: &str) -> TelemetryResult<ObjectPath> {
        crate::tier::validate_object_key(key)?;
        let key = if self.prefix.is_empty() {
            key.to_owned()
        } else {
            format!("{}/{key}", self.prefix)
        };
        ObjectPath::parse(key)
            .map_err(|error| TelemetryError::ObjectStore(format!("invalid S3 key: {error}")))
    }

    fn execute<T: Send + 'static>(
        &self,
        operation: impl FnOnce(Arc<AmazonS3>) -> CloudOperationFuture<T> + Send + 'static,
    ) -> TelemetryResult<T> {
        self.dispatch(operation, None)
    }

    fn execute_read<T: Send + 'static>(
        &self,
        operation: impl FnOnce(Arc<AmazonS3>) -> CloudOperationFuture<T> + Send + 'static,
    ) -> TelemetryResult<T> {
        let Some(mut stop) = ReadAdmission::scan_stop() else {
            return self.dispatch(operation, ReadAdmission::current());
        };
        self.dispatch(
            move |store| {
                Box::pin(async move {
                    tokio::select! {
                        biased;
                        _ = stop.changed() => Err(read_cancelled()),
                        result = operation(store) => result,
                    }
                })
            },
            ReadAdmission::current(),
        )
    }

    /// Stream a dense range into the scan's buffer. Check the returned
    /// extent before reading any body and never grow past the requested end.
    pub(crate) fn read_span(
        &self,
        key: &str,
        range: Range<u64>,
        mut buffer: Vec<u8>,
    ) -> TelemetryResult<Vec<u8>> {
        let len = range
            .end
            .checked_sub(range.start)
            .and_then(|len| usize::try_from(len).ok())
            .ok_or(TelemetryError::RecordTooLarge)?;
        let path = self.object_path(key)?;
        let key = key.to_owned();
        self.execute_read(move |store| {
            Box::pin(provider!(Get, async move {
                let options = object_store::GetOptions::new().with_range(Some(range.clone()));
                let result = store
                    .get_opts(&path, options)
                    .await
                    .map_err(|error| cloud_error("read range", &key, error))?;
                let invalid = || {
                    TelemetryError::ObjectStore(
                        "S3 response does not match the requested scan extent".into(),
                    )
                };
                if result.range != range {
                    return Err(invalid());
                }
                buffer.clear();
                buffer
                    .try_reserve_exact(len)
                    .map_err(|_| TelemetryError::RecordTooLarge)?;
                let mut stream = result.into_stream();
                while let Some(bytes) = stream
                    .try_next()
                    .await
                    .map_err(|error| cloud_error("read range body", &key, error))?
                {
                    if bytes.len() > len - buffer.len() {
                        return Err(invalid());
                    }
                    buffer.extend_from_slice(&bytes);
                }
                if buffer.len() != len {
                    return Err(invalid());
                }
                Ok(buffer)
            }))
        })
    }

    fn dispatch<T: Send + 'static>(
        &self,
        operation: impl FnOnce(Arc<AmazonS3>) -> CloudOperationFuture<T> + Send + 'static,
        read: Option<Arc<ReadAdmission>>,
    ) -> TelemetryResult<T> {
        let deadline = read.as_deref().map(ReadAdmission::deadline);
        if deadline.is_some_and(|deadline| deadline <= Instant::now()) {
            return Err(read_deadline_error());
        }
        if read.as_deref().is_some_and(ReadAdmission::is_cancelled) {
            return Err(read_cancelled());
        }
        let (response, receiver) = sync_channel(1);
        #[cfg(feature = "s3-client-observations")]
        let capture = self.capture.clone();
        #[cfg(feature = "s3-client-observations")]
        let selected = observation::selected_bytes();
        #[cfg(feature = "s3-read-observations")]
        let dispatch = capture
            .as_ref()
            .and_then(|sink| read_profile::Dispatch::queued(sink, read.as_deref()));
        self.sender
            .send(Box::new(move |store| {
                Box::pin(async move {
                    #[cfg(feature = "s3-client-observations")]
                    let operation = |store| {
                        observation::dispatch(
                            capture.is_some(),
                            selected,
                            #[cfg(feature = "s3-read-observations")]
                            dispatch,
                            async move { operation(store).await },
                        )
                    };
                    let result = match read.as_deref() {
                        Some(lease) if lease.deadline() <= Instant::now() => Err(read_deadline_error()),
                        Some(lease) => tokio::select! {
                            // A queued read can already have lost its caller. Check
                            // before polling the provider, including resumed ranges.
                            biased;
                            _ = lease.cancelled() => Err(read_cancelled()),
                            outcome = tokio::time::timeout_at(lease.deadline().into(), operation(store)) => {
                                outcome.map_err(|_| read_deadline_error()).and_then(std::convert::identity)
                            }
                        },
                        None => operation(store).await,
                    };
                    // A settled caller may immediately close the last store handle.
                    #[cfg(feature = "s3-client-observations")]
                    drop(capture);
                    let _ = response.send(result);
                    // A timed-out synchronous caller may already have left.
                    // Keep the lease until the provider and its buffers settle.
                    drop(read);
                })
            }))
            .map_err(|_| TelemetryError::ObjectStore("S3 runtime is unavailable".into()))?;
        let result = match deadline {
            Some(deadline) => receiver
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .map_err(|error| match error {
                    RecvTimeoutError::Timeout => read_deadline_error(),
                    RecvTimeoutError::Disconnected => abandoned_operation(),
                })?,
            None => receiver.recv().map_err(|_| abandoned_operation())?,
        };
        match result {
            Err(TelemetryError::ObjectStoreUnavailable(message)) if self.publication.is_none() => {
                Err(TelemetryError::ObjectStore(message))
            }
            result => result,
        }
    }
}

// Reclaim an exclusively owned provider allocation. Keep only the selected
// bytes when a small response is a view into a larger network buffer.
fn exact_response(bytes: Bytes) -> Vec<u8> {
    Vec::from(bytes).into_boxed_slice().into_vec()
}

fn read_cancelled() -> TelemetryError {
    TelemetryError::QueryWorkerUnavailable("scan consumer stopped".into())
}

fn read_deadline_error() -> TelemetryError {
    TelemetryError::QueryWorkerUnavailable("S3 query read deadline exceeded".into())
}

fn abandoned_operation() -> TelemetryError {
    TelemetryError::ObjectStore("S3 operation was abandoned".into())
}

impl S3ObjectStore {
    pub(crate) fn restrict_transfers(
        &mut self,
        workers: usize,
        bytes: usize,
    ) -> TelemetryResult<()> {
        self.publication
            .as_mut()
            .and_then(Arc::get_mut)
            .ok_or_else(|| {
                TelemetryError::InvalidConfiguration(
                    "S3 transfer capacity must be set before sharing".into(),
                )
            })?
            .restrict_transfers(workers, bytes)
    }

    fn put_immutable(
        &self,
        key: &str,
        path: ObjectPath,
        bytes: Bytes,
        reservation: Option<Arc<PublicationReservation>>,
    ) -> TelemetryResult<ObjectMetadata> {
        let key = key.to_owned();
        let digest = blake3::hash(&bytes).to_hex().to_string();
        self.execute(move |store| {
            Box::pin(async move {
                let _reservation = reservation;
                let options = PutOptions {
                    mode: PutMode::Create,
                    attributes: digest_attributes(&digest),
                    ..PutOptions::default()
                };
                let size = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
                match provider!(Put, store.put_opts(&path, PutPayload::from(bytes), options)).await
                {
                    Ok(result) => Ok(metadata_from_put(size, result, digest)),
                    Err(CloudError::AlreadyExists { .. }) => {
                        let existing = provider!(Get, store.get(&path))
                            .await
                            .map_err(|error| cloud_error("read immutable retry", &key, error))?;
                        if existing.meta.size != size
                            || existing_digest(&existing.attributes).as_deref() != Some(&digest)
                        {
                            return Err(TelemetryError::ObjectStore(format!(
                                "immutable S3 object key {key} already contains different bytes"
                            )));
                        }
                        Ok(metadata_from_meta(&existing.meta, digest))
                    }
                    Err(error) => Err(cloud_error("create immutable", &key, error)),
                }
            })
        })
    }
}

impl TelemetryObjectStore for S3ObjectStore {
    fn put_bytes_if_absent(&self, key: &str, bytes: &[u8]) -> TelemetryResult<ObjectMetadata> {
        let path = self.object_path(key)?;
        let reservation = self.reserve_publication(PublicationRequest::Bytes(bytes.len()))?;
        self.put_immutable(
            key,
            path,
            copy_upload_payload(bytes, reservation.as_ref()),
            reservation,
        )
    }

    fn put_file_if_absent(&self, key: &str, source: &Path) -> TelemetryResult<ObjectMetadata> {
        let reservation = self.reserve_publication(PublicationRequest::File)?;
        let path = self.object_path(key)?;
        let mut file = std::fs::File::open(source).map_err(source_error)?;
        let length = file.metadata().map_err(source_error)?.len();
        let limit = reservation
            .as_ref()
            .map_or(MULTIPART_CHUNK_BYTES, |r| r.file_limit());
        if let Ok(size) = usize::try_from(length)
            && size <= limit
        {
            let mut buffer = file_buffer(reservation.as_ref(), size);
            file.read_exact(&mut buffer).map_err(source_error)?;
            check_eof(&mut file)?;
            let bytes = match &reservation {
                Some(permit) => permit.retain_payload(buffer, None),
                None => Bytes::from(buffer),
            };
            return self.put_immutable(key, path, bytes, reservation);
        }
        drop(file);
        if let Some(permit) = &reservation
            && !permit.serial_parts()
        {
            permit.discard_buffer();
        }
        let expected = hash_file(source)?;
        let key = key.to_owned();
        let source = source.to_path_buf();
        self.execute(move |store| {
            Box::pin(async move {
                match provider!(Get, store.get(&path)).await {
                    Ok(existing) => {
                        if existing.meta.size != expected.bytes
                            || existing_digest(&existing.attributes).as_deref()
                                != Some(&expected.content_digest)
                        {
                            return Err(TelemetryError::ObjectStore(format!(
                                "immutable S3 object key {key} already contains different bytes"
                            )));
                        }
                        return Ok(metadata_from_meta(&existing.meta, expected.content_digest));
                    }
                    Err(CloudError::NotFound { .. }) => {}
                    Err(error) => return Err(cloud_error("inspect immutable", &key, error)),
                }
                upload_file(
                    store.as_ref(),
                    &path,
                    &source,
                    expected.bytes,
                    &expected.content_digest,
                    &key,
                    reservation,
                )
                .await
            })
        })
    }

    fn get(&self, key: &str, max_bytes: u64) -> TelemetryResult<Vec<u8>> {
        let path = self.object_path(key)?;
        let key = key.to_owned();
        self.execute_read(move |store| {
            Box::pin(provider!(Get, async move {
                let result = store
                    .get(&path)
                    .await
                    .map_err(|error| cloud_error("read", &key, error))?;
                if result.meta.size > max_bytes {
                    return Err(TelemetryError::ObjectStore(format!(
                        "object {key} is {} bytes, exceeding read limit {max_bytes}",
                        result.meta.size
                    )));
                }
                result
                    .bytes()
                    .await
                    .map(exact_response)
                    .map_err(|error| cloud_error("read body", &key, error))
            }))
        })
    }

    fn get_range(&self, key: &str, range: Range<u64>) -> TelemetryResult<Vec<u8>> {
        if range.start > range.end {
            return Err(TelemetryError::ObjectStore(
                "object byte range starts after its end".into(),
            ));
        }
        let path = self.object_path(key)?;
        let key = key.to_owned();
        self.execute_read(move |store| {
            Box::pin(provider!(Get, async move {
                store
                    .get_range(&path, range)
                    .await
                    .map(exact_response)
                    .map_err(|error| cloud_error("read range", &key, error))
            }))
        })
    }

    fn head(&self, key: &str) -> TelemetryResult<Option<ObjectMetadata>> {
        let path = self.object_path(key)?;
        let key = key.to_owned();
        self.execute_read(move |store| {
            Box::pin(async move {
                match provider!(Head, store.head(&path)).await {
                    Ok(metadata) => Ok(Some(metadata_from_meta(&metadata, String::new()))),
                    Err(CloudError::NotFound { .. }) => Ok(None),
                    Err(error) => Err(cloud_error("inspect", &key, error)),
                }
            })
        })
    }

    fn delete(&self, key: &str) -> TelemetryResult<()> {
        let path = self.object_path(key)?;
        let key = key.to_owned();
        self.execute(move |store| {
            Box::pin(async move {
                match provider!(Delete, store.delete(&path)).await {
                    Ok(()) | Err(CloudError::NotFound { .. }) => Ok(()),
                    Err(error) => Err(cloud_error("delete", &key, error)),
                }
            })
        })
    }

    fn compare_and_swap(
        &self,
        key: &str,
        expected_version: Option<&str>,
        bytes: &[u8],
    ) -> TelemetryResult<ObjectMetadata> {
        let path = self.object_path(key)?;
        let key = key.to_owned();
        let expected = expected_version.map(decode_version).transpose()?;
        let reservation = self.reserve_publication(PublicationRequest::Bytes(bytes.len()))?;
        let bytes = copy_upload_payload(bytes, reservation.as_ref());
        let digest = blake3::hash(&bytes).to_hex().to_string();
        self.execute(move |store| {
            Box::pin(async move {
                let _reservation = reservation;
                let mode = expected.clone().map_or(PutMode::Create, PutMode::Update);
                let options = PutOptions {
                    mode,
                    attributes: digest_attributes(&digest),
                    ..PutOptions::default()
                };
                match provider!(Put, store.put_opts(&path, bytes.clone().into(), options)).await {
                    Ok(result) => Ok(metadata_from_put(
                        u64::try_from(bytes.len()).unwrap_or(u64::MAX),
                        result,
                        digest,
                    )),
                    Err(
                        error
                        @ (CloudError::AlreadyExists { .. } | CloudError::Precondition { .. }),
                    ) => {
                        let observed = match provider!(Head, store.head(&path)).await {
                            Ok(metadata) => Some(version_token(
                                metadata.e_tag.as_deref(),
                                metadata.version.as_deref(),
                            )),
                            Err(CloudError::NotFound { .. }) => None,
                            Err(head_error) => {
                                return Err(cloud_error("inspect stale", &key, head_error));
                            }
                        };
                        let _ = error;
                        Err(TelemetryError::StaleCatalog {
                            expected: expected_version_token(expected.as_ref()),
                            observed,
                        })
                    }
                    Err(error) => Err(cloud_error("conditional replace", &key, error)),
                }
            })
        })
    }
}

fn copy_upload_payload(bytes: &[u8], reservation: Option<&Arc<PublicationReservation>>) -> Bytes {
    match reservation {
        Some(reservation) => reservation.retain_payload(bytes.to_vec(), None),
        None => Bytes::copy_from_slice(bytes),
    }
}

async fn upload_file(
    store: &DynObjectStore,
    path: &ObjectPath,
    source: &Path,
    expected_bytes: u64,
    digest: &str,
    key: &str,
    reservation: Option<Arc<PublicationReservation>>,
) -> TelemetryResult<ObjectMetadata> {
    let options = object_store::PutMultipartOptions {
        attributes: digest_attributes(digest),
        ..Default::default()
    };
    let mut upload = provider!(MultipartStart, store.put_multipart_opts(path, options))
        .await
        .map_err(|error| cloud_error("start multipart upload", key, error))?;
    let window = match &reservation {
        Some(permit) if permit.serial_parts() => MultipartWindow {
            in_flight: 1,
            queued: 1,
        },
        Some(permit) => permit.multipart_window(),
        None => MultipartWindow::LEGACY,
    };
    let (sender, receiver) = tokio::sync::mpsc::channel(window.queued);
    let reader_source = source.to_path_buf();
    let reader_reservation = reservation.clone();
    let reader = tokio::task::spawn_blocking(move || {
        read_file_chunks(reader_source, expected_bytes, sender, reader_reservation)
    });
    let parts_result = upload_parts(upload.as_mut(), receiver, window.in_flight, key).await;
    let reader_result = reader
        .await
        .map_err(|error| TelemetryError::StorageIo(format!("join S3 file reader: {error}")))
        .and_then(std::convert::identity);
    if let Err(error) = parts_result.and(reader_result) {
        return Err(abort_upload(upload.as_mut(), error, key).await);
    }
    let result = match provider!(MultipartComplete, upload.complete()).await {
        Ok(result) => result,
        Err(error) => {
            let error = cloud_error("complete multipart upload", key, error);
            return Err(abort_upload(upload.as_mut(), error, key).await);
        }
    };
    let observed = hash_file(source)?;
    if observed.bytes != expected_bytes || observed.content_digest != digest {
        let _ = provider!(Delete, store.delete(path)).await;
        return Err(TelemetryError::CorruptTier(
            "S3 multipart source changed while it was uploaded".into(),
        ));
    }
    Ok(metadata_from_put(expected_bytes, result, digest.to_owned()))
}

async fn upload_parts(
    upload: &mut dyn object_store::MultipartUpload,
    mut receiver: tokio::sync::mpsc::Receiver<FileUploadChunk>,
    in_flight: usize,
    key: &str,
) -> TelemetryResult<()> {
    let mut parts = JoinSet::new();
    let result = async {
        loop {
            // Wait for a slot before receiving a chunk so the scheduler
            // never holds an additional chunk outside the reader and queue.
            if parts.len() >= in_flight
                && let Some(result) = parts.join_next().await
            {
                flatten_part_result(result, key)?;
            }
            let Some(chunk) = receiver.recv().await else {
                break;
            };
            let part = provider!(
                MultipartPart,
                upload.put_part(PutPayload::from(chunk.bytes))
            );
            parts.spawn(async move {
                let result = part.await;
                if result.is_ok()
                    && let Some(released) = chunk.released
                {
                    // A provider's transport may still own the request body
                    // when its response arrives. Keep the slot until it drops.
                    let _ = released.await;
                }
                result
            });
        }
        while let Some(result) = parts.join_next().await {
            flatten_part_result(result, key)?;
        }
        Ok(())
    }
    .await;
    drop(receiver);
    parts.shutdown().await;
    result
}

fn flatten_part_result(
    result: Result<object_store::Result<()>, tokio::task::JoinError>,
    key: &str,
) -> TelemetryResult<()> {
    result
        .map_err(|error| {
            TelemetryError::ObjectStore(format!("join S3 multipart task for {key}: {error}"))
        })?
        .map_err(|error| cloud_error("upload multipart part", key, error))
}

async fn abort_upload(
    upload: &mut dyn object_store::MultipartUpload,
    primary: TelemetryError,
    key: &str,
) -> TelemetryError {
    match provider!(MultipartAbort, upload.abort()).await {
        Ok(()) => primary,
        Err(error) => {
            let retryable = matches!(&primary, TelemetryError::ObjectStoreUnavailable(_))
                && matches!(&error, CloudError::Generic { .. });
            let message = format!("{primary}; abort S3 multipart upload for {key}: {error}");
            if retryable {
                TelemetryError::ObjectStoreUnavailable(message)
            } else {
                TelemetryError::ObjectStore(message)
            }
        }
    }
}

struct FileUploadChunk {
    bytes: Bytes,
    released: Option<oneshot::Receiver<()>>,
}

fn source_error(error: std::io::Error) -> TelemetryError {
    TelemetryError::StorageIo(format!("read S3 source: {error}"))
}

fn check_eof(file: &mut std::fs::File) -> TelemetryResult<()> {
    if file.read(&mut [0]).map_err(source_error)? != 0 {
        return Err(TelemetryError::CorruptTier(
            "S3 source grew during transfer".into(),
        ));
    }
    Ok(())
}

fn file_buffer(reservation: Option<&Arc<PublicationReservation>>, size: usize) -> Vec<u8> {
    reservation.map_or_else(|| vec![0; size], |r| r.file_buffer(size))
}

fn read_file_chunks(
    source: PathBuf,
    mut remaining: u64,
    sender: tokio::sync::mpsc::Sender<FileUploadChunk>,
    reservation: Option<Arc<PublicationReservation>>,
) -> TelemetryResult<()> {
    let mut file = std::fs::File::open(&source).map_err(source_error)?;
    while remaining != 0 {
        let size = remaining.min(MULTIPART_CHUNK_BYTES as u64) as usize;
        let mut chunk = file_buffer(reservation.as_ref(), size);
        file.read_exact(&mut chunk).map_err(source_error)?;
        remaining -= size as u64;
        let mut reuse = None;
        let chunk = match &reservation {
            Some(reservation) => {
                let (settled, released) = oneshot::channel();
                let released = if reservation.serial_parts() {
                    reuse = Some(released);
                    None
                } else {
                    Some(released)
                };
                FileUploadChunk {
                    bytes: reservation.retain_payload(chunk, Some(settled)),
                    released,
                }
            }
            None => FileUploadChunk {
                bytes: Bytes::from(chunk),
                released: None,
            },
        };
        if sender.blocking_send(chunk).is_err() {
            return Ok(());
        }
        // For a single-slot file lane the reader, rather than the scheduler,
        // waits for the provider's last retry handle before reusing the bytes.
        if let Some(settled) = reuse {
            let _ = settled.blocking_recv();
        }
    }
    check_eof(&mut file)
}

fn digest_attributes(digest: &str) -> Attributes {
    let mut attributes = Attributes::new();
    attributes.insert(
        Attribute::Metadata(BLAKE3_METADATA_KEY.into()),
        AttributeValue::from(digest.to_owned()),
    );
    attributes
}

fn existing_digest(attributes: &Attributes) -> Option<String> {
    attributes
        .get(&Attribute::Metadata(BLAKE3_METADATA_KEY.into()))
        .map(|value| value.as_ref().to_owned())
}

fn metadata_from_put(
    bytes: u64,
    result: object_store::PutResult,
    content_digest: String,
) -> ObjectMetadata {
    ObjectMetadata {
        bytes,
        version_token: version_token(result.e_tag.as_deref(), result.version.as_deref()),
        content_digest,
    }
}

fn metadata_from_meta(
    metadata: &object_store::ObjectMeta,
    content_digest: String,
) -> ObjectMetadata {
    ObjectMetadata {
        bytes: metadata.size,
        version_token: version_token(metadata.e_tag.as_deref(), metadata.version.as_deref()),
        content_digest,
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CloudVersion {
    e_tag: Option<String>,
    version: Option<String>,
}

fn version_token(e_tag: Option<&str>, version: Option<&str>) -> String {
    serde_json::to_string(&CloudVersion {
        e_tag: e_tag.map(str::to_owned),
        version: version.map(str::to_owned),
    })
    .expect("cloud version contains only strings")
}

fn decode_version(encoded: &str) -> TelemetryResult<UpdateVersion> {
    let version: CloudVersion = serde_json::from_str(encoded)
        .map_err(|_| TelemetryError::ObjectStore("S3 catalog version token is malformed".into()))?;
    Ok(UpdateVersion {
        e_tag: version.e_tag,
        version: version.version,
    })
}

fn expected_version_token(version: Option<&UpdateVersion>) -> Option<String> {
    version.map(|version| version_token(version.e_tag.as_deref(), version.version.as_deref()))
}

fn cloud_error(operation: &str, key: &str, error: CloudError) -> TelemetryError {
    let message = format!("{operation} S3 object {key}: {error}");
    if matches!(error, CloudError::Generic { .. }) {
        TelemetryError::ObjectStoreUnavailable(message)
    } else {
        TelemetryError::ObjectStore(message)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn configuration_rejects_ambiguous_or_plaintext_locations() {
        let base = S3ObjectStoreConfig {
            bucket: "bucket".into(),
            prefix: "deployment-a".into(),
            region: Some("us-east-1".into()),
            endpoint: None,
            allow_http: false,
            virtual_hosted_style: false,
        };
        assert!(base.validate().is_ok());
        assert!(
            S3ObjectStoreConfig {
                prefix: String::new(),
                ..base.clone()
            }
            .validate()
            .is_ok()
        );
        assert!(
            S3ObjectStoreConfig {
                prefix: "/bad".into(),
                ..base.clone()
            }
            .validate()
            .is_err()
        );
        assert!(
            S3ObjectStoreConfig {
                endpoint: Some("https://example.com".into()),
                allow_http: true,
                ..base
            }
            .validate()
            .is_err()
        );
    }

    #[test]
    fn runtime_worker_budget_is_bounded_before_client_creation() {
        let config = S3ObjectStoreConfig {
            bucket: "bucket".into(),
            prefix: String::new(),
            region: Some("us-east-1".into()),
            endpoint: None,
            allow_http: false,
            virtual_hosted_style: false,
        };
        assert!(S3ObjectStore::open_with_threads(config.clone(), Some(0)).is_err());
        assert!(S3ObjectStore::open_with_threads(config, Some(65)).is_err());
    }

    #[test]
    fn cloud_version_round_trips_both_s3_preconditions() {
        let encoded = version_token(Some("etag"), Some("version"));
        let decoded = decode_version(&encoded).expect("version decodes");
        assert_eq!(decoded.e_tag.as_deref(), Some("etag"));
        assert_eq!(decoded.version.as_deref(), Some("version"));
    }
}
