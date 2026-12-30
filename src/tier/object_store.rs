use super::*;

/// Metadata returned for one object-store object.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectMetadata {
    /// Exact object length in bytes.
    pub bytes: u64,
    /// Opaque object-store version used for conditional publication.
    ///
    /// This is deliberately not treated as a content checksum. For example,
    /// an S3 multipart ETag is a version token but is not a BLAKE3 digest.
    pub version_token: String,
    /// Lowercase BLAKE3 digest calculated over the complete object contents.
    pub content_digest: String,
}

/// Minimal object-store contract needed by the ShardTelemetry tier.
///
/// Immutable data uses put-if-absent operations. The small `CURRENT` and
/// `PENDING` control objects use object-version compare-and-swap.
pub trait TelemetryObjectStore: Send + Sync {
    /// Creates an immutable object from bytes, or verifies an identical retry.
    fn put_bytes_if_absent(&self, key: &str, bytes: &[u8]) -> TelemetryResult<ObjectMetadata>;

    /// Creates an immutable object from a local file without buffering it all.
    fn put_file_if_absent(&self, key: &str, source: &Path) -> TelemetryResult<ObjectMetadata>;

    /// Reads an entire object subject to a caller-provided allocation limit.
    fn get(&self, key: &str, max_bytes: u64) -> TelemetryResult<Vec<u8>>;

    /// Reads exactly one byte range from an object.
    fn get_range(&self, key: &str, range: Range<u64>) -> TelemetryResult<Vec<u8>>;

    /// Returns object metadata, or `None` when the key is absent.
    fn head(&self, key: &str) -> TelemetryResult<Option<ObjectMetadata>>;

    /// Deletes one exact object key.
    ///
    /// Deletion is idempotent: an already absent key is a successful outcome.
    /// Catalog ownership code never calls this with a discovered or listed key.
    fn delete(&self, key: &str) -> TelemetryResult<()>;

    /// Conditionally replaces a small mutable object.
    fn compare_and_swap(
        &self,
        key: &str,
        expected_version: Option<&str>,
        bytes: &[u8],
    ) -> TelemetryResult<ObjectMetadata>;
}

#[derive(Debug, Default)]
struct ObjectStoreCounters {
    repack: std::sync::OnceLock<Mutex<Weak<repack::Queue>>>,
    put_requests: AtomicU64,
    put_bytes: AtomicU64,
    get_requests: AtomicU64,
    get_bytes: AtomicU64,
    range_requests: AtomicU64,
    range_bytes: AtomicU64,
    head_requests: AtomicU64,
    compare_and_swaps: AtomicU64,
    delete_requests: AtomicU64,
    failures: AtomicU64,
}

/// Process-local exact-key operation counters shared by all stripe owners.
/// S3 discovery pages are reported separately in the catalog startup summary
/// and by the optional S3 client observation feature.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ObjectStoreStats {
    /// Immutable byte and file put attempts.
    pub put_requests: u64,
    /// Source bytes accepted by successful put operations.
    pub put_bytes: u64,
    /// Complete-object read attempts.
    pub get_requests: u64,
    /// Bytes returned by complete-object reads.
    pub get_bytes: u64,
    /// Byte-range read attempts.
    pub range_requests: u64,
    /// Bytes returned by byte-range reads.
    pub range_bytes: u64,
    /// Metadata lookup attempts.
    pub head_requests: u64,
    /// Conditional `CURRENT` publication attempts.
    pub compare_and_swaps: u64,
    /// Exact-key idempotent deletion attempts.
    pub delete_requests: u64,
    /// Failed exact-key operations of any kind.
    pub failures: u64,
}

/// Cloneable type-erased object-store handle used by production stripe owners.
#[derive(Clone)]
pub struct SharedTelemetryObjectStore {
    inner: Arc<dyn TelemetryObjectStore>,
    // Production can stream a response into a caller's allocation. Third-party
    // adapters keep the existing, object-safe range contract.
    s3: Option<Arc<crate::S3ObjectStore>>,
    counters: Arc<ObjectStoreCounters>,
}

// Keep accounting attached to the operation even if the scan fails while
// another payload is on its way. Dropping a pending range cancels that GET.
pub(super) struct PendingRange {
    task: Option<crate::s3_object_store::PendingSpan>,
    counters: Arc<ObjectStoreCounters>,
}

impl PendingRange {
    pub(super) fn finish(mut self) -> TelemetryResult<crate::s3_object_store::Transfer> {
        let result = self.task.take().expect("owned pending range").finish();
        match &result {
            Ok(response) => self
                .counters
                .range_bytes
                .fetch_add(response.bytes.len() as u64, Ordering::Relaxed),
            Err(_) => self.counters.failures.fetch_add(1, Ordering::Relaxed),
        };
        result
    }
}

impl Drop for PendingRange {
    fn drop(&mut self) {
        if self.task.is_some() {
            self.counters.failures.fetch_add(1, Ordering::Relaxed);
        }
    }
}

impl SharedTelemetryObjectStore {
    pub(super) fn can_upload_chunks(&self) -> bool {
        self.s3.is_some()
    }

    pub(crate) fn put_chunks(
        &self,
        key: &str,
        chunks: Vec<bytes::Bytes>,
        expected: &ObjectMetadata,
    ) -> TelemetryResult<ObjectMetadata> {
        let store = self.s3.as_ref().ok_or(TelemetryError::InvalidConfig(
            "sealed chunks require the original S3 adapter",
        ))?;
        self.count_upload(|| store.put_chunks(key, chunks, expected))
    }

    fn count_upload(
        &self,
        write: impl FnOnce() -> TelemetryResult<ObjectMetadata>,
    ) -> TelemetryResult<ObjectMetadata> {
        self.counters.put_requests.fetch_add(1, Ordering::Relaxed);
        let result = write();
        self.record_failure(&result);
        if let Ok(metadata) = &result {
            self.counters
                .put_bytes
                .fetch_add(metadata.bytes, Ordering::Relaxed);
        }
        result
    }

    pub(crate) fn can_prefetch(&self) -> bool {
        self.s3.is_some()
    }

    pub(super) fn prefetch_range(
        &self,
        key: &str,
        range: Range<u64>,
        buffer: &mut Vec<u8>,
    ) -> TelemetryResult<Option<PendingRange>> {
        let Some(s3) = &self.s3 else {
            return Ok(None);
        };
        self.counters.range_requests.fetch_add(1, Ordering::Relaxed);
        let pending = s3.prefetch_span(key, range, std::mem::take(buffer));
        self.record_failure(&pending);
        Ok(Some(PendingRange {
            task: Some(pending?),
            counters: Arc::clone(&self.counters),
        }))
    }

    pub(crate) fn observe_repacks(&self, queue: &Arc<repack::Queue>) {
        let slot = self.counters.repack.get_or_init(Mutex::default);
        *slot.lock().unwrap_or_else(|err| err.into_inner()) = Arc::downgrade(queue);
    }

    pub(crate) fn repack_scan(&self) -> Option<repack::Scan> {
        let queue = self.counters.repack.get()?.try_lock().ok()?.upgrade()?;
        Some(repack::Scan::new(queue))
    }

    /// Wraps an object-store adapter for use by independently owned stripes.
    #[must_use]
    pub fn new(store: Arc<dyn TelemetryObjectStore>) -> Self {
        Self {
            inner: store,
            s3: None,
            counters: Arc::new(ObjectStoreCounters::default()),
        }
    }

    pub(crate) fn for_s3(store: crate::S3ObjectStore) -> Self {
        let store = Arc::new(store);
        Self {
            inner: store.clone(),
            s3: Some(store),
            counters: Arc::new(ObjectStoreCounters::default()),
        }
    }

    pub(super) fn fresh_catalog_reader(&self) -> Option<&crate::S3ObjectStore> {
        self.s3.as_deref().filter(|store| store.fresh_catalog)
    }

    pub(in crate::tier) fn read_span(
        &self,
        key: &str,
        range: Range<u64>,
        buffer: Vec<u8>,
    ) -> TelemetryResult<Vec<u8>> {
        let Some(s3) = &self.s3 else {
            drop(buffer);
            return self.get_range(key, range);
        };
        self.count_range(|| s3.read_span(key, range, buffer))
    }

    fn count_range(
        &self,
        read: impl FnOnce() -> TelemetryResult<Vec<u8>>,
    ) -> TelemetryResult<Vec<u8>> {
        self.counters.range_requests.fetch_add(1, Ordering::Relaxed);
        let result = read();
        self.record_failure(&result);
        if let Ok(bytes) = &result {
            self.counters.range_bytes.fetch_add(
                u64::try_from(bytes.len()).unwrap_or(u64::MAX),
                Ordering::Relaxed,
            );
        }
        result
    }

    /// Returns operation and transfer counters shared by every clone.
    #[must_use]
    pub fn stats(&self) -> ObjectStoreStats {
        ObjectStoreStats {
            put_requests: self.counters.put_requests.load(Ordering::Relaxed),
            put_bytes: self.counters.put_bytes.load(Ordering::Relaxed),
            get_requests: self.counters.get_requests.load(Ordering::Relaxed),
            get_bytes: self.counters.get_bytes.load(Ordering::Relaxed),
            range_requests: self.counters.range_requests.load(Ordering::Relaxed),
            range_bytes: self.counters.range_bytes.load(Ordering::Relaxed),
            head_requests: self.counters.head_requests.load(Ordering::Relaxed),
            compare_and_swaps: self.counters.compare_and_swaps.load(Ordering::Relaxed),
            delete_requests: self.counters.delete_requests.load(Ordering::Relaxed),
            failures: self.counters.failures.load(Ordering::Relaxed),
        }
    }

    fn record_failure<T>(&self, result: &TelemetryResult<T>) {
        if result.is_err() {
            self.counters.failures.fetch_add(1, Ordering::Relaxed);
        }
    }
}

impl std::fmt::Debug for SharedTelemetryObjectStore {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("SharedTelemetryObjectStore(..)")
    }
}

impl From<LocalObjectStore> for SharedTelemetryObjectStore {
    fn from(store: LocalObjectStore) -> Self {
        Self::new(Arc::new(store))
    }
}

impl TelemetryObjectStore for SharedTelemetryObjectStore {
    fn put_bytes_if_absent(&self, key: &str, bytes: &[u8]) -> TelemetryResult<ObjectMetadata> {
        self.counters.put_requests.fetch_add(1, Ordering::Relaxed);
        let result = self.inner.put_bytes_if_absent(key, bytes);
        self.record_failure(&result);
        if result.is_ok() {
            self.counters.put_bytes.fetch_add(
                u64::try_from(bytes.len()).unwrap_or(u64::MAX),
                Ordering::Relaxed,
            );
        }
        result
    }

    fn put_file_if_absent(&self, key: &str, source: &Path) -> TelemetryResult<ObjectMetadata> {
        self.count_upload(|| self.inner.put_file_if_absent(key, source))
    }

    fn get(&self, key: &str, max_bytes: u64) -> TelemetryResult<Vec<u8>> {
        self.counters.get_requests.fetch_add(1, Ordering::Relaxed);
        let result = self.inner.get(key, max_bytes);
        self.record_failure(&result);
        if let Ok(bytes) = &result {
            self.counters.get_bytes.fetch_add(
                u64::try_from(bytes.len()).unwrap_or(u64::MAX),
                Ordering::Relaxed,
            );
        }
        result
    }

    fn get_range(&self, key: &str, range: Range<u64>) -> TelemetryResult<Vec<u8>> {
        self.count_range(|| self.inner.get_range(key, range))
    }

    fn head(&self, key: &str) -> TelemetryResult<Option<ObjectMetadata>> {
        self.counters.head_requests.fetch_add(1, Ordering::Relaxed);
        let result = self.inner.head(key);
        self.record_failure(&result);
        result
    }

    fn delete(&self, key: &str) -> TelemetryResult<()> {
        self.counters
            .delete_requests
            .fetch_add(1, Ordering::Relaxed);
        let result = self.inner.delete(key);
        self.record_failure(&result);
        result
    }

    fn compare_and_swap(
        &self,
        key: &str,
        expected_version: Option<&str>,
        bytes: &[u8],
    ) -> TelemetryResult<ObjectMetadata> {
        self.counters
            .compare_and_swaps
            .fetch_add(1, Ordering::Relaxed);
        let result = self.inner.compare_and_swap(key, expected_version, bytes);
        self.record_failure(&result);
        result
    }
}

/// Filesystem implementation of [`TelemetryObjectStore`] used for local operation
/// and deterministic testing of S3-style immutable publication.
#[derive(Debug, Clone)]
pub struct LocalObjectStore {
    root: PathBuf,
}

impl LocalObjectStore {
    /// Opens or creates a local object-store root.
    pub fn open(root: impl AsRef<Path>) -> TelemetryResult<Self> {
        let root = root.as_ref().to_path_buf();
        fs::create_dir_all(&root)
            .map_err(|error| storage_io("create local object-store root", error))?;
        Ok(Self { root })
    }

    /// Returns the backing filesystem root.
    #[must_use]
    pub fn root(&self) -> &Path {
        &self.root
    }

    fn object_path(&self, key: &str) -> TelemetryResult<PathBuf> {
        validate_object_key(key)?;
        Ok(self.root.join(key))
    }

    fn update_lock(&self) -> TelemetryResult<File> {
        let path = self.root.join(".shard-telemetry-object-store.lock");
        let lock = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(path)
            .map_err(|error| storage_io("open object-store update lock", error))?;
        FileExt::lock_exclusive(&lock)
            .map_err(|error| storage_io("lock object-store update lock", error))?;
        Ok(lock)
    }
}

impl TelemetryObjectStore for LocalObjectStore {
    fn put_bytes_if_absent(&self, key: &str, bytes: &[u8]) -> TelemetryResult<ObjectMetadata> {
        let path = self.object_path(key)?;
        let lock = self.update_lock()?;
        let expected = metadata_for_bytes(bytes);
        if let Some(observed) = metadata_for_path_if_present(&path)? {
            unlock_file(&lock)?;
            if observed == expected {
                return Ok(observed);
            }
            return Err(TelemetryError::ObjectStore(format!(
                "immutable object key {key} already contains different bytes"
            )));
        }
        write_bytes_atomically(&path, bytes)?;
        unlock_file(&lock)?;
        Ok(expected)
    }

    fn put_file_if_absent(&self, key: &str, source: &Path) -> TelemetryResult<ObjectMetadata> {
        let path = self.object_path(key)?;
        let source_metadata = source
            .metadata()
            .map_err(|error| storage_io("inspect immutable object source", error))?;
        if !source_metadata.is_file() || source_metadata.len() == 0 {
            return Err(TelemetryError::ObjectStore(
                "immutable object source must be a nonempty regular file".into(),
            ));
        }
        let lock = self.update_lock()?;
        let expected = hash_file(source)?;
        if let Some(observed) = metadata_for_path_if_present(&path)? {
            unlock_file(&lock)?;
            if observed == expected {
                return Ok(observed);
            }
            return Err(TelemetryError::ObjectStore(format!(
                "immutable object key {key} already contains different bytes"
            )));
        }
        let copied = copy_file_atomically(source, &path)?;
        unlock_file(&lock)?;
        if copied != expected {
            return Err(TelemetryError::CorruptTier(
                "object source changed while it was copied".into(),
            ));
        }
        Ok(copied)
    }

    fn get(&self, key: &str, max_bytes: u64) -> TelemetryResult<Vec<u8>> {
        let path = self.object_path(key)?;
        let metadata = path
            .metadata()
            .map_err(|error| object_io(key, "inspect", error))?;
        if metadata.len() > max_bytes {
            return Err(TelemetryError::ObjectStore(format!(
                "object {key} is {} bytes, exceeding read limit {max_bytes}",
                metadata.len()
            )));
        }
        fs::read(path).map_err(|error| object_io(key, "read", error))
    }

    fn get_range(&self, key: &str, range: Range<u64>) -> TelemetryResult<Vec<u8>> {
        if range.start > range.end {
            return Err(TelemetryError::ObjectStore(
                "object byte range starts after its end".into(),
            ));
        }
        let path = self.object_path(key)?;
        let mut file = File::open(path).map_err(|error| object_io(key, "open", error))?;
        let object_bytes = file
            .metadata()
            .map_err(|error| object_io(key, "inspect", error))?
            .len();
        if range.end > object_bytes {
            return Err(TelemetryError::ObjectStore(format!(
                "object range {}..{} exceeds {key} length {object_bytes}",
                range.start, range.end
            )));
        }
        let bytes = usize::try_from(range.end - range.start).map_err(|_| {
            TelemetryError::ObjectStore("object byte range cannot fit in memory".into())
        })?;
        file.seek(SeekFrom::Start(range.start))
            .map_err(|error| object_io(key, "seek", error))?;
        let mut output = vec![0; bytes];
        file.read_exact(&mut output)
            .map_err(|error| object_io(key, "read range", error))?;
        Ok(output)
    }

    fn head(&self, key: &str) -> TelemetryResult<Option<ObjectMetadata>> {
        let path = self.object_path(key)?;
        metadata_for_path_if_present(&path)
    }

    fn delete(&self, key: &str) -> TelemetryResult<()> {
        let path = self.object_path(key)?;
        let lock = self.update_lock()?;
        let result = match fs::remove_file(&path) {
            Ok(()) => sync_parent(&path),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(object_io(key, "delete", error)),
        };
        let unlock = unlock_file(&lock);
        result.and(unlock)
    }

    fn compare_and_swap(
        &self,
        key: &str,
        expected_version: Option<&str>,
        bytes: &[u8],
    ) -> TelemetryResult<ObjectMetadata> {
        let path = self.object_path(key)?;
        let lock = self.update_lock()?;
        let observed = metadata_for_path_if_present(&path)?;
        if observed
            .as_ref()
            .map(|metadata| metadata.version_token.as_str())
            != expected_version
        {
            unlock_file(&lock)?;
            return Err(TelemetryError::StaleCatalog {
                expected: expected_version.map(str::to_owned),
                observed: observed.map(|metadata| metadata.version_token),
            });
        }
        write_bytes_atomically(&path, bytes)?;
        unlock_file(&lock)?;
        Ok(metadata_for_bytes(bytes))
    }
}
