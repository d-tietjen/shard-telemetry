//! Fault injection at the catalog commit boundary. HEAD deliberately omits
//! the object digest just like the S3 adapter.

use super::*;
use crate::{
    LocalObjectStore, NativeQueryWorkLimits, ObjectMetadata, ObjectTierConfig,
    SharedTelemetryObjectStore, SinkObjectTierConfig, SsdCacheConfig, SsdObjectCache,
    TelemetryObjectStore,
};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, Sender};
use std::time::Duration;

pub(super) struct Fixture {
    directory: PathBuf,
    pub(super) backend: Arc<Backend>,
}

type DeferredSelection = (String, Option<String>, Vec<u8>);

pub(super) struct Backend {
    local: LocalObjectStore,
    pub(super) fail_page: AtomicBool,
    pub(super) fail_pending_head: AtomicBool,
    pub(super) fail_payload_delete: AtomicBool,
    pub(super) fail_nth_page: AtomicUsize,
    pub(super) fail_nth_current: AtomicUsize,
    pub(super) fail_directory: AtomicBool,
    pub(super) fail_outcome: AtomicBool,
    pub(super) skip_uploads: AtomicUsize,
    pub(super) lose_ack: AtomicBool,
    pub(super) fail_readback: AtomicBool,
    pub(super) pause: Mutex<Option<(Sender<()>, Receiver<()>)>>,
    pub(super) pause_payload: Mutex<Option<(Sender<()>, Receiver<()>)>>,
    pub(super) pause_page: Mutex<Option<(Sender<()>, Receiver<()>)>>,
    pub(super) pause_delete: Mutex<Option<(Sender<()>, Receiver<()>)>>,
    pub(super) pause_upload: Mutex<Option<(Sender<()>, Receiver<()>)>>,
    pub(super) pause_schema: Mutex<Option<(Sender<()>, Receiver<()>)>>,
    pub(super) payloads: Mutex<Vec<Range<u64>>>,
    pub(super) damage: AtomicBool,
    pub(super) schema_requests: AtomicUsize,
    pub(super) directory: DirectoryFaults,
    pub(super) defer_selection: Mutex<Option<Sender<DeferredSelection>>>,
}

pub(super) const DIRECTORY: &str = "catalog/materialized-v1/CURRENT";

#[derive(Default)]
pub(super) struct DirectoryFaults {
    pub(super) lose_ack: AtomicBool,
    pub(super) fail_head: AtomicBool,
    pub(super) fail_get: AtomicBool,
    pub(super) failed_get: Mutex<Option<std::sync::mpsc::SyncSender<()>>>,
    pub(super) defer: AtomicBool,
    pub(super) win_race: AtomicBool,
    pub(super) operations: AtomicUsize,
    delayed: Mutex<Option<(Option<String>, Vec<u8>)>>,
}

impl Backend {
    pub(super) fn finish_directory(&self) -> TelemetryResult<ObjectMetadata> {
        let (expected, bytes) = self
            .directory
            .delayed
            .lock()
            .expect("delayed")
            .take()
            .expect("pending write");
        self.local
            .compare_and_swap(DIRECTORY, expected.as_deref(), &bytes)
    }
}

impl Fixture {
    pub(super) fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let directory = std::env::temp_dir().join(format!(
            "projection-test-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&directory).expect("unique directory");
        let local = LocalObjectStore::open(directory.join("objects")).expect("backend");
        Self {
            directory,
            backend: Arc::new(Backend {
                local,
                fail_page: false.into(),
                fail_pending_head: false.into(),
                fail_payload_delete: false.into(),
                fail_nth_page: 0.into(),
                fail_nth_current: 0.into(),
                fail_directory: false.into(),
                fail_outcome: false.into(),
                skip_uploads: 0.into(),
                lose_ack: false.into(),
                fail_readback: false.into(),
                pause: Mutex::default(),
                pause_payload: Mutex::default(),
                pause_page: Mutex::default(),
                pause_delete: Mutex::default(),
                pause_upload: Mutex::default(),
                pause_schema: Mutex::default(),
                payloads: Mutex::default(),
                damage: false.into(),
                schema_requests: 0.into(),
                directory: DirectoryFaults::default(),
                defer_selection: Mutex::default(),
            }),
        }
    }

    pub(super) fn source(&self) -> crate::DurableTelemetryStore {
        let mut config = crate::EmbeddedTelemetryConfig::bounded_local(
            self.directory.join("source"),
            Duration::from_secs(3600),
        )
        .store;
        config.shard_count = 1;
        config.tenant_partitions = 1;
        config.retention = None;
        crate::DurableTelemetryStore::open(config).expect("input owner")
    }

    pub(super) fn open(&self, name: &str) -> Storage {
        self.open_with_limits(name, NativeQueryWorkLimits::for_ram_budget(8 << 20, 1))
    }

    pub(super) fn open_with_limits(&self, name: &str, limits: NativeQueryWorkLimits) -> Storage {
        let dir = self.directory.join(name);
        let cache = SsdCacheConfig {
            max_bytes: 4 << 20,
            chunk_bytes: 4096,
            max_read_bytes: 256 << 10,
            memory_bytes: 0,
            parsed_memory_bytes: 0,
        };
        let tier = SinkObjectTierConfig {
            store: SharedTelemetryObjectStore::new(self.backend.clone()),
            spool_directory: dir.join("staging"),
            control_cache_directory: dir.join("control"),
            payload_cache_directory: dir.join("payload"),
            partitions: vec![],
            tier: ObjectTierConfig {
                retirement_grace: Duration::ZERO,
                groups_per_page: 2,
                ..Default::default()
            },
            control_cache: cache,
            payload_cache: cache,
            warm_local_cache_on_publish: false,
        };
        Storage::new(
            &tier,
            Arc::new(
                SsdObjectCache::open(&tier.control_cache_directory, cache).expect("control cache"),
            ),
            Arc::new(
                SsdObjectCache::open(&tier.payload_cache_directory, cache).expect("payload cache"),
            ),
            Some(limits),
        )
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

fn unavailable() -> TelemetryError {
    TelemetryError::ObjectStoreUnavailable("injected publication failure".into())
}

impl TelemetryObjectStore for Backend {
    fn put_bytes_if_absent(&self, key: &str, bytes: &[u8]) -> TelemetryResult<ObjectMetadata> {
        if key.contains("/pages/")
            && (self.fail_page.swap(false, Ordering::Relaxed)
                || self
                    .fail_nth_page
                    .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(1))
                    == Ok(1))
        {
            return Err(unavailable());
        }
        let stored = self.local.put_bytes_if_absent(key, bytes)?;
        if key.contains("/roots/")
            && self
                .skip_uploads
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(1))
                .is_err()
            && let Some((signal, release)) = self.pause_upload.lock().expect("pause upload").take()
        {
            signal.send(()).expect("uploaded");
            release
                .recv_timeout(Duration::from_secs(10))
                .expect("resume selection");
        }
        Ok(stored)
    }
    fn put_file_if_absent(&self, key: &str, path: &Path) -> TelemetryResult<ObjectMetadata> {
        self.local.put_file_if_absent(key, path)
    }
    fn get(&self, key: &str, max: u64) -> TelemetryResult<Vec<u8>> {
        if key.ends_with("/SCHEMA") || key.contains("/SCHEMA-") {
            self.schema_requests.fetch_add(1, Ordering::Relaxed);
        }
        if key == DIRECTORY {
            self.directory.operations.fetch_add(1, Ordering::Relaxed);
            if self.directory.fail_get.load(Ordering::Relaxed) {
                if let Some(event) = &*self.directory.failed_get.lock().expect("GET observer") {
                    let _ = event.try_send(());
                }
                return Err(unavailable());
            }
        }
        // Leave discovery intact until the conditional write loses its reply.
        if key.ends_with("/CURRENT")
            && !self.lose_ack.load(Ordering::Relaxed)
            && self.fail_readback.swap(false, Ordering::Relaxed)
        {
            return Err(unavailable());
        }
        let bytes = self.local.get(key, max)?;
        if key.ends_with("/SCHEMA") {
            let pause = self.pause_schema.lock().expect("pause schema").take();
            if let Some((signal, release)) = pause {
                signal.send(()).expect("schema read");
                release
                    .recv_timeout(Duration::from_secs(15))
                    .expect("resume discovery");
            }
        }
        Ok(bytes)
    }
    fn get_range(&self, key: &str, range: Range<u64>) -> TelemetryResult<Vec<u8>> {
        let mut bytes = self.local.get_range(key, range.clone())?;
        if key.contains("/pages/") {
            let pause = self.pause_page.lock().expect("pause discovery").take();
            if let Some((signal, release)) = pause {
                signal.send(()).expect("notify writer");
                release
                    .recv_timeout(Duration::from_secs(10))
                    .expect("unblock discovery");
            }
        }
        if key.contains("/payload-columns-") {
            let pause = self.pause_payload.lock().expect("pause merge scan").take();
            if let Some((signal, release)) = pause {
                signal.send(()).expect("notify writer");
                release
                    .recv_timeout(Duration::from_secs(10))
                    .expect("unblock merge");
            }
            self.payloads.lock().expect("reads").push(range);
            if self.damage.swap(false, Ordering::Relaxed) {
                bytes[0] ^= 1;
            }
        }
        Ok(bytes)
    }
    fn head(&self, key: &str) -> TelemetryResult<Option<ObjectMetadata>> {
        if key.ends_with("/SCHEMA") || key.contains("/SCHEMA-") {
            self.schema_requests.fetch_add(1, Ordering::Relaxed);
        }
        if key.ends_with("/PENDING") && self.fail_pending_head.load(Ordering::Relaxed) {
            return Err(unavailable());
        }
        if key == DIRECTORY {
            self.directory.operations.fetch_add(1, Ordering::Relaxed);
            if self.directory.fail_head.load(Ordering::Relaxed) {
                return Err(unavailable());
            }
        }
        Ok(self.local.head(key)?.map(|mut meta| {
            meta.content_digest.clear();
            meta
        }))
    }
    fn delete(&self, key: &str) -> TelemetryResult<()> {
        if key.contains("/payload-columns-") {
            let pause = self.pause_delete.lock().expect("pause cleanup").take();
            if let Some((signal, release)) = pause {
                signal.send(()).expect("signal cleanup");
                release
                    .recv_timeout(Duration::from_secs(20))
                    .expect("unblock delete");
            }
        }
        if key.contains("/payload-columns-")
            && self.fail_payload_delete.swap(false, Ordering::Relaxed)
        {
            return Err(unavailable());
        }
        self.local.delete(key)
    }
    fn compare_and_swap(
        &self,
        key: &str,
        expected: Option<&str>,
        bytes: &[u8],
    ) -> TelemetryResult<ObjectMetadata> {
        if key.ends_with("/CURRENT")
            && key != DIRECTORY
            && let Some(send) = self.defer_selection.lock().expect("defer").take()
        {
            send.send((key.to_owned(), expected.map(str::to_owned), bytes.to_vec()))
                .expect("defer selection");
            return Err(unavailable());
        }
        if key.starts_with("catalog/materialized-v1/errors/")
            && self.fail_outcome.swap(false, Ordering::Relaxed)
        {
            return Err(unavailable());
        }
        if key == DIRECTORY {
            self.directory.operations.fetch_add(1, Ordering::Relaxed);
            if self.fail_directory.swap(false, Ordering::Relaxed) {
                return Err(unavailable());
            }
            if self.directory.defer.swap(false, Ordering::Relaxed) {
                *self.directory.delayed.lock().expect("delayed") =
                    Some((expected.map(str::to_owned), bytes.to_vec()));
                return Err(unavailable());
            }
            if self.directory.win_race.swap(false, Ordering::Relaxed) {
                self.finish_directory().expect("original wins before fence");
            }
        }
        if key.ends_with("/CURRENT")
            && self
                .fail_nth_current
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(1))
                == Ok(1)
        {
            return Err(unavailable());
        }
        if key.ends_with("/CURRENT") {
            // A different writer must be able to fence the suspended request.
            let pause = self.pause.lock().expect("pause").take();
            if let Some((signal, release)) = pause {
                signal.send(()).expect("notify reader");
                release
                    .recv_timeout(Duration::from_secs(10))
                    .expect("unblock writer");
            }
        }
        let result = self.local.compare_and_swap(key, expected, bytes)?;
        if key == DIRECTORY && self.directory.lose_ack.swap(false, Ordering::Relaxed) {
            return Err(unavailable());
        }
        if key.ends_with("/CURRENT") && self.lose_ack.swap(false, Ordering::Relaxed) {
            return Err(unavailable());
        }
        Ok(result)
    }
}
