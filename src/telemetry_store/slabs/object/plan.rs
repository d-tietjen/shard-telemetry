//! The writer charges all owners together, including queues that hold a slab
//! during transport retries. There are no resident stripes or reader caches.
use super::*;

const MIB: usize = 1 << 20;
const MIN_CATALOG: usize = 1 << 20;
const MESSAGE_BUDGET: usize = 2048;
pub(super) const MAX_TENANT: usize = 512;

/// Configuration for an experimental, write-only S3 archive. This mode never
/// takes a data directory. Use a fresh, dedicated prefix with one writer.
#[derive(Debug, Clone)]
pub struct ObjectWriterConfig {
    /// Bucket, dedicated prefix and optional S3-compatible endpoint.
    pub destination: S3ObjectStoreConfig,
    /// Total memory allowance, CPU placement and producer slots.
    pub buffers: EmbeddedWriterOptions,
    /// Clones share admission through the end of shutdown. By default one
    /// plan can be live at a time. Supply a shared [ObjectWriterCapacity]
    /// to budget several writers together.
    pub capacity: ObjectWriterCapacity,
    /// Start sealing an owner's pending batch once this many charged bytes
    /// accumulate. A single slot can cross this threshold.
    pub seal_bytes: usize,
    /// Time from the oldest admission until a free exporter seals a short batch.
    pub max_age: Duration,
    /// Bounded request and retry policy for the shared client.
    pub transport: S3ObjectStoreTransportLimits,
}

#[derive(Debug, Clone, Copy)]
pub(super) struct Budget {
    pub catalog: usize,
    pub pack: usize,
    pub work: usize,
    pub seal: usize,
    pub age: Duration,
    pub tier: ObjectTierConfig,
}

impl ObjectWriterConfig {
    /// Seal at three default slabs or five seconds, whichever comes first.
    pub fn new(destination: S3ObjectStoreConfig, buffers: EmbeddedWriterOptions) -> Self {
        Self {
            destination,
            capacity: ObjectWriterCapacity::default(),
            seal_bytes: buffers
                .slab_bytes
                .saturating_mul(buffers.slabs_per_owner.saturating_sub(1)),
            buffers,
            max_age: Duration::from_secs(5),
            transport: S3ObjectStoreTransportLimits {
                request_timeout_ms: 10_000,
                connect_timeout_ms: 2_000,
                retry_timeout_ms: 20_000,
                max_retries: 3,
            },
        }
    }

    /// Check CPU selection and the complete buffer plan without opening S3.
    pub fn plan(&self) -> Result<EmbeddedWriterPlan, LokiApiError> {
        self.resolve().map(|(plan, _)| plan)
    }

    fn resolve(&self) -> Result<(EmbeddedWriterPlan, Budget), LokiApiError> {
        let owners = self.buffers.object_owners()?;
        let count = owners.len();
        let size = self.buffers.slab_bytes;
        let slots = self.buffers.slabs_per_owner;
        let invalid = || {
            LokiApiError::configuration(
                "object writer needs a dedicated prefix, bounded positive seal limits and RAM for slots, publication and three catalogs per owner",
            )
        };
        let total = usize::try_from(self.buffers.max_ram_bytes).map_err(|_| invalid())?;
        if total > isize::MAX as usize
            || self.destination.prefix.trim_matches('/').trim().is_empty()
            || size < MIN_WRITER_SLOT_BYTES
            || !(3..=4096).contains(&slots)
            || self.seal_bytes == 0
            || self.max_age.is_zero()
            || self.max_age > Duration::from_secs(3600)
        {
            return Err(invalid());
        }
        let held = slots.checked_mul(size).ok_or_else(invalid)?;
        if self.seal_bytes > held {
            return Err(invalid());
        }
        let wave = held.min(self.seal_bytes.saturating_add(size));
        // The client shares a single upload allowance across all owner threads.
        let publication = S3ObjectStorePublicationLimits::MIN_UPLOAD_BYTES.max(total / 6);
        // All owners share a single fixed set of signal and reason counters.
        let counters = size_of::<Stats>();
        let per_owner = total
            .checked_sub(publication)
            .and_then(|v| v.checked_sub(counters))
            .ok_or_else(invalid)?
            / count;
        // A projection can allocate before routing is known. Charge a shared
        // pool independently of the slots and per-owner encoder. Each
        // owner contributes one slab for retained rows and sort scratch.
        let owned = SIGNALS
            .len()
            .checked_mul(
                crate::tier::OWNED_STAGE_BYTES
                    .checked_add(crate::tier::delayed_bytes(
                        ObjectTierConfig::default().max_retired_objects,
                    ))
                    .ok_or_else(invalid)?,
            )
            .ok_or_else(invalid)?;
        let queue = size
            .checked_add(MESSAGE_BUDGET * (slots + 1))
            .and_then(|v| v.checked_add(size_of::<Option<Claim>>() * slots))
            .and_then(|v| v.checked_add(crate::tier::object_writer::REPLAY_BYTES_PER_OWNER))
            .and_then(|v| v.checked_add(owned))
            .ok_or_else(invalid)?;
        let remaining = per_owner
            .checked_sub(held)
            .and_then(|v| v.checked_sub(size))
            .and_then(|v| v.checked_sub(queue))
            .ok_or_else(invalid)?;
        let catalog = remaining / 9;
        let pack = (remaining - 3 * catalog) / 4;
        let work = remaining - 3 * catalog - pack;
        // A later seal may need both the current and the unconfirmed metric
        // checkpoint. Only the metrics partition retains an extra snapshot.
        let deferred_metric = work / 32;
        let queue = queue + deferred_metric;
        let work = work - deferred_metric;
        if catalog < MIN_CATALOG || pack < wave.saturating_mul(2) || work < 8 * MIB {
            return Err(invalid());
        }
        let all = |v: usize| (v * count) as u64;
        let plan = EmbeddedWriterPlan {
            owner_cpus: owners,
            slab_bytes: size,
            slabs_per_owner: slots,
            store: crate::EmbeddedMemoryPlan {
                publication: publication as u64,
                catalog: all(3 * catalog),
                queues: all(queue) + counters as u64,
                resident: all(pack),
                append_work: all(work),
                query_work: 0,
                heads: 0,
                dictionaries: 0,
                caches: 0,
            },
        };
        debug_assert!(plan.charged_bytes() <= self.buffers.max_ram_bytes);
        self.capacity.check(plan.charged_bytes())?;
        // Bound every fetched control object before deserialization. Older
        // readers can still open the resulting small standard catalog pages.
        let tier = ObjectTierConfig {
            target_group_payload_bytes: self.seal_bytes.min(pack) as u64,
            max_group_payload_bytes: pack as u64,
            max_control_object_bytes: (catalog / 4).min(publication) as u64,
            log_seal_interval: self.max_age,
            groups_per_page: 128,
            ..ObjectTierConfig::default()
        };
        Ok((
            plan,
            Budget {
                catalog,
                pack,
                work,
                seal: self.seal_bytes,
                age: self.max_age,
                tier,
            },
        ))
    }

    /// Open an empty archive. Existing publications are never overwritten.
    /// An unconfirmed admission is volatile until the catalog selects its pack.
    /// Capacity and duplicate destinations are checked before contacting S3.
    /// Opening a fresh writer performs synchronous catalog reads.
    pub fn open(self) -> Result<ObjectWriter, LokiApiError> {
        self.start(false)
    }

    /// Resume an initialized object archive and fence prior exporters.
    ///
    /// Use the original owner count and a dedicated prefix. Validation reads
    /// bounded catalog metadata and the latest metric recovery index. A missing
    /// position or an older archive without ownership records fails closed.
    /// Retry a failed rotation with this method, never with a fresh open.
    pub fn resume(self) -> Result<ObjectWriter, LokiApiError> {
        self.start(true)
    }

    fn start(self, resume: bool) -> Result<ObjectWriter, LokiApiError> {
        let (plan, budget) = self.resolve().map_err(|error| {
            LokiApiError::object_writer_startup(
                error.to_string(),
                ObjectWriterStartupFailure::InvalidConfiguration,
            )
        })?;
        let threads = plan.owner_cpus.len();
        let reservation = self
            .capacity
            .reserve(&self.destination, plan.charged_bytes())
            .map_err(|error| {
                LokiApiError::object_writer_startup(
                    error.to_string(),
                    ObjectWriterStartupFailure::RetryablePreflight,
                )
            })?;
        let client = S3ObjectStore::open_with_publication_guard(
            self.destination,
            threads,
            self.transport,
            S3ObjectStorePublicationLimits {
                max_upload_bytes: plan.store.publication as usize,
                max_concurrent_uploads: threads,
            },
            reservation.worker(),
        )
        .map_err(startup_preflight)?;
        ObjectWriter::start(
            plan,
            budget,
            SharedTelemetryObjectStore::for_s3(client),
            resume,
            reservation,
        )
    }
}
