//! Aggregate admission for the typed catalog state retained by one startup.
//! Charges declared catalog allocations and decoding buffers. Allocator
//! metadata and the object-store client's own bookkeeping are separate.

use serde::de::{IgnoredAny, SeqAccess, Visitor};
use std::mem::size_of;
use std::sync::atomic::AtomicUsize;

use super::catalog_recovery_publication::{CatalogPublicationBudget, RecoveryCharge};
use super::*;

pub(crate) struct CatalogRecoveryBudget {
    max_bytes: usize,
    retained: AtomicUsize,
    peak_scratch: AtomicUsize,
}

pub(super) const NAMESPACE_BYTES: usize =
    size_of::<TelemetryObjectTier<SharedTelemetryObjectStore>>() + size_of::<CatalogRoot>();

impl CatalogRecoveryBudget {
    pub(crate) fn new(max_bytes: usize, namespaces: usize) -> TelemetryResult<Self> {
        if max_bytes == 0 || max_bytes > isize::MAX as usize {
            return Err(TelemetryError::InvalidConfiguration(
                "catalog startup recovery allowance exceeds the supported byte range".into(),
            ));
        }
        let fixed_bytes = namespaces
            .checked_mul(NAMESPACE_BYTES)
            .ok_or_else(|| refused("fixed catalog topology", max_bytes))?;
        let budget = Self {
            max_bytes,
            retained: AtomicUsize::new(0),
            peak_scratch: AtomicUsize::new(0),
        };
        budget.retain(fixed_bytes, "fixed catalog topology")?;
        Ok(budget)
    }

    pub(crate) fn retain(&self, bytes: usize, context: &str) -> TelemetryResult<()> {
        self.retained
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |retained| {
                retained
                    .checked_add(bytes)
                    .filter(|&total| total <= self.max_bytes)
            })
            .map(|_| ())
            .map_err(|_| refused(context, self.max_bytes))
    }

    pub(crate) fn check(&self, temporary_bytes: usize, context: &str) -> TelemetryResult<()> {
        if temporary_bytes > self.max_bytes - self.retained.load(Ordering::Relaxed) {
            return Err(refused(context, self.max_bytes));
        }
        self.peak_scratch
            .fetch_max(temporary_bytes, Ordering::Relaxed);
        Ok(())
    }

    pub(super) fn publication_budget(&self) -> Arc<CatalogPublicationBudget> {
        Arc::new(CatalogPublicationBudget::new(
            self.max_bytes,
            self.retained.load(Ordering::Relaxed),
        ))
    }

    // Body reads are serialized while catalog metadata probes run in parallel.
    pub(super) fn begin_catalog(&self) -> usize {
        self.peak_scratch.store(0, Ordering::Relaxed);
        self.retained.load(Ordering::Relaxed)
    }

    pub(super) fn catalog_charge(&self, before: usize) -> RecoveryCharge {
        RecoveryCharge {
            retained: self.retained.load(Ordering::Relaxed) - before,
            scratch: self.peak_scratch.load(Ordering::Relaxed),
        }
    }

    pub(super) fn read_control(
        &self,
        store: &impl TelemetryObjectStore,
        key: &str,
        bytes: u64,
        object_limit: u64,
        context: &str,
    ) -> TelemetryResult<Vec<u8>> {
        if bytes > object_limit {
            return Err(TelemetryError::CorruptTier(format!(
                "{context} exceeds its read limit"
            )));
        }
        // One encoded body, provider copy, and JSON scanner scratch. Reject
        // from the recorded catalog length before materializing the body.
        self.check(
            usize::try_from(bytes)
                .unwrap_or(usize::MAX)
                .saturating_mul(3),
            context,
        )?;
        let body = store.get(key, bytes)?;
        if u64::try_from(body.len()).ok() != Some(bytes) {
            return Err(TelemetryError::CorruptTier(format!(
                "{context} read did not return its recorded length"
            )));
        }
        Ok(body)
    }

    pub(super) fn check_json(&self, body: &Vec<u8>, context: &str) -> TelemetryResult<()> {
        let encoded_and_strings = body.capacity().saturating_add(body.len().saturating_mul(3));
        self.check(encoded_and_strings, context)?;
        let shape: ControlArrays = decode_json(body, context)?;
        // Scratch and decoded string storage are covered by the byte charge.
        // Array counts independently cover larger fixed-size Rust elements.
        self.check(
            encoded_and_strings.saturating_add(shape.allocation_bytes()),
            context,
        )
    }

    pub(super) fn retain_root<S>(&self, tier: &TelemetryObjectTier<S>) -> TelemetryResult<()> {
        let root = &tier.root;
        let bytes = tier
            .namespace
            .capacity()
            .saturating_add(tier.current_root_key.as_ref().map_or(0, String::capacity))
            .saturating_add(tier.current_version.as_ref().map_or(0, String::capacity))
            .saturating_add(root.topic_id.capacity())
            .saturating_add(
                root.pages
                    .capacity()
                    .saturating_mul(size_of::<CatalogPageRef>()),
            )
            .saturating_add(
                root.retired_objects
                    .capacity()
                    .saturating_mul(size_of::<RetiredObject>()),
            );
        let bytes = root.pages.iter().fold(bytes, |sum, page| {
            sum.saturating_add(page.page_key.capacity())
                .saturating_add(page.page_checksum.capacity())
        });
        let bytes = root.retired_objects.iter().fold(bytes, |sum, retired| {
            sum.saturating_add(retired.object_key.capacity())
        });
        let bytes = bytes.saturating_add(tier.view_position_bytes(false));
        self.retain(bytes, "retained catalog roots")
    }

    pub(super) fn retain_metric_accumulators(&self, state: &[u8]) -> TelemetryResult<()> {
        let charge = metric_accumulator_charge(state)?;
        self.check(charge.scratch, "metric accumulator recovery")?;
        self.retain(charge.retained, "retained metric accumulators")
    }
}

impl<S> TelemetryObjectTier<S> {
    pub(super) fn view_position_bytes(&self, reopening: bool) -> usize {
        self.view_positions
            .iter()
            .flat_map(|entries| entries.iter())
            .fold(0usize, |size, (id, positions)| {
                let offsets = if reopening {
                    array_allocation::<u64>(positions.len())
                } else {
                    positions.capacity().saturating_mul(size_of::<u64>())
                };
                // Allow for a sparsely populated map node and its child pointers.
                size.saturating_add(12 * size_of::<(String, Vec<u64>, usize)>())
                    .saturating_add(id.capacity())
                    .saturating_add(offsets)
            })
    }
}

pub(super) fn metric_accumulator_charge(state: &[u8]) -> TelemetryResult<RecoveryCharge> {
    // The supported checkpoint is a MessagePack array of fixed-size
    // records. Admit its extent before rmp-serde can allocate the Vec.
    let count = match state {
        [marker @ 0x90..=0x9f, ..] => usize::from(*marker & 0x0f),
        [0xdc, high, low, ..] => usize::from(u16::from_be_bytes([*high, *low])),
        [0xdd, a, b, c, d, ..] => {
            usize::try_from(u32::from_be_bytes([*a, *b, *c, *d])).unwrap_or(usize::MAX)
        }
        _ => {
            return Err(TelemetryError::CorruptTier(
                "invalid metric recovery array".into(),
            ));
        }
    };
    metric_shape_charge(count, state.len())
}

pub(super) fn metric_shape_charge(count: usize, bytes: usize) -> TelemetryResult<RecoveryCharge> {
    if count >= bytes {
        return Err(TelemetryError::CorruptTier(
            "invalid metric recovery array length".into(),
        ));
    }
    let entry = size_of::<crate::SeriesAccumulatorCheckpoint>();
    let retained = count.saturating_mul(4 * (entry + size_of::<crate::SeriesFingerprint>() + 1));
    Ok(RecoveryCharge {
        retained,
        scratch: retained.saturating_add(bytes).saturating_add(allocation::<
            crate::SeriesAccumulatorCheckpoint,
        >(CountedArray(count))),
    })
}

pub(super) fn encoded_json_scratch(body: &[u8]) -> TelemetryResult<usize> {
    let shape: ControlArrays = decode_json(body, "published catalog recovery shape")?;
    Ok(body
        .len()
        .saturating_mul(5)
        .saturating_add(shape.allocation_bytes()))
}

fn refused(context: &str, max_bytes: usize) -> TelemetryError {
    TelemetryError::InvalidConfiguration(format!(
        "catalog startup recovery allowance of {max_bytes} bytes exhausted by {context}"
    ))
}

#[derive(Clone, Copy, Default)]
struct CountedArray(usize);

impl<'de> Deserialize<'de> for CountedArray {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Count;
        impl<'de> Visitor<'de> for Count {
            type Value = CountedArray;
            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a catalog array")
            }
            fn visit_seq<A: SeqAccess<'de>>(
                self,
                mut elements: A,
            ) -> Result<Self::Value, A::Error> {
                let mut count = 0;
                while elements.next_element::<IgnoredAny>()?.is_some() {
                    count += 1;
                }
                Ok(CountedArray(count))
            }
        }
        deserializer.deserialize_seq(Count)
    }
}

// A diskless writer embeds pending key arrays in CURRENT. Count both levels
// before constructing transaction records, even for a malformed claim.
#[derive(Default, Deserialize)]
struct WriterArrays {
    #[serde(default, deserialize_with = "staged_allocation")]
    staged: usize,
    #[serde(default)]
    unsettled: CountedArray,
}

fn staged_allocation<'de, D: serde::Deserializer<'de>>(decoder: D) -> Result<usize, D::Error> {
    #[derive(Deserialize)]
    struct Keys {
        #[serde(default)]
        owned_objects: CountedArray,
    }
    struct Staged;
    impl<'de> Visitor<'de> for Staged {
        type Value = usize;

        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("an array of staged catalog transactions")
        }

        fn visit_seq<A: SeqAccess<'de>>(self, mut items: A) -> Result<usize, A::Error> {
            let mut transactions = 0;
            let mut strings = 0usize;
            while let Some(keys) = items.next_element::<Keys>()? {
                transactions += 1;
                strings = strings.saturating_add(allocation::<String>(keys.owned_objects));
            }
            Ok(strings.saturating_add(array_allocation::<CatalogTransaction>(transactions)))
        }
    }
    decoder.deserialize_seq(Staged)
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct ControlArrays {
    object_writer: Option<WriterArrays>,
    pages: CountedArray,
    retired_objects: CountedArray,
    owned_objects: CountedArray,
    groups: CountedArray,
    blocks: CountedArray,
    artifacts: CountedArray,
}

impl ControlArrays {
    fn allocation_bytes(&self) -> usize {
        [
            self.object_writer.as_ref().map_or(0, |state| {
                state
                    .staged
                    .saturating_add(allocation::<String>(state.unsettled))
                    .saturating_add(size_of::<object_writer::Cursor>())
            }),
            allocation::<CatalogPageRef>(self.pages),
            allocation::<RetiredObject>(self.retired_objects),
            allocation::<String>(self.owned_objects),
            allocation::<CatalogGroupEntry>(self.groups),
            allocation::<TierBlockEntry>(self.blocks),
            allocation::<TierArtifact>(self.artifacts),
        ]
        .into_iter()
        .fold(0, usize::saturating_add)
    }
}

pub(super) fn array_allocation<T>(count: usize) -> usize {
    allocation::<T>(CountedArray(count))
}

fn allocation<T>(count: CountedArray) -> usize {
    if count.0 == 0 {
        return 0;
    }
    // Serde's JSON sequences grow the heap Vec geometrically, with a small
    // initial allocation even when the persisted array has very few entries.
    count
        .0
        .saturating_mul(2)
        .max(4)
        .saturating_mul(size_of::<T>())
}
