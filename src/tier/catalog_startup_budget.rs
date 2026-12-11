//! Aggregate admission for the typed catalog state retained by one startup.
//! Charges declared catalog allocations and decoding buffers. Allocator
//! metadata and the object-store client's own bookkeeping are separate.

use serde::de::{IgnoredAny, SeqAccess, Visitor};
use std::mem::size_of;
use std::sync::atomic::AtomicUsize;

use super::*;

pub(super) struct CatalogRecoveryBudget {
    max_bytes: usize,
    retained: AtomicUsize,
}

impl CatalogRecoveryBudget {
    pub(super) fn new(max_bytes: usize, namespaces: usize) -> TelemetryResult<Self> {
        if max_bytes == 0 || max_bytes > isize::MAX as usize {
            return Err(TelemetryError::InvalidConfiguration(
                "catalog startup recovery allowance exceeds the supported byte range".into(),
            ));
        }
        let fixed_bytes = namespaces
            .checked_mul(
                size_of::<TelemetryObjectTier<SharedTelemetryObjectStore>>()
                    + size_of::<CatalogRoot>(),
            )
            .ok_or_else(|| refused("fixed catalog topology", max_bytes))?;
        let budget = Self {
            max_bytes,
            retained: AtomicUsize::new(0),
        };
        budget.retain(fixed_bytes, "fixed catalog topology")?;
        Ok(budget)
    }

    pub(super) fn retain(&self, bytes: usize, context: &str) -> TelemetryResult<()> {
        self.retained
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |retained| {
                retained
                    .checked_add(bytes)
                    .filter(|&total| total <= self.max_bytes)
            })
            .map(|_| ())
            .map_err(|_| refused(context, self.max_bytes))
    }

    pub(super) fn check(&self, temporary_bytes: usize, context: &str) -> TelemetryResult<()> {
        if temporary_bytes > self.max_bytes - self.retained.load(Ordering::Relaxed) {
            return Err(refused(context, self.max_bytes));
        }
        Ok(())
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
        let collections = [
            allocation::<CatalogPageRef>(shape.pages),
            allocation::<RetiredObject>(shape.retired_objects),
            allocation::<String>(shape.owned_objects),
            allocation::<CatalogGroupEntry>(shape.groups),
            allocation::<TierBlockEntry>(shape.blocks),
            allocation::<TierArtifact>(shape.artifacts),
        ]
        .into_iter()
        .fold(encoded_and_strings, usize::saturating_add);
        // Scratch and decoded string storage are covered by the byte charge.
        // Array counts independently cover larger fixed-size Rust elements.
        self.check(collections, context)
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
        self.retain(bytes, "retained catalog roots")
    }

    pub(super) fn retain_metric_accumulators(&self, state: &[u8]) -> TelemetryResult<()> {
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
        if count >= state.len() {
            return Err(TelemetryError::CorruptTier(
                "invalid metric recovery array length".into(),
            ));
        }
        let entry = size_of::<crate::SeriesAccumulatorCheckpoint>();
        let retained =
            count.saturating_mul(4 * (entry + size_of::<crate::SeriesFingerprint>() + 1));
        self.check(
            retained
                .saturating_add(state.len())
                .saturating_add(allocation::<crate::SeriesAccumulatorCheckpoint>(
                    CountedArray(count),
                )),
            "metric accumulator recovery",
        )?;
        self.retain(retained, "retained metric accumulators")
    }
}

fn refused(context: &str, max_bytes: usize) -> TelemetryError {
    TelemetryError::InvalidConfiguration(format!(
        "catalog startup recovery allowance of {max_bytes} bytes exhausted by {context}"
    ))
}

#[derive(Default)]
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

#[derive(Default, Deserialize)]
#[serde(default)]
struct ControlArrays {
    pages: CountedArray,
    retired_objects: CountedArray,
    owned_objects: CountedArray,
    groups: CountedArray,
    blocks: CountedArray,
    artifacts: CountedArray,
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
