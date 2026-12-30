//! Bound sorting memory without changing the order or shape of a metric index.
use super::*;
use serde::ser::{SerializeSeq, Serializer};
use std::collections::BinaryHeap;

// Keep fast in-memory snapshots for small partitions. A growing series set
// cannot consume the entire handoff allowance just to encode one new chunk.
const INLINE: usize = 1024;
const PAGE_KEYS: usize = 16_384;

pub(crate) struct CheckpointPlan {
    entries: usize,
}

impl CheckpointPlan {
    pub(crate) fn max_work_bytes() -> usize {
        // The inline branch grows with the series count. Beyond its limit
        // the staged branch uses a fixed sorting window.
        Self { entries: INLINE }.work_bytes().max(
            Self {
                entries: INLINE + 1,
            }
            .work_bytes(),
        )
    }

    pub(crate) fn work_bytes(&self) -> usize {
        if self.entries <= INLINE {
            // Fixed-width scalars, MessagePack tags, vector growth and index.
            self.entries * 512 + 64
        } else {
            PAGE_KEYS * size_of::<SeriesFingerprint>() + 128 * 1024
        }
    }

    pub(crate) fn prepare(
        self,
        stripe: &MetricStripe,
        partition: TopicPartition,
        directory: &std::path::Path,
    ) -> TelemetryResult<crate::tier::SignalRecovery> {
        if self.entries <= INLINE {
            return stripe
                .accumulator_checkpoints_for_partition(partition)
                .map(crate::tier::SignalRecovery::Inline);
        }
        crate::tier::SignalRecovery::stage_metric(directory, self.entries, |writer| {
            let rows = SortedCheckpoints {
                stripe,
                partition,
                entries: self.entries,
            };
            rmp_serde::encode::write(writer, &rows).map_err(std::io::Error::other)
        })
    }
}

impl MetricStripe {
    pub(crate) fn checkpoint_plan(&self, partition: TopicPartition) -> CheckpointPlan {
        CheckpointPlan {
            entries: self.checkpoint_keys(partition).count(),
        }
    }

    fn checkpoint_keys(
        &self,
        partition: TopicPartition,
    ) -> impl Iterator<Item = SeriesFingerprint> {
        self.recovered_accumulators
            .values()
            .filter(move |value| value.topic_partition == partition)
            .map(|value| value.series)
            .chain(
                self.series.iter().filter_map(move |(key, head)| {
                    (head.topic_partition == partition).then_some(*key)
                }),
            )
    }

    fn checkpoint(&self, series: SeriesFingerprint) -> Option<SeriesAccumulatorCheckpoint> {
        self.recovered_accumulators
            .get(&series)
            .cloned()
            .or_else(|| {
                let head = self.series.get(&series)?;
                Some(SeriesAccumulatorCheckpoint {
                    series,
                    topic_partition: head.topic_partition,
                    reset_generation: head.reset_generation,
                    latest_timestamp_unix_nanos: head.latest_timestamp,
                    cumulative: head.cumulative,
                })
            })
    }
}

struct SortedCheckpoints<'a> {
    stripe: &'a MetricStripe,
    partition: TopicPartition,
    entries: usize,
}

impl Serialize for SortedCheckpoints<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut seq = serializer.serialize_seq(Some(self.entries))?;
        let mut remaining = self.entries;
        let mut after = None;
        let mut keys = BinaryHeap::with_capacity(PAGE_KEYS.min(self.entries));
        while remaining > 0 {
            // Select the next page using one reusable heap of keys. Keep
            // the active hash maps unchanged and avoid a copy of all heads.
            for key in self.stripe.checkpoint_keys(self.partition) {
                if after.is_some_and(|last| key <= last) {
                    continue;
                }
                if keys.len() < PAGE_KEYS {
                    keys.push(key);
                } else if let Some(mut maximum) = keys.peek_mut()
                    && key < *maximum
                {
                    *maximum = key;
                }
            }
            if keys.len() != remaining.min(PAGE_KEYS) {
                return Err(serde::ser::Error::custom("metric checkpoint count changed"));
            }
            let mut page = keys.into_sorted_vec();
            for key in page.drain(..) {
                let entry = self.stripe.checkpoint(key).ok_or_else(|| {
                    serde::ser::Error::custom("metric checkpoint key disappeared")
                })?;
                seq.serialize_element(&entry)?;
                after = Some(key);
                remaining -= 1;
            }
            keys = BinaryHeap::from(page);
        }
        seq.end()
    }
}
