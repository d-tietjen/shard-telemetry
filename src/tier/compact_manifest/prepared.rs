//! A repeat scan may keep compact scalar rows in the parsed-control cache.
//! The first scan and readers with a smaller allowance still stream the wire.
//! One set of strings is checked out per scan, never per row.

use super::*;

#[derive(Debug)]
pub(super) struct Row {
    pub(super) block_id: u64,
    pub(super) first_offset: u64,
    pub(super) last_offset: u64,
    pub(super) source_bytes: u64,
    pub(super) structural_bytes: u64,
    pub(super) stored_bytes: u64,
    pub(super) min_timestamp_unix_nanos: u64,
    pub(super) max_timestamp_unix_nanos: u64,
    pub(super) payload_offset: u64,
    pub(super) checksum: [u8; 64],
    pub(super) record_count: u32,
    pub(super) code: u8,
}

#[derive(Debug)]
pub(super) struct Signal {
    pub(super) min: u128,
    pub(super) max: u128,
    pub(super) filter: CorrelationBlockFilter,
}

#[derive(Default, Debug)]
pub(super) struct Strings {
    codec: String,
    checksum: String,
    id: String,
}

impl Strings {
    pub(super) fn recycle(&mut self, block: TierBlockEntry) {
        self.codec = block.compression_codec;
        self.checksum = block.payload_checksum;
        if let Some(id) = block.dictionary_id {
            self.id = id;
        }
    }
}

impl Row {
    pub(super) fn expand(
        &self,
        p: Profile,
        signal: Option<&Signal>,
        strings: &mut Strings,
    ) -> TelemetryResult<TierBlockEntry> {
        strings.checksum.clear();
        strings
            .checksum
            .push_str(std::str::from_utf8(&self.checksum).map_err(|_| invalid())?);
        strings.codec.clear();
        strings.codec.push_str(p.codec()?);
        let dictionary_id = if let Some(id) = p.dictionary {
            use std::fmt::Write;
            let mut s = std::mem::take(&mut strings.id);
            s.clear();
            if s.capacity() < 39 {
                s.try_reserve_exact(39).map_err(|_| capacity())?;
            }
            write!(s, "{id}").map_err(|_| invalid())?;
            Some(s)
        } else {
            None
        };
        Ok(TierBlockEntry {
            block_id: self.block_id,
            source_compression_cohort: p.cohort,
            placement_id: p.placement,
            dictionary_id,
            compression_codec: std::mem::take(&mut strings.codec),
            compression_level: p.level,
            first_offset: self.first_offset,
            last_offset: self.last_offset,
            record_count: self.record_count,
            source_bytes: self.source_bytes,
            structural_bytes: self.structural_bytes,
            stored_bytes: self.stored_bytes,
            min_timestamp_unix_nanos: self.min_timestamp_unix_nanos,
            max_timestamp_unix_nanos: self.max_timestamp_unix_nanos,
            compression_temperature: p.temperature,
            compression_shape_hash: p.shape,
            compression_temperature_variance_q8: p.variance,
            max_compression_temperature_deviation: p.deviation,
            payload_offset: self.payload_offset,
            payload_bytes: self.stored_bytes,
            payload_checksum: std::mem::take(&mut strings.checksum),
            min_signal_identity: signal.map(|s| s.min),
            max_signal_identity: signal.map(|s| s.max),
            correlation_filter: signal.map(|s| s.filter.clone()),
        })
    }
}

#[derive(Debug)]
pub(super) struct Columns {
    rows: Vec<Row>,
    inline: Vec<Profile>,
    signals: Vec<Signal>,
}

impl Columns {
    pub(super) fn push(
        &mut self,
        row: Row,
        profile: Profile,
        signal: Option<Signal>,
    ) -> TelemetryResult<()> {
        if row.code == INLINE {
            if self.inline.len() == self.inline.capacity() {
                return Err(invalid());
            }
            self.inline.push(profile);
        }
        if let Some(signal) = signal {
            if self.signals.len() == self.signals.capacity() {
                return Err(invalid());
            }
            self.signals.push(signal);
        }
        self.rows.push(row);
        Ok(())
    }
}

/// An immutable selection. The mutex guards only idle scratch capacity.
/// A concurrent or nested visitor owns its own scratch and never waits.
#[derive(Debug)]
pub(crate) struct Prepared {
    entry: CatalogGroupEntry,
    shard: ShardId,
    partition: TopicPartition,
    directory: Directory,
    columns: Columns,
    scratch: Mutex<Strings>,
    charge: usize,
}

impl Prepared {
    pub(in crate::tier) fn build<S>(
        tier: &TelemetryObjectTier<S>,
        entry: &CatalogGroupEntry,
        bytes: &[u8],
        limit: usize,
        cache_bytes: u64,
    ) -> TelemetryResult<Option<Arc<Self>>> {
        let shape = Input::new(bytes, entry.manifest_bytes).shape(entry)?;
        // Bound even untrusted counts before reserving. Inline profiles need
        // at least 35 bytes and a signal needs two identities and its filter.
        let extra = shape.block_bytes - shape.blocks * MIN_BLOCK;
        let inline = if shape.profiles == MAX_PROFILES {
            shape.blocks.min(extra / 35)
        } else {
            0
        };
        let signals = if entry.min_signal_identity.is_some() {
            shape.blocks.min(extra / 160)
        } else {
            0
        };
        let charge = shape
            .work(prefix(entry)?.len(), false)
            .saturating_add(size_of::<Self>() + 2 * size_of::<usize>())
            .saturating_add(entry.manifest_key.len().saturating_mul(2))
            .saturating_add(entry.manifest_checksum.len())
            .saturating_add(shape.blocks.saturating_mul(size_of::<Row>()))
            .saturating_add(inline.saturating_mul(size_of::<Profile>()))
            .saturating_add(signals.saturating_mul(size_of::<Signal>()));
        if charge as u64 > cache_bytes || charge > limit.saturating_sub(bytes.len()) {
            return Ok(None);
        }
        verify_expected_object(
            bytes,
            entry.manifest_bytes,
            &entry.manifest_checksum,
            "group manifest",
        )?;
        let mut input = Input::new(bytes, entry.manifest_bytes);
        let directory = input.directory(tier, entry, false, limit, false)?;
        let mut columns = Columns {
            rows: bounded_vec(shape.blocks)?,
            inline: bounded_vec(inline)?,
            signals: bounded_vec(signals)?,
        };
        input.blocks(&directory, entry, None, Some(&mut columns), |_| Ok(()))?;
        Ok(Some(Arc::new(Self {
            entry: entry.clone(),
            shard: tier.shard_id,
            partition: tier.partition,
            directory,
            columns,
            scratch: Mutex::default(),
            charge,
        })))
    }

    pub(in crate::tier) fn charge(&self) -> u64 {
        self.charge as u64
    }

    pub(in crate::tier) fn matches<S>(
        &self,
        entry: &CatalogGroupEntry,
        tier: &TelemetryObjectTier<S>,
        limit: usize,
    ) -> bool {
        self.entry == *entry
            && self.shard == tier.shard_id
            && self.partition == tier.partition
            && self.columns.rows.len() <= tier.config.max_blocks_per_group
            && self.directory.payload_bytes <= tier.config.max_group_payload_bytes
            && self.charge <= limit.saturating_sub(entry.manifest_bytes as usize)
    }

    pub(in crate::tier) fn artifacts(&self) -> &[TierArtifact] {
        &self.directory.artifacts
    }

    pub(in crate::tier) fn visit(
        &self,
        mut visit: impl FnMut(&[TierArtifact], &TierBlockEntry) -> TelemetryResult<()>,
    ) -> TelemetryResult<()> {
        let mut strings = self
            .scratch
            .try_lock()
            .map(|mut slot| std::mem::take(&mut *slot))
            .unwrap_or_default();
        let mut inline = self.columns.inline.iter();
        let mut signals = self.columns.signals.iter();
        for row in &self.columns.rows {
            let p = if row.code == INLINE {
                inline.next()
            } else {
                self.directory.profiles.get(row.code as usize)
            }
            .ok_or_else(invalid)?;
            let signal = if p.codec == 0 {
                None
            } else {
                Some(signals.next().ok_or_else(invalid)?)
            };
            let block = row.expand(*p, signal, &mut strings)?;
            let result = visit(self.artifacts(), &block);
            strings.recycle(block);
            if let Err(error) = result {
                if let Ok(mut slot) = self.scratch.try_lock() {
                    *slot = strings;
                }
                return Err(error);
            }
        }
        if let Ok(mut slot) = self.scratch.try_lock() {
            *slot = strings;
        }
        Ok(())
    }
}
