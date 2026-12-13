//! The same decoder handles cached slices, local files and verified ranges.
//! A checked descriptor pass must finish before exposing any query callback.

use super::*;
use std::io::Take;

pub(super) struct Directory {
    pub(super) artifacts: Vec<TierArtifact>,
    pub(super) block_bytes: u64,
    profiles: Vec<Profile>,
    payload_bytes: u64,
}

pub(super) struct Input<R>(Take<R>);

impl<R: Read> Input<R> {
    pub(super) fn new(input: R, bytes: u64) -> Self {
        Self(input.take(bytes))
    }

    fn bytes<const N: usize>(&mut self) -> TelemetryResult<[u8; N]> {
        let mut bytes = [0; N];
        self.0.read_exact(&mut bytes).map_err(|_| invalid())?;
        Ok(bytes)
    }

    pub(super) fn advance(&mut self, mut bytes: u64) -> TelemetryResult<()> {
        let mut buf = [0; 512];
        while bytes != 0 {
            let n = bytes.min(buf.len() as u64) as usize;
            self.0.read_exact(&mut buf[..n]).map_err(|_| invalid())?;
            bytes -= n as u64;
        }
        Ok(())
    }

    fn byte(&mut self) -> TelemetryResult<u8> {
        Ok(self.bytes::<1>()?[0])
    }
    fn word(&mut self) -> TelemetryResult<u64> {
        Ok(u64::from_le_bytes(self.bytes()?))
    }

    fn var(&mut self) -> TelemetryResult<u64> {
        let mut value = 0;
        for shift in (0..64).step_by(7) {
            let b = self.byte()?;
            if (shift == 63 && b > 1) || (shift != 0 && b == 0) {
                return Err(invalid());
            }
            value |= u64::from(b & 127) << shift;
            if b < 128 {
                return Ok(value);
            }
        }
        Err(invalid())
    }

    pub(super) fn shape(&mut self, entry: &CatalogGroupEntry) -> TelemetryResult<Shape> {
        if &self.bytes::<8>()? != MAGIC {
            return Err(invalid());
        }
        let blocks = u32::from_le_bytes(self.bytes()?) as usize;
        let artifacts = u32::from_le_bytes(self.bytes()?) as usize;
        let block_bytes = u32::from_le_bytes(self.bytes()?) as usize;
        let profiles = self.byte()? as usize;
        if blocks == 0
            || blocks != entry.block_count as usize
            || artifacts < 2
            || !(1..=MAX_PROFILES.min(blocks)).contains(&profiles)
            || blocks > block_bytes / MIN_BLOCK
            || 80
                + artifacts as u64 * MIN_ARTIFACT as u64
                + (profiles * 35) as u64
                + block_bytes as u64
                > self.0.limit()
        {
            return Err(invalid());
        }
        Ok(Shape {
            blocks,
            artifacts,
            block_bytes,
            profiles,
        })
    }

    fn profile(&mut self) -> TelemetryResult<Profile> {
        let profile = Profile {
            cohort: self.word()?,
            placement: self.word()?,
            shape: self.word()?,
            level: i32::from_le_bytes(self.bytes()?),
            temperature: u16::from_le_bytes(self.bytes()?),
            variance: u16::from_le_bytes(self.bytes()?),
            deviation: self.byte()?,
            codec: self.byte()?,
            dictionary: match self.byte()? {
                0 => None,
                1 => Some(u128::from_le_bytes(self.bytes()?)),
                _ => return Err(invalid()),
            },
        };
        profile.codec()?;
        Ok(profile)
    }

    fn artifact(&mut self, path: &str) -> TelemetryResult<TierArtifact> {
        let kind = match self.byte()? {
            0 => TierArtifactKind::PayloadPack,
            1 => TierArtifactKind::QueryIndex,
            2 => TierArtifactKind::Dictionary,
            3 => TierArtifactKind::DictionaryCatalog,
            _ => return Err(invalid()),
        };
        let n = self.byte()? as usize;
        let bytes = self.word()?;
        let hash = blake3::Hash::from_bytes(self.bytes()?).to_hex();
        let mut name = [0; 128];
        let name = name.get_mut(..n).ok_or_else(invalid)?;
        self.0.read_exact(name).map_err(|_| invalid())?;
        let name = std::str::from_utf8(name).map_err(|_| invalid())?;
        validate_artifact_name(name)?;
        if bytes == 0 {
            return Err(invalid());
        }
        let role = kind.key_name();
        let mut object_key =
            String::with_capacity(path.len() + role.len() + name.len() + hash.len() + 3);
        for s in [path, "/", role, "-", name, "-", hash.as_str()] {
            object_key.push_str(s);
        }
        validate_object_key(&object_key)?;
        Ok(TierArtifact {
            kind,
            name: name.into(),
            bytes,
            object_key,
            checksum: hash.as_str().into(),
            checksum_algorithm: CHECKSUM_ALGORITHM.into(),
        })
    }

    pub(super) fn directory<S>(
        &mut self,
        tier: &TelemetryObjectTier<S>,
        entry: &CatalogGroupEntry,
        full: bool,
        limit: usize,
        history: bool,
    ) -> TelemetryResult<Directory> {
        let shape = self.shape(entry)?;
        let path = prefix(entry)?;
        let mut config = tier.config;
        if history {
            let defaults = ObjectTierConfig::default();
            config.max_blocks_per_group = config
                .max_blocks_per_group
                .max(defaults.max_blocks_per_group);
            config.max_group_payload_bytes = config
                .max_group_payload_bytes
                .max(defaults.max_group_payload_bytes);
        }
        if shape.blocks > config.max_blocks_per_group
            || self.word()? != entry.group_sequence
            || self.word()? != entry.checkpoint.next_placement_sequence
            || self.word()? != entry.checkpoint.next_offset
            || u32::from_le_bytes(self.bytes()?) != tier.shard_id.get()
            || u32::from_le_bytes(self.bytes()?) != tier.partition.partition_id.get()
            || u128::from_le_bytes(self.bytes()?) != tier.partition.topic_id.get()
            || self.bytes::<32>()? != *blake3::hash(path.as_bytes()).as_bytes()
        {
            return Err(invalid());
        }
        if shape.work(path.len(), full) > limit {
            return Err(capacity());
        }
        let mut artifacts = bounded_vec::<TierArtifact>(shape.artifacts)?;
        let mut payload = None;
        let mut index = false;
        for _ in 0..shape.artifacts {
            let next = self.artifact(path)?;
            if artifacts
                .iter()
                .any(|a| a.kind == next.kind && a.name == next.name)
            {
                return Err(invalid());
            }
            match next.kind {
                TierArtifactKind::PayloadPack => {
                    if next.bytes > config.max_group_payload_bytes
                        || payload.replace(next.bytes).is_some()
                    {
                        return Err(invalid());
                    }
                }
                TierArtifactKind::QueryIndex => {
                    if index {
                        return Err(invalid());
                    }
                    index = true;
                }
                _ => {}
            }
            artifacts.push(next);
        }
        if !index {
            return Err(invalid());
        }
        let mut profiles = bounded_vec(shape.profiles)?;
        for _ in 0..shape.profiles {
            let profile = self.profile()?;
            if profiles.contains(&profile) {
                return Err(invalid());
            }
            profiles.push(profile);
        }
        if self.0.limit() != shape.block_bytes as u64 {
            return Err(invalid());
        }
        Ok(Directory {
            artifacts,
            profiles,
            payload_bytes: payload.ok_or_else(invalid)?,
            block_bytes: self.0.limit(),
        })
    }

    pub(super) fn validate<S>(
        mut self,
        tier: &TelemetryObjectTier<S>,
        entry: &CatalogGroupEntry,
        limit: usize,
        history: bool,
    ) -> TelemetryResult<Directory> {
        let dir = self.directory(tier, entry, false, limit, history)?;
        self.blocks(&dir, entry, None, |_| Ok(()))?;
        Ok(dir)
    }

    pub(super) fn blocks(
        mut self,
        dir: &Directory,
        entry: &CatalogGroupEntry,
        mut retain: Option<&mut Vec<TierBlockEntry>>,
        mut visit: impl FnMut(&TierBlockEntry) -> TelemetryResult<()>,
    ) -> TelemetryResult<()> {
        let mut totals = Totals::default();
        let mut strings = Strings::default();
        for i in 0..entry.block_count {
            let code = self.byte()?;
            let p = if code == INLINE && dir.profiles.len() == MAX_PROFILES {
                self.profile()?
            } else {
                *dir.profiles.get(code as usize).ok_or_else(invalid)?
            };
            let delta = self.var()?;
            if i > 0 && delta == 0 {
                return Err(invalid());
            }
            let block_id = totals.id.checked_add(delta).ok_or_else(invalid)?;
            let first_offset = totals.first ^ self.var()?;
            let last_offset = first_offset.checked_add(self.var()?).ok_or_else(invalid)?;
            let record_count = u32::try_from(self.var()?).map_err(|_| invalid())?;
            let source_bytes = self.var()?;
            let structural_bytes = self.var()? ^ source_bytes;
            let stored_bytes = self.var()?;
            let payload_offset = totals.end.checked_add(self.var()?).ok_or_else(invalid)?;
            let span = self.var()?;
            let min_timestamp_unix_nanos = self.word()?;
            let max_timestamp_unix_nanos = min_timestamp_unix_nanos
                .checked_add(span)
                .ok_or_else(invalid)?;
            let digest = blake3::Hash::from_bytes(self.bytes()?).to_hex();
            let (min_signal_identity, max_signal_identity, correlation_filter) = if p.codec == 0 {
                (None, None, None)
            } else {
                let min = u128::from_le_bytes(self.bytes()?);
                let max = u128::from_le_bytes(self.bytes()?);
                let mut bits = [0u64; 16];
                for word in &mut bits {
                    *word = self.word()?;
                }
                (
                    Some(min),
                    Some(max),
                    Some(CorrelationBlockFilter::from_words(bits)),
                )
            };
            strings.checksum.clear();
            strings.checksum.push_str(digest.as_str());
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
            let block = TierBlockEntry {
                block_id,
                source_compression_cohort: p.cohort,
                placement_id: p.placement,
                dictionary_id,
                compression_codec: std::mem::take(&mut strings.codec),
                compression_level: p.level,
                first_offset,
                last_offset,
                record_count,
                source_bytes,
                structural_bytes,
                stored_bytes,
                min_timestamp_unix_nanos,
                max_timestamp_unix_nanos,
                compression_temperature: p.temperature,
                compression_shape_hash: p.shape,
                compression_temperature_variance_q8: p.variance,
                max_compression_temperature_deviation: p.deviation,
                payload_offset,
                payload_bytes: stored_bytes,
                payload_checksum: std::mem::take(&mut strings.checksum),
                min_signal_identity,
                max_signal_identity,
                correlation_filter,
            };
            block.validate(dir.payload_bytes)?;
            totals.add(&block)?;
            visit(&block)?;
            if let Some(out) = retain.as_mut() {
                out.push(block);
            } else {
                strings.codec = block.compression_codec;
                strings.checksum = block.payload_checksum;
                if let Some(id) = block.dictionary_id {
                    strings.id = id;
                }
            }
        }
        if self.0.limit() != 0 || !totals.matches(entry) {
            return Err(invalid());
        }
        Ok(())
    }
}

#[derive(Default)]
struct Strings {
    codec: String,
    checksum: String,
    id: String,
}

/// Recompute catalog pruning bounds as we validate the ordered block stream.
#[derive(Default)]
struct Totals {
    id: u64,
    first: u64,
    end: u64,
    payload: u64,
    offsets: Option<(u64, u64)>,
    times: Option<(u64, u64)>,
    identities: Option<(u128, u128)>,
    filter: Option<CorrelationBlockFilter>,
}

fn widen<T: Ord + Copy>(range: &mut Option<(T, T)>, low: T, high: T) {
    *range = Some(range.map_or((low, high), |(lo, hi)| (low.min(lo), high.max(hi))));
}

impl Totals {
    fn add(&mut self, b: &TierBlockEntry) -> TelemetryResult<()> {
        self.id = b.block_id;
        self.first = b.first_offset;
        self.end = b.payload_offset + b.payload_bytes;
        self.payload = self
            .payload
            .checked_add(b.payload_bytes)
            .ok_or_else(invalid)?;
        widen(&mut self.offsets, b.first_offset, b.last_offset);
        widen(
            &mut self.times,
            b.min_timestamp_unix_nanos,
            b.max_timestamp_unix_nanos,
        );
        if let (Some(min), Some(max), Some(filter)) = (
            b.min_signal_identity,
            b.max_signal_identity,
            &b.correlation_filter,
        ) {
            widen(&mut self.identities, min, max);
            self.filter
                .get_or_insert_with(Default::default)
                .union_assign(filter);
        }
        Ok(())
    }

    fn matches(&self, entry: &CatalogGroupEntry) -> bool {
        self.payload == entry.payload_bytes
            && self.offsets == Some((entry.first_offset, entry.last_offset))
            && self.times
                == Some((
                    entry.min_timestamp_unix_nanos,
                    entry.max_timestamp_unix_nanos,
                ))
            && self.identities == entry.min_signal_identity.zip(entry.max_signal_identity)
            && self.filter == entry.correlation_filter
            && entry.last_offset < entry.checkpoint.next_offset
    }
}
