//! One exact allocation for the wire image. Reuse the structural integer codec.

use super::*;
use crate::structural::{varint_length, write_varint};

const HEADER: usize = 101;
const SIGNAL: usize = 2 * 16 + 16 * 8;

impl Profile {
    fn of(b: &TierBlockEntry) -> TelemetryResult<Self> {
        Ok(Self {
            cohort: b.source_compression_cohort,
            placement: b.placement_id,
            dictionary: b
                .dictionary_id
                .as_deref()
                .map(str::parse)
                .transpose()
                .map_err(|_| invalid())?,
            codec: match b.compression_codec.as_str() {
                "zstd" => 0,
                "trace-native" => 1,
                "metric-native" => 2,
                _ => return Err(invalid()),
            },
            level: b.compression_level,
            temperature: b.compression_temperature,
            shape: b.compression_shape_hash,
            variance: b.compression_temperature_variance_q8,
            deviation: b.max_compression_temperature_deviation,
        })
    }

    fn len(self) -> usize {
        35 + if self.dictionary.is_some() { 16 } else { 0 }
    }

    fn write(self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.cohort.to_le_bytes());
        out.extend_from_slice(&self.placement.to_le_bytes());
        out.extend_from_slice(&self.shape.to_le_bytes());
        out.extend_from_slice(&self.level.to_le_bytes());
        out.extend_from_slice(&self.temperature.to_le_bytes());
        out.extend_from_slice(&self.variance.to_le_bytes());
        out.extend_from_slice(&[
            self.deviation,
            self.codec,
            u8::from(self.dictionary.is_some()),
        ]);
        if let Some(id) = self.dictionary {
            out.extend_from_slice(&id.to_le_bytes());
        }
    }
}

#[derive(Default)]
struct Previous {
    id: u64,
    first: u64,
    end: u64,
}

impl Previous {
    // Both passes use exactly the same deltas. A group may have gaps in its
    // payload and multiple frames with the very same logical bounds.
    fn fields(&mut self, b: &TierBlockEntry) -> TelemetryResult<[u64; 9]> {
        let fields = [
            b.block_id.checked_sub(self.id).ok_or_else(invalid)?,
            b.first_offset ^ self.first,
            b.last_offset
                .checked_sub(b.first_offset)
                .ok_or_else(invalid)?,
            b.record_count.into(),
            b.source_bytes,
            b.structural_bytes ^ b.source_bytes,
            b.stored_bytes,
            b.payload_offset.checked_sub(self.end).ok_or_else(invalid)?,
            b.max_timestamp_unix_nanos
                .checked_sub(b.min_timestamp_unix_nanos)
                .ok_or_else(invalid)?,
        ];
        self.id = b.block_id;
        self.first = b.first_offset;
        self.end = b
            .payload_offset
            .checked_add(b.payload_bytes)
            .ok_or_else(invalid)?;
        Ok(fields)
    }
}

fn digest(out: &mut Vec<u8>, hex: &str) -> TelemetryResult<()> {
    out.extend_from_slice(
        blake3::Hash::from_hex(hex)
            .map_err(|_| invalid())?
            .as_bytes(),
    );
    Ok(())
}

/// The caller has validated the group. A noncanonical decimal dictionary
/// name is a legal legacy spelling, so retain JSON for that rare input.
pub(in crate::tier) fn encode(
    manifest: &TierGroupManifest,
    path: &str,
    limit: u64,
) -> TelemetryResult<Option<Vec<u8>>> {
    let count = manifest.blocks.len();
    let artifacts = manifest.artifacts.len();
    let mut profiles = bounded_vec(count.min(MAX_PROFILES))?;
    let mut previous = Previous::default();
    let mut block_bytes = 0usize;
    for b in &manifest.blocks {
        if b.dictionary_id
            .as_ref()
            .is_some_and(|id| id.starts_with('+') || (id.len() > 1 && id.starts_with('0')))
        {
            return Ok(None);
        }
        let profile = Profile::of(b)?;
        if !profiles.contains(&profile) {
            if profiles.len() == MAX_PROFILES {
                block_bytes = block_bytes.saturating_add(profile.len());
            } else {
                profiles.push(profile);
            }
        }
        let fields = previous.fields(b)?;
        let signal = if profile.codec == 0 { 0 } else { SIGNAL };
        block_bytes = block_bytes.saturating_add(
            1 + 8 + 32 + signal + fields.into_iter().map(varint_length).sum::<usize>(),
        );
    }
    let shape = Shape {
        artifacts,
        profiles: profiles.len(),
        blocks: count,
        block_bytes,
    };
    // Publishing a pack must not make the public full-manifest reader
    // exceed the very same control limit after restart.
    ensure_control_size(
        shape.work(path.len(), true),
        limit,
        "decoded group manifest",
    )?;
    let bytes = manifest
        .artifacts
        .iter()
        .fold(HEADER, |n, a| n.saturating_add(42 + a.name.len()))
        .saturating_add(profiles.iter().map(|p| p.len()).sum::<usize>())
        .saturating_add(block_bytes);
    ensure_control_size(bytes, limit, "group manifest")?;
    let mut out = bounded_vec(bytes)?;
    out.extend_from_slice(MAGIC);
    for n in [count, artifacts, block_bytes] {
        out.extend_from_slice(&u32::try_from(n).map_err(|_| capacity())?.to_le_bytes());
    }
    out.push(profiles.len() as u8);
    out.extend_from_slice(&manifest.group_sequence.to_le_bytes());
    out.extend_from_slice(&manifest.checkpoint.next_placement_sequence.to_le_bytes());
    out.extend_from_slice(&manifest.checkpoint.next_offset.to_le_bytes());
    out.extend_from_slice(&manifest.shard_id.to_le_bytes());
    out.extend_from_slice(&manifest.partition_id.to_le_bytes());
    out.extend_from_slice(
        &manifest
            .topic_id
            .parse::<u128>()
            .map_err(|_| invalid())?
            .to_le_bytes(),
    );
    out.extend_from_slice(blake3::hash(path.as_bytes()).as_bytes());
    debug_assert_eq!(out.len(), HEADER);
    for a in &manifest.artifacts {
        let kind = match a.kind {
            TierArtifactKind::PayloadPack => 0,
            TierArtifactKind::QueryIndex => 1,
            TierArtifactKind::Dictionary => 2,
            TierArtifactKind::DictionaryCatalog => 3,
        };
        out.extend_from_slice(&[kind, u8::try_from(a.name.len()).map_err(|_| invalid())?]);
        out.extend_from_slice(&a.bytes.to_le_bytes());
        digest(&mut out, &a.checksum)?;
        out.extend_from_slice(a.name.as_bytes());
    }
    for p in &profiles {
        p.write(&mut out);
    }
    let mut previous = Previous::default();
    for b in &manifest.blocks {
        let profile = Profile::of(b)?;
        if let Some(i) = profiles.iter().position(|p| p == &profile) {
            out.push(i as u8);
        } else {
            out.push(INLINE);
            profile.write(&mut out);
        }
        for v in previous.fields(b)? {
            write_varint(v, &mut out);
        }
        out.extend_from_slice(&b.min_timestamp_unix_nanos.to_le_bytes());
        digest(&mut out, &b.payload_checksum)?;
        if let (Some(min), Some(max), Some(filter)) = (
            b.min_signal_identity,
            b.max_signal_identity,
            &b.correlation_filter,
        ) {
            out.extend_from_slice(&min.to_le_bytes());
            out.extend_from_slice(&max.to_le_bytes());
            for word in filter.words() {
                out.extend_from_slice(&word.to_le_bytes());
            }
        }
    }
    if out.len() != bytes {
        return Err(invalid());
    }
    Ok(Some(out))
}
