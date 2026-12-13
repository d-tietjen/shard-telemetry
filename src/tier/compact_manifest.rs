//! A group owns its artifact bindings and a short table of encoding profiles.
//! The catalog still binds the exact bytes of one manifest, regardless of format.
//! The index artifact is the sole reference to the pack's template table.

use super::legacy_control::VerifiedLegacyControl;
use super::*;

mod decode;
mod encode;
mod prepared;
pub(crate) use prepared::Prepared;

use decode::{Directory, Input};
pub(super) use encode::encode;

const MAGIC: &[u8; 8] = b"STGM\x02\0\0\0";
const MAX_PROFILES: usize = 64;
const INLINE: u8 = 0xff;
// Tag, name length, byte count, BLAKE3 and at least one character.
const MIN_ARTIFACT: usize = 1 + 1 + 8 + 32 + 1;
// Profile reference, nine varints, minimum timestamp and BLAKE3.
const MIN_BLOCK: usize = 1 + 9 + 8 + 32;

impl CatalogGroupEntry {
    pub(crate) fn has_compact_manifest(&self) -> bool {
        self.manifest_key.ends_with(".bin")
    }
}

fn invalid() -> TelemetryError {
    TelemetryError::CorruptTier("invalid compact group manifest".into())
}

fn capacity() -> TelemetryError {
    TelemetryError::InvalidQuery("compact group exceeds its control allowance".into())
}

fn bounded_vec<T>(count: usize) -> TelemetryResult<Vec<T>> {
    let mut out = Vec::new();
    out.try_reserve_exact(count).map_err(|_| capacity())?;
    Ok(out)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
struct Profile {
    cohort: u64,
    placement: u64,
    dictionary: Option<u128>,
    codec: u8,
    level: i32,
    temperature: u16,
    shape: u64,
    variance: u16,
    deviation: u8,
}

impl Profile {
    fn codec(self) -> TelemetryResult<&'static str> {
        match self.codec {
            0 => Ok("zstd"),
            1 => Ok("trace-native"),
            2 => Ok("metric-native"),
            _ => Err(invalid()),
        }
    }
}

// This bounds decoded vectors even when a very small wire representation
// describes thousands of blocks. No count from an object drives a reserve
// until the minimum wire length and configured limits have both been checked.
#[derive(Clone, Copy)]
struct Shape {
    artifacts: usize,
    profiles: usize,
    blocks: usize,
    block_bytes: usize,
}

impl Shape {
    fn directory_bytes(self, prefix: usize) -> usize {
        // Two names, one object key suffix, two checksum strings and algorithm.
        let artifact = size_of::<TierArtifact>() + 2 * 128 + 32 + 2 * 64 + CHECKSUM_ALGORITHM.len();
        self.artifacts
            .saturating_mul(artifact.saturating_add(prefix))
            .saturating_add(self.profiles * size_of::<Profile>())
            .saturating_add(size_of::<Directory>())
    }

    fn work(self, prefix: usize, full: bool) -> usize {
        let slots = if full { self.blocks } else { 1 };
        self.directory_bytes(prefix)
            .saturating_add(slots.saturating_mul(size_of::<TierBlockEntry>() + 64 + 39 + 16))
    }
}

fn prefix(entry: &CatalogGroupEntry) -> TelemetryResult<&str> {
    let (path, name) = entry.manifest_key.rsplit_once('/').ok_or_else(invalid)?;
    if name
        .strip_prefix("manifest-")
        .and_then(|s| s.strip_suffix(".bin"))
        != Some(entry.manifest_checksum.as_str())
    {
        return Err(invalid());
    }
    Ok(path)
}

// Carry the exact catalog selection and decoded allowance with a parsed hit.
// A cache may be shared by readers with different control and payload limits.
#[derive(Clone, Debug)]
pub(super) struct Binding {
    pub(super) entry: CatalogGroupEntry,
    work: usize,
    pub(super) scan_work: usize,
}

impl Binding {
    pub(super) fn checked(entry: &CatalogGroupEntry, bytes: &[u8]) -> TelemetryResult<Self> {
        let shape = Input::new(bytes, entry.manifest_bytes).shape(entry)?;
        Ok(Self {
            entry: entry.clone(),
            work: shape.work(prefix(entry)?.len(), true),
            scan_work: shape.work(prefix(entry)?.len(), false),
        })
    }
    pub(super) fn matches<S>(
        &self,
        entry: &CatalogGroupEntry,
        tier: &TelemetryObjectTier<S>,
        manifest: &TierGroupManifest,
    ) -> bool {
        self.entry == *entry
            && self.work as u64 <= tier.config.max_control_object_bytes
            && manifest.shard_id == tier.shard_id.get()
            && manifest.partition_id == tier.partition.partition_id.get()
            && manifest.topic_id.parse::<u128>().ok() == Some(tier.partition.topic_id.get())
            && manifest.blocks.len() <= tier.config.max_blocks_per_group
            && manifest
                .artifact(TierArtifactKind::PayloadPack)
                .is_some_and(|p| p.bytes <= tier.config.max_group_payload_bytes)
    }
}

/// Recovery only needs the metric index binding and one descriptor at a time.
pub(super) fn recovery_scratch(entry: &CatalogGroupEntry, bytes: &[u8]) -> TelemetryResult<usize> {
    if !entry.has_compact_manifest() {
        return super::catalog_startup_budget::encoded_json_scratch(bytes);
    }
    let shape = Input::new(bytes, entry.manifest_bytes).shape(entry)?;
    Ok(bytes
        .len()
        .saturating_mul(3)
        .saturating_add(shape.work(prefix(entry)?.len(), false)))
}

pub(super) fn load<S>(
    tier: &TelemetryObjectTier<S>,
    entry: &CatalogGroupEntry,
    bytes: &[u8],
    full: bool,
) -> TelemetryResult<TierGroupManifest> {
    let mut input = Input::new(bytes, entry.manifest_bytes);
    let limit = usize::try_from(tier.config.max_control_object_bytes).unwrap_or(usize::MAX);
    let dir = input.directory(tier, entry, full, limit, false)?;
    let mut blocks = bounded_vec(if full { entry.block_count as usize } else { 0 })?;
    input.blocks(&dir, entry, full.then_some(&mut blocks), None, |_| Ok(()))?;
    Ok(TierGroupManifest {
        format_version: TIER_FORMAT_VERSION,
        group_sequence: entry.group_sequence,
        checkpoint: entry.checkpoint,
        shard_id: tier.shard_id.get(),
        partition_id: tier.partition.partition_id.get(),
        topic_id: tier.partition.topic_id.get().to_string(),
        artifacts: dir.artifacts,
        blocks,
    })
}

/// A normal-size manifest stays in its original cache allocation. A reader
/// with a lower limit uses the existing verified range reader instead.
pub(super) enum Body<'a, S> {
    Cached(bytes::Bytes),
    Owned(Vec<u8>),
    Ranges(VerifiedLegacyControl<'a, S>),
}

impl<S> Body<'_, S> {
    pub(super) fn local(&self) -> TelemetryResult<&[u8]> {
        match self {
            Self::Cached(bytes) => Ok(bytes),
            Self::Owned(bytes) => Ok(bytes),
            Self::Ranges(_) => Err(invalid()),
        }
    }
}

pub(crate) struct CompactGroup<'a, S> {
    body: Body<'a, S>,
    entry: &'a CatalogGroupEntry,
    directory: Directory,
}

impl<'a, S: TelemetryObjectStore> CompactGroup<'a, S> {
    pub(super) fn open(
        tier: &TelemetryObjectTier<S>,
        entry: &'a CatalogGroupEntry,
        mut body: Body<'a, S>,
        limit: usize,
    ) -> TelemetryResult<Self> {
        let directory = match &mut body {
            Body::Ranges(verified) => {
                let mut reader = verified.reader();
                let result = Input::new(&mut reader, entry.manifest_bytes)
                    .validate(tier, entry, limit, true);
                if let Some(err) = reader.take_failure() {
                    return Err(err);
                }
                result?
            }
            Body::Cached(bytes) => validate_bytes(tier, entry, bytes.as_ref(), limit)?,
            Body::Owned(bytes) => validate_bytes(tier, entry, bytes, limit)?,
        };
        Ok(Self {
            body,
            entry,
            directory,
        })
    }

    pub(super) fn artifacts(&self) -> &[TierArtifact] {
        &self.directory.artifacts
    }

    pub(super) fn visit(
        &mut self,
        mut visit: impl FnMut(&[TierArtifact], &TierBlockEntry) -> TelemetryResult<()>,
    ) -> TelemetryResult<()> {
        let dir = &self.directory;
        let entry = self.entry;
        let callback = |block: &TierBlockEntry| visit(&dir.artifacts, block);
        let offset = entry.manifest_bytes - dir.block_bytes;
        let local: &[u8] = match &mut self.body {
            Body::Cached(bytes) => bytes,
            Body::Owned(bytes) => bytes,
            Body::Ranges(verified) => {
                let mut reader = verified.reader();
                let result = (|| {
                    let mut input = Input::new(&mut reader, entry.manifest_bytes);
                    input.advance(offset)?;
                    input.blocks(dir, entry, None, None, callback)
                })();
                return match reader.take_failure() {
                    Some(err) => Err(err),
                    None => result,
                };
            }
        };
        let slice = local
            .get(usize::try_from(offset).map_err(|_| invalid())?..)
            .ok_or_else(invalid)?;
        Input::new(slice, dir.block_bytes).blocks(dir, entry, None, None, callback)
    }
}

fn validate_bytes<S>(
    tier: &TelemetryObjectTier<S>,
    entry: &CatalogGroupEntry,
    bytes: &[u8],
    limit: usize,
) -> TelemetryResult<Directory> {
    verify_expected_object(
        bytes,
        entry.manifest_bytes,
        &entry.manifest_checksum,
        "group manifest",
    )?;
    Input::new(bytes, entry.manifest_bytes).validate(tier, entry, limit, false)
}
