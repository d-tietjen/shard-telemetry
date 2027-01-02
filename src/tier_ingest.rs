use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::sync::Arc;

use crate::stripe::IndexedFrameAppend;
use shard_stream_core::LogicalOffset;

use crate::structural::decode_embedded_frame_index_section;
use crate::structural::pack::{Packer, Templates, summary};
use crate::{
    CompressionCohortId, EmbeddedFrameIndex, TelemetryError, TelemetryResult, TierBlockEntry,
};

mod cost;
mod group;
#[cfg(test)]
mod object_tests;
mod output;
mod stream;
pub(crate) use stream::TierIngestIndexReader;

const QUERY_INDEX_MAGIC: &[u8; 8] = b"SLTQIX1\0";
const PACK_INDEX_MAGIC: &[u8; 8] = b"SLTQIX2\0";
const PAGE_INDEX_MAGIC: &[u8; 8] = b"SLTQIX3\0";

const SUMMARY_INDEX_MAGIC: &[u8; 8] = b"SLTQIX4\0";
const MIXED_INDEX_MAGIC: &[u8; 8] = b"SLTQIX5\0";
const DECLARED_INDEX_MAGIC: &[u8; 8] = b"SLTQIX6\0";
const SUMMARY_FLAG: u32 = 1 << 30;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Layout {
    Plain,
    Templates,
    Pages,
    Summaries,
    Mixed,
    Declared,
}

impl Layout {
    fn read(encoded: &[u8]) -> TelemetryResult<Self> {
        match encoded.get(..8) {
            Some(bytes) if bytes == QUERY_INDEX_MAGIC => Ok(Self::Plain),
            Some(bytes) if bytes == PACK_INDEX_MAGIC => Ok(Self::Templates),
            Some(bytes) if bytes == PAGE_INDEX_MAGIC => Ok(Self::Pages),
            Some(bytes) if bytes == SUMMARY_INDEX_MAGIC => Ok(Self::Summaries),
            Some(bytes) if bytes == MIXED_INDEX_MAGIC => Ok(Self::Mixed),
            Some(bytes) if bytes == DECLARED_INDEX_MAGIC => Ok(Self::Declared),
            _ => Err(TelemetryError::CorruptTier(
                "ingest query-index header is invalid".into(),
            )),
        }
    }

    fn has_summaries(self) -> bool {
        matches!(self, Self::Summaries | Self::Mixed | Self::Declared)
    }

    fn embedded(self, tag: u8) -> TelemetryResult<Self> {
        if self == Self::Declared && tag != 3 {
            return Err(TelemetryError::CorruptTier(
                "declared index requires a page dictionary".into(),
            ));
        }
        inner_layout(tag)
    }
}

fn inner_layout(tag: u8) -> TelemetryResult<Layout> {
    match tag {
        1 => Ok(Layout::Plain),
        2 => Ok(Layout::Templates),
        3 => Ok(Layout::Pages),
        _ => Err(TelemetryError::CorruptTier(
            "invalid summary dictionary kind".into(),
        )),
    }
}

fn index_length(length: u32, summaries: bool) -> (usize, bool) {
    let tagged = summaries && length & SUMMARY_FLAG != 0;
    let mask = if tagged {
        PACK_FLAG | SUMMARY_FLAG
    } else {
        PACK_FLAG
    };
    ((length & !mask) as usize, tagged)
}

fn split_field(
    field: &[u8],
    tagged: bool,
    layout: Layout,
) -> TelemetryResult<(&[u8], Option<&[u8]>)> {
    if !tagged {
        return Ok((field, None));
    }
    let invalid = || TelemetryError::CorruptTier("invalid log summary extent".into());
    let (body, length) = field.split_last_chunk::<2>().ok_or_else(invalid)?;
    let bytes = u16::from_le_bytes(*length) as usize;
    if bytes == 0 || bytes > summary::MAX_SUMMARY || bytes >= body.len() {
        return Err(invalid());
    }
    let (index, summary) = body.split_at(body.len() - bytes);
    if !matches!(layout, Layout::Mixed | Layout::Declared) && summary::is_mixed(summary) {
        return Err(invalid());
    }
    Ok((index, Some(summary)))
}

// The bounded raw index never has room for a 2 GiB field.
const PACK_FLAG: u32 = 1 << 31;
const QUERY_INDEX_HEADER_BYTES: usize = QUERY_INDEX_MAGIC.len() + 8;
const QUERY_INDEX_LEVEL: i32 = 1;
const MAX_QUERY_INDEX_BYTES: usize = 2 * 1024 * 1024 * 1024;

#[derive(Debug, Clone)]
pub(crate) struct DecodedTierIngestFrame {
    pub(crate) frame_id: u64,
    pub(crate) cohort: CompressionCohortId,
    pub(crate) record_count: u32,
    pub(crate) structural_bytes: usize,
    pub(crate) min_timestamp_unix_nanos: u64,
    pub(crate) max_timestamp_unix_nanos: u64,
    pub(crate) payload_offset: u64,
    pub(crate) payload_bytes: u64,
    pub(crate) payload_checksum: String,
    pub(crate) index: Arc<EmbeddedFrameIndex>,
    pub(crate) templates: Option<Arc<Templates>>,
}

impl DecodedTierIngestFrame {
    pub(crate) fn with_payload(
        &self,
        compressed: bytes::Bytes,
    ) -> crate::ingest_pack::IndexedIngestFrame {
        crate::ingest_pack::IndexedIngestFrame {
            frame_id: self.frame_id,
            cohort: self.cohort,
            structural_bytes: self.structural_bytes,
            min_timestamp_unix_nanos: self.min_timestamp_unix_nanos,
            max_timestamp_unix_nanos: self.max_timestamp_unix_nanos,
            compressed,
            index: Arc::clone(&self.index),
            templates: self.templates.clone(),
        }
    }
}

fn frame_templates(
    length: u32,
    dictionary: &Option<Arc<Templates>>,
    structural_bytes: usize,
    rows: u32,
    work: Option<crate::NativeQueryWorkLimits>,
) -> TelemetryResult<Option<Arc<Templates>>> {
    if length & PACK_FLAG == 0 {
        return Ok(None);
    }
    let dictionary = dictionary.as_ref().ok_or_else(|| {
        TelemetryError::CorruptTier("packed frame has no template dictionary".into())
    })?;
    dictionary.validate_frame(structural_bytes, rows, work)?;
    Ok(Some(Arc::clone(dictionary)))
}

#[derive(Debug, Clone)]
pub(crate) struct DecodedTierIngestAppend {
    pub(crate) tenant: String,
    pub(crate) first_offset: LogicalOffset,
    pub(crate) last_offset: LogicalOffset,
    pub(crate) record_count: u32,
    pub(crate) frames: Vec<DecodedTierIngestFrame>,
}

/// Keep only sizing information across publications. No values, schema
/// assumptions or dictionary ordinals survive a pack. The loaded catalog
/// selects a hint only for a contiguous successor of the same tenant.
#[derive(Clone, Copy, Debug)]
pub(crate) struct LayoutHint {
    sequence: u64,
    tenant: u64,
    blocks: usize,
    mean_bytes: usize,
}

impl LayoutHint {
    fn tenant(tenant: &str) -> u64 {
        let mut tag = [0; 8];
        tag.copy_from_slice(&blake3::hash(tenant.as_bytes()).as_bytes()[..8]);
        u64::from_le_bytes(tag)
    }

    pub(crate) fn from_group(
        sequence: u64,
        appends: &[IndexedFrameAppend],
        blocks: &[TierBlockEntry],
    ) -> Option<Self> {
        let first = appends.first()?;
        if blocks.is_empty() || appends.iter().any(|a| a.tenant != first.tenant) {
            return None;
        }
        let bytes = blocks
            .iter()
            .fold(0u64, |n, b| n.saturating_add(b.structural_bytes));
        Some(Self {
            sequence,
            tenant: Self::tenant(&first.tenant),
            blocks: blocks.len(),
            mean_bytes: usize::try_from(bytes / blocks.len() as u64).ok()?,
        })
    }

    pub(crate) fn compatible(
        self,
        root: &crate::CatalogRoot,
        appends: &[IndexedFrameAppend],
    ) -> bool {
        let Some((page, first)) = root.pages.last().zip(appends.first()) else {
            return false;
        };
        self.sequence == page.last_group_sequence
            && Some(page.last_checkpoint) == root.latest_checkpoint
            && page.last_checkpoint.next_offset == first.first_offset.get()
            && first
                .frames
                .first()
                .is_some_and(|frame| frame.frame_id == root.next_block_id)
            && self.tenant == Self::tenant(&first.tenant)
            && appends.iter().all(|a| a.tenant == first.tenant)
    }
}

pub(crate) fn write_tier_ingest_group(
    appends: &[IndexedFrameAppend],
    payload_path: &Path,
    query_index_path: &Path,
    grouping: Option<(crate::NativeQueryWorkLimits, usize)>,
    hint: Option<LayoutHint>,
) -> TelemetryResult<Vec<TierBlockEntry>> {
    seal_tier_ingest_group(
        appends,
        payload_path,
        query_index_path,
        grouping,
        hint,
        None,
    )
    .map(|(blocks, _)| blocks)
}

pub(crate) fn seal_tier_ingest_group(
    appends: &[IndexedFrameAppend],
    payload_path: &Path,
    query_index_path: &Path,
    grouping: Option<(crate::NativeQueryWorkLimits, usize)>,
    hint: Option<LayoutHint>,
    plan: Option<crate::tier::PackPlan<'_>>,
) -> TelemetryResult<(Vec<TierBlockEntry>, Option<crate::tier::SealedPack>)> {
    check_appends(appends)?;
    create_parent(payload_path)?;
    create_parent(query_index_path)?;
    let output = Destination::Files(payload_path, query_index_path, plan);
    let group = select_group(appends, Some(output), grouping, hint)?;
    Ok((group.blocks, group.payload))
}

pub(crate) fn seal_log_memory(
    appends: &[IndexedFrameAppend],
    sequence: u64,
    checkpoint: crate::tier::TierCheckpoint,
    limits: crate::NativeQueryWorkLimits,
    scratch: usize,
    plan: crate::tier::PackPlan<'_>,
) -> TelemetryResult<crate::tier::StagedGroup> {
    check_appends(appends)?;
    // The diskless writer has already paid for literal frames. The optional
    // layouts would decompress them and invoke the unbounded codecs again.
    let group = write_group(
        appends,
        Some(Destination::Memory(plan)),
        Some((limits, scratch)),
        Layout::Plain,
        None,
        &mut Attempt {
            memory: true,
            ..Attempt::default()
        },
    )?
    .ok_or(TelemetryError::RecordTooLarge)?;
    let payload = group.payload.ok_or(TelemetryError::RecordTooLarge)?;
    let index = group.index.ok_or(TelemetryError::RecordTooLarge)?;
    Ok(crate::tier::StagedGroup::in_memory(
        crate::TelemetrySignal::Logs,
        sequence,
        checkpoint,
        group.blocks,
        payload,
        index,
    ))
}

fn check_appends(appends: &[IndexedFrameAppend]) -> TelemetryResult<()> {
    if appends.is_empty() || appends.iter().any(|append| append.frames.is_empty()) {
        return Err(TelemetryError::ObjectStore(
            "an ingest tier group requires nonempty appends and frames".into(),
        ));
    }
    Ok(())
}

fn select_group(
    appends: &[IndexedFrameAppend],
    output: Spool<'_>,
    grouping: Option<(crate::NativeQueryWorkLimits, usize)>,
    hint: Option<LayoutHint>,
) -> TelemetryResult<Group> {
    let memory = matches!(output, Some(Destination::Memory(_)));
    let candidate = best_group(
        appends,
        output,
        grouping,
        hint,
        cfg!(feature = "declared-log-packs"),
        memory,
    )?;
    if !candidate.declared {
        return Ok(candidate);
    }

    // Re-run the incumbent selection without opening either spool. Its scratch
    // replaces the candidate's released buffers. Only one descriptor vector
    // is live. All of this precedes publication, so no extra object requests.
    let prior = match best_group(appends, None, grouping, hint, false, memory) {
        Ok(prior) => prior,
        Err(TelemetryError::RecordTooLarge) if memory => return Ok(candidate),
        Err(e) => return Err(e),
    };
    if candidate.beats(&prior) {
        return Ok(candidate);
    }
    drop(candidate);
    best_group(appends, output, grouping, hint, false, memory)
}

#[derive(Clone, Copy)]
enum Destination<'a> {
    Files(&'a Path, &'a Path, Option<crate::tier::PackPlan<'a>>),
    Memory(crate::tier::PackPlan<'a>),
}

type Spool<'a> = Option<Destination<'a>>;

struct Group {
    blocks: Vec<TierBlockEntry>,
    payload: Option<crate::tier::SealedPack>,
    index: Option<Vec<u8>>,
    object_bytes: u64,
    total: u64,
    declared: bool,
}

impl Group {
    fn beats(&self, prior: &Group) -> bool {
        // Leave room for the artifact-length varints and retain the older
        // format on ties. Never trade a larger object for fewer descriptors.
        self.object_bytes <= prior.object_bytes && self.total.saturating_add(16) < prior.total
    }
}

#[derive(Default)]
struct Attempt {
    memory: bool,
    allow_declarations: bool,
    declared: bool,
    retry_pages: bool,
}

fn best_group(
    appends: &[IndexedFrameAppend],
    output: Spool<'_>,
    grouping: Option<(crate::NativeQueryWorkLimits, usize)>,
    hint: Option<LayoutHint>,
    allow_declarations: bool,
    memory: bool,
) -> TelemetryResult<Group> {
    let mut attempt = Attempt {
        memory,
        allow_declarations,
        ..Attempt::default()
    };
    if grouping.is_some() && appends.iter().all(|a| a.tenant == appends[0].tenant) {
        for layout in [Layout::Summaries, Layout::Pages, Layout::Templates] {
            if layout == Layout::Pages && !attempt.retry_pages {
                continue;
            }
            if let Some(group) = write_group(appends, output, grouping, layout, hint, &mut attempt)?
            {
                return Ok(group);
            }
            // A full dictionary or oversized index must not deprive the
            // incumbent of the same attempt, including its search summaries.
            if attempt.declared {
                attempt = Attempt {
                    memory,
                    ..Attempt::default()
                };
                if let Some(group) =
                    write_group(appends, output, grouping, layout, hint, &mut attempt)?
                {
                    return Ok(group);
                }
            }
        }
    }
    // Rebuild only the private spool after dropping all temporary buffers.
    // The fallback must preserve every original append boundary.
    write_group(
        appends,
        output,
        // The plain layout still has to fit the destination's decoded and
        // encoded index budgets. File-based fallback keeps its existing rules.
        if memory { grouping } else { None },
        Layout::Plain,
        None,
        &mut Attempt {
            memory,
            ..Attempt::default()
        },
    )?
    .ok_or(TelemetryError::RecordTooLarge)
}

fn append_header(raw_index: &mut Vec<u8>, append: &IndexedFrameAppend) -> TelemetryResult<()> {
    append_bytes(raw_index, append.tenant.as_bytes())?;
    append_u64(raw_index, append.first_offset.get());
    append_u64(raw_index, append.last_offset.get());
    append_u32(raw_index, append.record_count);
    append_u32(
        raw_index,
        u32::try_from(append.frames.len()).map_err(|_| TelemetryError::RecordTooLarge)?,
    );
    Ok(())
}

fn frame_header(
    raw_index: &mut Vec<u8>,
    frame: &crate::ingest_pack::IndexedIngestFrame,
    structural_bytes: usize,
    payload_offset: u64,
    payload_bytes: u64,
    packed: bool,
    summary: &[u8],
) -> TelemetryResult<()> {
    append_u64(raw_index, frame.frame_id);
    append_u64(raw_index, frame.cohort.get());
    append_u32(raw_index, frame.record_count());
    append_u64(
        raw_index,
        u64::try_from(structural_bytes).map_err(|_| TelemetryError::RecordTooLarge)?,
    );
    append_u64(raw_index, frame.min_timestamp_unix_nanos);
    append_u64(raw_index, frame.max_timestamp_unix_nanos);
    append_u64(raw_index, payload_offset);
    append_u64(raw_index, payload_bytes);
    let length_offset = raw_index.len();
    append_u32(raw_index, 0);
    let start = raw_index.len();
    frame.index.encode_into(raw_index)?;
    if !summary.is_empty() {
        raw_index.extend_from_slice(summary);
        raw_index.extend_from_slice(&(summary.len() as u16).to_le_bytes());
    }
    let len = u32::try_from(raw_index.len() - start).map_err(|_| TelemetryError::RecordTooLarge)?;
    if len >= PACK_FLAG || (!summary.is_empty() && len >= SUMMARY_FLAG) {
        return Err(TelemetryError::RecordTooLarge);
    }
    let mut tagged = if packed { len | PACK_FLAG } else { len };
    if !summary.is_empty() {
        tagged |= SUMMARY_FLAG;
    }
    raw_index[length_offset..start].copy_from_slice(&tagged.to_le_bytes());
    Ok(())
}

fn write_group(
    appends: &[IndexedFrameAppend],
    output: Spool<'_>,
    grouping: Option<(crate::NativeQueryWorkLimits, usize)>,
    layout: Layout,
    hint: Option<LayoutHint>,
    attempt: &mut Attempt,
) -> TelemetryResult<Option<Group>> {
    // Reserve fixed planning space and the added index capacity before
    // packing. Preserve the combined-size test on regrouped and typed pages.
    // On unchanged frames, permit a small explicit index cost for search.
    let index_limits = grouping;
    let memory_limits = grouping.filter(|_| attempt.memory);
    let grouping = grouping.filter(|_| layout != Layout::Plain);
    let mut remaining_summary =
        grouping
            .filter(|_| layout == Layout::Summaries)
            .map_or(0, |(work, scratch)| {
                (scratch / 64)
                    .min(work.max_control_object_bytes / 16)
                    .min((scratch / 4).saturating_sub(summary::BUILD_BYTES) / 4)
            });
    let mut summarized = false;
    let mut mixed = false;
    let (budget, mut packer) = match (grouping, layout) {
        (Some((work, scratch)), Layout::Pages | Layout::Summaries) => {
            let reserved = if remaining_summary == 0 {
                0
            } else {
                summary::BUILD_BYTES + 4 * remaining_summary
            };
            (
                scratch / 2,
                Packer::with_pages(scratch / 2 - reserved, work),
            )
        }
        (Some((work, scratch)), Layout::Templates) => (scratch / 4, Packer::new(scratch / 4, work)),
        _ => (0, Packer::default()),
    };
    if attempt.allow_declarations {
        packer.enable_declarations();
    }
    // One immutable frame can go straight to the file. Coalesce small
    // frames without reserving a full buffer for a sparse group.
    let buffer = if appends.len() == 1 && appends[0].frames.len() == 1 {
        0
    } else {
        let mut bytes = 0usize;
        for frame in appends.iter().flat_map(|append| &append.frames) {
            bytes = bytes.saturating_add(frame.compressed.len());
            if bytes >= 64 * 1024 {
                break;
            }
        }
        bytes.min(64 * 1024)
    };
    let mut raw_index = Vec::new();
    if matches!(output, Some(Destination::Memory(_))) {
        // The literal index has two zero-width columns, one residual ID,
        // one membership word and no postings. Include both envelope headers.
        let bytes = appends.iter().fold(4usize, |bytes, append| {
            bytes
                .saturating_add(28 + append.tenant.len())
                .saturating_add(append.frames.len().saturating_mul(64 + 32))
        });
        let (_, scratch) = memory_limits.ok_or(TelemetryError::RecordTooLarge)?;
        if bytes > scratch / 3 {
            return Ok(None);
        }
        raw_index
            .try_reserve_exact(bytes)
            .map_err(|_| TelemetryError::RecordTooLarge)?;
    }
    let mut blocks = Vec::new();
    // The publisher funds one descriptor per input frame. Grouping may
    // shrink that count. Don't retain a geometric tail in the upload queue.
    let max_blocks: usize = appends.iter().map(|a| a.frames.len()).sum();
    // The file and grouped representations have the same upper bound, but
    // hundreds of input frames can produce a single retained allocation.
    let initial_handles = if grouping.is_some() { 1 } else { max_blocks };
    let mut payload = output.map(|dest| {
        let (path, plan) = match dest {
            Destination::Files(path, _, plan) => (Some(path), plan),
            Destination::Memory(plan) => (None, Some(plan)),
        };
        output::Output::new(path, buffer, initial_handles, plan)
    });
    if output.is_some() {
        let expected = if grouping.is_none() {
            max_blocks
        } else {
            hint.map_or(4, |prior| prior.blocks).min(max_blocks)
        };
        blocks
            .try_reserve_exact(expected)
            .map_err(|_| TelemetryError::RecordTooLarge)?;
    }
    if let Some(previous) = hint {
        let n = previous.blocks.min(max_blocks);
        let _ = raw_index.try_reserve_exact(n.saturating_mul(64));
        packer.prime(
            previous
                .mean_bytes
                .min(appends[0].frames[0].structural_bytes),
        );
    }
    // The stored count is known only after grouping complete append prefixes.
    append_u32(&mut raw_index, 0);
    let mut stored = 0_u32;
    let mut cost = cost::Cost::default();
    let mut regrouped = false;
    let mut groups = group::Groups::new(attempt.memory);
    let mut storage = [0; summary::MAX_SUMMARY];
    let mut remaining = appends;
    let mut payload_offset = 0u64;
    let mut previous_frame_id = None;
    while let Some(first) = remaining.first() {
        let grouped = match grouping {
            Some((query, scratch)) => groups.next(
                remaining,
                query,
                scratch - budget,
                matches!(layout, Layout::Pages | Layout::Summaries),
            )?,
            None => None,
        };
        let (consumed, append) = match &grouped {
            Some((n, joined)) => (*n, joined),
            None => (1, first),
        };
        regrouped |= consumed > 1;
        remaining = &remaining[consumed..];
        stored = stored
            .checked_add(1)
            .ok_or(TelemetryError::RecordTooLarge)?;
        if append.tenant.is_empty()
            || append.first_offset > append.last_offset
            || append.record_count == 0
        {
            return Err(TelemetryError::CorruptTier(
                "ingest tier append bounds are invalid".into(),
            ));
        }
        if let Some((limits, _)) = memory_limits {
            // Tenant length, two offsets, row/frame counts and one fixed
            // header per frame. Reject before extending an oversized index.
            let minimum = 28usize
                .saturating_add(append.tenant.len())
                .saturating_add(64usize.saturating_mul(append.frames.len()));
            if raw_index.len().saturating_add(minimum) > limits.max_control_object_bytes {
                return Ok(None);
            }
        }
        append_header(&mut raw_index, append)?;
        for frame in &append.frames {
            if previous_frame_id.is_some_and(|previous| previous >= frame.frame_id)
                || frame.record_count() == 0
                || frame.compressed.is_empty()
                || frame.min_timestamp_unix_nanos > frame.max_timestamp_unix_nanos
            {
                return Err(TelemetryError::CorruptTier(
                    "ingest tier frame metadata is invalid".into(),
                ));
            }
            previous_frame_id = Some(frame.frame_id);
            let eligible = packer.eligible(frame);
            let compact = if eligible {
                if grouped.is_none() || append.frames.len() > 1 {
                    crate::ingest_pack::decompress_scan_frame(frame, &mut groups.structural)?;
                }
                // Regrouping can leave a single output frame even with
                // many inputs. It must pay for its own dictionary. If the
                // dictionary loses, keep the compacted frame itself.
                let sole = stored == 1 && remaining.is_empty() && append.frames.len() == 1;
                packer.pack(frame, &groups.structural, sole)?
            } else {
                None
            };
            let packed = compact.is_some();
            let bytes = compact
                .as_ref()
                .map_or(&frame.compressed[..], |body| body.as_slice());
            let encoded_len = bytes.len();
            let payload_bytes =
                u64::try_from(encoded_len).map_err(|_| TelemetryError::RecordTooLarge)?;
            let payload_checksum = if let Some(writer) = &mut payload {
                let checksum = checksum_bytes(bytes);
                writer.write(frame, compact, grouped.is_some())?;
                Some(checksum)
            } else {
                None
            };
            let structural_bytes = if packed {
                packer.expanded_bytes()
            } else {
                frame.structural_bytes
            };
            // Keep proofs and the packed layout IDs in the same index field.
            // One-off events keep their old representation.
            let summary = if eligible && frame.record_count() >= 64 && remaining_summary > 2 {
                let limit = storage
                    .len()
                    .min(frame.record_count() as usize * 2 - 2)
                    .min((encoded_len / 16).max(128))
                    .min(remaining_summary - 2);
                if let Ok(n) =
                    packer.write_summary(frame, &groups.structural, &mut storage[..limit])
                {
                    remaining_summary -= n + 2;
                    summarized = true;
                    mixed |= summary::is_mixed(&storage[..n]);
                    attempt.retry_pages = true;
                    &storage[..n]
                } else {
                    &[]
                }
            } else {
                &[]
            };
            // Preflight under the encoding grant, then check the exact
            // serialized length before growing the next frame.
            if let Some((_, scratch)) = memory_limits
                && raw_index
                    .len()
                    .saturating_add(frame.index.cache_bytes())
                    .saturating_add(summary.len() + 66)
                    > scratch
            {
                return Ok(None);
            }
            frame_header(
                &mut raw_index,
                frame,
                structural_bytes,
                payload_offset,
                payload_bytes,
                packed,
                summary,
            )?;
            if memory_limits
                .is_some_and(|(limits, _)| raw_index.len() > limits.max_control_object_bytes)
            {
                return Ok(None);
            }
            cost.add(append, frame, structural_bytes, payload_bytes);
            if let Some(payload_checksum) = payload_checksum {
                if blocks.len() == blocks.capacity() {
                    let extra = blocks
                        .len()
                        .max(1)
                        .min(max_blocks.saturating_sub(blocks.len()));
                    if extra == 0 {
                        return Err(TelemetryError::RecordTooLarge);
                    }
                    blocks
                        .try_reserve_exact(extra)
                        .map_err(|_| TelemetryError::RecordTooLarge)?;
                }
                blocks.push(TierBlockEntry {
                    block_id: frame.frame_id,
                    source_compression_cohort: frame.cohort.get(),
                    placement_id: frame.cohort.get(),
                    dictionary_id: None,
                    compression_codec: "zstd".into(),
                    compression_level: if matches!(output, Some(Destination::Memory(_))) {
                        0
                    } else {
                        1
                    },
                    first_offset: append.first_offset.get(),
                    last_offset: append.last_offset.get(),
                    record_count: frame.record_count(),
                    source_bytes: u64::try_from(structural_bytes)
                        .map_err(|_| TelemetryError::RecordTooLarge)?,
                    structural_bytes: u64::try_from(structural_bytes)
                        .map_err(|_| TelemetryError::RecordTooLarge)?,
                    stored_bytes: payload_bytes,
                    min_timestamp_unix_nanos: frame.min_timestamp_unix_nanos,
                    max_timestamp_unix_nanos: frame.max_timestamp_unix_nanos,
                    compression_temperature: 0,
                    compression_shape_hash: frame.cohort.get(),
                    compression_temperature_variance_q8: 0,
                    max_compression_temperature_deviation: 0,
                    payload_offset,
                    payload_bytes,
                    payload_checksum,
                    min_signal_identity: None,
                    max_signal_identity: None,
                    correlation_filter: None,
                });
            }
            payload_offset = payload_offset
                .checked_add(payload_bytes)
                .ok_or(TelemetryError::RecordTooLarge)?;
        }
    }
    raw_index[..4].copy_from_slice(&stored.to_le_bytes());
    attempt.declared = packer.has_declarations();
    if !packer.finish()? {
        return Ok(None);
    }
    let dictionary = packer.dictionary();
    let prefix = usize::from(summarized || attempt.declared);
    let magic = if dictionary.is_empty() {
        if summarized {
            raw_index.insert(0, 1);
        }
        QUERY_INDEX_MAGIC
    } else {
        let extra = prefix + 4 + dictionary.len();
        let original = raw_index.len();
        let charge = Templates::dictionary_charge(dictionary.len(), packer.has_pages())?;
        if !packer.profitable()
            || original.saturating_add(extra) > MAX_QUERY_INDEX_BYTES
            || grouping
                .is_none_or(|(work, _)| original + extra + charge > work.max_control_object_bytes)
        {
            return Ok(None);
        }
        raw_index
            .try_reserve_exact(extra)
            .map_err(|_| TelemetryError::RecordTooLarge)?;
        raw_index.resize(original + extra, 0);
        raw_index.copy_within(..original, extra);
        if prefix != 0 {
            raw_index[0] = if packer.has_pages() { 3 } else { 2 };
        }
        raw_index[prefix..prefix + 4].copy_from_slice(&(dictionary.len() as u32).to_le_bytes());
        raw_index[prefix + 4..extra].copy_from_slice(dictionary);
        if packer.has_pages() {
            PAGE_INDEX_MAGIC
        } else {
            PACK_INDEX_MAGIC
        }
    };
    let magic = if attempt.declared {
        DECLARED_INDEX_MAGIC
    } else if mixed {
        MIXED_INDEX_MAGIC
    } else if summarized {
        SUMMARY_INDEX_MAGIC
    } else {
        magic
    };
    // Combined frames can add term postings even without a dictionary.
    // Apply the same whole-index limits as a cold reader, including the
    // header on disk, before installing either optional layout.
    if index_limits.is_some_and(|(work, _)| {
        raw_index.len() > work.max_control_object_bytes || raw_index.len() > MAX_QUERY_INDEX_BYTES
    }) {
        return Ok(None);
    }
    if raw_index.len() > MAX_QUERY_INDEX_BYTES {
        return Err(TelemetryError::RecordTooLarge);
    }
    let measure = regrouped || packer.has_pages();
    drop(packer);
    drop(groups);
    let raw_len = raw_index.len();
    let compressed_index = if matches!(output, Some(Destination::Memory(_))) {
        let (_, scratch) = memory_limits.ok_or(TelemetryError::RecordTooLarge)?;
        crate::encoding_work::object::frame(&raw_index, scratch / 3)?
    } else {
        zstd::bulk::compress(&raw_index, QUERY_INDEX_LEVEL)
            .map_err(|error| TelemetryError::CompressionFailed(error.to_string()))?
    };
    if index_limits.is_some_and(|(work, _)| {
        compressed_index.len() + QUERY_INDEX_HEADER_BYTES > work.max_control_object_bytes
    }) {
        return Ok(None);
    }
    if measure
        && !cost.smaller_than_input(appends, compressed_index.len(), &mut raw_index, budget)?
    {
        return Ok(None);
    }
    let index_bytes = compressed_index.len() + QUERY_INDEX_HEADER_BYTES;
    let mut group = Group {
        blocks,
        payload: None,
        index: None,
        object_bytes: payload_offset.saturating_add(index_bytes as u64),
        total: cost.with_index(index_bytes),
        declared: attempt.declared,
    };
    let (Some(dest), Some(payload)) = (output, payload) else {
        return Ok(Some(group));
    };
    group.payload = payload.finish()?;
    let Destination::Files(payload_path, query_index_path, _) = dest else {
        // Reuse the compressed allocation. The header and body are identical
        // to the file index so readers need no special case.
        let mut index = compressed_index;
        index
            .try_reserve_exact(QUERY_INDEX_HEADER_BYTES)
            .map_err(|_| TelemetryError::RecordTooLarge)?;
        let len = index.len();
        index.resize(index_bytes, 0);
        index.copy_within(..len, QUERY_INDEX_HEADER_BYTES);
        index[..magic.len()].copy_from_slice(magic);
        index[magic.len()..QUERY_INDEX_HEADER_BYTES]
            .copy_from_slice(&(raw_len as u64).to_le_bytes());
        group.index = Some(index);
        return Ok(Some(group));
    };
    let mut index_file = open_truncated(query_index_path, "create ingest query index")?;
    index_file
        .write_all(magic)
        .and_then(|()| index_file.write_all(&(raw_len as u64).to_le_bytes()))
        .and_then(|()| index_file.write_all(&compressed_index))
        .and_then(|()| index_file.sync_data())
        .map_err(|error| storage_io("write ingest query index", error))?;
    sync_parent(payload_path)?;
    if payload_path.parent() != query_index_path.parent() {
        sync_parent(query_index_path)?;
    }
    Ok(Some(group))
}

pub(crate) fn decode_tier_ingest_group(
    encoded: &[u8],
    blocks: &[TierBlockEntry],
) -> TelemetryResult<Vec<DecodedTierIngestAppend>> {
    decode_tier_ingest_group_with_work_limits(encoded, blocks, None)
}

// Shared admission for bulk decoding and incremental reads over a small
// verified index. Check the declared size before allocating the output.
fn decode_index_bytes(
    encoded: &[u8],
    work: Option<crate::NativeQueryWorkLimits>,
) -> TelemetryResult<(Vec<u8>, Layout)> {
    let layout = Layout::read(encoded)?;
    if encoded.len() < QUERY_INDEX_HEADER_BYTES {
        return Err(TelemetryError::CorruptTier(
            "ingest query-index header is invalid".into(),
        ));
    }
    let uncompressed_bytes = usize::try_from(u64::from_le_bytes(
        encoded[QUERY_INDEX_MAGIC.len()..QUERY_INDEX_HEADER_BYTES]
            .try_into()
            .expect("fixed query-index length"),
    ))
    .map_err(|_| TelemetryError::RecordTooLarge)?;
    if uncompressed_bytes == 0 || uncompressed_bytes > MAX_QUERY_INDEX_BYTES {
        return Err(TelemetryError::CorruptTier(
            "ingest query-index decoded length is invalid".into(),
        ));
    }
    if let Some(work) = work {
        work.control(encoded.len() as u64)?;
        work.control(uncompressed_bytes as u64)?;
    }
    let raw = zstd::bulk::decompress(&encoded[QUERY_INDEX_HEADER_BYTES..], uncompressed_bytes)
        .map_err(|error| {
            TelemetryError::CorruptTier(format!("decompress ingest query index: {error}"))
        })?;
    if raw.len() != uncompressed_bytes {
        return Err(TelemetryError::CorruptTier(
            "ingest query-index decoded length changed".into(),
        ));
    }
    Ok((raw, layout))
}

/// Checks control expansion and per-frame rows before parsing a bounded query index.
pub(crate) fn decode_tier_ingest_group_with_work_limits(
    encoded: &[u8],
    blocks: &[TierBlockEntry],
    work: Option<crate::NativeQueryWorkLimits>,
) -> TelemetryResult<Vec<DecodedTierIngestAppend>> {
    let (raw, layout) = decode_index_bytes(encoded, work)?;
    let uncompressed_bytes = raw.len();
    let outer = layout;
    let summaries = layout.has_summaries();
    let mut cursor = usize::from(summaries);
    let layout = if summaries {
        layout.embedded(raw[0])?
    } else {
        layout
    };
    let dictionary = if layout != Layout::Plain {
        let bytes = read_bytes(&raw, &mut cursor)?;
        let charge = Templates::dictionary_charge(bytes.len(), layout == Layout::Pages)?;
        if let Some(work) = work {
            work.control(uncompressed_bytes.saturating_add(charge) as u64)?;
        }
        Some(if outer == Layout::Declared {
            Templates::declared_dictionary(bytes)?
        } else {
            Templates::read_dictionary(bytes.to_vec(), layout == Layout::Pages)?
        })
    } else {
        None
    };
    let append_count = read_u32(&raw, &mut cursor)? as usize;
    ensure_count(append_count, raw.len().saturating_sub(cursor))?;
    let mut appends = Vec::with_capacity(append_count);
    let mut block_index = 0usize;
    for _ in 0..append_count {
        let tenant = String::from_utf8(read_bytes(&raw, &mut cursor)?.to_vec()).map_err(|_| {
            TelemetryError::CorruptTier("ingest query-index tenant is not UTF-8".into())
        })?;
        let first_offset = LogicalOffset::new(read_u64(&raw, &mut cursor)?);
        let last_offset = LogicalOffset::new(read_u64(&raw, &mut cursor)?);
        let record_count = read_u32(&raw, &mut cursor)?;
        let frame_count = read_u32(&raw, &mut cursor)? as usize;
        if tenant.is_empty() || first_offset > last_offset || record_count == 0 {
            return Err(TelemetryError::CorruptTier(
                "ingest query-index append metadata is invalid".into(),
            ));
        }
        ensure_count(frame_count, blocks.len().saturating_sub(block_index))?;
        let mut frames = Vec::with_capacity(frame_count);
        for _ in 0..frame_count {
            let frame_id = read_u64(&raw, &mut cursor)?;
            let cohort = CompressionCohortId::new(read_u64(&raw, &mut cursor)?);
            let frame_record_count = read_u32(&raw, &mut cursor)?;
            if let Some(work) = work {
                work.rows(frame_record_count as usize)?;
            }
            let structural_bytes = usize::try_from(read_u64(&raw, &mut cursor)?)
                .map_err(|_| TelemetryError::RecordTooLarge)?;
            let min_timestamp_unix_nanos = read_u64(&raw, &mut cursor)?;
            let max_timestamp_unix_nanos = read_u64(&raw, &mut cursor)?;
            let payload_offset = read_u64(&raw, &mut cursor)?;
            let payload_bytes = read_u64(&raw, &mut cursor)?;
            let length = read_u32(&raw, &mut cursor)?;
            let templates = frame_templates(
                length,
                &dictionary,
                structural_bytes,
                frame_record_count,
                work,
            )?;
            let (length, tagged) = index_length(length, summaries);
            let (index_bytes, summary) =
                split_field(read_extent(&raw, &mut cursor, length)?, tagged, outer)?;
            let index = decode_embedded_frame_index_section(
                index_bytes,
                usize::try_from(frame_record_count).map_err(|_| TelemetryError::RecordTooLarge)?,
            )?;
            if let Some(bytes) = summary {
                summary::Summary::new(bytes, dictionary.as_deref()).validate(&index)?;
            }
            let block = blocks.get(block_index).ok_or_else(|| {
                TelemetryError::CorruptTier(
                    "ingest query index has more frames than manifest".into(),
                )
            })?;
            if block.block_id != frame_id
                || block.source_compression_cohort != cohort.get()
                || block.first_offset != first_offset.get()
                || block.last_offset != last_offset.get()
                || block.record_count != frame_record_count
                || block.structural_bytes != structural_bytes as u64
                || block.min_timestamp_unix_nanos != min_timestamp_unix_nanos
                || block.max_timestamp_unix_nanos != max_timestamp_unix_nanos
                || block.payload_offset != payload_offset
                || block.payload_bytes != payload_bytes
            {
                return Err(TelemetryError::CorruptTier(
                    "ingest query index disagrees with group manifest".into(),
                ));
            }
            frames.push(DecodedTierIngestFrame {
                frame_id,
                cohort,
                record_count: frame_record_count,
                structural_bytes,
                min_timestamp_unix_nanos,
                max_timestamp_unix_nanos,
                payload_offset,
                payload_bytes,
                payload_checksum: block.payload_checksum.clone(),
                templates,
                index: Arc::new(index),
            });
            block_index += 1;
        }
        if frames.is_empty() {
            return Err(TelemetryError::CorruptTier(
                "ingest query-index append has no frames".into(),
            ));
        }
        appends.push(DecodedTierIngestAppend {
            tenant,
            first_offset,
            last_offset,
            record_count,
            frames,
        });
    }
    if cursor != raw.len() || block_index != blocks.len() {
        return Err(TelemetryError::CorruptTier(
            "ingest query index has trailing or missing frames".into(),
        ));
    }
    Ok(appends)
}

fn create_parent(path: &Path) -> TelemetryResult<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)
            .map_err(|error| storage_io("create ingest tier spool", error))?;
    }
    Ok(())
}

fn open_truncated(path: &Path, operation: &str) -> TelemetryResult<File> {
    OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(path)
        .map_err(|error| storage_io(operation, error))
}

fn sync_parent(path: &Path) -> TelemetryResult<()> {
    let Some(parent) = path.parent() else {
        return Ok(());
    };
    File::open(parent)
        .and_then(|directory| directory.sync_all())
        .map_err(|error| storage_io("sync ingest tier spool directory", error))
}

fn append_u32(output: &mut Vec<u8>, value: u32) {
    output.extend_from_slice(&value.to_le_bytes());
}

fn append_u64(output: &mut Vec<u8>, value: u64) {
    output.extend_from_slice(&value.to_le_bytes());
}

fn append_bytes(output: &mut Vec<u8>, value: &[u8]) -> TelemetryResult<()> {
    append_u32(
        output,
        u32::try_from(value.len()).map_err(|_| TelemetryError::RecordTooLarge)?,
    );
    output.extend_from_slice(value);
    Ok(())
}

fn read_u32(bytes: &[u8], cursor: &mut usize) -> TelemetryResult<u32> {
    Ok(u32::from_le_bytes(read_array(bytes, cursor)?))
}

fn read_u64(bytes: &[u8], cursor: &mut usize) -> TelemetryResult<u64> {
    Ok(u64::from_le_bytes(read_array(bytes, cursor)?))
}

fn read_bytes<'a>(bytes: &'a [u8], cursor: &mut usize) -> TelemetryResult<&'a [u8]> {
    let length = read_u32(bytes, cursor)? as usize;
    read_extent(bytes, cursor, length)
}

fn read_extent<'a>(
    bytes: &'a [u8],
    cursor: &mut usize,
    length: usize,
) -> TelemetryResult<&'a [u8]> {
    let end = cursor
        .checked_add(length)
        .ok_or(TelemetryError::RecordTooLarge)?;
    let value = bytes.get(*cursor..end).ok_or_else(|| {
        TelemetryError::CorruptTier("ingest query-index field is truncated".into())
    })?;
    *cursor = end;
    Ok(value)
}

fn read_array<const N: usize>(bytes: &[u8], cursor: &mut usize) -> TelemetryResult<[u8; N]> {
    let end = cursor
        .checked_add(N)
        .ok_or(TelemetryError::RecordTooLarge)?;
    let value = bytes
        .get(*cursor..end)
        .ok_or_else(|| TelemetryError::CorruptTier("ingest query index is truncated".into()))?
        .try_into()
        .expect("fixed read length");
    *cursor = end;
    Ok(value)
}

fn ensure_count(count: usize, remaining: usize) -> TelemetryResult<()> {
    if count <= remaining {
        Ok(())
    } else {
        Err(TelemetryError::CorruptTier(
            "ingest query-index count exceeds remaining bytes".into(),
        ))
    }
}

fn checksum_bytes(bytes: &[u8]) -> String {
    blake3::hash(bytes).to_hex().to_string()
}

fn storage_io(operation: &str, error: std::io::Error) -> TelemetryError {
    TelemetryError::StorageIo(format!("{operation}: {error}"))
}
