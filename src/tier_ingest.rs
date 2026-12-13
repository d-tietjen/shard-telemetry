use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::sync::Arc;

use crate::stripe::IndexedFrameAppend;
use shard_stream_core::LogicalOffset;

use crate::structural::decode_embedded_frame_index_section;
use crate::structural::pack::{Packer, Templates, validate_expansion};
use crate::{
    CompressionCohortId, EmbeddedFrameIndex, TelemetryError, TelemetryResult, TierBlockEntry,
};

mod group;
mod stream;
pub(crate) use stream::TierIngestIndexReader;

const QUERY_INDEX_MAGIC: &[u8; 8] = b"SLTQIX1\0";
const PACK_INDEX_MAGIC: &[u8; 8] = b"SLTQIX2\0";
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
    validate_expansion(structural_bytes, rows, work)?;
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

pub(crate) fn write_tier_ingest_group(
    appends: &[IndexedFrameAppend],
    payload_path: &Path,
    query_index_path: &Path,
    grouping: Option<(crate::NativeQueryWorkLimits, usize)>,
) -> TelemetryResult<Vec<TierBlockEntry>> {
    if appends.is_empty() || appends.iter().any(|append| append.frames.is_empty()) {
        return Err(TelemetryError::ObjectStore(
            "an ingest tier group requires nonempty appends and frames".into(),
        ));
    }
    create_parent(payload_path)?;
    create_parent(query_index_path)?;
    let pack = grouping.filter(|_| appends.iter().all(|a| a.tenant == appends[0].tenant));
    if let Some(blocks) = write_group(
        appends,
        payload_path,
        query_index_path,
        grouping,
        pack.is_some(),
    )? {
        return Ok(blocks);
    }
    // A small final pack can save less than its dictionary costs. Rebuild
    // only the private spool after all temporary buffers have been dropped.
    write_group(appends, payload_path, query_index_path, grouping, false)?
        .ok_or(TelemetryError::RecordTooLarge)
}

fn write_group(
    appends: &[IndexedFrameAppend],
    payload_path: &Path,
    query_index_path: &Path,
    grouping: Option<(crate::NativeQueryWorkLimits, usize)>,
    pack: bool,
) -> TelemetryResult<Option<Vec<TierBlockEntry>>> {
    let budget = grouping
        .filter(|_| pack)
        .map_or(0, |(_, scratch)| scratch / 4);
    let mut packer = grouping
        .filter(|_| pack)
        .map(|(work, _)| Packer::new(budget, work))
        .unwrap_or_default();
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
    let mut payload = std::io::BufWriter::with_capacity(
        buffer,
        open_truncated(payload_path, "create ingest payload pack")?,
    );
    let mut raw_index = Vec::new();
    // The stored count is known only after grouping complete append prefixes.
    append_u32(&mut raw_index, 0);
    let mut stored = 0_u32;
    let mut groups = group::Groups::default();
    let mut remaining = appends;
    let mut blocks = Vec::new();
    let mut payload_offset = 0u64;
    let mut previous_frame_id = None;
    while let Some(first) = remaining.first() {
        let grouped = match grouping {
            Some((query, scratch)) => groups.next(remaining, query, scratch - budget)?,
            None => None,
        };
        let (consumed, append) = match &grouped {
            Some((n, joined)) => (*n, joined),
            None => (1, first),
        };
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
        append_bytes(&mut raw_index, append.tenant.as_bytes())?;
        append_u64(&mut raw_index, append.first_offset.get());
        append_u64(&mut raw_index, append.last_offset.get());
        append_u32(&mut raw_index, append.record_count);
        append_u32(
            &mut raw_index,
            u32::try_from(append.frames.len()).map_err(|_| TelemetryError::RecordTooLarge)?,
        );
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
            let compact = if packer.eligible(frame) {
                if grouped.is_none() {
                    crate::ingest_pack::decompress_scan_frame(frame, &mut groups.structural)?;
                }
                packer.pack(frame, &groups.structural)?
            } else {
                None
            };
            let bytes = compact.unwrap_or(&frame.compressed);
            let payload_bytes =
                u64::try_from(bytes.len()).map_err(|_| TelemetryError::RecordTooLarge)?;
            let payload_checksum = checksum_bytes(bytes);
            payload
                .write_all(bytes)
                .map_err(|error| storage_io("write ingest payload pack", error))?;
            append_u64(&mut raw_index, frame.frame_id);
            append_u64(&mut raw_index, frame.cohort.get());
            append_u32(&mut raw_index, frame.record_count());
            append_u64(
                &mut raw_index,
                u64::try_from(frame.structural_bytes)
                    .map_err(|_| TelemetryError::RecordTooLarge)?,
            );
            append_u64(&mut raw_index, frame.min_timestamp_unix_nanos);
            append_u64(&mut raw_index, frame.max_timestamp_unix_nanos);
            append_u64(&mut raw_index, payload_offset);
            append_u64(&mut raw_index, payload_bytes);
            let length_offset = raw_index.len();
            append_u32(&mut raw_index, 0);
            let start = raw_index.len();
            frame.index.encode_into(&mut raw_index)?;
            let len = u32::try_from(raw_index.len() - start)
                .map_err(|_| TelemetryError::RecordTooLarge)?;
            if len >= PACK_FLAG {
                return Err(TelemetryError::RecordTooLarge);
            }
            let tagged = if compact.is_some() {
                len | PACK_FLAG
            } else {
                len
            };
            raw_index[length_offset..start].copy_from_slice(&tagged.to_le_bytes());
            blocks.push(TierBlockEntry {
                block_id: frame.frame_id,
                source_compression_cohort: frame.cohort.get(),
                placement_id: frame.cohort.get(),
                dictionary_id: None,
                compression_codec: "zstd".into(),
                compression_level: 1,
                first_offset: append.first_offset.get(),
                last_offset: append.last_offset.get(),
                record_count: frame.record_count(),
                source_bytes: u64::try_from(frame.structural_bytes)
                    .map_err(|_| TelemetryError::RecordTooLarge)?,
                structural_bytes: u64::try_from(frame.structural_bytes)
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
            payload_offset = payload_offset
                .checked_add(payload_bytes)
                .ok_or(TelemetryError::RecordTooLarge)?;
        }
    }
    raw_index[..4].copy_from_slice(&stored.to_le_bytes());
    let dictionary = packer.dictionary();
    let magic = if dictionary.is_empty() {
        QUERY_INDEX_MAGIC
    } else {
        let extra = 4 + dictionary.len();
        let original = raw_index.len();
        let charge = Templates::charge(dictionary.len())?;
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
        raw_index[..4].copy_from_slice(&(dictionary.len() as u32).to_le_bytes());
        raw_index[4..extra].copy_from_slice(dictionary);
        PACK_INDEX_MAGIC
    };
    if raw_index.len() > MAX_QUERY_INDEX_BYTES {
        return Err(TelemetryError::RecordTooLarge);
    }
    payload
        .flush()
        .map_err(|error| storage_io("flush ingest payload pack", error))?;
    payload
        .get_ref()
        .sync_data()
        .map_err(|error| storage_io("sync ingest payload pack", error))?;
    let compressed_index = zstd::bulk::compress(&raw_index, QUERY_INDEX_LEVEL)
        .map_err(|error| TelemetryError::CompressionFailed(error.to_string()))?;
    let mut index_file = open_truncated(query_index_path, "create ingest query index")?;
    index_file
        .write_all(magic)
        .and_then(|()| index_file.write_all(&(raw_index.len() as u64).to_le_bytes()))
        .and_then(|()| index_file.write_all(&compressed_index))
        .and_then(|()| index_file.sync_data())
        .map_err(|error| storage_io("write ingest query index", error))?;
    sync_parent(payload_path)?;
    if payload_path.parent() != query_index_path.parent() {
        sync_parent(query_index_path)?;
    }
    Ok(Some(blocks))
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
) -> TelemetryResult<(Vec<u8>, bool)> {
    let packed = encoded.starts_with(PACK_INDEX_MAGIC);
    if encoded.len() < QUERY_INDEX_HEADER_BYTES
        || !(packed || encoded.starts_with(QUERY_INDEX_MAGIC))
    {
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
    Ok((raw, packed))
}

/// Checks control expansion and per-frame rows before parsing a bounded query index.
pub(crate) fn decode_tier_ingest_group_with_work_limits(
    encoded: &[u8],
    blocks: &[TierBlockEntry],
    work: Option<crate::NativeQueryWorkLimits>,
) -> TelemetryResult<Vec<DecodedTierIngestAppend>> {
    let (raw, packed) = decode_index_bytes(encoded, work)?;
    let uncompressed_bytes = raw.len();
    let mut cursor = 0usize;
    let dictionary = if packed {
        let bytes = read_bytes(&raw, &mut cursor)?;
        let charge = Templates::charge(bytes.len())?;
        if let Some(work) = work {
            work.control(uncompressed_bytes.saturating_add(charge) as u64)?;
        }
        Some(Templates::parse(bytes.to_vec())?)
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
            let index_bytes = read_extent(&raw, &mut cursor, (length & !PACK_FLAG) as usize)?;
            let index = decode_embedded_frame_index_section(
                index_bytes,
                usize::try_from(frame_record_count).map_err(|_| TelemetryError::RecordTooLarge)?,
            )?;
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
