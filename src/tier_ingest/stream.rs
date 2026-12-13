use std::io::{self, BufRead, Chain, Cursor, Read, Take};
use std::mem::size_of;

use super::*;
use crate::NativeQueryWorkLimits;

#[cfg(test)]
mod tests;

const FRAME_HEADER_BYTES: usize = 8 * 7 + 4;
const MIN_FRAME_BYTES: usize = FRAME_HEADER_BYTES + 4;
const MIN_APPEND_BYTES: usize = 4 + 1 + 8 + 8 + 4 + 4 + MIN_FRAME_BYTES;
const ZSTD_MIN_WINDOW_LOG: u32 = 10;
// All SLTQIX1 writers use the zstd level-one preset, capped at a 512 KiB window.
const LEGACY_ZSTD_MAX_WINDOW_LOG: u32 = 19;
const ZSTD_CONTEXT_BYTES: usize = 128 * 1024;
const ZSTD_MAX_BLOCK_BYTES: usize = 128 * 1024;
const ZSTD_BUFFER_PADDING: usize = 128;
const ZSTD_PREFIX_BYTES: usize = 6;
const ZSTD_MAGIC: [u8; 4] = [0x28, 0xb5, 0x2f, 0xfd];

type ZstdInput<R> = Chain<Cursor<[u8; ZSTD_PREFIX_BYTES]>, Take<R>>;

/// A reusable pull reader driven by the manifest's ordered block stream.
///
/// The input reader owns its range buffer and object verification. The codec
/// only reads the declared encoded extent and retains one append header and
/// one decoded index at a time. Discard the reader after the first error.
pub(crate) struct TierIngestIndexReader<R: BufRead> {
    decoder: zstd::stream::read::Decoder<'static, ZstdInput<R>>,
    dictionary: Option<Arc<Templates>>,
    decoder_bytes: usize,
    work: NativeQueryWorkLimits,
    decoded_remaining: usize,
    appends_remaining: usize,
    append: Option<AppendHeader>,
    previous_block_id: Option<u64>,
    next_payload_offset: u64,
    failed: bool,
}

struct AppendHeader {
    tenant: String,
    first_offset: LogicalOffset,
    last_offset: LogicalOffset,
    record_count: u32,
    rows_remaining: u32,
    frames_remaining: usize,
}

/// One verified legacy frame and the append metadata shared by its siblings.
#[derive(Debug)]
pub(crate) struct LegacyTierIngestFrame<'a> {
    pub(crate) tenant: &'a str,
    pub(crate) first_offset: LogicalOffset,
    pub(crate) last_offset: LogicalOffset,
    pub(crate) record_count: u32,
    pub(crate) frame: DecodedTierIngestFrame,
    /// True exactly once after all of the append's declared rows were checked.
    pub(crate) last_in_append: bool,
}

impl<R: BufRead> TierIngestIndexReader<R> {
    pub(crate) fn open(
        input: R,
        encoded_bytes: u64,
        work: NativeQueryWorkLimits,
    ) -> TelemetryResult<Self> {
        let maximum = zstd::zstd_safe::compress_bound(MAX_QUERY_INDEX_BYTES)
            .saturating_add(QUERY_INDEX_HEADER_BYTES);
        if encoded_bytes <= QUERY_INDEX_HEADER_BYTES as u64 || encoded_bytes > maximum as u64 {
            return Err(corrupt("encoded extent is invalid"));
        }
        let mut encoded = input.take(encoded_bytes);
        let mut magic = [0; QUERY_INDEX_MAGIC.len()];
        encoded
            .read_exact(&mut magic)
            .map_err(|error| stream_error("read header", error))?;
        if &magic != QUERY_INDEX_MAGIC && &magic != PACK_INDEX_MAGIC {
            return Err(corrupt("header is invalid"));
        }
        let mut length = [0; size_of::<u64>()];
        encoded
            .read_exact(&mut length)
            .map_err(|error| stream_error("read decoded length", error))?;
        let decoded_bytes = u64::from_le_bytes(length);
        if decoded_bytes == 0 || decoded_bytes > MAX_QUERY_INDEX_BYTES as u64 {
            return Err(corrupt("decoded extent is invalid"));
        }
        let decoded_bytes =
            usize::try_from(decoded_bytes).map_err(|_| TelemetryError::RecordTooLarge)?;
        let mut prefix = [0; ZSTD_PREFIX_BYTES];
        encoded
            .read_exact(&mut prefix)
            .map_err(|error| stream_error("read zstd prefix", error))?;
        if prefix[..4] != ZSTD_MAGIC {
            return Err(corrupt("zstd frame magic is invalid"));
        }
        let window_log = if prefix[4] & 0x20 != 0 {
            // For a single segment, zstd makes the content size its window.
            decoded_bytes
                .max(1 << ZSTD_MIN_WINDOW_LOG)
                .next_power_of_two()
                .ilog2()
        } else {
            // A streaming encoder can advertise a larger history window than
            // the decoded size. Charge the frame descriptor before decoding.
            ZSTD_MIN_WINDOW_LOG + u32::from(prefix[5] >> 3) + u32::from(prefix[5] & 7 != 0)
        };
        if window_log > LEGACY_ZSTD_MAX_WINDOW_LOG {
            return Err(corrupt(
                "zstd frame requires too much memory for a legacy index",
            ));
        }
        let window_bytes = 1usize << window_log;
        // The decoder needs the history window, one input and two output
        // blocks plus context and copy padding. The caller's BufRead allocation
        // is outside this codec charge and must be budgeted by the caller.
        let decoder_bytes = ZSTD_CONTEXT_BYTES
            + window_bytes
            + 3 * window_bytes.min(ZSTD_MAX_BLOCK_BYTES)
            + ZSTD_BUFFER_PADDING;
        work.control(decoder_bytes as u64)?;
        let mut decoder =
            zstd::stream::read::Decoder::with_buffer(Cursor::new(prefix).chain(encoded))
                .map_err(|error| stream_error("open zstd stream", error))?
                .single_frame();
        decoder
            .window_log_max(window_log)
            .map_err(|error| stream_error("set zstd window", error))?;
        let mut reader = Self {
            decoder,
            decoder_bytes,
            dictionary: None,
            work,
            decoded_remaining: decoded_bytes,
            appends_remaining: 0,
            append: None,
            previous_block_id: None,
            next_payload_offset: 0,
            failed: false,
        };
        if &magic == PACK_INDEX_MAGIC {
            let length = reader.read_u32()? as usize;
            reader.decoder_bytes += Templates::charge(length)?;
            work.control(reader.decoder_bytes as u64)?;
            reader.dictionary = Some(Templates::parse(reader.read_field(length)?)?);
        }
        let append_count = reader.read_u32()? as usize;
        if append_count == 0 || append_count > reader.decoded_remaining / MIN_APPEND_BYTES {
            return Err(corrupt("append count exceeds the decoded extent"));
        }
        reader.appends_remaining = append_count;
        Ok(reader)
    }

    pub(crate) fn read_frame(
        &mut self,
        block: &TierBlockEntry,
    ) -> TelemetryResult<LegacyTierIngestFrame<'_>> {
        if self.failed {
            return Err(corrupt("reader has already failed"));
        }
        self.failed = true;
        if self
            .append
            .as_ref()
            .is_none_or(|append| append.frames_remaining == 0)
        {
            self.read_append()?;
        }
        let frame_id = self.read_u64()?;
        let cohort = CompressionCohortId::new(self.read_u64()?);
        let record_count = self.read_u32()?;
        let structural_bytes = self.read_u64()?;
        let min_timestamp_unix_nanos = self.read_u64()?;
        let max_timestamp_unix_nanos = self.read_u64()?;
        let payload_offset = self.read_u64()?;
        let payload_bytes = self.read_u64()?;
        let length = self.read_u32()?;
        let index_bytes = (length & !PACK_FLAG) as usize;
        let append = self
            .append
            .as_ref()
            .ok_or_else(|| corrupt("missing append header"))?;
        if frame_id != block.block_id
            || self
                .previous_block_id
                .is_some_and(|previous| previous >= frame_id)
            || cohort.get() != block.source_compression_cohort
            || append.first_offset.get() != block.first_offset
            || append.last_offset.get() != block.last_offset
            || record_count != block.record_count
            || structural_bytes != block.structural_bytes
            || min_timestamp_unix_nanos != block.min_timestamp_unix_nanos
            || max_timestamp_unix_nanos != block.max_timestamp_unix_nanos
            || min_timestamp_unix_nanos > max_timestamp_unix_nanos
            || payload_offset != block.payload_offset
            || payload_offset != self.next_payload_offset
            || payload_bytes != block.payload_bytes
            || payload_bytes == 0
            || block.payload_checksum.len() != blake3::OUT_LEN * 2
        {
            return Err(corrupt("frame disagrees with its ordered manifest block"));
        }
        let last_in_append = append.frames_remaining == 1;
        let rows_remaining = append.rows_remaining.checked_sub(record_count);
        let Some(rows_remaining) = rows_remaining.filter(|&rows| {
            record_count != 0
                && if last_in_append {
                    rows == 0
                } else {
                    rows as usize >= append.frames_remaining - 1
                }
        }) else {
            return Err(corrupt("frame row counts do not cover the append"));
        };
        let next_payload_offset = payload_offset
            .checked_add(payload_bytes)
            .ok_or(TelemetryError::RecordTooLarge)?;
        let structural_bytes =
            usize::try_from(structural_bytes).map_err(|_| TelemetryError::RecordTooLarge)?;
        let rows = record_count as usize;
        self.work.rows(rows)?;
        let templates = frame_templates(
            length,
            &self.dictionary,
            structural_bytes,
            record_count,
            Some(self.work),
        )?;
        self.check_frame_bytes(append.tenant.len(), index_bytes, rows)?;
        let index = self.read_field(index_bytes)?;
        let index = decode_embedded_frame_index_section(&index, rows)?;

        self.previous_block_id = Some(frame_id);
        self.next_payload_offset = next_payload_offset;
        self.failed = false;
        let append = self
            .append
            .as_mut()
            .ok_or_else(|| corrupt("missing append header"))?;
        append.frames_remaining -= 1;
        append.rows_remaining = rows_remaining;
        Ok(LegacyTierIngestFrame {
            tenant: &append.tenant,
            first_offset: append.first_offset,
            last_offset: append.last_offset,
            record_count: append.record_count,
            frame: DecodedTierIngestFrame {
                frame_id,
                cohort,
                record_count,
                structural_bytes,
                min_timestamp_unix_nanos,
                max_timestamp_unix_nanos,
                payload_offset,
                payload_bytes,
                payload_checksum: block.payload_checksum.clone(),
                templates,
                index: Arc::new(index),
            },
            last_in_append,
        })
    }

    /// Checks that both streams finished at their exact declared boundaries.
    pub(crate) fn finish(mut self) -> TelemetryResult<()> {
        if self.failed
            || self.appends_remaining != 0
            || self
                .append
                .as_ref()
                .is_some_and(|append| append.frames_remaining != 0)
            || self.decoded_remaining != 0
        {
            return Err(corrupt(
                "index has trailing bytes or missing manifest blocks",
            ));
        }
        // zstd may return the last decoded byte before examining the frame
        // checksum. Read to its actual end without allocating another buffer.
        let mut extra = [0; 1];
        if self
            .decoder
            .read(&mut extra)
            .map_err(|error| stream_error("finish zstd stream", error))?
            != 0
            || self.decoder.into_inner().into_inner().1.limit() != 0
        {
            return Err(corrupt(
                "zstd stream has trailing bytes or a different decoded length",
            ));
        }
        Ok(())
    }

    fn read_append(&mut self) -> TelemetryResult<()> {
        self.append = None;
        if self.appends_remaining == 0 {
            return Err(corrupt("manifest has more blocks than the index"));
        }
        let tenant_bytes = self.read_u32()? as usize;
        self.work
            .control(self.decoder_bytes.saturating_add(tenant_bytes) as u64)?;
        let tenant = String::from_utf8(self.read_field(tenant_bytes)?)
            .map_err(|_| corrupt("append tenant is not UTF-8"))?;
        let first_offset = LogicalOffset::new(self.read_u64()?);
        let last_offset = LogicalOffset::new(self.read_u64()?);
        let record_count = self.read_u32()?;
        let frames_remaining = self.read_u32()? as usize;
        let offset_count = last_offset
            .get()
            .checked_sub(first_offset.get())
            .and_then(|distance| distance.checked_add(1));
        if tenant.is_empty()
            || offset_count != Some(u64::from(record_count))
            || frames_remaining == 0
            || frames_remaining > record_count as usize
            || frames_remaining > self.decoded_remaining / MIN_FRAME_BYTES
        {
            return Err(corrupt("append metadata is invalid"));
        }
        self.append = Some(AppendHeader {
            tenant,
            first_offset,
            last_offset,
            record_count,
            rows_remaining: record_count,
            frames_remaining,
        });
        self.appends_remaining -= 1;
        Ok(())
    }

    fn check_frame_bytes(
        &self,
        tenant_bytes: usize,
        index_bytes: usize,
        rows: usize,
    ) -> TelemetryResult<()> {
        if index_bytes > self.work.max_decoded_sidecar_bytes {
            return Err(TelemetryError::InvalidQuery(
                "legacy log query-index field exceeds the decoded sidecar allowance".into(),
            ));
        }
        // Locator vectors can reserve one typed entry per remaining encoded
        // byte. Parsed entries consume input before the next vector reserves
        // it, so their combined capacity is at most the encoded extent.
        // Include one decoded u32 per encoded locator ID byte and both packed
        // columns plus a temporary u32 ordinal per row for run-length decode.
        let bytes_per_index_byte = 1 + size_of::<(u32, Vec<u32>)>() + size_of::<u32>();
        let frame_bytes = index_bytes
            .saturating_mul(bytes_per_index_byte)
            .saturating_add(rows.saturating_mul(3 * size_of::<u32>()))
            .saturating_add(size_of::<EmbeddedFrameIndex>() + 128);
        self.work.control(
            self.decoder_bytes
                .saturating_add(tenant_bytes)
                .saturating_add(frame_bytes) as u64,
        )
    }

    fn read_u32(&mut self) -> TelemetryResult<u32> {
        let mut bytes = [0; size_of::<u32>()];
        self.read_exact(&mut bytes)?;
        Ok(u32::from_le_bytes(bytes))
    }

    fn read_u64(&mut self) -> TelemetryResult<u64> {
        let mut bytes = [0; size_of::<u64>()];
        self.read_exact(&mut bytes)?;
        Ok(u64::from_le_bytes(bytes))
    }

    fn read_field(&mut self, length: usize) -> TelemetryResult<Vec<u8>> {
        self.require_decoded_bytes(length)?;
        let mut bytes = Vec::new();
        bytes.try_reserve_exact(length).map_err(|_| {
            TelemetryError::InvalidQuery("ingest query-index field allocation refused".into())
        })?;
        bytes.resize(length, 0);
        self.read_exact(&mut bytes)?;
        Ok(bytes)
    }

    fn require_decoded_bytes(&self, bytes: usize) -> TelemetryResult<()> {
        if bytes > self.decoded_remaining {
            return Err(corrupt("field extends beyond the decoded extent"));
        }
        Ok(())
    }

    fn read_exact(&mut self, bytes: &mut [u8]) -> TelemetryResult<()> {
        self.require_decoded_bytes(bytes.len())?;
        self.decoder
            .read_exact(bytes)
            .map_err(|error| stream_error("decode zstd stream", error))?;
        self.decoded_remaining -= bytes.len();
        Ok(())
    }
}

fn corrupt(reason: &str) -> TelemetryError {
    TelemetryError::CorruptTier(format!("ingest query-index {reason}"))
}

fn stream_error(operation: &str, error: io::Error) -> TelemetryError {
    error
        .get_ref()
        .and_then(|source| source.downcast_ref::<TelemetryError>())
        .cloned()
        .unwrap_or_else(|| corrupt(&format!("{operation}: {error}")))
}
