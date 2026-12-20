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

enum Source<R: BufRead> {
    Stream(zstd::stream::read::Decoder<'static, ZstdInput<R>>),
    Decoded(Cursor<Vec<u8>>),
}

/// A reusable pull reader driven by the manifest's ordered block stream.
///
/// The input reader owns its range buffer and object verification. The codec
/// only reads the declared encoded extent and retains one append header and
/// one decoded index at a time. Discard the reader after the first error.
pub(crate) struct TierIngestIndexReader<R: BufRead> {
    decoder: Source<R>,
    dictionary: Option<Arc<Templates>>,
    layout: Layout,
    streamed_field: Vec<u8>,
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
    pub(crate) summary: Option<summary::Summary<'a>>,
    /// True exactly once after all of the append's declared rows were checked.
    pub(crate) last_in_append: bool,
}

impl<R: BufRead> TierIngestIndexReader<R> {
    pub(crate) fn open(
        input: R,
        encoded_bytes: u64,
        work: NativeQueryWorkLimits,
    ) -> TelemetryResult<Self> {
        #[cfg(feature = "s3-read-observations")]
        let _cpu = crate::read_profile::Stage::Index.start();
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
        let layout = Layout::read(&magic)?;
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
        Self::start(
            Source::Stream(decoder),
            decoder_bytes,
            decoded_bytes,
            layout,
            work,
        )
    }

    fn start(
        decoder: Source<R>,
        decoder_bytes: usize,
        decoded_bytes: usize,
        layout: Layout,
        work: NativeQueryWorkLimits,
    ) -> TelemetryResult<Self> {
        let mut reader = Self {
            decoder,
            decoder_bytes,
            dictionary: None,
            layout,
            streamed_field: Vec::new(),
            work,
            decoded_remaining: decoded_bytes,
            appends_remaining: 0,
            append: None,
            previous_block_id: None,
            next_payload_offset: 0,
            failed: false,
        };
        let layout = if layout.has_summaries() {
            let mut tag = [0];
            reader.read_exact(&mut tag)?;
            layout.embedded(tag[0])?
        } else {
            layout
        };
        if layout != Layout::Plain {
            let length = reader.read_u32()? as usize;
            reader.decoder_bytes += Templates::dictionary_charge(length, layout == Layout::Pages)?;
            work.control(reader.decoder_bytes as u64)?;
            let raw = reader.read_field(length)?;
            reader.dictionary = Some(if reader.layout == Layout::Declared {
                Templates::declared_dictionary(&raw)?
            } else {
                Templates::read_dictionary(raw, layout == Layout::Pages)?
            });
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
        #[cfg(feature = "s3-read-observations")]
        let _cpu = crate::read_profile::Stage::Index.start();
        self.read_inner(block, false)
    }

    /// Maintenance retains multiple decoded indexes. Admit the transient
    /// expansion of each one before allocating it, even for a cached input.
    pub(crate) fn read_repack_frame(
        &mut self,
        block: &TierBlockEntry,
    ) -> TelemetryResult<LegacyTierIngestFrame<'_>> {
        self.read_inner(block, true)
    }

    fn read_inner(
        &mut self,
        block: &TierBlockEntry,
        repacking: bool,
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
        let (index_bytes, tagged) = index_length(length, self.layout.has_summaries());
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
        if repacking || matches!(self.decoder, Source::Stream(_)) {
            self.check_frame_bytes(append.tenant.len(), index_bytes, rows)?;
        }
        if matches!(self.decoder, Source::Stream(_)) {
            // A summary borrows the index field only until the next pull.
            // Keep that allocation when the entire capacity still fits.
            let capacity = self.streamed_field.capacity();
            if capacity < index_bytes
                || (capacity > index_bytes
                    && self
                        .check_frame_bytes(append.tenant.len(), capacity, rows)
                        .is_err())
            {
                self.streamed_field = Vec::new();
                self.streamed_field = self.read_field(index_bytes)?;
            } else {
                let mut bytes = std::mem::take(&mut self.streamed_field);
                bytes.resize(index_bytes, 0);
                self.read_exact(&mut bytes)?;
                self.streamed_field = bytes;
            }
        }
        let field = if let Source::Decoded(cursor) = &mut self.decoder {
            // Reuse the already admitted image. No window or second field copy
            // is required to decode the embedded index from a borrowed slice.
            let at = cursor.position() as usize;
            let end = at
                .checked_add(index_bytes)
                .ok_or_else(|| corrupt("index length overflows"))?;
            cursor.set_position(end as u64);
            self.decoded_remaining = self
                .decoded_remaining
                .checked_sub(index_bytes)
                .ok_or_else(|| corrupt("index extends beyond decoded extent"))?;
            cursor
                .get_ref()
                .get(at..end)
                .ok_or_else(|| corrupt("index extends beyond decoded extent"))?
        } else {
            &self.streamed_field[..]
        };
        let (bytes, summary) = split_field(field, tagged, self.layout)?;
        let index = decode_embedded_frame_index_section(bytes, rows)?;
        let summary = summary.map(|raw| summary::Summary::new(raw, self.dictionary.as_deref()));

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
            summary,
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
    pub(crate) fn finish(self) -> TelemetryResult<()> {
        #[cfg(feature = "s3-read-observations")]
        let _cpu = crate::read_profile::Stage::Index.start();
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
        let Source::Stream(mut decoder) = self.decoder else {
            return Ok(());
        };
        let mut extra = [0; 1];
        if decoder
            .read(&mut extra)
            .map_err(|error| stream_error("finish zstd stream", error))?
            != 0
            || decoder.into_inner().into_inner().1.limit() != 0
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
        if matches!(self.decoder, Source::Stream(_)) {
            let control = self.decoder_bytes.saturating_add(tenant_bytes);
            self.work.control(control as u64)?;
            if control.saturating_add(self.streamed_field.capacity())
                > self.work.max_control_object_bytes
            {
                self.streamed_field = Vec::new();
            }
        }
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
        match &mut self.decoder {
            Source::Stream(stream) => stream.read_exact(bytes),
            Source::Decoded(cursor) => cursor.read_exact(bytes),
        }
        .map_err(|error| stream_error("decode query index", error))?;
        self.decoded_remaining -= bytes.len();
        Ok(())
    }
}

impl<'a> TierIngestIndexReader<&'a [u8]> {
    /// Keep the original admission contract for an index that fits in memory.
    /// Large histories may opt into the window-bounded streaming path while
    /// reusing the same verified bytes, without a second object-store request.
    pub(crate) fn cached(
        encoded: &'a [u8],
        work: NativeQueryWorkLimits,
        allow_stream: bool,
    ) -> TelemetryResult<Self> {
        let open = || {
            #[cfg(feature = "s3-read-observations")]
            let _cpu = crate::read_profile::Stage::Index.start();
            let (raw, packed) = decode_index_bytes(encoded, Some(work))?;
            let len = raw.len();
            TierIngestIndexReader::start(Source::Decoded(Cursor::new(raw)), len, len, packed, work)
        };
        match open() {
            Err(TelemetryError::InvalidQuery(_)) if allow_stream => {
                TierIngestIndexReader::open(encoded, encoded.len() as u64, work)
            }
            result => result,
        }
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
