//! Restore negotiated pages using the storage reader and its bounded index
//! parser. Only lanes changed by column encoding need to be compressed again.

use std::time::Instant;

use bytes::Bytes;

use super::*;
use crate::ingest_pack::{FrameWork, IndexedIngestFrame};

fn invalid() -> TelemetryError {
    TelemetryError::InvalidBlockEncoding("invalid native log page")
}

fn typed_lane(data: &[u8]) -> TelemetryResult<(usize, &[u8], usize)> {
    let mut at = STRUCTURAL_BLOCK_MAGIC.len();
    read_usize(data, &mut at)?;
    for _ in 0..6 {
        read_section(data, &mut at)?;
    }
    let start = at;
    let lane = read_section(data, &mut at)?;
    Ok((start, lane, at))
}

/// Raw typed bytes and the full size the page builder would restore. Read
/// the existing lane header before paying for a trial compression.
#[cfg(feature = "eden-logger")]
pub(crate) fn typed_expansion(data: &[u8]) -> TelemetryResult<(usize, usize)> {
    let (start, lane, end) = typed_lane(data)?;
    let raw = typed_bytes(lane)?;
    let expanded = (data.len() - (end - start))
        .checked_add(pack::expanded_section_bytes(raw))
        .ok_or_else(invalid)?;
    Ok((raw, expanded))
}

fn typed_bytes(lane: &[u8]) -> TelemetryResult<usize> {
    if lane.is_empty() {
        return Ok(0);
    }
    let (word, bytes) = lane.split_first_chunk::<4>().ok_or_else(invalid)?;
    let word = u32::from_le_bytes(*word);
    let len = (word & !RAW_TYPED) as usize;
    if len > MAX_TYPED_METADATA_BYTES {
        return Err(invalid());
    }
    if word & RAW_TYPED != 0 {
        if len != bytes.len() {
            return Err(invalid());
        }
    } else if zstd::zstd_safe::get_frame_content_size(bytes)
        .ok()
        .flatten()
        != Some(len as u64)
    {
        return Err(invalid());
    }
    Ok(len)
}

/// Index output has a separate, prepaid allocation limit in the receiver's
/// shared inbound window. Both parser passes check the same worker deadline.
struct TransferWork {
    expires: Instant,
    remaining: usize,
}

impl FrameWork for TransferWork {
    type Refusal = TelemetryError;

    fn check(&mut self) -> TelemetryResult<()> {
        if Instant::now() >= self.expires {
            return Err(invalid());
        }
        Ok(())
    }

    fn pay(&mut self, bytes: usize, _: usize, _: usize) -> TelemetryResult<()> {
        self.remaining = self.remaining.checked_sub(bytes).ok_or_else(invalid)?;
        Ok(())
    }

    #[cfg(unix)]
    fn original_expiry(&self) -> Instant {
        self.expires
    }
}

pub(crate) struct TransferPage {
    pub(crate) rows: u32,
    pub(crate) expanded: usize,
    pub(crate) index_bytes: usize,
    pub(crate) typed_bytes: usize,
    pub(crate) index_budget: usize,
    pub(crate) templates: Option<Arc<pack::Templates>>,
    pub(crate) deadline: Instant,
}

/// Returns the canonical STLG input to the WAL compressor. The embedded index
/// is always the final section, including inside an SLP3 page.
pub(crate) fn restore_native_page(
    mut data: Vec<u8>,
    page: TransferPage,
) -> TelemetryResult<Vec<u8>> {
    let start = data
        .len()
        .checked_sub(page.index_bytes)
        .ok_or_else(invalid)?;
    let input = Bytes::copy_from_slice(&data[start..]);
    let limits = EmbeddedIndexDecodeLimits {
        max_input_bytes: page.index_bytes,
        max_records: page.rows as usize,
        max_dictionary_entries: page.index_budget,
        max_terms: page.index_bytes,
        max_fields: page.index_bytes,
        max_locator_ids: page.index_budget,
        max_runs: page.index_bytes,
        max_output_bytes: page.index_budget,
        max_allocation_slots: page.index_budget,
        max_work_bytes: page.index_budget.saturating_mul(128),
    };
    let mut decoder = bounded_index::EmbeddedIndexState::new(input, page.rows, limits);
    let mut work = TransferWork {
        expires: page.deadline,
        remaining: page.index_budget + page.index_bytes,
    };
    decoder.run(&mut work, 0).map_err(|_| invalid())?;
    let index = decoder.into_index().ok_or_else(invalid)?;
    let packed = page.templates.is_some();
    if let Some(templates) = page.templates {
        templates.validate_frame(page.expanded, page.rows, None)?;
        let frame = IndexedIngestFrame {
            frame_id: 0,
            cohort: crate::CompressionCohortId::new(0),
            structural_bytes: page.expanded,
            min_timestamp_unix_nanos: 0,
            max_timestamp_unix_nanos: 0,
            compressed: Bytes::new(),
            templates: Some(templates),
            index: Arc::new(index),
        };
        pack::restore(&frame, &mut data)?;
    }
    let (rows, index) = structural_sections(&data)?;
    let (start, lane, end) = typed_lane(&data)?;
    if rows != page.rows as usize
        || data.len() != page.expanded
        || index.len() != page.index_bytes
        || typed_bytes(lane)? != page.typed_bytes
    {
        return Err(invalid());
    }
    if let Some((word, raw)) = lane.split_first_chunk::<4>() {
        // Packed read buffers mark MessagePack with RAW_TYPED. The ordinary
        // WAL (including bounded recovery) always stores a compressed lane.
        if (u32::from_le_bytes(*word) & RAW_TYPED != 0) != packed {
            return Err(invalid());
        }
        if packed {
            let compressed = compress_typed_metadata(raw)?;
            let mut canonical =
                Vec::with_capacity(start + compressed.len() + 10 + data.len() - end);
            canonical.extend_from_slice(&data[..start]);
            append_bytes(&mut canonical, &compressed)?;
            canonical.extend_from_slice(&data[end..]);
            return Ok(canonical);
        }
    }
    Ok(data)
}
