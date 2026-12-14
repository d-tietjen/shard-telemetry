//! Compare the proposed payload, compressed index and variable manifest
//! descriptors before syncing the private spool. The common catalog entries,
//! artifact names and checksums do not depend on the page representation.

use super::*;
use crate::ingest_pack::IndexedIngestFrame;
use crate::structural::varint_length;

#[derive(Default)]
pub(super) struct Cost {
    bytes: u64,
    previous_id: u64,
    previous_first: u64,
}

impl Cost {
    pub(super) fn add(
        &mut self,
        append: &IndexedFrameAppend,
        frame: &IndexedIngestFrame,
        structural_bytes: usize,
        payload_bytes: u64,
    ) {
        let first = append.first_offset.get();
        // These are the varying compact-manifest fields. Source and
        // structural lengths coincide and adjacent ranges have no gap.
        let lengths = [
            frame.frame_id.saturating_sub(self.previous_id),
            first ^ self.previous_first,
            append.last_offset.get().saturating_sub(first),
            u64::from(frame.record_count()),
            structural_bytes as u64,
            0,
            payload_bytes,
            0,
            frame
                .max_timestamp_unix_nanos
                .saturating_sub(frame.min_timestamp_unix_nanos),
        ];
        self.bytes += payload_bytes
            + 1
            + 8
            + 32
            + lengths.into_iter().map(varint_length).sum::<usize>() as u64;
        self.previous_id = frame.frame_id;
        self.previous_first = first;
    }

    pub(super) fn smaller_than_input(
        &self,
        appends: &[IndexedFrameAppend],
        index_bytes: usize,
        raw: &mut Vec<u8>,
        scratch: usize,
    ) -> TelemetryResult<bool> {
        let mut original = Cost::default();
        for append in appends {
            for frame in &append.frames {
                original.add(
                    append,
                    frame,
                    frame.structural_bytes,
                    frame.compressed.len() as u64,
                );
            }
        }
        let proposed = self.bytes + index_bytes as u64;
        // A clear saving needs no second index pass. Leave room for the
        // artifact-length varints even if the compressed index got larger.
        if proposed + 16 < original.bytes {
            return Ok(true);
        }
        // Reuse the index and the released encoder allowance. A close call
        // that cannot be measured within the reservation keeps the old pack.
        raw.clear();
        append_u32(
            raw,
            u32::try_from(appends.len()).map_err(|_| TelemetryError::RecordTooLarge)?,
        );
        let mut offset = 0;
        for append in appends {
            append_header(raw, append)?;
            for frame in &append.frames {
                let bytes = frame.compressed.len() as u64;
                frame_header(raw, frame, frame.structural_bytes, offset, bytes, false)?;
                offset += bytes;
            }
        }
        if zstd::zstd_safe::compress_bound(raw.len()) > scratch {
            return Ok(false);
        }
        let prior = zstd::bulk::compress(raw, QUERY_INDEX_LEVEL)
            .map_err(|error| TelemetryError::CompressionFailed(error.to_string()))?;
        Ok(proposed + 16 < original.bytes + prior.len() as u64)
    }
}
