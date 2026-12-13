//! Combine only complete, adjacent single-cohort appends at publication.
//! The WAL, pending owner state and checkpoint remain untouched until commit.

use super::*;
use crate::ingest_pack::{IndexedIngestFrame, decompress_scan_frame};
use crate::{DecodedStructuralRecord, NativeQueryWorkLimits, encode_indexed_structural_records};

// Keep regrouping work and selective reads small even on a large host.
const MAX_ROWS: usize = 256;
const MAX_INPUT_BYTES: usize = 64 * 1024;

#[derive(Default)]
pub(super) struct Groups {
    decoded: Vec<DecodedStructuralRecord>,
    structural: Vec<u8>,
    passthrough: usize,
}

impl Groups {
    /// The stripe owns one scratch area for the duration of a publication.
    /// An incompatible or unprofitable run keeps its original encoded frames.
    pub(super) fn next(
        &mut self,
        appends: &[IndexedFrameAppend],
        query: NativeQueryWorkLimits,
        scratch: usize,
    ) -> TelemetryResult<Option<(usize, IndexedFrameAppend)>> {
        if self.passthrough > 0 {
            self.passthrough -= 1;
            return Ok(None);
        }
        let first = &appends[0];
        let [head] = first.frames.as_slice() else {
            return Ok(None);
        };
        let mut expected = first.first_offset.get();
        let mut count = 0;
        let mut rows = 0;
        let mut payload = 0;
        let mut structural = 0;
        let mut remaining = scratch;
        for append in appends {
            let [frame] = append.frames.as_slice() else {
                break;
            };
            let n = frame.record_count as usize;
            if frame.cohort != head.cohort
                || append.tenant != first.tenant
                || append.first_offset.get() != expected
                || append.next_checkpoint.is_none()
                || frame.record_count != append.record_count
                || n > MAX_ROWS
                    .min(query.max_decoded_records)
                    .min(query.max_winner_records)
                    - rows
                || frame.structural_bytes > MAX_INPUT_BYTES - structural
            {
                break;
            }
            // Include both structural buffers, the expanded records and
            // encoder scratch before decompressing anything. Typed metadata
            // has a separate inner length checked just before decoding.
            let charge = (frame.structural_bytes + 1024)
                .saturating_mul(n)
                .saturating_mul(4);
            if charge > remaining {
                break;
            }
            remaining -= charge;
            structural += frame.structural_bytes;
            payload += frame.compressed.len();
            count += 1;
            rows += n;
            let Some(next) = append.last_offset.get().checked_add(1) else {
                break;
            };
            expected = next;
        }
        if count < 2 {
            return Ok(None);
        }
        self.decoded.clear();
        self.decoded
            .try_reserve_exact(rows)
            .map_err(|_| TelemetryError::RecordTooLarge)?;
        let mut used = 0;
        for append in &appends[..count] {
            let frame = &append.frames[0];
            decompress_scan_frame(frame, &mut self.structural)?;
            let mut input = query;
            input.max_decoded_sidecar_bytes = frame.structural_bytes + 1024;
            if crate::structural::validate_structural_query_work_limits(&self.structural, input)
                .is_err()
            {
                break;
            }
            let batch = crate::decode_structural_block(&self.structural)?;
            if batch.len() != frame.record_count as usize
                || batch
                    .iter()
                    .enumerate()
                    .any(|(i, row)| row.offset.get() != i as u64)
            {
                break;
            }
            let Some(reference) = self.decoded.first().or_else(|| batch.first()) else {
                break;
            };
            if !batch.iter().all(|row| same_schema(reference, row)) {
                break;
            }
            let start = self.decoded.len() as u64;
            self.decoded.extend(batch.into_iter().map(|mut row| {
                row.offset = LogicalOffset::new(start + row.offset.get());
                row
            }));
            used += 1;
        }
        if used < 2 {
            return Ok(None);
        }
        let selected = &appends[..used];
        if used < count {
            payload = selected.iter().map(|a| a.frames[0].compressed.len()).sum();
        }
        // Never re-encode every suffix of a run that did not save space.
        self.passthrough = used - 1;
        let indexed = encode_indexed_structural_records(&self.decoded)?;
        if indexed.structural.len() > structural
            || indexed.embedded_index_bytes > query.max_control_object_bytes
            || crate::structural::validate_structural_query_work_limits(&indexed.structural, query)
                .is_err()
        {
            return Ok(None);
        }
        let compressed = crate::ingest_pack::compress_structural(&indexed.structural)?;
        if compressed.len() >= payload || compressed.len() > query.max_encoded_block_bytes {
            return Ok(None);
        }
        let last = &selected[used - 1];
        let record_count = self.decoded.len() as u32;
        let frame = IndexedIngestFrame {
            frame_id: last.frames[0].frame_id,
            cohort: head.cohort,
            record_count,
            structural_bytes: indexed.structural.len(),
            min_timestamp_unix_nanos: self
                .decoded
                .iter()
                .map(|r| r.timestamp_unix_nanos)
                .min()
                .expect("nonempty run"),
            max_timestamp_unix_nanos: self
                .decoded
                .iter()
                .map(|r| r.timestamp_unix_nanos)
                .max()
                .expect("nonempty run"),
            compressed: compressed.into(),
            index: Arc::new(indexed.index),
        };
        self.passthrough = 0;
        Ok(Some((
            used,
            IndexedFrameAppend {
                tenant: Arc::clone(&first.tenant),
                first_offset: first.first_offset,
                last_offset: last.last_offset,
                record_count,
                frames: vec![frame],
                next_checkpoint: last.next_checkpoint,
            },
        )))
    }
}

fn same_schema(a: &DecodedStructuralRecord, b: &DecodedStructuralRecord) -> bool {
    let shape = |v: &Option<crate::TelemetryValue>| v.as_ref().map(std::mem::discriminant);
    a.scope == b.scope
        && a.resource == b.resource
        && shape(&a.body) == shape(&b.body)
        && a.fields.len() == b.fields.len()
        && a.fields
            .iter()
            .zip(b.fields.iter())
            .all(|(x, y)| x.key == y.key)
        && a.attributes.len() == b.attributes.len()
        && a.attributes.iter().zip(b.attributes.iter()).all(|(x, y)| {
            x.key == y.key && x.key_strindex == y.key_strindex && shape(&x.value) == shape(&y.value)
        })
}
