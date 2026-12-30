//! Combine complete adjacent appends at publication, keeping one frame per cohort.
//! The WAL, pending owner state and checkpoint remain untouched until commit.

use super::*;
use crate::ingest_pack::{IndexedIngestFrame, decompress_scan_frame};
use crate::{DecodedStructuralRecord, NativeQueryWorkLimits, encode_indexed_structural_records};

#[cfg(test)]
mod tests;

// Keep regrouping work and selective reads small even on a large host.
const MAX_ROWS: usize = 256;
const MAX_INPUT_BYTES: usize = 64 * 1024;

#[derive(Default)]
pub(super) struct Groups {
    decoded: Vec<DecodedStructuralRecord>,
    pub(super) structural: Vec<u8>,
    passthrough: usize,
    // Memory batches get a single selection boundary after encoding. They have
    // no WAL checkpoints to preserve between contiguous submissions.
    memory: bool,
}

impl Groups {
    pub(super) fn new(memory: bool) -> Self {
        Self {
            memory,
            ..Self::default()
        }
    }

    /// The caller has paid for the structural buffers and decoded rows.
    /// Reserve field tables before decoding and token/layout vectors before
    /// parsing the expanded messages again. A rejected plan is optional.
    fn decode_for_group(
        &mut self,
        frame: &IndexedIngestFrame,
        mut input: NativeQueryWorkLimits,
        remaining: &mut usize,
    ) -> TelemetryResult<bool> {
        decompress_scan_frame(frame, &mut self.structural)?;
        input.max_decoded_sidecar_bytes = input
            .max_decoded_sidecar_bytes
            .min(frame.structural_bytes + 1024);
        let Ok(tables) = crate::structural::regroup_table_bytes(&self.structural, input) else {
            return Ok(false);
        };
        let Some(mut left) =
            remaining.checked_sub(tables.saturating_add(frame.index.cache_bytes()))
        else {
            return Ok(false);
        };
        let start = self.decoded.len();
        crate::structural::decode_structural_block_into(&self.structural, &mut self.decoded)?;
        for row in &self.decoded[start..] {
            // Allow one term per two bytes, including ranges, postings,
            // layout grouping and spare capacity while growing the vectors.
            let Some(rest) = left.checked_sub(row.message.len().div_ceil(2).saturating_mul(256))
            else {
                self.decoded.truncate(start);
                return Ok(false);
            };
            left = rest;
        }
        *remaining = left;
        Ok(true)
    }

    /// The stripe owns one scratch area for the duration of a publication.
    /// An incompatible or unprofitable run keeps its original encoded frames.
    pub(super) fn next(
        &mut self,
        appends: &[IndexedFrameAppend],
        query: NativeQueryWorkLimits,
        scratch: usize,
        combine_cohorts: bool,
    ) -> TelemetryResult<Option<(usize, IndexedFrameAppend)>> {
        if self.passthrough > 0 {
            self.passthrough -= 1;
            return Ok(None);
        }
        let first = &appends[0];
        // A logger may submit just one event per call. If the very next
        // call switches service, use the same complete-window planner as
        // a submission that already contains several cohorts.
        let compatible_head = match first.frames.as_slice() {
            [head]
                if appends.get(1).is_none_or(
                    |next| matches!(next.frames.as_slice(), [frame] if frame.cohort == head.cohort),
                ) =>
            {
                Some(head)
            }
            _ => None,
        };
        let Some(head) = compatible_head else {
            return if combine_cohorts {
                self.mixed(appends, query, scratch)
            } else {
                Ok(None)
            };
        };
        let mut expected = first.first_offset.get();
        let mut count = 0;
        let mut rows = 0;
        let mut structural = 0;
        let mut remaining = scratch;
        for append in appends {
            let [frame] = append.frames.as_slice() else {
                break;
            };
            let n = frame.record_count() as usize;
            if n == 0
                || frame.cohort != head.cohort
                || append.tenant != first.tenant
                || append.first_offset.get() != expected
                || (!self.memory && append.next_checkpoint.is_none())
                || frame.record_count() != append.record_count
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
        let mut payload = 0;
        let mut selected_bytes = 0;
        for append in &appends[..count] {
            let frame = &append.frames[0];
            let start = self.decoded.len();
            if !self.decode_for_group(frame, query, &mut remaining)? {
                break;
            }
            let batch = &self.decoded[start..];
            if batch.len() != frame.record_count() as usize
                || !batch.iter().enumerate().all(|(i, row)| {
                    row.offset.get() == i as u64 && same_schema(&self.decoded[0], row)
                })
            {
                self.decoded.truncate(start);
                break;
            }
            for (i, row) in self.decoded[start..].iter_mut().enumerate() {
                row.offset = LogicalOffset::new((start + i) as u64);
            }
            payload += frame.compressed.len();
            selected_bytes += frame.structural_bytes;
            used += 1;
        }
        if used < 2 {
            return Ok(None);
        }
        // Never re-encode every suffix of a run that did not save space.
        self.passthrough = used - 1;
        let last = &appends[used - 1];
        let record_count = self.decoded.len() as u32;
        let Some(frame) = self.rebuild(&last.frames[0], selected_bytes, query)? else {
            return Ok(None);
        };
        if frame.compressed.len() >= payload {
            return Ok(None);
        }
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
    fn rebuild(
        &mut self,
        last: &IndexedIngestFrame,
        selected_bytes: usize,
        query: NativeQueryWorkLimits,
    ) -> TelemetryResult<Option<IndexedIngestFrame>> {
        let indexed = encode_indexed_structural_records(&self.decoded)?;
        if indexed.structural.len() > selected_bytes
            || indexed.embedded_index_bytes > query.max_control_object_bytes
            || crate::structural::validate_structural_query_work_limits(&indexed.structural, query)
                .is_err()
        {
            return Ok(None);
        }
        let compressed = crate::ingest_pack::compress_structural(&indexed.structural)?;
        if compressed.len() > query.max_encoded_block_bytes {
            return Ok(None);
        }
        let frame = IndexedIngestFrame {
            frame_id: last.frame_id,
            cohort: last.cohort,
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
            templates: None,
            index: Arc::new(indexed.index),
        };
        self.structural = indexed.structural;
        Ok(Some(frame))
    }

    /// A submission can contain many small, interleaved service cohorts.
    /// Join adjacent submissions only if the *entire* reorder window fits
    /// this reader. Preserve every original cohort and absolute position.
    fn mixed(
        &mut self,
        appends: &[IndexedFrameAppend],
        query: NativeQueryWorkLimits,
        scratch: usize,
    ) -> TelemetryResult<Option<(usize, IndexedFrameAppend)>> {
        const MAX_MIXED_ROWS: usize = 1024;
        let first = &appends[0];
        let mut remaining = scratch;
        let mut count = 0;
        let mut rows = 0;
        let mut source = 0;
        let mut payload = 0;
        let mut frame_count = 0;
        'window: for append in appends {
            let n = append.record_count as usize;
            if n == 0
                || append.tenant != first.tenant
                || append
                    .first_offset
                    .get()
                    .checked_sub(first.first_offset.get())
                    != Some(rows as u64)
                || append
                    .last_offset
                    .get()
                    .checked_sub(append.first_offset.get())
                    != Some(n as u64 - 1)
                || (!self.memory && append.next_checkpoint.is_none())
                || n > MAX_MIXED_ROWS
                    .min(query.max_decoded_records)
                    .min(query.max_winner_records)
                    - rows
            {
                break;
            }
            let mut charge = 0usize;
            let mut bytes = 0usize;
            let mut records = 0usize;
            for frame in &append.frames {
                let length = frame.structural_bytes;
                let cells = frame.record_count() as usize;
                if cells == 0 || length > MAX_INPUT_BYTES {
                    break 'window;
                }
                charge =
                    charge.saturating_add((length + 1024).saturating_mul(cells).saturating_mul(4));
                records += cells;
                bytes += length;
            }
            if records != n || charge > remaining || bytes > 4 * MAX_INPUT_BYTES - source {
                break;
            }
            remaining -= charge;
            source += bytes;
            rows += n;
            payload += append
                .frames
                .iter()
                .map(|f| f.compressed.len())
                .sum::<usize>();
            frame_count += append.frames.len();
            count += 1;
        }
        if count < 2 {
            return Ok(None);
        }
        self.passthrough = count - 1;
        let mut inputs = Vec::new();
        inputs
            .try_reserve_exact(frame_count)
            .map_err(|_| TelemetryError::RecordTooLarge)?;
        for append in &appends[..count] {
            let base = append.first_offset.get() - first.first_offset.get();
            inputs.extend(append.frames.iter().map(|f| (f, base, append.record_count)));
        }
        inputs.sort_unstable_by_key(|(f, _, _)| (f.cohort, f.frame_id));
        if !inputs
            .windows(2)
            .any(|pair| pair[0].0.cohort == pair[1].0.cohort)
        {
            return Ok(None);
        }
        let mut covered = [false; MAX_MIXED_ROWS];
        let mut reorder = crate::query_work::LogQueryWorkBudget::new(Some(query));
        let mut frames = Vec::new();
        frames
            .try_reserve_exact(inputs.len())
            .map_err(|_| TelemetryError::RecordTooLarge)?;
        for cohort in inputs.chunk_by(|a, b| a.0.cohort == b.0.cohort) {
            self.decoded.clear();
            let mut selected = 0;
            for &(frame, base, records) in cohort {
                let start = self.decoded.len();
                if !self.decode_for_group(frame, query, &mut remaining)? {
                    return Ok(None);
                }
                if self.decoded.len() - start != frame.record_count() as usize {
                    return Ok(None);
                }
                for row in &mut self.decoded[start..] {
                    if row.offset.get() >= u64::from(records)
                        || reorder.reserve_reordered(row).is_err()
                    {
                        return Ok(None);
                    }
                    let offset = base + row.offset.get();
                    if std::mem::replace(&mut covered[offset as usize], true) {
                        return Ok(None);
                    }
                    row.offset = LogicalOffset::new(offset);
                }
                selected += frame.structural_bytes;
            }
            let last = cohort[cohort.len() - 1].0;
            let Some(frame) = self.rebuild(last, selected, query)? else {
                return Ok(None);
            };
            frames.push(frame);
        }
        if frames.iter().map(|f| f.compressed.len()).sum::<usize>() >= payload {
            return Ok(None);
        }
        frames.sort_unstable_by_key(|frame| frame.frame_id);
        self.passthrough = 0;
        Ok(Some((
            count,
            IndexedFrameAppend {
                tenant: Arc::clone(&first.tenant),
                first_offset: first.first_offset,
                last_offset: appends[count - 1].last_offset,
                record_count: rows as u32,
                frames,
                next_checkpoint: appends[count - 1].next_checkpoint,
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
