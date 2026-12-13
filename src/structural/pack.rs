//! Immutable pack dictionary and lossless transposition of the message slots.
//! The WAL keeps its self-contained STLG representation. No object outside
//! the selected pack is needed to interpret an SLP2 payload.

use super::*;
use crate::ingest_pack::IndexedIngestFrame;

mod slots;
use slots::Plan;
#[cfg(test)]
mod tests;

const MAGIC: &[u8; 4] = b"SLP2";
const MAX_BYTES: usize = 32 * 1024;
const MAX_DEFINITIONS: usize = 256;
const MAX_LOCAL: usize = 64;
const MAX_SLOTS: usize = 64;
const MAX_ROWS: usize = 8192;
const MAX_FRAME: usize = 512 * 1024;

pub(crate) const FIXED_BYTES: usize = size_of::<Plan>() + 1024;

pub(crate) fn validate_expansion(
    bytes: usize,
    rows: u32,
    work: Option<crate::NativeQueryWorkLimits>,
) -> TelemetryResult<()> {
    if bytes == 0 || bytes > MAX_FRAME || rows == 0 || rows as usize > MAX_ROWS {
        return Err(invalid());
    }
    if work.is_some_and(|w| 2 * bytes + FIXED_BYTES > w.max_decoded_sidecar_bytes) {
        return Err(TelemetryError::InvalidQuery(
            "packed log expansion exceeds the decoded sidecar allowance".into(),
        ));
    }
    Ok(())
}

fn invalid() -> TelemetryError {
    TelemetryError::InvalidBlockEncoding("invalid pack template or slot column")
}

#[derive(Debug)]
struct Entry {
    tag: u32,
    start: u16,
    end: u16,
    slots: u8,
}

/// Only encoded literal fragments are interned. The tag avoids byte comparisons
/// on misses. A matching tag is never authoritative, even in the same pack.
#[derive(Debug, Default)]
pub(crate) struct Templates {
    bytes: Vec<u8>,
    entries: Vec<Entry>,
}

fn definition<'a>(bytes: &'a [u8], at: &mut usize) -> TelemetryResult<(&'a [u8], usize)> {
    let start = *at;
    let count = read_usize(bytes, at)?;
    if !(1..=MAX_SLOTS + 1).contains(&count) {
        return Err(invalid());
    }
    for _ in 0..count {
        std::str::from_utf8(read_bytes(bytes, at)?).map_err(|_| invalid())?;
    }
    Ok((&bytes[start..*at], count - 1))
}

// Most groups contain very few shapes. Grow within the admitted maximum
// instead of allocating the full 32 KiB table for one literal.
fn reserve_table<T>(table: &mut Vec<T>, needed: usize, bound: usize) -> TelemetryResult<()> {
    if needed > bound {
        return Err(invalid());
    }
    if table.capacity() < needed {
        let target = needed.next_power_of_two().max(4).min(bound);
        table
            .try_reserve_exact(target - table.len())
            .map_err(|_| TelemetryError::RecordTooLarge)?;
    }
    Ok(())
}

impl Templates {
    // Bound both the byte extent and its entry directory before any growth.
    pub(crate) fn charge(length: usize) -> TelemetryResult<usize> {
        if !(1..=MAX_BYTES).contains(&length) {
            return Err(invalid());
        }
        Ok(length
            + MAX_DEFINITIONS * size_of::<Entry>()
            + size_of::<Self>()
            + 2 * size_of::<usize>())
    }

    pub(crate) fn retained_bytes(&self) -> usize {
        self.bytes.capacity()
            + self.entries.capacity() * size_of::<Entry>()
            + size_of::<Self>()
            + 2 * size_of::<usize>()
    }

    pub(crate) fn parse(bytes: Vec<u8>) -> TelemetryResult<Arc<Self>> {
        Self::charge(bytes.len())?;
        let mut entries = Vec::new();
        let mut at = 0;
        while at < bytes.len() {
            let next = entries.len() + 1;
            reserve_table(&mut entries, next, MAX_DEFINITIONS)?;
            let start = at;
            let (raw, slots) = definition(&bytes, &mut at)?;
            entries.push(Entry {
                tag: membership_hash(raw) as u32,
                start: start as u16,
                end: at as u16,
                slots: slots as u8,
            });
        }
        Ok(Arc::new(Self { bytes, entries }))
    }

    fn intern(
        &mut self,
        raw: &[u8],
        slots: usize,
        tag: u32,
        limit: usize,
    ) -> TelemetryResult<Option<u8>> {
        let limit = limit.min(MAX_BYTES);
        if let Some(id) = self.entries.iter().position(|entry| {
            entry.tag == tag && &self.bytes[entry.start as usize..entry.end as usize] == raw
        }) {
            return Ok(Some(id as u8));
        }
        let id = self.entries.len();
        let start = self.bytes.len();
        if id >= MAX_DEFINITIONS || raw.len() > limit.saturating_sub(start) {
            return Ok(None);
        }
        reserve_table(&mut self.bytes, start + raw.len(), limit)?;
        reserve_table(&mut self.entries, id + 1, MAX_DEFINITIONS)?;
        self.bytes.extend_from_slice(raw);
        self.entries.push(Entry {
            tag,
            start: start as u16,
            end: self.bytes.len() as u16,
            slots: slots as u8,
        });
        Ok(Some(id as u8))
    }
}

#[derive(Default)]
pub(crate) struct Packer {
    templates: Templates,
    encoded: Vec<u8>,
    compressed: Vec<u8>,
    limit: usize,
    scratch: usize,
    saved: usize,
}

impl Packer {
    pub(crate) fn new(scratch: usize, work: crate::NativeQueryWorkLimits) -> Self {
        let control = work.max_control_object_bytes / 16;
        let limit = MAX_BYTES.min(control).min(scratch / 8);
        let table = Templates::charge(limit).unwrap_or(usize::MAX);
        // Account for the original, transposed and compressed buffers, the
        // catalog prefix copy, fixed column plans and seek checkpoints.
        let available = scratch
            .saturating_sub(table.saturating_mul(2))
            .saturating_sub(FIXED_BYTES);
        Self {
            limit,
            scratch: (available / 4)
                .min(work.max_decoded_sidecar_bytes.saturating_sub(FIXED_BYTES) / 2)
                .min(MAX_FRAME),
            ..Self::default()
        }
    }

    pub(crate) fn dictionary(&self) -> &[u8] {
        &self.templates.bytes
    }

    pub(crate) fn profitable(&self) -> bool {
        self.saved > self.dictionary().len() + 4
    }

    pub(crate) fn eligible(&self, frame: &IndexedIngestFrame) -> bool {
        frame.index.layout_count > 1
            && frame.index.layout_count as usize <= MAX_LOCAL + 1
            && frame.record_count() as usize <= MAX_ROWS
            && frame.structural_bytes.saturating_add(64) <= self.scratch
    }

    pub(crate) fn pack(
        &mut self,
        frame: &IndexedIngestFrame,
        structural: &[u8],
    ) -> TelemetryResult<Option<&[u8]>> {
        let mark = (self.templates.entries.len(), self.templates.bytes.len());
        let candidate = self.transpose(structural, &frame.index)?;
        if candidate {
            crate::ingest_pack::compress_structural_into(&self.encoded, &mut self.compressed)?;
            if self.compressed.len() < frame.compressed.len() {
                self.saved += frame.compressed.len() - self.compressed.len();
                return Ok(Some(&self.compressed));
            }
        }
        self.templates.entries.truncate(mark.0);
        self.templates.bytes.truncate(mark.1);
        Ok(None)
    }

    fn transpose(&mut self, input: &[u8], index: &EmbeddedFrameIndex) -> TelemetryResult<bool> {
        let mut cursor = prefix(input, STRUCTURAL_BLOCK_MAGIC, index)?;
        let start = cursor;
        let defs = read_section(input, &mut cursor)?;
        let bodies = read_section(input, &mut cursor)?;
        let mut at = 0;
        let count = read_usize(defs, &mut at)?;
        validate_body_layout(index, count, index.record_count as usize)?;
        if !(1..=MAX_LOCAL).contains(&count) {
            return Ok(false);
        }
        let mut ids = [0u8; MAX_LOCAL];
        let mut plan = Plan::default();
        for id in &mut ids[..count] {
            let mut len = at;
            let literals = read_usize(defs, &mut len)?;
            if literals > MAX_SLOTS + 1 || literals == 0 || !plan.add(literals - 1) {
                return Ok(false);
            }
            let (raw, slots) = definition(defs, &mut at)?;
            let Some(code) =
                self.templates
                    .intern(raw, slots, membership_hash(raw) as u32, self.limit)?
            else {
                return Ok(false);
            };
            *id = code;
        }
        require_consumed(defs, at)?;
        // Validate checkpoints against the measured slot positions, without
        // allocating a directory per source frame.
        let (lane, tail) = bodies.split_last_chunk::<4>().ok_or_else(invalid)?;
        let offset = u32::from_le_bytes(*tail) as usize;
        let (payload, directory) = lane.split_at_checked(offset).ok_or_else(invalid)?;
        if !plan.measure(payload, directory, index)? {
            return Ok(false);
        }
        let bytes = count + 4 + plan.storage_bytes();
        if varint_length(bytes as u64) + bytes >= cursor - start {
            return Ok(false);
        }
        let out = &mut self.encoded;
        out.clear();
        out.try_reserve_exact(input.len())
            .map_err(|_| TelemetryError::RecordTooLarge)?;
        out.extend_from_slice(MAGIC);
        out.extend_from_slice(&input[MAGIC.len()..start]);
        write_varint(bytes as u64, out);
        out.extend_from_slice(&ids[..count]);
        out.extend_from_slice(&(bodies.len() as u32).to_le_bytes());
        plan.write(payload, index, out)?;
        out.extend_from_slice(&input[cursor..]);
        Ok(true)
    }
}

// Timestamps and offsets keep their original codecs and layout.
fn prefix(input: &[u8], magic: &[u8; 4], index: &EmbeddedFrameIndex) -> TelemetryResult<usize> {
    let mut cursor = magic.len();
    if input.get(..cursor) != Some(magic)
        || read_usize(input, &mut cursor)? != index.record_count as usize
    {
        return Err(invalid());
    }
    read_section(input, &mut cursor)?;
    read_section(input, &mut cursor)?;
    Ok(cursor)
}

// The caller owns this allocation throughout the scan. Reuse its capacity
// across frames, but release a previous legacy frame that leaves no space
// for the fixed packed-column plan under this reader's ceiling.
pub(crate) fn prepare_scan_buffer(
    buffer: &mut Vec<u8>,
    frame: &IndexedIngestFrame,
    work: crate::NativeQueryWorkLimits,
) -> TelemetryResult<()> {
    if frame.templates.is_some() {
        validate_expansion(frame.structural_bytes, frame.record_count(), Some(work))?;
        if buffer.capacity() > work.max_decoded_sidecar_bytes.saturating_sub(FIXED_BYTES) {
            *buffer = Vec::new();
        }
    }
    Ok(())
}

struct Output<'a> {
    bytes: &'a mut [u8],
    cursor: usize,
}

impl Output<'_> {
    fn append(&mut self, bytes: &[u8]) -> TelemetryResult<()> {
        let end = self.cursor + bytes.len();
        self.bytes
            .get_mut(self.cursor..end)
            .ok_or_else(invalid)?
            .copy_from_slice(bytes);
        self.cursor = end;
        Ok(())
    }

    fn varint(&mut self, mut word: u64) -> TelemetryResult<()> {
        loop {
            let b = self.bytes.get_mut(self.cursor).ok_or_else(invalid)?;
            self.cursor += 1;
            *b = (word as u8 & 127) | if word >= 128 { 128 } else { 0 };
            word >>= 7;
            if word == 0 {
                return Ok(());
            }
        }
    }
}

/// Restore only the template and body sections for the existing selective
/// reader. The untouched metadata, identifiers and embedded index move once.
pub(crate) fn restore(frame: &IndexedIngestFrame, data: &mut Vec<u8>) -> TelemetryResult<()> {
    let dict = frame.templates.as_deref().ok_or_else(invalid)?;
    let index = &frame.index;
    let count = (index.layout_count as usize)
        .checked_sub(1)
        .ok_or_else(invalid)?;
    let rows = index.record_count as usize;
    let expected = frame.structural_bytes;
    if !(1..=MAX_LOCAL).contains(&count)
        || rows > MAX_ROWS
        || expected > MAX_FRAME
        || data.len() >= expected
    {
        return Err(invalid());
    }
    let mut cursor = prefix(data, MAGIC, index)?;
    let start = cursor;
    let packed = read_section(data, &mut cursor)?;
    let end = expected - (data.len() - cursor);
    let limit = end - start;
    let ids = packed.get(..count).ok_or_else(invalid)?;
    let mut defs_bytes = varint_length(count as u64);
    let mut plan = Plan::default();
    for &id in ids {
        let entry = dict.entries.get(id as usize).ok_or_else(invalid)?;
        if !plan.add(entry.slots as usize) {
            return Err(invalid());
        }
        defs_bytes += (entry.end - entry.start) as usize;
    }
    let mut at = count;
    let len = packed.get(at..at + 4).ok_or_else(invalid)?;
    let body_bytes = u32::from_le_bytes(len.try_into().map_err(|_| invalid())?) as usize;
    at += 4;
    if body_bytes > limit
        || defs_bytes > limit
        || varint_length(defs_bytes as u64)
            + defs_bytes
            + varint_length(body_bytes as u64)
            + body_bytes
            != limit
    {
        return Err(invalid());
    }
    // Stage the compact section at the tail of the same allocation. There
    // is no second heap buffer on top of a previously retained large frame.
    let old_len = data.len();
    let size = packed.len();
    let staged = expected + size;
    data.try_reserve_exact(staged - old_len)
        .map_err(|_| TelemetryError::RecordTooLarge)?;
    data.resize(staged, 0);
    data.copy_within(cursor - size..cursor, expected);
    data.copy_within(cursor..old_len, end);
    let (restored, packed) = data.split_at_mut(expected);
    let mut output = Output {
        bytes: &mut restored[start..end],
        cursor: 0,
    };
    output.varint(defs_bytes as u64)?;
    output.varint(count as u64)?;
    for &id in &packed[..count] {
        let entry = &dict.entries[id as usize];
        output.append(&dict.bytes[entry.start as usize..entry.end as usize])?;
    }
    output.varint(body_bytes as u64)?;
    plan.restore(packed, &mut at, index, &mut output)?;
    require_consumed(packed, at)?;
    if output.cursor != limit {
        return Err(invalid());
    }
    data[..4].copy_from_slice(STRUCTURAL_BLOCK_MAGIC);
    data.truncate(expected);
    Ok(())
}
