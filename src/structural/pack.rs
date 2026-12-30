//! Pack-local templates, resource and scope dictionaries and typed columns.
//! The WAL keeps its self-contained STLG representation. No object outside
//! the selected pack is needed to interpret an SLP2, SLP3 or SLP4 page.

use super::*;
use crate::ingest_pack::IndexedIngestFrame;

mod page;
mod slots;
pub(crate) mod summary;
use slots::Plan;
#[cfg(test)]
mod tests;

const MAGIC: &[u8; 4] = b"SLP2";
const MAX_BYTES: usize = 32 * 1024;
const MAX_DEFINITIONS: usize = 256;
const MAX_LOCAL: usize = 64;
const MAX_SLOTS: usize = 64;
pub(crate) const MAX_ROWS: usize = 8192;
pub(crate) const MAX_FRAME: usize = 512 * 1024;
// Only a declared page may expand a bounded structural frame and
// separately bounded typed lane into the same destination.
const MAX_DECLARED_EXPANSION: usize = 2 * MAX_FRAME;

fn typed_size(len: usize) -> usize {
    if len == 0 { 0 } else { len + 4 }
}

/// Exact bytes occupied by the restored lane, including its section length.
pub(super) fn expanded_section_bytes(raw: usize) -> usize {
    let size = typed_size(raw);
    varint_length(size as u64) + size
}

pub(crate) const FIXED_BYTES: usize = size_of::<Plan>() + 1024;
pub(crate) const PAGE_SCRATCH: usize = FIXED_BYTES + page::FIXED;

/// Slices into the packer's completed single-page output.
#[cfg(feature = "eden-logger")]
pub(crate) struct PackedPage<'a> {
    pub(crate) compressed: &'a [u8],
    pub(crate) dictionary: &'a [u8],
    pub(crate) expanded: usize,
}

pub(crate) fn validate_expansion(
    bytes: usize,
    rows: u32,
    work: Option<crate::NativeQueryWorkLimits>,
) -> TelemetryResult<()> {
    check_expansion(bytes, rows, work, MAX_FRAME)
}

fn check_expansion(
    bytes: usize,
    rows: u32,
    work: Option<crate::NativeQueryWorkLimits>,
    limit: usize,
) -> TelemetryResult<()> {
    if bytes == 0 || bytes > limit || rows == 0 || rows as usize > MAX_ROWS {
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
    contexts: Option<Box<page::Contexts>>,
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
    /// Return the length-prefixed literal strings after their count.
    fn layout(&self, id: u8) -> TelemetryResult<(&[u8], usize)> {
        let entry = self.entries.get(id as usize).ok_or_else(invalid)?;
        let raw = &self.bytes[entry.start as usize..entry.end as usize];
        let mut at = 0;
        if read_usize(raw, &mut at)? != entry.slots as usize + 1 {
            return Err(invalid());
        }
        Ok((&raw[at..], entry.slots as usize))
    }

    pub(crate) fn declared_dictionary(bytes: &[u8]) -> TelemetryResult<Arc<Self>> {
        page::parse(bytes, true)
    }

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

    pub(crate) fn dictionary_charge(length: usize, pages: bool) -> TelemetryResult<usize> {
        if pages {
            page::charge(length)
        } else {
            Self::charge(length)
        }
    }

    pub(crate) fn read_dictionary(bytes: Vec<u8>, pages: bool) -> TelemetryResult<Arc<Self>> {
        if pages {
            page::parse(&bytes, false)
        } else {
            Self::parse(bytes)
        }
    }

    pub(crate) fn validate_frame(
        &self,
        bytes: usize,
        rows: u32,
        work: Option<crate::NativeQueryWorkLimits>,
    ) -> TelemetryResult<()> {
        let work = work.map(|mut limits| {
            if self.contexts.is_some() {
                limits.max_decoded_sidecar_bytes =
                    limits.max_decoded_sidecar_bytes.saturating_sub(page::FIXED);
            }
            limits
        });
        if bytes > MAX_FRAME
            && self
                .contexts
                .as_deref()
                .is_some_and(page::Contexts::has_declarations)
        {
            return check_expansion(bytes, rows, work, MAX_DECLARED_EXPANSION);
        }
        validate_expansion(bytes, rows, work)
    }

    pub(crate) fn retained_bytes(&self) -> usize {
        self.bytes.capacity()
            + self.entries.capacity() * size_of::<Entry>()
            + self
                .contexts
                .as_deref()
                .map_or(0, page::Contexts::retained_bytes)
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
        Ok(Arc::new(Self {
            bytes,
            entries,
            contexts: None,
        }))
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
    expanded: usize,
    pages: Option<Box<page::Builder>>,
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

    pub(crate) fn with_pages(scratch: usize, work: crate::NativeQueryWorkLimits) -> Self {
        // Preserve the template writer's original quarter of the overall
        // publication budget. The other half here pays only for typed pages.
        let budget = scratch / 2;
        if budget < page::FIXED + 20 * 1024
            || work.max_control_object_bytes < page::charge(1).unwrap_or(usize::MAX)
        {
            return Self::new(scratch, work);
        }
        // Mixed packs have one dictionary. The reader reserves its page
        // plan for every flagged frame, including a template-only SLP2.
        // Apply that same ceiling before selecting a template candidate.
        let mut slots = work;
        slots.max_decoded_sidecar_bytes =
            slots.max_decoded_sidecar_bytes.saturating_sub(page::FIXED);
        let mut packer = Self::new(scratch - budget, slots);
        packer.pages = Some(Box::new(page::Builder::new(budget, work)));
        packer
    }

    pub(crate) fn prime(&mut self, bytes: usize) {
        if let Some(pages) = &mut self.pages {
            pages.prime(bytes);
        }
    }

    pub(crate) fn expanded_bytes(&self) -> usize {
        self.expanded
    }

    /// Object publication opts in separately from the native transfer codec.
    pub(crate) fn enable_declarations(&mut self) {
        if let Some(pages) = &mut self.pages {
            pages.try_declared = true;
        }
    }

    pub(crate) fn has_declarations(&self) -> bool {
        self.pages.as_ref().is_some_and(|p| p.declared)
    }

    pub(crate) fn has_pages(&self) -> bool {
        self.pages.as_deref().is_some_and(page::Builder::used)
    }

    pub(crate) fn finish(&mut self) -> TelemetryResult<bool> {
        if let Some(pages) = &mut self.pages
            && pages.used()
            && pages.dictionary.is_empty()
        {
            match pages.finish(&self.templates.bytes) {
                Err(TelemetryError::InvalidBlockEncoding(_) | TelemetryError::RecordTooLarge) => {
                    return Ok(false);
                }
                result => result?,
            }
        }
        Ok(true)
    }

    pub(crate) fn dictionary(&self) -> &[u8] {
        if let Some(pages) = &self.pages
            && pages.used()
        {
            return &pages.dictionary;
        }
        &self.templates.bytes
    }

    pub(crate) fn profitable(&self) -> bool {
        // SLP4 compares the actual compressed index and manifest to the
        // incumbent pack before publication, including all dictionary costs.
        self.has_declarations()
            || self.saved > self.dictionary().len() + 4
                && self
                    .pages
                    .as_ref()
                    .is_none_or(|p| !p.used() || p.profitable(self.templates.bytes.len()))
    }

    pub(crate) fn eligible(&self, frame: &IndexedIngestFrame) -> bool {
        self.slots_eligible(frame) || self.pages.as_ref().is_some_and(|p| p.eligible(frame))
    }

    /// Borrow a winning single-page encoding and its finalized dictionary
    /// from the existing publication buffers until the native frame is built.
    #[cfg(feature = "eden-logger")]
    pub(crate) fn transfer_page(
        &mut self,
        frame: &IndexedIngestFrame,
        structural: &[u8],
    ) -> TelemetryResult<Option<PackedPage<'_>>> {
        if !self.eligible(frame)
            || self.pack(frame, structural, true)?.is_none()
            || !self.has_pages()
            || !self.finish()?
            || !self.profitable()
        {
            return Ok(None);
        }
        let pages = self.pages.as_deref().ok_or_else(invalid)?;
        Ok(Some(PackedPage {
            compressed: &pages.compressed,
            dictionary: self.dictionary(),
            expanded: self.expanded,
        }))
    }

    fn slots_eligible(&self, frame: &IndexedIngestFrame) -> bool {
        frame.index.layout_count > 1
            && frame.index.layout_count as usize <= MAX_LOCAL + 1
            && frame.record_count() as usize <= MAX_ROWS
            && frame.structural_bytes.saturating_add(64) <= self.scratch
    }

    pub(crate) fn pack(
        &mut self,
        frame: &IndexedIngestFrame,
        structural: &[u8],
        single_frame: bool,
    ) -> TelemetryResult<Option<&mut Vec<u8>>> {
        let mark = (self.templates.entries.len(), self.templates.bytes.len());
        self.expanded = frame.structural_bytes;
        if let Some(pages) = &mut self.pages {
            pages.begin_frame();
            if pages.try_declared
                && let Some(expanded) =
                    pages.pack_declared(frame, structural, &mut self.templates, self.limit)?
            {
                self.expanded = expanded;
                self.saved += frame.compressed.len() - pages.compressed.len();
                return Ok(Some(
                    &mut self.pages.as_deref_mut().ok_or_else(invalid)?.compressed,
                ));
            }
        }
        let slots = if self.slots_eligible(frame) && self.transpose(structural, &frame.index)? {
            crate::ingest_pack::compress_structural_into(&self.encoded, &mut self.compressed)?;
            self.compressed.len() < frame.compressed.len()
        } else {
            false
        };
        let best = if slots {
            self.compressed.len()
        } else {
            self.templates.entries.truncate(mark.0);
            self.templates.bytes.truncate(mark.1);
            frame.compressed.len()
        };
        if let Some(pages) = &mut self.pages
            && let Some(expanded) =
                pages.pack(frame, if slots { &self.encoded } else { structural }, best)?
            && (!single_frame
                || pages.accept_single(&self.templates.bytes, frame.compressed.len())?)
        {
            self.expanded = expanded;
            self.saved += frame.compressed.len() - pages.compressed.len();
            return Ok(Some(&mut pages.compressed));
        }
        if slots {
            let saved = frame.compressed.len() - best;
            // A sole frame cannot amortize its dictionary over later
            // frames. Keep the original body and inline its summary
            // instead of discarding both at the final pack size check.
            if single_frame && saved <= self.templates.bytes.len() + 4 {
                self.templates.entries.truncate(mark.0);
                self.templates.bytes.truncate(mark.1);
                return Ok(None);
            }
            self.saved += saved;
            return Ok(Some(&mut self.compressed));
        }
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
    if let Some(dict) = &frame.templates {
        dict.validate_frame(frame.structural_bytes, frame.record_count(), Some(work))?;
        let fixed = if dict.contexts.is_some() {
            page::FIXED + FIXED_BYTES
        } else {
            FIXED_BYTES
        };
        if buffer.capacity() > work.max_decoded_sidecar_bytes.saturating_sub(fixed) {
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
        let end = self.cursor.checked_add(bytes.len()).ok_or_else(invalid)?;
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
    if page::is_page(data) {
        return page::restore(frame, data);
    }
    restore_slots(frame, data)
}

fn restore_slots(frame: &IndexedIngestFrame, data: &mut Vec<u8>) -> TelemetryResult<()> {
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
