//! A compact page is still one independently checksummed payload range.
//! The existing query index owns any shared context and template bytes.
//! Expansion writes into a bounded structural buffer and uses no network I/O.

use super::*;

mod columns;
mod declared;
pub(super) mod metadata;

pub(super) const MAGIC: &[u8; 4] = b"SLP3";
const MAX_CONTEXT_BYTES: usize = 128 << 10;
const MAX_CONTEXTS: usize = 512;
const MAX_DICTIONARY: usize = 256 << 10;
const DIRECTORY: usize = MAX_CONTEXTS * size_of::<Context>();
pub(super) const FIXED: usize = columns::FIXED + size_of::<metadata::Aliases>() + DIRECTORY + 4096;

struct Sections<'a> {
    head: &'a [u8],
    fields: &'a [u8],
    lane: &'a [u8],
    lane_bytes: usize,
    index: &'a [u8],
}

impl<'a> Sections<'a> {
    fn open(frame: &IndexedIngestFrame, source: &'a [u8]) -> TelemetryResult<Self> {
        let packed = source.starts_with(super::MAGIC);
        let magic = if packed {
            super::MAGIC
        } else {
            STRUCTURAL_BLOCK_MAGIC
        };
        let mut at = prefix(source, magic, &frame.index)?;
        read_section(source, &mut at)?;
        if !packed {
            read_section(source, &mut at)?;
        }
        let head = &source[..at];
        let start = at;
        read_section(source, &mut at)?;
        read_section(source, &mut at)?;
        let fields = &source[start..at];
        let before = at;
        let lane = read_section(source, &mut at)?;
        Ok(Self {
            head,
            fields,
            lane,
            lane_bytes: at - before,
            index: &source[at..],
        })
    }
}

pub(super) fn is_page(bytes: &[u8]) -> bool {
    bytes.starts_with(MAGIC) || bytes.starts_with(declared::MAGIC)
}

#[derive(Debug, PartialEq, Eq, Copy, Clone)]
#[repr(u8)]
enum Part {
    Resource = 0,
    Scope = 1,
    Symbol = 2,
    Schema = 3,
}

impl Part {
    fn from_code(code: usize) -> Self {
        match code & 3 {
            0 => Self::Resource,
            1 => Self::Scope,
            2 => Self::Symbol,
            _ => Self::Schema,
        }
    }
}

#[derive(Debug)]
struct Context {
    tag: u32,
    start: u32,
    end: u32,
    kind: Part,
}

#[derive(Debug, Default)]
pub(super) struct Contexts {
    bytes: Vec<u8>,
    entries: Vec<Context>,
}

impl Contexts {
    pub(super) fn has_declarations(&self) -> bool {
        self.entries.iter().any(|entry| entry.kind == Part::Schema)
    }

    pub(super) fn retained_bytes(&self) -> usize {
        self.bytes.capacity() + self.entries.capacity() * size_of::<Context>() + size_of::<Self>()
    }

    fn get(&self, id: usize) -> Option<&[u8]> {
        let e = self.entries.get(id)?;
        self.bytes.get(e.start as usize..e.end as usize)
    }

    fn part(&self, id: usize, kind: Part) -> TelemetryResult<&[u8]> {
        if self.entries.get(id).is_none_or(|e| e.kind != kind) {
            return Err(invalid());
        }
        self.get(id).ok_or_else(invalid)
    }

    fn find(&self, raw: &[u8], kind: Part, tag: u32) -> Option<usize> {
        self.entries.iter().position(|e| {
            e.tag == tag && e.kind == kind && self.bytes[e.start as usize..e.end as usize] == *raw
        })
    }

    fn intern(&mut self, raw: &[u8], kind: Part, limit: usize) -> TelemetryResult<Option<usize>> {
        let tag = membership_hash(raw) as u32;
        if let Some(id) = self.find(raw, kind, tag) {
            return Ok(Some(id));
        }
        let id = self.entries.len();
        let start = self.bytes.len();
        let limit = limit.min(MAX_CONTEXT_BYTES);
        if id == MAX_CONTEXTS || raw.len() > limit.saturating_sub(start) {
            return Ok(None);
        }
        reserve_table(&mut self.entries, id + 1, MAX_CONTEXTS)?;
        reserve_table(&mut self.bytes, start + raw.len(), limit)?;
        self.bytes.extend_from_slice(raw);
        self.entries.push(Context {
            tag,
            start: start as u32,
            end: self.bytes.len() as u32,
            kind,
        });
        Ok(Some(id))
    }
}

#[derive(Default)]
pub(super) struct Builder {
    limit: usize,
    declared_expansion: usize,
    saved: usize,
    columns: columns::Columns,
    contexts: Contexts,
    aliases: metadata::Aliases,
    typed: Vec<u8>,
    typed_ready: bool,
    pub(super) try_declared: bool,
    pub(super) declared: bool,
    encoded: Vec<u8>,
    pub(super) compressed: Vec<u8>,
    pub(super) dictionary: Vec<u8>,
}

impl Builder {
    pub(super) fn new(scratch: usize, work: crate::NativeQueryWorkLimits) -> Self {
        // Prepay one publication-local arena (six input bytes per source
        // byte), two layout bytes, two candidate bytes plus zstd bound,
        // the typed lane, aliases, contexts, index prefix and page buffers.
        // Existing template work and the original frame have a separate
        // reservation. Never enlarge this plan in response to input.
        let limit = (scratch.saturating_sub(FIXED) / 20)
            .min(
                work.max_decoded_sidecar_bytes
                    .saturating_sub(FIXED + FIXED_BYTES)
                    / 2,
            )
            .min(work.max_control_object_bytes / 4);
        Self {
            limit: limit.min(MAX_FRAME),
            declared_expansion: limit.min(MAX_DECLARED_EXPANSION),
            ..Self::default()
        }
    }

    pub(super) fn prime(&mut self, bytes: usize) {
        let size = bytes.min(self.limit).min(32 << 10);
        let _ = self.encoded.try_reserve_exact(size);
        let _ = self.typed.try_reserve_exact(size);
    }

    pub(super) fn eligible(&self, frame: &IndexedIngestFrame) -> bool {
        self.limit >= 1024
            && frame.structural_bytes <= self.limit
            && frame.record_count() as usize <= MAX_ROWS
    }

    pub(super) fn summary_metadata(&self) -> Option<&[u8]> {
        self.typed_ready.then_some(&self.typed)
    }

    pub(super) fn used(&self) -> bool {
        self.saved > 0
    }

    /// The template-only choice is already available. Its savings must
    /// not subsidize a context table that costs more than typed pages save.
    pub(super) fn profitable(&self, template_bytes: usize) -> bool {
        self.saved > self.dictionary.len().saturating_sub(template_bytes) + 4
    }

    /// A failed attempt cannot change later ordinals or hold references to
    /// the source frame. Reuse the paid allocations for the next page.
    pub(super) fn pack(
        &mut self,
        frame: &IndexedIngestFrame,
        source: &[u8],
        best: usize,
    ) -> TelemetryResult<Option<usize>> {
        if !self.eligible(frame) {
            return Ok(None);
        }
        let mark = (self.contexts.entries.len(), self.contexts.bytes.len());
        match self.encode(frame, source) {
            Ok(expanded) if self.compressed.len() < best => {
                self.saved += best - self.compressed.len();
                return Ok(Some(expanded));
            }
            Ok(_)
            | Err(TelemetryError::InvalidBlockEncoding(_) | TelemetryError::RecordTooLarge) => (),
            Err(error) => return Err(error),
        }
        self.contexts.entries.truncate(mark.0);
        self.contexts.bytes.truncate(mark.1);
        Ok(None)
    }

    pub(super) fn begin_frame(&mut self) {
        self.typed_ready = false;
    }

    /// A declined declaration leaves exactly the same table and ordinals
    /// for the previous writer. Keep the expanded metadata for its next use.
    pub(super) fn pack_declared(
        &mut self,
        frame: &IndexedIngestFrame,
        source: &[u8],
        table: &mut Templates,
        limit: usize,
    ) -> TelemetryResult<Option<usize>> {
        if !self.eligible(frame)
            || frame.index.layout_count <= 1
            || frame.index.layout_count as usize > MAX_LOCAL + 1
        {
            return Ok(None);
        }
        let data = Sections::open(frame, source)?;
        let prepared = match self.prepare(frame, &data, self.declared_expansion) {
            Ok(len) => len,
            Err(TelemetryError::InvalidBlockEncoding(_) | TelemetryError::RecordTooLarge) => {
                return Ok(None);
            }
            Err(error) => return Err(error),
        };
        if self.typed.is_empty() || self.typed.starts_with(&[0x96, 0x90]) {
            return Ok(None);
        }
        let templates = (table.entries.len(), table.bytes.len());
        let mark = (self.contexts.entries.len(), self.contexts.bytes.len());
        let result = self
            .declared_head(frame, source, table, limit)
            .and_then(|offset| {
                self.write_columns(&data, frame.record_count() as usize, prepared, offset)
            });
        match result {
            Ok(()) if self.compressed.len() < frame.compressed.len() => {
                self.saved += frame.compressed.len() - self.compressed.len();
                self.declared = true;
                return Ok(Some(prepared));
            }
            Ok(_)
            | Err(TelemetryError::InvalidBlockEncoding(_) | TelemetryError::RecordTooLarge) => (),
            Err(error) => return Err(error),
        }
        table.entries.truncate(templates.0);
        table.bytes.truncate(templates.1);
        self.contexts.entries.truncate(mark.0);
        self.contexts.bytes.truncate(mark.1);
        Ok(None)
    }

    fn encode(&mut self, frame: &IndexedIngestFrame, source: &[u8]) -> TelemetryResult<usize> {
        let data = Sections::open(frame, source)?;
        let expanded = self.prepare(frame, &data, self.limit)?;
        let out = &mut self.encoded;
        out.clear();
        reserve_table(out, data.head.len() + 20, self.limit)?;
        out.extend_from_slice(MAGIC);
        append_bytes(out, data.head)?;
        self.write_columns(&data, frame.record_count() as usize, expanded, 0)?;
        Ok(expanded)
    }

    fn prepare(
        &mut self,
        frame: &IndexedIngestFrame,
        data: &Sections<'_>,
        expanded_limit: usize,
    ) -> TelemetryResult<usize> {
        if !self.typed_ready {
            self.expand_typed(data.lane)?;
            self.typed_ready = true;
        }
        let expanded = frame
            .structural_bytes
            .checked_sub(data.lane_bytes)
            .ok_or_else(invalid)?
            + expanded_section_bytes(self.typed.len());
        if expanded > expanded_limit {
            return Err(invalid());
        }
        Ok(expanded)
    }

    fn expand_typed(&mut self, lane: &[u8]) -> TelemetryResult<()> {
        self.typed.clear();
        if !lane.is_empty() {
            let (header, body) = lane.split_first_chunk::<4>().ok_or_else(invalid)?;
            let header = u32::from_le_bytes(*header);
            let len = (header & !RAW_TYPED) as usize;
            if len == 0 || len > self.limit {
                return Err(invalid());
            }
            reserve_table(&mut self.typed, len, self.limit)?;
            if header & RAW_TYPED != 0 {
                // Restoring an SLP3 page already expands this lane. Reuse
                // its exact MessagePack bytes for both packing and summaries.
                if body.len() != len {
                    return Err(invalid());
                }
                self.typed.extend_from_slice(body);
            } else {
                TYPED_METADATA_DECOMPRESSOR.with_borrow_mut(|decoder| {
                    decoder
                        .decompress_to_buffer(body, &mut self.typed)
                        .map_err(|_| invalid())
                })?;
            }
            if self.typed.len() != len {
                return Err(invalid());
            }
        }
        Ok(())
    }

    fn write_columns(
        &mut self,
        data: &Sections<'_>,
        rows: usize,
        expanded: usize,
        offset: usize,
    ) -> TelemetryResult<()> {
        let fields = data.fields;
        let index = data.index;
        let out = &mut self.encoded;
        reserve_table(out, out.len() + 8, self.limit)?;
        write_varint(fields.len() as u64, out);
        write_varint(self.typed.len() as u64, out);
        self.aliases.reset(self.typed.len());
        if !self.typed.is_empty() {
            self.columns.reset(self.limit);
            metadata::transpose(
                &self.typed,
                rows,
                &mut self.contexts,
                self.limit / 2,
                &mut self.columns,
                &mut self.aliases,
                offset,
            )?;
            self.columns
                .encode_typed(out, (offset != 0).then_some(&self.contexts))?;
        }
        self.columns.reset(self.limit);
        metadata::fields(fields, rows, &self.typed, &mut self.columns, &self.aliases)?;
        self.columns
            .encode_typed(out, (offset != 0).then_some(&self.contexts))?;
        let length = out.len() + index.len();
        reserve_table(out, length, expanded)?;
        out.extend_from_slice(index);
        crate::ingest_pack::compress_structural_into(out, &mut self.compressed)?;
        Ok(())
    }

    // A sole frame knows its entire dictionary cost before the original
    // template candidate is discarded. If the typed page loses, preserve
    // that candidate and the borrowed metadata needed by the search index.
    pub(super) fn accept_single(
        &mut self,
        templates: &[u8],
        original: usize,
    ) -> TelemetryResult<bool> {
        let fits = match self.finish(templates) {
            Ok(()) => {
                self.profitable(templates.len())
                    && self.compressed.len() + self.dictionary.len() + 4 < original
            }
            Err(TelemetryError::InvalidBlockEncoding(_) | TelemetryError::RecordTooLarge) => false,
            Err(error) => return Err(error),
        };
        if !fits {
            self.saved = 0;
        }
        Ok(fits)
    }

    pub(super) fn finish(&mut self, templates: &[u8]) -> TelemetryResult<()> {
        let out = &mut self.dictionary;
        out.clear();
        let limit = self.limit.min(MAX_DICTIONARY);
        reserve_table(
            out,
            templates.len() + 10 + 4 * self.contexts.entries.len(),
            limit,
        )?;
        append_bytes(out, templates)?;
        write_varint(self.contexts.entries.len() as u64, out);
        self.columns.reset(limit);
        for (i, e) in self.contexts.entries.iter().enumerate() {
            let raw = self.contexts.get(i).ok_or_else(invalid)?;
            let length = if self.declared {
                (raw.len() << 2) | e.kind as usize
            } else {
                raw.len()
            };
            write_varint(length as u64, out);
            match e.kind {
                Part::Symbol | Part::Schema => self.columns.literal(raw)?,
                Part::Scope | Part::Resource => {
                    metadata::context_columns(raw, e.kind == Part::Scope, &mut self.columns)?
                }
            }
        }
        self.columns.encode(out)
    }
}

pub(super) fn charge(length: usize) -> TelemetryResult<usize> {
    if !(1..=MAX_DICTIONARY).contains(&length) {
        return Err(invalid());
    }
    Ok(length + Templates::charge(MAX_BYTES)? + MAX_CONTEXT_BYTES + FIXED + size_of::<Contexts>())
}

pub(super) fn parse(bytes: &[u8], declared: bool) -> TelemetryResult<Arc<Templates>> {
    charge(bytes.len())?;
    let mut at = 0;
    let table = read_bytes(bytes, &mut at)?;
    let mut templates = if table.is_empty() {
        Templates::default()
    } else {
        Arc::try_unwrap(Templates::parse(table.to_vec())?).map_err(|_| invalid())?
    };
    let n = read_usize(bytes, &mut at)?;
    let mut contexts = Contexts::default();
    reserve_table(&mut contexts.entries, n, MAX_CONTEXTS)?;
    let mut end = 0;
    for _ in 0..n {
        let word = read_usize(bytes, &mut at)?;
        let (len, kind) = if declared {
            (word >> 2, Part::from_code(word))
        } else {
            (word, Part::Resource)
        };
        let start = end;
        if len == 0 || len > MAX_CONTEXT_BYTES - start {
            return Err(invalid());
        }
        end += len;
        contexts.entries.push(Context {
            tag: 0,
            start: start as u32,
            end: end as u32,
            kind,
        });
    }
    reserve_table(&mut contexts.bytes, end, MAX_CONTEXT_BYTES)?;
    contexts.bytes.resize(end, 0);
    columns::restore(bytes, &mut at, None, None, &mut contexts.bytes)?;
    require_consumed(bytes, at)?;
    if declared {
        declared::validate(&templates, &contexts)?;
    }
    templates.contexts = Some(Box::new(contexts));
    Ok(Arc::new(templates))
}

struct TypedLane<'a> {
    data: &'a [u8],
    at: &'a mut usize,
    contexts: &'a Contexts,
    typed: &'a mut [u8],
}

impl TypedLane<'_> {
    fn restore(&mut self, offset: usize) -> TelemetryResult<()> {
        columns::restore_declared(
            self.data,
            self.at,
            self.contexts,
            self.typed.get_mut(offset..).ok_or_else(invalid)?,
        )
    }
}

/// Recover the existing field dictionary, checkpoints and exact MessagePack
/// lane in one bounded output buffer. No inner re-compression is needed.
pub(super) fn restore(frame: &IndexedIngestFrame, data: &mut Vec<u8>) -> TelemetryResult<()> {
    let table = frame.templates.as_deref().ok_or_else(invalid)?;
    let contexts = table.contexts.as_deref().ok_or_else(invalid)?;
    let expected = frame.structural_bytes;
    let encoded = data.len();
    let declared = data.starts_with(declared::MAGIC);
    let maximum = if declared {
        MAX_DECLARED_EXPANSION
    } else {
        MAX_FRAME
    };
    if expected > maximum || encoded > expected {
        return Err(invalid());
    }
    data.try_reserve_exact(expected)
        .map_err(|_| TelemetryError::RecordTooLarge)?;
    data.resize(expected + encoded, 0);
    data.copy_within(..encoded, expected);
    let (out, packed) = data.split_at_mut(expected);
    let mut at = MAGIC.len();
    let head = read_bytes(packed, &mut at)?;
    let mut output = Output {
        bytes: out,
        cursor: 0,
    };
    output.append(head)?;
    let declaration = if declared {
        let end = prefix(head, STRUCTURAL_BLOCK_MAGIC, &frame.index)?;
        require_consumed(head, end)?;
        Some(declared::Head::read(
            packed,
            &mut at,
            table,
            &frame.index,
            &mut output,
        )?)
    } else {
        None
    };
    let fields = read_usize(packed, &mut at)?;
    let raw = read_usize(packed, &mut at)?;
    let section_limit = MAX_FRAME.min(expected);
    if output.cursor > section_limit
        || fields > section_limit - output.cursor
        || raw > section_limit
    {
        return Err(invalid());
    }
    let field_start = output.cursor;
    output.cursor += fields;
    let size = typed_size(raw);
    output.varint(size as u64)?;
    if raw != 0 {
        output.append(&((raw as u32) | RAW_TYPED).to_le_bytes())?;
    }
    let (start, tail) = output.bytes.split_at_mut(output.cursor);
    let (typed, rest) = tail.split_at_mut_checked(raw).ok_or_else(invalid)?;
    if let Some(page) = &declaration {
        page.expand(
            table,
            &frame.index,
            TypedLane {
                data: packed,
                at: &mut at,
                contexts,
                typed,
            },
            start,
        )?;
    } else if raw != 0 {
        columns::restore(packed, &mut at, Some(contexts), None, typed)?;
    }
    let search = start
        .get_mut(field_start..field_start + fields)
        .ok_or_else(invalid)?;
    columns::restore_fields(packed, &mut at, typed, search, declaration.is_some())?;
    let index = &packed[at..];
    let mut cursor = 0;
    read_section(index, &mut cursor)?;
    require_consumed(index, cursor)?;
    rest.get_mut(..index.len())
        .ok_or_else(invalid)?
        .copy_from_slice(index);
    let total = output.cursor + raw + index.len();
    let transposed = head.starts_with(super::MAGIC);
    if !transposed && (!head.starts_with(STRUCTURAL_BLOCK_MAGIC) || total != expected) {
        return Err(invalid());
    }
    data.truncate(total);
    if transposed {
        super::restore_slots(frame, data)?;
    }
    Ok(())
}
