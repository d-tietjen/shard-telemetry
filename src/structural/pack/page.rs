//! A compact page is still one independently checksummed payload range.
//! The existing query index owns any shared context and template bytes.
//! Expansion writes into a bounded structural buffer and uses no network I/O.

use super::*;

mod columns;
pub(super) mod metadata;

pub(super) const MAGIC: &[u8; 4] = b"SLP3";
const MAX_CONTEXT_BYTES: usize = 128 << 10;
const MAX_CONTEXTS: usize = 512;
const MAX_DICTIONARY: usize = 256 << 10;
const DIRECTORY: usize = MAX_CONTEXTS * size_of::<Context>();
pub(super) const FIXED: usize = columns::FIXED + size_of::<metadata::Aliases>() + DIRECTORY + 4096;

#[derive(Debug)]
struct Context {
    tag: u32,
    start: u32,
    end: u32,
    scope: bool,
}

#[derive(Debug, Default)]
pub(super) struct Contexts {
    bytes: Vec<u8>,
    entries: Vec<Context>,
}

impl Contexts {
    pub(super) fn retained_bytes(&self) -> usize {
        self.bytes.capacity() + self.entries.capacity() * size_of::<Context>() + size_of::<Self>()
    }

    fn get(&self, id: usize) -> Option<&[u8]> {
        let e = self.entries.get(id)?;
        self.bytes.get(e.start as usize..e.end as usize)
    }

    fn intern(&mut self, raw: &[u8], scope: bool, limit: usize) -> TelemetryResult<Option<usize>> {
        let tag = membership_hash(raw) as u32;
        if let Some(id) = self.entries.iter().position(|e| {
            e.tag == tag && e.scope == scope && self.bytes[e.start as usize..e.end as usize] == *raw
        }) {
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
            scope,
        });
        Ok(Some(id))
    }
}

#[derive(Default)]
pub(super) struct Builder {
    limit: usize,
    saved: usize,
    columns: columns::Columns,
    contexts: Contexts,
    aliases: metadata::Aliases,
    typed: Vec<u8>,
    typed_ready: bool,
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
            .min(work.max_control_object_bytes / 4)
            .min(MAX_FRAME);
        Self {
            limit,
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
        self.typed_ready = false;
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

    fn encode(&mut self, frame: &IndexedIngestFrame, source: &[u8]) -> TelemetryResult<usize> {
        let packed = source.starts_with(super::MAGIC);
        let mut at = prefix(
            source,
            if packed {
                super::MAGIC
            } else {
                STRUCTURAL_BLOCK_MAGIC
            },
            &frame.index,
        )?;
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
        let index = &source[at..];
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
        self.typed_ready = true;
        let expanded =
            frame.structural_bytes - (at - before) + expanded_section_bytes(self.typed.len());
        if expanded > self.limit {
            return Err(invalid());
        }
        let rows = frame.record_count() as usize;
        let out = &mut self.encoded;
        out.clear();
        reserve_table(out, head.len() + 20, self.limit)?;
        out.extend_from_slice(MAGIC);
        append_bytes(out, head)?;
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
            )?;
            self.columns.encode(out)?;
        }
        self.columns.reset(self.limit);
        metadata::fields(fields, rows, &self.typed, &mut self.columns, &self.aliases)?;
        self.columns.encode(out)?;
        let length = out.len() + index.len();
        reserve_table(out, length, expanded)?;
        out.extend_from_slice(index);
        crate::ingest_pack::compress_structural_into(out, &mut self.compressed)?;
        Ok(expanded)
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
            write_varint(raw.len() as u64, out);
            metadata::context_columns(raw, e.scope, &mut self.columns)?;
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

pub(super) fn parse(bytes: &[u8]) -> TelemetryResult<Arc<Templates>> {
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
        let len = read_usize(bytes, &mut at)?;
        let start = end;
        if len == 0 || len > MAX_CONTEXT_BYTES - start {
            return Err(invalid());
        }
        end += len;
        contexts.entries.push(Context {
            tag: 0,
            start: start as u32,
            end: end as u32,
            scope: false,
        });
    }
    reserve_table(&mut contexts.bytes, end, MAX_CONTEXT_BYTES)?;
    contexts.bytes.resize(end, 0);
    columns::restore(bytes, &mut at, None, None, &mut contexts.bytes)?;
    require_consumed(bytes, at)?;
    templates.contexts = Some(Box::new(contexts));
    Ok(Arc::new(templates))
}

/// Recover the existing field dictionary, checkpoints and exact MessagePack
/// lane in one bounded output buffer. No inner re-compression is needed.
pub(super) fn restore(frame: &IndexedIngestFrame, data: &mut Vec<u8>) -> TelemetryResult<()> {
    let contexts = frame
        .templates
        .as_deref()
        .and_then(|t| t.contexts.as_deref())
        .ok_or_else(invalid)?;
    let expected = frame.structural_bytes;
    let encoded = data.len();
    if expected > MAX_FRAME || encoded > expected {
        return Err(invalid());
    }
    data.try_reserve_exact(expected)
        .map_err(|_| TelemetryError::RecordTooLarge)?;
    data.resize(expected + encoded, 0);
    data.copy_within(..encoded, expected);
    let (out, packed) = data.split_at_mut(expected);
    let mut at = MAGIC.len();
    let head = read_bytes(packed, &mut at)?;
    let fields = read_usize(packed, &mut at)?;
    let raw = read_usize(packed, &mut at)?;
    if fields > expected || raw > expected {
        return Err(invalid());
    }
    let mut output = Output {
        bytes: out,
        cursor: 0,
    };
    output.append(head)?;
    output.cursor += fields;
    let size = typed_size(raw);
    output.varint(size as u64)?;
    if raw != 0 {
        output.append(&((raw as u32) | RAW_TYPED).to_le_bytes())?;
    }
    let (start, tail) = output.bytes.split_at_mut(output.cursor);
    let (typed, rest) = tail.split_at_mut_checked(raw).ok_or_else(invalid)?;
    if raw != 0 {
        columns::restore(packed, &mut at, Some(contexts), None, typed)?;
    }
    let search = start
        .get_mut(head.len()..head.len() + fields)
        .ok_or_else(invalid)?;
    columns::restore(packed, &mut at, None, Some(typed), search)?;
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
