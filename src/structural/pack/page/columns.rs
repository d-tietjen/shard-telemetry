//! Lossless transposition of typed attribute sets and searchable fields.
//! The layout records the original order, including repeated keys and absent
//! cells. Each column contains just one key and logical value type.

use super::*;
use crate::ingest_pack::compress_structural_into;

const LITERAL: usize = 0;
const CONTEXT: usize = 1;
const ALIAS: usize = 2;
const FIRST_COLUMN: usize = 3;
const MAX_COLUMNS: usize = 256;
const MAX_CODES: usize = 256;
const DENSE_ROWS: usize = FIRST_COLUMN + MAX_COLUMNS;

const DIRECT: u8 = 0;
const DICTIONARY: u8 = 1;
const UNSIGNED: u8 = 2;
const SIGNED: u8 = 3;
const HEX: u8 = 4;
const UUID: u8 = 5;
const NATIVE: u8 = 6;
const CONSTANT: u8 = 7;
// Canonical decimal ordinals. A gap can span records sent to other partitions.
const DELTA: u8 = 8;
// Reserved in MessagePack, hence distinct from every literal attribute prefix.
const SHARED_NAME: u8 = 0xc1;
const TEXT_MODES: u8 = (1 << UNSIGNED) | (1 << SIGNED) | (1 << HEX) | (1 << UUID);

// Intersect cheap necessary conditions while the cell is already in hand.
// Only the actual encoder validates every digit and the numeric range.
fn text_modes(value: &[u8]) -> u8 {
    let mut modes = match value {
        [b'0'] => (1 << UNSIGNED) | (1 << SIGNED),
        [b'1'..=b'9', ..] if value.len() <= 20 => (1 << UNSIGNED) | (1 << SIGNED),
        [b'-', b'1'..=b'9', ..] if value.len() <= 20 => 1 << SIGNED,
        _ => 0,
    };
    if matches!(value.first(), Some(b'0'..=b'9' | b'a'..=b'f'))
        && (8..=128).contains(&value.len())
        && value.len().is_multiple_of(2)
    {
        if value.len() == 36 && value[8] == b'-' {
            modes |= 1 << UUID;
        } else {
            modes |= 1 << HEX;
        }
    }
    modes
}

// A column may contain whole MessagePack items, string contents, or
// structural strings. Its physical codec never determines its logical type.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub(super) enum Kind {
    Item,
    Text,
    Field,
    Integer,
    Bits,
    Binary,
}

struct Column {
    key: u64,
    kind: Kind,
    modes: u8,
    prefix: Range<usize>,
    first: usize,
    last: usize,
    count: usize,
    bytes: usize,
}

#[derive(Default)]
pub(super) struct Columns {
    // One arena shared by all columns. A link and one length-delimited
    // value per cell avoid a heap allocation for every key in every frame.
    arena: Vec<u8>,
    columns: Vec<Column>,
    layout: Vec<u8>,
    candidate: Vec<u8>,
    compressed: Vec<u8>,
    limit: usize,
}

pub(super) const FIXED: usize = MAX_COLUMNS * size_of::<Column>()
    + MAX_CODES * (size_of::<Option<(&[u8], u8)>>() + size_of::<u16>())
    + MAX_COLUMNS * size_of::<Option<ColumnReader<'static>>>();

// Projection uses the same scratch budget in a separate phase from
// dictionary trials and column expansion. The writer's arena stays live.
const _: () = assert!(declared::SCRATCH <= FIXED - MAX_COLUMNS * size_of::<Column>());

impl Columns {
    pub(super) fn reset(&mut self, limit: usize) {
        self.columns.clear();
        self.layout.clear();
        self.arena.clear();
        self.limit = limit;
    }

    pub(super) fn literal(&mut self, raw: &[u8]) -> TelemetryResult<()> {
        if !raw.is_empty() {
            self.reserve_layout(1 + varint_length(raw.len() as u64) + raw.len())?;
            self.layout.push(LITERAL as u8);
            append_bytes(&mut self.layout, raw)?;
        }
        Ok(())
    }

    /// One invariant row with a hole for the consecutive attribute-set ID.
    pub(super) fn dense_rows(
        &mut self,
        rows: usize,
        head: &[u8],
        tail: &[u8],
    ) -> TelemetryResult<()> {
        self.reserve_layout(20 + head.len() + tail.len())?;
        write_varint(DENSE_ROWS as u64, &mut self.layout);
        write_varint(rows as u64, &mut self.layout);
        append_bytes(&mut self.layout, head)?;
        append_bytes(&mut self.layout, tail)
    }

    pub(super) fn context(&mut self, id: usize) -> TelemetryResult<()> {
        self.reserve_layout(6)?;
        self.layout.push(CONTEXT as u8);
        write_varint(id as u64, &mut self.layout);
        Ok(())
    }

    pub(super) fn alias(&mut self, offset: usize, len: usize) -> TelemetryResult<()> {
        self.reserve_layout(11)?;
        self.layout.push(ALIAS as u8);
        write_varint(offset as u64, &mut self.layout);
        write_varint(len as u64, &mut self.layout);
        Ok(())
    }

    fn reserve_layout(&mut self, n: usize) -> TelemetryResult<()> {
        let next = self.layout.len() + n;
        reserve_table(&mut self.layout, next, 2 * self.limit)
    }

    pub(super) fn cell(
        &mut self,
        kind: Kind,
        key: u64,
        prefix: &[u8],
        value: &[u8],
    ) -> TelemetryResult<()> {
        let id = self.columns.iter().position(|column| {
            column.key == key && column.kind == kind && self.arena[column.prefix.clone()] == *prefix
        });
        let at = self.arena.len();
        let next = at
            + 4
            + varint_length(value.len() as u64)
            + value.len()
            + if id.is_none() { prefix.len() } else { 0 };
        reserve_table(&mut self.arena, next, self.limit * 6)?;
        let id = if let Some(id) = id {
            id
        } else {
            let id = self.columns.len();
            reserve_table(&mut self.columns, id + 1, MAX_COLUMNS)?;
            self.arena.extend_from_slice(prefix);
            self.columns.push(Column {
                key,
                kind,
                modes: match kind {
                    Kind::Text | Kind::Field => TEXT_MODES,
                    _ => 0,
                },
                prefix: at..self.arena.len(),
                first: self.arena.len(),
                last: self.arena.len(),
                count: 0,
                bytes: 0,
            });
            id
        };
        self.reserve_layout(2)?;
        write_varint((FIRST_COLUMN + id) as u64, &mut self.layout);
        let column = &mut self.columns[id];
        if column.modes != 0 {
            column.modes &= text_modes(value);
        }
        let address = self.arena.len();
        if column.count != 0 {
            self.arena[column.last..column.last + 4]
                .copy_from_slice(&(address as u32).to_le_bytes());
        }
        column.count += 1;
        column.last = address;
        self.arena.extend_from_slice(&[0; 4]);
        append_bytes(&mut self.arena, value)?;
        column.bytes += self.arena.len() - address - 4;
        Ok(())
    }

    pub(super) fn encode(&mut self, out: &mut Vec<u8>) -> TelemetryResult<()> {
        self.encode_typed(out, None)
    }

    pub(super) fn encode_typed(
        &mut self,
        out: &mut Vec<u8>,
        symbols: Option<&Contexts>,
    ) -> TelemetryResult<()> {
        let needed = out.len() + self.layout.len() + 16;
        reserve_table(out, needed, self.limit)?;
        append_bytes(out, &self.layout)?;
        write_varint(self.columns.len() as u64, out);
        for column in &self.columns {
            let prefix = &self.arena[column.prefix.clone()];
            let next = out.len() + prefix.len() + 16;
            reserve_table(out, next, self.limit)?;
            out.push(column.kind as u8);
            if let Some(symbols) = symbols
                && let Some((id, suffix)) = shared_name(prefix, symbols)?
            {
                write_varint((1 + varint_length(id as u64) + suffix.len()) as u64, out);
                out.push(SHARED_NAME);
                write_varint(id as u64, out);
                out.extend_from_slice(suffix);
            } else {
                append_bytes(out, prefix)?;
            }
            let start = out.len();
            let values = || Values {
                arena: &self.arena,
                pos: column.first,
                n: column.count,
            };
            // A constant carries one exact value and a checked repetition
            // count. The existing layout supplies the positions, including
            // absent arguments. Never emit this mode on an older page.
            if symbols.is_some() && column.count > 1 {
                let mut all = values();
                let first = all.next().ok_or_else(invalid)?;
                if all.all(|v| v == first) {
                    let n = 1 + varint_length(column.count as u64) + first.len();
                    reserve_table(out, start + 4 + n, self.limit)?;
                    write_varint(n as u64, out);
                    out.push(CONSTANT);
                    write_varint(column.count as u64, out);
                    out.extend_from_slice(first);
                    continue;
                }
            }
            let mut best = None;
            // Compare compressed streams, including their tag, lengths,
            // dictionaries, codebooks and all escapes. Small columns that
            // cannot recover a second header stay direct.
            let alternatives: &[u8] = if column.bytes < 32 || column.count < 2 {
                &[DIRECT]
            } else {
                match column.kind {
                    Kind::Item => &[DIRECT, DICTIONARY],
                    Kind::Field if symbols.is_some() && column.modes & (1 << UNSIGNED) != 0 => {
                        &[DIRECT, DICTIONARY, UNSIGNED, SIGNED, HEX, UUID, DELTA]
                    }
                    Kind::Text | Kind::Field => &[DIRECT, DICTIONARY, UNSIGNED, SIGNED, HEX, UUID],
                    Kind::Integer | Kind::Bits | Kind::Binary => &[DIRECT, DICTIONARY, NATIVE],
                }
            };
            for &mode in alternatives {
                if (UNSIGNED..=UUID).contains(&mode) && column.modes & (1 << mode) == 0 {
                    continue;
                }
                let candidate = &mut self.candidate;
                candidate.clear();
                reserve_table(candidate, column.bytes + 1, self.limit * 2)?;
                candidate.push(mode);
                if !write_values(column.kind, mode, values(), candidate, column.bytes)?
                    || start + 4 + candidate.len() > self.limit
                {
                    continue;
                }
                // A sole legal representation needs no trial compression.
                // Keep the incumbent in the page itself until a challenger
                // fits, then score it once. Ties retain the earlier mode.
                if out.len() != start {
                    let current = match best {
                        Some(cost) => cost,
                        None => {
                            let mut at = start;
                            encoded_cost(read_bytes(out, &mut at)?, &mut self.compressed)?
                        }
                    };
                    let cost = encoded_cost(candidate, &mut self.compressed)?;
                    best = Some(current.min(cost));
                    if cost >= current {
                        continue;
                    }
                }
                out.truncate(start);
                reserve_table(out, start + 4 + candidate.len(), self.limit)?;
                append_bytes(out, candidate)?;
            }
            if out.len() == start {
                return Err(invalid());
            }
        }
        Ok(())
    }
}

fn shared_name<'a>(
    prefix: &'a [u8],
    symbols: &Contexts,
) -> TelemetryResult<Option<(usize, &'a [u8])>> {
    let Some(full) = prefix.strip_prefix(&[0x93]) else {
        return Ok(None);
    };
    let mut rest = full;
    metadata::text(&mut rest)?;
    let name = &full[..full.len() - rest.len()];
    Ok(symbols
        .find(name, Part::Symbol, membership_hash(name) as u32)
        .map(|id| (id, rest)))
}

fn encoded_cost(candidate: &[u8], scratch: &mut Vec<u8>) -> TelemetryResult<usize> {
    compress_structural_into(candidate, scratch)?;
    Ok(scratch.len() + varint_length(candidate.len() as u64))
}

struct Values<'a> {
    arena: &'a [u8],
    pos: usize,
    n: usize,
}

impl<'a> Iterator for Values<'a> {
    type Item = &'a [u8];

    fn next(&mut self) -> Option<Self::Item> {
        if self.n == 0 {
            return None;
        }
        self.n -= 1;
        let mut at = self.pos + 4;
        self.pos = u32::from_le_bytes(self.arena[self.pos..at].try_into().ok()?) as usize;
        read_bytes(self.arena, &mut at).ok()
    }
}

fn write_values(
    kind: Kind,
    mode: u8,
    values: Values<'_>,
    out: &mut Vec<u8>,
    bytes: usize,
) -> TelemetryResult<bool> {
    if mode == DICTIONARY {
        return dictionary(values, out, bytes);
    }
    if mode == DELTA {
        let mut previous = 0;
        for value in values {
            let Some((word, false)) = slots::number(value) else {
                return Ok(false);
            };
            if word > u64::from(u32::MAX) || word < previous {
                return Ok(false);
            }
            write_varint(word - previous, out);
            previous = word;
        }
        return Ok(true);
    }
    for value in values {
        match mode {
            DIRECT => append_bytes(out, value)?,
            NATIVE => {
                let mut raw = value;
                match kind {
                    Kind::Integer => {
                        let n = rmp::decode::read_int(&mut raw).map_err(|_| invalid())?;
                        write_varint(slots::zigzag(n), out);
                    }
                    Kind::Bits => {
                        let n = rmp::decode::read_int(&mut raw).map_err(|_| invalid())?;
                        write_varint(n, out);
                    }
                    Kind::Binary => {
                        let n = rmp::decode::read_array_len(&mut raw).map_err(|_| invalid())?;
                        if n as usize > raw.len() {
                            return Err(invalid());
                        }
                        write_varint(u64::from(n), out);
                        for _ in 0..n {
                            out.push(rmp::decode::read_int(&mut raw).map_err(|_| invalid())?);
                        }
                    }
                    _ => return Err(invalid()),
                }
                if !raw.is_empty() {
                    return Err(invalid());
                }
            }
            UNSIGNED | SIGNED => {
                let Some((word, negative)) = slots::number(value) else {
                    return Ok(false);
                };
                if mode == UNSIGNED && negative
                    || mode == SIGNED && !negative && word > i64::MAX as u64
                {
                    return Ok(false);
                }
                let encoded = if mode == SIGNED {
                    slots::zigzag(word as i64)
                } else {
                    word
                };
                write_varint(encoded, out);
            }
            HEX | UUID => {
                let uuid = mode == UUID;
                if (uuid && value.len() != 36)
                    || (!uuid
                        && (!value.len().is_multiple_of(2) || !(8..=128).contains(&value.len())))
                {
                    return Ok(false);
                }
                if !uuid {
                    out.push((value.len() / 2) as u8);
                }
                let mut hi = None;
                for (i, &ch) in value.iter().enumerate() {
                    if uuid && matches!(i, 8 | 13 | 18 | 23) {
                        if ch != b'-' {
                            return Ok(false);
                        }
                        continue;
                    }
                    let digit = match ch {
                        b'0'..=b'9' => ch - b'0',
                        b'a'..=b'f' => ch - b'a' + 10,
                        _ => return Ok(false),
                    };
                    if let Some(h) = hi.take() {
                        out.push(h << 4 | digit);
                    } else {
                        hi = Some(digit);
                    }
                }
            }
            _ => return Err(invalid()),
        }
    }
    Ok(true)
}

fn dictionary(values: Values<'_>, out: &mut Vec<u8>, bytes: usize) -> TelemetryResult<bool> {
    let mut entries = [None; MAX_CODES];
    let mut directory = [0u16; MAX_CODES];
    let mut count = 0;
    let end = out.len() + values.n;
    if end + 3 >= bytes {
        return Ok(false);
    }
    out.resize(end, 0);
    for (i, value) in values.enumerate() {
        let slot = membership_hash(value) as usize % MAX_CODES;
        let id = if let Some((previous, id)) = entries[slot] {
            if previous != value {
                return Ok(false);
            }
            id
        } else {
            let added = varint_length(value.len() as u64) + value.len();
            if out.len() + added + (count + 1) * 2 + 1 > bytes
                || out.len() - end > u16::MAX as usize
            {
                return Ok(false);
            }
            let id = count as u8;
            directory[count] = (out.len() - end) as u16;
            append_bytes(out, value)?;
            entries[slot] = Some((value, id));
            count += 1;
            id
        };
        out[1 + i] = id;
    }
    out[1..].rotate_left(end - 1);
    out.extend(directory[..count].iter().flat_map(|p| p.to_le_bytes()));
    out.push((count - 1) as u8);
    Ok(true)
}

struct ColumnReader<'a> {
    kind: Kind,
    prefix: &'a [u8],
    mode: u8,
    name: Option<u16>,
    values: &'a [u8],
    directory: &'a [u8],
    pos: usize,
}

impl<'a> ColumnReader<'a> {
    fn open(data: &'a [u8], at: &mut usize, declared: bool) -> TelemetryResult<Self> {
        let kind = match read_byte(data, at)? {
            0 => Kind::Item,
            1 => Kind::Text,
            2 => Kind::Field,
            3 => Kind::Integer,
            4 => Kind::Bits,
            5 => Kind::Binary,
            _ => return Err(invalid()),
        };
        let mut prefix = read_bytes(data, at)?;
        let name = if declared && prefix.first() == Some(&SHARED_NAME) {
            let mut end = 1;
            let id = read_usize(prefix, &mut end)?;
            prefix = &prefix[end..];
            Some(u16::try_from(id).map_err(|_| invalid())?)
        } else {
            None
        };
        let (&mode, mut values) = read_bytes(data, at)?.split_first().ok_or_else(invalid)?;
        let mut directory: &[u8] = &[];
        let mut pos = 0;
        match mode {
            DIRECT => (),
            DELTA if declared && kind == Kind::Field => (),
            CONSTANT if declared => {
                let mut end = 0;
                pos = read_usize(values, &mut end)?;
                if !(2..=MAX_FRAME).contains(&pos) {
                    return Err(invalid());
                }
                values = &values[end..];
            }
            DICTIONARY => {
                let (&last, body) = values.split_last().ok_or_else(invalid)?;
                let end = body
                    .len()
                    .checked_sub(2 * (last as usize + 1))
                    .ok_or_else(invalid)?;
                (values, directory) = body.split_at(end);
                for offset in directory.chunks_exact(2) {
                    if u16::from_le_bytes([offset[0], offset[1]]) as usize != pos {
                        return Err(invalid());
                    }
                    read_bytes(values, &mut pos)?;
                }
            }
            UNSIGNED..=UUID if matches!(kind, Kind::Field | Kind::Text) => (),
            NATIVE if matches!(kind, Kind::Integer | Kind::Bits | Kind::Binary) => (),
            _ => return Err(invalid()),
        }
        Ok(Self {
            kind,
            prefix,
            name,
            mode,
            values,
            directory,
            pos,
        })
    }

    fn restore(
        &mut self,
        out: &mut Output<'_>,
        contexts: Option<&Contexts>,
    ) -> TelemetryResult<()> {
        if let Some(id) = self.name {
            out.append(&[0x93])?;
            out.append(
                contexts
                    .ok_or_else(invalid)?
                    .part(id as usize, Part::Symbol)?,
            )?;
        }
        out.append(self.prefix)?;
        let mut buf = [0u8; 128];
        let data = self.values;
        let value = match self.mode {
            DIRECT => read_bytes(data, &mut self.pos)?,
            CONSTANT => {
                self.pos = self.pos.checked_sub(1).ok_or_else(invalid)?;
                data
            }
            NATIVE => {
                // Match the MessagePack producer's canonical integer and
                // byte-array representation, including exact floating bits.
                let mut writer = std::io::Cursor::new(&mut out.bytes[out.cursor..]);
                let word = read_varint(data, &mut self.pos)?;
                match self.kind {
                    Kind::Integer => {
                        rmp::encode::write_sint(&mut writer, slots::unzigzag(word))
                            .map_err(|_| invalid())?;
                    }
                    Kind::Bits => {
                        rmp::encode::write_uint(&mut writer, word).map_err(|_| invalid())?;
                    }
                    Kind::Binary => {
                        let n = u32::try_from(word).map_err(|_| invalid())?;
                        rmp::encode::write_array_len(&mut writer, n).map_err(|_| invalid())?;
                        for _ in 0..n {
                            let b = read_byte(data, &mut self.pos)?;
                            rmp::encode::write_uint(&mut writer, u64::from(b))
                                .map_err(|_| invalid())?;
                        }
                    }
                    _ => return Err(invalid()),
                }
                out.cursor += writer.position() as usize;
                return Ok(());
            }
            DICTIONARY => {
                let code = usize::from(read_byte(data, &mut self.pos)?) * 2;
                let offset = self.directory.get(code..code + 2).ok_or_else(invalid)?;
                let mut pos = u16::from_le_bytes([offset[0], offset[1]]) as usize;
                read_bytes(data, &mut pos)?
            }
            UNSIGNED | SIGNED | DELTA => {
                let word = if self.mode == DELTA {
                    // Slice off each consumed gap and reuse the cursor to hold
                    // the prior u32. No extra storage per open column.
                    let mut consumed = 0;
                    let gap = read_varint(data, &mut consumed)?;
                    let next = (self.pos as u64).checked_add(gap).ok_or_else(invalid)?;
                    self.pos = u32::try_from(next).map_err(|_| invalid())? as usize;
                    self.values = &data[consumed..];
                    next
                } else {
                    read_varint(data, &mut self.pos)?
                };
                let (mut n, negative) = if self.mode == SIGNED {
                    let signed = slots::unzigzag(word);
                    (signed.unsigned_abs(), signed < 0)
                } else {
                    (word, false)
                };
                let mut at = buf.len();
                loop {
                    at -= 1;
                    buf[at] = b'0' + (n % 10) as u8;
                    n /= 10;
                    if n == 0 {
                        break;
                    }
                }
                if negative {
                    at -= 1;
                    buf[at] = b'-';
                }
                &buf[at..]
            }
            HEX | UUID => {
                let uuid = self.mode == UUID;
                let n = if uuid {
                    16
                } else {
                    usize::from(read_byte(data, &mut self.pos)?)
                };
                if !(4..=64).contains(&n) {
                    return Err(invalid());
                }
                const DIGITS: &[u8] = b"0123456789abcdef";
                let mut at = 0;
                for i in 0..n {
                    if uuid && matches!(i, 4 | 6 | 8 | 10) {
                        buf[at] = b'-';
                        at += 1;
                    }
                    let byte = read_byte(data, &mut self.pos)?;
                    buf[at] = DIGITS[(byte >> 4) as usize];
                    buf[at + 1] = DIGITS[(byte & 15) as usize];
                    at += 2;
                }
                &buf[..at]
            }
            _ => return Err(invalid()),
        };
        match self.kind {
            Kind::Item | Kind::Integer | Kind::Bits | Kind::Binary => (),
            Kind::Text => {
                let mut length = [0u8; 5];
                let mut writer = std::io::Cursor::new(&mut length[..]);
                rmp::encode::write_str_len(&mut writer, value.len() as u32)
                    .map_err(|_| invalid())?;
                let n = writer.position() as usize;
                out.append(&length[..n])?;
            }
            Kind::Field => out.varint(value.len() as u64)?,
        }
        out.append(value)
    }
}

pub(super) fn restore(
    data: &[u8],
    at: &mut usize,
    contexts: Option<&Contexts>,
    typed: Option<&[u8]>,
    bytes: &mut [u8],
) -> TelemetryResult<()> {
    expand(data, at, contexts, typed, bytes, false)
}

pub(super) fn restore_fields(
    data: &[u8],
    at: &mut usize,
    typed: &[u8],
    bytes: &mut [u8],
    declared: bool,
) -> TelemetryResult<()> {
    expand(data, at, None, Some(typed), bytes, declared)
}

pub(super) fn restore_declared(
    data: &[u8],
    at: &mut usize,
    contexts: &Contexts,
    bytes: &mut [u8],
) -> TelemetryResult<()> {
    expand(data, at, Some(contexts), None, bytes, true)
}

fn expand(
    data: &[u8],
    at: &mut usize,
    contexts: Option<&Contexts>,
    typed: Option<&[u8]>,
    bytes: &mut [u8],
    declared: bool,
) -> TelemetryResult<()> {
    let layout = read_bytes(data, at)?;
    let n = read_usize(data, at)?;
    if n > MAX_COLUMNS {
        return Err(invalid());
    }
    let mut slots = [const { None }; MAX_COLUMNS];
    let columns = &mut slots[..n];
    for slot in columns.iter_mut() {
        *slot = Some(ColumnReader::open(data, at, declared)?);
    }
    let mut out = Output { bytes, cursor: 0 };
    let mut cursor = 0;
    while cursor < layout.len() {
        match read_usize(layout, &mut cursor)? {
            LITERAL => out.append(read_bytes(layout, &mut cursor)?)?,
            CONTEXT => {
                let id = read_usize(layout, &mut cursor)?;
                let entries = contexts.ok_or_else(invalid)?;
                let kind = entries.entries.get(id).ok_or_else(invalid)?.kind;
                if kind == Part::Schema || (!declared && kind == Part::Symbol) {
                    return Err(invalid());
                }
                out.append(entries.get(id).ok_or_else(invalid)?)?;
            }
            ALIAS => {
                let start = read_usize(layout, &mut cursor)?;
                let len = read_usize(layout, &mut cursor)?;
                metadata::restore_alias(typed.ok_or_else(invalid)?, start, len, &mut out)?;
            }
            DENSE_ROWS if declared && typed.is_none() => {
                let rows = read_usize(layout, &mut cursor)?;
                let head = read_bytes(layout, &mut cursor)?;
                let tail = read_bytes(layout, &mut cursor)?;
                require_consumed(layout, cursor)?;
                metadata::restore_rows(rows, head, tail, &mut out)?;
            }
            id => columns
                .get_mut(id - FIRST_COLUMN)
                .and_then(Option::as_mut)
                .ok_or_else(invalid)?
                .restore(&mut out, contexts)?,
        }
    }
    if out.cursor != out.bytes.len()
        || columns.iter().flatten().any(|c| match c.mode {
            DELTA => !c.values.is_empty(),
            CONSTANT => c.pos != 0,
            _ => c.pos != c.values.len(),
        })
    {
        return Err(invalid());
    }
    Ok(())
}

#[cfg(test)]
mod tests;
