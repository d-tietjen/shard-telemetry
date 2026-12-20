//! Borrow the current MessagePack lane. The original array headers, field
//! order, type tags, key indices, nested values and row references survive
//! byte for byte. An unfamiliar shape just declines optional compaction.

use super::*;
use columns::{Columns, Kind};
use rmp::Marker;
use rmp::decode::{read_array_len, read_int, read_map_len, read_str_from_slice};

pub(in crate::structural::pack) fn array(input: &mut &[u8]) -> TelemetryResult<usize> {
    let n = read_array_len(input).map_err(|_| invalid())? as usize;
    if n > input.len() {
        return Err(invalid());
    }
    Ok(n)
}

pub(in crate::structural::pack) fn tuple(input: &mut &[u8], n: usize) -> TelemetryResult<()> {
    if array(input)? == n {
        Ok(())
    } else {
        Err(invalid())
    }
}

pub(in crate::structural::pack) fn text<'a>(input: &mut &'a [u8]) -> TelemetryResult<&'a [u8]> {
    let (value, remaining) = read_str_from_slice(*input).map_err(|_| invalid())?;
    *input = remaining;
    Ok(value.as_bytes())
}

// Skip one borrowed MessagePack item. Count pending children rather than
// recursing or allocating from an embedded container length.
pub(in crate::structural::pack) fn item<'a>(input: &mut &'a [u8]) -> TelemetryResult<&'a [u8]> {
    let start = *input;
    let mut pending = 1;
    while pending > 0 {
        pending -= 1;
        let first = *input.first().ok_or_else(invalid)?;
        use Marker::*;
        let len = match Marker::from_u8(first) {
            FixPos(_) | FixNeg(_) | Null | False | True => 1,
            U8 | I8 => 2,
            U16 | I16 => 3,
            U32 | I32 | F32 => 5,
            U64 | I64 | F64 => 9,
            FixStr(_) | Str8 | Str16 | Str32 => {
                text(input)?;
                0
            }
            Bin8 | Bin16 | Bin32 => {
                rmp::decode::read_bin_len(input).map_err(|_| invalid())? as usize
            }
            FixArray(_) | Array16 | Array32 => {
                pending += array(input)?;
                0
            }
            FixMap(_) | Map16 | Map32 => {
                let n = read_map_len(input).map_err(|_| invalid())? as usize;
                pending += n.checked_mul(2).ok_or_else(invalid)?;
                0
            }
            _ => return Err(invalid()),
        };
        *input = input.get(len..).ok_or_else(invalid)?;
        if pending > input.len() {
            return Err(invalid());
        }
    }
    Ok(&start[..start.len() - input.len()])
}

const SLOTS: usize = 1024;
const PROJECTION: usize = 512;

struct Reference {
    tag: u32,
    next: u32,
    position: u32,
    length: u32,
}

pub(super) struct Aliases {
    heads: [u32; SLOTS],
    entries: Vec<Reference>,
    limit: usize,
}

impl Default for Aliases {
    fn default() -> Self {
        Self {
            heads: [0; SLOTS],
            entries: Vec::new(),
            limit: 0,
        }
    }
}

impl Aliases {
    pub(super) fn reset(&mut self, bytes: usize) {
        self.entries.clear();
        self.heads.fill(0);
        self.limit = bytes / size_of::<Reference>();
    }

    fn remember(&mut self, value: &[u8], offset: usize, length: usize, rendered: bool) {
        let n = self.entries.len() + 1;
        if value.is_empty() || reserve_table(&mut self.entries, n, self.limit).is_err() {
            return;
        }
        let tag = membership_hash(value) as u32;
        let head = &mut self.heads[tag as usize % SLOTS];
        self.entries.push(Reference {
            tag,
            next: *head,
            position: (2 * offset + usize::from(rendered)) as u32,
            length: length as u32,
        });
        *head = n as u32;
    }

    fn field(
        &self,
        columns: &mut Columns,
        typed: &[u8],
        key: usize,
        value: &[u8],
    ) -> TelemetryResult<()> {
        let tag = membership_hash(value) as u32;
        let mut next = self.heads[tag as usize % SLOTS];
        // Bound work on adversarial collisions. A miss always keeps the
        // literal value. Equality of the rendering alone permits sharing.
        for _ in 0..16 {
            if next == 0 {
                break;
            }
            let entry = &self.entries[next as usize - 1];
            next = entry.next;
            if entry.tag != tag {
                continue;
            }
            let position = entry.position as usize;
            let start = position >> 1;
            let len = entry.length as usize;
            let raw = typed.get(start..start + len).ok_or_else(invalid)?;
            let mut buf = [0; PROJECTION];
            let projected = if position & 1 == 0 {
                Some(raw)
            } else {
                project(raw, &mut buf)
            };
            if projected == Some(value) {
                return columns.alias(position, len);
            }
        }
        columns.cell(Kind::Field, key as u64, &[], value)
    }
}

pub(super) fn restore_alias(
    typed: &[u8],
    position: usize,
    len: usize,
    out: &mut Output<'_>,
) -> TelemetryResult<()> {
    let start = position >> 1;
    let raw = typed
        .get(start..start.checked_add(len).ok_or_else(invalid)?)
        .ok_or_else(invalid)?;
    let mut buf = [0; PROJECTION];
    let value = if position & 1 == 0 {
        raw
    } else {
        project(raw, &mut buf).ok_or_else(invalid)?
    };
    out.varint(value.len() as u64)?;
    out.append(value)
}

// Match the public OTLP searchable rendering, but use it only if verified
// against the actual searchable field. Oversized projections stay literals.
fn project<'a>(mut input: &[u8], buffer: &'a mut [u8]) -> Option<&'a [u8]> {
    let mut writer = std::io::Cursor::new(&mut *buffer);
    render(&mut input, &mut writer, 0).ok()?;
    let end = writer.position() as usize;
    input.is_empty().then_some(&buffer[..end])
}

fn render(
    input: &mut &[u8],
    out: &mut std::io::Cursor<&mut [u8]>,
    depth: usize,
) -> TelemetryResult<()> {
    use std::io::Write;
    if depth > 16 {
        return Err(invalid());
    }
    if let Some(rest) = input.strip_prefix(&[0xc0]) {
        *input = rest;
        return out.write_all(b"null").map_err(|_| invalid());
    }
    if let Some(rest) = input.strip_prefix(b"\xa5Empty") {
        *input = rest;
        return out.write_all(b"null").map_err(|_| invalid());
    }
    if read_map_len(input).map_err(|_| invalid())? != 1 {
        return Err(invalid());
    }
    let tag = text(input)?;
    match tag {
        b"String" => out.write_all(text(input)?),
        b"Integer" => write!(out, "{}", read_int::<i64, _>(input).map_err(|_| invalid())?),
        b"Boolean" => write!(
            out,
            "{}",
            rmp::decode::read_bool(input).map_err(|_| invalid())?
        ),
        b"DoubleBits" => write!(
            out,
            "{}",
            f64::from_bits(read_int(input).map_err(|_| invalid())?)
        ),
        b"Bytes" => {
            for _ in 0..array(input)? {
                let byte = read_int::<u8, _>(input).map_err(|_| invalid())?;
                write!(out, "{byte:02x}").map_err(|_| invalid())?;
            }
            Ok(())
        }
        b"Array" | b"Map" => {
            let map = tag == b"Map";
            out.write_all(if map { b"{" } else { b"[" })
                .map_err(|_| invalid())?;
            for i in 0..array(input)? {
                if i != 0 {
                    out.write_all(b",").map_err(|_| invalid())?;
                }
                if map {
                    tuple(input, 3)?;
                    out.write_all(text(input)?).map_err(|_| invalid())?;
                    item(input)?;
                    out.write_all(b"=").map_err(|_| invalid())?;
                }
                render(input, out, depth + 1)?;
            }
            out.write_all(if map { b"}" } else { b"]" })
        }
        _ => return Err(invalid()),
    }
    .map_err(|_| invalid())
}

struct Typed<'a> {
    raw: &'a [u8],
    input: &'a [u8],
    mark: usize,
}

impl<'a> Typed<'a> {
    fn new(raw: &'a [u8]) -> Self {
        Self {
            raw,
            input: raw,
            mark: 0,
        }
    }

    fn at(&self) -> usize {
        self.raw.len() - self.input.len()
    }

    fn literal(&mut self, columns: &mut Columns) -> TelemetryResult<()> {
        columns.literal(&self.raw[self.mark..self.at()])?;
        self.mark = self.at();
        Ok(())
    }

    fn attributes(
        &mut self,
        mut columns: Option<&mut Columns>,
        mut aliases: Option<&mut Aliases>,
    ) -> TelemetryResult<()> {
        for _ in 0..array(&mut self.input)? {
            let start = self.at();
            if let Some(plan) = columns.as_deref_mut() {
                self.literal(plan)?;
            }
            tuple(&mut self.input, 3)?;
            text(&mut self.input)?;
            read_int::<i32, _>(&mut self.input).map_err(|_| invalid())?;
            let attr = self.at();
            let (kind, value, prefix_end) = if self.input.first() == Some(&0x81) {
                self.input = &self.input[1..];
                let tag = text(&mut self.input)?;
                let end = self.at();
                if tag == b"String" {
                    let value = text(&mut self.input)?;
                    if let Some(map) = aliases.as_deref_mut() {
                        map.remember(value, self.at() - value.len(), value.len(), false);
                    }
                    (Kind::Text, value, end)
                } else {
                    let kind = match tag {
                        b"Integer" | b"StringTableIndex" => Kind::Integer,
                        b"DoubleBits" => Kind::Bits,
                        b"Bytes" => Kind::Binary,
                        _ => Kind::Item,
                    };
                    (kind, item(&mut self.input)?, end)
                }
            } else {
                // A missing AnyValue and an explicit Empty carry different
                // raw tags. Both keep their own zero-width logical column.
                item(&mut self.input)?;
                (Kind::Item, &[][..], self.at())
            };
            if kind != Kind::Text
                && let Some(map) = aliases.as_deref_mut()
            {
                let raw = &self.raw[attr..self.at()];
                let mut buf = [0; PROJECTION];
                if let Some(rendered) = project(raw, &mut buf) {
                    map.remember(rendered, attr, raw.len(), true);
                }
            }
            if let Some(plan) = columns.as_deref_mut() {
                let prefix = &self.raw[start..prefix_end];
                plan.cell(kind, membership_hash(prefix), prefix, value)?;
                self.mark = self.at();
            }
        }
        Ok(())
    }

    fn context(
        &mut self,
        scope: bool,
        columns: Option<&mut Columns>,
        mut aliases: Option<&mut Aliases>,
    ) -> TelemetryResult<()> {
        if scope {
            tuple(&mut self.input, 5)?;
            for _ in 0..2 {
                let value = text(&mut self.input)?;
                if let Some(map) = aliases.as_deref_mut() {
                    map.remember(value, self.at() - value.len(), value.len(), false);
                }
            }
        } else {
            tuple(&mut self.input, 4)?;
        }
        self.attributes(columns, aliases)?;
        for _ in 0..if scope { 2 } else { 3 } {
            item(&mut self.input)?;
        }
        Ok(())
    }
}

/// The cached context values are independently transposed by key and type
/// once for the complete pack. References never escape this query index.
pub(super) fn context_columns(
    raw: &[u8],
    scope: bool,
    columns: &mut Columns,
) -> TelemetryResult<()> {
    let mut reader = Typed::new(raw);
    reader.context(scope, Some(columns), None)?;
    if !reader.input.is_empty() {
        return Err(invalid());
    }
    reader.literal(columns)
}

// Pack one copy of the common row only when every other byte is
// identical. This also checks the precise MessagePack integer spelling.
fn dense_rows(input: &[u8], rows: usize) -> Option<(&[u8], &[u8])> {
    if !(4..=MAX_ROWS).contains(&rows) {
        return None;
    }
    let mut rest = input;
    let row = item(&mut rest).ok()?;
    let mut cells = row;
    tuple(&mut cells, 14).ok()?;
    item(&mut cells).ok()?;
    item(&mut cells).ok()?;
    let head = &row[..row.len() - cells.len()];
    let tail = cells.strip_prefix(&[0])?;
    for i in 1..rows {
        let mut bytes = [0; 3];
        rest = rest
            .strip_prefix(head)?
            .strip_prefix(set_id(i, &mut bytes).ok()?)?
            .strip_prefix(tail)?;
    }
    rest.is_empty().then_some((head, tail))
}

// A frame has at most 8,192 rows. Its largest set ID fits MessagePack uint16.
fn set_id(i: usize, bytes: &mut [u8; 3]) -> TelemetryResult<&[u8]> {
    let mut writer = std::io::Cursor::new(&mut bytes[..]);
    rmp::encode::write_uint(&mut writer, i as u64).map_err(|_| invalid())?;
    let n = writer.position() as usize;
    Ok(&bytes[..n])
}

pub(super) fn restore_rows(
    rows: usize,
    head: &[u8],
    tail: &[u8],
    out: &mut Output<'_>,
) -> TelemetryResult<()> {
    if !(4..=MAX_ROWS).contains(&rows) || head.len() < 3 || tail.len() < 11 {
        return Err(invalid());
    }
    for i in 0..rows {
        out.append(head)?;
        out.append(set_id(i, &mut [0; 3])?)?;
        out.append(tail)?;
    }
    Ok(())
}

pub(super) fn transpose(
    raw: &[u8],
    rows: usize,
    contexts: &mut Contexts,
    limit: usize,
    columns: &mut Columns,
    aliases: &mut Aliases,
    offset: usize,
) -> TelemetryResult<()> {
    if raw.is_empty() {
        return Ok(());
    }
    let mut reader = Typed::new(raw);
    if offset == 0 {
        tuple(&mut reader.input, 6)?;
        for _ in 0..array(&mut reader.input)? {
            item(&mut reader.input)?;
        }
    } else {
        // The declaration supplied the typed header. Retain absolute
        // source offsets for field aliases into the reconstructed lane.
        reader.input = raw.get(offset..).ok_or_else(invalid)?;
        reader.mark = offset;
    }
    let sets = array(&mut reader.input)?;
    for _ in 0..sets {
        reader.attributes(Some(columns), Some(aliases))?;
    }
    for scope in [false, true] {
        for _ in 0..array(&mut reader.input)? {
            reader.literal(columns)?;
            let start = reader.at();
            reader.context(scope, None, Some(aliases))?;
            let data = &raw[start..reader.at()];
            let kind = if scope { Part::Scope } else { Part::Resource };
            if let Some(id) = contexts.intern(data, kind, limit)? {
                columns.context(id)?;
            } else {
                context_columns(data, scope, columns)?;
            }
            reader.mark = reader.at();
        }
    }
    for _ in 0..array(&mut reader.input)? {
        let start = reader.at();
        let value = text(&mut reader.input)?;
        aliases.remember(value, reader.at() - value.len(), value.len(), false);
        if offset != 0
            && let Some(id) = contexts.intern(&raw[start..reader.at()], Part::Symbol, limit)?
        {
            columns.literal(&raw[reader.mark..start])?;
            columns.context(id)?;
            reader.mark = reader.at();
        }
    }
    if array(&mut reader.input)? != rows {
        return Err(invalid());
    }
    if offset != 0
        && sets == rows
        && let Some((head, tail)) = dense_rows(reader.input, rows)
    {
        reader.literal(columns)?;
        return columns.dense_rows(rows, head, tail);
    }
    // Preserve nulls, repeated sets and varying correlation flags verbatim.
    columns.literal(&raw[reader.mark..])
}

// Both the local dictionary and the direct lane contribute to each physical
// field column. Preserve the original dictionary IDs and seek checkpoints.
pub(super) fn fields(
    data: &[u8],
    rows: usize,
    typed: &[u8],
    columns: &mut Columns,
    aliases: &Aliases,
) -> TelemetryResult<()> {
    let mut cursor = 0;
    let tables = read_section(data, &mut cursor)?;
    let table_start = cursor - tables.len();
    let fields = read_section(data, &mut cursor)?;
    require_consumed(data, cursor)?;
    let mut at = 0;
    let mut mark = 0;
    let keys = read_usize(tables, &mut at)?;
    for key in 0..keys {
        read_bytes(tables, &mut at)?;
        for _ in 0..read_usize(tables, &mut at)? {
            let before = table_start + at;
            columns.literal(&data[mark..before])?;
            aliases.field(columns, typed, key, read_bytes(tables, &mut at)?)?;
            mark = table_start + at;
        }
    }
    require_consumed(tables, at)?;
    let base = data.len() - fields.len();
    let lane = decode_seekable_record_lane(fields, rows)?;
    let mut at = 0;
    for row in 0..rows {
        validate_checkpoint_cursor(&lane, row, at)?;
        for _ in 0..read_usize(lane.payload, &mut at)? {
            let key = read_usize(lane.payload, &mut at)?;
            if key >= keys {
                return Err(invalid());
            }
            match read_byte(lane.payload, &mut at)? {
                DIRECT_ATTRIBUTE_VALUE => {
                    columns.literal(&data[mark..base + at])?;
                    aliases.field(columns, typed, key, read_bytes(lane.payload, &mut at)?)?;
                    mark = base + at;
                }
                DICTIONARY_ATTRIBUTE_VALUE => {
                    read_usize(lane.payload, &mut at)?;
                }
                _ => return Err(invalid()),
            }
        }
    }
    require_consumed(lane.payload, at)?;
    columns.literal(&data[mark..])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inferred_row_ids_require_an_exact_consecutive_messagepack_sequence() {
        let mut raw = Vec::new();
        let count = 513;
        for i in 0..count {
            let mut cells = [0_u32; 14];
            cells[1] = 2;
            cells[2] = i as u32;
            rmp_serde::encode::write(&mut raw, &cells).expect("row");
        }
        let (head, tail) = dense_rows(&raw, count).expect("dense");
        let mut plan = Columns::default();
        plan.reset(1 << 16);
        plan.dense_rows(count, head, tail).expect("row pattern");
        let mut page = Vec::new();
        plan.encode_typed(&mut page, Some(&Contexts::default()))
            .expect("encode");
        assert!(page.len() < 32);
        let mut restored = vec![0; raw.len()];
        let mut at = 0;
        columns::restore_declared(&page, &mut at, &Contexts::default(), &mut restored)
            .expect("rebuild");
        assert_eq!(at, page.len());
        assert_eq!(restored, raw);
        assert!(columns::restore(&page, &mut 0, None, None, &mut restored).is_err());
        assert!(
            columns::restore_declared(&page, &mut 0, &Contexts::default(), &mut restored[1..],)
                .is_err()
        );
        assert!(dense_rows(&raw, count - 1).is_none());
        // A noncanonical zero, duplicate set, missing row or changed flag
        // must keep the original bytes, even when the row count matches.
        let id = head.len();
        let second = head.len() + 1 + tail.len();
        for (at, byte) in [
            (id, 0xcc),
            (second + id, 0),
            (second, 0xc0),
            (raw.len() - 1, 1),
        ] {
            let mut different = raw.clone();
            different[at] = byte;
            assert!(dense_rows(&different, count).is_none());
        }
    }

    #[test]
    fn reversible_fields_store_only_references_and_keep_distinct_spellings_literal() {
        let attributes = [
            TelemetryAttribute::new(
                "client.request.id",
                TelemetryValue::String("payment-007".into()),
            ),
            TelemetryAttribute::new("client.request.status", TelemetryValue::Integer(42)),
            TelemetryAttribute::new("client.request.closed", TelemetryValue::Boolean(true)),
            TelemetryAttribute::new(
                "client.request.digest",
                TelemetryValue::Bytes(vec![0, 255].into()),
            ),
            TelemetryAttribute::new(
                "client.request.items",
                TelemetryValue::Array(Arc::new(vec![
                    TelemetryValue::String("x".into()),
                    TelemetryValue::Integer(-7),
                ])),
            ),
        ];
        let source = rmp_serde::to_vec(&attributes).expect("attributes");
        let mut aliases = Aliases::default();
        aliases.reset(source.len());
        Typed::new(&source)
            .attributes(None, Some(&mut aliases))
            .expect("projection");
        let mut plan = Columns::default();
        let mut encoded = Vec::new();
        for (values, count) in [
            (&["payment-007", "42", "true", "00ff", "[x,-7]"][..], 0),
            (&["payment-7", "0042", "TRUE", "00FF", "[x, -7]"][..], 5),
        ] {
            let mut expected = Vec::new();
            plan.reset(4096);
            for (key, text) in values.iter().enumerate() {
                aliases
                    .field(&mut plan, &source, key, text.as_bytes())
                    .expect("field");
                append_bytes(&mut expected, text.as_bytes()).expect("text");
            }
            encoded.clear();
            plan.encode(&mut encoded).expect("columns");
            let mut at = 0;
            read_bytes(&encoded, &mut at).expect("layout");
            assert_eq!(
                read_usize(&encoded, &mut at).expect("physical field columns"),
                count
            );
            let mut restored = vec![0; expected.len()];
            columns::restore(&encoded, &mut 0, None, Some(&source), &mut restored)
                .expect("resolve");
            assert_eq!(restored, expected);
        }
    }
}
