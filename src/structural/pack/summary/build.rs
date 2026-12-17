//! Construct cells directly from the structural lanes already in publication
//! scratch. In a mixed frame the layout proofs can stand on their own if
//! the optional table of service, severity and scope values does not fit.
use super::super::page::metadata::{array, item, text, tuple};
use super::*;
use rmp::decode::read_int;

const VALUES: usize = 64;

fn utf8(bytes: &[u8]) -> TelemetryResult<&str> {
    std::str::from_utf8(bytes).map_err(|_| invalid())
}

struct Typed<'a> {
    scopes: [Option<&'a str>; VALUES],
    strings: [Option<&'a str>; VALUES],
    input: &'a [u8],
    present: bool,
}

impl<'a> Typed<'a> {
    fn open(mut input: &'a [u8], rows: usize) -> TelemetryResult<Self> {
        let mut scopes = [None; VALUES];
        let mut strings = [None; VALUES];
        let present = !input.is_empty();
        if present {
            tuple(&mut input, 6)?;
            // Bodies, attribute sets and resources stay borrowed.
            for _ in 0..3 {
                item(&mut input)?;
            }
            let n = array(&mut input)?;
            for scope in scopes.get_mut(..n).ok_or_else(invalid)? {
                tuple(&mut input, 5)?;
                *scope = Some(utf8(text(&mut input)?)?);
                for _ in 0..4 {
                    item(&mut input)?;
                }
            }
            let n = array(&mut input)?;
            for value in strings.get_mut(..n).ok_or_else(invalid)? {
                *value = Some(utf8(text(&mut input)?)?);
            }
            tuple(&mut input, rows)?;
        }
        Ok(Self {
            scopes,
            strings,
            input,
            present,
        })
    }

    fn next(&mut self) -> TelemetryResult<Dimensions<'a>> {
        let mut dims = Dimensions::default();
        if !self.present {
            return Ok(dims);
        }
        if self.input.first() == Some(&0xc0) {
            self.input = &self.input[1..];
            return Ok(dims);
        }
        // PackedLogMetadataRow, preserving scope id zero and the empty-string sentinel.
        tuple(&mut self.input, 14)?;
        for _ in 0..4 {
            item(&mut self.input)?;
        }
        let scope: u32 = read_int(&mut self.input).map_err(|_| invalid())?;
        let name = self
            .scopes
            .get(scope as usize)
            .copied()
            .flatten()
            .ok_or_else(invalid)?;
        dims.scope = (!name.is_empty()).then_some(name);
        item(&mut self.input)?;
        let severity: u32 = read_int(&mut self.input).map_err(|_| invalid())?;
        if severity != EMPTY_STRING_ID {
            let value = self
                .strings
                .get((severity - STRING_DICTIONARY_ID_BASE) as usize)
                .copied()
                .flatten()
                .ok_or_else(invalid)?;
            dims.severity = (!value.is_empty()).then_some(value);
        }
        for _ in 0..7 {
            item(&mut self.input)?;
        }
        Ok(dims)
    }
}

const KEYS: [&str; 3] = [
    SERVICE,
    "attr.loki.metadata.severity_text",
    "attr.loki.metadata.scope_name",
];

struct Fields<'a> {
    columns: [usize; KEYS.len()],
    count: usize,
    values: [[Option<&'a str>; VALUES]; KEYS.len()],
    bytes: &'a [u8],
    at: usize,
}

// The publication writer owns these validated lanes. Skip the existing seek
// directory without materializing a second checkpoint vector.
fn payload(bytes: &[u8]) -> TelemetryResult<&[u8]> {
    let (lane, length) = bytes.split_last_chunk::<4>().ok_or_else(invalid)?;
    lane.get(..u32::from_le_bytes(*length) as usize)
        .ok_or_else(invalid)
}

impl<'a> Fields<'a> {
    fn open(tables: &'a [u8], lane: &'a [u8]) -> TelemetryResult<Self> {
        let mut fields = Self {
            columns: [usize::MAX; KEYS.len()],
            count: 0,
            values: [[None; VALUES]; KEYS.len()],
            bytes: payload(lane)?,
            at: 0,
        };
        let mut pos = 0;
        fields.count = read_usize(tables, &mut pos)?;
        for id in 0..fields.count {
            let key = read_bytes(tables, &mut pos)?;
            let n = read_usize(tables, &mut pos)?;
            if let Some(k) = KEYS.iter().position(|s| s.as_bytes() == key) {
                if fields.columns[k] != usize::MAX {
                    return Err(invalid());
                }
                fields.columns[k] = id;
                for value in fields.values[k].get_mut(..n).ok_or_else(invalid)? {
                    *value = Some(utf8(read_bytes(tables, &mut pos)?)?);
                }
            } else {
                for _ in 0..n {
                    read_bytes(tables, &mut pos)?;
                }
            }
        }
        require_consumed(tables, pos)?;
        Ok(fields)
    }

    fn apply(&mut self, dims: &mut Dimensions<'a>) -> TelemetryResult<()> {
        if self.columns == [usize::MAX; KEYS.len()] {
            return Ok(());
        }
        let mut seen = [false; KEYS.len()];
        for _ in 0..read_usize(self.bytes, &mut self.at)? {
            let id = read_usize(self.bytes, &mut self.at)?;
            if id >= self.count {
                return Err(invalid());
            }
            let k = self.columns.iter().position(|&i| i == id);
            let value = match read_byte(self.bytes, &mut self.at)? {
                DIRECT_ATTRIBUTE_VALUE => {
                    let raw = read_bytes(self.bytes, &mut self.at)?;
                    if k.is_none() {
                        continue;
                    }
                    utf8(raw)?
                }
                DICTIONARY_ATTRIBUTE_VALUE => {
                    let code = read_usize(self.bytes, &mut self.at)?;
                    let Some(k) = k else { continue };
                    self.values[k]
                        .get(code)
                        .copied()
                        .flatten()
                        .ok_or_else(invalid)?
                }
                _ => return Err(invalid()),
            };
            let k = k.ok_or_else(invalid)?;
            if seen[k] {
                // Exact field matching accepts any value. A duplicate service
                // therefore cannot be represented as a scalar dimension.
                if k == 0 {
                    return Err(invalid());
                }
                continue;
            }
            seen[k] = true;
            match k {
                0 => dims.service = Some(value),
                1 => dims.severity = Some(value),
                _ => dims.scope = Some(value),
            }
        }
        Ok(())
    }
}

fn put_dimension(out: &mut Output<'_>, value: Option<&str>) -> TelemetryResult<()> {
    if let Some(s) = value {
        out.varint(s.len() as u64 + 1)?;
        out.append(s.as_bytes())
    } else {
        out.append(&[0])
    }
}

fn write_cells(
    out: &mut Output<'_>,
    index: &EmbeddedFrameIndex,
    tables: &[u8],
    lane: &[u8],
    typed: Option<&[u8]>,
) -> TelemetryResult<()> {
    let mut fields = Fields::open(tables, lane)?;
    let mut metadata = Typed::open(typed.ok_or_else(invalid)?, index.record_count as usize)?;
    let mut cells = [Cell::default(); CELLS];
    let mut n = 0;
    for ordinal in 0..index.record_count {
        let mut dims = metadata.next()?;
        fields.apply(&mut dims)?;
        let layout = packed_id(&index.layout_ids, ordinal) as u8;
        if let Some(cell) = cells[..n]
            .iter_mut()
            .find(|c| c.layout == layout && c.dims == dims)
        {
            cell.rows += 1;
        } else {
            *cells.get_mut(n).ok_or_else(invalid)? = Cell {
                layout,
                dims,
                rows: 1,
            };
            n += 1;
        }
    }
    if !metadata.input.is_empty() {
        return Err(invalid());
    }
    out.append(&[n as u8])?;
    for cell in &cells[..n] {
        out.append(&[cell.layout])?;
        out.varint(u64::from(cell.rows))?;
        put_dimension(out, cell.dims.service)?;
        put_dimension(out, cell.dims.severity)?;
        put_dimension(out, cell.dims.scope)?;
    }
    Ok(())
}

impl Packer {
    pub(crate) fn write_summary(
        &self,
        frame: &IndexedIngestFrame,
        source: &[u8],
        destination: &mut [u8],
    ) -> TelemetryResult<usize> {
        let index = frame.index.as_ref();
        let rows = frame.record_count() as usize;
        let mut pos = prefix(source, STRUCTURAL_BLOCK_MAGIC, index)?;
        let definitions = read_section(source, &mut pos)?;
        let bodies = payload(read_section(source, &mut pos)?)?;
        let tables = read_section(source, &mut pos)?;
        let lane = read_section(source, &mut pos)?;
        let typed = if read_section(source, &mut pos)?.is_empty() {
            Some(&[][..])
        } else {
            self.pages
                .as_deref()
                .and_then(page::Builder::summary_metadata)
        };
        let mut at = 0;
        let count = read_usize(definitions, &mut at)?;
        validate_body_layout(index, count, rows)?;
        if !(1..LAYOUTS).contains(&count) || rows > MAX_ROWS {
            return Err(invalid());
        }
        let mut shapes = [Shape::default(); LAYOUTS];
        for shape in &mut shapes[..count] {
            let (literals, slots) = definition(definitions, &mut at)?;
            *shape = Shape {
                literals,
                slots: slots as u8,
                flags: DIGITS | TOKEN,
            };
        }
        require_consumed(definitions, at)?;
        let mut mixed = false;
        let mut words = words::Words::new();
        let mut cursor = 0;
        for ordinal in 0..rows {
            let Some(layout) = body_template_id(index, ordinal, count)? else {
                mixed = true;
                words.add(read_bytes(bodies, &mut cursor)?)?;
                continue;
            };
            let shape = &mut shapes[layout];
            for _ in 0..shape.slots {
                let raw = read_bytes(bodies, &mut cursor)?;
                if raw.is_empty() || !raw.iter().all(u8::is_ascii_digit) {
                    shape.flags &= !DIGITS;
                }
                if !raw.iter().any(u8::is_ascii_digit) || !raw.iter().all(u8::is_ascii_alphanumeric)
                {
                    shape.flags &= !TOKEN;
                    words.add(raw)?;
                }
            }
        }
        require_consumed(bodies, cursor)?;
        if !mixed && count > LEGACY_TEMPLATES {
            return Err(invalid());
        }
        let mut out = Output {
            bytes: destination,
            cursor: 0,
        };
        out.append(&[count as u8 | if mixed { MIXED } else { 0 }])?;
        for shape in &shapes[..count] {
            let tag = membership_hash(shape.literals) as u32;
            let shared = self.templates.entries.iter().position(|e| {
                e.tag == tag
                    && self.templates.bytes[e.start as usize..e.end as usize] == *shape.literals
            });
            if let Some(id) = shared {
                out.append(&[shape.flags | SHARED, id as u8])?;
            } else {
                out.append(&[shape.flags])?;
                out.append(shape.literals)?;
            }
        }
        if mixed {
            words.write(&mut out)?;
        }
        let start = out.cursor;
        if let Err(error) = write_cells(&mut out, index, tables, lane, typed) {
            if !mixed {
                return Err(error);
            }
            // Omit all dimensions together. Absence of a table does not
            // mean that fields were null or that a service is absent.
            out.cursor = start;
            counts::write(&mut out, index, &shapes[..count], bodies)?;
        }
        Ok(out.cursor)
    }
}
