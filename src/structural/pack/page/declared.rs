//! SLP4 stores the ordered values in the typed columns. The body lane keeps
//! only rows without declarations. Its seek directory is derived on read.
//! The same row and layout references drive compaction and restoration.

use super::*;
use metadata::{array, item, text, tuple};
use rmp::decode::read_int;

mod projection;
mod schema;
#[cfg(test)]
mod tests;

pub(super) const MAGIC: &[u8; 4] = b"SLP4";
pub(super) const SCRATCH: usize = size_of::<projection::Rows<'static>>() + 4096;

/// Validate the entire bounded table, including entries a selective scan may skip.
pub(super) fn validate(table: &Templates, contexts: &Contexts) -> TelemetryResult<()> {
    let mut seen = false;
    for (id, e) in contexts.entries.iter().enumerate() {
        match e.kind {
            Part::Schema => {
                let definition = schema::Schema::open(id, table, contexts)?;
                definition.visit(|_| Ok(()))?;
                seen = true;
            }
            Part::Symbol => {
                let mut data = contexts.part(id, Part::Symbol)?;
                text(&mut data)?;
                if !data.is_empty() {
                    return Err(invalid());
                }
            }
            _ => (),
        }
    }
    if !seen {
        return Err(invalid());
    }
    Ok(())
}

struct References {
    layouts: [u8; MAX_LOCAL],
    layout_count: usize,
    schemas: [u16; MAX_LOCAL],
    schema_count: usize,
}

impl References {
    fn new(index: &EmbeddedFrameIndex, schema_count: usize) -> TelemetryResult<Self> {
        let layout_count = (index.layout_count as usize)
            .checked_sub(1)
            .ok_or_else(invalid)?;
        if !(1..=MAX_LOCAL).contains(&layout_count)
            || !(1..=MAX_LOCAL).contains(&schema_count)
            || !(1..=MAX_ROWS).contains(&(index.record_count as usize))
        {
            return Err(invalid());
        }
        validate_body_layout(index, layout_count, index.record_count as usize)?;
        Ok(Self {
            layouts: [0; MAX_LOCAL],
            layout_count,
            schemas: [0; MAX_LOCAL],
            schema_count,
        })
    }

    fn layouts(&self) -> &[u8] {
        &self.layouts[..self.layout_count]
    }

    fn schemas(&self) -> &[u16] {
        &self.schemas[..self.schema_count]
    }

    fn open(wire: &[u8], at: &mut usize, index: &EmbeddedFrameIndex) -> TelemetryResult<Self> {
        let mut page = Self::new(index, read_usize(wire, at)?)?;
        for id in &mut page.layouts[..page.layout_count] {
            *id = read_byte(wire, at)?;
        }
        for id in &mut page.schemas[..page.schema_count] {
            *id = u16::try_from(read_usize(wire, at)?).map_err(|_| invalid())?;
        }
        Ok(page)
    }

    fn definitions(&self, table: &Templates, out: &mut Output<'_>) -> TelemetryResult<()> {
        let mut size = varint_length(self.layout_count as u64);
        for &id in self.layouts() {
            let entry = table.entries.get(id as usize).ok_or_else(invalid)?;
            size += (entry.end - entry.start) as usize;
        }
        out.varint(size as u64)?;
        out.varint(self.layout_count as u64)?;
        for &id in self.layouts() {
            let e = &table.entries[id as usize];
            out.append(&table.bytes[e.start as usize..e.end as usize])?;
        }
        Ok(())
    }

    fn typed_header(
        &self,
        table: &Templates,
        contexts: &Contexts,
        bytes: &mut [u8],
    ) -> TelemetryResult<usize> {
        let mut out = Output { bytes, cursor: 0 };
        out.append(&[0x96])?;
        schema::array_header(&mut out, self.schema_count)?;
        for &id in self.schemas() {
            let schema = schema::Schema::open(id as usize, table, contexts)?;
            if !self.layouts().contains(&schema.layout) {
                return Err(invalid());
            }
            schema.restore(&mut out)?;
        }
        Ok(out.cursor)
    }

    /// A row without a typed declaration still uses its original local layout.
    /// This includes the raw sentinel and inferred layouts sharing literals
    /// with a declared row. Never infer declaration presence from text.
    fn fallback<'a>(
        &self,
        table: &Templates,
        layout: Option<usize>,
        data: &'a [u8],
        pos: &mut usize,
    ) -> TelemetryResult<&'a [u8]> {
        let start = *pos;
        let slots = match layout {
            None => 1,
            Some(i) => table.layout(*self.layouts().get(i).ok_or_else(invalid)?)?.1,
        };
        for _ in 0..slots {
            read_bytes(data, pos)?;
        }
        Ok(&data[start..*pos])
    }
}

impl Builder {
    /// The ordinary page encoder already expands the typed lane. Share that
    /// buffer and use only fixed directories while checking message spelling.
    pub(super) fn declared_head(
        &mut self,
        frame: &IndexedIngestFrame,
        source: &[u8],
        table: &mut Templates,
        limit: usize,
    ) -> TelemetryResult<usize> {
        let index = &frame.index;
        let mut raw = self.typed.as_slice();
        tuple(&mut raw, 6)?;
        let mut page = References::new(index, array(&mut raw)?)?;
        let mut cursor = prefix(source, STRUCTURAL_BLOCK_MAGIC, index)?;
        let head = &source[..cursor];
        let defs = read_section(source, &mut cursor)?;
        let body = read_section(source, &mut cursor)?;
        let mut at = 0;
        if read_usize(defs, &mut at)? != page.layout_count {
            return Err(invalid());
        }
        for id in &mut page.layouts[..page.layout_count] {
            let (entry, count) = definition(defs, &mut at)?;
            *id = table
                .intern(entry, count, membership_hash(entry) as u32, limit)?
                .ok_or_else(invalid)?;
        }
        require_consumed(defs, at)?;
        for n in 0..page.schema_count {
            let id = schema::intern(
                &mut raw,
                table,
                page.layouts(),
                &mut self.contexts,
                self.limit / 2,
            )?;
            page.schemas[n] = u16::try_from(id).map_err(|_| invalid())?;
        }
        let mut rows = projection::Rows::open(raw, frame.record_count() as usize)?;
        let out = &mut self.encoded;
        out.clear();
        reserve_table(
            out,
            head.len() + page.layout_count + 2 * page.schema_count + body.len() + 32,
            self.limit,
        )?;
        out.extend_from_slice(MAGIC);
        append_bytes(out, head)?;
        write_varint(page.schema_count as u64, out);
        out.extend_from_slice(page.layouts());
        for &id in page.schemas() {
            write_varint(u64::from(id), out);
        }
        write_varint(body.len() as u64, out);
        let mark = out.len();
        out.extend_from_slice(&[0; 4]);
        let (lane, tail) = body.split_last_chunk::<4>().ok_or_else(invalid)?;
        let (values, directory) = lane
            .split_at_checked(u32::from_le_bytes(*tail) as usize)
            .ok_or_else(invalid)?;
        let mut point = 0;
        let count = index.record_count as usize;
        if read_usize(directory, &mut point)? != SEEK_CHECKPOINT_INTERVAL
            || read_usize(directory, &mut point)? != count.div_ceil(SEEK_CHECKPOINT_INTERVAL)
        {
            return Err(invalid());
        }
        let mut pos = 0;
        let mut previous = 0;
        for ordinal in 0..count {
            if ordinal.is_multiple_of(SEEK_CHECKPOINT_INTERVAL) {
                if read_usize(directory, &mut point)? != pos - previous {
                    return Err(invalid());
                }
                previous = pos;
            }
            let layout = body_template_id(index, ordinal, page.layout_count)?;
            if !rows.project(table, &self.contexts, &page, layout, |p, input| {
                projection::verify(p, input, read_bytes(values, &mut pos)?)
            })? {
                out.extend_from_slice(page.fallback(table, layout, values, &mut pos)?);
            }
        }
        require_consumed(directory, point)?;
        require_consumed(values, pos)?;
        rows.finish()?;
        let bytes = (out.len() - mark - 4) as u32;
        out[mark..mark + 4].copy_from_slice(&bytes.to_le_bytes());
        Ok(self.typed.len() - raw.len())
    }
}

pub(super) struct Head<'a> {
    page: References,
    fallback: &'a [u8],
    bodies: Range<usize>,
}

impl<'a> Head<'a> {
    pub(super) fn read(
        data: &'a [u8],
        at: &mut usize,
        table: &Templates,
        index: &EmbeddedFrameIndex,
        out: &mut Output<'_>,
    ) -> TelemetryResult<Self> {
        let page = References::open(data, at, index)?;
        page.definitions(table, out)?;
        let len = read_usize(data, at)?;
        if len > MAX_FRAME {
            return Err(invalid());
        }
        out.varint(len as u64)?;
        let bodies = out.cursor..out.cursor + len;
        out.cursor = bodies.end;
        let size = data.get(*at..*at + 4).ok_or_else(invalid)?;
        let n = u32::from_le_bytes(size.try_into().map_err(|_| invalid())?) as usize;
        *at += 4;
        if n > len || out.cursor > out.bytes.len() {
            return Err(invalid());
        }
        let fallback = data.get(*at..*at + n).ok_or_else(invalid)?;
        *at += n;
        Ok(Self {
            page,
            fallback,
            bodies,
        })
    }

    pub(super) fn expand(
        &self,
        table: &Templates,
        index: &EmbeddedFrameIndex,
        mut lane: TypedLane<'_>,
        start: &mut [u8],
    ) -> TelemetryResult<()> {
        let prefix = self.page.typed_header(table, lane.contexts, lane.typed)?;
        lane.restore(prefix)?;
        let count = index.record_count as usize;
        let mut rows = projection::Rows::open(&lane.typed[prefix..], count)?;
        let mut out = Output {
            bytes: start.get_mut(self.bodies.clone()).ok_or_else(invalid)?,
            cursor: 0,
        };
        let mut pos = 0;
        let mut points = [0; MAX_ROWS.div_ceil(SEEK_CHECKPOINT_INTERVAL)];
        for ordinal in 0..count {
            if ordinal.is_multiple_of(SEEK_CHECKPOINT_INTERVAL) {
                points[ordinal / SEEK_CHECKPOINT_INTERVAL] = out.cursor;
            }
            let layout = body_template_id(index, ordinal, self.page.layout_count)?;
            if !rows.project(table, lane.contexts, &self.page, layout, |p, input| {
                projection::restore(p, input, &mut out)
            })? {
                out.append(self.page.fallback(table, layout, self.fallback, &mut pos)?)?;
            }
        }
        rows.finish()?;
        require_consumed(self.fallback, pos)?;
        let points = &points[..count.div_ceil(SEEK_CHECKPOINT_INTERVAL)];
        let tail = seekable_directory(out.cursor, points, |word| out.varint(word))?;
        out.append(&tail)?;
        require_consumed(out.bytes, out.cursor)
    }
}
