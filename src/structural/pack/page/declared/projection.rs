//! Follow the existing row → attribute set reference. A declared row carries
//! no second copy of its message arguments and no per-slot presence map.

use super::*;
use schema::{Parameter, Schema};
use std::fmt::{self, Write};

// Dense for typical frames, at most seven intervening sets for the largest
// frame. This replaces the column codec's temporary stack while projecting.
const ANCHORS: usize = 1024;

/// A bounded directory of borrowed attribute sets. Values are never cloned.
pub(super) struct Rows<'a> {
    sets: &'a [u8],
    offsets: [u32; ANCHORS],
    stride: usize,
    count: usize,
    input: &'a [u8],
}

impl<'a> Rows<'a> {
    pub(super) fn open(mut input: &'a [u8], rows: usize) -> TelemetryResult<Self> {
        let count = array(&mut input)?;
        if count > rows || rows > MAX_ROWS {
            return Err(invalid());
        }
        let sets = input;
        let stride = count.div_ceil(ANCHORS).max(1);
        let mut offsets = [0; ANCHORS];
        for i in 0..count {
            if i.is_multiple_of(stride) {
                offsets[i / stride] = (sets.len() - input.len()) as u32;
            }
            item(&mut input)?;
        }
        // Resources, scopes and strings are independent from message rendering.
        for _ in 0..3 {
            item(&mut input)?;
        }
        tuple(&mut input, rows)?;
        Ok(Self {
            sets,
            offsets,
            count,
            stride,
            input,
        })
    }

    fn next(&mut self) -> TelemetryResult<Option<(usize, &'a [u8])>> {
        if let Some(rest) = self.input.strip_prefix(&[0xc0]) {
            self.input = rest;
            return Ok(None);
        }
        tuple(&mut self.input, 14)?;
        item(&mut self.input)?;
        let body: u32 = read_int(&mut self.input).map_err(|_| invalid())?;
        let set: u32 = read_int(&mut self.input).map_err(|_| invalid())?;
        for _ in 0..10 {
            item(&mut self.input)?;
        }
        let event: u32 = read_int(&mut self.input).map_err(|_| invalid())?;
        let set = set as usize;
        if set >= self.count {
            return Err(invalid());
        }
        if body < LOG_BODY_DICTIONARY_ID_BASE {
            return Ok(None);
        }
        if event == EMPTY_STRING_ID {
            return Err(invalid());
        }
        let mut attributes = &self.sets[self.offsets[set / self.stride] as usize..];
        for _ in 0..set % self.stride {
            item(&mut attributes)?;
        }
        Ok(Some((
            (body - LOG_BODY_DICTIONARY_ID_BASE) as usize,
            attributes,
        )))
    }

    pub(super) fn finish(&self) -> TelemetryResult<()> {
        if !self.input.is_empty() {
            return Err(invalid());
        }
        Ok(())
    }

    /// Verify a rendered argument against its exact original spelling on
    /// write. On read the same formatter targets only the bounded body lane.
    pub(super) fn project(
        &mut self,
        table: &Templates,
        contexts: &Contexts,
        page: &References,
        layout: Option<usize>,
        mut emit: impl FnMut(Parameter<'_>, &mut &[u8]) -> TelemetryResult<()>,
    ) -> TelemetryResult<bool> {
        let Some((body, mut attrs)) = self.next()? else {
            return Ok(false);
        };
        let id = *page.schemas().get(body).ok_or_else(invalid)?;
        let schema = Schema::open(id as usize, table, contexts)?;
        if Some(schema.layout) != layout.and_then(|i| page.layouts().get(i).copied())
            || array(&mut attrs)? < schema.slots
        {
            return Err(invalid());
        }
        schema.visit(|p| {
            tuple(&mut attrs, 3)?;
            if item(&mut attrs)? != p.name {
                return Err(invalid());
            }
            item(&mut attrs)?;
            emit(p, &mut attrs)
        })?;
        Ok(true)
    }
}

enum Sink<'a> {
    Match(&'a [u8]),
    Write(&'a mut [u8]),
}

struct Render<'a> {
    sink: Sink<'a>,
    written: usize,
}

impl Write for Render<'_> {
    fn write_str(&mut self, value: &str) -> fmt::Result {
        let end = self.written.checked_add(value.len()).ok_or(fmt::Error)?;
        let span = self.written..end;
        match &mut self.sink {
            Sink::Match(expected) if expected.get(span.clone()) != Some(value.as_bytes()) => {
                return Err(fmt::Error);
            }
            Sink::Match(_) => (),
            Sink::Write(dest) => dest
                .get_mut(span)
                .ok_or(fmt::Error)?
                .copy_from_slice(value.as_bytes()),
        }
        self.written = end;
        Ok(())
    }
}

fn as_str(value: &[u8]) -> TelemetryResult<&str> {
    std::str::from_utf8(value).map_err(|_| invalid())
}

fn render(p: Parameter<'_>, input: &mut &[u8], out: &mut Render<'_>) -> TelemetryResult<()> {
    if let Some(rest) = input.strip_prefix(b"\xa5Empty") {
        *input = rest;
        let mut raw = p.missing.ok_or_else(invalid)?;
        return out
            .write_str(as_str(text(&mut raw)?)?)
            .map_err(|_| invalid());
    }
    *input = input.strip_prefix(&[0x81]).ok_or_else(invalid)?;
    let width = p.width as usize;
    match (p.kind, text(input)?) {
        (0, b"Boolean") => write!(
            out,
            "{}",
            rmp::decode::read_bool(input).map_err(|_| invalid())?
        ),
        (1 | 2, b"Integer") => {
            let i = read_int::<i64, _>(input).map_err(|_| invalid())?;
            let u = i as u64;
            match (p.render, p.kind) {
                (0, 1) => write!(out, "{i}"),
                (0, _) => write!(out, "{u}"),
                (2, 1) => write!(out, "{i:0width$}"),
                (2, _) => write!(out, "{u:0width$}"),
                (3, _) => write!(out, "{u:0width$x}"),
                _ => return Err(invalid()),
            }
        }
        (3, b"DoubleBits") => {
            let v = f64::from_bits(read_int(input).map_err(|_| invalid())?);
            if p.render == 4 {
                write!(out, "{v:.width$}")
            } else {
                write!(out, "{v}")
            }
        }
        (4, b"String") => {
            let s = as_str(text(input)?)?;
            if p.render == 1 {
                write!(out, "{s:?}")
            } else {
                out.write_str(s)
            }
        }
        (5, b"Bytes") => {
            for _ in 0..array(input)? {
                let b: u8 = read_int(input).map_err(|_| invalid())?;
                write!(out, "{b:02x}").map_err(|_| invalid())?;
            }
            Ok(())
        }
        _ => return Err(invalid()),
    }
    .map_err(|_| invalid())
}

pub(super) fn verify(p: Parameter<'_>, input: &mut &[u8], value: &[u8]) -> TelemetryResult<()> {
    let mut out = Render {
        sink: Sink::Match(value),
        written: 0,
    };
    render(p, input, &mut out)?;
    if out.written != value.len() {
        return Err(invalid());
    }
    Ok(())
}

pub(super) fn restore(
    p: Parameter<'_>,
    input: &mut &[u8],
    out: &mut Output<'_>,
) -> TelemetryResult<()> {
    let start = out.cursor + 1;
    let mut target = Render {
        sink: Sink::Write(out.bytes.get_mut(start..).ok_or_else(invalid)?),
        written: 0,
    };
    render(p, input, &mut target)?;
    let len = target.written;
    // Shift first. A multi-byte length would otherwise overwrite the
    // first rendered byte before the overlapping copy.
    let dest = out.cursor + varint_length(len as u64);
    let end = dest + len;
    if end > out.bytes.len() {
        return Err(invalid());
    }
    if start != dest {
        out.bytes.copy_within(start..start + len, dest);
    }
    out.varint(len as u64)?;
    out.cursor = end;
    Ok(())
}
