//! A declaration references a literal sequence and ordered parameter symbols.
//! The stored event name is a separate symbol. Two event names can share the
//! same shape without merging their identities in the typed rows.

use super::*;

const ARRAY: &[u8] = b"\x81\xa5Array";
const STRING: &[u8] = b"\x81\xa6String";
const INTEGER: &[u8] = b"\x81\xa7Integer";
const EMPTY: &[u8] = b"\xa5Empty";
const UNIT: u8 = 1 << 6;
const MISSING: u8 = 1 << 7;
const CELLS: usize = 7;

fn take<'a>(input: &mut &'a [u8], prefix: &[u8]) -> TelemetryResult<()> {
    *input = input.strip_prefix(prefix).ok_or_else(invalid)?;
    Ok(())
}

/// Return the original MessagePack string, including its length prefix.
fn string<'a>(input: &mut &'a [u8]) -> TelemetryResult<&'a [u8]> {
    take(input, STRING)?;
    let start = *input;
    text(input)?;
    Ok(&start[..start.len() - input.len()])
}

fn number(input: &mut &[u8]) -> TelemetryResult<u8> {
    take(input, INTEGER)?;
    read_int(input).map_err(|_| invalid())
}

fn optional<'a>(input: &mut &'a [u8]) -> TelemetryResult<Option<&'a [u8]>> {
    if let Some(rest) = input.strip_prefix(EMPTY) {
        *input = rest;
        Ok(None)
    } else {
        string(input).map(Some)
    }
}

fn symbol_text(mut raw: &[u8]) -> TelemetryResult<&[u8]> {
    let value = text(&mut raw)?;
    if !raw.is_empty() {
        return Err(invalid());
    }
    Ok(value)
}

#[derive(Clone, Copy)]
pub(super) struct Parameter<'a> {
    pub(super) name: &'a [u8],
    pub(super) kind: u8,
    pub(super) render: u8,
    pub(super) width: u8,
    unit: Option<&'a [u8]>,
    pub(super) missing: Option<&'a [u8]>,
}

impl<'a> Parameter<'a> {
    fn check(self) -> TelemetryResult<Self> {
        let renderable = match self.render {
            0 => self.kind <= 5 && self.width == 0,
            1 => self.kind == 4 && self.width == 0,
            2 | 3 => matches!(self.kind, 1 | 2),
            4 => self.kind == 3,
            _ => false,
        };
        if !renderable || symbol_text(self.name)?.is_empty() {
            return Err(invalid());
        }
        Ok(self)
    }

    fn parse(input: &mut &'a [u8]) -> TelemetryResult<Self> {
        Self {
            name: string(input)?,
            kind: number(input)?,
            unit: optional(input)?,
            missing: optional(input)?,
            render: number(input)?,
            width: number(input)?,
        }
        .check()
    }

    fn store(
        self,
        contexts: &mut Contexts,
        limit: usize,
        out: &mut Output<'_>,
    ) -> TelemetryResult<()> {
        let flags = self.kind
            | self.render << 3
            | if self.unit.is_some() { UNIT } else { 0 }
            | if self.missing.is_some() { MISSING } else { 0 };
        out.append(&[flags])?;
        if self.render >= 2 {
            out.append(&[self.width])?;
        }
        for raw in [Some(self.name), self.unit, self.missing]
            .into_iter()
            .flatten()
        {
            let id = contexts
                .intern(raw, Part::Symbol, limit)?
                .ok_or_else(invalid)?;
            out.varint(id as u64)?;
        }
        Ok(())
    }

    fn decode(data: &[u8], at: &mut usize, contexts: &'a Contexts) -> TelemetryResult<Self> {
        let flags = read_byte(data, at)?;
        let render = (flags >> 3) & 7;
        let width = if render >= 2 { read_byte(data, at)? } else { 0 };
        let mut symbol = || contexts.part(read_usize(data, at)?, Part::Symbol);
        Self {
            name: symbol()?,
            kind: flags & 7,
            render,
            width,
            unit: (flags & UNIT != 0).then(&mut symbol).transpose()?,
            missing: (flags & MISSING != 0).then(&mut symbol).transpose()?,
        }
        .check()
    }

    fn restore(self, out: &mut Output<'_>) -> TelemetryResult<()> {
        out.append(STRING)?;
        out.append(self.name)?;
        out.append(INTEGER)?;
        out.append(&[self.kind])?;
        for value in [self.unit, self.missing] {
            if let Some(v) = value {
                out.append(STRING)?;
                out.append(v)?;
            } else {
                out.append(EMPTY)?;
            }
        }
        out.append(INTEGER)?;
        out.append(&[self.render])?;
        out.append(INTEGER)?;
        if self.width > 127 {
            out.append(&[0xcc])?;
        }
        out.append(&[self.width])
    }
}

fn literal(out: &mut Output<'_>, value: &[u8]) -> TelemetryResult<()> {
    out.append(STRING)?;
    let mut buf = [0; 5];
    let mut cursor = std::io::Cursor::new(&mut buf[..]);
    rmp::encode::write_str_len(&mut cursor, value.len() as u32).map_err(|_| invalid())?;
    let n = cursor.position() as usize;
    out.append(&buf[..n])?;
    out.append(value)
}

pub(super) fn array_header(out: &mut Output<'_>, count: usize) -> TelemetryResult<()> {
    let mut buf = [0; 5];
    let mut cursor = std::io::Cursor::new(&mut buf[..]);
    rmp::encode::write_array_len(&mut cursor, count as u32).map_err(|_| invalid())?;
    let n = cursor.position() as usize;
    out.append(&buf[..n])
}

/// The bounded scratch contains a one-byte literal ID, two flag/width
/// bytes and at most three two-byte symbol references per parameter.
pub(super) fn intern(
    raw: &mut &[u8],
    table: &Templates,
    ids: &[u8],
    contexts: &mut Contexts,
    limit: usize,
) -> TelemetryResult<usize> {
    take(raw, ARRAY)?;
    let n = array(raw)?.checked_sub(1).ok_or_else(invalid)?;
    let slots = n / CELLS;
    if !n.is_multiple_of(CELLS) || slots > MAX_SLOTS {
        return Err(invalid());
    }
    let mut parts = [&[][..]; MAX_SLOTS + 1];
    let mut storage = [0; 1 + 8 * MAX_SLOTS];
    let mut code = Output {
        bytes: &mut storage,
        cursor: 1,
    };
    parts[0] = symbol_text(string(raw)?)?;
    for part in &mut parts[1..=slots] {
        Parameter::parse(raw)?.store(contexts, limit, &mut code)?;
        *part = symbol_text(string(raw)?)?;
    }
    for &id in ids {
        let (data, count) = table.layout(id)?;
        if count != slots {
            continue;
        }
        let mut at = 0;
        if parts[..=slots]
            .iter()
            .all(|v| read_bytes(data, &mut at).ok() == Some(*v))
        {
            code.bytes[0] = id;
            return contexts
                .intern(&code.bytes[..code.cursor], Part::Schema, limit)?
                .ok_or_else(invalid);
        }
    }
    Err(invalid())
}

pub(super) struct Schema<'a> {
    pub(super) layout: u8,
    pub(super) slots: usize,
    parameters: &'a [u8],
    literals: &'a [u8],
    contexts: &'a Contexts,
}

impl<'a> Schema<'a> {
    pub(super) fn open(
        id: usize,
        table: &'a Templates,
        contexts: &'a Contexts,
    ) -> TelemetryResult<Self> {
        let (&layout, parameters) = contexts
            .part(id, Part::Schema)?
            .split_first()
            .ok_or_else(invalid)?;
        let (literals, slots) = table.layout(layout)?;
        Ok(Self {
            layout,
            slots,
            parameters,
            literals,
            contexts,
        })
    }

    pub(super) fn visit(
        &self,
        mut consume: impl FnMut(Parameter<'a>) -> TelemetryResult<()>,
    ) -> TelemetryResult<()> {
        let mut at = 0;
        for _ in 0..self.slots {
            consume(Parameter::decode(self.parameters, &mut at, self.contexts)?)?;
        }
        require_consumed(self.parameters, at)
    }

    pub(super) fn restore(&self, out: &mut Output<'_>) -> TelemetryResult<()> {
        out.append(ARRAY)?;
        array_header(out, 1 + CELLS * self.slots)?;
        let mut at = 0;
        literal(out, read_bytes(self.literals, &mut at)?)?;
        self.visit(|parameter| {
            parameter.restore(out)?;
            literal(out, read_bytes(self.literals, &mut at)?)
        })?;
        require_consumed(self.literals, at)
    }
}
