//! Optional aggregate cells in the immutable query index. All strings and
//! template definitions borrow the admitted index or pack dictionary. No
//! row, token vector or hash table is allocated to read a summary.
use super::*;
use crate::{AnalyticsGroupKey, LogQuery};

mod build;
mod counts;
mod predicate;
#[cfg(test)]
mod tests;
mod words;

const LEGACY_TEMPLATES: usize = 32;
const LAYOUTS: usize = u64::BITS as usize;
const CELLS: usize = 48;
const MIXED: u8 = 0x80;
const NANOS_PER_MINUTE: u64 = 60_000_000_000;
pub(crate) const MAX_SUMMARY: usize = 2048;
pub(crate) const BUILD_BYTES: usize = 24 << 10;
pub(crate) const READ_BYTES: usize = 8 << 10;
const SHARED: u8 = 0x80;
const DIGITS: u8 = 1;
const TOKEN: u8 = 2;
const SERVICE: &str = "resource.service.name";

/// Template IDs belong to one frame. Keep only one machine word during
/// range planning, then use the existing packed layout IDs during decode.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct LayoutMask(u64);

impl LayoutMask {
    pub(crate) const ALL: Self = Self(u64::MAX);
    pub(crate) const NONE: Self = Self(0);

    pub(crate) fn includes(self, index: &EmbeddedFrameIndex, ordinal: u32) -> bool {
        self == Self::ALL || {
            let id = packed_id(&index.layout_ids, ordinal);
            id >= u64::BITS || self.0 & (1 << id) != 0
        }
    }
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Dimensions<'a> {
    service: Option<&'a str>,
    pub(crate) severity: Option<&'a str>,
    pub(crate) scope: Option<&'a str>,
}

impl Dimensions<'_> {
    pub(crate) fn key(
        self,
        keys: &[AnalyticsGroupKey],
        time: u64,
        work: crate::NativeQueryWorkLimits,
    ) -> TelemetryResult<Vec<Option<Arc<str>>>> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let mut bytes = keys.len().saturating_mul(size_of::<Option<Arc<str>>>());
        for k in keys {
            bytes = bytes.saturating_add(match k {
                AnalyticsGroupKey::SeverityText => self.severity.map_or(0, str::len),
                AnalyticsGroupKey::ScopeName => self.scope.map_or(0, str::len),
                AnalyticsGroupKey::Minute => 20,
            });
        }
        if bytes > work.max_winner_bytes {
            return Err(TelemetryError::InvalidQuery(
                "group values exceed the native winner allowance".into(),
            ));
        }
        let mut severity = None;
        let mut scope = None;
        let mut minute = None;
        Ok(keys
            .iter()
            .map(|k| match k {
                AnalyticsGroupKey::SeverityText => self
                    .severity
                    .map(|s| Arc::clone(severity.get_or_insert_with(|| Arc::from(s)))),
                AnalyticsGroupKey::ScopeName => self
                    .scope
                    .map(|s| Arc::clone(scope.get_or_insert_with(|| Arc::from(s)))),
                AnalyticsGroupKey::Minute => {
                    Some(Arc::clone(minute.get_or_insert_with(|| {
                        Arc::from((time / NANOS_PER_MINUTE).to_string())
                    })))
                }
            })
            .collect())
    }
}

#[derive(Clone, Copy, Default)]
struct Cell<'a> {
    layout: u8,
    dims: Dimensions<'a>,
    rows: u32,
}

#[derive(Clone, Copy, Default)]
struct Shape<'a> {
    literals: &'a [u8],
    slots: u8,
    flags: u8,
}

pub(crate) fn is_mixed(bytes: &[u8]) -> bool {
    bytes.first().is_some_and(|tag| tag & MIXED != 0)
}

/// Valid only during a single index callback. Read and validate the
/// entire proof before emitting any cells.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Summary<'a> {
    bytes: &'a [u8],
    dictionary: Option<&'a Templates>,
}

struct Coverage<'a> {
    layouts: usize,
    cells: usize,
    dimensions: bool,
    filter: &'a [u8],
    word_rows: Option<u32>,
}

fn dimension<'a>(data: &'a [u8], at: &mut usize) -> TelemetryResult<Option<&'a str>> {
    let len = read_usize(data, at)?;
    if len == 0 {
        return Ok(None);
    }
    let end = at.checked_add(len - 1).ok_or_else(invalid)?;
    let value =
        std::str::from_utf8(data.get(*at..end).ok_or_else(invalid)?).map_err(|_| invalid())?;
    *at = end;
    Ok(Some(value))
}

impl<'a> Summary<'a> {
    pub(crate) fn new(bytes: &'a [u8], dictionary: Option<&'a Templates>) -> Self {
        Self { bytes, dictionary }
    }

    fn parse(
        self,
        index: &EmbeddedFrameIndex,
        shapes: &mut [Shape<'a>; LAYOUTS],
        cells: &mut [Cell<'a>; LAYOUTS],
        needle: Option<&[u8]>,
    ) -> TelemetryResult<Coverage<'a>> {
        let data = self.bytes;
        if data.len() > MAX_SUMMARY || index.record_count as usize > MAX_ROWS {
            return Err(invalid());
        }
        let mut at = 0;
        let mixed = is_mixed(data);
        let count = (read_byte(data, &mut at)? & !MIXED) as usize;
        if count == 0
            || count >= LAYOUTS
            || (!mixed && count > LEGACY_TEMPLATES)
            || index.layout_count as usize != count + 1
        {
            return Err(invalid());
        }
        for shape in &mut shapes[..count] {
            let tag = read_byte(data, &mut at)?;
            if tag & !(DIGITS | TOKEN | SHARED) != 0 {
                return Err(invalid());
            }
            let (literals, slots) = if tag & SHARED != 0 {
                let id = read_byte(data, &mut at)? as usize;
                let dict = self.dictionary.ok_or_else(invalid)?;
                let entry = dict.entries.get(id).ok_or_else(invalid)?;
                (
                    &dict.bytes[entry.start as usize..entry.end as usize],
                    entry.slots as usize,
                )
            } else {
                definition(data, &mut at)?
            };
            *shape = Shape {
                literals,
                slots: slots as u8,
                flags: tag & !SHARED,
            };
        }
        let layouts = count + usize::from(mixed);
        let filter = if mixed {
            words::read(data, &mut at)?
        } else {
            &[]
        };
        // The packed IDs, including the raw sentinel, determine coverage.
        // A total alone cannot prove that two layouts weren't interchanged.
        let mut remaining = [0u32; LAYOUTS];
        for row in 0..index.record_count {
            let id = packed_id(&index.layout_ids, row) as usize;
            *remaining[..layouts].get_mut(id).ok_or_else(invalid)? += 1;
        }
        if mixed && (remaining[count] == 0 || remaining[count] == index.record_count) {
            return Err(invalid());
        }
        let tag = read_byte(data, &mut at)?;
        if mixed && (tag == 0 || tag & counts::TAG != 0) {
            // The dimension table did not fit. Counts by layout are still
            // exact, including minute groups contained within one minute.
            let word_rows = if tag == 0 {
                None
            } else {
                counts::read(
                    data,
                    &mut at,
                    usize::from(tag & !counts::TAG),
                    index.record_count,
                    needle,
                )?
            };
            require_consumed(data, at)?;
            for (id, cell) in cells[..layouts].iter_mut().enumerate() {
                cell.layout = id as u8;
                cell.rows = remaining[id];
            }
            return Ok(Coverage {
                layouts,
                cells: layouts,
                dimensions: false,
                filter,
                word_rows,
            });
        }
        let n = usize::from(tag);
        if !(1..=CELLS).contains(&n) {
            return Err(invalid());
        }
        for cell in &mut cells[..n] {
            let layout = read_byte(data, &mut at)?;
            let rows = u32::try_from(read_varint(data, &mut at)?).map_err(|_| invalid())?;
            if layout as usize >= layouts || rows == 0 {
                return Err(invalid());
            }
            let left = &mut remaining[layout as usize];
            *left = left.checked_sub(rows).ok_or_else(invalid)?;
            let dims = Dimensions {
                service: dimension(data, &mut at)?,
                severity: dimension(data, &mut at)?,
                scope: dimension(data, &mut at)?,
            };
            *cell = Cell { layout, rows, dims };
        }
        if remaining[..layouts].iter().any(|&left| left != 0) || at != data.len() {
            return Err(invalid());
        }
        Ok(Coverage {
            layouts,
            cells: n,
            dimensions: true,
            filter,
            word_rows: None,
        })
    }

    pub(crate) fn validate(self, index: &EmbeddedFrameIndex) -> TelemetryResult<()> {
        self.parse(
            index,
            &mut [Shape::default(); LAYOUTS],
            &mut [Cell::default(); LAYOUTS],
            None,
        )?;
        Ok(())
    }

    /// Emit fully resolved layouts once. An undecided cell keeps its
    /// entire layout on the exact path, including any matching siblings.
    pub(crate) fn select(
        self,
        index: &EmbeddedFrameIndex,
        query: &LogQuery,
        aggregate: Option<&[AnalyticsGroupKey]>,
        times: (u64, u64),
        mut emit: impl FnMut(Dimensions<'_>, u64, u64) -> TelemetryResult<()>,
    ) -> TelemetryResult<LayoutMask> {
        let keys = aggregate.unwrap_or_default();
        let mut shapes = [Shape::default(); LAYOUTS];
        let mut cells = [Cell::default(); LAYOUTS];
        let Coverage {
            layouts: count,
            cells: n,
            dimensions,
            filter,
            word_rows,
        } = self.parse(index, &mut shapes, &mut cells, counts::needle(query))?;
        let aggregate = aggregate.is_some()
            && (dimensions || keys.iter().all(|k| *k == AnalyticsGroupKey::Minute))
            && (!keys.contains(&AnalyticsGroupKey::Minute)
                || times.0 / NANOS_PER_MINUTE == times.1 / NANOS_PER_MINUTE);
        // Only a full, visible count or a complete minute can consume a
        // whole-frame frequency. Partial windows and cursors retain ordinals.
        if aggregate && let Some(hits) = word_rows {
            if hits > 0 {
                emit(Dimensions::default(), times.0, u64::from(hits))?;
            }
            return Ok(LayoutMask::NONE);
        }
        let mut answers = [None; LAYOUTS];
        for (answer, shape) in answers.iter_mut().zip(&shapes[..count]) {
            *answer = shape.matches(query, filter)?;
        }
        let mut mask = 0u64;
        for cell in &mut cells[..n] {
            let mut hit = answers[cell.layout as usize];
            for field in &query.exact_fields {
                match field.key.as_ref() {
                    "resource.loki.tenant" => continue, // verified against the append
                    SERVICE if dimensions && cell.dims.service == Some(field.value.as_ref()) => {
                        continue;
                    }
                    SERVICE if dimensions => hit = Some(false),
                    _ if hit != Some(false) => hit = None,
                    _ => {}
                }
            }
            match hit {
                Some(true) if aggregate => {}
                Some(false) => cell.rows = 0,
                _ => mask |= 1 << cell.layout,
            }
        }
        if mask.count_ones() as usize == count {
            return Ok(LayoutMask::ALL);
        }
        if aggregate {
            let mut total = 0;
            for cell in &cells[..n] {
                if cell.rows == 0 || mask & (1 << cell.layout) != 0 {
                    continue;
                }
                if keys.is_empty() {
                    total += u64::from(cell.rows);
                } else {
                    emit(cell.dims, times.0, u64::from(cell.rows))?;
                }
            }
            if total > 0 {
                emit(Dimensions::default(), times.0, total)?;
            }
        }
        Ok(LayoutMask(mask))
    }
}
