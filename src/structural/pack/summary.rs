//! Optional aggregate cells in the immutable query index. All strings and
//! template definitions borrow the admitted index or pack dictionary. No
//! row, token vector or hash table is allocated to read a summary.
use super::*;
use crate::{AnalyticsGroupKey, LogQuery};

mod build;
mod predicate;
#[cfg(test)]
mod tests;

const LAYOUTS: usize = 32;
const CELLS: usize = 48;
const NANOS_PER_MINUTE: u64 = 60_000_000_000;
pub(crate) const MAX_SUMMARY: usize = 2048;
pub(crate) const BUILD_BYTES: usize = 24 << 10;
pub(crate) const READ_BYTES: usize = 8 << 10;
const SHARED: u8 = 0x80;
const DIGITS: u8 = 1;
const TOKEN: u8 = 2;
const SERVICE: &str = "resource.service.name";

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
    slots: usize,
    flags: u8,
}

/// Valid only during a single index callback. The caller either consumes all
/// proven cells or falls back to the exact reader before emitting anything.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Summary<'a> {
    bytes: &'a [u8],
    dictionary: Option<&'a Templates>,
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
        cells: &mut [Cell<'a>; CELLS],
    ) -> TelemetryResult<(usize, usize)> {
        let data = self.bytes;
        if data.len() > MAX_SUMMARY || index.record_count as usize > MAX_ROWS {
            return Err(invalid());
        }
        let mut at = 0;
        let count = read_byte(data, &mut at)? as usize;
        if !(1..=LAYOUTS).contains(&count) || index.layout_count as usize != count + 1 {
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
                slots,
                flags: tag & !SHARED,
            };
        }
        let n = read_byte(data, &mut at)? as usize;
        if !(1..=CELLS).contains(&n) {
            return Err(invalid());
        }
        let mut left = index.record_count;
        for cell in &mut cells[..n] {
            let layout = read_byte(data, &mut at)?;
            let rows = u32::try_from(read_varint(data, &mut at)?).map_err(|_| invalid())?;
            if layout as usize >= count || rows == 0 {
                return Err(invalid());
            }
            left = left.checked_sub(rows).ok_or_else(invalid)?;
            let dims = Dimensions {
                service: dimension(data, &mut at)?,
                severity: dimension(data, &mut at)?,
                scope: dimension(data, &mut at)?,
            };
            *cell = Cell { layout, rows, dims };
        }
        if left != 0 || at != data.len() {
            return Err(invalid());
        }
        Ok((count, n))
    }

    pub(crate) fn validate(self, index: &EmbeddedFrameIndex) -> TelemetryResult<()> {
        self.parse(
            index,
            &mut [Shape::default(); LAYOUTS],
            &mut [Cell::default(); CELLS],
        )?;
        Ok(())
    }

    pub(crate) fn aggregate(
        self,
        index: &EmbeddedFrameIndex,
        query: &LogQuery,
        keys: &[AnalyticsGroupKey],
        times: (u64, u64),
        mut emit: impl FnMut(Dimensions<'_>, u64, u64) -> TelemetryResult<()>,
    ) -> TelemetryResult<bool> {
        if keys.contains(&AnalyticsGroupKey::Minute)
            && times.0 / NANOS_PER_MINUTE != times.1 / NANOS_PER_MINUTE
        {
            return Ok(false);
        }
        let mut shapes = [Shape::default(); LAYOUTS];
        let mut cells = [Cell::default(); CELLS];
        let (count, n) = self.parse(index, &mut shapes, &mut cells)?;
        let mut answers = [None; LAYOUTS];
        for (answer, shape) in answers.iter_mut().zip(&shapes[..count]) {
            *answer = shape.matches(query)?;
        }
        let mut total = 0;
        for cell in &mut cells[..n] {
            let mut hit = answers[cell.layout as usize];
            for field in &query.exact_fields {
                match field.key.as_ref() {
                    "resource.loki.tenant" => continue, // verified against the append
                    SERVICE if cell.dims.service == Some(field.value.as_ref()) => continue,
                    SERVICE => hit = Some(false),
                    _ if hit != Some(false) => hit = None,
                    _ => {}
                }
            }
            match hit {
                Some(true) => total += u64::from(cell.rows),
                Some(false) => cell.rows = 0,
                None => return Ok(false),
            }
        }
        if keys.is_empty() {
            if total > 0 {
                emit(Dimensions::default(), times.0, total)?;
            }
        } else {
            for cell in &cells[..n] {
                if cell.rows > 0 {
                    emit(cell.dims, times.0, u64::from(cell.rows))?;
                }
            }
        }
        Ok(true)
    }
}
