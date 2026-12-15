//! Lossless declarations in the shared typed-body dictionary. Argument columns
//! lead the row's ordered attributes. No new tag or store format is required.

use std::collections::{HashMap, HashSet};

use ::eden_logger::declared::{Attribute, Kind, Render, Scalar};

use super::*;
use crate::{DurableLog, TelemetryAttribute, TelemetryValue as Cell};

/// One recovered scalar, preserving unsigned integers and floating-point bits.
pub type EdenLogValue = Scalar<Arc<str>, Arc<[u8]>>;

/// One slot in a recovered definition.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EdenLogParameter {
    /// Unique name within the definition.
    pub name: Arc<str>,
    /// Original scalar type, even when the value was missing.
    pub kind: Kind,
    /// Descriptive unit.
    pub unit: Option<Arc<str>>,
    /// Replacement text for an omitted optional argument.
    pub missing: Option<Arc<str>>,
    /// Exact scalar presentation.
    pub render: Render,
}

/// An owned declaration recovered without consulting a producer registry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EdenLogTemplate {
    /// Application-assigned definition ID.
    pub id: Arc<str>,
    /// Prefix, literal separators and suffix.
    pub literals: Vec<Arc<str>>,
    /// Slots in source order.
    pub parameters: Vec<EdenLogParameter>,
}

/// A row from [`EmbeddedTelemetryRuntime::query_eden_batch`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EdenLogRecord {
    /// Position within the original batch, independent of partition or timestamp.
    pub ordinal: u32,
    /// Full stored row, including clocks, exact text, flags and binary IDs.
    pub log: DurableLog,
    /// Original audience.
    pub audience: LogAudience,
    /// Shared declaration. Ordinary events have no declaration.
    pub template: Option<Arc<EdenLogTemplate>>,
    /// Values in declaration order, including absent slots.
    pub arguments: Vec<EdenLogValue>,
}

impl EdenLogRecord {
    /// Original trace string including case, empty or noncanonical representations.
    #[must_use]
    pub fn trace_id(&self) -> Option<&str> {
        field(&self.log, TRACE)
    }

    /// Original span string.
    #[must_use]
    pub fn span_id(&self) -> Option<&str> {
        field(&self.log, SPAN)
    }

    /// Labels in order, retaining repeated names.
    pub fn labels(&self) -> impl Iterator<Item = (&str, &str)> {
        self.log.fields.iter().filter_map(|f| {
            Some((
                f.key.strip_prefix(crate::signal_ingest::LABEL_PREFIX)?,
                f.value.as_ref(),
            ))
        })
    }

    /// Event attributes in order, excluding template arguments.
    pub fn attributes(&self) -> impl Iterator<Item = Attribute<'_>> {
        attributes(self.log.attributes.iter().skip(self.arguments.len()))
    }

    /// Resource attributes. The schema URL is in `log.resource.schema_url`.
    pub fn resource(&self) -> impl Iterator<Item = Attribute<'_>> {
        attributes(self.log.resource.attributes.iter())
    }

    /// Scope attributes. Name, version and schema URL are available in `log.scope`.
    pub fn scope(&self) -> impl Iterator<Item = Attribute<'_>> {
        attributes(self.log.scope.attributes.iter())
    }
}

fn field<'a>(log: &'a DurableLog, key: &str) -> Option<&'a str> {
    log.fields
        .iter()
        .find(|f| f.key.as_ref() == key)
        .map(|f| f.value.as_ref())
}

fn attributes<'a>(
    entries: impl Iterator<Item = &'a TelemetryAttribute>,
) -> impl Iterator<Item = Attribute<'a>> {
    entries.filter_map(|a| Some((a.key.as_ref(), scalar(a.value.as_ref()?)?)))
}

fn invalid() -> LokiApiError {
    LokiApiError::internal("invalid stored Eden Logger declaration or value")
}

// Signed and unsigned parameters share the native integer column. The
// declaration determines signedness. Unschematized scalar attributes use a
// singleton integer array for u64, disjoint from every other logger scalar.
pub(super) fn cell(value: Value<'_>, declared: bool) -> Cell {
    match value {
        Value::Missing => Cell::Empty,
        Value::Bool(v) => Cell::Boolean(v),
        Value::I64(v) => Cell::Integer(v),
        Value::U64(v) if declared => Cell::Integer(v as i64),
        Value::U64(v) => Cell::Array(Arc::new(vec![Cell::Integer(v as i64)])),
        Value::F64Bits(bits) => Cell::DoubleBits(bits),
        Value::Text(v) => Cell::String(v.into()),
        Value::Bytes(v) => Cell::Bytes(v.into()),
    }
}

fn scalar(value: &Cell) -> Option<Value<'_>> {
    Some(match value {
        Cell::Empty => Value::Missing,
        Cell::Boolean(v) => Value::Bool(*v),
        Cell::Integer(v) => Value::I64(*v),
        Cell::Array(v) => {
            let [Cell::Integer(v)] = v.as_slice() else {
                return None;
            };
            Value::U64(*v as u64)
        }
        Cell::DoubleBits(bits) => Value::F64Bits(*bits),
        Cell::String(v) => Value::Text(v),
        Cell::Bytes(v) => Value::Bytes(v),
        _ => return None,
    })
}

const KINDS: [Kind; 6] = [
    Kind::Bool,
    Kind::I64,
    Kind::U64,
    Kind::F64,
    Kind::Text,
    Kind::Bytes,
];
pub(super) const SLOT_CELLS: usize = 7;

pub(super) struct Declaration {
    pub(super) body: Cell,
    pub(super) names: Vec<Arc<str>>,
    pub(super) literal_bytes: usize,
}

pub(super) fn declaration(template: &Template) -> Declaration {
    let mut names = Vec::with_capacity(template.parameters.len());
    let mut data = Vec::with_capacity(1 + template.parameters.len() * SLOT_CELLS);
    data.push(Cell::String(template.literals[0].into()));
    let optional = |v: Option<&str>| v.map_or(Cell::Empty, |s| Cell::String(s.into()));
    for (p, literal) in template.parameters.iter().zip(&template.literals[1..]) {
        let (tag, width) = match p.render {
            Render::Display => (0, 0),
            Render::Quoted => (1, 0),
            Render::Decimal(n) => (2, n),
            Render::Hex(n) => (3, n),
            Render::Fixed(n) => (4, n),
        };
        let kind = KINDS
            .iter()
            .position(|kind| *kind == p.kind)
            .expect("known logger kind");
        let name: Arc<str> = p.name.into();
        names.push(Arc::clone(&name));
        data.extend([
            Cell::String(name),
            Cell::Integer(kind as i64),
            optional(p.unit),
            optional(p.missing),
            Cell::Integer(tag),
            Cell::Integer(i64::from(width)),
            Cell::String((*literal).into()),
        ]);
    }
    Declaration {
        body: Cell::Array(Arc::new(data)),
        names,
        literal_bytes: template.literals.iter().map(|s| s.len()).sum(),
    }
}

fn optional(cell: &Cell) -> Result<Option<Arc<str>>, LokiApiError> {
    match cell {
        Cell::Empty => Ok(None),
        Cell::String(s) => Ok(Some(Arc::clone(s))),
        _ => Err(invalid()),
    }
}

fn definition(log: &DurableLog, data: &[Cell]) -> Result<EdenLogTemplate, LokiApiError> {
    let [Cell::String(prefix), slots @ ..] = data else {
        return Err(invalid());
    };
    if !slots.len().is_multiple_of(SLOT_CELLS) {
        return Err(invalid());
    }
    let count = slots.len() / SLOT_CELLS;
    let mut literals = Vec::with_capacity(count + 1);
    literals.push(Arc::clone(prefix));
    let mut parameters = Vec::with_capacity(count);
    let mut names = HashSet::with_capacity(count);
    for slot in slots.chunks(SLOT_CELLS) {
        let [
            Cell::String(name),
            Cell::Integer(kind),
            unit,
            missing,
            Cell::Integer(tag),
            Cell::Integer(width),
            Cell::String(literal),
        ] = slot
        else {
            return Err(invalid());
        };
        if name.is_empty() || !names.insert(name) {
            return Err(invalid());
        }
        let kind = *KINDS.get(*kind as usize).ok_or_else(invalid)?;
        let width = u8::try_from(*width).map_err(|_| invalid())?;
        let render = match tag {
            0 if width == 0 => Render::Display,
            1 if width == 0 && kind == Kind::Text => Render::Quoted,
            2 if matches!(kind, Kind::I64 | Kind::U64) => Render::Decimal(width),
            3 if matches!(kind, Kind::I64 | Kind::U64) => Render::Hex(width),
            4 if kind == Kind::F64 => Render::Fixed(width),
            _ => return Err(invalid()),
        };
        parameters.push(EdenLogParameter {
            name: Arc::clone(name),
            kind,
            unit: optional(unit)?,
            missing: optional(missing)?,
            render,
        });
        literals.push(Arc::clone(literal));
    }
    Ok(EdenLogTemplate {
        id: Arc::clone(&log.event_name),
        literals,
        parameters,
    })
}

fn argument(p: &EdenLogParameter, attr: &TelemetryAttribute) -> Result<EdenLogValue, LokiApiError> {
    if attr.key != p.name {
        return Err(invalid());
    }
    Ok(match (p.kind, attr.value.as_ref().ok_or_else(invalid)?) {
        (_, Cell::Empty) if p.missing.is_some() => Scalar::Missing,
        (Kind::Bool, Cell::Boolean(v)) => Scalar::Bool(*v),
        (Kind::I64, Cell::Integer(v)) => Scalar::I64(*v),
        (Kind::U64, Cell::Integer(v)) => Scalar::U64(*v as u64),
        (Kind::F64, Cell::DoubleBits(v)) => Scalar::F64Bits(*v),
        (Kind::Text, Cell::String(v)) => Scalar::Text(Arc::clone(v)),
        (Kind::Bytes, Cell::Bytes(v)) => Scalar::Bytes(Arc::clone(v)),
        _ => return Err(invalid()),
    })
}

pub(crate) fn recover(
    records: impl IntoIterator<Item = DurableLog>,
) -> Result<Vec<EdenLogRecord>, LokiApiError> {
    let records = records.into_iter();
    let mut definitions = HashMap::<Arc<str>, (Arc<Vec<Cell>>, Arc<EdenLogTemplate>)>::new();
    let mut rows = Vec::with_capacity(records.size_hint().0);
    for log in records {
        let ordinal = field(&log, ORDINAL)
            .and_then(|x| x.parse().ok())
            .ok_or_else(invalid)?;
        let audience = match field(&log, AUDIENCE) {
            Some("INTERNAL") => LogAudience::Internal,
            Some("CLIENT") => LogAudience::Client,
            Some("BOTH") => LogAudience::Both,
            _ => return Err(invalid()),
        };
        let mut arguments = Vec::new();
        let template = match &log.body {
            Some(Cell::Array(data)) if !log.event_name.is_empty() => {
                let template = match definitions.entry(Arc::clone(&log.event_name)) {
                    std::collections::hash_map::Entry::Occupied(entry) => {
                        let (original, template) = entry.get();
                        if original != data {
                            return Err(invalid());
                        }
                        Arc::clone(template)
                    }
                    std::collections::hash_map::Entry::Vacant(entry) => {
                        let template = Arc::new(definition(&log, data)?);
                        entry.insert((Arc::clone(data), Arc::clone(&template)));
                        template
                    }
                };
                if log.attributes.len() < template.parameters.len() {
                    return Err(invalid());
                }
                arguments.reserve_exact(template.parameters.len());
                for (index, parameter) in template.parameters.iter().enumerate() {
                    arguments.push(argument(
                        parameter,
                        log.attributes.get(index).ok_or_else(invalid)?,
                    )?);
                }
                Some(template)
            }
            Some(Cell::String(text)) if text == &log.message && log.event_name.is_empty() => None,
            _ => return Err(invalid()),
        };
        for attr in log
            .attributes
            .iter()
            .skip(arguments.len())
            .chain(log.resource.attributes.iter())
            .chain(log.scope.attributes.iter())
        {
            scalar(attr.value.as_ref().ok_or_else(invalid)?).ok_or_else(invalid)?;
        }
        rows.push(EdenLogRecord {
            ordinal,
            log,
            audience,
            template,
            arguments,
        });
    }
    rows.sort_unstable_by_key(|row| row.ordinal);
    if rows
        .windows(2)
        .any(|pair| pair[0].ordinal == pair[1].ordinal)
    {
        return Err(invalid());
    }
    Ok(rows)
}
