//! Borrow strings directly from the current decoded frame. Only a winning
//! row needs owned output strings or sort keys.

use std::cmp::Ordering;

use super::*;

#[derive(Clone, Copy, PartialEq, PartialOrd)]
pub(crate) enum Cell<'a> {
    Null,
    Bool(bool),
    Int32(i32),
    UInt32(u32),
    Int64(i64),
    UInt64(u64),
    Float64(f64),
    String(&'a str),
    State(&'a [u8]),
}

impl ProjectionValue {
    pub(in crate::projection) fn cell(&self) -> Cell<'_> {
        match self {
            Self::Null => Cell::Null,
            Self::Bool(v) => Cell::Bool(*v),
            Self::Int32(v) => Cell::Int32(*v),
            Self::UInt32(v) => Cell::UInt32(*v),
            Self::Int64(v) => Cell::Int64(*v),
            Self::UInt64(v) => Cell::UInt64(*v),
            Self::Float64(v) => Cell::Float64(*v),
            Self::String(v) => Cell::String(v),
            Self::State(v) => Cell::State(v.as_bytes()),
        }
    }
}

fn take<const N: usize>(bytes: &mut &[u8]) -> TelemetryResult<[u8; N]> {
    let (value, tail) = bytes.split_first_chunk::<N>().ok_or_else(corrupt)?;
    *bytes = tail;
    Ok(*value)
}

impl<'a> Cell<'a> {
    pub(super) fn decode(bytes: &mut &'a [u8], column: &ProjectionColumn) -> TelemetryResult<Self> {
        match take::<1>(bytes)?[0] {
            0 if column.nullable => return Ok(Self::Null),
            1 => {}
            _ => return Err(corrupt()),
        }
        Ok(match column.kind {
            ProjectionType::Bool => Self::Bool(match take::<1>(bytes)?[0] {
                0 => false,
                1 => true,
                _ => return Err(corrupt()),
            }),
            ProjectionType::Int32 => Self::Int32(i32::from_le_bytes(take(bytes)?)),
            ProjectionType::UInt32 => Self::UInt32(u32::from_le_bytes(take(bytes)?)),
            ProjectionType::Int64 => Self::Int64(i64::from_le_bytes(take(bytes)?)),
            ProjectionType::UInt64 => Self::UInt64(u64::from_le_bytes(take(bytes)?)),
            ProjectionType::Float64 => {
                let value = f64::from_le_bytes(take(bytes)?);
                if !value.is_finite() {
                    return Err(corrupt());
                }
                Self::Float64(value)
            }
            ProjectionType::String | ProjectionType::AggregateFunction(_) => {
                let length = u32::from_le_bytes(take(bytes)?) as usize;
                let (value, rest) = bytes.split_at_checked(length).ok_or_else(corrupt)?;
                *bytes = rest;
                if let ProjectionType::AggregateFunction(signature) = column.kind {
                    signature.decode(value)?;
                    Self::State(value)
                } else {
                    Self::String(std::str::from_utf8(value).map_err(|_| corrupt())?)
                }
            }
        })
    }

    pub(super) fn matches(self, filter: &ProjectionFilter) -> bool {
        let other = filter.value.cell();
        match filter.op {
            ProjectionOp::IsNull => self == Self::Null,
            ProjectionOp::IsNotNull => self != Self::Null,
            _ if self == Self::Null || other == Self::Null => false,
            ProjectionOp::Eq => self == other,
            ProjectionOp::Ne => self != other,
            ProjectionOp::Lt => self < other,
            ProjectionOp::Le => self <= other,
            ProjectionOp::Gt => self > other,
            ProjectionOp::Ge => self >= other,
        }
    }

    pub(super) fn compare(self, other: Cell<'_>, order: &ProjectionOrder) -> Ordering {
        let (left, right) = (self == Self::Null, other == Self::Null);
        if left || right {
            return if order.nulls_first {
                right.cmp(&left)
            } else {
                left.cmp(&right)
            };
        }
        if let Some(cmp) = self.partial_cmp(&other) {
            return if order.descending { cmp.reverse() } else { cmp };
        }
        // An empty average can finalize to NaN. Place it between ordinary
        // values and NULL using the NULLS directive independently of DESC.
        let nan = |cell: Cell<'_>| matches!(cell, Cell::Float64(n) if n.is_nan());
        let cmp = nan(self).cmp(&nan(other));
        if order.nulls_first {
            cmp.reverse()
        } else {
            cmp
        }
    }

    // Logical bytes in the projection codec. Do not count temporary heap
    // capacities or transport compression as SQL read_bytes.
    pub(super) fn encoded_bytes(self) -> u64 {
        match self {
            Self::Null => 1,
            Self::Bool(_) => 2,
            Self::Int32(_) | Self::UInt32(_) => 5,
            Self::Int64(_) | Self::UInt64(_) | Self::Float64(_) => 9,
            Self::String(s) => 5 + s.len() as u64,
            Self::State(s) => 5 + s.len() as u64,
        }
    }

    pub(in crate::projection) fn bytes(self) -> usize {
        size_of::<ProjectionValue>()
            + match self {
                Self::String(s) => s.len(),
                Self::State(state) => ProjectionState::heap_for(state.len()),
                _ => 0,
            }
    }

    pub(super) fn owned(self) -> ProjectionValue {
        match self {
            Self::Null => ProjectionValue::Null,
            Self::Bool(v) => ProjectionValue::Bool(v),
            Self::Int32(v) => ProjectionValue::Int32(v),
            Self::UInt32(v) => ProjectionValue::UInt32(v),
            Self::Int64(v) => ProjectionValue::Int64(v),
            Self::UInt64(v) => ProjectionValue::UInt64(v),
            Self::Float64(v) => ProjectionValue::Float64(v),
            Self::String(v) => ProjectionValue::String(v.into()),
            Self::State(v) => ProjectionValue::State(ProjectionState::from_bytes(v)),
        }
    }
}
