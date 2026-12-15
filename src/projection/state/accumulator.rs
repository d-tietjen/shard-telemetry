//! One accumulator for a row, a stored partial, and a consolidated group.
//! Integer totals stay wide until Merge. Averages carry totals and present
//! sample counts through every generation, including all-NULL partials.

use std::borrow::Cow;

use super::*;
use crate::projection::read::Cell;
use ProjectionValue as Value;

#[derive(Default, PartialEq, PartialOrd)]
pub(super) enum Datum<'a> {
    #[default]
    Empty,
    Bool(bool),
    Signed(i128),
    Unsigned(u128),
    Float(f64),
    Text(Cow<'a, str>),
}

#[derive(Default)]
pub(in crate::projection) struct Accumulator<'a> {
    pub(super) count: u64,
    pub(super) value: Datum<'a>,
}

impl ProjectionStateType {
    pub(in crate::projection) fn sample(
        self,
        input: Option<Cell<'_>>,
    ) -> TelemetryResult<Accumulator<'_>> {
        let value = match input {
            Some(Cell::Null) if self.nullable => return Ok(Accumulator::default()),
            Some(Cell::Null | Cell::State(_)) => return Err(corrupt()),
            _ if self.function == Function::Count => Datum::Empty,
            Some(Cell::Bool(v)) => Datum::Bool(v),
            Some(Cell::Int32(v)) => Datum::Signed(v.into()),
            Some(Cell::UInt32(v)) => Datum::Unsigned(v.into()),
            Some(Cell::Int64(v)) => Datum::Signed(v.into()),
            Some(Cell::UInt64(v)) => Datum::Unsigned(v.into()),
            Some(Cell::Float64(v)) if v.is_finite() => Datum::Float(v),
            Some(Cell::String(v)) => Datum::Text(Cow::Borrowed(v)),
            _ => return Err(invalid("invalid aggregate input")),
        };
        Ok(Accumulator { count: 1, value })
    }
}

// A scalar result takes ownership of the winning string. Only a partial
// that spills beyond its cell slot needs a second allocation at encoding.
fn output_bytes(output: Type, len: usize) -> usize {
    match output {
        Type::AggregateFunction(_) => ProjectionState::heap_for(codec::HEADER.saturating_add(len)),
        _ => 0,
    }
}

impl Accumulator<'static> {
    pub(in crate::projection) fn text_charge(&self, output: Type) -> usize {
        match &self.value {
            Datum::Text(Cow::Owned(s)) => {
                s.capacity().saturating_add(output_bytes(output, s.len()))
            }
            Datum::Text(s) => s.len().saturating_add(output_bytes(output, s.len())),
            _ => 0,
        }
    }

    pub(in crate::projection) fn merge(
        &mut self,
        signature: ProjectionStateType,
        next: Accumulator<'_>,
        output: Type,
        available: usize,
    ) -> TelemetryResult<()> {
        if next.count == 0 {
            return Ok(());
        }
        let count = self.count.checked_add(next.count).ok_or_else(overflow)?;
        let replace = match signature.function {
            Function::Count => false,
            Function::Min => self.count == 0 || next.value < self.value,
            Function::Max => self.count == 0 || next.value > self.value,
            Function::Sum | Function::Avg if self.count == 0 => true,
            Function::Sum | Function::Avg => {
                match (&mut self.value, &next.value) {
                    (Datum::Signed(a), Datum::Signed(b)) => {
                        *a = a.checked_add(*b).ok_or_else(overflow)?
                    }
                    (Datum::Unsigned(a), Datum::Unsigned(b)) => {
                        *a = a.checked_add(*b).ok_or_else(overflow)?
                    }
                    (Datum::Float(a), Datum::Float(b)) => {
                        let combined = *a + *b;
                        if !combined.is_finite() {
                            return Err(overflow());
                        }
                        *a = combined;
                    }
                    _ => return Err(corrupt()),
                }
                false
            }
        };
        if replace {
            if let (Datum::Text(Cow::Owned(held)), Datum::Text(text)) =
                (&mut self.value, &next.value)
                && text.len() <= held.capacity()
            {
                let growth = output_bytes(output, text.len())
                    .saturating_sub(output_bytes(output, held.len()));
                if growth > available {
                    return Err(invalid("aggregate text exceeds GROUP BY byte capacity"));
                }
                held.clear();
                held.push_str(text);
                self.count = count;
                return Ok(());
            }
            self.value = match next.value {
                Datum::Empty => return Err(corrupt()),
                Datum::Bool(v) => Datum::Bool(v),
                Datum::Signed(v) => Datum::Signed(v),
                Datum::Unsigned(v) => Datum::Unsigned(v),
                Datum::Float(v) => Datum::Float(v),
                Datum::Text(v) => {
                    let capacity = match &v {
                        Cow::Borrowed(text) => text.len(),
                        Cow::Owned(text) => text.capacity(),
                    };
                    if capacity.saturating_add(output_bytes(output, v.len())) > available {
                        return Err(invalid("aggregate text exceeds GROUP BY byte capacity"));
                    }
                    Datum::Text(Cow::Owned(v.into_owned()))
                }
            };
        }
        self.count = count;
        Ok(())
    }

    pub(in crate::projection) fn finalize(
        self,
        signature: ProjectionStateType,
    ) -> TelemetryResult<Value> {
        let (kind, nullable) = signature.result();
        if signature.function == Function::Count {
            return Ok(Value::UInt64(self.count));
        }
        if self.count == 0 {
            if nullable {
                return Ok(Value::Null);
            }
            if signature.function == Function::Avg {
                return Ok(Value::Float64(f64::NAN));
            }
            return Ok(kind.default_value());
        }
        if signature.function == Function::Avg {
            let total = match self.value {
                Datum::Signed(v) => v as f64,
                Datum::Unsigned(v) => v as f64,
                Datum::Float(v) => v,
                _ => return Err(corrupt()),
            };
            return Ok(Value::Float64(total / self.count as f64));
        }
        Ok(match (kind, self.value) {
            (Type::Bool, Datum::Bool(v)) => Value::Bool(v),
            (Type::Int32, Datum::Signed(v)) => Value::Int32(v.try_into().map_err(|_| overflow())?),
            (Type::Int64, Datum::Signed(v)) => Value::Int64(v.try_into().map_err(|_| overflow())?),
            (Type::UInt32, Datum::Unsigned(v)) => {
                Value::UInt32(v.try_into().map_err(|_| overflow())?)
            }
            (Type::UInt64, Datum::Unsigned(v)) => {
                Value::UInt64(v.try_into().map_err(|_| overflow())?)
            }
            (Type::Float64, Datum::Float(v)) => Value::Float64(v),
            (Type::String, Datum::Text(v)) => Value::String(v.into_owned()),
            _ => return Err(corrupt()),
        })
    }
}

fn overflow() -> TelemetryError {
    invalid("aggregate exceeds its representable range")
}
