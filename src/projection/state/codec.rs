//! The projection frame supplies the cell length and checksum. Each cell
//! carries its own version and signature as well, so a copied state cannot
//! be interpreted using an unrelated aggregate or argument type.

use std::borrow::Cow;

use super::*;
use accumulator::Datum;

const VERSION: u8 = 1;
pub(super) const HEADER: usize = 12;

impl ProjectionStateType {
    fn tag(self) -> [u8; 4] {
        [
            VERSION,
            self.function as u8,
            self.argument as u8,
            self.nullable as u8,
        ]
    }

    // Text payloads enter the budget only when an extremum wins.
    pub(in crate::projection) fn fixed_heap_bytes(self) -> usize {
        if self.function == Function::Count {
            return 0;
        }
        let width = match self.argument {
            Argument::Rows | Argument::String => 0,
            Argument::Bool => 1,
            Argument::Float64 => size_of::<f64>(),
            Argument::Int32 | Argument::UInt32 | Argument::Int64 | Argument::UInt64 => {
                size_of::<u128>()
            }
        };
        ProjectionState::heap_for(HEADER + width)
    }

    pub(in crate::projection) fn encode(self, state: &Accumulator<'_>) -> ProjectionValue {
        let mut header = [0; HEADER];
        header[..4].copy_from_slice(&self.tag());
        header[4..].copy_from_slice(&state.count.to_le_bytes());
        let encode = |payload: &[u8]| ProjectionState::from_parts(&header, payload);
        ProjectionValue::State(match &state.value {
            Datum::Empty => encode(&[]),
            Datum::Bool(v) => encode(&[u8::from(*v)]),
            Datum::Signed(v) => encode(&v.to_le_bytes()),
            Datum::Unsigned(v) => encode(&v.to_le_bytes()),
            Datum::Float(v) => encode(&v.to_le_bytes()),
            Datum::Text(v) => encode(v.as_bytes()),
        })
    }

    pub(in crate::projection) fn decode(self, raw: &[u8]) -> TelemetryResult<Accumulator<'_>> {
        let (header, payload) = raw.split_at_checked(HEADER).ok_or_else(corrupt)?;
        if header[..4] != self.tag() {
            return Err(corrupt());
        }
        let count = u64::from_le_bytes(exact(&header[4..])?);
        if self.function == Function::Count || count == 0 {
            if !payload.is_empty() {
                return Err(corrupt());
            }
            return Ok(Accumulator {
                count,
                value: Datum::Empty,
            });
        }
        // Reject impossible totals even if the enclosing object is well
        // formed. Extrema always fit the original input width.
        let samples = match self.function {
            Function::Avg | Function::Sum => count,
            _ => 1,
        };
        let value = match self.argument {
            Argument::Rows => return Err(corrupt()),
            Argument::Bool => match payload {
                [0] => Datum::Bool(false),
                [1] => Datum::Bool(true),
                _ => return Err(corrupt()),
            },
            Argument::Int32 | Argument::Int64 => {
                let n = i128::from_le_bytes(exact(payload)?);
                let (min, max) = match self.argument {
                    Argument::Int32 => (i128::from(i32::MIN), i128::from(i32::MAX)),
                    _ => (i128::from(i64::MIN), i128::from(i64::MAX)),
                };
                if n < min * i128::from(samples) || n > max * i128::from(samples) {
                    return Err(corrupt());
                }
                Datum::Signed(n)
            }
            Argument::UInt32 | Argument::UInt64 => {
                let n = u128::from_le_bytes(exact(payload)?);
                let max = match self.argument {
                    Argument::UInt32 => u128::from(u32::MAX),
                    _ => u128::from(u64::MAX),
                };
                if n > max * u128::from(samples) {
                    return Err(corrupt());
                }
                Datum::Unsigned(n)
            }
            Argument::Float64 => {
                let n = f64::from_le_bytes(exact(payload)?);
                if !n.is_finite() {
                    return Err(corrupt());
                }
                Datum::Float(n)
            }
            Argument::String => Datum::Text(Cow::Borrowed(
                std::str::from_utf8(payload).map_err(|_| corrupt())?,
            )),
        };
        Ok(Accumulator { count, value })
    }
}

fn exact<const N: usize>(raw: &[u8]) -> TelemetryResult<[u8; N]> {
    raw.try_into().map_err(|_| corrupt())
}
