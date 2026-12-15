//! Mergeable state signatures are part of the target schema and its digest.
//! A nullable input is represented in the signature, never by a NULL state.

use std::fmt::{self, Display, Formatter};

use super::*;
use ProjectionFunction as Function;
use ProjectionType as Type;

mod accumulator;
mod buffer;
mod codec;
#[cfg(test)]
mod tests;
pub(super) use accumulator::Accumulator;

/// Aggregate functions available as paired State and Merge expressions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[repr(u8)]
pub enum ProjectionFunction {
    /// Count present values, or all rows with no argument.
    Count = 1,
    /// Sum integer or floating-point values.
    Sum = 2,
    /// Least present value of the input type.
    Min = 3,
    /// Greatest present value of the input type.
    Max = 4,
    /// Divide the combined total by the combined sample count once.
    Avg = 5,
}

impl ProjectionFunction {
    pub(super) fn name(self) -> &'static str {
        match self {
            Self::Count => "count",
            Self::Sum => "sum",
            Self::Min => "min",
            Self::Max => "max",
            Self::Avg => "avg",
        }
    }

    pub(super) fn parse(name: &str) -> TelemetryResult<Self> {
        match name {
            "count" => Ok(Self::Count),
            "sum" => Ok(Self::Sum),
            "min" => Ok(Self::Min),
            "max" => Ok(Self::Max),
            "avg" => Ok(Self::Avg),
            _ => Err(invalid("unsupported aggregate state function")),
        }
    }
}

// Keep the signature non-recursive and give each scalar a stable codec tag.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[repr(u8)]
enum Argument {
    Rows = 0,
    Bool = 1,
    Int32 = 2,
    UInt32 = 3,
    Int64 = 4,
    UInt64 = 5,
    Float64 = 6,
    String = 7,
}

/// Function and input type of a stored aggregate. The type of the finalized
/// scalar alone is insufficient to validate a merge.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProjectionStateType {
    function: Function,
    argument: Argument,
    nullable: bool,
}

/// Private, versioned projection storage. Transfer between targets only with
/// matching signatures. The payload is specific to this engine.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProjectionState(#[serde(with = "buffer")] buffer::Payload);

impl ProjectionStateType {
    /// Bind one scalar input or pass None for countState().
    pub fn new(function: Function, input: Option<&ProjectionColumn>) -> Result<Self, LokiApiError> {
        Self::bind(function, input).map_err(api_error)
    }

    /// The matching finalizer.
    #[must_use]
    pub fn function(self) -> Function {
        self.function
    }

    pub(super) fn bind(
        function: Function,
        input: Option<&ProjectionColumn>,
    ) -> TelemetryResult<Self> {
        let argument = match input.map(|field| field.kind) {
            None => Argument::Rows,
            Some(Type::Bool) => Argument::Bool,
            Some(Type::Int32) => Argument::Int32,
            Some(Type::UInt32) => Argument::UInt32,
            Some(Type::Int64) => Argument::Int64,
            Some(Type::UInt64) => Argument::UInt64,
            Some(Type::Float64) => Argument::Float64,
            Some(Type::String) => Argument::String,
            Some(Type::AggregateFunction(_)) => return Err(invalid("State requires a scalar")),
        };
        let signature = Self {
            function,
            argument,
            nullable: input.is_some_and(|field| field.nullable),
        };
        signature.validate()?;
        Ok(signature)
    }

    pub(super) fn validate(self) -> TelemetryResult<()> {
        if self.argument == Argument::Rows && (self.function != Function::Count || self.nullable) {
            return Err(invalid("only countState accepts an empty argument list"));
        }
        if matches!(self.function, Function::Sum | Function::Avg)
            && matches!(self.argument, Argument::Bool | Argument::String)
        {
            return Err(invalid("sumState and avgState require numeric input"));
        }
        Ok(())
    }

    pub(super) fn result(self) -> (Type, bool) {
        use Argument::*;
        let kind = match (self.function, self.argument) {
            (Function::Count, _) => return (Type::UInt64, false),
            (Function::Avg, _) => Type::Float64,
            (Function::Sum, Int32 | Int64) => Type::Int64,
            (Function::Sum, UInt32 | UInt64) => Type::UInt64,
            (_, Bool) => Type::Bool,
            (_, Int32) => Type::Int32,
            (_, UInt32) => Type::UInt32,
            (_, Int64) => Type::Int64,
            (_, UInt64 | Rows) => Type::UInt64,
            (_, Float64) => Type::Float64,
            (_, String) => Type::String,
        };
        (kind, self.nullable)
    }
}

impl Display for ProjectionStateType {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "AggregateFunction({}", self.function.name())?;
        if self.argument != Argument::Rows {
            if self.nullable {
                write!(f, ", Nullable({:?})", self.argument)?;
            } else {
                write!(f, ", {:?}", self.argument)?;
            }
        }
        write!(f, ")")
    }
}
