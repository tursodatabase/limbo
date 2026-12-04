//! The functions that run the arithmetic operators of numeric. They read an
//! integer, a REAL, text (which may be NaN or an infinity) or a stored numeric,
//! and give a stored numeric.

use super::operator_function::{operator_arity, register_functions, Step};
use std::sync::Arc;
use turso_core::native_ext::{Aggregate, AggregateFunction};
use turso_core::types::IOResultOr;
use turso_core::{
    numeric_arithmetic, ExternalFunc, IOResult, NumericOperator, OpenOptions, Result, Value,
};

const FUNCTIONS: [(&str, NumericOperator); 6] = [
    ("pg_numeric_add", NumericOperator::Add),
    ("pg_numeric_sub", NumericOperator::Subtract),
    ("pg_numeric_mul", NumericOperator::Multiply),
    ("pg_numeric_div", NumericOperator::Divide),
    ("pg_numeric_mod", NumericOperator::Remainder),
    ("pg_numeric_neg", NumericOperator::Negate),
];

pub(crate) const NUMERIC_SUM: &str = "pg_numeric_sum";
pub(crate) const NUMERIC_AVG: &str = "pg_numeric_avg";

/// `sum` and `avg` of numbers, which give a numeric as PostgreSQL's
/// `numeric_sum` and `numeric_avg` do, from the integer types as well.
#[derive(Debug, Clone, Copy)]
struct NumericAggregate {
    average: bool,
}

#[derive(Debug)]
struct NumericTotal {
    average: bool,
    total: Option<Value>,
    count: i64,
}

impl AggregateFunction for NumericAggregate {
    type Accumulator = NumericTotal;

    fn create_accumulator(&self) -> Result<NumericTotal> {
        Ok(NumericTotal {
            average: self.average,
            total: None,
            count: 0,
        })
    }
}

impl Aggregate for NumericTotal {
    fn step(&mut self, args: &[Value]) -> IOResultOr<()> {
        let [value] = args else {
            unreachable!("sum and avg take one argument");
        };
        if matches!(value, Value::Null) {
            return Ok(IOResult::Done(()));
        }
        let total = match &self.total {
            Some(total) => numeric_arithmetic(NumericOperator::Add, total, Some(value))?,
            None => numeric_arithmetic(NumericOperator::Add, value, Some(&Value::from_i64(0)))?,
        };
        self.total = Some(total);
        self.count += 1;
        Ok(IOResult::Done(()))
    }

    fn finalize(&mut self) -> IOResultOr<Value> {
        let Some(total) = self.total.take() else {
            return Ok(IOResult::Done(Value::Null));
        };
        if !self.average {
            return Ok(IOResult::Done(total));
        }
        let count = Value::from_i64(self.count);
        Ok(IOResult::Done(numeric_arithmetic(
            NumericOperator::Divide,
            &total,
            Some(&count),
        )?))
    }
}

pub(crate) fn register_numeric_operator_functions(options: OpenOptions) -> OpenOptions {
    let arithmetic = FUNCTIONS.into_iter().map(|(name, operator)| {
        let step: Step<Value> = Arc::new(move |args| match args {
            [operand] => numeric_arithmetic(operator, operand.get_value(), None),
            [left, right] => {
                numeric_arithmetic(operator, left.get_value(), Some(right.get_value()))
            }
            _ => unreachable!("an operator has one or two operands"),
        });
        (
            name.to_string(),
            operator_arity(operator != NumericOperator::Negate),
            step,
        )
    });
    let mut options = register_functions(options, arithmetic);
    for (name, average) in [(NUMERIC_SUM, false), (NUMERIC_AVG, true)] {
        let function =
            ExternalFunc::new_native_aggregate(name.to_string(), 1, NumericAggregate { average })
                .expect("sum and avg take one argument");
        options = options.extension_function(function);
    }
    options
}
