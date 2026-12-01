//! The functions that run the arithmetic operators of numeric. They read an
//! integer, a REAL, text (which may be NaN or an infinity) or a stored numeric,
//! and give a stored numeric.

use turso_core::dialect::ScalarFuncContext;
use turso_core::native_ext::{
    Aggregate, AggregateFunction, FunctionArity, ScalarCall, ScalarFunction,
};
use turso_core::types::IOResultOr;
use turso_core::{
    numeric_arithmetic, numeric_function, ExternalFunc, IOResult, NumericFunction, NumericOperator,
    OpenOptions, Register, Result, Value,
};

const FUNCTIONS: [(&str, NumericOperator); 6] = [
    ("pg_numeric_add", NumericOperator::Add),
    ("pg_numeric_sub", NumericOperator::Subtract),
    ("pg_numeric_mul", NumericOperator::Multiply),
    ("pg_numeric_div", NumericOperator::Divide),
    ("pg_numeric_mod", NumericOperator::Remainder),
    ("pg_numeric_neg", NumericOperator::Negate),
];

#[derive(Debug, Clone, Copy)]
struct ArithmeticFunction(NumericOperator);

impl ScalarFunction for ArithmeticFunction {
    type Call = Self;

    fn create_call(&self) -> Result<Self::Call> {
        Ok(*self)
    }
}

impl ScalarCall for ArithmeticFunction {
    type Output = Value;

    fn step(&mut self, _context: &ScalarFuncContext<'_>, args: &[Register]) -> IOResultOr<Value> {
        let result = match args {
            [operand] => numeric_arithmetic(self.0, operand.get_value(), None),
            [left, right] => numeric_arithmetic(self.0, left.get_value(), Some(right.get_value())),
            _ => unreachable!("an operator has one or two operands"),
        };
        Ok(IOResult::Done(result?))
    }
}

/// The functions of one numeric, such as `round(numeric, integer)`, named
/// `pg_numeric_` and the name of the function they replace.
const ROUNDING_FUNCTIONS: [(&str, NumericFunction); 7] = [
    ("abs", NumericFunction::Absolute),
    ("sign", NumericFunction::Sign),
    ("ceil", NumericFunction::Ceiling),
    ("ceiling", NumericFunction::Ceiling),
    ("floor", NumericFunction::Floor),
    ("trunc", NumericFunction::Truncate),
    ("round", NumericFunction::Round),
];

/// The name of the function that runs the function `name` of PostgreSQL on a
/// numeric, when there is one.
pub(crate) fn numeric_function_name(name: &str) -> Option<String> {
    let known = ROUNDING_FUNCTIONS.iter().any(|(known, _)| *known == name);
    (known || name == "mod").then(|| format!("pg_numeric_{name}"))
}

#[derive(Debug, Clone, Copy)]
struct RoundingFunction(NumericFunction);

impl ScalarFunction for RoundingFunction {
    type Call = Self;

    fn create_call(&self) -> Result<Self::Call> {
        Ok(*self)
    }
}

impl ScalarCall for RoundingFunction {
    type Output = Value;

    fn step(&mut self, _context: &ScalarFuncContext<'_>, args: &[Register]) -> IOResultOr<Value> {
        let result = match args {
            [value] => numeric_function(self.0, value.get_value(), None),
            [value, scale] => numeric_function(self.0, value.get_value(), Some(scale.get_value())),
            _ => unreachable!("a rounding function takes one or two arguments"),
        };
        Ok(IOResult::Done(result?))
    }
}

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

pub(crate) fn register_numeric_operator_functions(mut options: OpenOptions) -> OpenOptions {
    for (name, function) in ROUNDING_FUNCTIONS {
        let arity = match function {
            NumericFunction::Truncate | NumericFunction::Round => FunctionArity::OneOf(&[1, 2]),
            _ => FunctionArity::Exact(1),
        };
        let function = ExternalFunc::new_native_scalar(
            format!("pg_numeric_{name}"),
            arity,
            true,
            RoundingFunction(function),
        )
        .expect("a rounding function takes one or two arguments");
        options = options.extension_function(function);
    }
    for (name, average) in [(NUMERIC_SUM, false), (NUMERIC_AVG, true)] {
        let function =
            ExternalFunc::new_native_aggregate(name.to_string(), 1, NumericAggregate { average })
                .expect("sum and avg take one argument");
        options = options.extension_function(function);
    }
    for (name, operator) in FUNCTIONS {
        let arity = if operator == NumericOperator::Negate {
            1
        } else {
            2
        };
        let function = ExternalFunc::new_native_scalar(
            name.to_string(),
            FunctionArity::Exact(arity),
            true,
            ArithmeticFunction(operator),
        )
        .expect("an operator function takes one or two arguments");
        options = options.extension_function(function);
    }
    options
}
