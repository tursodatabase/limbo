//! The functions that run the arithmetic operators of numeric. They read an
//! integer, a REAL, text (which may be NaN or an infinity) or a stored numeric,
//! and give the text that a numeric column reads.

use turso_core::dialect::ScalarFuncContext;
use turso_core::native_ext::{FunctionArity, ScalarCall, ScalarFunction};
use turso_core::types::IOResultOr;
use turso_core::{
    numeric_arithmetic, ExternalFunc, IOResult, NumericOperator, OpenOptions, Register, Result,
    Value,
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
struct NumericFunction(NumericOperator);

impl ScalarFunction for NumericFunction {
    type Call = Self;

    fn create_call(&self) -> Result<Self::Call> {
        Ok(*self)
    }
}

impl ScalarCall for NumericFunction {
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

pub(crate) fn register_numeric_operator_functions(mut options: OpenOptions) -> OpenOptions {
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
            NumericFunction(operator),
        )
        .expect("an operator function takes one or two arguments");
        options = options.extension_function(function);
    }
    options
}
