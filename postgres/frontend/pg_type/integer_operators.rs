//! The functions that run PostgreSQL's operators on smallint, integer and
//! bigint, such as `int4pl` for `integer + integer` and `int48mul` for
//! `integer * bigint`.

use super::IntegerType;
use crate::error::sqlstate_error;
use turso_core::dialect::ScalarFuncContext;
use turso_core::native_ext::{FunctionArity, ScalarCall, ScalarFunction};
use turso_core::types::IOResultOr;
use turso_core::{
    ExternalFunc, IOResult, LimboError, Numeric, OpenOptions, Register, Result, Value,
};
use turso_pg_catalog::{PgProc, PG_OPERATOR};
use turso_pg_parser::sqlstate::SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE;

/// An operator on integers, and the types of its operands and of its result.
/// A prefix operator has only a right operand.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct IntegerOperator {
    kind: Kind,
    left: Option<IntegerType>,
    right: IntegerType,
    result: IntegerType,
    name: &'static str,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Add,
    Subtract,
    Multiply,
    Divide,
    Remainder,
    And,
    Or,
    ShiftLeft,
    ShiftRight,
    Negate,
    Not,
}

impl IntegerOperator {
    /// The operator that the function `name` of pg_proc runs.
    pub(crate) fn named(name: &str) -> Option<IntegerOperator> {
        Self::all().find(|operator| operator.name == name)
    }

    /// The pg_operator rows that take integers and give an integer.
    fn all() -> impl Iterator<Item = IntegerOperator> {
        PG_OPERATOR.iter().filter_map(|row| {
            let left = match row.oprleft {
                0 => None,
                oid => Some(IntegerType::of_oid(oid)?),
            };
            Some(IntegerOperator {
                kind: Kind::of(row.oprname, left.is_none())?,
                left,
                right: IntegerType::of_oid(row.oprright)?,
                result: IntegerType::of_oid(row.oprresult)?,
                name: PgProc::by_oid(row.oprcode)?.proname,
            })
        })
    }

    /// FIXME(registered-types): An integer written in the statement and the result of a function such as count(*) have no registered type, and are taken to be an integer (int4). So an operand outside the range of its type is such a value, and the result may then be any bigint, although the operator says its result is an integer: `i + 3000000000` is described as int4. A type for an integer literal by its value, and for a function result from prorettype of its pg_proc row, replace this.
    fn run(&self, left: Option<i64>, right: i64) -> Result<i64> {
        let operand_is_wider_than_its_type = !self.right.contains(right)
            || matches!((self.left, left), (Some(ty), Some(value)) if !ty.contains(value));
        let result_type = if operand_is_wider_than_its_type {
            IntegerType::Int8
        } else {
            self.result
        };
        let out_of_range = || {
            sqlstate_error(
                SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE,
                format!("{} out of range", result_type.sql_name()),
                None,
            )
        };
        let left = left.unwrap_or_default();
        let result = match self.kind {
            Kind::Add => left.checked_add(right),
            Kind::Subtract => left.checked_sub(right),
            Kind::Multiply => left.checked_mul(right),
            Kind::Divide | Kind::Remainder if right == 0 => {
                return Err(LimboError::DivisionByZero);
            }
            Kind::Divide => left.checked_div(right),
            // The remainder of the smallest integer by -1 is 0, where the
            // division overflows.
            Kind::Remainder => Some(left.checked_rem(right).unwrap_or(0)),
            Kind::And => Some(left & right),
            Kind::Or => Some(left | right),
            Kind::ShiftLeft | Kind::ShiftRight => Some(self.shift(left, right)),
            Kind::Negate => right.checked_neg(),
            Kind::Not => Some(!right),
        };
        result
            .filter(|result| result_type.contains(*result))
            .ok_or_else(out_of_range)
    }

    /// PostgreSQL shifts with the processor's instruction, which reads only
    /// the low bits of the count: 5 bits for a smallint or an integer, which
    /// it shifts as 32 bits, and 6 bits for a bigint. A smallint keeps the low
    /// 16 bits of the result.
    fn shift(&self, value: i64, count: i64) -> i64 {
        let left = self.kind == Kind::ShiftLeft;
        match self.result {
            IntegerType::Int8 => {
                let count = (count & 63) as u32;
                if left {
                    value.wrapping_shl(count)
                } else {
                    value >> count
                }
            }
            IntegerType::Int2 | IntegerType::Int4 => {
                let (value, count) = (value as i32, (count & 31) as u32);
                let shifted = if left {
                    value.wrapping_shl(count)
                } else {
                    value >> count
                };
                if self.result == IntegerType::Int2 {
                    i64::from(shifted as i16)
                } else {
                    i64::from(shifted)
                }
            }
        }
    }
}

impl Kind {
    fn of(symbol: &str, is_prefix: bool) -> Option<Kind> {
        Some(match (symbol, is_prefix) {
            ("+", false) => Kind::Add,
            ("-", false) => Kind::Subtract,
            ("*", false) => Kind::Multiply,
            ("/", false) => Kind::Divide,
            ("%", false) => Kind::Remainder,
            ("&", false) => Kind::And,
            ("|", false) => Kind::Or,
            ("<<", false) => Kind::ShiftLeft,
            (">>", false) => Kind::ShiftRight,
            ("-", true) => Kind::Negate,
            ("~", true) => Kind::Not,
            _ => return None,
        })
    }
}

impl ScalarFunction for IntegerOperator {
    type Call = Self;

    fn create_call(&self) -> Result<Self::Call> {
        Ok(*self)
    }
}

impl ScalarCall for IntegerOperator {
    type Output = Option<i64>;

    fn step(
        &mut self,
        _context: &ScalarFuncContext<'_>,
        args: &[Register],
    ) -> IOResultOr<Option<i64>> {
        let mut integers = Vec::with_capacity(args.len());
        for arg in args {
            match arg.get_value() {
                Value::Null => return Ok(IOResult::Done(None)),
                Value::Numeric(Numeric::Integer(integer)) => integers.push(*integer),
                other => {
                    return Err(Box::new(LimboError::InternalError(format!(
                        "{} got {other}, which is not an integer",
                        self.name
                    ))));
                }
            }
        }
        let result = match integers[..] {
            [right] => self.run(None, right)?,
            [left, right] => self.run(Some(left), right)?,
            _ => unreachable!("an operator has one or two operands"),
        };
        Ok(IOResult::Done(Some(result)))
    }
}

/// FIXME(pg-catalog): The functions are registered in the engine by name only. They are not rows of pg_proc with PostgreSQL's oids, argument types and return types, so `oprcode` of their pg_operator rows is 0 and a direct call such as `int4pl(1, 2)` returns an untyped integer. pg_proc rows under PostgreSQL's oids replace this.
pub(crate) fn register_integer_operator_functions(mut options: OpenOptions) -> OpenOptions {
    for operator in IntegerOperator::all() {
        let arity = if operator.left.is_some() { 2 } else { 1 };
        let function = ExternalFunc::new_native_scalar(
            operator.name.to_string(),
            FunctionArity::Exact(arity),
            true,
            operator,
        )
        .expect("an operator function takes one or two arguments");
        options = options.extension_function(function);
    }
    options
}

#[cfg(test)]
mod tests {
    use super::IntegerOperator;

    fn run(function: &str, left: i64, right: i64) -> Result<i64, String> {
        IntegerOperator::named(function)
            .unwrap()
            .run(Some(left), right)
            .map_err(|error| error.to_string())
    }

    #[test]
    fn the_functions_are_those_of_the_integer_arithmetic_rows() {
        let mut expected = Vec::new();
        for left in ["2", "4", "8"] {
            for right in ["2", "4", "8"] {
                let types = if left == right {
                    left.to_string()
                } else {
                    format!("{left}{right}")
                };
                for suffix in ["pl", "mi", "mul", "div"] {
                    expected.push(format!("int{types}{suffix}"));
                }
            }
            for suffix in ["mod", "and", "or", "shl", "shr", "um", "not"] {
                expected.push(format!("int{left}{suffix}"));
            }
        }
        expected.sort();
        let mut names: Vec<_> = IntegerOperator::all()
            .map(|operator| operator.name.to_string())
            .collect();
        names.sort();
        assert_eq!(names, expected);
    }

    #[test]
    fn the_result_has_the_wider_type_of_the_operands() {
        assert_eq!(run("int48pl", 2147483647, 1), Ok(2147483648));
        assert_eq!(run("int24mul", 32767, 2), Ok(65534));
        assert_eq!(
            run("int4pl", 2147483647, 1),
            Err("integer out of range".to_string())
        );
        assert_eq!(
            run("int2mul", 32767, 2),
            Err("smallint out of range".to_string())
        );
        assert_eq!(
            run("int82mi", i64::MIN, 1),
            Err("bigint out of range".to_string())
        );
    }

    #[test]
    fn division_overflows_only_for_the_smallest_integer_by_minus_one() {
        assert_eq!(run("int4div", 7, -2), Ok(-3));
        assert_eq!(run("int4mod", -7, 2), Ok(-1));
        assert_eq!(
            run("int4div", -2147483648, -1),
            Err("integer out of range".to_string())
        );
        assert_eq!(run("int8mod", i64::MIN, -1), Ok(0));
        assert!(run("int4div", 1, 0).is_err());
    }

    #[test]
    fn an_operand_outside_the_range_of_its_type_makes_the_result_a_bigint() {
        assert_eq!(run("int4pl", 1, 3000000000), Ok(3000000001));
        assert_eq!(
            run("int4pl", 1, i64::MAX),
            Err("bigint out of range".to_string())
        );
    }

    #[test]
    fn shifts_read_the_low_bits_of_the_count() {
        assert_eq!(run("int4shl", 1, 33), Ok(2));
        assert_eq!(run("int4shl", 1, 31), Ok(-2147483648));
        assert_eq!(run("int2shl", 1, 15), Ok(-32768));
        assert_eq!(run("int8shl", 1, 65), Ok(2));
        assert_eq!(run("int4shr", -8, 1), Ok(-4));
    }
}
