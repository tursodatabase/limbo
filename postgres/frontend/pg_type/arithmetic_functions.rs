//! The functions `abs`, `ceil`, `ceiling`, `div`, `floor`, `gcd`, `lcm`, `mod`,
//! `round`, `sign` and `trunc` for the number types and for macaddr. A call
//! runs the row of pg_proc that PostgreSQL picks for the types of its
//! arguments, and the function of that row is named `pg_proc_` and its oid.
//! The code follows int.c, int8.c, float.c, numeric.c and mac.c.

use super::operator_function::{register_functions, Step};
use crate::catalog::pg_type_oid;
use crate::error::{sqlstate_error, sqlstate_error_with_hint};
use crate::functions::undefined_function;
use crate::operators::operand_type_name;
use std::sync::{Arc, LazyLock};
use turso_core::alloc::TursoTryWithCapacityExt;
use turso_core::dialect::{ChosenFunction, EngineType, FunctionChoice, OperandType};
use turso_core::native_ext::FunctionArity;
use turso_core::{
    ast, numeric_arithmetic, numeric_function, Numeric, NumericFunction, NumericOperator,
    OpenOptions, Register, Result, Value, ValueBlob,
};
use turso_pg_catalog::PG_PROC;
use turso_pg_parser::sqlstate::{
    SQLSTATE_DIVISION_BY_ZERO, SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE,
};

const SQLSTATE_AMBIGUOUS_FUNCTION: &str = "42725";

const NAMES: [&str; 11] = [
    "abs", "ceil", "ceiling", "div", "floor", "gcd", "lcm", "mod", "round", "sign", "trunc",
];

/// Whether PostgreSQL has a function of this name in this file.
pub(crate) fn is_arithmetic_function_name(name: &str) -> bool {
    NAMES.contains(&name)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Int2,
    Int4,
    Int8,
    Float4,
    Float8,
    Numeric,
    Macaddr,
    Macaddr8,
}

impl Kind {
    fn from_oid(oid: u32) -> Option<Self> {
        Some(match oid {
            21 => Self::Int2,
            23 => Self::Int4,
            20 => Self::Int8,
            700 => Self::Float4,
            701 => Self::Float8,
            1700 => Self::Numeric,
            829 => Self::Macaddr,
            774 => Self::Macaddr8,
            _ => return None,
        })
    }

    fn from_type_name(name: &str) -> Option<Self> {
        pg_type_oid(name).and_then(|oid| Self::from_oid(u32::try_from(oid).ok()?))
    }

    /// The name of the registered type that a cast to this kind uses.
    fn registered_name(self) -> &'static str {
        match self {
            Self::Int2 => "smallint",
            Self::Int4 => "int4",
            Self::Int8 => "bigint",
            Self::Float4 => "float4",
            Self::Float8 => "float8",
            Self::Numeric => "numeric",
            Self::Macaddr => "macaddr",
            Self::Macaddr8 => "macaddr8",
        }
    }

    /// The name that the messages of PostgreSQL give an integer type.
    fn integer_name(self) -> &'static str {
        match self {
            Self::Int2 => "smallint",
            Self::Int4 => "integer",
            Self::Int8 => "bigint",
            _ => unreachable!("only an integer type has an integer name"),
        }
    }

    fn integer_bounds(self) -> (i64, i64) {
        match self {
            Self::Int2 => (i64::from(i16::MIN), i64::from(i16::MAX)),
            Self::Int4 => (i64::from(i32::MIN), i64::from(i32::MAX)),
            Self::Int8 => (i64::MIN, i64::MAX),
            _ => unreachable!("only an integer type has bounds"),
        }
    }

    fn contains(self, value: i64) -> bool {
        let (minimum, maximum) = self.integer_bounds();
        (minimum..=maximum).contains(&value)
    }

    fn is_number(self) -> bool {
        !matches!(self, Self::Macaddr | Self::Macaddr8)
    }

    /// The category of the type in pg_type: `N` for a number, `U` for macaddr.
    fn category(self) -> char {
        if self.is_number() {
            'N'
        } else {
            'U'
        }
    }

    fn is_preferred(self) -> bool {
        self == Self::Float8
    }

    /// Whether pg_cast has an implicit cast from this kind to `target`.
    fn casts_implicitly_to(self, target: Self) -> bool {
        use Kind::{Float4, Float8, Int2, Int4, Int8, Numeric};
        matches!(
            (self, target),
            (Int2, Int4 | Int8 | Float4 | Float8 | Numeric)
                | (Int4, Int8 | Float4 | Float8 | Numeric)
                | (Int8, Float4 | Float8 | Numeric)
                | (Float4, Float8)
                | (Numeric, Float4 | Float8)
        )
    }
}

/// A row of pg_proc that this file runs.
struct Row {
    oid: u32,
    name: &'static str,
    args: Vec<Kind>,
    result: Kind,
}

static ROWS: LazyLock<Vec<Row>> = LazyLock::new(|| {
    PG_PROC
        .iter()
        .filter(|row| NAMES.contains(&row.proname))
        .filter_map(|row| {
            let args = row
                .proargtypes
                .iter()
                .map(|oid| Kind::from_oid(*oid))
                .collect::<Option<Vec<_>>>()?;
            Some(Row {
                oid: row.oid,
                name: row.proname,
                args,
                result: Kind::from_oid(row.prorettype)?,
            })
        })
        .collect()
});

/// What a call knows about an argument.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Operand {
    Known { kind: Kind, registered: bool },
    Unknown,
    Other,
}

impl Operand {
    /// FIXME(registered-types): An integer that has no registered type is taken to be an int4, a real a float8 and a decimal a numeric, as the operators do. An `integer` that is a bigint, or a real that is a float4, runs the row of the wrong type. A type for each value replaces this.
    fn of(arg: &OperandType) -> Self {
        match arg {
            OperandType::StringLiteral(_) | OperandType::Untyped | OperandType::Unnamed => {
                Self::Unknown
            }
            OperandType::Registered(ty) if ty.array_dimensions == 0 => {
                match Kind::from_type_name(&ty.name) {
                    Some(kind) => Self::Known {
                        kind,
                        registered: true,
                    },
                    None => Self::Other,
                }
            }
            OperandType::Engine {
                ty,
                array_dimensions: 0,
            } => match ty {
                EngineType::Integer => Self::engine(Kind::Int4),
                EngineType::Real => Self::engine(Kind::Float8),
                EngineType::Decimal | EngineType::Number => Self::engine(Kind::Numeric),
                EngineType::Text | EngineType::Blob => Self::Other,
            },
            _ => Self::Other,
        }
    }

    fn engine(kind: Kind) -> Self {
        Self::Known {
            kind,
            registered: false,
        }
    }

    fn kind(self) -> Option<Kind> {
        match self {
            Self::Known { kind, .. } => Some(kind),
            _ => None,
        }
    }

    fn converts_to(self, target: Kind) -> bool {
        match self {
            Self::Known { kind, .. } => kind == target || kind.casts_implicitly_to(target),
            Self::Unknown => true,
            Self::Other => false,
        }
    }
}

/// FIXME(pg-catalog): This is `func_get_detail` of PostgreSQL restricted to the rows of this file and to the number types, with their implicit casts written out. A lookup of the argument types in pg_proc, with the implicit casts of pg_cast, replaces it.
/// The choice of the row that PostgreSQL runs for a call of `name`, and the
/// casts of its arguments and of its result.
pub(crate) fn choose_arithmetic_function(
    name: &str,
    args: &[OperandType],
) -> Result<FunctionChoice> {
    if let Some(domain) = args.iter().find(|arg| is_unregistered_type(arg)) {
        return Err(sqlstate_error(
            SQLSTATE_FEATURE_NOT_SUPPORTED,
            format!(
                "function {name}({}) is not supported",
                operand_type_name(domain)
            ),
            None,
        ));
    }
    let operands: Vec<Operand> = args.iter().map(Operand::of).collect();
    let candidates: Vec<&Row> = ROWS
        .iter()
        .filter(|row| {
            row.name == name
                && row.args.len() == operands.len()
                && operands
                    .iter()
                    .zip(&row.args)
                    .all(|(operand, kind)| operand.converts_to(*kind))
        })
        .collect();
    let row = match select_candidate(&operands, candidates) {
        Selection::One(row) => row,
        Selection::None => return Err(no_function(name, args)),
        Selection::Ambiguous => return Err(ambiguous_function(name, args)),
    };
    let literal_integer = row.result == Kind::Int4
        && operands.iter().any(|operand| {
            matches!(
                operand,
                Operand::Known {
                    kind: Kind::Int4,
                    registered: false
                }
            )
        });
    Ok(FunctionChoice::Chosen(ChosenFunction {
        function: Some(function_name(row.oid, literal_integer)),
        cast_args: operands
            .iter()
            .zip(&row.args)
            .map(|(operand, kind)| match operand {
                Operand::Known {
                    kind: known,
                    registered,
                } if known == kind && (*registered || literal_integer) => None,
                _ => Some(type_named(kind.registered_name())),
            })
            .collect(),
        cast_result: (!literal_integer).then(|| type_named(row.result.registered_name())),
    }))
}

/// The name of the function that runs the row `oid`. The variant for an
/// integer literal runs an int4 row on values of any size, as PostgreSQL does
/// when it reads a number that does not fit in an int4 as an int8.
fn function_name(oid: u32, literal_integer: bool) -> String {
    if literal_integer {
        format!("pg_proc_{oid}_literal")
    } else {
        format!("pg_proc_{oid}")
    }
}

fn is_unregistered_type(arg: &OperandType) -> bool {
    matches!(arg, OperandType::Registered(ty)
        if ty.array_dimensions == 0 && pg_type_oid(&ty.name).is_none())
}

fn type_named(name: &str) -> ast::Type {
    ast::Type {
        name: name.to_string(),
        size: None,
        array_dimensions: 0,
    }
}

enum Selection<'a> {
    One(&'a Row),
    None,
    Ambiguous,
}

/// `func_select_candidate` of parse_func.c.
fn select_candidate<'a>(operands: &[Operand], mut candidates: Vec<&'a Row>) -> Selection<'a> {
    match candidates.len() {
        0 => return Selection::None,
        1 => return Selection::One(candidates[0]),
        _ => {}
    }
    keep_best(&mut candidates, |row| {
        count(operands, row, |operand, kind| operand.kind() == Some(kind))
    });
    if let [row] = candidates[..] {
        return Selection::One(row);
    }
    keep_best(&mut candidates, |row| {
        count(operands, row, |operand, kind| {
            operand.kind().is_some_and(|known| {
                known == kind || (known.category() == kind.category() && kind.is_preferred())
            })
        })
    });
    if let [row] = candidates[..] {
        return Selection::One(row);
    }
    if !operands.contains(&Operand::Unknown) {
        return Selection::None;
    }
    if let Some(row) = keep_by_category_of_unknowns(operands, &mut candidates) {
        return Selection::One(row);
    }
    match known_type_for_unknowns(operands, &candidates) {
        Some(row) => Selection::One(row),
        None => Selection::Ambiguous,
    }
}

fn count(operands: &[Operand], row: &Row, matches: impl Fn(Operand, Kind) -> bool) -> usize {
    operands
        .iter()
        .zip(&row.args)
        .filter(|(operand, kind)| matches(**operand, **kind))
        .count()
}

/// Keeps the candidates that have the highest score.
fn keep_best(candidates: &mut Vec<&Row>, score: impl Fn(&Row) -> usize) {
    let best = candidates.iter().map(|row| score(row)).max().unwrap_or(0);
    candidates.retain(|row| score(row) == best);
}

/// The step of `func_select_candidate` that gives each argument of unknown
/// type the category of the types that the candidates take there.
fn keep_by_category_of_unknowns<'a>(
    operands: &[Operand],
    candidates: &mut Vec<&'a Row>,
) -> Option<&'a Row> {
    let mut slots = Vec::new();
    for (index, operand) in operands.iter().enumerate() {
        if *operand != Operand::Unknown {
            continue;
        }
        let category = candidates[0].args[index].category();
        if candidates
            .iter()
            .any(|row| row.args[index].category() != category)
        {
            return None;
        }
        let has_preferred = candidates.iter().any(|row| row.args[index].is_preferred());
        slots.push((index, category, has_preferred));
    }
    let kept: Vec<&Row> = candidates
        .iter()
        .copied()
        .filter(|row| {
            slots.iter().all(|(index, category, has_preferred)| {
                let kind = row.args[*index];
                kind.category() == *category && (!has_preferred || kind.is_preferred())
            })
        })
        .collect();
    if !kept.is_empty() {
        *candidates = kept;
    }
    match candidates[..] {
        [row] => Some(row),
        _ => None,
    }
}

/// The last step of `func_select_candidate`: when every known argument has
/// the same type, the unknown ones are that type too.
fn known_type_for_unknowns<'a>(operands: &[Operand], candidates: &[&'a Row]) -> Option<&'a Row> {
    let mut known = operands.iter().filter_map(|operand| operand.kind());
    let first = known.next()?;
    if known.any(|kind| kind != first) {
        return None;
    }
    let mut accepted = candidates.iter().copied().filter(|row| {
        row.args
            .iter()
            .all(|kind| first == *kind || first.casts_implicitly_to(*kind))
    });
    let row = accepted.next()?;
    accepted.next().is_none().then_some(row)
}

fn no_function(name: &str, args: &[OperandType]) -> turso_core::LimboError {
    let names: Vec<String> = args.iter().map(operand_type_name).collect();
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    undefined_function(name, &names)
}

fn ambiguous_function(name: &str, args: &[OperandType]) -> turso_core::LimboError {
    let names: Vec<String> = args.iter().map(operand_type_name).collect();
    sqlstate_error_with_hint(
        SQLSTATE_AMBIGUOUS_FUNCTION,
        format!("function {name}({}) is not unique", names.join(", ")),
        "Could not choose a best candidate function. You might need to add explicit type casts.",
    )
}

pub(crate) fn register_arithmetic_functions(options: OpenOptions) -> OpenOptions {
    let typed = ROWS.iter().map(|row| {
        let oid = row.oid;
        let step: Step<Value> = Arc::new(move |args| run_unless_null(oid, false, args));
        (
            function_name(oid, false),
            FunctionArity::Exact(row.args.len()),
            step,
        )
    });
    let literal = ROWS
        .iter()
        .filter(|row| row.result == Kind::Int4)
        .map(|row| {
            let oid = row.oid;
            let step: Step<Option<i64>> = Arc::new(move |args| {
                Ok(match run_unless_null(oid, true, args)? {
                    Value::Numeric(Numeric::Integer(integer)) => Some(integer),
                    _ => None,
                })
            });
            (
                function_name(oid, true),
                FunctionArity::Exact(row.args.len()),
                step,
            )
        });
    let unchosen = NAMES.iter().map(|name| {
        let arity = match *name {
            "abs" | "ceil" | "ceiling" | "floor" | "sign" => FunctionArity::Exact(1),
            "round" | "trunc" => FunctionArity::OneOf(&[1, 2]),
            _ => FunctionArity::Exact(2),
        };
        let name = *name;
        let step: Step<Value> = Arc::new(move |_| {
            Err(sqlstate_error(
                SQLSTATE_FEATURE_NOT_SUPPORTED,
                format!("function {name} was called without a choice of its row"),
                None,
            ))
        });
        (name.to_string(), arity, step)
    });
    let options = register_functions(options, unchosen);
    register_functions(register_functions(options, typed), literal)
}

fn run_unless_null(oid: u32, literal_integer: bool, args: &[Register]) -> Result<Value> {
    let mut values = Vec::with_capacity(args.len());
    for arg in args {
        if matches!(arg.get_value(), Value::Null) {
            return Ok(Value::Null);
        }
        values.push(arg.get_value());
    }
    run(oid, literal_integer, &values)
}

/// Runs the row `oid` on arguments that are not NULL.
fn run(oid: u32, literal_integer: bool, args: &[&Value]) -> Result<Value> {
    let int4 = || int4_kind(literal_integer, args);
    match oid {
        1394 | 1395 => float_function(args, f64::abs),
        1396 => integer_abs(Kind::Int8, args),
        1397 => integer_abs(int4()?, args),
        1398 => integer_abs(Kind::Int2, args),
        1705 => numeric_function(NumericFunction::Absolute, args[0], None),
        1711 | 2167 => numeric_function(NumericFunction::Ceiling, args[0], None),
        2308 | 2320 => float_function(args, f64::ceil),
        1973 => numeric_arithmetic(NumericOperator::DivideTruncated, args[0], Some(args[1])),
        1712 => numeric_function(NumericFunction::Floor, args[0], None),
        2309 => float_function(args, f64::floor),
        5044 => integer_gcd(int4()?, args),
        5045 => integer_gcd(Kind::Int8, args),
        5048 => numeric_arithmetic(
            NumericOperator::GreatestCommonDivisor,
            args[0],
            Some(args[1]),
        ),
        5046 => integer_lcm(int4()?, args),
        5047 => integer_lcm(Kind::Int8, args),
        5049 => numeric_arithmetic(NumericOperator::LeastCommonMultiple, args[0], Some(args[1])),
        940 | 941 | 947 => integer_mod(args),
        1728 => numeric_arithmetic(NumericOperator::Remainder, args[0], Some(args[1])),
        1342 => float_function(args, f64::round_ties_even),
        1707 => numeric_function(NumericFunction::Round, args[0], Some(args[1])),
        1708 => numeric_function(NumericFunction::Round, args[0], None),
        1706 => numeric_function(NumericFunction::Sign, args[0], None),
        2310 => float_function(args, float_sign),
        753 => macaddr_trunc(args, 6),
        4112 => macaddr_trunc(args, 8),
        1343 => float_function(args, f64::trunc),
        1709 => numeric_function(NumericFunction::Truncate, args[0], Some(args[1])),
        1710 => numeric_function(NumericFunction::Truncate, args[0], None),
        _ => unreachable!("pg_proc row {oid} is not a function of this file"),
    }
}

/// The integer type that an int4 row runs on. A number that PostgreSQL reads as
/// an int8 literal, one that does not fit in an int4, makes it an int8.
fn int4_kind(literal_integer: bool, args: &[&Value]) -> Result<Kind> {
    for arg in args {
        let value = integer(arg)?;
        if literal_integer && !Kind::Int4.contains(value) {
            return Ok(Kind::Int8);
        }
    }
    Ok(Kind::Int4)
}

fn integer(value: &Value) -> Result<i64> {
    match value {
        Value::Numeric(Numeric::Integer(integer)) => Ok(*integer),
        other => Err(turso_core::LimboError::InternalError(format!(
            "an integer function got {other}"
        ))),
    }
}

fn float(value: &Value) -> Result<f64> {
    match value {
        Value::Numeric(Numeric::Float(float)) => Ok(f64::from(*float)),
        other => Err(turso_core::LimboError::InternalError(format!(
            "a float function got {other}"
        ))),
    }
}

fn float_function(args: &[&Value], function: fn(f64) -> f64) -> Result<Value> {
    Ok(Value::from_f64(function(float(args[0])?)))
}

/// `dsign`: 1, -1 or 0, and 0 for a NaN.
fn float_sign(value: f64) -> f64 {
    if value > 0.0 {
        1.0
    } else if value < 0.0 {
        -1.0
    } else {
        0.0
    }
}

fn integer_out_of_range(kind: Kind) -> turso_core::LimboError {
    sqlstate_error(
        SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE,
        format!("{} out of range", kind.integer_name()),
        None,
    )
}

/// `int2abs`, `int4abs` and `int8abs`.
fn integer_abs(kind: Kind, args: &[&Value]) -> Result<Value> {
    let value = integer(args[0])?;
    if value == kind.integer_bounds().0 {
        return Err(integer_out_of_range(kind));
    }
    Ok(Value::from_i64(value.abs()))
}

/// `int2mod`, `int4mod` and `int8mod`.
fn integer_mod(args: &[&Value]) -> Result<Value> {
    let (dividend, divisor) = (integer(args[0])?, integer(args[1])?);
    if divisor == 0 {
        return Err(sqlstate_error(
            SQLSTATE_DIVISION_BY_ZERO,
            "division by zero",
            None,
        ));
    }
    if divisor == -1 {
        return Ok(Value::from_i64(0));
    }
    Ok(Value::from_i64(dividend % divisor))
}

/// `int4gcd_internal` and `int8gcd_internal`.
fn gcd_of(kind: Kind, mut first: i64, mut second: i64) -> Result<i64> {
    let in_negative_space = |value: i64| if value < 0 { value } else { -value };
    if in_negative_space(first) > in_negative_space(second) {
        std::mem::swap(&mut first, &mut second);
    }
    if first == kind.integer_bounds().0 {
        if second == 0 || second == kind.integer_bounds().0 {
            return Err(integer_out_of_range(kind));
        }
        if second == -1 {
            return Ok(1);
        }
    }
    while second != 0 {
        (first, second) = (second, first % second);
    }
    Ok(first.abs())
}

fn integer_gcd(kind: Kind, args: &[&Value]) -> Result<Value> {
    let (first, second) = (integer(args[0])?, integer(args[1])?);
    Ok(Value::from_i64(gcd_of(kind, first, second)?))
}

/// `int4lcm` and `int8lcm`.
fn integer_lcm(kind: Kind, args: &[&Value]) -> Result<Value> {
    let (first, second) = (integer(args[0])?, integer(args[1])?);
    if first == 0 || second == 0 {
        return Ok(Value::from_i64(0));
    }
    let gcd = gcd_of(kind, first, second)?;
    let (minimum, maximum) = kind.integer_bounds();
    let product = i128::from(first / gcd) * i128::from(second);
    if product < i128::from(minimum)
        || product > i128::from(maximum)
        || product == i128::from(minimum)
    {
        return Err(integer_out_of_range(kind));
    }
    Ok(Value::from_i64(product.unsigned_abs() as i64))
}

/// `macaddr_trunc` and `macaddr8_trunc`: the last bytes set to zero.
fn macaddr_trunc(args: &[&Value], length: usize) -> Result<Value> {
    match args[0] {
        Value::Blob(bytes) if bytes.len() == length => {
            let mut truncated = ValueBlob::try_with_capacity_ext(length)?;
            truncated.extend_from_slice(&bytes[..3]);
            truncated.extend_from_slice(&[0; 5][..length - 3]);
            Ok(Value::from_blob(truncated))
        }
        other => Err(turso_core::LimboError::InternalError(format!(
            "a macaddr function got {other}"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn registered(name: &str) -> OperandType {
        OperandType::Registered(type_named(name))
    }

    fn engine(ty: EngineType) -> OperandType {
        OperandType::Engine {
            ty,
            array_dimensions: 0,
        }
    }

    fn literal() -> OperandType {
        OperandType::StringLiteral("1".to_string())
    }

    fn row_of(name: &str, args: &[OperandType]) -> Result<u32, String> {
        match choose_arithmetic_function(name, args).map_err(|error| error.to_string())? {
            FunctionChoice::Chosen(chosen) => Ok(chosen
                .function
                .unwrap()
                .strip_prefix("pg_proc_")
                .unwrap()
                .trim_end_matches("_literal")
                .parse()
                .unwrap()),
            FunctionChoice::LeftToTheEngine => Err("left to the engine".to_string()),
        }
    }

    fn integer_args(values: &[i64]) -> Vec<Value> {
        values.iter().map(|value| Value::from_i64(*value)).collect()
    }

    fn call(oid: u32, args: &[Value]) -> Result<Value, String> {
        let refs: Vec<&Value> = args.iter().collect();
        run(oid, false, &refs).map_err(|error| error.to_string())
    }

    #[test]
    fn an_integer_literal_that_is_not_an_int4_runs_the_row_as_an_int8() {
        let literal = |oid, values: &[i64]| {
            let values = integer_args(values);
            let refs: Vec<&Value> = values.iter().collect();
            run(oid, true, &refs).map_err(|error| error.to_string())
        };
        assert_eq!(
            literal(1397, &[-2147483648]),
            Err("integer out of range".to_string())
        );
        assert_eq!(
            literal(1397, &[3000000000]),
            Ok(Value::from_i64(3000000000))
        );
        assert_eq!(
            literal(5046, &[2147483647, 2]),
            Err("integer out of range".to_string())
        );
        assert_eq!(literal(5044, &[2147483648, 6]), Ok(Value::from_i64(2)));
    }

    #[test]
    fn a_registered_int4_keeps_the_int4_rules() {
        assert_eq!(
            call(1397, &integer_args(&[-2147483648])),
            Err("integer out of range".to_string())
        );
    }

    #[test]
    fn a_call_on_an_integer_literal_is_not_cast_to_an_int4() {
        let FunctionChoice::Chosen(chosen) =
            choose_arithmetic_function("abs", &[engine(EngineType::Integer)]).unwrap()
        else {
            panic!("a chosen function")
        };
        assert_eq!(chosen.function.as_deref(), Some("pg_proc_1397_literal"));
        assert!(chosen.cast_args.iter().all(Option::is_none));
        assert!(chosen.cast_result.is_none());
    }

    #[test]
    fn a_row_that_takes_the_exact_types_is_chosen() {
        assert_eq!(row_of("abs", &[registered("smallint")]), Ok(1398));
        assert_eq!(row_of("abs", &[registered("bigint")]), Ok(1396));
        assert_eq!(row_of("abs", &[registered("float4")]), Ok(1394));
        assert_eq!(
            row_of("mod", &[registered("int4"), registered("int4")]),
            Ok(941)
        );
    }

    #[test]
    fn a_float8_is_the_preferred_type_for_a_function_with_no_integer_row() {
        assert_eq!(row_of("ceil", &[registered("int4")]), Ok(2308));
        assert_eq!(row_of("round", &[registered("bigint")]), Ok(1342));
        assert_eq!(row_of("sign", &[registered("smallint")]), Ok(2310));
        assert_eq!(row_of("round", &[literal()]), Ok(1342));
        assert_eq!(row_of("abs", &[literal()]), Ok(1395));
    }

    #[test]
    fn mixed_integer_types_run_the_wider_row() {
        assert_eq!(
            row_of("mod", &[registered("smallint"), registered("int4")]),
            Ok(941)
        );
        assert_eq!(
            row_of("gcd", &[registered("int4"), registered("bigint")]),
            Ok(5045)
        );
    }

    #[test]
    fn a_numeric_with_a_scale_runs_the_row_of_numeric() {
        assert_eq!(
            row_of(
                "round",
                &[engine(EngineType::Decimal), engine(EngineType::Integer)]
            ),
            Ok(1707)
        );
        assert_eq!(row_of("round", &[registered("numeric")]), Ok(1708));
        assert_eq!(row_of("trunc", &[registered("numeric")]), Ok(1710));
    }

    #[test]
    fn a_float_has_no_row_with_a_scale() {
        let error = row_of(
            "round",
            &[registered("float8"), engine(EngineType::Integer)],
        )
        .expect_err("no row");
        assert!(error.contains("function round(double precision, integer) does not exist"));
    }

    #[test]
    fn two_unknown_arguments_are_ambiguous() {
        let error = row_of("mod", &[literal(), literal()]).expect_err("ambiguous");
        assert!(error.contains("function mod(unknown, unknown) is not unique"));
        assert_eq!(
            row_of("gcd", &[engine(EngineType::Integer), literal()]),
            Ok(5044)
        );
    }

    #[test]
    fn a_type_with_no_implicit_cast_to_a_number_has_no_row() {
        let error = row_of("abs", &[registered("text")]).expect_err("no row");
        assert!(error.contains("function abs(text) does not exist"));
        assert!(row_of("trunc", &[registered("macaddr")]).is_ok());
    }

    #[test]
    fn the_oids_of_the_rows_are_native() {
        for row in ROWS.iter() {
            assert!(
                crate::procs::PROCS
                    .iter()
                    .any(|proc| proc.oid == i64::from(row.oid)),
                "{} {} is not in NATIVE",
                row.name,
                row.oid
            );
        }
    }

    #[test]
    fn the_absolute_value_of_the_lowest_integer_fails() {
        for (oid, text) in [
            (1398, "smallint out of range"),
            (1397, "integer out of range"),
            (1396, "bigint out of range"),
        ] {
            let (minimum, _) = match oid {
                1398 => Kind::Int2,
                1397 => Kind::Int4,
                _ => Kind::Int8,
            }
            .integer_bounds();
            assert_eq!(call(oid, &integer_args(&[minimum])), Err(text.to_string()));
            assert_eq!(
                call(oid, &integer_args(&[minimum + 1])),
                Ok(Value::from_i64(-(minimum + 1)))
            );
        }
    }

    #[test]
    fn mod_of_an_integer_follows_the_sign_of_the_dividend() {
        assert_eq!(call(941, &integer_args(&[-7, 3])), Ok(Value::from_i64(-1)));
        assert_eq!(call(941, &integer_args(&[7, -3])), Ok(Value::from_i64(1)));
        assert_eq!(
            call(947, &integer_args(&[i64::MIN, -1])),
            Ok(Value::from_i64(0))
        );
        assert!(call(940, &integer_args(&[1, 0]))
            .unwrap_err()
            .contains("division by zero"));
    }

    #[test]
    fn gcd_and_lcm_of_integers_follow_postgres() {
        let result = |oid, values: &[i64]| call(oid, &integer_args(values));
        assert_eq!(result(5044, &[12, 18]), Ok(Value::from_i64(6)));
        assert_eq!(result(5044, &[-12, 18]), Ok(Value::from_i64(6)));
        assert_eq!(result(5044, &[0, 0]), Ok(Value::from_i64(0)));
        assert_eq!(
            result(5044, &[i64::from(i32::MIN), -1]),
            Ok(Value::from_i64(1))
        );
        assert!(result(5044, &[i64::from(i32::MIN), 0])
            .unwrap_err()
            .contains("integer out of range"));
        assert!(result(5045, &[i64::MIN, i64::MIN])
            .unwrap_err()
            .contains("bigint out of range"));
        assert_eq!(result(5046, &[4, 6]), Ok(Value::from_i64(12)));
        assert_eq!(
            result(5046, &[0, i64::from(i32::MIN)]),
            Ok(Value::from_i64(0))
        );
        assert!(result(5046, &[i64::from(i32::MAX), 2])
            .unwrap_err()
            .contains("integer out of range"));
        assert!(result(5047, &[i64::MIN, 1])
            .unwrap_err()
            .contains("bigint out of range"));
    }

    #[test]
    fn floats_round_half_to_even_and_keep_the_sign_of_zero() {
        let result = |oid, value: f64| match call(oid, &[Value::from_f64(value)]).unwrap() {
            Value::Numeric(Numeric::Float(float)) => f64::from(float),
            other => panic!("{other}"),
        };
        assert_eq!(result(1342, 2.5), 2.0);
        assert_eq!(result(1342, 3.5), 4.0);
        assert_eq!(result(1342, -2.5), -2.0);
        assert!(result(1343, -0.5).is_sign_negative());
        assert!(result(2308, -0.5).is_sign_negative());
        assert_eq!(result(2310, f64::NAN), 0.0);
        assert_eq!(result(2310, -3.0), -1.0);
        assert_eq!(result(1395, f64::NEG_INFINITY), f64::INFINITY);
    }

    #[test]
    fn numeric_div_gcd_and_lcm_follow_postgres() {
        let numeric = |text: &str| turso_core::stored_numeric_from_text(text).unwrap();
        let text = |value: Value| match value {
            Value::Blob(blob) => turso_core::stored_numeric_text(blob.as_slice()).unwrap(),
            other => panic!("{other}"),
        };
        let run2 =
            |oid, left: &str, right: &str| call(oid, &[numeric(left), numeric(right)]).map(text);
        assert_eq!(run2(1973, "7.9", "2"), Ok("3".to_string()));
        assert_eq!(run2(1973, "-7.9", "2"), Ok("-3".to_string()));
        assert_eq!(run2(1973, "Infinity", "-2"), Ok("-Infinity".to_string()));
        assert_eq!(run2(1973, "5", "Infinity"), Ok("0".to_string()));
        assert!(run2(1973, "5", "0")
            .unwrap_err()
            .contains("division by zero"));
        assert_eq!(run2(5048, "12.0", "18"), Ok("6.0".to_string()));
        assert_eq!(run2(5048, "NaN", "18"), Ok("NaN".to_string()));
        assert_eq!(run2(5049, "4.5", "6"), Ok("18.0".to_string()));
        assert_eq!(run2(5049, "0", "6.50"), Ok("0.00".to_string()));
        assert_eq!(run2(5049, "-4", "6"), Ok("12".to_string()));
    }

    #[test]
    fn a_macaddr_keeps_its_first_three_bytes() {
        let bytes = Value::from_slice(&[1, 2, 3, 4, 5, 6]).unwrap();
        assert_eq!(
            call(753, &[bytes]),
            Ok(Value::from_slice(&[1, 2, 3, 0, 0, 0]).unwrap())
        );
    }
}
