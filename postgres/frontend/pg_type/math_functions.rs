//! The mathematical functions of PostgreSQL that take float8 or numeric:
//! which row of `pg_proc` a call runs, and the registration of the functions
//! that run the rows.

use super::float_math as float;
use super::numeric_math as numeric;
use super::numeric_var::Num;
use super::operator_function::{register_functions, Step};
use crate::functions::undefined_function;
use crate::operators::operand_type_name;
use std::sync::Arc;
use turso_core::dialect::{ChosenFunction, EngineType, FunctionChoice, OperandType};
use turso_core::native_ext::FunctionArity;
use turso_core::{ast, LimboError, OpenOptions, Register, Result, Value};
use turso_pg_parser::sqlstate::SQLSTATE_AMBIGUOUS_FUNCTION;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Ty {
    Int4,
    Int8,
    Float8,
    Numeric,
}

impl Ty {
    fn registered_name(self) -> &'static str {
        match self {
            Ty::Int4 => "int4",
            Ty::Int8 => "bigint",
            Ty::Float8 => "float8",
            Ty::Numeric => "numeric",
        }
    }
}

/// A row of pg_proc that tursopg runs: `function` is the function of the
/// frontend that runs it.
pub(super) struct Row {
    #[allow(dead_code)]
    pub oid: u32,
    pub name: &'static str,
    pub params: &'static [Ty],
    pub result: Ty,
    pub function: &'static str,
}

use Ty::{Float8, Int4, Int8, Numeric};

macro_rules! rows {
    ($(($oid:expr, $name:expr, [$($param:expr),*], $result:expr, $function:expr)),* $(,)?) => {
        pub(super) const ROWS: &[Row] = &[$(Row {
            oid: $oid,
            name: $name,
            params: &[$($param),*],
            result: $result,
            function: $function,
        }),*];
    };
}

rows! {
    (320, "width_bucket", [Float8, Float8, Float8, Int4], Int4, "pg_float8_width_bucket"),
    (1194, "log10", [Float8], Float8, "pg_float8_log10"),
    (1340, "log", [Float8], Float8, "pg_float8_log10"),
    (1341, "ln", [Float8], Float8, "pg_float8_ln"),
    (1344, "sqrt", [Float8], Float8, "pg_float8_sqrt"),
    (1345, "cbrt", [Float8], Float8, "pg_float8_cbrt"),
    (1346, "pow", [Float8, Float8], Float8, "pg_float8_power"),
    (1347, "exp", [Float8], Float8, "pg_float8_exp"),
    (1368, "power", [Float8, Float8], Float8, "pg_float8_power"),
    (1376, "factorial", [Int8], Numeric, "pg_numeric_factorial"),
    (1481, "log10", [Numeric], Numeric, "pg_numeric_log10"),
    (1600, "asin", [Float8], Float8, "pg_float8_asin"),
    (1601, "acos", [Float8], Float8, "pg_float8_acos"),
    (1602, "atan", [Float8], Float8, "pg_float8_atan"),
    (1603, "atan2", [Float8, Float8], Float8, "pg_float8_atan2"),
    (1604, "sin", [Float8], Float8, "pg_float8_sin"),
    (1605, "cos", [Float8], Float8, "pg_float8_cos"),
    (1606, "tan", [Float8], Float8, "pg_float8_tan"),
    (1607, "cot", [Float8], Float8, "pg_float8_cot"),
    (1608, "degrees", [Float8], Float8, "pg_float8_degrees"),
    (1609, "radians", [Float8], Float8, "pg_float8_radians"),
    (1610, "pi", [], Float8, "pg_float8_pi"),
    (1730, "sqrt", [Numeric], Numeric, "pg_numeric_sqrt"),
    (1732, "exp", [Numeric], Numeric, "pg_numeric_exp"),
    (1734, "ln", [Numeric], Numeric, "pg_numeric_ln"),
    (1736, "log", [Numeric, Numeric], Numeric, "pg_numeric_log"),
    (1738, "pow", [Numeric, Numeric], Numeric, "pg_numeric_power"),
    (1741, "log", [Numeric], Numeric, "pg_numeric_log10"),
    (2169, "power", [Numeric, Numeric], Numeric, "pg_numeric_power"),
    (2170, "width_bucket", [Numeric, Numeric, Numeric, Int4], Int4, "pg_numeric_width_bucket"),
    (2462, "sinh", [Float8], Float8, "pg_float8_sinh"),
    (2463, "cosh", [Float8], Float8, "pg_float8_cosh"),
    (2464, "tanh", [Float8], Float8, "pg_float8_tanh"),
    (2465, "asinh", [Float8], Float8, "pg_float8_asinh"),
    (2466, "acosh", [Float8], Float8, "pg_float8_acosh"),
    (2467, "atanh", [Float8], Float8, "pg_float8_atanh"),
    (2731, "asind", [Float8], Float8, "pg_float8_asind"),
    (2732, "acosd", [Float8], Float8, "pg_float8_acosd"),
    (2733, "atand", [Float8], Float8, "pg_float8_atand"),
    (2734, "atan2d", [Float8, Float8], Float8, "pg_float8_atan2d"),
    (2735, "sind", [Float8], Float8, "pg_float8_sind"),
    (2736, "cosd", [Float8], Float8, "pg_float8_cosd"),
    (2737, "tand", [Float8], Float8, "pg_float8_tand"),
    (2738, "cotd", [Float8], Float8, "pg_float8_cotd"),
    (3281, "scale", [Numeric], Int4, "pg_numeric_scale"),
    (5042, "min_scale", [Numeric], Int4, "pg_numeric_min_scale"),
    (5043, "trim_scale", [Numeric], Numeric, "pg_numeric_trim_scale"),
}

/// What is known about the type of an argument, as far as the resolution of
/// these functions needs.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Class {
    Int2,
    Int4,
    Int8,
    Float4,
    Float8,
    Numeric,
    Unknown,
    Unnamed,
    Other,
}

fn class_of(arg: &OperandType) -> Class {
    match arg {
        OperandType::Registered(ty) if ty.array_dimensions == 0 => {
            match ty.name.to_ascii_lowercase().as_str() {
                "smallint" | "int2" => Class::Int2,
                "int4" | "integer" | "int" => Class::Int4,
                "bigint" | "int8" => Class::Int8,
                "float4" | "real" => Class::Float4,
                "float8" | "double precision" => Class::Float8,
                "numeric" | "decimal" => Class::Numeric,
                _ => Class::Other,
            }
        }
        OperandType::Engine {
            ty,
            array_dimensions: 0,
        } => match ty {
            EngineType::Integer => Class::Int4,
            EngineType::Real => Class::Float8,
            EngineType::Number => Class::Unnamed,
            EngineType::Decimal => Class::Numeric,
            EngineType::Text | EngineType::Blob => Class::Unnamed,
        },
        OperandType::StringLiteral(_) => Class::Unknown,
        OperandType::Untyped | OperandType::Unnamed => Class::Unnamed,
        _ => Class::Other,
    }
}

/// Whether a value of class `class` converts to a parameter of type `ty`
/// without an explicit cast.
fn converts_implicitly(class: Class, ty: Ty) -> bool {
    match class {
        Class::Unknown | Class::Unnamed => true,
        Class::Other => false,
        Class::Int2 | Class::Int4 => true,
        Class::Int8 => ty != Ty::Int4,
        Class::Float4 | Class::Float8 => ty == Ty::Float8,
        Class::Numeric => matches!(ty, Ty::Float8 | Ty::Numeric),
    }
}

fn is_exact(class: Class, ty: Ty) -> bool {
    matches!(
        (class, ty),
        (Class::Int4, Ty::Int4)
            | (Class::Int8, Ty::Int8)
            | (Class::Float8, Ty::Float8)
            | (Class::Numeric, Ty::Numeric)
    )
}

/// FIXME(pg-catalog): This is the choice of a row of pg_proc among the rows of
/// these names, by the rules of `func_select_candidate` for the types that
/// the rows take. A lookup of the argument types in pg_proc, with the implicit
/// casts of pg_cast, replaces it.
/// The row that PostgreSQL runs for the call of `name` with `args`, `None`
/// when `name` is not one of these functions.
fn resolve(name: &str, args: &[OperandType]) -> Result<Option<&'static Row>> {
    let named: Vec<&Row> = ROWS.iter().filter(|row| row.name == name).collect();
    if named.is_empty() {
        return Ok(None);
    }
    let classes: Vec<Class> = args.iter().map(class_of).collect();
    let mut candidates: Vec<&'static Row> = ROWS
        .iter()
        .filter(|row| {
            row.name == name
                && row.params.len() == args.len()
                && row
                    .params
                    .iter()
                    .zip(&classes)
                    .all(|(ty, class)| converts_implicitly(*class, *ty))
        })
        .collect();
    let names = || -> Vec<String> { args.iter().map(operand_type_name).collect() };
    if candidates.is_empty() {
        let names = names();
        let names: Vec<&str> = names.iter().map(String::as_str).collect();
        return Err(undefined_function(name, &names));
    }
    let keep_best = |candidates: &mut Vec<&'static Row>, score: &dyn Fn(&Row) -> usize| {
        let best = candidates.iter().map(|row| score(row)).max().unwrap_or(0);
        candidates.retain(|row| score(row) == best);
    };
    if candidates.len() > 1 {
        let exact = |row: &Row| {
            row.params
                .iter()
                .zip(&classes)
                .filter(|(ty, class)| is_exact(**class, **ty))
                .count()
        };
        if candidates.iter().any(|row| exact(row) > 0) {
            keep_best(&mut candidates, &exact);
        }
    }
    if candidates.len() > 1 {
        let preferred = |row: &Row| {
            row.params
                .iter()
                .zip(&classes)
                .filter(|(ty, class)| {
                    !matches!(**class, Class::Unknown | Class::Unnamed)
                        && (is_exact(**class, **ty) || **ty == Ty::Float8)
                })
                .count()
        };
        keep_best(&mut candidates, &preferred);
    }
    if candidates.len() > 1 {
        let unknown_positions_preferred = |row: &Row| {
            row.params
                .iter()
                .zip(&classes)
                .filter(|(ty, class)| {
                    matches!(**class, Class::Unknown | Class::Unnamed) && **ty == Ty::Float8
                })
                .count()
        };
        keep_best(&mut candidates, &unknown_positions_preferred);
    }
    match candidates.as_slice() {
        [row] => Ok(Some(row)),
        _ => {
            let names = names();
            Err(crate::error::sqlstate_error_with_hint(
                SQLSTATE_AMBIGUOUS_FUNCTION,
                format!("function {name}({}) is not unique", names.join(", ")),
                "Could not choose a best candidate function. You might need to add explicit type casts.",
            ))
        }
    }
}

fn type_named(name: &str) -> ast::Type {
    ast::Type {
        name: name.to_string(),
        size: None,
        array_dimensions: 0,
    }
}

/// The choice of a call of one of these functions: the function of the
/// frontend that runs the row, with the arguments cast to the types of the
/// row and the result typed as the row says. `None` when `name` is not one of
/// these functions.
pub(crate) fn choose_math_function(
    name: &str,
    args: &[OperandType],
) -> Result<Option<FunctionChoice>> {
    let Some(row) = resolve(name, args)? else {
        return Ok(None);
    };
    let cast_args = row
        .params
        .iter()
        .zip(args)
        .map(|(ty, arg)| {
            let casts = match class_of(arg) {
                Class::Unknown => true,
                Class::Numeric => *ty == Ty::Float8,
                _ => false,
            };
            casts.then(|| type_named(ty.registered_name()))
        })
        .collect();
    Ok(Some(FunctionChoice::Chosen(ChosenFunction {
        function: Some(row.function.to_string()),
        cast_args,
        cast_result: Some(type_named(row.result.registered_name())),
    })))
}

/// Whether `name` is one of these functions.
pub(crate) fn is_math_function(name: &str) -> bool {
    let name = name.to_ascii_lowercase();
    ROWS.iter().any(|row| row.name == name)
}

type Registration = (String, FunctionArity, Step<Value>);

/// The error for an argument whose stored form is not that of the type of the row.
///
/// FIXME(pg-catalog): The type of an argument that is a call or an aggregate is not known when the call is chosen, so the row comes from the other arguments and the stored form of the value tells the type here. PostgreSQL runs the row of the type of the argument. Typed results of calls and aggregates replace this.
fn refuse_type(function: &str, argument: &str) -> LimboError {
    let name = function
        .strip_prefix("pg_float8_")
        .or_else(|| function.strip_prefix("pg_numeric_"))
        .unwrap_or(function);
    crate::error::not_supported(format!("function {name}({argument})"))
}

fn is_stored_numeric(value: &Value) -> bool {
    matches!(value, Value::Blob(blob) if turso_core::stored_numeric_text(blob.as_slice()).is_ok())
}

fn read_float(function: &str, value: &Value) -> Result<f64> {
    match value {
        Value::Numeric(turso_core::Numeric::Float(float)) => Ok(f64::from(*float)),
        Value::Numeric(turso_core::Numeric::Integer(integer)) => Ok(*integer as f64),
        Value::Text(text) => super::float8_from_text(text.as_str()),
        other if is_stored_numeric(other) => Err(refuse_type(function, "numeric")),
        other => Err(LimboError::InternalError(format!(
            "a float8 function got {other}, which is not a float"
        ))),
    }
}

fn read_numeric(function: &str, value: &Value) -> Result<Num> {
    match value {
        Value::Numeric(turso_core::Numeric::Float(_)) => {
            Err(refuse_type(function, "double precision"))
        }
        Value::Text(text) => Num::from_value(&turso_core::stored_numeric_from_text(text.as_str())?),
        other => Num::from_value(other),
    }
}

fn read_integer(value: &Value) -> Result<i64> {
    value.as_int().ok_or_else(|| {
        LimboError::InternalError(format!(
            "an integer function got {value}, which is not an integer"
        ))
    })
}

fn has_null(args: &[Register]) -> bool {
    args.iter()
        .any(|arg| matches!(arg.get_value(), Value::Null))
}

fn float_function(
    name: &str,
    arity: usize,
    function: impl Fn(&[f64]) -> Result<f64> + Send + Sync + 'static,
) -> Registration {
    let function_name = name.to_string();
    let step: Step<Value> = Arc::new(move |args| {
        if has_null(args) {
            return Ok(Value::Null);
        }
        let floats = args
            .iter()
            .map(|arg| read_float(&function_name, arg.get_value()))
            .collect::<Result<Vec<f64>>>()?;
        Ok(Value::from_f64(function(&floats)?))
    });
    (name.to_string(), FunctionArity::Exact(arity), step)
}

fn float_unary(name: &str, function: fn(f64) -> Result<f64>) -> Registration {
    float_function(name, 1, move |args| function(args[0]))
}

fn float_binary(name: &str, function: fn(f64, f64) -> Result<f64>) -> Registration {
    float_function(name, 2, move |args| function(args[0], args[1]))
}

fn numeric_function(
    name: &str,
    arity: usize,
    function: impl Fn(&[Num]) -> Result<Value> + Send + Sync + 'static,
) -> Registration {
    let function_name = name.to_string();
    let step: Step<Value> = Arc::new(move |args| {
        if has_null(args) {
            return Ok(Value::Null);
        }
        let numbers = args
            .iter()
            .map(|arg| read_numeric(&function_name, arg.get_value()))
            .collect::<Result<Vec<Num>>>()?;
        function(&numbers)
    });
    (name.to_string(), FunctionArity::Exact(arity), step)
}

fn numeric_unary(name: &str, function: fn(&Num) -> Result<Num>) -> Registration {
    numeric_function(name, 1, move |args| numeric::stored(function(&args[0])))
}

fn numeric_binary(name: &str, function: fn(&Num, &Num) -> Result<Num>) -> Registration {
    numeric_function(name, 2, move |args| {
        numeric::stored(function(&args[0], &args[1]))
    })
}

fn integer_of(count: Option<i64>) -> Value {
    count.map_or(Value::Null, Value::from_i64)
}

fn implementations() -> Vec<Registration> {
    let pi: Step<Value> = Arc::new(|_| Ok(Value::from_f64(float::dpi())));
    let float_width_bucket: Step<Value> = Arc::new(|args| {
        if has_null(args) {
            return Ok(Value::Null);
        }
        let bucket = float::width_bucket_float8(
            read_float("pg_float8_width_bucket", args[0].get_value())?,
            read_float("pg_float8_width_bucket", args[1].get_value())?,
            read_float("pg_float8_width_bucket", args[2].get_value())?,
            read_integer(args[3].get_value())? as i32,
        )?;
        Ok(Value::from_i64(i64::from(bucket)))
    });
    let numeric_width_bucket: Step<Value> = Arc::new(|args| {
        if has_null(args) {
            return Ok(Value::Null);
        }
        let bucket = numeric::width_bucket_numeric(
            &read_numeric("pg_numeric_width_bucket", args[0].get_value())?,
            &read_numeric("pg_numeric_width_bucket", args[1].get_value())?,
            &read_numeric("pg_numeric_width_bucket", args[2].get_value())?,
            read_integer(args[3].get_value())? as i32,
        )?;
        Ok(Value::from_i64(i64::from(bucket)))
    });
    vec![
        float_unary("pg_float8_sqrt", float::dsqrt),
        float_unary("pg_float8_cbrt", float::dcbrt),
        float_binary("pg_float8_power", float::dpow),
        float_unary("pg_float8_exp", float::dexp),
        float_unary("pg_float8_ln", float::dlog1),
        float_unary("pg_float8_log10", float::dlog10),
        float_unary("pg_float8_acos", float::dacos),
        float_unary("pg_float8_asin", float::dasin),
        float_unary("pg_float8_atan", float::datan),
        float_binary("pg_float8_atan2", float::datan2),
        float_unary("pg_float8_cos", float::dcos),
        float_unary("pg_float8_cot", float::dcot),
        float_unary("pg_float8_sin", float::dsin),
        float_unary("pg_float8_tan", float::dtan),
        float_unary("pg_float8_acosd", float::dacosd),
        float_unary("pg_float8_asind", float::dasind),
        float_unary("pg_float8_atand", float::datand),
        float_binary("pg_float8_atan2d", float::datan2d),
        float_unary("pg_float8_cosd", float::dcosd),
        float_unary("pg_float8_cotd", float::dcotd),
        float_unary("pg_float8_sind", float::dsind),
        float_unary("pg_float8_tand", float::dtand),
        float_unary("pg_float8_degrees", float::degrees),
        float_unary("pg_float8_radians", float::radians),
        float_unary("pg_float8_sinh", float::dsinh),
        float_unary("pg_float8_cosh", float::dcosh),
        float_unary("pg_float8_tanh", float::dtanh),
        float_unary("pg_float8_asinh", float::dasinh),
        float_unary("pg_float8_acosh", float::dacosh),
        float_unary("pg_float8_atanh", float::datanh),
        (
            "pg_float8_pi".to_string(),
            FunctionArity::Exact(0),
            pi.clone(),
        ),
        ("pi".to_string(), FunctionArity::Exact(0), pi),
        (
            "pg_float8_width_bucket".to_string(),
            FunctionArity::Exact(4),
            float_width_bucket,
        ),
        numeric_unary("pg_numeric_sqrt", numeric::numeric_sqrt),
        numeric_unary("pg_numeric_exp", numeric::numeric_exp),
        numeric_unary("pg_numeric_ln", numeric::numeric_ln),
        numeric_unary("pg_numeric_log10", numeric::numeric_log10),
        numeric_binary("pg_numeric_log", numeric::numeric_log),
        numeric_binary("pg_numeric_power", numeric::numeric_power),
        numeric_function("pg_numeric_scale", 1, |args| {
            Ok(integer_of(numeric::numeric_scale(&args[0])))
        }),
        numeric_function("pg_numeric_min_scale", 1, |args| {
            Ok(integer_of(numeric::numeric_min_scale(&args[0])))
        }),
        numeric_function("pg_numeric_trim_scale", 1, |args| {
            numeric::numeric_trim_scale(&args[0]).to_value()
        }),
        (
            "pg_numeric_width_bucket".to_string(),
            FunctionArity::Exact(4),
            numeric_width_bucket,
        ),
        (
            "pg_numeric_factorial".to_string(),
            FunctionArity::Exact(1),
            Arc::new(|args| {
                if has_null(args) {
                    return Ok(Value::Null);
                }
                numeric::stored(numeric::numeric_fac(read_integer(args[0].get_value())?))
            }),
        ),
    ]
}

pub(crate) fn register_math_functions(options: OpenOptions) -> OpenOptions {
    register_functions(options, implementations())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::procs::PROCS;
    use turso_core::dialect::OperandType;
    use turso_pg_catalog::PG_PROC;

    fn registered(name: &str) -> OperandType {
        OperandType::Registered(type_named(name))
    }

    fn integer() -> OperandType {
        OperandType::Engine {
            ty: EngineType::Integer,
            array_dimensions: 0,
        }
    }

    fn function_of(name: &str, args: &[OperandType]) -> String {
        match choose_math_function(name, args).unwrap() {
            Some(FunctionChoice::Chosen(chosen)) => chosen.function.unwrap(),
            _ => panic!("{name} is not chosen"),
        }
    }

    fn oid_of(ty: Ty) -> u32 {
        match ty {
            Ty::Int4 => 23,
            Ty::Int8 => 20,
            Ty::Float8 => 701,
            Ty::Numeric => 1700,
        }
    }

    #[test]
    fn every_row_is_a_row_of_pg_proc_that_tursopg_lists() {
        for row in ROWS {
            let position = PG_PROC
                .binary_search_by_key(&row.oid, |pg| pg.oid)
                .unwrap_or_else(|_| panic!("pg_proc has no row {}", row.oid));
            let pg = &PG_PROC[position];
            assert_eq!(pg.proname, row.name, "{}", row.oid);
            let params: Vec<u32> = row.params.iter().map(|ty| oid_of(*ty)).collect();
            assert_eq!(pg.proargtypes, params.as_slice(), "{}", row.oid);
            assert_eq!(pg.prorettype, oid_of(row.result), "{}", row.oid);
            assert!(
                PROCS.iter().any(|listed| listed.oid == i64::from(row.oid)),
                "{} is not in NATIVE",
                row.oid
            );
        }
    }

    #[test]
    fn every_row_has_a_registered_function_of_its_arity() {
        let registrations = implementations();
        for row in ROWS {
            let (_, arity, _) = registrations
                .iter()
                .find(|(name, _, _)| name == row.function)
                .unwrap_or_else(|| panic!("{} is not registered", row.function));
            assert!(arity.accepts(row.params.len()), "{}", row.function);
        }
    }

    #[test]
    fn an_integer_argument_picks_float8_and_a_numeric_picks_numeric() {
        assert_eq!(function_of("sqrt", &[integer()]), "pg_float8_sqrt");
        assert_eq!(
            function_of("sqrt", &[registered("numeric")]),
            "pg_numeric_sqrt"
        );
        assert_eq!(
            function_of("sqrt", &[registered("float4")]),
            "pg_float8_sqrt"
        );
        assert_eq!(function_of("log", &[integer()]), "pg_float8_log10");
        assert_eq!(
            function_of("log", &[registered("numeric")]),
            "pg_numeric_log10"
        );
        assert_eq!(
            function_of("log", &[integer(), integer()]),
            "pg_numeric_log"
        );
    }

    #[test]
    fn a_numeric_next_to_an_integer_is_numeric_and_next_to_a_float_is_float8() {
        assert_eq!(
            function_of("power", &[registered("numeric"), integer()]),
            "pg_numeric_power"
        );
        assert_eq!(
            function_of("power", &[registered("numeric"), registered("float8")]),
            "pg_float8_power"
        );
        assert_eq!(
            function_of("power", &[integer(), integer()]),
            "pg_float8_power"
        );
        assert_eq!(
            function_of(
                "power",
                &[
                    OperandType::StringLiteral("2".into()),
                    registered("numeric")
                ]
            ),
            "pg_numeric_power"
        );
        assert_eq!(
            function_of(
                "power",
                &[OperandType::StringLiteral("2".into()), integer()]
            ),
            "pg_float8_power"
        );
    }

    #[test]
    fn a_call_that_no_row_takes_fails_with_42883() {
        for (name, args) in [
            ("log", vec![registered("float8"), registered("float8")]),
            ("factorial", vec![registered("numeric")]),
            ("scale", vec![registered("float8")]),
            ("sqrt", vec![registered("text")]),
            ("pi", vec![integer()]),
        ] {
            let error = choose_math_function(name, &args).expect_err("a refusal");
            assert!(error.to_string().contains("does not exist"), "{name}");
        }
    }
}
