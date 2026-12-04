//! Which function runs a call, from the types of its arguments. The engine
//! asks `choose_function` for each call before it compiles it.
//!
//! FIXME(pg-catalog): The rules here hand-code which functions of pg_proc take a numeric or a float, and what PostgreSQL does with such an argument. A lookup of the argument types in pg_proc, with the implicit casts of pg_cast, replaces them.

use crate::error::{sqlstate_error, sqlstate_error_with_hint};
use crate::pg_type::{numeric_function_name, NUMERIC_AVG, NUMERIC_SUM};
use turso_core::ast;
use turso_core::dialect::{ChosenFunction, EngineType, FunctionChoice, OperandType};
use turso_core::{Register, Result, Value};
use turso_pg_parser::sqlstate::{SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_UNDEFINED_FUNCTION};

/// What a call of a function does when an argument is a numeric.
#[derive(Clone, Copy)]
enum NumericRow {
    /// The function gives a value back unchanged or compares values, so it runs
    /// on the stored form as it is.
    PassThrough,
    /// The function takes text, and the numeric is written with its OUTPUT.
    CastToText,
    /// The function of the engine runs on a float8, and the numeric is cast to it.
    CastToFloat8,
    /// A function of the frontend runs on the digits of the numeric.
    OnDigits,
    /// `sum` and `avg` run as aggregates of the frontend, but not as window functions.
    Aggregate,
}

/// FIXME(pg-catalog): This is the list of rows of pg_proc that take a numeric and that tursopg runs. A call with a numeric argument and no row here is refused, as a call with no row in pg_proc is. A lookup of the argument types in pg_proc replaces the list.
const NUMERIC_ROWS: [(&str, NumericRow); 52] = [
    ("coalesce", NumericRow::PassThrough),
    ("ifnull", NumericRow::PassThrough),
    ("nullif", NumericRow::PassThrough),
    ("iif", NumericRow::PassThrough),
    ("min", NumericRow::PassThrough),
    ("max", NumericRow::PassThrough),
    ("greatest", NumericRow::PassThrough),
    ("least", NumericRow::PassThrough),
    ("count", NumericRow::PassThrough),
    ("pg_cast", NumericRow::PassThrough),
    ("typeof", NumericRow::PassThrough),
    ("unlikely", NumericRow::PassThrough),
    ("to_json", NumericRow::PassThrough),
    ("to_jsonb", NumericRow::PassThrough),
    ("jsonb_field", NumericRow::PassThrough),
    ("jsonb_field_text", NumericRow::PassThrough),
    ("lag", NumericRow::PassThrough),
    ("lead", NumericRow::PassThrough),
    ("first_value", NumericRow::PassThrough),
    ("last_value", NumericRow::PassThrough),
    ("nth_value", NumericRow::PassThrough),
    ("concat", NumericRow::CastToText),
    ("concat_ws", NumericRow::CastToText),
    ("format", NumericRow::CastToText),
    ("quote_literal", NumericRow::CastToText),
    ("abs", NumericRow::OnDigits),
    ("sign", NumericRow::OnDigits),
    ("ceil", NumericRow::OnDigits),
    ("ceiling", NumericRow::OnDigits),
    ("floor", NumericRow::OnDigits),
    ("trunc", NumericRow::OnDigits),
    ("round", NumericRow::OnDigits),
    ("mod", NumericRow::OnDigits),
    ("sum", NumericRow::Aggregate),
    ("avg", NumericRow::Aggregate),
    ("sqrt", NumericRow::CastToFloat8),
    ("cbrt", NumericRow::CastToFloat8),
    ("power", NumericRow::CastToFloat8),
    ("pow", NumericRow::CastToFloat8),
    ("exp", NumericRow::CastToFloat8),
    ("ln", NumericRow::CastToFloat8),
    ("log", NumericRow::CastToFloat8),
    ("log10", NumericRow::CastToFloat8),
    ("div", NumericRow::CastToFloat8),
    ("sin", NumericRow::CastToFloat8),
    ("cos", NumericRow::CastToFloat8),
    ("tan", NumericRow::CastToFloat8),
    ("asin", NumericRow::CastToFloat8),
    ("acos", NumericRow::CastToFloat8),
    ("atan", NumericRow::CastToFloat8),
    ("to_char", NumericRow::CastToFloat8),
    ("pg_timestamp_plus_interval", NumericRow::CastToFloat8),
];

fn numeric_row(name: &str) -> Option<NumericRow> {
    NUMERIC_ROWS
        .iter()
        .find(|(row, _)| *row == name)
        .map(|(_, kind)| *kind)
}

/// Fails when a function that has no row for a numeric is given a stored one.
/// A call that `choose_function` leaves to the engine, because the type of an
/// argument is not known where the call is written, gets here with the stored
/// blob, which a function that is not a pass-through would read as bytes.
pub(crate) fn reject_stored_numeric(name: &str, args: &[Register]) -> Result<()> {
    let is_stored_numeric = |arg: &Register| {
        matches!(arg.get_value(), Value::Blob(blob)
            if turso_core::stored_numeric_text(blob.as_slice()).is_ok())
    };
    if !args.iter().any(is_stored_numeric)
        || matches!(
            numeric_row(&name.to_ascii_lowercase()),
            Some(NumericRow::PassThrough)
        )
    {
        return Ok(());
    }
    Err(refused_numeric(name))
}

fn refused_numeric(name: &str) -> turso_core::LimboError {
    sqlstate_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        format!("function {name}(numeric) is not supported"),
        None,
    )
}

pub(crate) fn choose_function(
    name: &str,
    windowed: bool,
    args: &dyn Fn() -> Vec<OperandType>,
) -> Result<FunctionChoice> {
    let name = name.to_ascii_lowercase();
    if name == NUMERIC_SUM || name == NUMERIC_AVG {
        return Ok(cast_result("numeric"));
    }
    let args = args();
    if args.iter().any(is_numeric) {
        return choose_numeric_call(&name, windowed, args);
    }
    Ok(match name.as_str() {
        "array_contains" | "array_position" | "array_remove" | "array_append" | "array_prepend"
        | "array_cat" | "array_contains_all" | "array_overlap" => {
            let what = if name == "array_contains" {
                "= ANY and <> ALL"
            } else {
                &name
            };
            refuse_untyped_next_to_enum(what, &args[..args.len().min(2)], false)?;
            FunctionChoice::LeftToTheEngine
        }
        "to_char" if args.first().and_then(registered_time_type).is_some() => {
            FunctionChoice::Chosen(ChosenFunction {
                function: Some("to_char_of_time_type".to_string()),
                cast_args: vec![],
                cast_result: None,
            })
        }
        "sum" | "avg" | "abs" | "length"
            if args.first().and_then(registered_time_type).is_some() =>
        {
            refuse_time_types(&name, &args)?;
            FunctionChoice::LeftToTheEngine
        }
        "sum" => aggregate_of_floats(args, None),
        "avg" if windowed => aggregate_of_floats(args, Some("float8")),
        "avg" => match choose_numeric_aggregate(&name, &args) {
            FunctionChoice::LeftToTheEngine => aggregate_of_floats(args, Some("float8")),
            chosen => chosen,
        },
        // The translator writes `greatest` and `least` as the `max` and `min` of several
        // arguments.
        "min" | "max" if args.len() > 1 => common_float_type(args),
        "min" | "max" => aggregate_of_floats(args, None),
        "coalesce" | "ifnull" | "greatest" | "least" => common_float_type(args),
        _ => FunctionChoice::LeftToTheEngine,
    })
}

/// Whether the engine has a function `name` that takes `arg_count` arguments,
/// among its built-in functions and the aggregates of the percentile
/// extension.
fn engine_has_function(name: &str, arg_count: usize) -> bool {
    const PERCENTILE_EXTENSION: [&str; 5] = [
        "median",
        "percentile",
        "percentile_cont",
        "percentile_disc",
        "stddev",
    ];
    turso_core::Func::resolve_function(name, arg_count)
        .ok()
        .flatten()
        .is_some()
        || PERCENTILE_EXTENSION.contains(&name)
}

fn is_numeric(arg: &OperandType) -> bool {
    matches!(registered_number(arg), Some("numeric"))
}

/// The choice of a call that has a numeric argument: the row of the function
/// in `NUMERIC_ROWS`, or a refusal when it has none.
fn choose_numeric_call(
    name: &str,
    windowed: bool,
    args: Vec<OperandType>,
) -> Result<FunctionChoice> {
    if name == "current_setting" {
        return Err(refuse_numbers(name, &args));
    }
    let Some(row) = numeric_row(name) else {
        return if engine_has_function(name, args.len()) {
            Err(refused_numeric(name))
        } else {
            Ok(FunctionChoice::LeftToTheEngine)
        };
    };
    Ok(match row {
        NumericRow::PassThrough => match name {
            "min" | "max" if args.len() == 1 => FunctionChoice::LeftToTheEngine,
            "coalesce" | "ifnull" | "greatest" | "least" | "min" | "max" => common_float_type(args),
            _ => FunctionChoice::LeftToTheEngine,
        },
        NumericRow::CastToText => cast_numbers_to_text(args, name),
        NumericRow::CastToFloat8 => cast_numeric_to_float8(args),
        NumericRow::OnDigits => match choose_numeric_function(name, &args) {
            FunctionChoice::LeftToTheEngine => return Err(refused_numeric(name)),
            chosen => chosen,
        },
        NumericRow::Aggregate => match choose_numeric_aggregate(name, &args) {
            FunctionChoice::LeftToTheEngine => return Err(refused_numeric(name)),
            _ if windowed => return Err(refused_numeric(name)),
            chosen => chosen,
        },
    })
}

/// The registered float type of an operand, as `float4` or `float8`.
pub(crate) fn registered_float(arg: &OperandType) -> Option<&'static str> {
    let OperandType::Registered(ty) = arg else {
        return None;
    };
    if ty.array_dimensions > 0 {
        return None;
    }
    match ty.name.to_ascii_lowercase().as_str() {
        "float4" => Some("float4"),
        "float8" => Some("float8"),
        _ => None,
    }
}

/// The name PostgreSQL gives the type of an operand that is a number the
/// engine cannot write as text by itself.
pub(crate) fn registered_number(arg: &OperandType) -> Option<&'static str> {
    match registered_float(arg) {
        Some("float4") => Some("real"),
        Some(_) => Some("double precision"),
        None => match arg {
            OperandType::Registered(ty)
                if ty.array_dimensions == 0 && ty.name.eq_ignore_ascii_case("numeric") =>
            {
                Some("numeric")
            }
            _ => None,
        },
    }
}

fn type_named(name: &str) -> ast::Type {
    ast::Type {
        name: name.to_string(),
        size: None,
        array_dimensions: 0,
    }
}

/// Casts each numeric argument to float8, as the engine's function takes it.
fn cast_numeric_to_float8(args: Vec<OperandType>) -> FunctionChoice {
    let cast_args: Vec<Option<ast::Type>> = args
        .iter()
        .map(|arg| matches!(registered_number(arg), Some("numeric")).then(|| type_named("float8")))
        .collect();
    if cast_args.iter().all(Option::is_none) {
        return FunctionChoice::LeftToTheEngine;
    }
    FunctionChoice::Chosen(ChosenFunction {
        function: None,
        cast_args,
        cast_result: None,
    })
}

/// `abs`, `sign`, `ceil`, `floor`, `trunc`, `round` and `mod` of a numeric
/// give a numeric, computed on its digits.
fn choose_numeric_function(name: &str, args: &[OperandType]) -> FunctionChoice {
    if !args.first().is_some_and(is_numeric) {
        return FunctionChoice::LeftToTheEngine;
    }
    let Some(function) = numeric_function_name(name) else {
        return FunctionChoice::LeftToTheEngine;
    };
    FunctionChoice::Chosen(ChosenFunction {
        function: Some(function),
        cast_args: vec![],
        cast_result: Some(type_named("numeric")),
    })
}

/// `sum` of a numeric and `avg` of a numeric or an integer give a numeric.
fn choose_numeric_aggregate(name: &str, args: &[OperandType]) -> FunctionChoice {
    let [arg] = args else {
        return FunctionChoice::LeftToTheEngine;
    };
    let is_numeric = matches!(registered_number(arg), Some("numeric"));
    let is_integer = match arg {
        OperandType::Engine {
            ty: EngineType::Integer,
            array_dimensions: 0,
        } => true,
        OperandType::Registered(ty) => {
            ty.array_dimensions == 0
                && matches!(
                    ty.name.to_ascii_lowercase().as_str(),
                    "smallint" | "int4" | "bigint"
                )
        }
        _ => false,
    };
    if !(is_numeric || (name == "avg" && is_integer)) {
        return FunctionChoice::LeftToTheEngine;
    }
    FunctionChoice::Chosen(ChosenFunction {
        function: Some(
            if name == "sum" {
                NUMERIC_SUM
            } else {
                NUMERIC_AVG
            }
            .to_string(),
        ),
        cast_args: vec![],
        cast_result: Some(type_named("numeric")),
    })
}

/// The registered date, timestamp or timestamptz type of an operand.
fn registered_time_type(arg: &OperandType) -> Option<&'static str> {
    let OperandType::Registered(ty) = arg else {
        return None;
    };
    if ty.array_dimensions > 0 {
        return None;
    }
    match ty.name.to_ascii_lowercase().as_str() {
        "date" => Some("date"),
        "timestamp" => Some("timestamp"),
        "timestamptz" => Some("timestamptz"),
        _ => None,
    }
}

/// Fails with 42883 for the function `name` of a date, timestamp or
/// timestamptz, which PostgreSQL has no such function for.
///
/// FIXME(pg-catalog): This hand-codes the absence of `sum`, `avg`, `abs` and `length` for the date and time types, where the engine would run its own function on the stored number. A lookup of the argument types in pg_proc replaces it.
fn refuse_time_types(name: &str, args: &[OperandType]) -> Result<()> {
    let Some(time_type) = args.first().and_then(registered_time_type) else {
        return Ok(());
    };
    let type_name = crate::functions::format_type(
        crate::catalog::pg_type_oid(time_type).expect("a time type has a pg_type oid"),
        -1,
    );
    Err(crate::functions::undefined_function(name, &[&type_name]))
}

/// Casts each numeric and float argument to text, as PostgreSQL writes an argument of
/// type `any` with the output function of its type. The first argument of
/// `format` and of `concat_ws` is text already.
fn cast_numbers_to_text(args: Vec<OperandType>, name: &str) -> FunctionChoice {
    let skipped = usize::from(matches!(name, "format" | "concat_ws"));
    let text = type_named("text");
    let cast_args: Vec<Option<ast::Type>> = args
        .iter()
        .enumerate()
        .map(|(index, arg)| {
            (index >= skipped && registered_number(arg).is_some()).then(|| text.clone())
        })
        .collect();
    if cast_args.iter().all(Option::is_none) {
        return FunctionChoice::LeftToTheEngine;
    }
    FunctionChoice::Chosen(ChosenFunction {
        function: None,
        cast_args,
        cast_result: None,
    })
}

/// `sum`, `min` and `max` of a float give that float type, and `avg` gives a
/// float8 (`result`): the engine's function gives a REAL, which is cast.
fn aggregate_of_floats(args: Vec<OperandType>, result: Option<&str>) -> FunctionChoice {
    let [arg] = &args[..] else {
        return FunctionChoice::LeftToTheEngine;
    };
    let Some(float) = registered_float(arg) else {
        return FunctionChoice::LeftToTheEngine;
    };
    cast_result(result.unwrap_or(float))
}

/// `coalesce`, `ifnull`, `greatest` and `least` give the common type of their
/// arguments, which the call is cast to.
fn common_float_type(args: Vec<OperandType>) -> FunctionChoice {
    let Some(float) = crate::operators::common_float_type(&args) else {
        return FunctionChoice::LeftToTheEngine;
    };
    let numeric_to_float = |arg: &OperandType| {
        matches!(registered_number(arg), Some("numeric")).then(|| type_named(float))
    };
    FunctionChoice::Chosen(ChosenFunction {
        function: None,
        cast_args: args.iter().map(numeric_to_float).collect(),
        cast_result: Some(type_named(float)),
    })
}

fn cast_result(float: &str) -> FunctionChoice {
    FunctionChoice::Chosen(ChosenFunction {
        function: None,
        cast_args: vec![],
        cast_result: Some(type_named(float)),
    })
}

/// The error of a function that takes text when an argument is a number.
fn refuse_numbers(name: &str, args: &[OperandType]) -> turso_core::LimboError {
    let mut types: Vec<&str> = args
        .iter()
        .map(|arg| registered_number(arg).unwrap_or("boolean"))
        .collect();
    types.truncate(args.len());
    sqlstate_error(
        SQLSTATE_UNDEFINED_FUNCTION,
        format!("function {name}({}) does not exist", types.join(", ")),
        None,
    )
}

/// Fails with 0A000 when a string literal or a parameter is next to an enum
/// array, or, when `arrays_only` is false, next to an enum. PostgreSQL reads it
/// as the enum, or as an array of the enum, and the engine would compare its
/// text with the ids that the array holds, or write the text into the array.
///
/// FIXME(pg-catalog): PostgreSQL resolves these operators and functions through
/// pg_operator and pg_proc rows with `anyarray`, `anyelement` and `anyenum`,
/// and reads an untyped operand as the type that the row gives it, with the
/// INPUT of the type. `OPERATORS` and `PROCS` have no such rows, and `pg_type`
/// has no pseudo-types. A resolver that matches those rows, and reads an untyped
/// operand with the INPUT of the type that it gets, replaces this.
pub(crate) fn refuse_untyped_next_to_enum(
    what: &str,
    operands: &[OperandType],
    arrays_only: bool,
) -> Result<()> {
    let has_enum = operands.iter().any(|operand| {
        matches!(operand, OperandType::Enum(ty) if !arrays_only || ty.array_dimensions > 0)
    });
    let has_untyped = operands.iter().any(|operand| {
        matches!(
            operand,
            OperandType::StringLiteral(_) | OperandType::Untyped
        )
    });
    if has_enum && has_untyped {
        return Err(sqlstate_error_with_hint(
            SQLSTATE_FEATURE_NOT_SUPPORTED,
            format!("{what} of an enum array and a value of unknown type is not supported"),
            "Cast the value to the enum type or to the enum array type.",
        ));
    }
    Ok(())
}
