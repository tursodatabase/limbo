//! Which function runs a call, from the types of its arguments. The engine
//! asks `choose_function` for each call before it compiles it.
//!
//! FIXME(pg-catalog): The rules here hand-code which functions of pg_proc take a float, and what PostgreSQL does with such an argument. A lookup of the argument types in pg_proc, with the implicit casts of pg_cast, replaces them.

use turso_core::ast;
use turso_core::dialect::{ChosenFunction, EngineType, FunctionChoice, OperandType};
use turso_core::Result;

pub(crate) fn choose_function(
    name: &str,
    args: &dyn Fn() -> Vec<OperandType>,
) -> Result<FunctionChoice> {
    let name = name.to_ascii_lowercase();
    Ok(match name.as_str() {
        // `any` arguments are written with the output function of their type.
        "concat" | "concat_ws" | "format" => cast_floats_to_text(args(), &name),
        "sum" => aggregate_of_floats(args(), None),
        "avg" => aggregate_of_floats(args(), Some("float8")),
        // The translator writes `greatest` and `least` as the `max` and `min` of several
        // arguments.
        "min" | "max" => {
            let args = args();
            if args.len() > 1 {
                common_float_type(args)
            } else {
                aggregate_of_floats(args, None)
            }
        }
        "coalesce" | "ifnull" | "greatest" | "least" => common_float_type(args()),
        _ => FunctionChoice::LeftToTheEngine,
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

fn is_integer(ty: &ast::Type) -> bool {
    ty.array_dimensions == 0
        && matches!(
            ty.name.to_ascii_lowercase().as_str(),
            "smallint" | "int2" | "integer" | "int4" | "bigint" | "int8"
        )
}

fn type_named(name: &str) -> ast::Type {
    ast::Type {
        name: name.to_string(),
        size: None,
        array_dimensions: 0,
    }
}

/// Casts each float argument to text, as PostgreSQL writes an argument of
/// type `any` with the output function of its type. The first argument of
/// `format` and of `concat_ws` is text already.
fn cast_floats_to_text(args: Vec<OperandType>, name: &str) -> FunctionChoice {
    let skipped = usize::from(matches!(name, "format" | "concat_ws"));
    let text = type_named("text");
    let cast_args: Vec<Option<ast::Type>> = args
        .iter()
        .enumerate()
        .map(|(index, arg)| {
            (index >= skipped && registered_float(arg).is_some()).then(|| text.clone())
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
/// arguments, as PostgreSQL's `select_common_type` finds it. A float4 with
/// numbers that have no registered type is a float4, and any float8 makes it
/// a float8.
///
/// FIXME(pg-catalog): This hand-codes `select_common_type` for registered
/// floats mixed with numbers. A REAL of the engine is taken to be a float8,
/// and a decimal written in the statement to be a numeric, which casts to
/// float4. The implicit casts of pg_cast and the categories of pg_type decide
/// it for every type.
fn common_float_type(args: Vec<OperandType>) -> FunctionChoice {
    let mut common: Option<&str> = None;
    for arg in &args {
        let float = match arg {
            OperandType::Registered(ty) if is_integer(ty) => None,
            OperandType::Registered(_) => match registered_float(arg) {
                Some(float) => Some(float),
                None => return FunctionChoice::LeftToTheEngine,
            },
            OperandType::Engine {
                ty: EngineType::Real,
                array_dimensions: 0,
            } => Some("float8"),
            OperandType::Engine {
                ty: EngineType::Integer | EngineType::Decimal | EngineType::Number,
                array_dimensions: 0,
            }
            | OperandType::StringLiteral(_) => None,
            _ => return FunctionChoice::LeftToTheEngine,
        };
        common = match (common, float) {
            (Some("float8"), _) | (_, Some("float8")) => Some("float8"),
            (found, float) => found.or(float),
        };
    }
    match common {
        Some(float) => cast_result(float),
        None => FunctionChoice::LeftToTheEngine,
    }
}

fn cast_result(float: &str) -> FunctionChoice {
    FunctionChoice::Chosen(ChosenFunction {
        function: None,
        cast_args: vec![],
        cast_result: Some(type_named(float)),
    })
}
