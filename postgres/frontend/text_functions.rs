//! The string functions of PostgreSQL that write their arguments of type
//! `any` with the output function of the type of each argument. They are
//! ported from `varlena.c`, and get the type name of each argument after the
//! arguments (see `ExternalFunc::receiving_argument_types`).

use crate::functions::pg_scalar_function;
use crate::text::output_function_call;
use std::sync::Arc;
use turso_core::dialect::ScalarFuncContext;
use turso_core::native_ext::FunctionArity;
use turso_core::{array_values_from_any, Connection, ExternalFunc, Register, Result, Value};

pub(crate) fn register_text_functions(options: turso_core::OpenOptions) -> turso_core::OpenOptions {
    options
        .extension_function(text_function(
            "concat",
            FunctionArity::AtLeast(1),
            exec_concat,
        ))
        .extension_function(text_function(
            "concat_ws",
            FunctionArity::AtLeast(2),
            exec_concat_ws,
        ))
        .extension_function(text_function(
            "array_to_string",
            FunctionArity::OneOf(&[2, 3]),
            exec_array_to_string,
        ))
}

fn text_function(
    name: &'static str,
    arity: FunctionArity,
    step: fn(&ScalarFuncContext<'_>, &[Register]) -> Result<Option<String>>,
) -> ExternalFunc {
    pg_scalar_function(name, arity, true, step).receiving_argument_types()
}

/// `text_concat`: the arguments joined, with NULL arguments left out.
fn exec_concat(context: &ScalarFuncContext<'_>, args: &[Register]) -> Result<Option<String>> {
    concat_internal(context.connection, "", 0, args).map(Some)
}

/// `text_concat_ws`: the arguments after the first joined with the first,
/// with NULL arguments left out. NULL when the separator is NULL.
fn exec_concat_ws(context: &ScalarFuncContext<'_>, args: &[Register]) -> Result<Option<String>> {
    let connection = context.connection;
    let (values, types) = args.split_at(args.len() / 2);
    let Some(separator) = output_function_call(
        connection,
        values[0].get_value(),
        &types[0].get_value().to_string(),
    )?
    else {
        return Ok(None);
    };
    concat_internal(connection, &separator, 1, args).map(Some)
}

/// `concat_internal`: `args` are the values, then the type name of each.
fn concat_internal(
    connection: &Arc<Connection>,
    separator: &str,
    first_argument: usize,
    args: &[Register],
) -> Result<String> {
    let (values, types) = args.split_at(args.len() / 2);
    let mut joined = String::new();
    let mut first = true;
    for (value, type_name) in values.iter().zip(types).skip(first_argument) {
        let Some(text) = output_function_call(
            connection,
            value.get_value(),
            &type_name.get_value().to_string(),
        )?
        else {
            continue;
        };
        if !first {
            joined.push_str(separator);
        }
        first = false;
        joined.push_str(&text);
    }
    Ok(joined)
}

/// `array_to_text` and `array_to_text_null`: the elements of an array, each
/// written with the output function of the element type, joined with a
/// separator. NULL elements are left out, or written as the third argument.
/// NULL when the array or the separator is NULL.
fn exec_array_to_string(
    context: &ScalarFuncContext<'_>,
    args: &[Register],
) -> Result<Option<String>> {
    let connection = context.connection;
    let (values, types) = args.split_at(args.len() / 2);
    let array = values[0].get_value();
    let separator = text_argument(connection, &values[1], &types[1])?;
    let (Some(separator), false) = (separator, matches!(array, Value::Null)) else {
        return Ok(None);
    };
    let null_string = match values.get(2) {
        Some(value) => text_argument(connection, value, &types[2])?,
        None => None,
    };
    let array_type = types[0].get_value().to_string();
    let element_type = array_type.trim_end_matches("[]");
    let written_dimensions = (array_type.len() - element_type.len()) / 2;
    let dimensions = match (written_dimensions, array_type.as_str()) {
        (0, "anyarray") => 1,
        (dimensions, _) => dimensions,
    };
    let mut elements = Vec::new();
    if dimensions == 0 || !flatten_array(array, dimensions, &mut elements) {
        return Err(crate::functions::undefined_function(
            "array_to_string",
            &types
                .iter()
                .map(|ty| ty.get_value().to_string())
                .collect::<Vec<_>>()
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>(),
        ));
    }
    let mut joined = String::new();
    let mut printed = false;
    for element in &elements {
        let text = match output_function_call(connection, element, element_type)? {
            Some(text) => text,
            None => match &null_string {
                Some(null_string) => null_string.clone(),
                None => continue,
            },
        };
        if printed {
            joined.push_str(&separator);
        }
        joined.push_str(&text);
        printed = true;
    }
    Ok(Some(joined))
}

/// The text of a `text` argument. None for NULL.
fn text_argument(
    connection: &Arc<Connection>,
    value: &Register,
    type_name: &Register,
) -> Result<Option<String>> {
    output_function_call(
        connection,
        value.get_value(),
        &type_name.get_value().to_string(),
    )
}

/// Appends the elements of `array`, which has `dimensions` dimensions, in
/// storage order. False when `array` is not an array.
fn flatten_array(array: &Value, dimensions: usize, elements: &mut Vec<Value>) -> bool {
    let Some(items) = array_values_from_any(array) else {
        return false;
    };
    for item in items {
        if dimensions > 1 && !matches!(item, Value::Null) {
            if !flatten_array(&item, dimensions - 1, elements) {
                return false;
            }
        } else {
            elements.push(item);
        }
    }
    true
}
