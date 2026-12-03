//! The string functions of PostgreSQL that write their arguments of type
//! `any` with the output function of the type of each argument. They are
//! ported from `varlena.c`, and get the type name of each argument after the
//! arguments (see `ExternalFunc::receiving_argument_types`).

use crate::functions::pg_scalar_function;
use crate::text::output_function_call;
use std::sync::Arc;
use turso_core::dialect::ScalarFuncContext;
use turso_core::native_ext::FunctionArity;
use turso_core::{Connection, ExternalFunc, Register, Result};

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
