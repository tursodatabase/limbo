//! The string functions of `pg_proc`: text, bytea and encoding functions.

mod text;

use crate::functions::{pg_stored_value_function, undefined_function};
use turso_core::dialect::ScalarFuncContext;
use turso_core::native_ext::{FunctionArity, ScalarReturn};
use turso_core::{ExternalFunc, LimboError, Numeric, OpenOptions, Register, Result, Value};

type Step<O> = fn(&ScalarFuncContext<'_>, &[Register]) -> Result<O>;

pub(crate) fn register_string_functions(options: OpenOptions) -> OpenOptions {
    let one = FunctionArity::Exact(1);
    options
        .extension_function(function("length", one, length))
        .extension_function(function("char_length", one, char_length))
        .extension_function(function("character_length", one, character_length))
        .extension_function(function("bpcharlen", one, bpchar_length))
        .extension_function(function("octet_length", one, octet_length))
        .extension_function(function("byteaoctetlen", one, bytea_length))
        .extension_function(function("bit_length", one, bit_length))
        .extension_function(function("bytea_bit_length", one, bytea_bit_length))
}

fn function<O: ScalarReturn + 'static>(
    name: &'static str,
    arity: FunctionArity,
    step: Step<O>,
) -> ExternalFunc {
    pg_stored_value_function(name, arity, true, step)
}

fn character_length(_: &ScalarFuncContext<'_>, args: &[Register]) -> Result<Option<i64>> {
    Ok(Call::new("character_length", args)
        .text(0)?
        .map(text::char_length))
}

fn bpchar_length(_: &ScalarFuncContext<'_>, args: &[Register]) -> Result<Option<i64>> {
    Ok(Call::new("length", args).text(0)?.map(text::bpchar_length))
}

fn octet_length(_: &ScalarFuncContext<'_>, args: &[Register]) -> Result<Option<i64>> {
    Ok(Call::new("octet_length", args)
        .text(0)?
        .map(|text| text.len() as i64))
}

fn bytea_length(_: &ScalarFuncContext<'_>, args: &[Register]) -> Result<Option<i64>> {
    Ok(Call::new("octet_length", args)
        .bytes(0)?
        .map(|bytes| bytes.len() as i64))
}

fn bytea_bit_length(_: &ScalarFuncContext<'_>, args: &[Register]) -> Result<Option<i64>> {
    Call::new("bit_length", args)
        .bytes(0)?
        .map(|bytes| text::bit_length(bytes.len()))
        .transpose()
}

fn bit_length(_: &ScalarFuncContext<'_>, args: &[Register]) -> Result<Option<i64>> {
    Call::new("bit_length", args)
        .text(0)?
        .map(|text| text::bit_length(text.len()))
        .transpose()
}

/// The arguments of a call, read as the types of the row of `pg_proc`.
struct Call<'a> {
    name: &'static str,
    args: &'a [Register],
}

impl<'a> Call<'a> {
    fn new(name: &'static str, args: &'a [Register]) -> Self {
        Self { name, args }
    }

    /// The text at `index`, or None for NULL.
    fn text(&self, index: usize) -> Result<Option<&'a str>> {
        match self.args[index].get_value() {
            Value::Null => Ok(None),
            Value::Text(text) => Ok(Some(text.as_str())),
            _ => Err(self.mismatch()),
        }
    }

    /// The bytes at `index`, or None for NULL.
    fn bytes(&self, index: usize) -> Result<Option<&'a [u8]>> {
        match self.args[index].get_value() {
            Value::Null => Ok(None),
            Value::Blob(bytes) => Ok(Some(bytes)),
            _ => Err(self.mismatch()),
        }
    }

    /// The error of a call with argument types that no row of `pg_proc` takes.
    fn mismatch(&self) -> LimboError {
        let types: Vec<&str> = self
            .args
            .iter()
            .map(|arg| match arg.get_value() {
                Value::Null => "unknown",
                Value::Numeric(Numeric::Integer(integer)) if i32::try_from(*integer).is_err() => {
                    "bigint"
                }
                Value::Numeric(Numeric::Integer(_)) => "integer",
                Value::Numeric(Numeric::Float(_)) => "double precision",
                Value::Text(_) => "text",
                Value::Blob(_) => "bytea",
            })
            .collect();
        undefined_function(self.name, &types)
    }
}

fn length(_: &ScalarFuncContext<'_>, args: &[Register]) -> Result<Option<i64>> {
    Ok(Call::new("length", args).text(0)?.map(text::char_length))
}

fn char_length(_: &ScalarFuncContext<'_>, args: &[Register]) -> Result<Option<i64>> {
    Ok(Call::new("char_length", args)
        .text(0)?
        .map(text::char_length))
}
