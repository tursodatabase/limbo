//! The string functions of `pg_proc`: text, bytea and encoding functions.

mod bytea;
mod case;
mod text;

use crate::functions::{pg_stored_value_function, undefined_function};
use crate::pg_type::Bytea;
use turso_core::alloc::TursoTryWithCapacityExt;
use turso_core::dialect::ScalarFuncContext;
use turso_core::native_ext::{FunctionArity, ScalarReturn};
use turso_core::{
    ExternalFunc, LimboError, Numeric, OpenOptions, Register, Result, Value, ValueBlob,
};

type Step<O> = fn(&ScalarFuncContext<'_>, &[Register]) -> Result<O>;

const TWO_OR_THREE: FunctionArity = FunctionArity::OneOf(&[2, 3]);
const ONE_OR_TWO: FunctionArity = FunctionArity::OneOf(&[1, 2]);

pub(crate) fn register_string_functions(options: OpenOptions) -> OpenOptions {
    let one = FunctionArity::Exact(1);
    let two = FunctionArity::Exact(2);
    options
        .extension_function(function("lower", one, lower))
        .extension_function(function("upper", one, upper))
        .extension_function(function("initcap", one, initcap))
        .extension_function(function("lower_c", one, lower_c))
        .extension_function(function("upper_c", one, upper_c))
        .extension_function(function("initcap_c", one, initcap_c))
        .extension_function(function("length", one, length))
        .extension_function(function("char_length", one, char_length))
        .extension_function(function("character_length", one, character_length))
        .extension_function(function("bpcharlen", one, bpchar_length))
        .extension_function(function("octet_length", one, octet_length))
        .extension_function(function("byteaoctetlen", one, bytea_length))
        .extension_function(function("bit_length", one, bit_length))
        .extension_function(function("bytea_bit_length", one, bytea_bit_length))
        .extension_function(function("lpad", TWO_OR_THREE, lpad))
        .extension_function(function("rpad", TWO_OR_THREE, rpad))
        .extension_function(function("ltrim", ONE_OR_TWO, ltrim))
        .extension_function(function("rtrim", ONE_OR_TWO, rtrim))
        .extension_function(function("btrim", ONE_OR_TWO, btrim))
        .extension_function(function("bytea_ltrim", two, bytea_ltrim))
        .extension_function(function("bytea_rtrim", two, bytea_rtrim))
        .extension_function(function("bytea_btrim", two, bytea_btrim))
}

fn function<O: ScalarReturn + 'static>(
    name: &'static str,
    arity: FunctionArity,
    step: Step<O>,
) -> ExternalFunc {
    pg_stored_value_function(name, arity, true, step)
}

fn lower(_: &ScalarFuncContext<'_>, args: &[Register]) -> Result<Option<String>> {
    Ok(Call::new("lower", args).text(0)?.map(case::lower))
}

fn upper(_: &ScalarFuncContext<'_>, args: &[Register]) -> Result<Option<String>> {
    Ok(Call::new("upper", args).text(0)?.map(case::upper))
}

fn initcap(_: &ScalarFuncContext<'_>, args: &[Register]) -> Result<Option<String>> {
    Ok(Call::new("initcap", args).text(0)?.map(case::initcap))
}

fn lower_c(_: &ScalarFuncContext<'_>, args: &[Register]) -> Result<Option<String>> {
    Ok(Call::new("lower", args).text(0)?.map(case::lower_ascii))
}

fn upper_c(_: &ScalarFuncContext<'_>, args: &[Register]) -> Result<Option<String>> {
    Ok(Call::new("upper", args).text(0)?.map(case::upper_ascii))
}

fn initcap_c(_: &ScalarFuncContext<'_>, args: &[Register]) -> Result<Option<String>> {
    Ok(Call::new("initcap", args).text(0)?.map(case::initcap_ascii))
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

fn lpad(_: &ScalarFuncContext<'_>, args: &[Register]) -> Result<Option<String>> {
    padded(Call::new("lpad", args), true)
}

fn rpad(_: &ScalarFuncContext<'_>, args: &[Register]) -> Result<Option<String>> {
    padded(Call::new("rpad", args), false)
}

fn padded(call: Call<'_>, on_left: bool) -> Result<Option<String>> {
    let (Some(text), Some(length), Some(fill)) =
        (call.text(0)?, call.int4(1)?, call.optional_text(2, " ")?)
    else {
        return Ok(None);
    };
    text::pad(text, length, fill, on_left).map(Some)
}

fn ltrim(_: &ScalarFuncContext<'_>, args: &[Register]) -> Result<Option<String>> {
    trimmed(Call::new("ltrim", args), true, false)
}

fn rtrim(_: &ScalarFuncContext<'_>, args: &[Register]) -> Result<Option<String>> {
    trimmed(Call::new("rtrim", args), false, true)
}

fn btrim(_: &ScalarFuncContext<'_>, args: &[Register]) -> Result<Option<String>> {
    trimmed(Call::new("btrim", args), true, true)
}

fn trimmed(call: Call<'_>, at_start: bool, at_end: bool) -> Result<Option<String>> {
    let (Some(text), Some(set)) = (call.text(0)?, call.optional_text(1, " ")?) else {
        return Ok(None);
    };
    Ok(Some(text::trim(text, set, at_start, at_end).to_string()))
}

fn bytea_ltrim(_: &ScalarFuncContext<'_>, args: &[Register]) -> Result<Option<Bytea>> {
    trimmed_bytes(Call::new("ltrim", args), true, false)
}

fn bytea_rtrim(_: &ScalarFuncContext<'_>, args: &[Register]) -> Result<Option<Bytea>> {
    trimmed_bytes(Call::new("rtrim", args), false, true)
}

fn bytea_btrim(_: &ScalarFuncContext<'_>, args: &[Register]) -> Result<Option<Bytea>> {
    trimmed_bytes(Call::new("btrim", args), true, true)
}

fn trimmed_bytes(call: Call<'_>, at_start: bool, at_end: bool) -> Result<Option<Bytea>> {
    let (Some(bytes), Some(set)) = (call.bytes(0)?, call.bytes(1)?) else {
        return Ok(None);
    };
    bytea(bytea::trim(bytes, set, at_start, at_end)).map(Some)
}

fn bytea(bytes: &[u8]) -> Result<Bytea> {
    let mut blob = ValueBlob::try_with_capacity_ext(bytes.len())?;
    blob.extend_from_slice(bytes);
    Ok(Bytea(blob))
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

    /// The integer at `index`, or None for NULL.
    fn int8(&self, index: usize) -> Result<Option<i64>> {
        match self.args[index].get_value() {
            Value::Null => Ok(None),
            Value::Numeric(Numeric::Integer(integer)) => Ok(Some(*integer)),
            _ => Err(self.mismatch()),
        }
    }

    /// The integer at `index` when it fits an integer, or None for NULL.
    fn int4(&self, index: usize) -> Result<Option<i32>> {
        match self.int8(index)? {
            None => Ok(None),
            Some(integer) => i32::try_from(integer)
                .map(Some)
                .map_err(|_| self.mismatch()),
        }
    }

    /// The optional text at `index`, or `default` when absent, or None for NULL.
    fn optional_text(&self, index: usize, default: &'static str) -> Result<Option<&'a str>> {
        if index >= self.args.len() {
            return Ok(Some(default));
        }
        self.text(index)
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
