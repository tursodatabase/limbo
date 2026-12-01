//! The PostgreSQL text of a value: what the pgwire server sends for a value
//! in text format, and what `COPY ... TO STDOUT` writes before its escaping.

mod pgwire_text;

use crate::catalog::regclass_text;
use crate::pg_type::{regtype_text, vector_text};
pub(crate) use pgwire_text::encode_bytea;
use std::borrow::Cow;
use std::sync::Arc;
use turso_core::types::TextOutput;
use turso_core::{ColumnTypeKind, Connection, Numeric, Value};

/// How the values of a column are written as PostgreSQL text. turso_pg stores
/// a boolean as an integer and a timestamptz as microseconds, so for these
/// columns the stored value is not the text.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TextType {
    /// The stored value as it is.
    Plain,
    /// The value prints as the OUTPUT of its type.
    Output(TextOutput),
    /// An integer prints as the name of the relation that has it as oid.
    RegClass,
    /// An integer prints as the name of the type that has it as oid.
    RegType,
    /// An int2vector or an oidvector prints as its elements, separated by spaces.
    Vector,
}

impl TextType {
    /// The text type of result column `index` of `stmt`.
    pub fn of_column(stmt: &crate::Statement, index: usize) -> Self {
        let info = stmt
            .get_column_type_info(index)
            .expect("the PostgreSQL dialect enables custom types");
        let Some(info) = info else {
            return TextType::Plain;
        };
        if matches!(info.kind, ColumnTypeKind::Struct | ColumnTypeKind::Union) {
            return TextType::Plain;
        }
        if let (0, Some(output)) = (info.array_dimensions, info.output) {
            return TextType::Output(output);
        }
        std::iter::once(info.declared_name.as_str())
            .chain(info.base_type.as_deref())
            .find_map(
                |name| match (name.to_ascii_uppercase().as_str(), info.array_dimensions) {
                    ("REGCLASS", 0) => Some(TextType::RegClass),
                    ("REGTYPE", 0) => Some(TextType::RegType),
                    ("INT2VECTOR" | "OIDVECTOR", 0) => Some(TextType::Vector),
                    _ => None,
                },
            )
            .unwrap_or(TextType::Plain)
    }
}

/// The PostgreSQL text of `value` in a column of type `text_type`, or `None`
/// for NULL.
pub fn value_text<'a>(
    value: &'a Value,
    text_type: TextType,
    connection: &Arc<Connection>,
) -> Option<Cow<'a, str>> {
    if let (TextType::Output(output), false) = (text_type, matches!(value, Value::Null)) {
        if let Ok(text) = output(value) {
            return Some(Cow::Owned(text));
        }
    }
    let text = match value {
        Value::Null => return None,
        Value::Numeric(Numeric::Integer(i)) if text_type == TextType::RegClass => {
            Cow::Owned(regclass_text(connection, *i))
        }
        Value::Numeric(Numeric::Integer(i)) if text_type == TextType::RegType => {
            Cow::Owned(regtype_text(connection, *i))
        }
        Value::Numeric(Numeric::Integer(i)) => Cow::Owned(pgwire_text::encode_integer(*i)),
        Value::Numeric(Numeric::Float(f)) => Cow::Owned(pgwire_text::format_f64(f64::from(*f))),
        Value::Text(text) => Cow::Borrowed(text.as_str()),
        Value::Blob(bytes) if text_type == TextType::Vector => match vector_text(bytes) {
            Some(text) => Cow::Owned(text),
            None => Cow::Owned(pgwire_text::encode_bytea(bytes, false)),
        },
        Value::Blob(bytes) => Cow::Owned(pgwire_text::encode_bytea(bytes, false)),
    };
    Some(text)
}
