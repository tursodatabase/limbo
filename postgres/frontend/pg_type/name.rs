//! PostgreSQL's name type.

use super::{FormatName, RegisteredType};
use turso_core::ast;
use turso_core::types::{Conversion, StorageClass, TextInput, Type};
use turso_core::{Result, Value};

/// The longest name, in bytes: NAMEDATALEN (64) less the terminating zero.
const MAX_NAME_BYTES: usize = 63;

/// PostgreSQL's name: the type of the names of the objects in the catalogs.
/// It holds at most 63 bytes of text, and a longer text is cut.
#[derive(Debug)]
pub(super) struct Name;

impl Type for Name {
    fn name(&self) -> &str {
        "name"
    }

    fn params(&self) -> Vec<ast::TypeParam> {
        vec![ast::TypeParam {
            name: "value".to_string(),
            ty: Some("any".to_string()),
        }]
    }

    fn base(&self) -> &str {
        "text"
    }

    fn input(&self) -> Option<TextInput> {
        Some(|_, text| name_input(text))
    }

    fn encode(&self) -> Option<Conversion> {
        Some(Conversion::Function(name_encode))
    }

    fn reads_as(&self) -> Option<StorageClass> {
        Some(StorageClass::Text)
    }
}

/// The name that `text` is, as `namein` reads it: the text cut before the
/// first character that does not end within 63 bytes.
pub(crate) fn name_input(text: &str) -> Result<Value> {
    let mut end = text.len().min(MAX_NAME_BYTES);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    Ok(Value::build_text(text[..end].to_string()))
}

/// A text that is stored in a column, or compared with one, is cut as the
/// INPUT cuts it.
fn name_encode(value: &Value, _params: &[Value]) -> Result<Value> {
    match value {
        Value::Text(text) => name_input(text.as_str()),
        other => Ok(other.clone()),
    }
}

impl RegisteredType for Name {
    fn format_name(&self) -> FormatName {
        FormatName::Plain("name")
    }
}
