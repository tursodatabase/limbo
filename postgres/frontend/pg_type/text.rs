//! PostgreSQL's text.

use super::{type_param, FormatName, RegisteredType};
use turso_core::ast;
use turso_core::types::{StorageClass, TextInput, Type};
use turso_core::Value;

/// Text of any length.
#[derive(Debug, Clone, Copy)]
pub struct Text;

impl RegisteredType for Text {
    fn format_name(&self) -> FormatName {
        FormatName::Plain("text")
    }
}

impl Type for Text {
    fn name(&self) -> &str {
        "text"
    }

    fn params(&self) -> Vec<ast::TypeParam> {
        vec![type_param("value", "text")]
    }

    fn base(&self) -> &str {
        "text"
    }

    fn input(&self) -> Option<TextInput> {
        Some(|_, text| Ok(Value::build_text(text.to_string())))
    }

    fn reads_as(&self) -> Option<StorageClass> {
        Some(StorageClass::Text)
    }

    fn stored_form_sorts_in_value_order(&self) -> bool {
        true
    }

    fn accepts_collate(&self) -> bool {
        true
    }
}
