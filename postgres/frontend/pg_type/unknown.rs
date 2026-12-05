//! PostgreSQL's unknown type: the type of a string literal or a parameter
//! that nothing has given a type yet.

use super::{FormatName, RegisteredType};
use turso_core::ast;
use turso_core::types::{Order, Type};

/// A pseudo-type. No column has it.
#[derive(Debug)]
pub(super) struct Unknown;

impl Type for Unknown {
    fn name(&self) -> &str {
        "unknown"
    }

    fn params(&self) -> Vec<ast::TypeParam> {
        vec![ast::TypeParam {
            name: "value".to_string(),
            ty: Some("text".to_string()),
        }]
    }

    fn base(&self) -> &str {
        "text"
    }

    fn is_pseudo(&self) -> bool {
        true
    }

    fn accepts_collate(&self) -> bool {
        true
    }

    fn order(&self) -> Order {
        Order::Stored
    }
}

impl RegisteredType for Unknown {
    fn format_name(&self) -> FormatName {
        FormatName::Plain("unknown")
    }
}
