//! Enum types: a label for each integer a column stores, sorted in the order
//! the labels are given.

use crate::ast;
use crate::{LimboError, Result};

/// A label of an enum type and the integer a column stores for it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnumValue {
    pub id: i64,
    pub label: String,
}

/// The ids of `labels`: a label without an id gets the one after the id
/// before it, and the first gets 1. No two labels have the same label or the
/// same id.
pub fn resolve_enum_values(labels: &[ast::EnumLabel]) -> Result<Vec<EnumValue>> {
    let mut values: Vec<EnumValue> = Vec::with_capacity(labels.len());
    for label in labels {
        let id = match (label.id, values.last()) {
            (Some(id), _) => id,
            (None, None) => 1,
            (None, Some(previous)) => previous.id.checked_add(1).ok_or_else(|| {
                LimboError::ParseError(format!("no id is left for enum label '{}'", label.label))
            })?,
        };
        if values.iter().any(|value| value.label == label.label) {
            return Err(LimboError::ParseError(format!(
                "duplicate enum label '{}'",
                label.label
            )));
        }
        if values.iter().any(|value| value.id == id) {
            return Err(LimboError::ParseError(format!(
                "duplicate enum label id {id}"
            )));
        }
        values.push(EnumValue {
            id,
            label: label.label.clone(),
        });
    }
    Ok(values)
}

/// An identity for an enum type whose stored statement has none: the same
/// for the same name and labels.
pub fn enum_identity_of(name: &str, values: &[EnumValue]) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut hasher = rapidhash::fast::RapidHasher::default();
    name.hash(&mut hasher);
    for value in values {
        value.id.hash(&mut hasher);
        value.label.hash(&mut hasher);
    }
    hasher.finish()
}

/// The ENCODE of an enum type: the id of the label, or an error for a text
/// that is not a label. `display_name` is how the error writes the type.
pub(crate) fn enum_encode(display_name: &str, values: &[EnumValue]) -> ast::Expr {
    let invalid = ast::Expr::Raise(
        ast::ResolveType::Abort,
        Some(Box::new(ast::Expr::Binary(
            Box::new(ast::Expr::Binary(
                Box::new(string_literal(&format!(
                    "invalid input value for enum {display_name}: \""
                ))),
                ast::Operator::Concat,
                Box::new(value()),
            )),
            ast::Operator::Concat,
            Box::new(string_literal("\"")),
        ))),
    );
    case_of_value(
        values
            .iter()
            .map(|v| (string_literal(&v.label), integer_literal(v.id))),
        invalid,
    )
}

/// The DECODE of an enum type: the label of the id.
pub(crate) fn enum_decode(values: &[EnumValue]) -> ast::Expr {
    if values.is_empty() {
        return ast::Expr::Cast {
            expr: Box::new(value()),
            type_name: Some(ast::Type {
                name: "text".to_string(),
                size: None,
                array_dimensions: 0,
            }),
        };
    }
    case_of_value(
        values
            .iter()
            .map(|v| (integer_literal(v.id), string_literal(&v.label))),
        ast::Expr::Literal(ast::Literal::Null),
    )
}

fn case_of_value(
    pairs: impl Iterator<Item = (ast::Expr, ast::Expr)>,
    otherwise: ast::Expr,
) -> ast::Expr {
    let when_then_pairs: Vec<_> = pairs
        .map(|(when, then)| (Box::new(when), Box::new(then)))
        .collect();
    if when_then_pairs.is_empty() {
        return otherwise;
    }
    ast::Expr::Case {
        base: Some(Box::new(value())),
        when_then_pairs,
        else_expr: Some(Box::new(otherwise)),
    }
}

fn value() -> ast::Expr {
    ast::Expr::Id(ast::Name::exact("value".to_string()))
}

fn string_literal(text: &str) -> ast::Expr {
    ast::Expr::Literal(ast::Literal::String(format!(
        "'{}'",
        text.replace('\'', "''")
    )))
}

fn integer_literal(id: i64) -> ast::Expr {
    let digits = ast::Expr::Literal(ast::Literal::Numeric(id.unsigned_abs().to_string()));
    if id < 0 {
        ast::Expr::Unary(ast::UnaryOperator::Negative, Box::new(digits))
    } else {
        digits
    }
}
