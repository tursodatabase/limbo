//! Enum types: a label for each integer a column stores, sorted in the order
//! the labels are given.

/// A label of an enum type and the integer a column stores for it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnumValue {
    pub id: i64,
    pub label: String,
}
