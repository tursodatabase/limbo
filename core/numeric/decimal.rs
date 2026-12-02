//! The `numeric` type: an exact decimal number that behaves as PostgreSQL's
//! numeric does.

mod arithmetic;
mod order;
mod typmod;
mod value;

pub use order::{numeric_check_stored, numeric_compare, numeric_compare_operands, numeric_hash};
pub use value::{Decimal, DSCALE_MAX};

/// The text of the numeric that `text` reads as, such as `0.002` for `2e-3`.
pub fn format_numeric_text(text: &str) -> crate::Result<String> {
    text.parse::<Decimal>().map(|value| value.to_string())
}
