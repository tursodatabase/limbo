//! The text functions of `varlena.c` and `oracle_compat.c`.

use crate::error::sqlstate_error;
use turso_core::{LimboError, Result};
use turso_pg_parser::sqlstate::SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE;

/// `bpcharlen`: the number of characters without the spaces at the end.
pub(super) fn bpchar_length(text: &str) -> i64 {
    char_length(text.trim_end_matches(' '))
}

/// `octet_length($1) * 8`, which fails when the product overflows an integer.
pub(super) fn bit_length(octets: usize) -> Result<i64> {
    i32::try_from(octets)
        .ok()
        .and_then(|octets| octets.checked_mul(8))
        .map(i64::from)
        .ok_or_else(integer_out_of_range)
}

pub(super) fn integer_out_of_range() -> LimboError {
    sqlstate_error(
        SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE,
        "integer out of range",
        None,
    )
}

/// `textlen`: the number of characters.
pub(super) fn char_length(text: &str) -> i64 {
    text.chars().count() as i64
}

#[cfg(test)]
mod tests {
    use super::*;

    fn error_of<T>(result: Result<T>) -> String {
        result.map(|_| ()).unwrap_err().to_string()
    }

    #[test]
    fn lengths_count_characters_and_bpchar_ignores_trailing_spaces() {
        assert_eq!(char_length("héllo"), 5);
        assert_eq!(char_length("😀a"), 2);
        assert_eq!(char_length(""), 0);
        assert_eq!(bpchar_length("ab  "), 2);
        assert_eq!(bpchar_length("  "), 0);
        assert_eq!(bpchar_length(" a"), 2);
    }

    #[test]
    fn bit_length_fails_when_it_overflows_an_integer() {
        assert_eq!(bit_length(3).unwrap(), 24);
        assert_eq!(bit_length(0).unwrap(), 0);
        assert_eq!(bit_length(268_435_455).unwrap(), 2_147_483_640);
        assert!(error_of(bit_length(268_435_456)).contains("integer out of range"));
    }
}
