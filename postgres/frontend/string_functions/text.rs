//! The text functions of `varlena.c` and `oracle_compat.c`.

use crate::error::sqlstate_error;
use turso_core::{LimboError, Result};
use turso_pg_parser::sqlstate::{
    SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE, SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
};

const MAX_ALLOC_SIZE: usize = 0x3fff_ffff;
const VARHDRSZ: usize = 4;
const MAX_CHAR_LENGTH: usize = 4;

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

/// `lpad` and `rpad`: `text` cut or padded to `length` characters with `fill`.
pub(super) fn pad(text: &str, length: i32, fill: &str, on_left: bool) -> Result<String> {
    let length = length.max(0) as usize;
    let kept = char_length(text).min(length as i64) as usize;
    let length = if fill.is_empty() { kept } else { length };
    check_allocation(length)?;
    let mut padding = buffer(0)?;
    padding.extend(fill.chars().cycle().take(length - kept));
    let mut kept_text = buffer(0)?;
    kept_text.extend(text.chars().take(kept));
    let (first, second) = if on_left {
        (padding, kept_text)
    } else {
        (kept_text, padding)
    };
    let mut result = buffer(first.len() + second.len())?;
    result.push_str(&first);
    result.push_str(&second);
    Ok(result)
}

/// `btrim`, `ltrim` and `rtrim`: `text` without the characters of `set` at the chosen ends.
pub(super) fn trim<'a>(text: &'a str, set: &str, at_start: bool, at_end: bool) -> &'a str {
    if text.is_empty() || set.is_empty() {
        return text;
    }
    let in_set = |character: char| set.contains(character);
    let mut trimmed = text;
    if at_start {
        trimmed = trimmed.trim_start_matches(in_set);
    }
    if at_end {
        trimmed = trimmed.trim_end_matches(in_set);
    }
    trimmed
}

/// Fails with 54000 when the result may be larger than PostgreSQL allocates.
fn check_allocation(characters: usize) -> Result<()> {
    let fits = characters
        .checked_mul(MAX_CHAR_LENGTH)
        .and_then(|bytes| bytes.checked_add(VARHDRSZ))
        .is_some_and(|bytes| i32::try_from(bytes).is_ok() && bytes <= MAX_ALLOC_SIZE);
    if fits {
        Ok(())
    } else {
        Err(requested_length_too_large())
    }
}

fn requested_length_too_large() -> LimboError {
    sqlstate_error(
        SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
        "requested length too large",
        None,
    )
}

fn buffer(bytes: usize) -> Result<String> {
    let mut text = String::new();
    text.try_reserve_exact(bytes)?;
    Ok(text)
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

    #[test]
    fn pad_cuts_or_extends_to_a_number_of_characters() {
        let lpad = |text, length, fill| pad(text, length, fill, true).unwrap();
        let rpad = |text, length, fill| pad(text, length, fill, false).unwrap();
        assert_eq!(lpad("hi", 5, "xy"), "xyxhi");
        assert_eq!(rpad("hi", 5, "xy"), "hixyx");
        assert_eq!(lpad("hello", 2, "x"), "he");
        assert_eq!(rpad("hello", 2, "x"), "he");
        assert_eq!(lpad("hi", 5, ""), "hi");
        assert_eq!(rpad("hi", 5, ""), "hi");
        assert_eq!(lpad("hello", 2, ""), "he");
        assert_eq!(lpad("hi", -3, "x"), "");
        assert_eq!(lpad("é", 3, "ñ"), "ññé");
        assert_eq!(rpad("日本", 4, "語"), "日本語語");
        assert!(error_of(pad("a", 268_435_455, "x", true)).contains("requested length too large"));
        assert_eq!(pad("", 3, "ab", false).unwrap(), "aba");
    }

    #[test]
    fn trim_removes_characters_of_the_set() {
        assert_eq!(trim("xxhixx", "x", true, true), "hi");
        assert_eq!(trim("xxhixx", "x", true, false), "hixx");
        assert_eq!(trim("xxhixx", "x", false, true), "xxhi");
        assert_eq!(trim("xyxhiyx", "xy", true, true), "hi");
        assert_eq!(trim("  hi ", " ", true, true), "hi");
        assert_eq!(trim("hi", "", true, true), "hi");
        assert_eq!(trim("", "x", true, true), "");
        assert_eq!(trim("xxx", "x", true, true), "");
        assert_eq!(trim("ééaéé", "é", true, true), "a");
    }
}
