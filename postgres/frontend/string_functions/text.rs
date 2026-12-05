//! The text functions of `varlena.c` and `oracle_compat.c`.

use crate::error::sqlstate_error;
use turso_core::{LimboError, Result};
use turso_pg_parser::sqlstate::{
    SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE,
    SQLSTATE_PROGRAM_LIMIT_EXCEEDED, SQLSTATE_SUBSTRING_ERROR,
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

/// `textoverlay`: replaces `length` characters from `start` with `replacement`.
pub(super) fn overlay(
    text: &str,
    replacement: &str,
    start: i32,
    length: Option<i32>,
) -> Result<String> {
    let length = match length {
        Some(length) => length,
        None => i32::try_from(char_length(replacement)).map_err(|_| integer_out_of_range())?,
    };
    if start <= 0 {
        return Err(negative_substring_length());
    }
    let after = start.checked_add(length).ok_or_else(integer_out_of_range)?;
    let before = substring(text, 1, Some(start - 1))?;
    let rest = substring(text, after, None)?;
    let mut result = buffer(before.len() + replacement.len() + rest.len())?;
    result.push_str(&before);
    result.push_str(replacement);
    result.push_str(&rest);
    Ok(result)
}

pub(super) fn integer_out_of_range() -> LimboError {
    sqlstate_error(
        SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE,
        "integer out of range",
        None,
    )
}

/// `text_substring`: the characters from `start` (one-based) for `length` characters.
pub(super) fn substring(text: &str, start: i32, length: Option<i32>) -> Result<String> {
    let first = i64::from(start.max(1));
    let end = match length {
        None => None,
        Some(length) if length < 0 => return Err(negative_substring_length()),
        Some(length) => match start.checked_add(length) {
            None => None,
            Some(end) if end <= 1 => return Ok(String::new()),
            Some(end) => Some(i64::from(end)),
        },
    };
    let skipped = (first - 1) as usize;
    let mut taken = buffer(0)?;
    let characters = text.chars().skip(skipped);
    match end {
        Some(end) => taken.extend(characters.take((end - first) as usize)),
        None => taken.extend(characters),
    }
    Ok(taken)
}

fn negative_substring_length() -> LimboError {
    sqlstate_error(
        SQLSTATE_SUBSTRING_ERROR,
        "negative substring length not allowed",
        None,
    )
}

/// `text_left`: the first `count` characters, or all but the last `-count`.
pub(super) fn left(text: &str, count: i32) -> String {
    let kept = if count < 0 {
        char_length(text) + i64::from(count)
    } else {
        i64::from(count)
    };
    text.chars().take(kept.max(0) as usize).collect()
}

/// `text_right`: the last `count` characters, or all but the first `-count`.
pub(super) fn right(text: &str, count: i32) -> String {
    let skipped = if count < 0 {
        -i64::from(count)
    } else {
        char_length(text) - i64::from(count)
    };
    text.chars().skip(skipped.max(0) as usize).collect()
}

/// `text_reverse`.
pub(super) fn reverse(text: &str) -> String {
    text.chars().rev().collect()
}

/// `repeat`: `text` written `count` times.
pub(super) fn repeat(text: &str, count: i32) -> Result<String> {
    let count = count.max(0);
    let size = i32::try_from(text.len())
        .ok()
        .and_then(|length| count.checked_mul(length))
        .and_then(|bytes| bytes.checked_add(VARHDRSZ as i32))
        .filter(|bytes| *bytes as usize <= MAX_ALLOC_SIZE)
        .ok_or_else(requested_length_too_large)?;
    let mut result = buffer(size as usize - VARHDRSZ)?;
    if !text.is_empty() {
        for _ in 0..count {
            result.push_str(text);
        }
    }
    Ok(result)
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

/// `translate`: replaces the characters of `from` with those of `to`, or drops them.
pub(super) fn translate(text: &str, from: &str, to: &str) -> Result<String> {
    if text.is_empty() {
        return Ok(String::new());
    }
    check_allocation(text.len())?;
    let from: Vec<char> = from.chars().collect();
    let to: Vec<char> = to.chars().collect();
    let mut result = buffer(0)?;
    for character in text.chars() {
        match from.iter().position(|candidate| *candidate == character) {
            Some(index) => result.extend(to.get(index)),
            None => result.push(character),
        }
    }
    Ok(result)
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

/// `replace_text`: replaces each match of `from` with `to`.
pub(super) fn replace(text: &str, from: &str, to: &str) -> Result<String> {
    if text.is_empty() || from.is_empty() {
        return Ok(text.to_string());
    }
    let mut result = buffer(text.len())?;
    let mut rest = text;
    while let Some(offset) = rest.find(from) {
        result.try_reserve(offset + to.len())?;
        result.push_str(&rest[..offset]);
        result.push_str(to);
        rest = &rest[offset + from.len()..];
    }
    result.try_reserve(rest.len())?;
    result.push_str(rest);
    Ok(result)
}

fn buffer(bytes: usize) -> Result<String> {
    let mut text = String::new();
    text.try_reserve_exact(bytes)?;
    Ok(text)
}

/// `text_position`: the one-based character position of `needle`, or 0.
pub(super) fn position(text: &str, needle: &str) -> i64 {
    if needle.is_empty() {
        return 1;
    }
    text.find(needle)
        .map_or(0, |offset| char_length(&text[..offset]) + 1)
}

/// `textlen`: the number of characters.
pub(super) fn char_length(text: &str) -> i64 {
    text.chars().count() as i64
}

/// `split_part`: the field `field` of `text`, counted from the end when negative.
pub(super) fn split_part<'a>(text: &'a str, delimiter: &str, field: i32) -> Result<&'a str> {
    if field == 0 {
        return Err(sqlstate_error(
            SQLSTATE_INVALID_PARAMETER_VALUE,
            "field position must not be zero",
            None,
        ));
    }
    if text.is_empty() {
        return Ok("");
    }
    let only_field = |text| if field == 1 || field == -1 { text } else { "" };
    if delimiter.is_empty() {
        return Ok(only_field(text));
    }
    let fields: Vec<&str> = text.split(delimiter).collect();
    if fields.len() == 1 {
        return Ok(only_field(text));
    }
    let number = if field < 0 {
        i64::from(field) + fields.len() as i64 + 1
    } else {
        i64::from(field)
    };
    Ok(usize::try_from(number - 1)
        .ok()
        .and_then(|index| fields.get(index))
        .copied()
        .unwrap_or(""))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sub(text: &str, start: i32, length: Option<i32>) -> String {
        substring(text, start, length).unwrap()
    }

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
    fn substring_follows_the_sql_rules() {
        assert_eq!(sub("hello", 2, Some(3)), "ell");
        assert_eq!(sub("hello", 0, Some(3)), "he");
        assert_eq!(sub("hello", -1, Some(3)), "h");
        assert_eq!(sub("hello", -2, Some(3)), "");
        assert_eq!(sub("hello", 1, Some(0)), "");
        assert_eq!(sub("hello", 6, Some(2)), "");
        assert_eq!(sub("hello", 5, Some(10)), "o");
        assert_eq!(sub("hello", 3, None), "llo");
        assert_eq!(sub("hello", -5, None), "hello");
        assert_eq!(sub("héé😀", 2, Some(2)), "éé");
        assert_eq!(sub("hello", 2, Some(i32::MAX)), "ello");
        assert_eq!(sub("hello", i32::MIN, Some(i32::MAX)), "");
        assert_eq!(sub("hello", -1, Some(i32::MAX)), "hello");
        assert_eq!(sub("hello", i32::MAX, None), "");
        assert!(error_of(substring("hello", 1, Some(-1))).contains("negative substring length"));
    }

    #[test]
    fn overlay_replaces_a_range() {
        let run =
            |text, replacement, start, length| overlay(text, replacement, start, length).unwrap();
        assert_eq!(run("abcdef", "XX", 2, Some(3)), "aXXef");
        assert_eq!(run("abcdef", "XX", 2, None), "aXXdef");
        assert_eq!(run("abcdef", "", 2, Some(0)), "abcdef");
        assert_eq!(run("abc", "XYZ", 5, Some(1)), "abcXYZ");
        assert_eq!(run("abcdef", "X", 1, Some(-5)), "Xabcdef");
        assert_eq!(run("héllo", "é", 2, None), "héllo");
        assert!(error_of(overlay("abc", "x", 0, None)).contains("negative substring length"));
        assert!(error_of(overlay("abc", "x", i32::MAX, Some(1))).contains("integer out of range"));
    }

    #[test]
    fn left_and_right_take_characters_from_each_end() {
        assert_eq!(left("héllo", 2), "hé");
        assert_eq!(left("héllo", -2), "hél");
        assert_eq!(left("héllo", -9), "");
        assert_eq!(left("héllo", 9), "héllo");
        assert_eq!(left("abc", i32::MIN), "");
        assert_eq!(right("héllo", 2), "lo");
        assert_eq!(right("héllo", -2), "llo");
        assert_eq!(right("héllo", -9), "");
        assert_eq!(right("héllo", 9), "héllo");
        assert_eq!(right("abc", 0), "");
        assert_eq!(right("abc", i32::MIN), "");
    }

    #[test]
    fn repeat_counts_down_to_zero_and_checks_the_size() {
        assert_eq!(repeat("ab", 3).unwrap(), "ababab");
        assert_eq!(repeat("ab", 0).unwrap(), "");
        assert_eq!(repeat("ab", -4).unwrap(), "");
        assert_eq!(repeat("", i32::MAX).unwrap(), "");
        assert!(error_of(repeat("ab", i32::MAX)).contains("requested length too large"));
        assert!(error_of(repeat("é", 536_870_912)).contains("requested length too large"));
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

    #[test]
    fn translate_maps_and_drops_characters() {
        let run = |text, from, to| translate(text, from, to).unwrap();
        assert_eq!(run("12345", "143", "ax"), "a2x5");
        assert_eq!(run("abc", "abc", ""), "");
        assert_eq!(run("aab", "aa", "xy"), "xxb");
        assert_eq!(run("héllo", "é", "e"), "hello");
        assert_eq!(run("abc", "", "xyz"), "abc");
        assert_eq!(run("", "a", "b"), "");
    }

    #[test]
    fn replace_works_from_left_to_right_without_overlap() {
        let run = |text, from, to| replace(text, from, to).unwrap();
        assert_eq!(run("abcabc", "b", "XX"), "aXXcaXXc");
        assert_eq!(run("aaa", "aa", "b"), "ba");
        assert_eq!(run("abc", "", "x"), "abc");
        assert_eq!(run("", "a", "x"), "");
        assert_eq!(run("abc", "abc", ""), "");
        assert_eq!(run("héllo", "é", "e"), "hello");
    }

    #[test]
    fn position_counts_characters() {
        assert_eq!(position("héllo", "llo"), 3);
        assert_eq!(position("héllo", "z"), 0);
        assert_eq!(position("abc", ""), 1);
        assert_eq!(position("", ""), 1);
        assert_eq!(position("", "a"), 0);
        assert_eq!(position("abab", "ab"), 1);
    }

    #[test]
    fn split_part_picks_a_field() {
        let run = |text, delimiter, field| split_part(text, delimiter, field).unwrap();
        assert_eq!(run("a,b,c", ",", 2), "b");
        assert_eq!(run("a,b,c", ",", 3), "c");
        assert_eq!(run("a,b,c", ",", 4), "");
        assert_eq!(run("a,b,c", ",", -1), "c");
        assert_eq!(run("a,b,c", ",", -3), "a");
        assert_eq!(run("a,b,c", ",", -4), "");
        assert_eq!(run("a,b,c", ",", i32::MIN), "");
        assert_eq!(run("abc", ",", 1), "abc");
        assert_eq!(run("abc", ",", -1), "abc");
        assert_eq!(run("abc", ",", 2), "");
        assert_eq!(run("abc", "", 1), "abc");
        assert_eq!(run("abc", "", 2), "");
        assert_eq!(run("", ",", 1), "");
        assert_eq!(run("a,,c", ",", 2), "");
        assert_eq!(run("axxbxxc", "xx", 2), "b");
        assert_eq!(run("xxx", "xx", 2), "x");
        assert!(error_of(split_part("a", ",", 0)).contains("field position must not be zero"));
    }

    #[test]
    fn reverse_reverses_characters() {
        assert_eq!(reverse("héllo"), "olléh");
        assert_eq!(reverse(""), "");
    }
}
