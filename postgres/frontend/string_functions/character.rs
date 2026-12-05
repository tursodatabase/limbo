//! `ascii`, `chr` and `unistr`: the functions between characters and code points.

use crate::error::{sqlstate_error, sqlstate_error_with_hint};
use turso_core::{LimboError, Result};
use turso_pg_parser::sqlstate::{
    SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_PROGRAM_LIMIT_EXCEEDED, SQLSTATE_SYNTAX_ERROR,
};

/// `ascii`: the code point of the first character, or 0 for an empty text.
pub(super) fn ascii(text: &str) -> i64 {
    text.chars().next().map_or(0, |character| character as i64)
}

/// `chr`: the character that has the code point `code`.
pub(super) fn chr(code: i32) -> Result<String> {
    if code < 0 {
        return Err(sqlstate_error(
            SQLSTATE_INVALID_PARAMETER_VALUE,
            "character number must be positive",
            None,
        ));
    }
    if code == 0 {
        return Err(program_limit("null character not permitted"));
    }
    if code > 0x10ffff {
        return Err(program_limit(format!(
            "requested character too large for encoding: {code}"
        )));
    }
    match char::from_u32(code as u32) {
        Some(character) => Ok(character.to_string()),
        None => Err(program_limit(format!(
            "requested character not valid for encoding: {code}"
        ))),
    }
}

fn program_limit(message: impl Into<String>) -> LimboError {
    sqlstate_error(SQLSTATE_PROGRAM_LIMIT_EXCEEDED, message, None)
}

/// `unistr`: `text` with each Unicode escape replaced by its character.
pub(super) fn unistr(text: &str) -> Result<String> {
    let bytes = text.as_bytes();
    let mut result: Vec<u8> = Vec::new();
    result.try_reserve(bytes.len())?;
    let mut first_surrogate: Option<u32> = None;
    let mut position = 0;
    while position < bytes.len() {
        let rest = &bytes[position..];
        if rest[0] != b'\\' {
            if first_surrogate.is_some() {
                return Err(invalid_surrogate_pair());
            }
            result.push(rest[0]);
            position += 1;
            continue;
        }
        if rest.get(1) == Some(&b'\\') {
            if first_surrogate.is_some() {
                return Err(invalid_surrogate_pair());
            }
            result.push(b'\\');
            position += 2;
            continue;
        }
        let (digits, length) = escape_digits(rest).ok_or_else(|| {
            sqlstate_error_with_hint(
                SQLSTATE_SYNTAX_ERROR,
                "invalid Unicode escape",
                "Unicode escapes must be \\XXXX, \\+XXXXXX, \\uXXXX, or \\UXXXXXXXX.",
            )
        })?;
        let mut code = u32::from_str_radix(digits, 16).expect("the digits are hexadecimal");
        if !(code > 0 && code <= 0x10ffff) {
            return Err(sqlstate_error(
                SQLSTATE_INVALID_PARAMETER_VALUE,
                format!("invalid Unicode code point: {code:04X}"),
                None,
            ));
        }
        match first_surrogate.take() {
            Some(first) if is_second_surrogate(code) => {
                code = ((first & 0x3ff) << 10) + 0x10000 + (code & 0x3ff);
            }
            Some(_) => return Err(invalid_surrogate_pair()),
            None if is_second_surrogate(code) => return Err(invalid_surrogate_pair()),
            None => {}
        }
        if (0xd800..=0xdbff).contains(&code) {
            first_surrogate = Some(code);
        } else {
            let character = char::from_u32(code).expect("a surrogate is never written");
            result.extend_from_slice(character.to_string().as_bytes());
        }
        position += length;
    }
    if first_surrogate.is_some() {
        return Err(invalid_surrogate_pair());
    }
    Ok(String::from_utf8(result).expect("the input is UTF8 and the escapes are characters"))
}

fn is_second_surrogate(code: u32) -> bool {
    (0xdc00..=0xdfff).contains(&code)
}

/// The hexadecimal digits of the escape at the start of `rest`, and its length.
fn escape_digits(rest: &[u8]) -> Option<(&str, usize)> {
    let hex = |range: std::ops::Range<usize>| {
        let digits = rest.get(range)?;
        digits
            .iter()
            .all(u8::is_ascii_hexdigit)
            .then(|| std::str::from_utf8(digits).expect("hexadecimal digits are ASCII"))
    };
    if let Some(digits) = hex(1..5) {
        return Some((digits, 5));
    }
    match rest.get(1)? {
        b'u' => hex(2..6).map(|digits| (digits, 6)),
        b'+' => hex(2..8).map(|digits| (digits, 8)),
        b'U' => hex(2..10).map(|digits| (digits, 10)),
        _ => None,
    }
}

fn invalid_surrogate_pair() -> LimboError {
    sqlstate_error(
        SQLSTATE_SYNTAX_ERROR,
        "invalid Unicode surrogate pair",
        None,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn error_of<T>(result: Result<T>) -> String {
        result.map(|_| ()).unwrap_err().to_string()
    }

    #[test]
    fn ascii_is_the_code_point_of_the_first_character() {
        assert_eq!(ascii("A"), 65);
        assert_eq!(ascii("é"), 233);
        assert_eq!(ascii("😀x"), 0x1f600);
        assert_eq!(ascii(""), 0);
    }

    #[test]
    fn chr_builds_a_character_or_fails() {
        assert_eq!(chr(65).unwrap(), "A");
        assert_eq!(chr(233).unwrap(), "é");
        assert_eq!(chr(0x1f600).unwrap(), "😀");
        assert_eq!(chr(0x10ffff).unwrap(), "\u{10ffff}");
        assert!(error_of(chr(-1)).contains("character number must be positive"));
        assert!(error_of(chr(0)).contains("null character not permitted"));
        assert!(
            error_of(chr(0x110000)).contains("requested character too large for encoding: 1114112")
        );
        assert!(error_of(chr(0xd800)).contains("requested character not valid for encoding: 55296"));
        assert!(error_of(chr(0xdfff)).contains("requested character not valid for encoding"));
    }

    #[test]
    fn unistr_reads_the_four_escape_forms() {
        assert_eq!(unistr("a\\0041b").unwrap(), "aAb");
        assert_eq!(unistr("\\u00e9\\+0000E9\\U000000e9").unwrap(), "ééé");
        assert_eq!(unistr("\\\\").unwrap(), "\\");
        assert_eq!(unistr("plain é").unwrap(), "plain é");
        assert_eq!(unistr("").unwrap(), "");
    }

    #[test]
    fn unistr_joins_surrogate_pairs() {
        assert_eq!(unistr("\\D83D\\DE00").unwrap(), "😀");
        assert_eq!(unistr("\\uD83D\\uDE00x").unwrap(), "😀x");
        assert_eq!(unistr("\\+01F600").unwrap(), "😀");
    }

    #[test]
    fn unistr_refuses_bad_input() {
        assert!(error_of(unistr("\\")).contains("invalid Unicode escape"));
        assert!(error_of(unistr("\\00")).contains("invalid Unicode escape"));
        assert!(error_of(unistr("\\u00")).contains("invalid Unicode escape"));
        assert!(error_of(unistr("\\x0041")).contains("invalid Unicode escape"));
        assert!(error_of(unistr("\\0000")).contains("invalid Unicode code point: 0000"));
        assert!(error_of(unistr("\\+110000")).contains("invalid Unicode code point: 110000"));
        assert!(error_of(unistr("\\D83D")).contains("invalid Unicode surrogate pair"));
        assert!(error_of(unistr("\\D83Dx")).contains("invalid Unicode surrogate pair"));
        assert!(error_of(unistr("\\D83D\\\\")).contains("invalid Unicode surrogate pair"));
        assert!(error_of(unistr("\\DE00")).contains("invalid Unicode surrogate pair"));
        assert!(error_of(unistr("\\D83D\\0041")).contains("invalid Unicode surrogate pair"));
    }
}
