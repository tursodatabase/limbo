//! `encode` and `decode` of `encode.c`: the `hex`, `base64` and `escape` formats.

use crate::error::{sqlstate_error, sqlstate_error_with_hint};
use turso_core::{LimboError, Result};
use turso_pg_parser::sqlstate::{
    SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_INVALID_TEXT_REPRESENTATION,
    SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
};

const MAX_ALLOC_SIZE: u64 = 0x3fff_ffff;
const VARHDRSZ: u64 = 4;

enum Format {
    Hex,
    Base64,
    Escape,
}

const BASE64_DIGITS: &[u8; 64] =
    b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

/// `binary_encode`: `bytes` written as text in the format `format`.
pub(super) fn encode(bytes: &[u8], format: &str) -> Result<String> {
    let format = find_format(format)?;
    let length = match format {
        Format::Hex => bytes.len() as u64 * 2,
        Format::Base64 => (bytes.len() as u64).div_ceil(3) * 4 + bytes.len() as u64 / (76 * 3 / 4),
        Format::Escape => escape_length(bytes),
    };
    if length > MAX_ALLOC_SIZE - VARHDRSZ {
        return Err(sqlstate_error(
            SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
            "result of encoding conversion is too large",
            None,
        ));
    }
    let mut text = String::new();
    text.try_reserve_exact(length as usize)?;
    match format {
        Format::Hex => hex_encode(bytes, &mut text),
        Format::Base64 => base64_encode(bytes, &mut text),
        Format::Escape => escape_encode(bytes, &mut text),
    }
    Ok(text)
}

/// `binary_decode`: the bytes that `text` writes in the format `format`.
pub(super) fn decode(text: &str, format: &str) -> Result<Vec<u8>> {
    let format = find_format(format)?;
    let length = match format {
        Format::Hex => text.len() as u64 >> 1,
        Format::Base64 => (text.len() as u64 * 3) >> 2,
        Format::Escape => escape_decoded_length(text.as_bytes())?,
    };
    if length > MAX_ALLOC_SIZE - VARHDRSZ {
        return Err(sqlstate_error(
            SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
            "result of decoding conversion is too large",
            None,
        ));
    }
    let mut bytes = Vec::new();
    bytes.try_reserve_exact(length as usize)?;
    match format {
        Format::Hex => hex_decode(text, &mut bytes)?,
        Format::Base64 => base64_decode(text, &mut bytes)?,
        Format::Escape => escape_decode(text.as_bytes(), &mut bytes),
    }
    Ok(bytes)
}

fn find_format(name: &str) -> Result<Format> {
    if name.eq_ignore_ascii_case("hex") {
        Ok(Format::Hex)
    } else if name.eq_ignore_ascii_case("base64") {
        Ok(Format::Base64)
    } else if name.eq_ignore_ascii_case("escape") {
        Ok(Format::Escape)
    } else {
        Err(sqlstate_error(
            SQLSTATE_INVALID_PARAMETER_VALUE,
            format!("unrecognized encoding: \"{name}\""),
            None,
        ))
    }
}

fn hex_encode(bytes: &[u8], text: &mut String) {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    for byte in bytes {
        text.push(DIGITS[usize::from(byte >> 4)] as char);
        text.push(DIGITS[usize::from(byte & 15)] as char);
    }
}

fn hex_decode(text: &str, bytes: &mut Vec<u8>) -> Result<()> {
    let data = text.as_bytes();
    let mut position = 0;
    while position < data.len() {
        if matches!(data[position], b' ' | b'\n' | b'\t' | b'\r') {
            position += 1;
            continue;
        }
        let invalid_digit = |position| {
            invalid_parameter(format!(
                "invalid hexadecimal digit: \"{}\"",
                character_at(text, position)
            ))
        };
        let high = hex_value(data[position]).ok_or_else(|| invalid_digit(position))?;
        position += 1;
        if position >= data.len() {
            return Err(invalid_parameter(
                "invalid hexadecimal data: odd number of digits",
            ));
        }
        let low = hex_value(data[position]).ok_or_else(|| invalid_digit(position))?;
        position += 1;
        bytes.push(high << 4 | low);
    }
    Ok(())
}

fn hex_value(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

fn base64_encode(bytes: &[u8], text: &mut String) {
    let mut line_length = 0;
    let digit = |index: u32| BASE64_DIGITS[(index & 0x3f) as usize] as char;
    for chunk in bytes.chunks(3) {
        let mut buffer = 0u32;
        for (position, byte) in chunk.iter().enumerate() {
            buffer |= u32::from(*byte) << ((2 - position) * 8);
        }
        text.push(digit(buffer >> 18));
        text.push(digit(buffer >> 12));
        text.push(if chunk.len() > 1 {
            digit(buffer >> 6)
        } else {
            '='
        });
        text.push(if chunk.len() > 2 { digit(buffer) } else { '=' });
        line_length += 4;
        if chunk.len() == 3 && line_length >= 76 {
            text.push('\n');
            line_length = 0;
        }
    }
}

fn base64_decode(text: &str, bytes: &mut Vec<u8>) -> Result<()> {
    let data = text.as_bytes();
    let mut buffer = 0u32;
    let mut position_in_group = 0;
    let mut end = 0;
    for (index, &byte) in data.iter().enumerate() {
        if matches!(byte, b' ' | b'\t' | b'\n' | b'\r') {
            continue;
        }
        let value = if byte == b'=' {
            if end == 0 {
                end = match position_in_group {
                    2 => 1,
                    3 => 2,
                    _ => {
                        return Err(invalid_parameter(
                            "unexpected \"=\" while decoding base64 sequence",
                        ))
                    }
                };
            }
            0
        } else {
            let value = BASE64_DIGITS
                .iter()
                .position(|digit| *digit == byte)
                .ok_or_else(|| {
                    invalid_parameter(format!(
                        "invalid symbol \"{}\" found while decoding base64 sequence",
                        character_at(text, index)
                    ))
                })?;
            value as u32
        };
        buffer = (buffer << 6) + value;
        position_in_group += 1;
        if position_in_group == 4 {
            bytes.push((buffer >> 16) as u8);
            if end == 0 || end > 1 {
                bytes.push((buffer >> 8) as u8);
            }
            if end == 0 || end > 2 {
                bytes.push(buffer as u8);
            }
            buffer = 0;
            position_in_group = 0;
        }
    }
    if position_in_group != 0 {
        return Err(sqlstate_error_with_hint(
            SQLSTATE_INVALID_PARAMETER_VALUE,
            "invalid base64 end sequence",
            "Input data is missing padding, is truncated, or is otherwise corrupted.",
        ));
    }
    Ok(())
}

fn invalid_parameter(message: impl Into<String>) -> LimboError {
    sqlstate_error(SQLSTATE_INVALID_PARAMETER_VALUE, message, None)
}

/// The character at `position` of `text`, for an error message.
fn character_at(text: &str, position: usize) -> &str {
    let length = text[position..].chars().next().map_or(0, char::len_utf8);
    &text[position..position + length]
}

fn escape_length(bytes: &[u8]) -> u64 {
    bytes
        .iter()
        .map(|byte| match byte {
            0 | 0x80..=0xff => 4,
            b'\\' => 2,
            _ => 1,
        })
        .sum()
}

fn escape_encode(bytes: &[u8], text: &mut String) {
    for &byte in bytes {
        match byte {
            0 | 0x80..=0xff => {
                text.push('\\');
                text.push((b'0' + (byte >> 6)) as char);
                text.push((b'0' + ((byte >> 3) & 7)) as char);
                text.push((b'0' + (byte & 7)) as char);
            }
            b'\\' => text.push_str("\\\\"),
            _ => text.push(byte as char),
        }
    }
}

fn escape_decoded_length(data: &[u8]) -> Result<u64> {
    let mut position = 0;
    let mut length = 0;
    while position < data.len() {
        if data[position] != b'\\' {
            position += 1;
        } else {
            let (_, size) = escape_sequence(&data[position..]).ok_or_else(invalid_bytea_input)?;
            position += size;
        }
        length += 1;
    }
    Ok(length)
}

fn invalid_bytea_input() -> LimboError {
    sqlstate_error(
        SQLSTATE_INVALID_TEXT_REPRESENTATION,
        "invalid input syntax for type bytea",
        None,
    )
}

fn escape_decode(data: &[u8], bytes: &mut Vec<u8>) {
    let mut position = 0;
    while position < data.len() {
        if data[position] != b'\\' {
            bytes.push(data[position]);
            position += 1;
        } else {
            let (byte, size) =
                escape_sequence(&data[position..]).expect("the length pass accepted the escapes");
            bytes.push(byte);
            position += size;
        }
    }
}

/// The byte and the length of the escape sequence at the start of `data`.
fn escape_sequence(data: &[u8]) -> Option<(u8, usize)> {
    match data {
        [b'\\', first @ b'0'..=b'3', second @ b'0'..=b'7', third @ b'0'..=b'7', ..] => Some((
            ((first - b'0') << 6) | ((second - b'0') << 3) | (third - b'0'),
            4,
        )),
        [b'\\', b'\\', ..] => Some((b'\\', 2)),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn error_of<T>(result: Result<T>) -> String {
        result.map(|_| ()).unwrap_err().to_string()
    }

    #[test]
    fn hex_round_trips_and_skips_white_space() {
        assert_eq!(encode(b"\x00\xffA", "hex").unwrap(), "00ff41");
        assert_eq!(encode(b"", "hex").unwrap(), "");
        assert_eq!(decode("00FF41", "hex").unwrap(), b"\x00\xffA");
        assert_eq!(decode(" 00 ff\n41\t\r", "hex").unwrap(), b"\x00\xffA");
        assert_eq!(decode("", "HEX").unwrap(), b"");
    }

    #[test]
    fn hex_decode_refuses_bad_digits() {
        assert!(error_of(decode("0g", "hex")).contains("invalid hexadecimal digit: \"g\""));
        assert!(error_of(decode("g0", "hex")).contains("invalid hexadecimal digit: \"g\""));
        assert!(error_of(decode("é0", "hex")).contains("invalid hexadecimal digit: \"é\""));
        assert!(error_of(decode("0é", "hex")).contains("invalid hexadecimal digit: \"é\""));
        assert!(error_of(decode("abc", "hex")).contains("odd number of digits"));
        assert!(error_of(decode("0 1", "hex")).contains("invalid hexadecimal digit: \" \""));
    }

    #[test]
    fn base64_encodes_with_padding_and_line_breaks() {
        assert_eq!(encode(b"", "base64").unwrap(), "");
        assert_eq!(encode(b"a", "base64").unwrap(), "YQ==");
        assert_eq!(encode(b"ab", "base64").unwrap(), "YWI=");
        assert_eq!(encode(b"abc", "base64").unwrap(), "YWJj");
        let long = encode(&[0u8; 60], "base64").unwrap();
        assert_eq!(long.lines().map(str::len).collect::<Vec<_>>(), [76, 4]);
        let exact = encode(&[0u8; 57], "base64").unwrap();
        assert_eq!(exact.lines().map(str::len).collect::<Vec<_>>(), [76]);
        assert!(exact.ends_with('\n'));
    }

    #[test]
    fn base64_decodes_what_it_encodes() {
        assert_eq!(decode("YQ==", "base64").unwrap(), b"a");
        assert_eq!(decode("YWI=", "base64").unwrap(), b"ab");
        assert_eq!(decode("YW Jj\n", "base64").unwrap(), b"abc");
        assert_eq!(decode("", "base64").unwrap(), b"");
        let long = encode(&[7u8; 100], "base64").unwrap();
        assert_eq!(decode(&long, "base64").unwrap(), vec![7u8; 100]);
    }

    #[test]
    fn base64_decode_refuses_bad_input() {
        assert!(error_of(decode("Y", "base64")).contains("invalid base64 end sequence"));
        assert!(error_of(decode("YQ=", "base64")).contains("invalid base64 end sequence"));
        assert!(error_of(decode("=YQ=", "base64")).contains("unexpected \"=\""));
        assert!(error_of(decode("Y=Q=", "base64")).contains("unexpected \"=\""));
        assert!(error_of(decode("YQ!=", "base64")).contains("invalid symbol \"!\""));
        assert!(error_of(decode("YQé=", "base64")).contains("invalid symbol \"é\""));
    }

    #[test]
    fn escape_writes_backslashes_and_high_bytes() {
        assert_eq!(
            encode(b"a\\b\x00\xff", "escape").unwrap(),
            "a\\\\b\\000\\377"
        );
        assert_eq!(
            decode("a\\\\b\\000\\377", "escape").unwrap(),
            b"a\\b\x00\xff"
        );
        assert_eq!(decode("", "escape").unwrap(), b"");
        assert_eq!(decode("é", "escape").unwrap(), "é".as_bytes());
    }

    #[test]
    fn escape_decode_refuses_a_lone_backslash() {
        for text in ["\\", "a\\", "\\4", "\\400", "\\08", "\\x"] {
            assert!(
                error_of(decode(text, "escape")).contains("invalid input syntax for type bytea"),
                "{text}"
            );
        }
    }

    #[test]
    fn an_unknown_format_fails() {
        assert!(error_of(encode(b"a", "rot13")).contains("unrecognized encoding: \"rot13\""));
        assert!(error_of(decode("a", "")).contains("unrecognized encoding: \"\""));
    }
}
