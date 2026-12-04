//! The functions of `varlena.c` and `oracle_compat.c` that run on bytea.

use super::text::integer_out_of_range;
use crate::error::sqlstate_error;
use turso_core::{LimboError, Result};
use turso_pg_parser::sqlstate::{
    SQLSTATE_ARRAY_SUBSCRIPT_ERROR, SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_SUBSTRING_ERROR,
};

/// `bytea_overlay`: replaces `length` bytes from `start` with `replacement`.
pub(super) fn overlay(
    bytes: &[u8],
    replacement: &[u8],
    start: i32,
    length: Option<i32>,
) -> Result<Vec<u8>> {
    let length = match length {
        Some(length) => length,
        None => i32::try_from(replacement.len()).map_err(|_| integer_out_of_range())?,
    };
    if start <= 0 {
        return Err(negative_substring_length());
    }
    let after = start.checked_add(length).ok_or_else(integer_out_of_range)?;
    let before = substring(bytes, 1, Some(start - 1))?;
    let rest = substring(bytes, after, None)?;
    let mut result = buffer(before.len() + replacement.len() + rest.len())?;
    result.extend_from_slice(&before);
    result.extend_from_slice(replacement);
    result.extend_from_slice(&rest);
    Ok(result)
}

/// `bytea_substring`: the bytes from `start` (one-based) for `length` bytes.
pub(super) fn substring(bytes: &[u8], start: i32, length: Option<i32>) -> Result<Vec<u8>> {
    let first = i64::from(start.max(1));
    let end = match length {
        None => None,
        Some(length) if length < 0 => return Err(negative_substring_length()),
        Some(length) => match start.checked_add(length) {
            None => None,
            Some(end) if end < 1 => return Ok(Vec::new()),
            Some(end) => Some(i64::from(end)),
        },
    };
    let from = usize::try_from(first - 1).map_or(bytes.len(), |from| from.min(bytes.len()));
    let to = match end {
        Some(end) => usize::try_from(end - 1).map_or(bytes.len(), |to| to.min(bytes.len())),
        None => bytes.len(),
    };
    let mut taken = buffer(to.saturating_sub(from))?;
    taken.extend_from_slice(bytes.get(from..to.max(from)).unwrap_or(&[]));
    Ok(taken)
}

fn negative_substring_length() -> LimboError {
    sqlstate_error(
        SQLSTATE_SUBSTRING_ERROR,
        "negative substring length not allowed",
        None,
    )
}

/// `byteatrim`, `bytealtrim` and `byteartrim`: `bytes` without the bytes of `set` at the chosen ends.
pub(super) fn trim<'a>(bytes: &'a [u8], set: &[u8], at_start: bool, at_end: bool) -> &'a [u8] {
    if bytes.is_empty() || set.is_empty() {
        return bytes;
    }
    let mut trimmed = bytes;
    if at_start {
        let skipped = trimmed.iter().take_while(|byte| set.contains(byte)).count();
        trimmed = &trimmed[skipped..];
    }
    if at_end {
        let skipped = trimmed
            .iter()
            .rev()
            .take_while(|byte| set.contains(byte))
            .count();
        trimmed = &trimmed[..trimmed.len() - skipped];
    }
    trimmed
}

/// `bytea_reverse`.
pub(super) fn reverse(bytes: &[u8]) -> Result<Vec<u8>> {
    let mut reversed = buffer(bytes.len())?;
    reversed.extend(bytes.iter().rev());
    Ok(reversed)
}

/// `byteaGetByte`: the byte at the zero-based `index`.
pub(super) fn get_byte(bytes: &[u8], index: i32) -> Result<i64> {
    usize::try_from(index)
        .ok()
        .and_then(|index| bytes.get(index))
        .map(|byte| i64::from(*byte))
        .ok_or_else(|| index_out_of_range(i64::from(index), bytes.len() as i64 - 1))
}

/// `byteaSetByte`: `bytes` with the byte at `index` set to `value`.
pub(super) fn set_byte(bytes: &[u8], index: i32, value: i32) -> Result<Vec<u8>> {
    let position = usize::try_from(index)
        .ok()
        .filter(|position| *position < bytes.len())
        .ok_or_else(|| index_out_of_range(i64::from(index), bytes.len() as i64 - 1))?;
    let mut copy = buffer(bytes.len())?;
    copy.extend_from_slice(bytes);
    copy[position] = value as u8;
    Ok(copy)
}

/// `byteapos`: the one-based position of `needle`, or 0.
pub(super) fn position(bytes: &[u8], needle: &[u8]) -> i64 {
    if needle.is_empty() {
        return 1;
    }
    bytes
        .windows(needle.len())
        .position(|window| window == needle)
        .map_or(0, |offset| offset as i64 + 1)
}

/// `byteaGetBit`: the bit at `index`, where bit 0 is the lowest bit of the first byte.
pub(super) fn get_bit(bytes: &[u8], index: i64) -> Result<i64> {
    let (byte, bit) = bit_position(bytes, index)?;
    Ok(i64::from((bytes[byte] >> bit) & 1))
}

/// `byteaSetBit`: `bytes` with the bit at `index` set to `value`.
pub(super) fn set_bit(bytes: &[u8], index: i64, value: i32) -> Result<Vec<u8>> {
    let (byte, bit) = bit_position(bytes, index)?;
    if value != 0 && value != 1 {
        return Err(sqlstate_error(
            SQLSTATE_INVALID_PARAMETER_VALUE,
            "new bit must be 0 or 1",
            None,
        ));
    }
    let mut copy = buffer(bytes.len())?;
    copy.extend_from_slice(bytes);
    if value == 0 {
        copy[byte] &= !(1 << bit);
    } else {
        copy[byte] |= 1 << bit;
    }
    Ok(copy)
}

fn buffer(bytes: usize) -> Result<Vec<u8>> {
    let mut buffer = Vec::new();
    buffer.try_reserve_exact(bytes)?;
    Ok(buffer)
}

fn bit_position(bytes: &[u8], index: i64) -> Result<(usize, u32)> {
    let bits = bytes.len() as i64 * 8;
    if index < 0 || index >= bits {
        return Err(index_out_of_range(index, bits - 1));
    }
    Ok(((index / 8) as usize, (index % 8) as u32))
}

fn index_out_of_range(index: i64, last: i64) -> LimboError {
    sqlstate_error(
        SQLSTATE_ARRAY_SUBSCRIPT_ERROR,
        format!("index {index} out of valid range, 0..{last}"),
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
    fn substring_follows_the_sql_rules() {
        let run = |start, length| substring(b"hello", start, length).unwrap();
        assert_eq!(run(2, Some(3)), b"ell");
        assert_eq!(run(0, Some(3)), b"he");
        assert_eq!(run(-2, Some(3)), b"");
        assert_eq!(run(-1, Some(2)), b"");
        assert_eq!(run(1, Some(0)), b"");
        assert_eq!(run(6, Some(2)), b"");
        assert_eq!(run(5, Some(10)), b"o");
        assert_eq!(run(3, None), b"llo");
        assert_eq!(run(-5, None), b"hello");
        assert_eq!(run(2, Some(i32::MAX)), b"ello");
        assert_eq!(run(i32::MAX, None), b"");
        assert!(error_of(substring(b"a", 1, Some(-1))).contains("negative substring length"));
    }

    #[test]
    fn overlay_replaces_a_range() {
        let run = |start, length| overlay(b"abcdef", b"XX", start, length).unwrap();
        assert_eq!(run(2, Some(3)), b"aXXef");
        assert_eq!(run(2, None), b"aXXdef");
        assert_eq!(run(9, Some(1)), b"abcdefXX");
        assert!(error_of(overlay(b"a", b"b", 0, None)).contains("negative substring length"));
        assert!(error_of(overlay(b"a", b"b", i32::MAX, Some(1))).contains("integer out of range"));
    }

    #[test]
    fn position_finds_the_first_match() {
        assert_eq!(position(b"abcabc", b"ca"), 3);
        assert_eq!(position(b"abc", b"abcd"), 0);
        assert_eq!(position(b"abc", b""), 1);
        assert_eq!(position(b"", b""), 1);
        assert_eq!(position(b"", b"a"), 0);
        assert_eq!(position(b"\xff\x00\x01", b"\x00\x01"), 2);
    }

    #[test]
    fn trim_removes_bytes_of_the_set() {
        assert_eq!(trim(b"xxhixx", b"x", true, true), b"hi");
        assert_eq!(trim(b"xxhixx", b"x", true, false), b"hixx");
        assert_eq!(trim(b"xxhixx", b"x", false, true), b"xxhi");
        assert_eq!(trim(b"xxx", b"x", true, true), b"");
        assert_eq!(trim(b"hi", b"", true, true), b"hi");
        assert_eq!(trim(b"\x00a\x00", b"\x00", true, true), b"a");
    }

    #[test]
    fn reverse_reverses_bytes() {
        assert_eq!(reverse(b"abc\xff").unwrap(), b"\xffcba");
        assert!(reverse(b"").unwrap().is_empty());
    }

    #[test]
    fn get_and_set_byte_check_the_index() {
        assert_eq!(get_byte(b"abc", 1).unwrap(), 98);
        assert_eq!(get_byte(b"\xff", 0).unwrap(), 255);
        assert!(error_of(get_byte(b"abc", 3)).contains("index 3 out of valid range, 0..2"));
        assert!(error_of(get_byte(b"abc", -1)).contains("index -1 out of valid range, 0..2"));
        assert!(error_of(get_byte(b"", 0)).contains("index 0 out of valid range, 0..-1"));
        assert_eq!(set_byte(b"abc", 1, 65).unwrap(), b"aAc");
        assert_eq!(set_byte(b"abc", 0, 256 + 66).unwrap(), b"Bbc");
        assert_eq!(set_byte(b"abc", 0, -1).unwrap(), b"\xffbc");
        assert!(error_of(set_byte(b"abc", 3, 0)).contains("index 3 out of valid range, 0..2"));
    }

    #[test]
    fn get_and_set_bit_count_from_the_low_bit_of_the_first_byte() {
        assert_eq!(get_bit(b"\x01", 0).unwrap(), 1);
        assert_eq!(get_bit(b"\x01", 1).unwrap(), 0);
        assert_eq!(get_bit(b"\x00\x80", 15).unwrap(), 1);
        assert!(error_of(get_bit(b"\x00", 8)).contains("index 8 out of valid range, 0..7"));
        assert!(error_of(get_bit(b"\x00", -1)).contains("index -1 out of valid range, 0..7"));
        assert_eq!(set_bit(b"\x00", 3, 1).unwrap(), b"\x08");
        assert_eq!(set_bit(b"\xff", 7, 0).unwrap(), b"\x7f");
        assert!(error_of(set_bit(b"\x00", 0, 2)).contains("new bit must be 0 or 1"));
        assert!(error_of(set_bit(b"\x00", 8, 2)).contains("index 8 out of valid range"));
    }
}
