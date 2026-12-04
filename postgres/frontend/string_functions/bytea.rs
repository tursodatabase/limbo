//! The functions of `varlena.c` and `oracle_compat.c` that run on bytea.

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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trim_removes_bytes_of_the_set() {
        assert_eq!(trim(b"xxhixx", b"x", true, true), b"hi");
        assert_eq!(trim(b"xxhixx", b"x", true, false), b"hixx");
        assert_eq!(trim(b"xxhixx", b"x", false, true), b"xxhi");
        assert_eq!(trim(b"xxx", b"x", true, true), b"");
        assert_eq!(trim(b"hi", b"", true, true), b"hi");
        assert_eq!(trim(b"\x00a\x00", b"\x00", true, true), b"a");
    }
}
