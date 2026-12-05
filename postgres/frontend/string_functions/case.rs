//! `lower`, `upper` and `initcap`, as `towlower` and `towupper` map them.

// FIXME(pg-collation): The database collation is taken to be a libc collation of UTF8, and each character has its simple case mapping. The collation of the expression replaces this.
/// `str_tolower`.
pub(super) fn lower(text: &str) -> String {
    text.chars().map(simple_lower).collect()
}

/// `str_toupper`.
pub(super) fn upper(text: &str) -> String {
    text.chars().map(simple_upper).collect()
}

/// `str_initcap`: the first letter of each word in upper case and the rest in lower case.
pub(super) fn initcap(text: &str) -> String {
    let mut result = String::with_capacity(text.len());
    let mut after_alphanumeric = false;
    for character in text.chars() {
        let mapped = if after_alphanumeric {
            simple_lower(character)
        } else {
            simple_upper(character)
        };
        after_alphanumeric = mapped.is_alphanumeric();
        result.push(mapped);
    }
    result
}

/// `asc_tolower`: the lower case of the ASCII letters, for the C collation.
pub(super) fn lower_ascii(text: &str) -> String {
    text.to_ascii_lowercase()
}

/// `asc_toupper`: the upper case of the ASCII letters, for the C collation.
pub(super) fn upper_ascii(text: &str) -> String {
    text.to_ascii_uppercase()
}

/// `asc_initcap`: the same for the ASCII letters only.
pub(super) fn initcap_ascii(text: &str) -> String {
    let mut result = String::with_capacity(text.len());
    let mut after_alphanumeric = false;
    for character in text.chars() {
        let mapped = if after_alphanumeric {
            character.to_ascii_lowercase()
        } else {
            character.to_ascii_uppercase()
        };
        after_alphanumeric = mapped.is_ascii_alphanumeric();
        result.push(mapped);
    }
    result
}

fn simple_lower(character: char) -> char {
    let mut mapped = character.to_lowercase();
    match (mapped.next(), mapped.next()) {
        (Some(single), None) => single,
        _ if character == '\u{130}' => 'i',
        _ => character,
    }
}

fn simple_upper(character: char) -> char {
    let mut mapped = character.to_uppercase();
    match (mapped.next(), mapped.next()) {
        (Some(single), None) => single,
        _ => titlecase_with_iota_subscript(character),
    }
}

/// The simple upper case of a Greek letter with an iota subscript.
fn titlecase_with_iota_subscript(character: char) -> char {
    let code = u32::from(character);
    let mapped = match code {
        0x1F80..=0x1F87 | 0x1F90..=0x1F97 | 0x1FA0..=0x1FA7 => code + 8,
        0x1FB3 => 0x1FBC,
        0x1FC3 => 0x1FCC,
        0x1FF3 => 0x1FFC,
        _ => code,
    };
    char::from_u32(mapped).unwrap_or(character)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lower_and_upper_map_one_character_at_a_time() {
        assert_eq!(lower("ABC déF ÀÉ"), "abc déf àé");
        assert_eq!(upper("abc déf àé"), "ABC DÉF ÀÉ");
        assert_eq!(lower("ΑΣ"), "ασ");
        assert_eq!(lower("İ"), "i");
        assert_eq!(upper("ß"), "ß");
        assert_eq!(upper("ǆ"), "Ǆ");
        assert_eq!(upper("ᾳ"), "ᾼ");
        assert_eq!(upper("ŉ"), "ŉ");
        assert_eq!(lower(""), "");
        assert_eq!(upper("123 _-"), "123 _-");
    }

    #[test]
    fn the_c_collation_changes_ascii_letters_only() {
        assert_eq!(lower_ascii("ABC É Σ"), "abc É Σ");
        assert_eq!(upper_ascii("abc é σ"), "ABC é σ");
        assert_eq!(initcap_ascii("hello wORLD élan"), "Hello World éLan");
        assert_eq!(initcap_ascii("aé b"), "Aé B");
        assert_eq!(initcap_ascii("é1a"), "é1a");
    }

    #[test]
    fn initcap_capitalizes_each_word() {
        assert_eq!(initcap("hello wORLD"), "Hello World");
        assert_eq!(initcap("hi-there you_all"), "Hi-There You_All");
        assert_eq!(initcap("it's 2nd"), "It'S 2nd");
        assert_eq!(initcap("élan vital"), "Élan Vital");
        assert_eq!(initcap(""), "");
        assert_eq!(initcap("  a"), "  A");
    }
}
