//! PostgreSQL's json and jsonb types.

use super::{FormatName, RegisteredType};
use crate::error::{invalid_byte_sequence, not_supported};
use crate::functions::{
    invalid_json, json_nested_too_deep, numeric_overflow, skip_json_whitespace,
    unsupported_unicode_escape, MAX_JSON_DEPTH,
};
use turso_core::ast;
use turso_core::types::{json_text, jsonb_encode, Conversion, StorageClass, TextInput, Type};
use turso_core::{Decimal, LimboError, Result, Value};

/// PostgreSQL's json. A value is stored as the text that was written, as
/// `json_in` keeps it. It differs from the json of core, which stores the text
/// that `json()` writes, in the text that it reads and in the text that it
/// keeps.
#[derive(Debug)]
pub(super) struct Json;

impl Type for Json {
    fn name(&self) -> &str {
        "json"
    }

    fn params(&self) -> Vec<ast::TypeParam> {
        vec![ast::TypeParam {
            name: "value".to_string(),
            ty: Some("text".to_string()),
        }]
    }

    fn base(&self) -> &str {
        "text"
    }

    fn input(&self) -> Option<TextInput> {
        Some(|_, text| text_input(text, Input::Json))
    }

    fn encode(&self) -> Option<Conversion> {
        Some(Conversion::Function(json_encode))
    }

    fn decode(&self) -> Option<Conversion> {
        Some(Conversion::Unchanged)
    }

    /// Older versions of tursopg stored the text that `json()` writes, with
    /// no spaces, also for the DEFAULT of a row written before ADD COLUMN.
    fn older_stored_form(&self) -> Option<Conversion> {
        Some(Conversion::Function(json_text))
    }
}

impl RegisteredType for Json {
    fn format_name(&self) -> FormatName {
        FormatName::Plain("json")
    }
}

/// PostgreSQL's jsonb. A value is stored in the binary form of SQLite's
/// `jsonb()` and read as its JSON text, as the jsonb of core stores and reads
/// it. It differs from that type in the text that it reads.
#[derive(Debug)]
pub(super) struct Jsonb;

impl Type for Jsonb {
    fn name(&self) -> &str {
        "jsonb"
    }

    fn params(&self) -> Vec<ast::TypeParam> {
        vec![ast::TypeParam {
            name: "value".to_string(),
            ty: Some("text".to_string()),
        }]
    }

    fn base(&self) -> &str {
        "blob"
    }

    fn input(&self) -> Option<TextInput> {
        Some(|_, text| text_input(text, Input::Jsonb))
    }

    fn encode(&self) -> Option<Conversion> {
        Some(Conversion::Function(jsonb_store))
    }

    fn decode(&self) -> Option<Conversion> {
        Some(Conversion::Function(json_text))
    }

    fn reads_as(&self) -> Option<StorageClass> {
        Some(StorageClass::Text)
    }

    fn casts_to_numbers_and_booleans(&self) -> bool {
        true
    }
}

impl RegisteredType for Jsonb {
    fn format_name(&self) -> FormatName {
        FormatName::Plain("jsonb")
    }
}

/// Text is read with the INPUT. Another value, such as a number, is stored as
/// its JSON text, as the json of core stores it.
fn json_encode(value: &Value, params: &[Value]) -> Result<Value> {
    match value {
        Value::Text(text) => text_input(text.as_str(), Input::Json),
        _ => json_text(value, params),
    }
}

/// The text, after the checks of `json_in` or `jsonb_in`. json keeps the text
/// as it is, and has no limit on nesting, because the parser does not recurse.
/// For jsonb the value is the text and not the binary form that ENCODE stores,
/// because `jsonb_in` reads values that the jsonb of core cannot store, such as
/// a value nested deeper than `JSONB_MAX_DEPTH`, and `pg_input_is_valid` must
/// find such text valid.
fn text_input(text: &str, input: Input) -> Result<Value> {
    Parser::new(text, input).parse()?;
    Ok(Value::build_text(text.to_string()))
}

/// The JSON text of a jsonb value as the type writes it, for the cast of
/// jsonb to json: PostgreSQL writes the value with `jsonb_out`, so the text
/// that a jsonb parameter was written with is not kept.
pub(crate) fn jsonb_output(value: &Value) -> Result<Value> {
    json_text(&jsonb_store(value, &[])?, &[])
}

/// Text is read as `jsonb_in` reads it, then every value is stored as the
/// jsonb of core stores it. PostgreSQL stores values nested deeper than the
/// jsonb of core does. Past `MAX_JSON_DEPTH` such a value fails with 54001, as
/// the other JSON code of the frontend does; past `JSONB_MAX_DEPTH` it fails
/// with 0A000.
fn jsonb_store(value: &Value, params: &[Value]) -> Result<Value> {
    if let Value::Text(text) = value {
        let depth = Parser::new(text.as_str(), Input::Jsonb).parse()?;
        if depth > MAX_JSON_DEPTH {
            return Err(json_nested_too_deep());
        }
        if depth > JSONB_MAX_DEPTH {
            return Err(not_supported(format!(
                "jsonb nested deeper than {JSONB_MAX_DEPTH} levels"
            )));
        }
    }
    jsonb_encode(value, params)
}

/// The deepest nesting of objects and arrays that the jsonb of core stores.
/// Its parser counts each object and array twice against its limit of 1000.
const JSONB_MAX_DEPTH: usize = 500;

/// What a jsonb value is, as `JsonbExtractScalar` tells the casts of jsonb,
/// with the text of a number.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum JsonbValue<'a> {
    Null,
    Boolean(bool),
    Number(&'a str),
    String,
    Array,
    Object,
}

/// Reads `text` as `jsonb_in` reads it, and says what its value is.
pub(crate) fn jsonb_value(text: &str) -> Result<JsonbValue<'_>> {
    Parser::new(text, Input::Jsonb).parse()?;
    // The parser read one value with only white space around it, so its
    // first byte tells what it is.
    let value = text.trim_matches([' ', '\t', '\n', '\r']);
    Ok(match value.as_bytes()[0] {
        b'n' => JsonbValue::Null,
        b't' => JsonbValue::Boolean(true),
        b'f' => JsonbValue::Boolean(false),
        b'"' => JsonbValue::String,
        b'[' => JsonbValue::Array,
        b'{' => JsonbValue::Object,
        _ => JsonbValue::Number(value),
    })
}

/// The input function of PostgreSQL that the parser follows. Both read the
/// same grammar with `pg_parse_json`.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Input {
    /// `json_in` only checks the text, so `\u0000` and a surrogate without
    /// its pair are accepted.
    Json,
    /// `jsonb_in` decodes each string, which refuses `\u0000` and a surrogate
    /// without its pair, and reads each number as a numeric.
    Jsonb,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Token {
    ObjectStart,
    ObjectEnd,
    ArrayStart,
    ArrayEnd,
    Comma,
    Colon,
    String,
    Number,
    /// true, false or null.
    Literal,
    End,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Container {
    Object,
    Array,
}

/// A port of `pg_parse_json` and its lexer, from `src/common/jsonapi.c` of
/// PostgreSQL 18. It fails with the error and the detail that PostgreSQL
/// gives. PostgreSQL also gives a CONTEXT line, which a dialect error does not
/// have. PostgreSQL parses by recursive descent; this parser keeps the open
/// objects and arrays in a stack, so that deep nesting does not use the stack
/// of the thread.
struct Parser<'a> {
    text: &'a str,
    input: Input,
    token: Token,
    /// Where the current token starts (`token_start`).
    token_start: usize,
    /// Where the current token ends (`token_terminator`): the next token
    /// starts here or after white space.
    token_end: usize,
    /// Whether the current token is a number with an exponent, which the
    /// lexer knows without a second look at the text.
    has_exponent: bool,
}

impl<'a> Parser<'a> {
    fn new(text: &'a str, input: Input) -> Self {
        Self {
            text,
            input,
            token: Token::End,
            token_start: 0,
            token_end: 0,
            has_exponent: false,
        }
    }

    /// Reads the whole text as one JSON value, and returns how deeply its
    /// objects and arrays nest.
    fn parse(mut self) -> Result<usize> {
        // PostgreSQL's text cannot hold the character zero, which tursopg's
        // can. A client that sends one gets this error from PostgreSQL.
        if self.text.as_bytes().contains(&0) {
            return Err(invalid_byte_sequence(b"\0"));
        }
        let mut open = Vec::new();
        let mut depth = 0;
        self.lex()?;
        loop {
            // The current token starts a value. In an object, the name of the
            // field and a colon come first.
            if open.last() == Some(&Container::Object) {
                self.object_field()?;
            }
            let container = match self.token {
                Token::ObjectStart => Some(Container::Object),
                Token::ArrayStart => Some(Container::Array),
                _ => {
                    self.scalar()?;
                    None
                }
            };
            if let Some(container) = container {
                open.push(container);
                depth = depth.max(open.len());
                self.lex()?;
                match (container, self.token) {
                    // The loop below closes an empty object or array.
                    (Container::Object, Token::ObjectEnd) | (Container::Array, Token::ArrayEnd) => {
                    }
                    (Container::Object, Token::String) | (Container::Array, _) => continue,
                    (Container::Object, _) => return Err(self.unexpected(r#"string or "}""#)),
                }
            }
            // A value ended. Close the objects and arrays that end after it,
            // up to a comma, which another value follows.
            loop {
                match (open.last(), self.token) {
                    (None, Token::End) => return Ok(depth),
                    (None, _) => return Err(self.unexpected("end of input")),
                    (Some(_), Token::Comma) => break,
                    (Some(Container::Object), Token::ObjectEnd)
                    | (Some(Container::Array), Token::ArrayEnd) => {
                        self.lex()?;
                        open.pop();
                    }
                    (Some(Container::Object), _) => return Err(self.unexpected(r#""," or "}""#)),
                    (Some(Container::Array), _) => return Err(self.unexpected(r#""," or "]""#)),
                }
            }
            self.lex()?;
        }
    }

    /// `parse_object_field`: reads the name of a field, which is the current
    /// token, and the colon after it. The value of the field is the token
    /// after them.
    fn object_field(&mut self) -> Result<()> {
        if self.token != Token::String {
            return Err(self.unexpected("string"));
        }
        self.lex()?;
        if self.token != Token::Colon {
            return Err(self.unexpected(r#"":""#));
        }
        self.lex()
    }

    /// Reads a string, a number, true, false or null. `jsonb_in` reads a
    /// number as a numeric after the lexer has read the token after it, so an
    /// error in that token comes first, as in PostgreSQL.
    fn scalar(&mut self) -> Result<()> {
        if !matches!(self.token, Token::String | Token::Number | Token::Literal) {
            return Err(self.unexpected("JSON value"));
        }
        // A JSON number is also numeric text, so the only error is a number
        // that numeric cannot hold. A number without an exponent and with at
        // most `NUMERIC_DSCALE_MAX` characters has fewer digits than numeric
        // allows before and after the point, so the slow read as a numeric is
        // skipped.
        let may_overflow = self.input == Input::Jsonb
            && self.token == Token::Number
            && (self.has_exponent || self.token_end - self.token_start > NUMERIC_DSCALE_MAX);
        let number = may_overflow.then(|| self.token_text());
        self.lex()?;
        if let Some(number) = number {
            number.parse::<Decimal>().map_err(|_| numeric_overflow())?;
        }
        Ok(())
    }

    /// `report_parse_error` and the detail that `json_errdetail` writes for
    /// it. `expected` is what the parser expected where it found the token,
    /// as the detail for the `JsonParseContext` of PostgreSQL names it.
    fn unexpected(&self, expected: &str) -> LimboError {
        let detail = if self.token == Token::End {
            "The input string ended unexpectedly.".to_string()
        } else {
            format!("Expected {expected}, but found \"{}\".", self.token_text())
        };
        invalid_json(Some(detail))
    }

    /// `json_lex`: reads the next token.
    fn lex(&mut self) -> Result<()> {
        let bytes = self.text.as_bytes();
        let mut pos = self.token_end;
        skip_json_whitespace(bytes, &mut pos);
        self.token_start = pos;
        let Some(&first) = bytes.get(pos) else {
            self.token = Token::End;
            self.token_end = pos;
            return Ok(());
        };
        // A punctuation mark is one byte. The other lexers set the end of
        // their token.
        self.token_end = pos + 1;
        self.token = match first {
            b'{' => Token::ObjectStart,
            b'}' => Token::ObjectEnd,
            b'[' => Token::ArrayStart,
            b']' => Token::ArrayEnd,
            b',' => Token::Comma,
            b':' => Token::Colon,
            b'"' => self.lex_string()?,
            b'-' => self.lex_number(pos + 1)?,
            b'0'..=b'9' => self.lex_number(pos)?,
            _ => self.lex_word()?,
        };
        Ok(())
    }

    /// Reads true, false or null. Any other run of letters, digits and
    /// non-ASCII characters is one invalid token, so that the error names the
    /// whole word. Another character is an invalid token by itself.
    fn lex_word(&mut self) -> Result<Token> {
        let bytes = self.text.as_bytes();
        let start = self.token_start;
        let length = bytes[start..]
            .iter()
            .take_while(|&&byte| is_word_byte(byte))
            .count();
        // A byte that is not part of a word is ASCII, so it is one character.
        self.token_end = start + length.max(1);
        match &bytes[start..self.token_end] {
            b"true" | b"false" | b"null" => Ok(Token::Literal),
            _ => Err(self.invalid_token()),
        }
    }

    /// `json_lex_number`: reads a number whose digits start at `pos`, after
    /// the minus sign if there is one. Letters, digits or non-ASCII
    /// characters right after the number make the whole run one invalid
    /// token.
    fn lex_number(&mut self, mut pos: usize) -> Result<Token> {
        let bytes = self.text.as_bytes();
        let is_digit_at = |pos: usize| bytes.get(pos).is_some_and(u8::is_ascii_digit);
        let skip_digits = |mut pos: usize| {
            while is_digit_at(pos) {
                pos += 1;
            }
            pos
        };
        let mut is_valid = true;
        match bytes.get(pos) {
            Some(b'0') => pos += 1,
            Some(b'1'..=b'9') => pos = skip_digits(pos),
            _ => is_valid = false,
        }
        if bytes.get(pos) == Some(&b'.') {
            pos += 1;
            is_valid &= is_digit_at(pos);
            pos = skip_digits(pos);
        }
        self.has_exponent = matches!(bytes.get(pos), Some(b'e' | b'E'));
        if self.has_exponent {
            pos += 1;
            if matches!(bytes.get(pos), Some(b'+' | b'-')) {
                pos += 1;
            }
            is_valid &= is_digit_at(pos);
            pos = skip_digits(pos);
        }
        while bytes.get(pos).is_some_and(|&byte| is_word_byte(byte)) {
            is_valid = false;
            pos += 1;
        }
        self.token_end = pos;
        if !is_valid {
            return Err(self.invalid_token());
        }
        Ok(Token::Number)
    }

    /// `json_lex_string`: reads a string, which starts at the current token.
    fn lex_string(&mut self) -> Result<Token> {
        let bytes = self.text.as_bytes();
        let mut pos = self.token_start;
        // Only a decoded string pairs surrogates, as PostgreSQL does.
        let mut has_high_surrogate = false;
        loop {
            pos += 1;
            let Some(&byte) = bytes.get(pos) else {
                return Err(self.unterminated_string());
            };
            match byte {
                b'"' => break,
                b'\\' => {
                    pos += 1;
                    let Some(&escape) = bytes.get(pos) else {
                        return Err(self.unterminated_string());
                    };
                    if escape != b'u' {
                        if has_high_surrogate {
                            return Err(low_surrogate_error());
                        }
                        if !b"\"\\/bfnrt".contains(&escape) {
                            // The byte after the ASCII backslash starts a
                            // character.
                            let escape = self.text[pos..].chars().next().expect("not at the end");
                            return Err(invalid_json(Some(format!(
                                "Escape sequence \"\\{escape}\" is invalid."
                            ))));
                        }
                        continue;
                    }
                    let mut code = 0;
                    for _ in 0..4 {
                        pos += 1;
                        let Some(&digit) = bytes.get(pos) else {
                            return Err(self.unterminated_string());
                        };
                        let Some(value) = char::from(digit).to_digit(16) else {
                            return Err(invalid_json(Some(
                                "\"\\u\" must be followed by four hexadecimal digits.".to_string(),
                            )));
                        };
                        code = code * 16 + value;
                    }
                    if self.input == Input::Json {
                        continue;
                    }
                    // The checks of PostgreSQL, in its order: a high
                    // surrogate, a low surrogate, a high surrogate without
                    // its pair, and the code point zero.
                    match (code, has_high_surrogate) {
                        (0xD800..=0xDBFF, true) => {
                            return Err(invalid_json(Some(
                                "Unicode high surrogate must not follow a high surrogate."
                                    .to_string(),
                            )))
                        }
                        (0xD800..=0xDBFF, false) => has_high_surrogate = true,
                        (0xDC00..=0xDFFF, true) => has_high_surrogate = false,
                        (0xDC00..=0xDFFF, false) | (_, true) => return Err(low_surrogate_error()),
                        (0, false) => {
                            return Err(unsupported_unicode_escape(Some(
                                "\\u0000 cannot be converted to text.".to_string(),
                            )))
                        }
                        (_, false) => {}
                    }
                }
                _ => {
                    if has_high_surrogate {
                        return Err(low_surrogate_error());
                    }
                    let run = bytes[pos..]
                        .iter()
                        .position(|&byte| byte == b'"' || byte == b'\\' || byte <= 0x1F)
                        .unwrap_or(bytes.len() - pos);
                    pos += run;
                    if let Some(&control) = bytes.get(pos).filter(|&&byte| byte <= 0x1F) {
                        return Err(invalid_json(Some(format!(
                            "Character with value 0x{control:02x} must be escaped."
                        ))));
                    }
                    // The loop reads the quote or the backslash next.
                    pos -= 1;
                }
            }
        }
        if has_high_surrogate {
            return Err(low_surrogate_error());
        }
        self.token_end = pos + 1;
        Ok(Token::String)
    }

    /// The error of a string that the input ends inside of. Its token is the
    /// rest of the input, from the quote that starts the string.
    fn unterminated_string(&mut self) -> LimboError {
        self.token_end = self.text.len();
        self.invalid_token()
    }

    fn invalid_token(&self) -> LimboError {
        invalid_json(Some(format!("Token \"{}\" is invalid.", self.token_text())))
    }

    /// The text of the current token.
    fn token_text(&self) -> &'a str {
        &self.text[self.token_start..self.token_end]
    }
}

/// `JSON_ALPHANUMERIC_CHAR`: a byte that the lexer reads as part of a word.
fn is_word_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'_' || !byte.is_ascii()
}

fn low_surrogate_error() -> LimboError {
    invalid_json(Some(
        "Unicode low surrogate must follow a high surrogate.".to_string(),
    ))
}

/// The most digits that a numeric has after the point, which is
/// `NUMERIC_DSCALE_MAX` of PostgreSQL.
const NUMERIC_DSCALE_MAX: usize = turso_core::NUMERIC_DSCALE_MAX as usize;

#[cfg(test)]
mod tests {
    use super::*;
    use turso_pg_parser::sqlstate::{
        SQLSTATE_CHARACTER_NOT_IN_REPERTOIRE, SQLSTATE_FEATURE_NOT_SUPPORTED,
        SQLSTATE_INVALID_TEXT_REPRESENTATION, SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE,
        SQLSTATE_STATEMENT_TOO_COMPLEX, SQLSTATE_UNTRANSLATABLE_CHARACTER,
    };

    /// `depth` arrays, each inside the one before it.
    fn nested(depth: usize) -> String {
        format!("{}{}", "[".repeat(depth), "]".repeat(depth))
    }

    /// The SQLSTATE, message and detail of the error that `input` gives for
    /// `text`.
    fn error_of(text: &str, input: Input) -> (&'static str, String, Option<String>) {
        match Parser::new(text, input).parse() {
            Err(LimboError::Dialect(error)) => (error.code, error.message, error.detail),
            other => panic!("{text:?} gave {other:?}"),
        }
    }

    fn syntax_detail(text: &str, input: Input) -> String {
        let (code, message, detail) = error_of(text, input);
        assert_eq!(code, SQLSTATE_INVALID_TEXT_REPRESENTATION, "{text:?}");
        assert_eq!(message, "invalid input syntax for type json", "{text:?}");
        detail.expect("a syntax error has a detail")
    }

    #[test]
    fn reads_the_json_that_postgres_reads() {
        for text in [
            "{}",
            "[]",
            " \t\r\n[ 1 , 2 ] \n",
            r#"{"a":[1,{"b":null}],"c":true,"d":false}"#,
            "-0",
            "0.5e+10",
            "1E-2",
            "123456789012345678901234567890",
            r#""\u00e9\ud83d\ude00""#,
            r#""\/\b\f\n\r\t\"\\""#,
            "\"é\u{7f}\"",
            r#"{"a":1,"a":2}"#,
        ] {
            for input in [Input::Json, Input::Jsonb] {
                assert!(Parser::new(text, input).parse().is_ok(), "{text:?}");
            }
        }
    }

    #[test]
    fn json_keeps_what_jsonb_refuses() {
        for text in [
            r#""\u0000""#,
            r#""\ud800""#,
            r#""\udc00""#,
            r#""\ud800x""#,
            r#""\ud800\u0041""#,
            r#""\ud800\ud800""#,
            "1e-16384",
            "1e131072",
            "0e1073741824",
        ] {
            assert!(Parser::new(text, Input::Json).parse().is_ok(), "{text:?}");
            assert!(Parser::new(text, Input::Jsonb).parse().is_err(), "{text:?}");
        }
    }

    #[test]
    fn names_the_error_as_postgres_does() {
        for (text, detail) in [
            ("", "The input string ended unexpectedly."),
            ("  ", "The input string ended unexpectedly."),
            ("[", "The input string ended unexpectedly."),
            (r#"{"a""#, "The input string ended unexpectedly."),
            (r#"{"a":"#, "The input string ended unexpectedly."),
            ("not json", r#"Token "not" is invalid."#),
            ("{a:1}", r#"Token "a" is invalid."#),
            ("tru", r#"Token "tru" is invalid."#),
            ("True", r#"Token "True" is invalid."#),
            ("nulls", r#"Token "nulls" is invalid."#),
            ("[1]x", r#"Token "x" is invalid."#),
            ("01", r#"Token "01" is invalid."#),
            ("1.", r#"Token "1." is invalid."#),
            ("1.e5", r#"Token "1.e5" is invalid."#),
            ("1e", r#"Token "1e" is invalid."#),
            ("-", r#"Token "-" is invalid."#),
            ("-e5", r#"Token "-e5" is invalid."#),
            ("1abc", r#"Token "1abc" is invalid."#),
            (".5", r#"Token "." is invalid."#),
            ("+1", r#"Token "+" is invalid."#),
            ("'a'", r#"Token "'" is invalid."#),
            ("\u{a0}1", "Token \"\u{a0}1\" is invalid."),
            (r#""abc"#, r#"Token ""abc" is invalid."#),
            (r#""\u12"#, r#"Token ""\u12" is invalid."#),
            (r#""\"#, r#"Token ""\" is invalid."#),
            ("[1,]", r#"Expected JSON value, but found "]"."#),
            ("[,1]", r#"Expected JSON value, but found ","."#),
            ("[1 2]", r#"Expected "," or "]", but found "2"."#),
            (r#"{"a" 1}"#, r#"Expected ":", but found "1"."#),
            (
                r#"{"a":1 "b":2}"#,
                r#"Expected "," or "}", but found ""b""."#,
            ),
            ("{1:2}", r#"Expected string or "}", but found "1"."#),
            (r#"{"a":1,}"#, r#"Expected string, but found "}"."#),
            ("1 2", r#"Expected end of input, but found "2"."#),
            ("{} {}", r#"Expected end of input, but found "{"."#),
            (r#""\x""#, r#"Escape sequence "\x" is invalid."#),
            ("\"\\é\"", "Escape sequence \"\\é\" is invalid."),
            (
                r#""\u12x4""#,
                r#""\u" must be followed by four hexadecimal digits."#,
            ),
            ("\"a\nb\"", "Character with value 0x0a must be escaped."),
            ("\"\u{1f}\"", "Character with value 0x1f must be escaped."),
        ] {
            for input in [Input::Json, Input::Jsonb] {
                assert_eq!(syntax_detail(text, input), detail, "{text:?}");
            }
        }
    }

    #[test]
    fn jsonb_names_the_surrogate_errors_as_postgres_does() {
        for (text, detail) in [
            (
                r#""\ud800""#,
                "Unicode low surrogate must follow a high surrogate.",
            ),
            (
                r#""\udc00""#,
                "Unicode low surrogate must follow a high surrogate.",
            ),
            (
                r#""\ud800x""#,
                "Unicode low surrogate must follow a high surrogate.",
            ),
            (
                r#""\ud800\n""#,
                "Unicode low surrogate must follow a high surrogate.",
            ),
            (
                r#""\ud800\u0041""#,
                "Unicode low surrogate must follow a high surrogate.",
            ),
            (
                r#""\ud800\ud800""#,
                "Unicode high surrogate must not follow a high surrogate.",
            ),
        ] {
            assert_eq!(syntax_detail(text, Input::Jsonb), detail, "{text:?}");
        }
    }

    #[test]
    fn jsonb_refuses_the_code_point_zero() {
        let (code, message, detail) = error_of(r#"["\u0000"]"#, Input::Jsonb);
        assert_eq!(code, SQLSTATE_UNTRANSLATABLE_CHARACTER);
        assert_eq!(message, "unsupported Unicode escape sequence");
        assert_eq!(
            detail.as_deref(),
            Some("\\u0000 cannot be converted to text.")
        );
    }

    #[test]
    fn jsonb_refuses_a_number_that_numeric_cannot_hold() {
        for text in ["1e-16384", "-1e131072", "[0.1e-16383]", "{\"a\":0e-16384}"] {
            let (code, message, _) = error_of(text, Input::Jsonb);
            assert_eq!(code, SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE, "{text:?}");
            assert_eq!(message, "value overflows numeric format", "{text:?}");
        }
        for text in ["1e-16383", "1e131071", "0e1073741823"] {
            assert!(Parser::new(text, Input::Jsonb).parse().is_ok(), "{text:?}");
        }
        // A number without an exponent is read as a numeric only when it is
        // longer than NUMERIC_DSCALE_MAX: at the limits of numeric, and past
        // them.
        let zeros = |count: usize| "0".repeat(count);
        for text in [
            format!("1{}", zeros(NUMERIC_DSCALE_MAX - 1)),
            format!("0.{}1", zeros(NUMERIC_DSCALE_MAX - 1)),
            format!("1{}", zeros(131_071)),
        ] {
            assert!(Parser::new(&text, Input::Jsonb).parse().is_ok());
        }
        for text in [
            format!("0.{}1", zeros(NUMERIC_DSCALE_MAX)),
            format!("1{}", zeros(131_072)),
        ] {
            let (code, _, _) = error_of(&text, Input::Jsonb);
            assert_eq!(code, SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE);
        }
    }

    #[test]
    fn jsonb_reads_the_token_after_a_number_before_the_number() {
        assert_eq!(
            syntax_detail("[1e-16384 x]", Input::Jsonb),
            r#"Token "x" is invalid."#
        );
        let (code, _, _) = error_of("[1e-16384 2]", Input::Jsonb);
        assert_eq!(code, SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE);
    }

    #[test]
    fn parse_gives_the_depth_of_the_deepest_object_or_array() {
        for (text, depth) in [
            ("1", 0),
            ("[]", 1),
            (r#"{"a":[[1],{}]}"#, 3),
            ("[[],[[]]]", 3),
        ] {
            assert_eq!(
                Parser::new(text, Input::Json).parse().unwrap(),
                depth,
                "{text:?}"
            );
        }
    }

    #[test]
    fn the_parser_has_no_limit_on_nesting() {
        for input in [Input::Json, Input::Jsonb] {
            assert_eq!(
                Parser::new(&nested(100_000), input).parse().unwrap(),
                100_000
            );
            // A syntax error is found however deep it is.
            let unterminated = "[".repeat(MAX_JSON_DEPTH + 1);
            assert_eq!(
                syntax_detail(&unterminated, input),
                "The input string ended unexpectedly."
            );
        }
        assert!(text_input(&nested(MAX_JSON_DEPTH + 1), Input::Json).is_ok());
    }

    #[test]
    fn jsonb_stores_no_more_than_max_json_depth() {
        match jsonb_store(&Value::build_text(nested(MAX_JSON_DEPTH + 1)), &[]) {
            Err(LimboError::Dialect(error)) => {
                assert_eq!(error.code, SQLSTATE_STATEMENT_TOO_COMPLEX);
                assert_eq!(error.message, "stack depth limit exceeded");
            }
            other => panic!("gave {other:?}"),
        }
    }

    #[test]
    fn jsonb_stores_the_nesting_that_core_stores_and_refuses_more() {
        let value = |depth: usize| Value::build_text(nested(depth));
        // The limit is the one of core: core stores the deepest value it
        // allows, and its own parser refuses one more level.
        assert!(jsonb_store(&value(JSONB_MAX_DEPTH), &[]).is_ok());
        assert!(jsonb_encode(&value(JSONB_MAX_DEPTH + 1), &[]).is_err());
        match jsonb_store(&value(JSONB_MAX_DEPTH + 1), &[]) {
            Err(LimboError::Dialect(error)) => {
                assert_eq!(error.code, SQLSTATE_FEATURE_NOT_SUPPORTED)
            }
            other => panic!("gave {other:?}"),
        }
        // The INPUT reads it, as jsonb_in does.
        assert!(text_input(&nested(JSONB_MAX_DEPTH + 1), Input::Jsonb).is_ok());
    }

    #[test]
    fn jsonb_value_gives_the_kind_of_the_value() {
        for (text, value) in [
            (" null ", JsonbValue::Null),
            ("true", JsonbValue::Boolean(true)),
            ("\tfalse\n", JsonbValue::Boolean(false)),
            (" -1.5e3 ", JsonbValue::Number("-1.5e3")),
            (r#""x""#, JsonbValue::String),
            ("[1]", JsonbValue::Array),
            (r#" {"a": 1} "#, JsonbValue::Object),
        ] {
            assert_eq!(jsonb_value(text).unwrap(), value, "{text:?}");
        }
        assert!(jsonb_value("xyz").is_err());
    }

    #[test]
    fn the_character_zero_fails_as_postgresql_fails_on_it() {
        for input in [Input::Json, Input::Jsonb] {
            let (code, message, _) = error_of("[1]\0", input);
            assert_eq!(code, SQLSTATE_CHARACTER_NOT_IN_REPERTOIRE);
            assert_eq!(message, "invalid byte sequence for encoding \"UTF8\": 0x00");
        }
    }

    #[test]
    fn jsonb_output_writes_the_text_of_the_stored_value() {
        let written = Value::build_text(" [1,  2] ".to_string());
        assert_eq!(jsonb_output(&written).unwrap().to_string(), "[1,2]");
    }

    #[test]
    fn json_input_keeps_the_text_and_jsonb_stores_its_binary_form() {
        let text = "{\"b\": 2,  \"a\":1}";
        assert_eq!(
            text_input(text, Input::Json).unwrap(),
            Value::build_text(text.to_string())
        );
        assert_eq!(
            text_input(text, Input::Jsonb).unwrap(),
            Value::build_text(text.to_string())
        );
        let stored = jsonb_store(&Value::build_text(text.to_string()), &[]).unwrap();
        assert!(matches!(stored, Value::Blob(_)));
        assert_eq!(
            json_text(&stored, &[]).unwrap().to_string(),
            r#"{"b":2,"a":1}"#
        );
        assert!(jsonb_store(&Value::build_text("{a:1}".to_string()), &[]).is_err());
    }
}
