use std::collections::BTreeSet;
use std::fmt::Write;

use super::array_value::{encode_array, ArrayValue, ArrayView, DEFAULT_LOWER_BOUND};
use crate::dialect::Dialect;
use crate::numeric::Numeric;
use crate::types::Value;
use crate::{LimboError, Result};

/// Extract elements from any Value that represents an array.
/// Handles record blobs, JSON text input, and NULL (empty array).
/// Returns None if the value cannot be interpreted as an array.
pub fn array_values_from_any(arr: &Value) -> Option<Vec<Value>> {
    array_from_any(arr).map(|array| array.elements)
}

/// [array_values_from_any] with the lower bound of the array.
pub(crate) fn array_from_any(arr: &Value) -> Option<ArrayValue> {
    match arr {
        Value::Blob(blob) => ArrayValue::decode(blob).ok(),
        Value::Text(text) => parse_text_array_value_of_dimensions(
            text.as_str(),
            text_array_dimensions(text.as_str()),
        ),
        Value::Null => Some(ArrayValue::new(Vec::new())),
        _ => None,
    }
}

/// The number of dimensions that the text of an array has: the number of
/// braces that open it, after its bounds.
pub(crate) fn text_array_dimensions(text: &str) -> u32 {
    let text = text.trim();
    let body = match text.rfind("]=") {
        Some(end) if text.starts_with('[') => &text[end + 2..],
        _ => text,
    };
    let mut dimensions = 0;
    for c in body.chars() {
        match c {
            '{' => dimensions += 1,
            c if c.is_whitespace() => {}
            _ => break,
        }
    }
    dimensions.max(1)
}

/// [parse_text_array] with the lower bound that the text gives.
pub(crate) fn parse_text_array_value(text: &str) -> Option<ArrayValue> {
    parse_text_array_value_of_dimensions(text, 1)
}

/// [parse_text_array_value] for an array of `dimensions` dimensions, whose
/// elements are the stored inner arrays when `dimensions` is more than 1.
pub(crate) fn parse_text_array_value_of_dimensions(
    text: &str,
    dimensions: u32,
) -> Option<ArrayValue> {
    parse_text_array_as(text, UnquotedElements::Numbers, dimensions)
}

/// [parse_text_array] for an array whose elements are texts, such as a
/// `text[]`: an unquoted `1.0` stays the text `1.0`.
pub fn parse_text_array_of_texts(text: &str) -> Option<Vec<Value>> {
    parse_text_array_of_texts_value(text).map(|array| array.elements)
}

/// [parse_text_array_of_texts] with the lower bound that the text gives.
pub(crate) fn parse_text_array_of_texts_value(text: &str) -> Option<ArrayValue> {
    parse_text_array_as(text, UnquotedElements::Texts, 1)
}

/// How an unquoted element other than NULL is read.
#[derive(Clone, Copy, PartialEq, Eq)]
enum UnquotedElements {
    /// As an integer, then a float, then a text.
    Numbers,
    Texts,
}

fn parse_text_array_as(
    text: &str,
    unquoted: UnquotedElements,
    dimensions: u32,
) -> Option<ArrayValue> {
    let (bounds, body) = split_bounds(text.trim())?;
    if !(body.starts_with('{') && body.ends_with('}')) {
        return None;
    }
    if !bounds.is_empty() && bounds.len() != dimensions as usize {
        return None;
    }
    parse_braced(body, unquoted, dimensions, &bounds)
}

/// Parses the text of one array between braces, with the bounds of its
/// dimensions when the text gave them. The elements of an array of more than
/// one dimension are its inner arrays, which all have the same shape.
fn parse_braced(
    text: &str,
    unquoted: UnquotedElements,
    dimensions: u32,
    bounds: &[(i32, i32)],
) -> Option<ArrayValue> {
    let elements = if dimensions <= 1 {
        parse_pg_text_array(text, unquoted)?
    } else {
        let inner = text[1..text.len() - 1].trim();
        let groups = if inner.is_empty() {
            Vec::new()
        } else {
            split_groups(inner)?
        };
        let inner_bounds = bounds.get(1..).unwrap_or_default();
        let mut inner_arrays = Vec::with_capacity(groups.len());
        for group in groups {
            let inner_array = parse_braced(group, unquoted, dimensions - 1, inner_bounds)?;
            inner_arrays.push(encode_array(inner_array.lower_bound, &inner_array.elements).ok()?);
        }
        if inner_arrays_are_empty(inner_arrays.iter(), dimensions - 1).ok()? {
            inner_arrays.clear();
        }
        inner_arrays
    };
    let Some(&(lower_bound, upper_bound)) = bounds.first() else {
        return Some(ArrayValue::new(elements));
    };
    let length = i64::from(upper_bound) - i64::from(lower_bound) + 1;
    if upper_bound < lower_bound || upper_bound == i32::MAX || length != elements.len() as i64 {
        return None;
    }
    Some(ArrayValue {
        lower_bound,
        elements,
    })
}

/// Splits the text of the arrays of an array of more than one dimension,
/// `{1,2},{3,4}`, at the commas that are not inside braces or quotes. Every
/// part is the text of one array between braces.
fn split_groups(text: &str) -> Option<Vec<&str>> {
    let mut groups = Vec::new();
    let mut depth = 0usize;
    let mut quoted = false;
    let mut escaped = false;
    let mut start = 0;
    for (i, c) in text.char_indices() {
        if quoted {
            match c {
                _ if escaped => escaped = false,
                '\\' => escaped = true,
                '"' => quoted = false,
                _ => {}
            }
            continue;
        }
        match c {
            '"' => quoted = true,
            '{' => depth += 1,
            '}' => depth = depth.checked_sub(1)?,
            ',' if depth == 0 => {
                groups.push(text[start..i].trim());
                start = i + 1;
            }
            _ => {}
        }
    }
    if depth != 0 || quoted {
        return None;
    }
    groups.push(text[start..].trim());
    groups
        .iter()
        .all(|group| group.starts_with('{') && group.ends_with('}'))
        .then_some(groups)
}

/// Splits the bounds of `[0:1]={1,2}` from its braces, where `[2]` stands for
/// `[1:2]`, and `[1:2][0:1]={{1,2},{3,4}}` has the bounds of two dimensions.
fn split_bounds(text: &str) -> Option<(Vec<(i32, i32)>, &str)> {
    let mut bounds = Vec::new();
    let mut rest = text;
    while let Some(after_bracket) = rest.strip_prefix('[') {
        let (range, after_range) = after_bracket.split_once(']')?;
        bounds.push(match range.split_once(':') {
            Some((lower, upper)) => (lower.parse().ok()?, upper.parse().ok()?),
            None => (DEFAULT_LOWER_BOUND, range.parse().ok()?),
        });
        rest = after_range;
    }
    if bounds.is_empty() {
        return Some((bounds, text));
    }
    let body = rest.trim_start().strip_prefix('=')?.trim_start();
    Some((bounds, body))
}

/// Parse a PG-style text array like `{1, hello, NULL, 3.14}` into a Vec<Value>.
/// Unquoted `NULL` (case-insensitive) → Value::Null.
/// Quoted strings use `"..."` with `\"` and `\\` escapes.
/// Unquoted tokens are read as `unquoted` says.
fn parse_pg_text_array(text: &str, unquoted: UnquotedElements) -> Option<Vec<Value>> {
    let inner = text[1..text.len() - 1].trim();
    if inner.is_empty() {
        return Some(Vec::new());
    }
    let bytes = inner.as_bytes();
    let mut pos = 0;
    let mut elements = Vec::new();

    loop {
        // Skip whitespace
        while pos < bytes.len() && bytes[pos].is_ascii_whitespace() {
            pos += 1;
        }
        if pos >= bytes.len() {
            break;
        }

        if bytes[pos] == b'"' {
            // Quoted string
            pos += 1;
            let mut s = String::new();
            loop {
                if pos >= bytes.len() {
                    return None;
                }
                match bytes[pos] {
                    b'\\' => {
                        pos += 1;
                        if pos >= bytes.len() {
                            return None;
                        }
                        match bytes[pos] {
                            b'n' => s.push('\n'),
                            b't' => s.push('\t'),
                            b'r' => s.push('\r'),
                            other => s.push(other as char),
                        }
                    }
                    b'"' => {
                        pos += 1;
                        break;
                    }
                    _ => {
                        let remaining = &inner[pos..];
                        let ch = remaining.chars().next().unwrap_or('\u{FFFD}');
                        s.push(ch);
                        pos += ch.len_utf8();
                        continue;
                    }
                }
                pos += 1;
            }
            elements.push(Value::build_text(s));
        } else {
            // Unquoted token: read until comma, whitespace, or end
            let start = pos;
            while pos < bytes.len() && bytes[pos] != b',' && !bytes[pos].is_ascii_whitespace() {
                pos += 1;
            }
            let token = &inner[start..pos];
            if token.eq_ignore_ascii_case("null") {
                elements.push(Value::Null);
            } else if unquoted == UnquotedElements::Texts {
                elements.push(Value::build_text(token.to_string()));
            } else if let Ok(i) = token.parse::<i64>() {
                elements.push(Value::from_i64(i));
            } else if let Ok(f) = token.parse::<f64>() {
                if !f.is_finite() {
                    return None; // reject Infinity and NaN
                }
                elements.push(Value::from_f64(f));
            } else {
                elements.push(Value::build_text(token.to_string()));
            }
        }

        // Skip whitespace
        while pos < bytes.len() && bytes[pos].is_ascii_whitespace() {
            pos += 1;
        }
        if pos >= bytes.len() {
            break;
        }
        if bytes[pos] == b',' {
            pos += 1;
            // Reject trailing commas: after consuming ',' there must be another element
            let mut peek = pos;
            while peek < bytes.len() && bytes[peek].is_ascii_whitespace() {
                peek += 1;
            }
            if peek >= bytes.len() {
                return None; // trailing comma
            }
        } else if pos < bytes.len() {
            return None;
        }
    }

    Some(elements)
}

/// Serialize a record-format array blob to PostgreSQL text representation.
/// Uses `{...}` delimiters and PG quoting rules:
/// - NULL elements → uppercase `NULL` (unquoted)
/// - Text elements → double-quoted if they contain special chars, unquoted otherwise
/// - Numeric elements → unquoted
/// - Blob elements → as `dialect` writes them
///
/// An array of `dimensions` dimensions has the text of each inner array for
/// an element, and its text starts with the bounds of its dimensions when one
/// of them does not start at 1, such as `[0:1][1:2]={{1,2},{3,4}}`.
pub(crate) fn serialize_array_from_blob(
    blob: &[u8],
    dialect: &dyn Dialect,
    dimensions: u32,
) -> Result<String> {
    let mut result = String::new();
    let shape = array_shape_of_blob(blob, dimensions.max(1)).unwrap_or_default();
    if shape
        .iter()
        .any(|&(lower_bound, _)| lower_bound != DEFAULT_LOWER_BOUND)
    {
        for (lower_bound, length) in shape {
            let _ = write!(
                result,
                "[{lower_bound}:{}]",
                i64::from(lower_bound) + length as i64 - 1
            );
        }
        result.push('=');
    }
    write_array_text(&mut result, blob, dialect, dimensions.max(1))?;
    Ok(result)
}

/// Writes the text of the array in `blob` between braces.
fn write_array_text(
    result: &mut String,
    blob: &[u8],
    dialect: &dyn Dialect,
    dimensions: u32,
) -> Result<()> {
    let view = ArrayView::parse(blob)?;
    result.push('{');
    let mut first = true;
    for vref in view.elements() {
        let vref = vref?;
        if !first {
            result.push(',');
        }
        first = false;
        match vref {
            crate::ValueRef::Blob(inner) if dimensions > 1 => {
                write_array_text(result, inner, dialect, dimensions - 1)?;
            }
            _ => write_value_ref_pg(result, &vref, dialect),
        }
    }
    result.push('}');
    Ok(())
}

/// Formats texts as an array literal in the same format, such as
/// `{a,"b c"}`.
pub fn text_array_literal<'a>(elements: impl IntoIterator<Item = &'a str>) -> String {
    let mut result = String::from("{");
    for (i, element) in elements.into_iter().enumerate() {
        if i > 0 {
            result.push(',');
        }
        write_pg_text_element(&mut result, element);
    }
    result.push('}');
    result
}

fn write_value_ref_pg(result: &mut String, val: &crate::ValueRef<'_>, dialect: &dyn Dialect) {
    match val {
        crate::ValueRef::Null => result.push_str("NULL"),
        crate::ValueRef::Numeric(Numeric::Integer(n)) => {
            let _ = write!(result, "{n}");
        }
        crate::ValueRef::Numeric(Numeric::Float(f)) => {
            let fval: f64 = (*f).into();
            // Normalize -0.0 to 0.0 for display
            let fval = if fval == 0.0 { 0.0 } else { fval };
            if fval.fract() == 0.0 && fval.is_finite() {
                let _ = write!(result, "{fval:.1}");
            } else {
                let _ = write!(result, "{fval}");
            }
        }
        crate::ValueRef::Text(t) => {
            write_pg_text_element(result, t.as_str());
        }
        crate::ValueRef::Blob(b) => dialect.write_array_blob_element(result, b),
    }
}

/// Write a text element in PG array format.
/// Simple values are unquoted; values with special chars are double-quoted.
fn write_pg_text_element(result: &mut String, s: &str) {
    let needs_quoting = s.is_empty()
        || s.eq_ignore_ascii_case("null")
        || s.contains(|c: char| {
            c == ','
                || c == '{'
                || c == '}'
                || c == '"'
                || c == '\\'
                || c.is_whitespace()
                || c.is_control()
        });
    if needs_quoting {
        result.push('"');
        for ch in s.chars() {
            match ch {
                '"' => result.push_str("\\\""),
                '\\' => result.push_str("\\\\"),
                '\n' => result.push_str("\\n"),
                '\r' => result.push_str("\\r"),
                '\t' => result.push_str("\\t"),
                c if c.is_control() => {
                    let _ = write!(result, "\\u{:04x}", c as u32);
                }
                c => result.push(c),
            }
        }
        result.push('"');
    } else {
        result.push_str(s);
    }
}

/// Compute the number of elements in an array value. Shared by
/// op_array_length (instruction) and ScalarFunc::ArrayLength (function).
/// Returns None for NULL or non-blob input (maps to SQL NULL).
pub(crate) fn compute_array_length(val: &Value) -> Option<i64> {
    match val {
        Value::Null => None,
        Value::Blob(b) => match ArrayView::parse(b) {
            Ok(view) => Some(view.elements().count() as i64),
            Err(_) => None,
        },
        Value::Text(_) => array_from_any(val).map(|array| array.elements.len() as i64),
        _ => None,
    }
}

/// The subscript of the first element of an array value. None for NULL and
/// for a value that is not an array.
pub(crate) fn compute_array_lower_bound(val: &Value) -> Option<i64> {
    match val {
        Value::Blob(b) => ArrayView::parse(b)
            .ok()
            .map(|view| i64::from(view.lower_bound())),
        Value::Text(_) => array_from_any(val).map(|array| i64::from(array.lower_bound)),
        _ => None,
    }
}

/// Compute the element count at array dimension `dim` (1-based). For `dim == 1`,
/// returns the same value as [`compute_array_length`]. For `dim > 1`, the array
/// is assumed to be uniform — each outer element is itself an array — and the
/// walker recurses into element zero `dim - 1` times.
///
/// Returns `None` for NULL or non-array input, for `dim < 1`, for an empty
/// array when `dim > 1` (no element zero to peek into), and for `dim` deeper
/// than the array's actual nesting. Matches PostgreSQL's
/// `array_length(arr, dim)` contract — except Turso doesn't track per-
/// dimension lower bounds, so `array_upper(arr, dim)` equals this function
/// for all valid `dim`.
pub(crate) fn compute_array_length_at_dim(val: &Value, dim: i64) -> Option<i64> {
    if dim < 1 {
        return None;
    }
    if dim == 1 {
        return compute_array_length(val);
    }
    // dim > 1: peek into element zero and recurse. Uniform-shape arrays let
    // us answer "length at depth N" by looking at any element at depth 1;
    // element zero is the cheapest to extract.
    let first = array_values_from_any(val)?.into_iter().next()?;
    compute_array_length_at_dim(&first, dim - 1)
}

/// The number of elements of an array of `dimensions` dimensions: the product
/// of the lengths of its dimensions. None for NULL and for a value that is not
/// an array. The lengths of the inner dimensions are read from the first
/// element, as [compute_array_length_at_dim] does.
pub(crate) fn compute_cardinality(val: &Value, dimensions: i64) -> Option<i64> {
    if matches!(val, Value::Null) {
        return None;
    }
    let dimensions = text_dimensions_or(val, dimensions);
    let mut total = array_from_any(val)?.elements.len() as i64;
    for dim in 2..=dimensions {
        match array_dimension(val, dim) {
            Some((_, length)) => total *= length,
            None => return Some(0),
        }
    }
    Some(total)
}

/// The number of dimensions of `val`: that of its text when it is a text, and
/// `dimensions`, which the type of the value gave, otherwise.
fn text_dimensions_or(val: &Value, dimensions: i64) -> i64 {
    match val {
        Value::Text(text) => i64::from(text_array_dimensions(text.as_str())),
        _ => dimensions,
    }
}

/// The bounds of an array of `dimensions` dimensions as PostgreSQL's
/// `array_dims` prints them, such as `[1:2][0:1]`. None for NULL, for a value
/// that is not an array and for an empty array.
pub(crate) fn compute_array_dims(val: &Value, dimensions: i64) -> Option<String> {
    if matches!(val, Value::Null) || array_from_any(val)?.elements.is_empty() {
        return None;
    }
    let mut dims = String::new();
    for dim in 1..=text_dimensions_or(val, dimensions).max(1) {
        let (lower_bound, length) = array_dimension(val, dim)?;
        let _ = write!(dims, "[{lower_bound}:{}]", lower_bound + length - 1);
    }
    Some(dims)
}

/// The lower bound of array dimension `dim` (1-based). None for NULL, for a
/// value that is not an array, for an empty array and for a `dim` that the
/// array does not have.
pub(crate) fn compute_array_lower_at_dim(val: &Value, dim: i64) -> Option<i64> {
    array_dimension(val, dim).map(|(lower_bound, _)| lower_bound)
}

/// The upper bound of array dimension `dim`; None where
/// [compute_array_lower_at_dim] is.
pub(crate) fn compute_array_upper_at_dim(val: &Value, dim: i64) -> Option<i64> {
    array_dimension(val, dim).map(|(lower_bound, length)| lower_bound + length - 1)
}

/// The lower bound and the length of dimension `dim`. Inner dimensions are
/// read from the first element, as [compute_array_length_at_dim] does.
fn array_dimension(val: &Value, dim: i64) -> Option<(i64, i64)> {
    if dim < 1 || matches!(val, Value::Null) {
        return None;
    }
    let array = array_from_any(val)?;
    let first = array.elements.first()?;
    if dim == 1 {
        return Some((i64::from(array.lower_bound), array.elements.len() as i64));
    }
    array_dimension(first, dim - 1)
}

pub(crate) fn exec_array_append(arr: &Value, elem: &Value) -> Result<Value> {
    let Some(mut array) = array_from_any(arr) else {
        return Ok(Value::Null);
    };
    array.elements.push(elem.clone());
    array.encode()
}

pub(crate) fn exec_array_prepend(arr: &Value, elem: &Value) -> Result<Value> {
    let Some(array) = array_from_any(arr) else {
        return Ok(Value::Null);
    };
    if array.lower_bound == i32::MIN && !array.elements.is_empty() {
        return Err(LimboError::IntegerOverflow);
    }
    let mut elements = Vec::with_capacity(array.elements.len() + 1);
    elements.push(elem.clone());
    elements.extend(array.elements);
    encode_array(array.lower_bound, &elements)
}

pub(crate) fn exec_array_cat(a: &Value, b: &Value) -> Result<Value> {
    if matches!(a, Value::Null) || matches!(b, Value::Null) {
        return Ok(Value::Null);
    }
    let Some(mut array_a) = array_from_any(a) else {
        return Ok(Value::Null);
    };
    let Some(array_b) = array_from_any(b) else {
        return Ok(Value::Null);
    };
    if array_a.elements.is_empty() {
        array_a.lower_bound = array_b.lower_bound;
    }
    array_a.elements.extend(array_b.elements);
    array_a.encode()
}

pub(crate) fn exec_array_remove(arr: &Value, target: &Value) -> Result<Value> {
    if matches!(arr, Value::Null) {
        return Ok(Value::Null);
    }
    let Some(array) = array_from_any(arr) else {
        return Ok(Value::Null);
    };
    let result: Vec<Value> = array.elements.into_iter().filter(|e| e != target).collect();
    encode_array(array.lower_bound, &result)
}

pub(crate) fn exec_array_contains(arr: &Value, target: &Value) -> Value {
    if matches!(arr, Value::Null) {
        return Value::Null;
    }
    if let Value::Blob(blob) = arr {
        return array_find_streaming(blob, |vref| vref == *target)
            .map(|_| Value::from_i64(1))
            .unwrap_or_else(|| Value::from_i64(0));
    }
    let Some(elements) = array_values_from_any(arr) else {
        return Value::Null;
    };
    let found = elements.iter().any(|e| e == target);
    Value::from_i64(found as i64)
}

pub(crate) fn exec_array_position(arr: &Value, target: &Value) -> Value {
    if matches!(arr, Value::Null) {
        return Value::Null;
    }
    if let Value::Blob(blob) = arr {
        return array_find_streaming(blob, |vref| vref == *target)
            .map(Value::from_i64)
            .unwrap_or(Value::Null);
    }
    let Some(array) = array_from_any(arr) else {
        return Value::Null;
    };
    for (i, elem) in array.elements.iter().enumerate() {
        if elem == target {
            return Value::from_i64(i64::from(array.lower_bound) + i as i64);
        }
    }
    Value::Null
}

/// Stream through a record-format blob, calling `predicate` on each element.
/// Returns Some(subscript) for the first element where the predicate returns
/// true, or None if no match or on error.
fn array_find_streaming(
    blob: &[u8],
    predicate: impl Fn(crate::ValueRef<'_>) -> bool,
) -> Option<i64> {
    let view = ArrayView::parse(blob).ok()?;
    for (i, vref) in view.elements().enumerate() {
        let vref = vref.ok()?;
        if predicate(vref) {
            return Some(i64::from(view.lower_bound()) + i as i64);
        }
    }
    None
}

pub(crate) fn exec_array_slice(arr: &Value, start: &Value, end: &Value) -> Result<Value> {
    if matches!(arr, Value::Null) {
        return Ok(Value::Null);
    }
    let Some(array) = array_from_any(arr) else {
        return Ok(Value::Null);
    };
    let lower_bound = i64::from(array.lower_bound);
    let start = match start {
        Value::Numeric(Numeric::Integer(subscript)) => subscript.saturating_sub(lower_bound),
        _ => 0,
    };
    let end = match end {
        Value::Numeric(Numeric::Integer(subscript)) => {
            subscript.saturating_sub(lower_bound).saturating_add(1)
        }
        _ => 0,
    };
    let end = end.clamp(0, array.elements.len() as i64) as usize;
    let start = (start.max(0) as usize).min(end);
    encode_array(DEFAULT_LOWER_BOUND, &array.elements[start..end])
}

/// Split a string into an array using a delimiter.
/// string_to_array(text, delimiter [, null_string])
/// If text is NULL, returns NULL.
/// If delimiter is NULL, splits into individual characters (PostgreSQL behavior).
/// If null_string is provided, any element matching it becomes NULL.
pub(crate) fn exec_string_to_array(
    text: &Value,
    delimiter: &Value,
    null_str: Option<&Value>,
) -> Result<Value> {
    let text_str = match text {
        Value::Text(t) => t.as_str().to_string(),
        Value::Null => return Ok(Value::Null),
        other => other.to_string(),
    };

    let null_match: Option<String> = match null_str {
        Some(Value::Text(t)) => Some(t.as_str().to_string()),
        Some(Value::Null) | None => None,
        Some(other) => Some(other.to_string()),
    };

    // NULL delimiter: split into individual characters (PostgreSQL behavior)
    if matches!(delimiter, Value::Null) {
        let values: Vec<Value> = text_str
            .chars()
            .map(|c| {
                let s = c.to_string();
                if let Some(ref nm) = null_match {
                    if s == *nm {
                        return Value::Null;
                    }
                }
                Value::build_text(s)
            })
            .collect();
        return encode_array(DEFAULT_LOWER_BOUND, &values);
    }

    let delim_str = match delimiter {
        Value::Text(d) => d.as_str().to_string(),
        other => other.to_string(),
    };

    let parts: Vec<&str> = if delim_str.is_empty() {
        // Empty delimiter: return single-element array with the whole string
        vec![&text_str]
    } else {
        text_str.split(&delim_str).collect()
    };

    let values: Vec<Value> = parts
        .into_iter()
        .map(|p| {
            if let Some(ref nm) = null_match {
                if p == nm.as_str() {
                    return Value::Null;
                }
            }
            Value::build_text(p.to_string())
        })
        .collect();

    encode_array(DEFAULT_LOWER_BOUND, &values)
}

/// Join array elements into a string with a delimiter.
/// array_to_string(array, delimiter [, null_string])
/// NULL elements are omitted unless null_string is provided.
pub(crate) fn exec_array_to_string(
    arr: &Value,
    delimiter: &Value,
    null_str: Option<&Value>,
) -> Value {
    if matches!(arr, Value::Null) {
        return Value::Null;
    }

    let delim = match delimiter {
        Value::Text(t) => t.as_str().to_string(),
        Value::Null => return Value::Null,
        other => other.to_string(),
    };

    let null_replacement: Option<String> = match null_str {
        Some(Value::Text(t)) => Some(t.as_str().to_string()),
        Some(Value::Null) | None => None,
        Some(other) => Some(other.to_string()),
    };

    // Fast path: stream from blob without materializing Vec<Value>
    if let Value::Blob(blob) = arr {
        if let Ok(view) = ArrayView::parse(blob) {
            let mut result = String::new();
            let mut first = true;
            for vref in view.elements() {
                let Ok(vref) = vref else {
                    return Value::Null;
                };
                let part = match &vref {
                    crate::ValueRef::Null => {
                        if let Some(ref replacement) = null_replacement {
                            replacement.clone()
                        } else {
                            continue;
                        }
                    }
                    crate::ValueRef::Text(t) => t.as_str().to_string(),
                    other => format!("{other}"),
                };
                if !first {
                    result.push_str(&delim);
                }
                result.push_str(&part);
                first = false;
            }
            return Value::build_text(result);
        }
    }

    let Some(elements) = array_values_from_any(arr) else {
        return Value::Null;
    };

    let mut result = String::new();
    let mut first = true;
    for elem in &elements {
        let part = match elem {
            Value::Null => {
                if let Some(ref replacement) = null_replacement {
                    replacement.clone()
                } else {
                    continue;
                }
            }
            Value::Text(t) => t.as_str().to_string(),
            other => other.to_string(),
        };
        if !first {
            result.push_str(&delim);
        }
        result.push_str(&part);
        first = false;
    }

    Value::build_text(result)
}

/// Check if two arrays have any elements in common.
/// Returns 1 if they share at least one element, 0 otherwise.
/// NULL if either input is not a valid array.
pub(crate) fn exec_array_overlap(a: &Value, b: &Value) -> Value {
    if matches!(a, Value::Null) || matches!(b, Value::Null) {
        return Value::Null;
    }
    let Some(elems_a) = array_values_from_any(a) else {
        return Value::Null;
    };
    let Some(elems_b) = array_values_from_any(b) else {
        return Value::Null;
    };
    // O(n log n + m log n) via BTreeSet instead of O(n*m)
    let set: BTreeSet<&Value> = elems_a.iter().collect();
    let found = elems_b.iter().any(|eb| set.contains(eb));
    Value::from_i64(found as i64)
}

/// Check if array `a` contains all elements of array `b` (@> operator).
/// Returns 1 if every element in `b` appears in `a`, 0 otherwise.
/// NULL if either input is not a valid array.
pub(crate) fn exec_array_contains_all(a: &Value, b: &Value) -> Value {
    match array_contains_all(a, b) {
        Some(all_found) => Value::from_i64(all_found as i64),
        None => Value::Null,
    }
}

/// Whether array `a` contains every element of array `b`, as `a @> b` compares
/// two arrays. None when either value is NULL or not an array.
pub fn array_contains_all(a: &Value, b: &Value) -> Option<bool> {
    if matches!(a, Value::Null) || matches!(b, Value::Null) {
        return None;
    }
    let elems_a = array_values_from_any(a)?;
    let elems_b = array_values_from_any(b)?;
    // O(n log n + m log n) via BTreeSet instead of O(n*m)
    let set: BTreeSet<&Value> = elems_a.iter().collect();
    Some(elems_b.iter().all(|eb| set.contains(eb)))
}

/// Collect values from contiguous registers into a record-format array blob.
pub(crate) fn make_array_from_registers(
    registers: &[super::Register],
    start_reg: usize,
    count: usize,
    element_dimensions: u32,
) -> Result<Value> {
    let elements = registers[start_reg..start_reg + count]
        .iter()
        .map(|register| register.get_value());
    if element_dimensions > 0 && inner_arrays_are_empty(elements.clone(), element_dimensions)? {
        return encode_array(DEFAULT_LOWER_BOUND, std::iter::empty::<&Value>());
    }
    encode_array(DEFAULT_LOWER_BOUND, elements)
}

/// The shape that every array of `elements` has, which are arrays of
/// `dimensions` dimensions. A NULL is an empty array, as in PostgreSQL. It
/// fails when two have another shape. None when there are no elements.
fn inner_arrays_shape<'a>(
    elements: impl Iterator<Item = &'a Value>,
    dimensions: u32,
) -> Result<Option<Vec<(i32, usize)>>> {
    let mut shared = None;
    for element in elements {
        let shape = match element {
            Value::Null => vec![(DEFAULT_LOWER_BOUND, 0)],
            _ => array_shape(element, dimensions)?,
        };
        match &shared {
            None => shared = Some(shape),
            Some(first) if *first != shape => return Err(LimboError::ArrayShapeMismatch),
            Some(_) => {}
        }
    }
    Ok(shared)
}

/// Checks that the arrays of `elements` have the same shape, and says whether
/// they have no elements.
fn inner_arrays_are_empty<'a>(
    elements: impl Iterator<Item = &'a Value>,
    dimensions: u32,
) -> Result<bool> {
    Ok(inner_arrays_shape(elements, dimensions)?.is_some_and(|shape| shape[0].1 == 0))
}

/// The lower bound and the length of each of the `dimensions` dimensions of
/// `value`, outermost first. It fails when `value` is not an array, or when
/// its inner arrays have different shapes.
fn array_shape(value: &Value, dimensions: u32) -> Result<Vec<(i32, usize)>> {
    let Value::Blob(blob) = value else {
        return Err(LimboError::ArrayShapeMismatch);
    };
    array_shape_of_blob(blob, dimensions)
}

/// [array_shape] of the array stored in `blob`.
fn array_shape_of_blob(blob: &[u8], dimensions: u32) -> Result<Vec<(i32, usize)>> {
    let array = ArrayValue::decode(blob).map_err(|_| LimboError::ArrayShapeMismatch)?;
    let mut shape = vec![(array.lower_bound, array.elements.len())];
    if dimensions > 1 {
        shape
            .extend(inner_arrays_shape(array.elements.iter(), dimensions - 1)?.unwrap_or_default());
    }
    Ok(shape)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The elements of the text of an array in PG format, `{1, hello, NULL}`.
    fn parse_text_array(text: &str) -> Option<Vec<Value>> {
        parse_text_array_value(text).map(|array| array.elements)
    }

    fn int_array_value(values: &[i64]) -> Value {
        ArrayValue::new(values.iter().map(|v| Value::from_i64(*v)).collect())
            .encode()
            .unwrap()
    }

    fn registers_of(values: Vec<Value>) -> Vec<crate::vdbe::Register> {
        values
            .into_iter()
            .map(crate::vdbe::Register::Value)
            .collect()
    }

    fn serialized(array: &ArrayValue, dimensions: u32) -> String {
        let Value::Blob(blob) = array.encode().unwrap() else {
            panic!("an array is a blob");
        };
        serialize_array_from_blob(
            &blob,
            &crate::dialect::cannot_parse::DialectThatCannotParse,
            dimensions,
        )
        .unwrap()
    }

    #[test]
    fn serialize_prints_an_array_of_two_dimensions_between_nested_braces() {
        let array = ArrayValue::new(vec![int_array_value(&[1, 2]), int_array_value(&[3, 4])]);
        assert_eq!(serialized(&array, 2), "{{1,2},{3,4}}");
        let texts = ArrayValue::new(vec![
            ArrayValue::new(vec![Value::build_text("a"), Value::build_text("b c")])
                .encode()
                .unwrap(),
            ArrayValue::new(vec![Value::Null, Value::build_text("d")])
                .encode()
                .unwrap(),
        ]);
        assert_eq!(serialized(&texts, 2), r#"{{a,"b c"},{NULL,d}}"#);
    }

    #[test]
    fn serialize_prints_the_bounds_of_every_dimension() {
        let inner = |values: [i64; 2]| {
            ArrayValue {
                lower_bound: 5,
                elements: values.iter().map(|v| Value::from_i64(*v)).collect(),
            }
            .encode()
            .unwrap()
        };
        let array = ArrayValue {
            lower_bound: 0,
            elements: vec![inner([1, 2]), inner([3, 4])],
        };
        assert_eq!(serialized(&array, 2), "[0:1][5:6]={{1,2},{3,4}}");
        let only_inner = ArrayValue::new(vec![inner([1, 2]), inner([3, 4])]);
        assert_eq!(serialized(&only_inner, 2), "[1:2][5:6]={{1,2},{3,4}}");
    }

    #[test]
    fn serialize_prints_three_dimensions() {
        let plane = |a: i64| {
            ArrayValue::new(vec![
                int_array_value(&[a, a + 1]),
                int_array_value(&[a + 2, a + 3]),
            ])
            .encode()
            .unwrap()
        };
        let array = ArrayValue::new(vec![plane(1), plane(5)]);
        assert_eq!(serialized(&array, 3), "{{{1,2},{3,4}},{{5,6},{7,8}}}");
    }

    #[test]
    fn parse_reads_the_text_of_an_array_of_two_dimensions() {
        let array = parse_text_array_value_of_dimensions("{{1,2},{3,4}}", 2).unwrap();
        assert_eq!(array.lower_bound, 1);
        assert_eq!(array.elements.len(), 2);
        assert_eq!(array.elements[0], int_array_value(&[1, 2]));
        assert_eq!(array.elements[1], int_array_value(&[3, 4]));
    }

    #[test]
    fn parse_reads_the_bounds_of_every_dimension() {
        let array = parse_text_array_value_of_dimensions("[0:1][5:6]={{1,2},{3,4}}", 2).unwrap();
        assert_eq!(array.lower_bound, 0);
        let inner = ArrayValue {
            lower_bound: 5,
            elements: vec![Value::from_i64(1), Value::from_i64(2)],
        };
        assert_eq!(array.elements[0], inner.encode().unwrap());
    }

    #[test]
    fn parse_reads_three_dimensions_and_quoted_elements() {
        let array =
            parse_text_array_value_of_dimensions("{{{1,2},{3,4}},{{5,6},{7,8}}}", 3).unwrap();
        assert_eq!(array.elements.len(), 2);
        let texts = parse_text_array_value_of_dimensions(r#"{{a,"b,c"},{"{",NULL}}"#, 2).unwrap();
        let first = ArrayValue::decode(match &texts.elements[0] {
            Value::Blob(blob) => blob,
            other => panic!("{other:?}"),
        })
        .unwrap();
        assert_eq!(first.elements[1], Value::build_text("b,c"));
    }

    #[test]
    fn parse_refuses_the_text_of_arrays_that_do_not_match() {
        for (text, dimensions) in [
            ("{{1,2},{3}}", 2),
            ("{{1,2},NULL}", 2),
            ("{1,{2}}", 2),
            ("{{1,2},{3,4}", 2),
            ("{{1,2},{3,4}}", 3),
            ("[1:2]={{1,2},{3,4}}", 2),
            ("[1:2][1:3]={{1,2},{3,4}}", 2),
            ("[1:2][1:2][1:2]={{1,2},{3,4}}", 2),
        ] {
            assert!(
                parse_text_array_value_of_dimensions(text, dimensions).is_none(),
                "{text}"
            );
        }
    }

    #[test]
    fn parse_reads_empty_inner_arrays_as_an_empty_array() {
        let array = parse_text_array_value_of_dimensions("{{},{}}", 2).unwrap();
        assert!(array.elements.is_empty());
    }

    #[test]
    fn make_array_of_arrays_requires_the_same_shape() {
        let same = registers_of(vec![int_array_value(&[1, 2]), int_array_value(&[3, 4])]);
        assert!(make_array_from_registers(&same, 0, 2, 1).is_ok());

        let lengths = registers_of(vec![int_array_value(&[1, 2]), int_array_value(&[3])]);
        assert!(matches!(
            make_array_from_registers(&lengths, 0, 2, 1),
            Err(LimboError::ArrayShapeMismatch)
        ));

        let null = registers_of(vec![int_array_value(&[1, 2]), Value::Null]);
        assert!(matches!(
            make_array_from_registers(&null, 0, 2, 1),
            Err(LimboError::ArrayShapeMismatch)
        ));

        let bounds = registers_of(vec![
            int_array_value(&[1, 2]),
            ArrayValue {
                lower_bound: 0,
                elements: vec![Value::from_i64(3), Value::from_i64(4)],
            }
            .encode()
            .unwrap(),
        ]);
        assert!(matches!(
            make_array_from_registers(&bounds, 0, 2, 1),
            Err(LimboError::ArrayShapeMismatch)
        ));
    }

    #[test]
    fn make_array_of_empty_arrays_is_an_empty_array() {
        let empties = registers_of(vec![int_array_value(&[]), int_array_value(&[])]);
        let made = make_array_from_registers(&empties, 0, 2, 1).unwrap();
        assert_eq!(compute_array_length(&made), Some(0));
    }

    #[test]
    fn make_array_of_arrays_checks_every_dimension() {
        let inner_a = ArrayValue::new(vec![int_array_value(&[1, 2]), int_array_value(&[3, 4])])
            .encode()
            .unwrap();
        let inner_b = ArrayValue::new(vec![int_array_value(&[1, 2])])
            .encode()
            .unwrap();
        let cubes = registers_of(vec![inner_a, inner_b]);
        assert!(matches!(
            make_array_from_registers(&cubes, 0, 2, 2),
            Err(LimboError::ArrayShapeMismatch)
        ));
    }

    #[test]
    fn test_parse_text_array_multibyte_utf8() {
        let input = r#"{"café","naïve","über"}"#;
        let result = parse_text_array(input).unwrap();
        assert_eq!(result.len(), 3);
        assert_eq!(result[0], Value::build_text("café"));
        assert_eq!(result[1], Value::build_text("naïve"));
        assert_eq!(result[2], Value::build_text("über"));
    }

    #[test]
    fn test_parse_text_array_emoji() {
        let input = r#"{"hello 🌍","test 🚀"}"#;
        let result = parse_text_array(input).unwrap();
        assert_eq!(result.len(), 2);
        assert_eq!(result[0], Value::build_text("hello 🌍"));
        assert_eq!(result[1], Value::build_text("test 🚀"));
    }

    #[test]
    fn test_parse_text_array_cjk() {
        let input = r#"{"你好","世界"}"#;
        let result = parse_text_array(input).unwrap();
        assert_eq!(result.len(), 2);
        assert_eq!(result[0], Value::build_text("你好"));
        assert_eq!(result[1], Value::build_text("世界"));
    }

    #[test]
    fn test_compute_array_length_null_returns_none() {
        assert_eq!(compute_array_length(&Value::Null), None);
    }

    #[test]
    fn test_compute_array_length_valid_array() {
        let blob = encode_array(
            DEFAULT_LOWER_BOUND,
            &[Value::from_i64(1), Value::from_i64(2)],
        )
        .unwrap();
        assert_eq!(compute_array_length(&blob), Some(2));
    }

    #[test]
    fn test_compute_array_length_non_blob_returns_none() {
        assert_eq!(compute_array_length(&Value::from_i64(42)), None,);
    }

    #[test]
    fn test_array_remove_all_occurrences() {
        let arr = encode_array(
            DEFAULT_LOWER_BOUND,
            &[
                Value::from_i64(1),
                Value::from_i64(2),
                Value::from_i64(3),
                Value::from_i64(2),
                Value::from_i64(1),
            ],
        )
        .unwrap();
        let result = exec_array_remove(&arr, &Value::from_i64(2)).unwrap();
        let Value::Blob(blob) = &result else {
            panic!("Expected Blob");
        };
        let elements = ArrayValue::decode(blob).unwrap().elements;
        assert_eq!(elements.len(), 3);
        assert_eq!(elements[0], Value::from_i64(1));
        assert_eq!(elements[1], Value::from_i64(3));
        assert_eq!(elements[2], Value::from_i64(1));
    }

    #[test]
    fn test_array_contains_null_array_returns_null() {
        assert_eq!(
            exec_array_contains(&Value::Null, &Value::from_i64(1)),
            Value::Null,
        );
    }

    #[test]
    fn test_array_position_null_array_returns_null() {
        assert_eq!(
            exec_array_position(&Value::Null, &Value::from_i64(1)),
            Value::Null,
        );
    }

    #[test]
    fn test_compute_array_length_invalid_blob_returns_none() {
        // A random blob that is not a valid record should return None
        let invalid = Value::from_slice(&[0xFF, 0xFE, 0xFD]).expect(crate::alloc::ALLOC_ERR_MSG);
        assert_eq!(compute_array_length(&invalid), None);
    }

    #[test]
    fn test_parse_text_array_rejects_json_format() {
        // JSON [1,2,3] format is no longer accepted — only PG {1,2,3}
        assert!(parse_text_array("[1,2,3]").is_none());
        assert!(parse_text_array(r#"["hello"]"#).is_none());
    }

    #[test]
    fn test_parse_text_array_rejects_trailing_comma() {
        assert!(parse_text_array("{1,2,}").is_none());
        assert!(parse_text_array("{1, 2, }").is_none());
    }

    #[test]
    fn test_parse_text_array_rejects_infinity() {
        assert!(parse_text_array("{1e309}").is_none());
        assert!(parse_text_array("{-1e309}").is_none());
    }

    #[test]
    fn test_string_to_array_null_delimiter_splits_chars() {
        let result = exec_string_to_array(&Value::build_text("hello"), &Value::Null, None).unwrap();
        let Value::Blob(blob) = &result else {
            panic!("Expected Blob, got {result:?}");
        };
        let elements = ArrayValue::decode(blob).unwrap().elements;
        assert_eq!(elements.len(), 5);
        assert_eq!(elements[0], Value::build_text("h"));
        assert_eq!(elements[1], Value::build_text("e"));
        assert_eq!(elements[4], Value::build_text("o"));
    }

    #[test]
    fn test_exec_array_contains_streaming() {
        let arr = encode_array(
            DEFAULT_LOWER_BOUND,
            &[
                Value::from_i64(10),
                Value::from_i64(20),
                Value::from_i64(30),
            ],
        )
        .unwrap();
        assert_eq!(
            exec_array_contains(&arr, &Value::from_i64(20)),
            Value::from_i64(1)
        );
        assert_eq!(
            exec_array_contains(&arr, &Value::from_i64(99)),
            Value::from_i64(0)
        );
    }

    #[test]
    fn test_exec_array_position_streaming() {
        let arr = encode_array(
            DEFAULT_LOWER_BOUND,
            &[
                Value::from_i64(10),
                Value::from_i64(20),
                Value::from_i64(30),
            ],
        )
        .unwrap();
        // 1-based: element 20 is at position 2
        assert_eq!(
            exec_array_position(&arr, &Value::from_i64(20)),
            Value::from_i64(2)
        );
        assert_eq!(exec_array_position(&arr, &Value::from_i64(99)), Value::Null);
    }

    #[test]
    fn test_dc1_negative_index_preserves_array() {
        let arr = encode_array(
            DEFAULT_LOWER_BOUND,
            &[
                Value::from_i64(10),
                Value::from_i64(20),
                Value::from_i64(30),
            ],
        )
        .unwrap();
        // array_find_streaming with impossible predicate should return None
        let Value::Blob(blob) = &arr else {
            panic!("Expected Blob");
        };
        assert!(array_find_streaming(blob, |_| false).is_none());
    }

    #[test]
    fn test_dc4_array_remove_null_returns_null() {
        assert_eq!(
            exec_array_remove(&Value::Null, &Value::from_i64(1)).unwrap(),
            Value::Null
        );
    }

    #[test]
    fn test_dc4_array_slice_null_returns_null() {
        assert_eq!(
            exec_array_slice(&Value::Null, &Value::from_i64(0), &Value::from_i64(2)).unwrap(),
            Value::Null,
        );
    }

    #[test]
    fn test_dc4_array_cat_null_returns_null() {
        assert_eq!(
            exec_array_cat(&Value::Null, &Value::Null).unwrap(),
            Value::Null
        );
        assert_eq!(
            exec_array_cat(&Value::Null, &Value::from_i64(1)).unwrap(),
            Value::Null,
        );
    }

    fn bounded_blob(lower_bound: i32, elements: &[Value]) -> Vec<u8> {
        match encode_array(lower_bound, elements).unwrap() {
            Value::Blob(blob) => blob.to_vec(),
            other => panic!("expected a blob, got {other:?}"),
        }
    }

    #[test]
    fn serialize_prints_the_bounds_of_an_array_that_does_not_start_at_one() {
        let elements = [Value::from_i64(1), Value::from_i64(2)];
        let dialect = crate::dialect::cannot_parse::DialectThatCannotParse;
        for (lower_bound, expected) in [(1, "{1,2}"), (0, "[0:1]={1,2}"), (-3, "[-3:-2]={1,2}")] {
            let blob = bounded_blob(lower_bound, &elements);
            assert_eq!(
                serialize_array_from_blob(&blob, &dialect, 1).unwrap(),
                expected
            );
        }
    }

    fn ints(lower_bound: i32, values: &[i64]) -> Value {
        encode_array(
            lower_bound,
            values
                .iter()
                .map(|v| Value::from_i64(*v))
                .collect::<Vec<_>>(),
        )
        .unwrap()
    }

    #[test]
    fn slice_counts_from_the_lower_bound() {
        let array = ints(0, &[10, 20, 30]);
        for (start, end, expected) in [
            (0, 1, vec![10, 20]),
            (1, 2, vec![20, 30]),
            (0, 5, vec![10, 20, 30]),
            (-4, 1, vec![10, 20]),
            (2, 2, vec![30]),
            (3, 4, vec![]),
            (1, 0, vec![]),
        ] {
            let slice =
                exec_array_slice(&array, &Value::from_i64(start), &Value::from_i64(end)).unwrap();
            assert_eq!(slice, ints(1, &expected), "[{start}:{end}]");
        }
    }

    #[test]
    fn position_is_a_subscript() {
        let array = ints(0, &[10, 20, 30]);
        for (target, expected) in [(10, Some(0)), (20, Some(1)), (30, Some(2)), (99, None)] {
            let position = exec_array_position(&array, &Value::from_i64(target));
            assert_eq!(position, expected.map_or(Value::Null, Value::from_i64));
        }
    }

    #[test]
    fn position_in_a_text_array_with_a_lower_bound_is_a_subscript() {
        let array = Value::build_text("[5:6]={10,20}");
        assert_eq!(
            exec_array_position(&array, &Value::from_i64(20)),
            Value::from_i64(6)
        );
    }

    #[test]
    fn parse_reads_the_bounds_of_an_array_text() {
        for (text, lower_bound, count) in [
            ("{1,2}", 1, 2),
            ("[1:2]={1,2}", 1, 2),
            ("[2]={1,2}", 1, 2),
            ("[0:1]={1,2}", 0, 2),
            (" [-2:0] = {1,2,3} ", -2, 3),
            ("[2147483646:2147483646]={1}", 2147483646, 1),
        ] {
            let array = parse_text_array_value(text).unwrap();
            assert_eq!(
                (array.lower_bound, array.elements.len()),
                (lower_bound, count)
            );
        }
    }

    #[test]
    fn parse_refuses_bounds_that_do_not_fit_the_elements() {
        for text in [
            "[0:3]={1,2}",
            "[0:1]={1,2,3}",
            "[1:0]={}",
            "[0:-1]={}",
            "[2147483647:2147483647]={1}",
            "[2147483647:2147483648]={1,2}",
            "[x:1]={1,2}",
            "[ 0:1]={1,2}",
            "[0 :1]={1,2}",
            "[0: 1]={1,2}",
            "[0:1 ]={1,2}",
            "[0:1]",
            "[0:1]{1,2}",
            "[2]={1}",
            "[0]={}",
            "[]={}",
            "[1:2][0:1]={{1,2},{3,4}}",
        ] {
            assert!(parse_text_array_value(text).is_none(), "{text}");
        }
    }

    #[test]
    fn test_serialize_array_from_blob() {
        let arr = encode_array(
            DEFAULT_LOWER_BOUND,
            &[
                Value::from_i64(1),
                Value::build_text("hello"),
                Value::Null,
                Value::Blob(crate::alloc::vec![b'a', b'b']),
            ],
        )
        .unwrap();
        let Value::Blob(blob) = &arr else {
            panic!("Expected Blob");
        };
        let text = serialize_array_from_blob(
            blob,
            &crate::dialect::cannot_parse::DialectThatCannotParse,
            1,
        )
        .unwrap();
        assert_eq!(text, r#"{1,hello,NULL,"X'6162'"}"#);
    }

    #[test]
    fn test_make_array_from_registers() {
        use super::super::Register;
        let registers = vec![
            Register::Value(Value::from_i64(1)),
            Register::Value(Value::build_text("two")),
            Register::Value(Value::from_i64(3)),
        ];
        let result = make_array_from_registers(&registers, 0, 3, 0).unwrap();
        let Value::Blob(blob) = &result else {
            panic!("Expected Blob");
        };
        let elements = ArrayValue::decode(blob).unwrap().elements;
        assert_eq!(elements.len(), 3);
        assert_eq!(elements[0], Value::from_i64(1));
        assert_eq!(elements[1], Value::build_text("two"));
        assert_eq!(elements[2], Value::from_i64(3));
    }
}
