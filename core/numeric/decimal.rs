mod order;
mod value;

use bigdecimal::{BigDecimal, Zero};
use num_bigint::{BigInt, Sign};

pub use order::{numeric_check_stored, numeric_compare, numeric_compare_operands, numeric_hash};
pub use value::Decimal;

use crate::{LimboError, Numeric, Value, ValueBlob};

const MAX_SCALE_MAGNITUDE: i64 = 1_000_000;

/// PostgreSQL's limits on a numeric value: the most digits it may have before
/// the decimal point, and after it.
const MAX_INTEGER_DIGITS: i64 = 131_072;
pub(crate) const MAX_FRACTION_DIGITS: i64 = 16_383;

/// The text of the numeric that `text` reads as, such as `0.002` for `2e-3`.
pub fn format_numeric_text(text: &str) -> crate::Result<String> {
    text.parse::<Decimal>().map(|value| value.to_string())
}

/// The numeric value of `val`: an integer, a real, or text such as `1.5` or
/// `1e5`. Every numeric function reads its arguments with this, so they all
/// accept the same values within the same limits. A blob is not a number, even
/// one that holds a stored numeric: `n + x` with a blob in `x` is an error.
pub fn numeric_from_value(val: &Value) -> crate::Result<BigDecimal> {
    match val {
        Value::Numeric(Numeric::Integer(i)) => Ok(BigDecimal::from(*i)),
        Value::Numeric(Numeric::Float(f)) => numeric_from_text(&f.to_string()),
        Value::Text(t) => numeric_from_text(t.as_str()),
        Value::Blob(_) => Err(LimboError::Constraint(
            "invalid input syntax for type numeric: a blob is not a number".to_string(),
        )),
        _ => Err(LimboError::InvalidTextRepresentation(val.to_string())),
    }
}

/// The numeric value of decimal text, such as `1.5` or `1e5`, within the
/// limits of PostgreSQL.
fn numeric_from_text(text: &str) -> crate::Result<BigDecimal> {
    let value = parse_numeric(text)?;
    check_numeric_limits(&value)?;
    // `0e5` parses as zero with scale -5. Zero has no digits, so its exponent
    // is dropped, as PostgreSQL does.
    if value.is_zero() && value.fractional_digit_count() < 0 {
        return Ok(value.with_scale(0));
    }
    Ok(value)
}

fn parse_numeric(text: &str) -> crate::Result<BigDecimal> {
    use std::str::FromStr;
    // Parsing takes time quadratic in the number of digits, so text longer
    // than any value within the limits is refused before it is parsed. The
    // allowance covers a sign, a decimal point and an exponent.
    const MAX_TEXT_LEN: usize = (MAX_INTEGER_DIGITS + MAX_FRACTION_DIGITS) as usize + 32;
    // PostgreSQL skips the whitespace C's isspace() matches around a number.
    let number = text.trim_matches([' ', '\t', '\n', '\r', '\x0b', '\x0c']);
    // Leading zeros are not digits of the value, so they do not count.
    let (sign, unsigned) = match number.strip_prefix(['-', '+']) {
        Some(unsigned) => (&number[..1], unsigned),
        None => ("", number),
    };
    let significant = unsigned.trim_start_matches('0');
    if significant.len() > MAX_TEXT_LEN {
        return Err(numeric_overflow());
    }
    // Keep one zero when the text had any, so `0`, `-0.5` and `00e3` stay
    // valid and `-` and `e3` stay invalid.
    let had_zeros = significant.len() < unsigned.len();
    let number = if had_zeros && !significant.starts_with(|c: char| c.is_ascii_digit()) {
        format!("{sign}0{significant}")
    } else {
        format!("{sign}{significant}")
    };
    BigDecimal::from_str(&number)
        .map_err(|_| LimboError::InvalidTextRepresentation(text.to_string()))
}

/// An error when `value` has more digits than PostgreSQL allows. Text such as
/// `1e100000000` parses into a small value, but rounding it or adding to it
/// writes out all hundred million digits.
pub fn check_numeric_limits(value: &BigDecimal) -> crate::Result<()> {
    // A scale can be any i64, so the digit counts are computed in i128.
    let fraction_digits = i128::from(value.fractional_digit_count());
    let integer_digits = if value.is_zero() {
        0
    } else {
        i128::from(value.digits()) - fraction_digits
    };
    if integer_digits > i128::from(MAX_INTEGER_DIGITS)
        || fraction_digits > i128::from(MAX_FRACTION_DIGITS)
    {
        return Err(numeric_overflow());
    }
    Ok(())
}

fn numeric_overflow() -> LimboError {
    LimboError::NumberOutOfRange("value overflows numeric format".to_string())
}

/// The stored form of `val`.
pub fn bigdecimal_to_blob(val: &BigDecimal) -> crate::Result<ValueBlob> {
    Ok(format_numeric(val).parse::<Decimal>()?.to_blob())
}

/// The value of a stored numeric. NaN and the infinities are not read yet.
pub fn blob_to_bigdecimal(blob: &[u8]) -> crate::Result<BigDecimal> {
    use std::str::FromStr;
    let text = Decimal::from_blob(blob)?.to_string();
    BigDecimal::from_str(&text).map_err(|_| LimboError::InvalidTextRepresentation(text))
}

/// Format a BigDecimal as a string, preserving trailing zeros for the scale.
/// BigDecimal::to_string() may drop trailing zeros, but we want "1.10" to
/// remain "1.10" and "0.00" to remain "0.00" for a value stored with scale=2.
pub fn format_numeric(bd: &BigDecimal) -> String {
    let (bigint, scale) = bd.as_bigint_and_exponent();
    if scale <= 0 {
        // No decimal places: just print the integer (possibly scaled up)
        if scale == 0 {
            return bigint.to_string();
        }
        // Negative scale means multiply by 10^(-scale).
        // Cap to MAX_SCALE_MAGNITUDE (validated on read) to avoid runaway allocation.
        let neg_scale = scale.unsigned_abs().min(MAX_SCALE_MAGNITUDE as u64) as u32;
        let factor = num_bigint::BigInt::from(10).pow(neg_scale);
        return (bigint * factor).to_string();
    }
    let scale = scale as usize;
    let is_negative = bigint.sign() == Sign::Minus;
    let digits = bigint.magnitude().to_string();
    let digits_len = digits.len();

    let (integer_part, frac_part) = if digits_len > scale {
        let split = digits_len - scale;
        (&digits[..split], digits[split..].to_string())
    } else {
        let zeros = "0".repeat(scale - digits_len);
        ("0", format!("{zeros}{digits}"))
    };

    if is_negative {
        format!("-{integer_part}.{frac_part}")
    } else {
        format!("{integer_part}.{frac_part}")
    }
}

/// Validate that a BigDecimal fits within the given precision and scale.
/// Precision = total number of significant digits.
/// Scale = number of digits after the decimal point.
pub fn validate_precision_scale(
    val: &BigDecimal,
    precision: i64,
    scale: i64,
) -> crate::Result<BigDecimal> {
    use bigdecimal::Zero;

    if precision <= 0 {
        return Err(LimboError::Constraint(format!(
            "numeric precision must be positive, got {precision}"
        )));
    }
    if scale < 0 {
        return Err(LimboError::Constraint(format!(
            "numeric scale must be non-negative, got {scale}"
        )));
    }
    if scale > precision {
        return Err(LimboError::Constraint(format!(
            "numeric scale ({scale}) must not exceed precision ({precision})"
        )));
    }

    if val.is_zero() {
        return Ok(BigDecimal::new(BigInt::from(0), scale));
    }

    // Round to the requested scale, half away from zero like PostgreSQL
    // (0.015 -> 0.02, -0.015 -> -0.02). Rounding up can add a digit
    // (9.999 -> 10.00), so check the precision afterwards.
    let rounded = val.with_scale_round(scale, bigdecimal::RoundingMode::HalfUp);

    // Count total significant digits (excluding leading zeros)
    let (bigint, _) = rounded.as_bigint_and_exponent();
    let abs_str = bigint.magnitude().to_string();
    let total_digits = abs_str.len() as i64;

    if total_digits > precision {
        return Err(LimboError::NumberOutOfRange(format!(
            "numeric value out of range: precision {precision}, scale {scale}"
        )));
    }

    Ok(rounded)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    #[test]
    fn test_validate_precision_scale_ok() {
        let val = BigDecimal::from_str("123.45").unwrap();
        let result = validate_precision_scale(&val, 5, 2);
        assert!(result.is_ok());
    }

    #[test]
    fn test_validate_precision_scale_overflow() {
        let val = BigDecimal::from_str("12345.67").unwrap();
        let result = validate_precision_scale(&val, 5, 2);
        assert!(result.is_err());
    }

    // ================================================================
    // Property-based fuzz tests (quickcheck)
    // ================================================================

    use quickcheck::{Arbitrary, Gen};
    use quickcheck_macros::quickcheck;

    /// Newtype for generating arbitrary BigDecimal values via quickcheck.
    #[derive(Debug, Clone)]
    struct ArbDecimal(BigDecimal);

    impl Arbitrary for ArbDecimal {
        fn arbitrary(g: &mut Gen) -> Self {
            let mantissa = i64::arbitrary(g);
            // Scale in [-100, 100] — covers negative scale (large integers),
            // zero scale (plain integers), and positive scale (decimals).
            let scale = (i64::arbitrary(g) % 101).abs();
            let sign_flip = bool::arbitrary(g);
            let s = if sign_flip { -scale } else { scale };
            ArbDecimal(BigDecimal::new(BigInt::from(mantissa), s))
        }
    }

    /// Newtype for generating valid (precision, scale) pairs.
    #[derive(Debug, Clone)]
    struct ArbPrecisionScale {
        precision: i64,
        scale: i64,
    }

    impl Arbitrary for ArbPrecisionScale {
        fn arbitrary(g: &mut Gen) -> Self {
            let precision = (u8::arbitrary(g) % 38) as i64 + 1; // 1..=38
            let scale = (u8::arbitrary(g) as i64) % (precision + 1); // 0..=precision
            ArbPrecisionScale { precision, scale }
        }
    }

    // P2: format_numeric parse roundtrip — for non-negative scale,
    // parsing the formatted string should produce a numerically equal value.
    #[quickcheck]
    fn prop_format_parse_roundtrip(arb: ArbDecimal) -> bool {
        let (_, scale) = arb.0.as_bigint_and_exponent();
        if scale < 0 {
            return true; // skip negative scale — format_numeric expands it
        }
        let formatted = format_numeric(&arb.0);
        let parsed = BigDecimal::from_str(&formatted).unwrap();
        // Numerically equal (may differ in internal scale representation)
        parsed == arb.0
    }

    // P3: validate_precision_scale idempotence — applying it twice gives same result.
    #[quickcheck]
    fn prop_validate_idempotent(arb: ArbDecimal, ps: ArbPrecisionScale) -> bool {
        let first = validate_precision_scale(&arb.0, ps.precision, ps.scale);
        match first {
            Ok(y) => {
                let second = validate_precision_scale(&y, ps.precision, ps.scale).unwrap();
                second == y
            }
            Err(_) => true, // rejection is fine
        }
    }

    // P4: validate_precision_scale bounds — result fits within declared precision/scale.
    #[quickcheck]
    fn prop_validate_respects_bounds(arb: ArbDecimal, ps: ArbPrecisionScale) -> bool {
        match validate_precision_scale(&arb.0, ps.precision, ps.scale) {
            Ok(y) => {
                let (bigint, result_scale) = y.as_bigint_and_exponent();
                // Scale must match requested scale
                if result_scale != ps.scale {
                    return false;
                }
                // Digit count must be <= precision
                let digits = bigint.magnitude().to_string();
                let digit_count = if digits == "0" {
                    0
                } else {
                    digits.len() as i64
                };
                digit_count <= ps.precision
            }
            Err(_) => true,
        }
    }

    // P6: format_numeric never panics.
    #[quickcheck]
    fn prop_format_no_panic(arb: ArbDecimal) -> bool {
        let _ = format_numeric(&arb.0);
        true
    }
}
