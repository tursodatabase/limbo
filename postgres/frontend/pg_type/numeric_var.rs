//! The arbitrary-precision arithmetic that PostgreSQL's numeric.c does on a
//! `NumericVar`, for the functions of numeric that core does not have: square
//! root, exponential, logarithm and power. The code follows numeric.c (see
//! licenses/postgres-license.md); a division is always exact.

use crate::error::sqlstate_error;
use std::cmp::Ordering;
use turso_core::{Result, Value};
use turso_pg_parser::sqlstate::{
    SQLSTATE_DIVISION_BY_ZERO, SQLSTATE_INVALID_ARGUMENT_FOR_LOG,
    SQLSTATE_INVALID_ARGUMENT_FOR_POWER_FUNCTION, SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE,
};

pub(super) const NBASE: i32 = 10_000;
pub(super) const DEC_DIGITS: i32 = 4;
const MUL_GUARD_DIGITS: i32 = 2;
pub(super) const MAX_DISPLAY_SCALE: i32 = 1000;
pub(super) const MIN_DISPLAY_SCALE: i32 = 0;
pub(super) const MAX_RESULT_SCALE: i32 = 2000;
pub(super) const MIN_SIG_DIGITS: i32 = 16;
#[allow(clippy::approx_constant)]
pub(super) const LOG10_E: f64 = 0.434294481903252;
#[allow(clippy::approx_constant)]
const LOG10_2: f64 = 0.301029995663981;
const WEIGHT_MAX: i32 = i16::MAX as i32;
const DSCALE_MAX: i32 = 0x3FFF;

/// A finite numeric: `digits` are base-10000 digits, the first of them has
/// the weight `weight`, and `dscale` is the count of decimal digits after the
/// point that the value shows.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Var {
    pub negative: bool,
    pub weight: i32,
    pub dscale: i32,
    pub digits: Vec<i32>,
}

/// A numeric, which is also NaN or an infinity.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Num {
    NaN,
    PositiveInfinity,
    NegativeInfinity,
    Finite(Var),
}

pub(super) fn overflow_error() -> turso_core::LimboError {
    sqlstate_error(
        SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE,
        "value overflows numeric format",
        None,
    )
}

pub(super) fn division_by_zero() -> turso_core::LimboError {
    sqlstate_error(SQLSTATE_DIVISION_BY_ZERO, "division by zero", None)
}

fn log_of_zero() -> turso_core::LimboError {
    sqlstate_error(
        SQLSTATE_INVALID_ARGUMENT_FOR_LOG,
        "cannot take logarithm of zero",
        None,
    )
}

pub(super) fn log_of_negative() -> turso_core::LimboError {
    sqlstate_error(
        SQLSTATE_INVALID_ARGUMENT_FOR_LOG,
        "cannot take logarithm of a negative number",
        None,
    )
}

pub(super) fn square_root_of_negative() -> turso_core::LimboError {
    sqlstate_error(
        SQLSTATE_INVALID_ARGUMENT_FOR_POWER_FUNCTION,
        "cannot take square root of a negative number",
        None,
    )
}

pub(super) fn zero_to_a_negative_power() -> turso_core::LimboError {
    sqlstate_error(
        SQLSTATE_INVALID_ARGUMENT_FOR_POWER_FUNCTION,
        "zero raised to a negative power is undefined",
        None,
    )
}

fn complex_result() -> turso_core::LimboError {
    sqlstate_error(
        SQLSTATE_INVALID_ARGUMENT_FOR_POWER_FUNCTION,
        "a negative number raised to a non-integer power yields a complex result",
        None,
    )
}

impl Num {
    /// Reads a stored numeric, or an integer.
    pub(super) fn from_value(value: &Value) -> Result<Num> {
        match value {
            Value::Blob(blob) => {
                let text = turso_core::stored_numeric_text(blob.as_slice())?;
                Ok(Num::from_text(&text))
            }
            other => match other.as_int() {
                Some(integer) => Ok(Num::Finite(Var::from_i64(integer))),
                None => Err(turso_core::LimboError::InternalError(format!(
                    "a numeric function got {other}, which is not a numeric"
                ))),
            },
        }
    }

    /// The numeric that a text written by the OUTPUT of numeric stands for.
    pub(super) fn from_text(text: &str) -> Num {
        match text {
            "NaN" => return Num::NaN,
            "Infinity" => return Num::PositiveInfinity,
            "-Infinity" => return Num::NegativeInfinity,
            _ => {}
        }
        let (negative, text) = match text.strip_prefix('-') {
            Some(rest) => (true, rest),
            None => (false, text),
        };
        let (whole, fraction) = text.split_once('.').unwrap_or((text, ""));
        let dscale = fraction.len() as i32;
        let whole_padding = (DEC_DIGITS as usize - whole.len() % DEC_DIGITS as usize) % 4;
        let mut padded = "0".repeat(whole_padding);
        padded.push_str(whole);
        let whole_groups = padded.len() / DEC_DIGITS as usize;
        padded.push_str(fraction);
        while padded.len() % DEC_DIGITS as usize != 0 {
            padded.push('0');
        }
        let digits = padded
            .as_bytes()
            .chunks(DEC_DIGITS as usize)
            .map(|chunk| {
                chunk
                    .iter()
                    .fold(0, |value, digit| value * 10 + i32::from(digit - b'0'))
            })
            .collect();
        let mut var = Var {
            negative,
            weight: whole_groups as i32 - 1,
            dscale,
            digits,
        };
        var.strip();
        Num::Finite(var)
    }

    /// The stored form of the numeric, which fails when it does not fit the
    /// numeric format.
    pub(super) fn to_value(&self) -> Result<Value> {
        turso_core::stored_numeric_from_text(&self.to_text()?)
    }

    /// The text that the OUTPUT of numeric writes.
    pub(super) fn to_text(&self) -> Result<String> {
        Ok(match self {
            Num::NaN => "NaN".to_string(),
            Num::PositiveInfinity => "Infinity".to_string(),
            Num::NegativeInfinity => "-Infinity".to_string(),
            Num::Finite(var) => var.to_text()?,
        })
    }

    pub(super) fn is_nan(&self) -> bool {
        matches!(self, Num::NaN)
    }

    pub(super) fn is_special(&self) -> bool {
        !matches!(self, Num::Finite(_))
    }

    /// -1, 0 or 1 for a number below, at or above zero. NaN is above every
    /// number, as it sorts.
    pub(super) fn sign(&self) -> i32 {
        match self {
            Num::NegativeInfinity => -1,
            Num::PositiveInfinity | Num::NaN => 1,
            Num::Finite(var) => var.signum(),
        }
    }

    /// NaN equals itself and is greater than every other number.
    pub(super) fn compare(&self, other: &Num) -> Ordering {
        fn rank(number: &Num) -> i32 {
            match number {
                Num::NegativeInfinity => 0,
                Num::Finite(_) => 1,
                Num::PositiveInfinity => 2,
                Num::NaN => 3,
            }
        }
        match (self, other) {
            (Num::Finite(left), Num::Finite(right)) => left.cmp_var(right),
            _ => rank(self).cmp(&rank(other)),
        }
    }

    /// NaN is not integral and an infinity is.
    pub(super) fn is_integral(&self) -> bool {
        match self {
            Num::NaN => false,
            Num::PositiveInfinity | Num::NegativeInfinity => true,
            Num::Finite(var) => var.is_integral(),
        }
    }
}

impl Var {
    pub(super) fn zero() -> Var {
        Var {
            negative: false,
            weight: 0,
            dscale: 0,
            digits: Vec::new(),
        }
    }

    pub(super) fn one() -> Var {
        Var::from_i64(1)
    }

    fn zero_with_scale(dscale: i32) -> Var {
        Var {
            dscale,
            ..Var::zero()
        }
    }

    pub(super) fn from_i64(value: i64) -> Var {
        Var::from_i128(i128::from(value))
    }

    fn from_i128(value: i128) -> Var {
        let mut magnitude = value.unsigned_abs();
        let mut digits = Vec::new();
        while magnitude > 0 {
            digits.push((magnitude % NBASE as u128) as i32);
            magnitude /= NBASE as u128;
        }
        digits.reverse();
        Var {
            negative: value < 0,
            weight: digits.len() as i32 - 1,
            dscale: 0,
            digits,
        }
    }

    pub(super) fn is_zero(&self) -> bool {
        self.digits.is_empty()
    }

    pub(super) fn signum(&self) -> i32 {
        if self.digits.is_empty() {
            0
        } else if self.negative {
            -1
        } else {
            1
        }
    }

    pub(super) fn is_integral(&self) -> bool {
        self.digits.is_empty() || self.digits.len() as i32 <= self.weight + 1
    }

    /// The digits before the point are odd, for an integral value.
    pub(super) fn is_odd_integer(&self) -> bool {
        !self.digits.is_empty()
            && self.digits.len() as i32 == self.weight + 1
            && self.digits[self.digits.len() - 1] & 1 == 1
    }

    pub(super) fn with_sign(mut self, negative: bool) -> Var {
        self.negative = negative;
        self
    }

    pub(super) fn abs(&self) -> Var {
        self.clone().with_sign(false)
    }

    /// Removes the leading and trailing zero digits.
    fn strip(&mut self) {
        let leading = self.digits.iter().take_while(|digit| **digit == 0).count();
        self.digits.drain(..leading);
        self.weight -= leading as i32;
        while self.digits.last() == Some(&0) {
            self.digits.pop();
        }
        if self.digits.is_empty() {
            self.negative = false;
            self.weight = 0;
        }
    }

    /// The text of the value with its `dscale` digits after the point.
    fn to_text(&self) -> Result<String> {
        let mut digits = self.clone();
        digits.strip();
        if digits.weight > WEIGHT_MAX || digits.dscale > DSCALE_MAX {
            return Err(overflow_error());
        }
        let group = |index: i32| -> i32 {
            if index >= 0 && (index as usize) < digits.digits.len() {
                digits.digits[index as usize]
            } else {
                0
            }
        };
        let mut text = String::new();
        if digits.negative {
            text.push('-');
        }
        if digits.weight < 0 {
            text.push('0');
        } else {
            for index in 0..=digits.weight {
                if index == 0 {
                    text.push_str(&group(index).to_string());
                } else {
                    text.push_str(&format!("{:04}", group(index)));
                }
            }
        }
        if digits.dscale > 0 {
            text.push('.');
            let mut written = 0;
            let mut index = digits.weight + 1;
            while written < digits.dscale {
                let part = format!("{:04}", group(index));
                let take = (digits.dscale - written).min(DEC_DIGITS) as usize;
                text.push_str(&part[..take]);
                written += take as i32;
                index += 1;
            }
        }
        Ok(text)
    }

    pub(super) fn to_f64_no_overflow(&self) -> f64 {
        self.to_text()
            .ok()
            .and_then(|text| text.parse::<f64>().ok())
            .unwrap_or(0.0)
    }

    /// The value rounded to the nearest integer, when it fits.
    pub(super) fn to_i64(&self) -> Option<i64> {
        let mut rounded = self.clone();
        rounded.round_var(0);
        rounded.strip();
        if rounded.digits.is_empty() {
            return Some(0);
        }
        let weight = rounded.weight;
        let mut value: i64 = -i64::from(rounded.digits[0]);
        for index in 1..=weight {
            value = value.checked_mul(i64::from(NBASE))?;
            if let Some(digit) = rounded.digits.get(index as usize) {
                value = value.checked_sub(i64::from(*digit))?;
            }
        }
        if rounded.negative {
            Some(value)
        } else {
            value.checked_neg()
        }
    }

    pub(super) fn cmp_abs(&self, other: &Var) -> Ordering {
        let (mut left, mut right) = (0, 0);
        let (mut left_weight, mut right_weight) = (self.weight, other.weight);
        while left < self.digits.len() && self.digits[left] == 0 {
            left += 1;
            left_weight -= 1;
        }
        while right < other.digits.len() && other.digits[right] == 0 {
            right += 1;
            right_weight -= 1;
        }
        let left_digits = &self.digits[left..];
        let right_digits = &other.digits[right..];
        if left_digits.is_empty() {
            return if right_digits.is_empty() {
                Ordering::Equal
            } else {
                Ordering::Less
            };
        }
        if right_digits.is_empty() {
            return Ordering::Greater;
        }
        if left_weight != right_weight {
            return left_weight.cmp(&right_weight);
        }
        let length = left_digits.len().max(right_digits.len());
        for index in 0..length {
            let a = left_digits.get(index).copied().unwrap_or(0);
            let b = right_digits.get(index).copied().unwrap_or(0);
            if a != b {
                return a.cmp(&b);
            }
        }
        Ordering::Equal
    }

    pub(super) fn cmp_var(&self, other: &Var) -> Ordering {
        match (self.signum(), other.signum()) {
            (0, 0) => Ordering::Equal,
            (0, sign) => {
                if sign > 0 {
                    Ordering::Less
                } else {
                    Ordering::Greater
                }
            }
            (sign, 0) => {
                if sign > 0 {
                    Ordering::Greater
                } else {
                    Ordering::Less
                }
            }
            (left, right) if left > 0 && right > 0 => self.cmp_abs(other),
            (left, right) if left < 0 && right < 0 => other.cmp_abs(self),
            (left, _) => {
                if left > 0 {
                    Ordering::Greater
                } else {
                    Ordering::Less
                }
            }
        }
    }

    /// The sum, with the larger `dscale`.
    pub(super) fn add_var(&self, other: &Var) -> Var {
        let dscale = self.dscale.max(other.dscale);
        let mut result = if self.negative == other.negative {
            let mut sum = add_abs(self, other);
            sum.negative = self.negative;
            sum
        } else {
            match self.cmp_abs(other) {
                Ordering::Greater => {
                    let mut difference = sub_abs(self, other);
                    difference.negative = self.negative;
                    difference
                }
                Ordering::Less => {
                    let mut difference = sub_abs(other, self);
                    difference.negative = other.negative;
                    difference
                }
                Ordering::Equal => Var::zero(),
            }
        };
        result.dscale = dscale;
        result.strip();
        result
    }

    /// The difference, with the larger `dscale`.
    pub(super) fn sub_var(&self, other: &Var) -> Var {
        let mut negated = other.clone();
        negated.negative = !other.negative;
        self.add_var(&negated)
    }

    /// Rounds half away from zero to `rscale` digits after the point. A
    /// negative `rscale` rounds before the point.
    pub(super) fn round_var(&mut self, rscale: i32) {
        const ROUND_POWERS: [i32; 4] = [0, 1000, 100, 10];
        self.dscale = rscale;
        let mut di = (self.weight + 1) * DEC_DIGITS + rscale;
        if di < 0 {
            self.digits.clear();
            self.weight = 0;
            self.negative = false;
            return;
        }
        let mut ndigits = (di + DEC_DIGITS - 1) / DEC_DIGITS;
        di %= DEC_DIGITS;
        let length = self.digits.len() as i32;
        if ndigits < length || (ndigits == length && di > 0) {
            let mut carry = if di == 0 {
                i32::from(self.digits[ndigits as usize] >= NBASE / 2)
            } else {
                let pow10 = ROUND_POWERS[di as usize];
                ndigits -= 1;
                let extra = self.digits[ndigits as usize] % pow10;
                self.digits[ndigits as usize] -= extra;
                let mut carry = 0;
                if extra >= pow10 / 2 {
                    let rounded = pow10 + self.digits[ndigits as usize];
                    if rounded >= NBASE {
                        self.digits[ndigits as usize] = rounded - NBASE;
                        carry = 1;
                    } else {
                        self.digits[ndigits as usize] = rounded;
                    }
                }
                carry
            };
            self.digits
                .truncate((ndigits + i32::from(di != 0)) as usize);
            while carry > 0 {
                ndigits -= 1;
                if ndigits < 0 {
                    self.digits.insert(0, 1);
                    self.weight += 1;
                    break;
                }
                carry += self.digits[ndigits as usize];
                if carry >= NBASE {
                    self.digits[ndigits as usize] = carry - NBASE;
                    carry = 1;
                } else {
                    self.digits[ndigits as usize] = carry;
                    carry = 0;
                }
            }
        }
    }

    /// Truncates toward zero to `rscale` digits after the point.
    fn trunc_var(&mut self, rscale: i32) {
        const ROUND_POWERS: [i32; 4] = [0, 1000, 100, 10];
        self.dscale = rscale;
        let mut di = (self.weight + 1) * DEC_DIGITS + rscale;
        if di <= 0 {
            self.digits.clear();
            self.weight = 0;
            self.negative = false;
            return;
        }
        let ndigits = (di + DEC_DIGITS - 1) / DEC_DIGITS;
        if ndigits <= self.digits.len() as i32 {
            self.digits.truncate(ndigits as usize);
            di %= DEC_DIGITS;
            if di > 0 {
                let pow10 = ROUND_POWERS[di as usize];
                let last = ndigits as usize - 1;
                self.digits[last] -= self.digits[last] % pow10;
            }
        }
    }
}

fn digit_at(var: &Var, weight: i32) -> i32 {
    let index = var.weight - weight;
    if index >= 0 && (index as usize) < var.digits.len() {
        var.digits[index as usize]
    } else {
        0
    }
}

fn lowest_weight(var: &Var) -> i32 {
    var.weight - var.digits.len() as i32 + 1
}

/// The sum of the absolute values.
fn add_abs(left: &Var, right: &Var) -> Var {
    let top = left.weight.max(right.weight) + 1;
    let bottom = lowest_weight(left).min(lowest_weight(right));
    let mut digits = vec![0; (top - bottom + 1) as usize];
    let mut carry = 0;
    for weight in bottom..=top {
        let sum = digit_at(left, weight) + digit_at(right, weight) + carry;
        carry = sum / NBASE;
        digits[(top - weight) as usize] = sum % NBASE;
    }
    Var {
        negative: false,
        weight: top,
        dscale: 0,
        digits,
    }
}

/// The difference of the absolute values, for `|left| >= |right|`.
fn sub_abs(left: &Var, right: &Var) -> Var {
    let top = left.weight.max(right.weight);
    let bottom = lowest_weight(left).min(lowest_weight(right));
    let mut digits = vec![0; (top - bottom + 1) as usize];
    let mut borrow = 0;
    for weight in bottom..=top {
        let mut difference = digit_at(left, weight) - digit_at(right, weight) - borrow;
        if difference < 0 {
            difference += NBASE;
            borrow = 1;
        } else {
            borrow = 0;
        }
        digits[(top - weight) as usize] = difference;
    }
    Var {
        negative: false,
        weight: top,
        dscale: 0,
        digits,
    }
}

/// The product, rounded to `rscale` digits after the point. As in
/// PostgreSQL, the digits that are two base-10000 digits below `rscale` are
/// not computed.
pub(super) fn mul_var(left: &Var, right: &Var, rscale: i32) -> Var {
    let (var1, var2) = if left.digits.len() > right.digits.len() {
        (right, left)
    } else {
        (left, right)
    };
    let var1_digits = var1.digits.len() as i32;
    let var2_digits = var2.digits.len() as i32;
    if var1_digits == 0 {
        return Var::zero_with_scale(rscale);
    }
    let negative = var1.negative != var2.negative;
    let mut var1_pairs = (var1_digits + 1) / 2;
    let mut var2_pairs = (var2_digits + 1) / 2;
    let exact_digits = var1_digits + var2_digits;
    let mut res_pairs = exact_digits / 2 + 1;
    let pair_offset = res_pairs - var1_pairs - var2_pairs + 1;
    let res_weight = var1.weight + var2.weight + 1 + 2 * res_pairs
        - exact_digits
        - (var1_digits & 1)
        - (var2_digits & 1);
    let max_digits = res_weight + 1 + (rscale + DEC_DIGITS - 1) / DEC_DIGITS + MUL_GUARD_DIGITS;
    let max_pairs = max_digits / 2 + 1;
    res_pairs = res_pairs.min(max_pairs);
    if res_pairs <= pair_offset {
        return Var::zero_with_scale(rscale);
    }
    var1_pairs = var1_pairs.min(res_pairs - pair_offset);
    var2_pairs = var2_pairs.min(res_pairs - pair_offset);
    let pair_of = |var: &Var, index: i32| -> u128 {
        let at = (2 * index) as usize;
        let high = var.digits[at] as u128;
        let low = var.digits.get(at + 1).copied().unwrap_or(0) as u128;
        high * NBASE as u128 + low
    };
    let var2_pair_values: Vec<u128> = (0..var2_pairs).map(|index| pair_of(var2, index)).collect();
    let mut accumulator = vec![0u128; res_pairs as usize];
    for i1 in 0..var1_pairs {
        let var1_pair = pair_of(var1, i1);
        if var1_pair == 0 {
            continue;
        }
        let limit = var2_pairs.min(res_pairs - i1 - pair_offset);
        for i2 in 0..limit {
            accumulator[(i1 + pair_offset + i2) as usize] +=
                var1_pair * var2_pair_values[i2 as usize];
        }
    }
    let base_squared = (NBASE as u128) * (NBASE as u128);
    let mut digits = vec![0i32; (2 * res_pairs) as usize];
    let mut carry = 0u128;
    for index in (0..res_pairs as usize).rev() {
        let mut value = accumulator[index] + carry;
        if value >= base_squared {
            carry = value / base_squared;
            value -= carry * base_squared;
        } else {
            carry = 0;
        }
        digits[2 * index + 1] = (value % NBASE as u128) as i32;
        digits[2 * index] = (value / NBASE as u128) as i32;
    }
    assert_eq!(carry, 0, "the product fits its first digit pair");
    let mut result = Var {
        negative,
        weight: res_weight,
        dscale: 0,
        digits,
    };
    result.round_var(rscale);
    result.strip();
    result
}

/// The quotient with `rscale` digits after the point, rounded when `round`
/// is set and truncated otherwise.
pub(super) fn div_var(dividend: &Var, divisor: &Var, rscale: i32, round: bool) -> Result<Var> {
    if divisor.digits.is_empty() {
        return Err(division_by_zero());
    }
    if dividend.digits.is_empty() {
        return Ok(Var::zero_with_scale(rscale));
    }
    let weight = dividend.weight - divisor.weight;
    let quotient_len =
        (weight + 1 + (rscale + DEC_DIGITS - 1) / DEC_DIGITS).max(1) as usize + usize::from(round);
    let divisor_len = divisor.digits.len();
    let dividend_len = dividend.digits.len();

    let mut rest = vec![0i64; (quotient_len + divisor_len).max(dividend_len) + 1];
    for (cell, digit) in rest[1..].iter_mut().zip(&dividend.digits) {
        *cell = i64::from(*digit);
    }
    let mut by: Vec<i64> = std::iter::once(0)
        .chain(divisor.digits.iter().map(|digit| i64::from(*digit)))
        .collect();
    let mut quotient = vec![0i32; quotient_len];

    if divisor_len == 1 {
        let mut carry = 0;
        for (digit, cell) in quotient.iter_mut().zip(&rest[1..]) {
            carry = carry * i64::from(NBASE) + cell;
            *digit = (carry / by[1]) as i32;
            carry %= by[1];
        }
    } else {
        let base = i64::from(NBASE);
        if by[1] < base / 2 {
            let factor = base / (by[1] + 1);
            multiply_in_place(&mut by, factor);
            multiply_in_place(&mut rest[..=dividend_len], factor);
        }
        for position in 0..quotient_len {
            let next_two = rest[position] * base + rest[position + 1];
            if next_two == 0 {
                continue;
            }
            let mut estimate = if rest[position] == by[1] {
                base - 1
            } else {
                next_two / by[1]
            };
            let mut remainder = next_two - estimate * by[1];
            while remainder < base && by[2] * estimate > remainder * base + rest[position + 2] {
                estimate -= 1;
                remainder += by[1];
            }
            if estimate > 0 && !subtract_multiple(&mut rest[position..], &by, estimate) {
                estimate -= 1;
                add_back(&mut rest[position..], &by);
            }
            quotient[position] = estimate as i32;
        }
    }

    let mut result = Var {
        negative: dividend.negative != divisor.negative,
        weight,
        dscale: 0,
        digits: quotient,
    };
    if round {
        result.round_var(rscale);
    } else {
        result.trunc_var(rscale);
    }
    result.strip();
    Ok(result)
}

fn multiply_in_place(digits: &mut [i64], factor: i64) {
    let base = i64::from(NBASE);
    let mut carry = 0;
    for digit in digits.iter_mut().rev() {
        carry += *digit * factor;
        *digit = carry % base;
        carry /= base;
    }
    assert_eq!(carry, 0, "the first digit has room for the carry");
}

fn subtract_multiple(rest: &mut [i64], by: &[i64], factor: i64) -> bool {
    let base = i64::from(NBASE);
    let mut carry = 0;
    let mut borrow = 0;
    for (cell, digit) in rest[..by.len()].iter_mut().zip(by).rev() {
        carry += digit * factor;
        borrow += *cell - carry % base;
        carry /= base;
        *cell = borrow.rem_euclid(base);
        borrow = borrow.div_euclid(base);
    }
    assert_eq!(carry, 0, "the first divisor digit is zero");
    borrow == 0
}

fn add_back(rest: &mut [i64], by: &[i64]) {
    let base = i64::from(NBASE);
    let mut carry = 0;
    for (cell, digit) in rest[..by.len()].iter_mut().zip(by).rev() {
        carry += *cell + digit;
        *cell = carry % base;
        carry /= base;
    }
    assert_eq!(carry, 1, "the carry cancels the borrow of the subtraction");
}

/// The quotient of `var` by the integer `ival`.
fn div_var_int(var: &Var, ival: i64, rscale: i32, round: bool) -> Result<Var> {
    div_var(var, &Var::from_i64(ival), rscale, round)
}

/// The truncated integer quotient and the remainder.
fn div_mod_var(dividend: &Var, divisor: &Var) -> Result<(Var, Var)> {
    let mut quotient = div_var(dividend, divisor, 0, false)?;
    let mut remainder = dividend.sub_var(&mul_var(divisor, &quotient, divisor.dscale));
    let one = Var::one();
    while !remainder.is_zero() && remainder.negative != dividend.negative {
        if dividend.negative == divisor.negative {
            quotient = quotient.sub_var(&one);
            remainder = remainder.add_var(divisor);
        } else {
            quotient = quotient.add_var(&one);
            remainder = remainder.sub_var(divisor);
        }
    }
    while remainder.cmp_abs(divisor) != Ordering::Less {
        if dividend.negative == divisor.negative {
            quotient = quotient.add_var(&one);
            remainder = remainder.sub_var(divisor);
        } else {
            quotient = quotient.sub_var(&one);
            remainder = remainder.add_var(divisor);
        }
    }
    Ok((quotient, remainder))
}

/// The square root to `rscale` digits after the point, which may be negative.
pub(super) fn sqrt_var(arg: &Var, rscale: i32) -> Result<Var> {
    match arg.cmp_var(&Var::zero()) {
        Ordering::Equal => return Ok(Var::zero_with_scale(rscale)),
        Ordering::Less => return Err(square_root_of_negative()),
        Ordering::Greater => {}
    }
    let res_weight = if arg.weight >= 0 {
        arg.weight / 2
    } else {
        -((-arg.weight - 1) / 2 + 1)
    };
    let res_ndigits = if rscale + 1 >= 0 {
        res_weight + 1 + (rscale + DEC_DIGITS) / DEC_DIGITS
    } else {
        res_weight + 1 - (-rscale - 1) / DEC_DIGITS
    }
    .max(1);
    let mut src_ndigits = (arg.weight + 1 + (res_ndigits - res_weight - 1) * 2).max(1);

    let mut ndigits = Vec::new();
    loop {
        ndigits.push(src_ndigits);
        if src_ndigits <= 4 {
            break;
        }
        let mut blen = src_ndigits / 4;
        if blen * 4 == src_ndigits && arg.digits[0] < NBASE / 4 {
            blen -= 1;
        }
        src_ndigits -= 2 * blen;
    }
    let mut step = ndigits.len() as i32 - 1;

    let source = |index: i32| -> i128 {
        arg.digits
            .get(index as usize)
            .copied()
            .map_or(0, i128::from)
    };
    let mut src_idx = 0;
    let mut arg_value = i128::from(arg.digits[0]);
    src_idx += 1;
    while src_idx < src_ndigits {
        arg_value = arg_value * i128::from(NBASE) + source(src_idx);
        src_idx += 1;
    }
    let mut s = (arg_value as f64).sqrt() as i128;
    let mut r = arg_value - s * s;
    while r < 0 || r > 2 * s {
        s = (s + arg_value / s) / 2;
        r = arg_value - s * s;
    }
    step -= 1;

    while step >= 0 && ndigits[step as usize] <= 16 {
        let src_ndigits = ndigits[step as usize];
        let blen = (src_ndigits - src_idx) / 2;
        let (mut a0, mut a1, mut b) = (0i128, 0i128, 1i128);
        for _ in 0..blen {
            b *= i128::from(NBASE);
            a1 = a1 * i128::from(NBASE) + source(src_idx);
            src_idx += 1;
        }
        for _ in 0..blen {
            a0 = a0 * i128::from(NBASE) + source(src_idx);
            src_idx += 1;
        }
        let numer = r * b + a1;
        let denom = 2 * s;
        let q = numer / denom;
        let u = numer - q * denom;
        s = s * b + q;
        r = u * b + a0 - q * q;
        if r < 0 {
            r += s;
            s -= 1;
            r += s;
        }
        step -= 1;
    }

    let mut s_var = Var::from_i128(s);
    let mut r_var = Var::from_i128(r);
    while step >= 0 {
        let src_ndigits = ndigits[step as usize];
        let blen = (src_ndigits - src_idx) / 2;
        let chunk = |start: i32| -> Var {
            if (start as usize) < arg.digits.len() {
                let length = blen.min(arg.digits.len() as i32 - start);
                let mut var = Var {
                    negative: false,
                    weight: blen - 1,
                    dscale: 0,
                    digits: arg.digits[start as usize..(start + length) as usize].to_vec(),
                };
                var.strip();
                var
            } else {
                Var::zero()
            }
        };
        let a1_var = chunk(src_idx);
        src_idx += blen;
        let a0_var = chunk(src_idx);
        src_idx += blen;

        let mut numerator = r_var.clone();
        numerator.weight += blen;
        let numerator = numerator.add_var(&a1_var);
        let denominator = s_var.add_var(&s_var);
        let (q_var, mut u_var) = div_mod_var(&numerator, &denominator)?;

        s_var.weight += blen;
        s_var = s_var.add_var(&q_var);

        u_var.weight += blen;
        let u_var = u_var.add_var(&a0_var);
        let q_squared = mul_var(&q_var, &q_var, 0);
        if step > 0 {
            r_var = u_var.sub_var(&q_squared);
            if r_var.negative {
                r_var = r_var.add_var(&s_var);
                s_var = s_var.sub_var(&Var::one());
                r_var = r_var.add_var(&s_var);
            }
        } else if u_var.cmp_var(&q_squared) == Ordering::Less {
            s_var = s_var.sub_var(&Var::one());
        }
        step -= 1;
    }

    let mut result = s_var;
    result.weight = res_weight;
    result.negative = false;
    result.round_var(rscale);
    result.strip();
    Ok(result)
}

/// `e` to the power `arg`, to `rscale` digits after the point.
pub(super) fn exp_var(arg: &Var, rscale: i32) -> Result<Var> {
    let mut x = arg.clone();
    let mut val = x.to_f64_no_overflow();
    if val.abs() >= f64::from(MAX_RESULT_SCALE) * 3.0 {
        if val > 0.0 {
            return Err(overflow_error());
        }
        return Ok(Var::zero_with_scale(rscale));
    }
    let dweight = (val * LOG10_E) as i32;
    let ndiv2;
    if val.abs() > 0.01 {
        let mut count = 1;
        val /= 2.0;
        while val.abs() > 0.01 {
            count += 1;
            val /= 2.0;
        }
        ndiv2 = count;
        let local_rscale = x.dscale + ndiv2;
        x = div_var_int(&x, 1 << ndiv2, local_rscale, true)?;
    } else {
        ndiv2 = 0;
    }
    let mut sig_digits = 1 + dweight + rscale + (f64::from(ndiv2) * LOG10_2) as i32;
    sig_digits = sig_digits.max(0) + 8;
    let local_rscale = sig_digits - 1;

    let mut result = Var::one().add_var(&x);
    let mut elem = mul_var(&x, &x, local_rscale);
    let mut ni = 2;
    elem = div_var_int(&elem, ni, local_rscale, true)?;
    while !elem.digits.is_empty() {
        result = result.add_var(&elem);
        elem = mul_var(&elem, &x, local_rscale);
        ni += 1;
        elem = div_var_int(&elem, ni, local_rscale, true)?;
    }
    for _ in 0..ndiv2 {
        let local_rscale = (sig_digits - result.weight * 2 * DEC_DIGITS).max(MIN_DISPLAY_SCALE);
        result = mul_var(&result, &result, local_rscale);
    }
    result.round_var(rscale);
    Ok(result)
}

/// About the decimal weight of the leading digit of the natural logarithm of `var`.
pub(super) fn estimate_ln_dweight(var: &Var) -> i32 {
    if var.negative {
        return 0;
    }
    let zero_point_nine = Var {
        negative: false,
        weight: -1,
        dscale: 1,
        digits: vec![9000],
    };
    let one_point_one = Var {
        negative: false,
        weight: 0,
        dscale: 1,
        digits: vec![1, 1000],
    };
    if var.cmp_var(&zero_point_nine) != Ordering::Less
        && var.cmp_var(&one_point_one) != Ordering::Greater
    {
        let x = var.sub_var(&Var::one());
        if let Some(first) = x.digits.first() {
            x.weight * DEC_DIGITS + f64::from(*first).log10() as i32
        } else {
            0
        }
    } else if !var.digits.is_empty() {
        let mut digits = var.digits[0];
        let mut dweight = var.weight * DEC_DIGITS;
        if var.digits.len() > 1 {
            digits = digits * NBASE + var.digits[1];
            dweight -= DEC_DIGITS;
        }
        let ln_var = f64::from(digits).ln() + f64::from(dweight) * std::f64::consts::LN_10;
        ln_var.abs().log10() as i32
    } else {
        0
    }
}

/// The natural logarithm of `arg`, to `rscale` digits after the point.
pub(super) fn ln_var(arg: &Var, rscale: i32) -> Result<Var> {
    match arg.cmp_var(&Var::zero()) {
        Ordering::Equal => return Err(log_of_zero()),
        Ordering::Less => return Err(log_of_negative()),
        Ordering::Greater => {}
    }
    let zero_point_nine = Var {
        negative: false,
        weight: -1,
        dscale: 1,
        digits: vec![9000],
    };
    let one_point_one = Var {
        negative: false,
        weight: 0,
        dscale: 1,
        digits: vec![1, 1000],
    };
    let two = Var::from_i64(2);
    let mut x = arg.clone();
    let mut fact = two.clone();
    let mut nsqrt = 0;
    while x.cmp_var(&zero_point_nine) != Ordering::Greater {
        let local_rscale = rscale - x.weight * DEC_DIGITS / 2 + 8;
        x = sqrt_var(&x, local_rscale)?;
        fact = mul_var(&fact, &two, 0);
        nsqrt += 1;
    }
    while x.cmp_var(&one_point_one) != Ordering::Less {
        let local_rscale = rscale - x.weight * DEC_DIGITS / 2 + 8;
        x = sqrt_var(&x, local_rscale)?;
        fact = mul_var(&fact, &two, 0);
        nsqrt += 1;
    }
    let local_rscale = rscale + (f64::from(nsqrt + 1) * LOG10_2) as i32 + 8;
    let numerator = x.sub_var(&Var::one());
    let denominator = x.add_var(&Var::one());
    let mut result = div_var(&numerator, &denominator, local_rscale, true)?;
    let mut xx = result.clone();
    let x = mul_var(&result, &result, local_rscale);
    let mut ni = 1;
    loop {
        ni += 2;
        xx = mul_var(&xx, &x, local_rscale);
        let elem = div_var_int(&xx, ni, local_rscale, true)?;
        if elem.digits.is_empty() {
            break;
        }
        result = result.add_var(&elem);
        if elem.weight < result.weight - local_rscale * 2 / DEC_DIGITS {
            break;
        }
    }
    Ok(mul_var(&result, &fact, rscale))
}

/// The logarithm of `num` in base `base`, with a scale that the function chooses.
pub(super) fn log_var(base: &Var, num: &Var) -> Result<Var> {
    let ln_base_dweight = estimate_ln_dweight(base);
    let ln_num_dweight = estimate_ln_dweight(num);
    let result_dweight = ln_num_dweight - ln_base_dweight;
    let rscale = (MIN_SIG_DIGITS - result_dweight)
        .max(base.dscale)
        .max(num.dscale)
        .clamp(MIN_DISPLAY_SCALE, MAX_DISPLAY_SCALE);
    let ln_base_rscale = (rscale + result_dweight - ln_base_dweight + 8).max(MIN_DISPLAY_SCALE);
    let ln_num_rscale = (rscale + result_dweight - ln_num_dweight + 8).max(MIN_DISPLAY_SCALE);
    let ln_base = ln_var(base, ln_base_rscale)?;
    let ln_num = ln_var(num, ln_num_rscale)?;
    div_var(&ln_num, &ln_base, rscale, true)
}

/// `base` to the power `exp`, with a scale that the function chooses.
pub(super) fn power_var(base: &Var, exp: &Var) -> Result<Var> {
    if exp.is_integral() {
        if let Some(value) = exp.to_i64() {
            if let Ok(value) = i32::try_from(value) {
                return power_var_int(base, value, exp.dscale);
            }
        }
    }
    if base.is_zero() {
        return Ok(Var::zero_with_scale(MIN_SIG_DIGITS));
    }
    let mut base = base.clone();
    let result_negative;
    if base.negative {
        if !exp.is_integral() {
            return Err(complex_result());
        }
        result_negative = exp.is_odd_integer();
        base.negative = false;
    } else {
        result_negative = false;
    }
    let ln_dweight = estimate_ln_dweight(&base);
    let mut local_rscale = (8 - ln_dweight).max(MIN_DISPLAY_SCALE);
    let ln_base = ln_var(&base, local_rscale)?;
    let ln_num = mul_var(&ln_base, exp, local_rscale);
    let mut val = ln_num.to_f64_no_overflow();
    if val.abs() > f64::from(MAX_RESULT_SCALE) * 3.01 {
        if val > 0.0 {
            return Err(overflow_error());
        }
        return Ok(Var::zero_with_scale(MAX_DISPLAY_SCALE));
    }
    val *= LOG10_E;
    let rscale = (MIN_SIG_DIGITS - val as i32)
        .max(base.dscale)
        .max(exp.dscale)
        .clamp(MIN_DISPLAY_SCALE, MAX_DISPLAY_SCALE);
    let sig_digits = (rscale + val as i32).max(0);
    local_rscale = (sig_digits - ln_dweight + 8).max(MIN_DISPLAY_SCALE);
    let ln_base = ln_var(&base, local_rscale)?;
    let ln_num = mul_var(&ln_base, exp, local_rscale);
    let mut result = exp_var(&ln_num, rscale)?;
    if result_negative && !result.digits.is_empty() {
        result.negative = true;
    }
    Ok(result)
}

/// `base` to the integer power `exp`.
fn power_var_int(base: &Var, exp: i32, exp_dscale: i32) -> Result<Var> {
    let f = if !base.digits.is_empty() {
        let mut f = f64::from(base.digits[0]);
        let mut p = base.weight * DEC_DIGITS;
        let mut index = 1;
        while index < base.digits.len() && (index as i32) * DEC_DIGITS < 16 {
            f = f * f64::from(NBASE) + f64::from(base.digits[index]);
            p -= DEC_DIGITS;
            index += 1;
        }
        f64::from(exp) * (f.log10() + f64::from(p))
    } else {
        0.0
    };
    if f > f64::from((WEIGHT_MAX + 1) * DEC_DIGITS) {
        return Err(overflow_error());
    }
    if f + 1.0 < -f64::from(MAX_DISPLAY_SCALE) {
        return Ok(Var::zero_with_scale(MAX_DISPLAY_SCALE));
    }
    let rscale = (MIN_SIG_DIGITS - f as i32)
        .max(base.dscale)
        .max(exp_dscale)
        .clamp(MIN_DISPLAY_SCALE, MAX_DISPLAY_SCALE);
    match exp {
        0 => {
            let mut one = Var::one();
            one.dscale = rscale;
            return Ok(one);
        }
        1 => {
            let mut result = base.clone();
            result.round_var(rscale);
            return Ok(result);
        }
        -1 => return div_var(&Var::one(), base, rscale, true),
        2 => return Ok(mul_var(base, base, rscale)),
        _ => {}
    }
    if base.digits.is_empty() {
        if exp < 0 {
            return Err(division_by_zero());
        }
        return Ok(Var::zero_with_scale(rscale));
    }
    let mut sig_digits = 1 + rscale + f as i32;
    sig_digits += f64::from(exp).abs().ln() as i32 + 8;
    let mut negative = exp < 0;
    let mut mask = exp.unsigned_abs();
    let mut base_prod = base.clone();
    let mut result = if mask & 1 == 1 {
        base.clone()
    } else {
        Var::one()
    };
    loop {
        mask >>= 1;
        if mask == 0 {
            break;
        }
        let mut local_rscale = sig_digits - 2 * base_prod.weight * DEC_DIGITS;
        local_rscale = local_rscale.min(2 * base_prod.dscale);
        local_rscale = local_rscale.max(MIN_DISPLAY_SCALE);
        base_prod = mul_var(&base_prod, &base_prod, local_rscale);
        if mask & 1 == 1 {
            let mut local_rscale = sig_digits - (base_prod.weight + result.weight) * DEC_DIGITS;
            local_rscale = local_rscale.min(base_prod.dscale + result.dscale);
            local_rscale = local_rscale.max(MIN_DISPLAY_SCALE);
            result = mul_var(&base_prod, &result, local_rscale);
        }
        if base_prod.weight > WEIGHT_MAX || result.weight > WEIGHT_MAX {
            if !negative {
                return Err(overflow_error());
            }
            result = Var::zero();
            negative = false;
            break;
        }
    }
    if negative {
        div_var(&Var::one(), &result, rscale, true)
    } else {
        result.round_var(rscale);
        Ok(result)
    }
}
