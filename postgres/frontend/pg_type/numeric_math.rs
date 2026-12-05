//! The functions of numeric in numeric.c that core does not have: `sqrt`,
//! `exp`, `ln`, `log`, `log10`, `power`, `scale`, `min_scale`, `trim_scale`,
//! `factorial` and `width_bucket`.

use super::numeric_var::{
    div_var, estimate_ln_dweight, exp_var, ln_var, log_of_negative, log_var, mul_var,
    overflow_error, power_var, sqrt_var, square_root_of_negative, zero_to_a_negative_power, Num,
    Var, DEC_DIGITS, LOG10_E, MAX_DISPLAY_SCALE, MAX_RESULT_SCALE, MIN_DISPLAY_SCALE,
    MIN_SIG_DIGITS,
};
use crate::error::sqlstate_error;
use std::cmp::Ordering;
use turso_core::{Result, Value};
use turso_pg_parser::sqlstate::{
    SQLSTATE_INVALID_ARGUMENT_FOR_LOG, SQLSTATE_INVALID_ARGUMENT_FOR_POWER_FUNCTION,
    SQLSTATE_INVALID_ARGUMENT_FOR_WIDTH_BUCKET_FUNCTION, SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE,
};

fn log_of_zero() -> turso_core::LimboError {
    sqlstate_error(
        SQLSTATE_INVALID_ARGUMENT_FOR_LOG,
        "cannot take logarithm of zero",
        None,
    )
}

pub(super) fn numeric_sqrt(num: &Num) -> Result<Num> {
    let arg = match num {
        Num::NegativeInfinity => return Err(square_root_of_negative()),
        Num::NaN | Num::PositiveInfinity => return Ok(num.clone()),
        Num::Finite(arg) => arg,
    };
    let sweight = arg.weight * DEC_DIGITS / 2 + 1;
    let rscale = (MIN_SIG_DIGITS - sweight)
        .max(arg.dscale)
        .clamp(MIN_DISPLAY_SCALE, MAX_DISPLAY_SCALE);
    Ok(Num::Finite(sqrt_var(arg, rscale)?))
}

pub(super) fn numeric_exp(num: &Num) -> Result<Num> {
    let arg = match num {
        Num::NegativeInfinity => return Ok(Num::Finite(Var::zero())),
        Num::NaN | Num::PositiveInfinity => return Ok(num.clone()),
        Num::Finite(arg) => arg,
    };
    let mut val = arg.to_f64_no_overflow();
    val *= LOG10_E;
    val = val.clamp(-f64::from(MAX_RESULT_SCALE), f64::from(MAX_RESULT_SCALE));
    let rscale = (MIN_SIG_DIGITS - val as i32)
        .max(arg.dscale)
        .clamp(MIN_DISPLAY_SCALE, MAX_DISPLAY_SCALE);
    Ok(Num::Finite(exp_var(arg, rscale)?))
}

pub(super) fn numeric_ln(num: &Num) -> Result<Num> {
    let arg = match num {
        Num::NegativeInfinity => return Err(log_of_negative()),
        Num::NaN | Num::PositiveInfinity => return Ok(num.clone()),
        Num::Finite(arg) => arg,
    };
    let ln_dweight = estimate_ln_dweight(arg);
    let rscale = (MIN_SIG_DIGITS - ln_dweight)
        .max(arg.dscale)
        .clamp(MIN_DISPLAY_SCALE, MAX_DISPLAY_SCALE);
    Ok(Num::Finite(ln_var(arg, rscale)?))
}

/// The logarithm of `num2` in the base `num1`.
pub(super) fn numeric_log(num1: &Num, num2: &Num) -> Result<Num> {
    if num1.is_special() || num2.is_special() {
        if num1.is_nan() || num2.is_nan() {
            return Ok(Num::NaN);
        }
        let (sign1, sign2) = (num1.sign(), num2.sign());
        if sign1 < 0 || sign2 < 0 {
            return Err(log_of_negative());
        }
        if sign1 == 0 || sign2 == 0 {
            return Err(log_of_zero());
        }
        if *num1 == Num::PositiveInfinity {
            if *num2 == Num::PositiveInfinity {
                return Ok(Num::NaN);
            }
            return Ok(Num::Finite(Var::zero()));
        }
        return Ok(Num::PositiveInfinity);
    }
    let (Num::Finite(base), Num::Finite(arg)) = (num1, num2) else {
        unreachable!("both numbers are finite here");
    };
    Ok(Num::Finite(log_var(base, arg)?))
}

/// `log10(numeric)` and `log(numeric)`, which PostgreSQL defines as `log(10, x)`.
pub(super) fn numeric_log10(num: &Num) -> Result<Num> {
    numeric_log(&Num::Finite(Var::from_i64(10)), num)
}

pub(super) fn numeric_power(num1: &Num, num2: &Num) -> Result<Num> {
    let one = Var::one();
    if num1.is_special() || num2.is_special() {
        if num1.is_nan() {
            if let Num::Finite(exp) = num2 {
                if exp.is_zero() {
                    return Ok(Num::Finite(one));
                }
            }
            return Ok(Num::NaN);
        }
        if num2.is_nan() {
            if let Num::Finite(base) = num1 {
                if base.cmp_var(&one) == Ordering::Equal {
                    return Ok(Num::Finite(one));
                }
            }
            return Ok(Num::NaN);
        }
        let (sign1, sign2) = (num1.sign(), num2.sign());
        if sign1 == 0 && sign2 < 0 {
            return Err(zero_to_a_negative_power());
        }
        if sign1 < 0 && !num2.is_integral() {
            return Err(sqlstate_error(
                SQLSTATE_INVALID_ARGUMENT_FOR_POWER_FUNCTION,
                "a negative number raised to a non-integer power yields a complex result",
                None,
            ));
        }
        if let Num::Finite(base) = num1 {
            if base.cmp_var(&one) == Ordering::Equal {
                return Ok(Num::Finite(one));
            }
        }
        if sign2 == 0 {
            return Ok(Num::Finite(one));
        }
        if sign1 == 0 && sign2 > 0 {
            return Ok(Num::Finite(Var::zero()));
        }
        if matches!(num2, Num::PositiveInfinity | Num::NegativeInfinity) {
            let abs_x_gt_one = match num1 {
                Num::Finite(base) => {
                    if base.cmp_var(&Var::from_i64(-1)) == Ordering::Equal {
                        return Ok(Num::Finite(one));
                    }
                    base.abs().cmp_var(&one) == Ordering::Greater
                }
                _ => true,
            };
            return Ok(if abs_x_gt_one == (sign2 > 0) {
                Num::PositiveInfinity
            } else {
                Num::Finite(Var::zero())
            });
        }
        if *num1 == Num::PositiveInfinity {
            return Ok(if sign2 > 0 {
                Num::PositiveInfinity
            } else {
                Num::Finite(Var::zero())
            });
        }
        if sign2 < 0 {
            return Ok(Num::Finite(Var::zero()));
        }
        let Num::Finite(exp) = num2 else {
            unreachable!("the exponent is finite here");
        };
        return Ok(if exp.is_odd_integer() {
            Num::NegativeInfinity
        } else {
            Num::PositiveInfinity
        });
    }
    if num1.sign() == 0 && num2.sign() < 0 {
        return Err(zero_to_a_negative_power());
    }
    let (Num::Finite(base), Num::Finite(exp)) = (num1, num2) else {
        unreachable!("both numbers are finite here");
    };
    Ok(Num::Finite(power_var(base, exp)?))
}

/// The count of digits after the point, NULL for NaN and the infinities.
pub(super) fn numeric_scale(num: &Num) -> Option<i64> {
    match num {
        Num::Finite(var) => Some(i64::from(var.dscale)),
        _ => None,
    }
}

/// The least scale that shows the value without loss.
fn min_scale_of(var: &Var) -> i32 {
    let Some(last) = var.digits.iter().rposition(|digit| *digit != 0) else {
        return 0;
    };
    let mut min_scale = (last as i32 - var.weight) * DEC_DIGITS;
    if min_scale <= 0 {
        return 0;
    }
    let mut last_digit = var.digits[last];
    while last_digit % 10 == 0 {
        min_scale -= 1;
        last_digit /= 10;
    }
    min_scale
}

pub(super) fn numeric_min_scale(num: &Num) -> Option<i64> {
    match num {
        Num::Finite(var) => Some(i64::from(min_scale_of(var))),
        _ => None,
    }
}

pub(super) fn numeric_trim_scale(num: &Num) -> Num {
    match num {
        Num::Finite(var) => {
            let mut trimmed = var.clone();
            trimmed.dscale = min_scale_of(var);
            Num::Finite(trimmed)
        }
        special => special.clone(),
    }
}

/// The factorial of `num`.
pub(super) fn numeric_fac(num: i64) -> Result<Num> {
    if num < 0 {
        return Err(sqlstate_error(
            SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE,
            "factorial of a negative number is undefined",
            None,
        ));
    }
    if num <= 1 {
        return Ok(Num::Finite(Var::one()));
    }
    if num > 32177 {
        return Err(overflow_error());
    }
    const BASE: u64 = 10_000;
    let last = num as u64;
    let mut digits = vec![1u64];
    let mut factor = 2;
    while factor <= last {
        let mut batch = 1;
        while factor <= last && batch * factor < 100_000_000_000_000 {
            batch *= factor;
            factor += 1;
        }
        let mut carry = 0;
        for digit in digits.iter_mut() {
            let product = *digit * batch + carry;
            *digit = product % BASE;
            carry = product / BASE;
        }
        while carry > 0 {
            digits.push(carry % BASE);
            carry /= BASE;
        }
    }
    digits.reverse();
    Ok(Num::Finite(Var {
        negative: false,
        weight: digits.len() as i32 - 1,
        dscale: 0,
        digits: digits.into_iter().map(|digit| digit as i32).collect(),
    }))
}

pub(super) fn width_bucket_numeric(
    operand: &Num,
    bound1: &Num,
    bound2: &Num,
    count: i32,
) -> Result<i32> {
    if count <= 0 {
        return Err(width_bucket_error("count must be greater than zero"));
    }
    if operand.is_special() || bound1.is_special() || bound2.is_special() {
        if operand.is_nan() || bound1.is_nan() || bound2.is_nan() {
            return Err(width_bucket_error(
                "operand, lower bound, and upper bound cannot be NaN",
            ));
        }
        if bound1.is_special() || bound2.is_special() {
            return Err(width_bucket_error("lower and upper bounds must be finite"));
        }
    }
    let count_var = Var::from_i64(i64::from(count));
    let result = match bound1.compare(bound2) {
        Ordering::Equal => {
            return Err(width_bucket_error("lower bound cannot equal upper bound"));
        }
        Ordering::Less => {
            if operand.compare(bound1) == Ordering::Less {
                Var::zero()
            } else if operand.compare(bound2) != Ordering::Less {
                count_var.add_var(&Var::one())
            } else {
                compute_bucket(operand, bound1, bound2, &count_var)?
            }
        }
        Ordering::Greater => {
            if operand.compare(bound1) == Ordering::Greater {
                Var::zero()
            } else if operand.compare(bound2) != Ordering::Greater {
                count_var.add_var(&Var::one())
            } else {
                compute_bucket(operand, bound1, bound2, &count_var)?
            }
        }
    };
    result
        .to_i64()
        .and_then(|value| i32::try_from(value).ok())
        .ok_or_else(|| {
            sqlstate_error(
                SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE,
                "integer out of range",
                None,
            )
        })
}

fn compute_bucket(operand: &Num, bound1: &Num, bound2: &Num, count: &Var) -> Result<Var> {
    let (Num::Finite(operand), Num::Finite(bound1), Num::Finite(bound2)) =
        (operand, bound1, bound2)
    else {
        unreachable!("an operand between two finite bounds is finite");
    };
    let operand = operand.sub_var(bound1);
    let bound2 = bound2.sub_var(bound1);
    let scale = operand.dscale + count.dscale;
    let operand = mul_var(&operand, count, scale);
    Ok(div_var(&operand, &bound2, 0, false)?.add_var(&Var::one()))
}

pub(super) fn width_bucket_error(message: &'static str) -> turso_core::LimboError {
    sqlstate_error(
        SQLSTATE_INVALID_ARGUMENT_FOR_WIDTH_BUCKET_FUNCTION,
        message,
        None,
    )
}

/// The stored form of the result of a function that gives a numeric.
pub(super) fn stored(result: Result<Num>) -> Result<Value> {
    result?.to_value()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn num(text: &str) -> Num {
        Num::from_text(text)
    }

    fn text(result: Result<Num>) -> String {
        match result {
            Ok(number) => number.to_text().unwrap(),
            Err(error) => error.to_string(),
        }
    }

    #[test]
    fn square_root_has_16_significant_digits_and_the_scale_of_its_argument() {
        assert_eq!(text(numeric_sqrt(&num("2"))), "1.414213562373095");
        assert_eq!(text(numeric_sqrt(&num("0.0001"))), "0.01000000000000000");
        assert_eq!(
            text(numeric_sqrt(&num(&format!("1{}", "0".repeat(30))))),
            "1000000000000000.0"
        );
        assert_eq!(text(numeric_sqrt(&num("0"))), "0.000000000000000");
        assert_eq!(
            text(numeric_sqrt(&num(
                "123456789.123456789012345678901234567890"
            ))),
            "11111.111066111110969986110534554858"
        );
    }

    #[test]
    fn square_root_of_a_negative_number_and_the_special_values() {
        assert!(text(numeric_sqrt(&num("-1"))).contains("cannot take square root"));
        assert!(text(numeric_sqrt(&num("-Infinity"))).contains("cannot take square root"));
        assert_eq!(text(numeric_sqrt(&num("Infinity"))), "Infinity");
        assert_eq!(text(numeric_sqrt(&num("NaN"))), "NaN");
    }

    #[test]
    fn exponential_and_logarithms() {
        assert_eq!(text(numeric_exp(&num("1"))), "2.7182818284590452");
        assert_eq!(text(numeric_exp(&num("-1.5"))), "0.2231301601484298");
        assert_eq!(
            text(numeric_exp(&num("100"))),
            "26881171418161354484126255515800135873611119"
        );
        assert_eq!(text(numeric_exp(&num("-Infinity"))), "0");
        assert_eq!(text(numeric_ln(&num("2"))), "0.6931471805599453");
        assert_eq!(text(numeric_ln(&num("0.5"))), "-0.6931471805599453");
        assert_eq!(
            text(numeric_ln(&num("1.0000001"))),
            "0.00000009999999500000033"
        );
        assert_eq!(text(numeric_log10(&num("100.0"))), "2.0000000000000000");
        assert_eq!(
            text(numeric_log(&num("2"), &num("1024"))),
            "10.0000000000000000"
        );
    }

    #[test]
    fn logarithm_errors() {
        assert!(text(numeric_ln(&num("0"))).contains("cannot take logarithm of zero"));
        assert!(text(numeric_ln(&num("-1"))).contains("negative number"));
        assert!(text(numeric_log(&num("1"), &num("5"))).contains("division by zero"));
        assert!(text(numeric_log(&num("0"), &num("5"))).contains("zero"));
        assert_eq!(text(numeric_log(&num("Infinity"), &num("Infinity"))), "NaN");
        assert_eq!(text(numeric_log(&num("10"), &num("Infinity"))), "Infinity");
        assert_eq!(text(numeric_log(&num("Infinity"), &num("10"))), "0");
    }

    #[test]
    fn power_chooses_its_scale() {
        assert_eq!(
            text(numeric_power(&num("2"), &num("0.5"))),
            "1.4142135623730950"
        );
        assert_eq!(
            text(numeric_power(&num("2.5"), &num("3"))),
            "15.625000000000000"
        );
        assert_eq!(
            text(numeric_power(&num("2"), &num("-3.0"))),
            "0.1250000000000000"
        );
        assert_eq!(
            text(numeric_power(&num("-8.0"), &num("3"))),
            "-512.00000000000000"
        );
        assert_eq!(
            text(numeric_power(&num("0"), &num("0.0"))),
            "1.0000000000000000"
        );
    }

    #[test]
    fn power_errors_and_special_values() {
        assert!(text(numeric_power(&num("0"), &num("-1"))).contains("zero raised to a negative"));
        assert!(text(numeric_power(&num("-2"), &num("0.5"))).contains("complex result"));
        assert_eq!(text(numeric_power(&num("NaN"), &num("0"))), "1");
        assert_eq!(text(numeric_power(&num("1"), &num("NaN"))), "1");
        assert_eq!(text(numeric_power(&num("2"), &num("NaN"))), "NaN");
        assert_eq!(text(numeric_power(&num("2"), &num("Infinity"))), "Infinity");
        assert_eq!(text(numeric_power(&num("0.5"), &num("Infinity"))), "0");
        assert_eq!(
            text(numeric_power(&num("-Infinity"), &num("3"))),
            "-Infinity"
        );
        assert_eq!(
            text(numeric_power(&num("-Infinity"), &num("2"))),
            "Infinity"
        );
        assert!(
            text(numeric_power(&num("10"), &num("200000"))).contains("overflows numeric format")
        );
    }

    #[test]
    fn scale_functions() {
        assert_eq!(numeric_scale(&num("1.500")), Some(3));
        assert_eq!(numeric_min_scale(&num("1.500")), Some(1));
        assert_eq!(numeric_min_scale(&num("100")), Some(0));
        assert_eq!(numeric_min_scale(&num("0.00")), Some(0));
        assert_eq!(numeric_scale(&num("NaN")), None);
        assert_eq!(numeric_min_scale(&num("Infinity")), None);
        assert_eq!(text(Ok(numeric_trim_scale(&num("1.500")))), "1.5");
        assert_eq!(text(Ok(numeric_trim_scale(&num("-0.0100")))), "-0.01");
        assert_eq!(text(Ok(numeric_trim_scale(&num("0.00")))), "0");
    }

    #[test]
    fn factorial_is_exact_and_bounded() {
        assert_eq!(text(numeric_fac(0)), "1");
        assert_eq!(text(numeric_fac(20)), "2432902008176640000");
        assert_eq!(text(numeric_fac(25)), "15511210043330985984000000");
        assert!(text(numeric_fac(-1)).contains("factorial of a negative number"));
        assert!(text(numeric_fac(32178)).contains("overflows numeric format"));
    }

    #[test]
    fn width_bucket_counts_from_the_lower_bound() {
        let bucket = |operand: &str, low: &str, high: &str, count: i32| {
            width_bucket_numeric(&num(operand), &num(low), &num(high), count)
                .map(|bucket| bucket.to_string())
                .unwrap_or_else(|error| error.to_string())
        };
        assert_eq!(bucket("5.5", "1", "10", 4), "3");
        assert_eq!(bucket("0", "1", "10", 4), "0");
        assert_eq!(bucket("10", "1", "10", 4), "5");
        assert_eq!(bucket("5", "10", "1", 3), "2");
        assert_eq!(bucket("Infinity", "1", "10", 4), "5");
        assert_eq!(
            bucket("5", "5", "5", 4),
            "lower bound cannot equal upper bound"
        );
        assert_eq!(bucket("5", "1", "10", 0), "count must be greater than zero");
        assert_eq!(
            bucket("NaN", "1", "10", 4),
            "operand, lower bound, and upper bound cannot be NaN"
        );
        assert_eq!(
            bucket("5", "-Infinity", "10", 4),
            "lower and upper bounds must be finite"
        );
        assert_eq!(bucket("11", "1", "10", i32::MAX), "integer out of range");
    }
}
