//! The mathematical functions of float8 in float.c: `sqrt`, `cbrt`, `pow`,
//! `exp`, `ln`, `log10`, the trigonometric and hyperbolic functions and
//! their variants in degrees, and `width_bucket`.

use super::float_operators::{float_overflow_error, float_underflow_error};
use crate::error::sqlstate_error;
use turso_core::Result;
use turso_pg_parser::sqlstate::{
    SQLSTATE_INVALID_ARGUMENT_FOR_LOG, SQLSTATE_INVALID_ARGUMENT_FOR_POWER_FUNCTION,
    SQLSTATE_INVALID_ARGUMENT_FOR_WIDTH_BUCKET_FUNCTION, SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE,
};

const RADIANS_PER_DEGREE: f64 = 0.017_453_292_519_943_295;

fn input_out_of_range() -> turso_core::LimboError {
    sqlstate_error(
        SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE,
        "input is out of range",
        None,
    )
}

fn invalid_power(message: &'static str) -> turso_core::LimboError {
    sqlstate_error(SQLSTATE_INVALID_ARGUMENT_FOR_POWER_FUNCTION, message, None)
}

fn invalid_log(message: &'static str) -> turso_core::LimboError {
    sqlstate_error(SQLSTATE_INVALID_ARGUMENT_FOR_LOG, message, None)
}

fn invalid_bucket(message: &'static str) -> turso_core::LimboError {
    sqlstate_error(
        SQLSTATE_INVALID_ARGUMENT_FOR_WIDTH_BUCKET_FUNCTION,
        message,
        None,
    )
}

pub(super) fn dsqrt(arg1: f64) -> Result<f64> {
    if arg1 < 0.0 {
        return Err(invalid_power(
            "cannot take square root of a negative number",
        ));
    }
    let result = arg1.sqrt();
    if result.is_infinite() && !arg1.is_infinite() {
        return Err(float_overflow_error());
    }
    if result == 0.0 && arg1 != 0.0 {
        return Err(float_underflow_error());
    }
    Ok(result)
}

pub(super) fn dcbrt(arg1: f64) -> Result<f64> {
    let result = arg1.cbrt();
    if result.is_infinite() && !arg1.is_infinite() {
        return Err(float_overflow_error());
    }
    if result == 0.0 && arg1 != 0.0 {
        return Err(float_underflow_error());
    }
    Ok(result)
}

pub(super) fn dpow(arg1: f64, arg2: f64) -> Result<f64> {
    if arg1.is_nan() {
        if arg2.is_nan() || arg2 != 0.0 {
            return Ok(f64::NAN);
        }
        return Ok(1.0);
    }
    if arg2.is_nan() {
        if arg1 != 1.0 {
            return Ok(f64::NAN);
        }
        return Ok(1.0);
    }
    if arg1 == 0.0 && arg2 < 0.0 {
        return Err(invalid_power(
            "zero raised to a negative power is undefined",
        ));
    }
    if arg1 < 0.0 && arg2.floor() != arg2 {
        return Err(invalid_power(
            "a negative number raised to a non-integer power yields a complex result",
        ));
    }
    let result;
    if arg2.is_infinite() {
        let absx = arg1.abs();
        result = if absx == 1.0 {
            1.0
        } else if arg2 > 0.0 {
            if absx > 1.0 {
                arg2
            } else {
                0.0
            }
        } else if absx > 1.0 {
            0.0
        } else {
            -arg2
        };
    } else if arg1.is_infinite() {
        result = if arg2 == 0.0 {
            1.0
        } else if arg1 > 0.0 {
            if arg2 > 0.0 {
                arg1
            } else {
                0.0
            }
        } else {
            let halfy = arg2 / 2.0;
            let yisoddinteger = halfy.floor() != halfy;
            if arg2 > 0.0 {
                if yisoddinteger {
                    arg1
                } else {
                    -arg1
                }
            } else if yisoddinteger {
                -0.0
            } else {
                0.0
            }
        };
    } else {
        let computed = arg1.powf(arg2);
        if computed.is_nan() {
            if arg1 == 0.0 {
                result = 0.0;
            } else {
                let absx = arg1.abs();
                if absx == 1.0 {
                    result = 1.0;
                } else if if arg2 >= 0.0 { absx > 1.0 } else { absx < 1.0 } {
                    return Err(float_overflow_error());
                } else {
                    return Err(float_underflow_error());
                }
            }
        } else {
            if computed.is_infinite() {
                return Err(float_overflow_error());
            }
            if computed == 0.0 && arg1 != 0.0 {
                return Err(float_underflow_error());
            }
            result = computed;
        }
    }
    Ok(result)
}

pub(super) fn dexp(arg1: f64) -> Result<f64> {
    if arg1.is_nan() {
        return Ok(arg1);
    }
    if arg1.is_infinite() {
        return Ok(if arg1 > 0.0 { arg1 } else { 0.0 });
    }
    let result = arg1.exp();
    if result.is_infinite() {
        return Err(float_overflow_error());
    }
    if result == 0.0 {
        return Err(float_underflow_error());
    }
    Ok(result)
}

pub(super) fn dlog1(arg1: f64) -> Result<f64> {
    if arg1 == 0.0 {
        return Err(invalid_log("cannot take logarithm of zero"));
    }
    if arg1 < 0.0 {
        return Err(invalid_log("cannot take logarithm of a negative number"));
    }
    let result = arg1.ln();
    if result.is_infinite() && !arg1.is_infinite() {
        return Err(float_overflow_error());
    }
    if result == 0.0 && arg1 != 1.0 {
        return Err(float_underflow_error());
    }
    Ok(result)
}

pub(super) fn dlog10(arg1: f64) -> Result<f64> {
    if arg1 == 0.0 {
        return Err(invalid_log("cannot take logarithm of zero"));
    }
    if arg1 < 0.0 {
        return Err(invalid_log("cannot take logarithm of a negative number"));
    }
    let result = arg1.log10();
    if result.is_infinite() && !arg1.is_infinite() {
        return Err(float_overflow_error());
    }
    if result == 0.0 && arg1 != 1.0 {
        return Err(float_underflow_error());
    }
    Ok(result)
}

fn inverse_in_unit_range(arg1: f64, function: fn(f64) -> f64) -> Result<f64> {
    if arg1.is_nan() {
        return Ok(f64::NAN);
    }
    if !(-1.0..=1.0).contains(&arg1) {
        return Err(input_out_of_range());
    }
    finite(function(arg1))
}

fn finite(result: f64) -> Result<f64> {
    if result.is_infinite() {
        return Err(float_overflow_error());
    }
    Ok(result)
}

pub(super) fn dacos(arg1: f64) -> Result<f64> {
    inverse_in_unit_range(arg1, f64::acos)
}

pub(super) fn dasin(arg1: f64) -> Result<f64> {
    inverse_in_unit_range(arg1, f64::asin)
}

pub(super) fn datan(arg1: f64) -> Result<f64> {
    if arg1.is_nan() {
        return Ok(f64::NAN);
    }
    finite(arg1.atan())
}

pub(super) fn datan2(arg1: f64, arg2: f64) -> Result<f64> {
    if arg1.is_nan() || arg2.is_nan() {
        return Ok(f64::NAN);
    }
    finite(arg1.atan2(arg2))
}

fn periodic(arg1: f64, function: fn(f64) -> f64) -> Result<f64> {
    if arg1.is_nan() {
        return Ok(f64::NAN);
    }
    if arg1.is_infinite() {
        return Err(input_out_of_range());
    }
    Ok(function(arg1))
}

pub(super) fn dcos(arg1: f64) -> Result<f64> {
    finite(periodic(arg1, f64::cos)?)
}

pub(super) fn dcot(arg1: f64) -> Result<f64> {
    let tangent = periodic(arg1, f64::tan)?;
    Ok(1.0 / tangent)
}

pub(super) fn dsin(arg1: f64) -> Result<f64> {
    finite(periodic(arg1, f64::sin)?)
}

pub(super) fn dtan(arg1: f64) -> Result<f64> {
    periodic(arg1, f64::tan)
}

/// The constants that the functions in degrees divide by.
struct DegreeConstants {
    sin_30: f64,
    one_minus_cos_60: f64,
    asin_0_5: f64,
    acos_0_5: f64,
    atan_1_0: f64,
    tan_45: f64,
    cot_45: f64,
}

impl DegreeConstants {
    fn new() -> DegreeConstants {
        let mut constants = DegreeConstants {
            sin_30: (30.0 * RADIANS_PER_DEGREE).sin(),
            one_minus_cos_60: 1.0 - (60.0 * RADIANS_PER_DEGREE).cos(),
            asin_0_5: 0.5_f64.asin(),
            acos_0_5: 0.5_f64.acos(),
            atan_1_0: 1.0_f64.atan(),
            tan_45: 0.0,
            cot_45: 0.0,
        };
        constants.tan_45 = constants.sind_q1(45.0) / constants.cosd_q1(45.0);
        constants.cot_45 = constants.cosd_q1(45.0) / constants.sind_q1(45.0);
        constants
    }

    fn asind_q1(&self, x: f64) -> f64 {
        if x <= 0.5 {
            (x.asin() / self.asin_0_5) * 30.0
        } else {
            90.0 - (x.acos() / self.acos_0_5) * 60.0
        }
    }

    fn acosd_q1(&self, x: f64) -> f64 {
        if x <= 0.5 {
            90.0 - (x.asin() / self.asin_0_5) * 30.0
        } else {
            (x.acos() / self.acos_0_5) * 60.0
        }
    }

    fn sind_0_to_30(&self, x: f64) -> f64 {
        let sin_x = (x * RADIANS_PER_DEGREE).sin();
        (sin_x / self.sin_30) / 2.0
    }

    fn cosd_0_to_60(&self, x: f64) -> f64 {
        let one_minus_cos_x = 1.0 - (x * RADIANS_PER_DEGREE).cos();
        1.0 - (one_minus_cos_x / self.one_minus_cos_60) / 2.0
    }

    fn sind_q1(&self, x: f64) -> f64 {
        if x <= 30.0 {
            self.sind_0_to_30(x)
        } else {
            self.cosd_0_to_60(90.0 - x)
        }
    }

    fn cosd_q1(&self, x: f64) -> f64 {
        if x <= 60.0 {
            self.cosd_0_to_60(x)
        } else {
            self.sind_0_to_30(90.0 - x)
        }
    }
}

pub(super) fn dacosd(arg1: f64) -> Result<f64> {
    if arg1.is_nan() {
        return Ok(f64::NAN);
    }
    let constants = DegreeConstants::new();
    if !(-1.0..=1.0).contains(&arg1) {
        return Err(input_out_of_range());
    }
    let result = if arg1 >= 0.0 {
        constants.acosd_q1(arg1)
    } else {
        90.0 + constants.asind_q1(-arg1)
    };
    finite(result)
}

pub(super) fn dasind(arg1: f64) -> Result<f64> {
    if arg1.is_nan() {
        return Ok(f64::NAN);
    }
    let constants = DegreeConstants::new();
    if !(-1.0..=1.0).contains(&arg1) {
        return Err(input_out_of_range());
    }
    let result = if arg1 >= 0.0 {
        constants.asind_q1(arg1)
    } else {
        -constants.asind_q1(-arg1)
    };
    finite(result)
}

pub(super) fn datand(arg1: f64) -> Result<f64> {
    if arg1.is_nan() {
        return Ok(f64::NAN);
    }
    let constants = DegreeConstants::new();
    let atan_arg1 = arg1.atan();
    finite((atan_arg1 / constants.atan_1_0) * 45.0)
}

pub(super) fn datan2d(arg1: f64, arg2: f64) -> Result<f64> {
    if arg1.is_nan() || arg2.is_nan() {
        return Ok(f64::NAN);
    }
    let constants = DegreeConstants::new();
    let atan2_arg1_arg2 = arg1.atan2(arg2);
    finite((atan2_arg1_arg2 / constants.atan_1_0) * 45.0)
}

/// The angle in degrees reduced to [0, 90], and the sign of the reduction.
fn reduce_degrees(arg1: f64, flips: (bool, bool, bool)) -> (f64, f64) {
    let mut angle = arg1 % 360.0;
    let mut sign = 1.0;
    if angle < 0.0 {
        angle = -angle;
        if flips.0 {
            sign = -sign;
        }
    }
    if angle > 180.0 {
        angle = 360.0 - angle;
        if flips.1 {
            sign = -sign;
        }
    }
    if angle > 90.0 {
        angle = 180.0 - angle;
        if flips.2 {
            sign = -sign;
        }
    }
    (angle, sign)
}

fn degrees_argument(arg1: f64) -> Result<Option<f64>> {
    if arg1.is_nan() {
        return Ok(None);
    }
    if arg1.is_infinite() {
        return Err(input_out_of_range());
    }
    Ok(Some(arg1))
}

pub(super) fn dcosd(arg1: f64) -> Result<f64> {
    let Some(arg1) = degrees_argument(arg1)? else {
        return Ok(f64::NAN);
    };
    let constants = DegreeConstants::new();
    let (angle, sign) = reduce_degrees(arg1, (false, false, true));
    finite(sign * constants.cosd_q1(angle))
}

pub(super) fn dcotd(arg1: f64) -> Result<f64> {
    let Some(arg1) = degrees_argument(arg1)? else {
        return Ok(f64::NAN);
    };
    let constants = DegreeConstants::new();
    let (angle, sign) = reduce_degrees(arg1, (true, true, true));
    let cot_arg1 = constants.cosd_q1(angle) / constants.sind_q1(angle);
    let result = sign * (cot_arg1 / constants.cot_45);
    Ok(if result == 0.0 { 0.0 } else { result })
}

pub(super) fn dsind(arg1: f64) -> Result<f64> {
    let Some(arg1) = degrees_argument(arg1)? else {
        return Ok(f64::NAN);
    };
    let constants = DegreeConstants::new();
    let (angle, sign) = reduce_degrees(arg1, (true, true, false));
    finite(sign * constants.sind_q1(angle))
}

pub(super) fn dtand(arg1: f64) -> Result<f64> {
    let Some(arg1) = degrees_argument(arg1)? else {
        return Ok(f64::NAN);
    };
    let constants = DegreeConstants::new();
    let (angle, sign) = reduce_degrees(arg1, (true, true, true));
    let tan_arg1 = constants.sind_q1(angle) / constants.cosd_q1(angle);
    let result = sign * (tan_arg1 / constants.tan_45);
    Ok(if result == 0.0 { 0.0 } else { result })
}

pub(super) fn degrees(arg1: f64) -> Result<f64> {
    super::float_operators::float8_div(arg1, RADIANS_PER_DEGREE)
}

pub(super) fn dpi() -> f64 {
    std::f64::consts::PI
}

pub(super) fn radians(arg1: f64) -> Result<f64> {
    super::float_operators::float8_mul(arg1, RADIANS_PER_DEGREE)
}

pub(super) fn dsinh(arg1: f64) -> Result<f64> {
    Ok(arg1.sinh())
}

pub(super) fn dcosh(arg1: f64) -> Result<f64> {
    let result = arg1.cosh();
    if result == 0.0 {
        return Err(float_underflow_error());
    }
    Ok(result)
}

pub(super) fn dtanh(arg1: f64) -> Result<f64> {
    finite(arg1.tanh())
}

pub(super) fn dasinh(arg1: f64) -> Result<f64> {
    Ok(libm::asinh(arg1))
}

pub(super) fn dacosh(arg1: f64) -> Result<f64> {
    if arg1 < 1.0 {
        return Err(input_out_of_range());
    }
    Ok(libm::acosh(arg1))
}

pub(super) fn datanh(arg1: f64) -> Result<f64> {
    if !arg1.is_nan() && !(-1.0..=1.0).contains(&arg1) {
        return Err(input_out_of_range());
    }
    Ok(if arg1 == -1.0 {
        f64::NEG_INFINITY
    } else if arg1 == 1.0 {
        f64::INFINITY
    } else {
        libm::atanh(arg1)
    })
}

pub(super) fn width_bucket_float8(
    operand: f64,
    bound1: f64,
    bound2: f64,
    count: i32,
) -> Result<i32> {
    if count <= 0 {
        return Err(invalid_bucket("count must be greater than zero"));
    }
    if operand.is_nan() || bound1.is_nan() || bound2.is_nan() {
        return Err(invalid_bucket(
            "operand, lower bound, and upper bound cannot be NaN",
        ));
    }
    if bound1.is_infinite() || bound2.is_infinite() {
        return Err(invalid_bucket("lower and upper bounds must be finite"));
    }
    let integer_out_of_range = || {
        sqlstate_error(
            SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE,
            "integer out of range",
            None,
        )
    };
    if bound1 < bound2 {
        if operand < bound1 {
            Ok(0)
        } else if operand >= bound2 {
            count.checked_add(1).ok_or_else(integer_out_of_range)
        } else {
            let quotient = if !(bound2 - bound1).is_infinite() {
                (operand - bound1) / (bound2 - bound1)
            } else {
                (operand / 2.0 - bound1 / 2.0) / (bound2 / 2.0 - bound1 / 2.0)
            };
            Ok(bucket_of(count, quotient))
        }
    } else if bound1 > bound2 {
        if operand > bound1 {
            Ok(0)
        } else if operand <= bound2 {
            count.checked_add(1).ok_or_else(integer_out_of_range)
        } else {
            let quotient = if !(bound1 - bound2).is_infinite() {
                (bound1 - operand) / (bound1 - bound2)
            } else {
                (bound1 / 2.0 - operand / 2.0) / (bound1 / 2.0 - bound2 / 2.0)
            };
            Ok(bucket_of(count, quotient))
        }
    } else {
        Err(invalid_bucket("lower bound cannot equal upper bound"))
    }
}

fn bucket_of(count: i32, quotient: f64) -> i32 {
    let mut result = (f64::from(count) * quotient) as i32;
    if result >= count {
        result = count - 1;
    }
    result + 1
}

#[cfg(test)]
mod tests {
    use super::*;

    fn message(result: Result<f64>) -> String {
        result.unwrap_err().to_string()
    }

    #[test]
    fn the_functions_in_degrees_give_exact_values_at_the_special_angles() {
        assert_eq!(dsind(30.0).unwrap(), 0.5);
        assert_eq!(dsind(90.0).unwrap(), 1.0);
        assert_eq!(dsind(180.0).unwrap(), 0.0);
        assert_eq!(dsind(270.0).unwrap(), -1.0);
        assert_eq!(dsind(-30.0).unwrap(), -0.5);
        assert_eq!(dcosd(60.0).unwrap(), 0.5);
        assert_eq!(dcosd(90.0).unwrap(), 0.0);
        assert_eq!(dcosd(180.0).unwrap(), -1.0);
        assert_eq!(dcosd(-60.0).unwrap(), 0.5);
        assert_eq!(dtand(45.0).unwrap(), 1.0);
        assert_eq!(dtand(135.0).unwrap(), -1.0);
        assert_eq!(dtand(0.0).unwrap(), 0.0);
        assert_eq!(dcotd(45.0).unwrap(), 1.0);
        assert_eq!(dcotd(90.0).unwrap(), 0.0);
        assert_eq!(dasind(0.5).unwrap(), 30.0);
        assert_eq!(dacosd(0.5).unwrap(), 60.0);
        assert_eq!(dacosd(-0.5).unwrap(), 120.0);
        assert_eq!(dacosd(-1.0).unwrap(), 180.0);
        assert_eq!(datand(1.0).unwrap(), 45.0);
        assert_eq!(datan2d(1.0, 1.0).unwrap(), 45.0);
    }

    #[test]
    fn tangent_and_cotangent_in_degrees_never_give_negative_zero() {
        assert!(dtand(0.0).unwrap().is_sign_positive());
        assert!(dtand(-180.0).unwrap().is_sign_positive());
        assert!(dcotd(90.0).unwrap().is_sign_positive());
    }

    #[test]
    fn a_function_of_nan_is_nan_and_of_an_infinity_in_a_periodic_function_fails() {
        assert!(dsin(f64::NAN).unwrap().is_nan());
        assert!(dsind(f64::NAN).unwrap().is_nan());
        assert!(dacos(f64::NAN).unwrap().is_nan());
        assert!(dpow(f64::NAN, 2.0).unwrap().is_nan());
        assert_eq!(dpow(f64::NAN, 0.0).unwrap(), 1.0);
        assert_eq!(dpow(1.0, f64::NAN).unwrap(), 1.0);
        for function in [dsin, dcos, dtan, dcot, dsind, dcosd, dtand, dcotd] {
            assert_eq!(message(function(f64::INFINITY)), "input is out of range");
        }
    }

    #[test]
    fn domain_errors() {
        assert_eq!(
            message(dsqrt(-1.0)),
            "cannot take square root of a negative number"
        );
        assert_eq!(message(dlog1(0.0)), "cannot take logarithm of zero");
        assert_eq!(
            message(dlog10(-1.0)),
            "cannot take logarithm of a negative number"
        );
        assert_eq!(message(dasin(2.0)), "input is out of range");
        assert_eq!(message(dacos(-1.5)), "input is out of range");
        assert_eq!(message(dacosh(0.5)), "input is out of range");
        assert_eq!(message(datanh(2.0)), "input is out of range");
        assert_eq!(message(dasind(1.5)), "input is out of range");
        assert_eq!(
            message(dpow(0.0, -1.0)),
            "zero raised to a negative power is undefined"
        );
        assert_eq!(
            message(dpow(-8.0, 1.0 / 3.0)),
            "a negative number raised to a non-integer power yields a complex result"
        );
    }

    #[test]
    fn overflow_and_underflow() {
        assert_eq!(message(dexp(1000.0)), "value out of range: overflow");
        assert_eq!(message(dexp(-1000.0)), "value out of range: underflow");
        assert_eq!(message(dpow(2.0, 1024.0)), "value out of range: overflow");
        assert_eq!(message(dpow(2.0, -1100.0)), "value out of range: underflow");
        assert_eq!(dexp(f64::NEG_INFINITY).unwrap(), 0.0);
        assert_eq!(dexp(f64::INFINITY).unwrap(), f64::INFINITY);
    }

    #[test]
    fn power_of_infinities_follows_posix() {
        assert_eq!(dpow(2.0, f64::INFINITY).unwrap(), f64::INFINITY);
        assert_eq!(dpow(0.5, f64::INFINITY).unwrap(), 0.0);
        assert_eq!(dpow(0.5, f64::NEG_INFINITY).unwrap(), f64::INFINITY);
        assert_eq!(dpow(-1.0, f64::INFINITY).unwrap(), 1.0);
        assert_eq!(dpow(f64::NEG_INFINITY, 3.0).unwrap(), f64::NEG_INFINITY);
        assert_eq!(dpow(f64::NEG_INFINITY, 2.0).unwrap(), f64::INFINITY);
        let negative_zero = dpow(f64::NEG_INFINITY, -3.0).unwrap();
        assert!(negative_zero == 0.0 && negative_zero.is_sign_negative());
    }

    #[test]
    fn hyperbolic_functions_keep_infinities() {
        assert_eq!(dsinh(1000.0).unwrap(), f64::INFINITY);
        assert_eq!(dcosh(1000.0).unwrap(), f64::INFINITY);
        assert_eq!(datanh(1.0).unwrap(), f64::INFINITY);
        assert_eq!(datanh(-1.0).unwrap(), f64::NEG_INFINITY);
    }

    #[test]
    fn width_bucket_counts_buckets() {
        assert_eq!(width_bucket_float8(5.35, 0.024, 10.06, 5).unwrap(), 3);
        assert_eq!(width_bucket_float8(-1.0, 0.0, 10.0, 5).unwrap(), 0);
        assert_eq!(width_bucket_float8(10.0, 0.0, 10.0, 5).unwrap(), 6);
        assert_eq!(width_bucket_float8(f64::INFINITY, 0.0, 10.0, 5).unwrap(), 6);
        assert_eq!(width_bucket_float8(3.0, 10.0, 0.0, 5).unwrap(), 4);
        assert_eq!(width_bucket_float8(0.0, -f64::MAX, f64::MAX, 2).unwrap(), 2);
        let error = |result: Result<i32>| result.unwrap_err().to_string();
        assert_eq!(
            error(width_bucket_float8(1.0, 0.0, 10.0, 0)),
            "count must be greater than zero"
        );
        assert_eq!(
            error(width_bucket_float8(1.0, 1.0, 1.0, 3)),
            "lower bound cannot equal upper bound"
        );
        assert_eq!(
            error(width_bucket_float8(f64::NAN, 0.0, 1.0, 3)),
            "operand, lower bound, and upper bound cannot be NaN"
        );
        assert_eq!(
            error(width_bucket_float8(1.0, 0.0, f64::INFINITY, 3)),
            "lower and upper bounds must be finite"
        );
        assert_eq!(
            error(width_bucket_float8(11.0, 0.0, 10.0, i32::MAX)),
            "integer out of range"
        );
    }
}
