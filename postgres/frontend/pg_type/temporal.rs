//! PostgreSQL's date, timestamp and timestamptz types.
//!
//! A date is stored as the days since 2000-01-01, and a timestamp or
//! timestamptz as the microseconds since 2000-01-01 00:00:00 UTC. The
//! integers sort in the order of the values, so the types need no comparator.
//! INPUT reads the text that the date and time types of core read.

use super::{FormatName, RegisteredType};
use crate::error::sqlstate_error;
use crate::functions::pg_scalar_function;
use chrono::{Duration, NaiveDate, NaiveDateTime};
use turso_core::ast;
use turso_core::native_ext::{FunctionArity, ReturnType, ScalarReturn};
use turso_core::schema::{OperatorArg, OperatorSignature};
use turso_core::types::{Conversion, StorageClass, TextInput, TextOutput, Type};
use turso_core::{exec_temporal_encode, LimboError, Numeric, OpenOptions, Register, Result, Value};
use turso_pg_parser::sqlstate::{
    SQLSTATE_DATATYPE_MISMATCH, SQLSTATE_DATETIME_FIELD_OVERFLOW, SQLSTATE_INVALID_DATETIME_FORMAT,
};

pub(crate) const MICROS_PER_DAY: i64 = 86_400_000_000;

const TIMESTAMP_FORMAT: &str = "%Y-%m-%d %H:%M:%S%.f";
const DATE_FORMAT: &str = "%Y-%m-%d";

#[derive(Debug)]
pub(super) struct Temporal(Kind);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Date,
    Timestamp,
    Timestamptz,
}

pub(super) const DATE: Temporal = Temporal(Kind::Date);
pub(super) const TIMESTAMP: Temporal = Temporal(Kind::Timestamp);
pub(super) const TIMESTAMPTZ: Temporal = Temporal(Kind::Timestamptz);

impl Kind {
    fn name(self) -> &'static str {
        match self {
            Kind::Date => "date",
            Kind::Timestamp => "timestamp",
            Kind::Timestamptz => "timestamptz",
        }
    }

    fn message_name(self) -> &'static str {
        match self {
            Kind::Date => "date",
            Kind::Timestamp => "timestamp without time zone",
            Kind::Timestamptz => "timestamp with time zone",
        }
    }
}

impl Type for Temporal {
    fn name(&self) -> &str {
        self.0.name()
    }

    fn params(&self) -> Vec<ast::TypeParam> {
        vec![ast::TypeParam {
            name: "value".to_string(),
            ty: Some("any".to_string()),
        }]
    }

    fn base(&self) -> &str {
        "integer"
    }

    fn input(&self) -> Option<TextInput> {
        Some(match self.0 {
            Kind::Date => |_, text| input(Kind::Date, text),
            Kind::Timestamp => |_, text| input(Kind::Timestamp, text),
            Kind::Timestamptz => |_, text| input(Kind::Timestamptz, text),
        })
    }

    fn output(&self) -> Option<TextOutput> {
        Some(match self.0 {
            Kind::Date => |value| output(Kind::Date, value),
            Kind::Timestamp => |value| output(Kind::Timestamp, value),
            Kind::Timestamptz => |value| output(Kind::Timestamptz, value),
        })
    }

    fn encode(&self) -> Option<Conversion> {
        Some(Conversion::Function(match self.0 {
            Kind::Date => |value, _| encode(Kind::Date, value),
            Kind::Timestamp => |value, _| encode(Kind::Timestamp, value),
            Kind::Timestamptz => |value, _| encode(Kind::Timestamptz, value),
        }))
    }

    /// `OPERATOR '<'`: the stored integers sort in the order of the values.
    fn operators(&self) -> Vec<ast::TypeOperator> {
        vec![ast::TypeOperator {
            op: "<".to_string(),
            func_name: None,
        }]
    }

    fn stored_form_sorts_in_value_order(&self) -> bool {
        true
    }

    fn reads_as(&self) -> Option<StorageClass> {
        Some(StorageClass::Integer)
    }

    /// `date + integer`, `integer + date`, `date - integer` and `date -
    /// date`, which add or subtract days or count them. `date - integer` is
    /// first, because ENCODE takes an integer as a stored date.
    fn operator_signatures(&self) -> Vec<OperatorSignature> {
        use OperatorArg::{EncodableLiteral, Integer, Value};
        match self.0 {
            Kind::Date => vec![
                call("+", &[Value, Integer], "date_pli", "date"),
                call("+", &[Integer, Value], "integer_pl_date", "date"),
                call("-", &[Value, Integer], "date_mii", "date"),
                call("-", &[Value, Value], "date_mi", "integer"),
                call("-", &[Value, EncodableLiteral], "date_mi", "integer"),
                call("-", &[EncodableLiteral, Value], "date_mi", "integer"),
            ],
            Kind::Timestamp | Kind::Timestamptz => Vec::new(),
        }
    }
}

impl RegisteredType for Temporal {
    fn format_name(&self) -> FormatName {
        FormatName::Plain(self.0.message_name())
    }
}

fn call(
    op: &'static str,
    args: &[OperatorArg],
    func: &str,
    result: &'static str,
) -> OperatorSignature {
    OperatorSignature {
        op,
        args: args.to_vec(),
        func: Some(func.to_string()),
        result: Some(result),
    }
}

/// The stored integer of the value that `text` is, as the date and time types
/// of core read it. A bad value fails with the SQLSTATE of PostgreSQL's
/// message.
fn input(kind: Kind, text: &str) -> Result<Value> {
    let canonical = exec_temporal_encode(
        &Value::build_text(text.to_string()),
        &Value::build_text(kind.name()),
    )
    .map_err(|error| match error {
        LimboError::InvalidDate(message) => {
            sqlstate_error(SQLSTATE_INVALID_DATETIME_FORMAT, message, None)
        }
        LimboError::DatetimeFieldOverflow(message) => {
            sqlstate_error(SQLSTATE_DATETIME_FIELD_OVERFLOW, message, None)
        }
        other => other,
    })?;
    let Value::Text(canonical) = canonical else {
        unreachable!("the reader of core gives text, not {canonical:?}");
    };
    let canonical = canonical.as_str();
    let stored = match kind {
        Kind::Date => {
            let date = NaiveDate::parse_from_str(canonical, DATE_FORMAT)
                .expect("core writes a date as YYYY-MM-DD");
            date.signed_duration_since(epoch().date()).num_days()
        }
        Kind::Timestamp | Kind::Timestamptz => {
            let time = NaiveDateTime::parse_from_str(canonical, TIMESTAMP_FORMAT)
                .expect("core writes a timestamp as YYYY-MM-DD HH:MM:SS[.ffffff]");
            micros_of_timestamp(time)
        }
    };
    Ok(Value::from_i64(stored))
}

/// Text is read as INPUT reads it. An integer that is a stored value is kept:
/// a function of this module returns one, and a cast or a write of a value
/// that has the type already encodes it again. Anything else fails as the
/// types of core do.
fn encode(kind: Kind, value: &Value) -> Result<Value> {
    match value {
        Value::Text(text) => input(kind, text.as_str()),
        Value::Numeric(Numeric::Integer(stored)) if is_stored_value(kind, *stored) => {
            Ok(value.clone())
        }
        other => Err(
            match exec_temporal_encode(other, &Value::build_text(kind.name())) {
                Err(LimboError::InvalidDate(message)) => {
                    sqlstate_error(SQLSTATE_INVALID_DATETIME_FORMAT, message, None)
                }
                Err(other) => other,
                Ok(read) => unreachable!("core reads only text and NULL, not {read:?}"),
            },
        ),
    }
}

/// Whether `stored` is a date or a time of the years 1 to 9999.
fn is_stored_value(kind: Kind, stored: i64) -> bool {
    match kind {
        Kind::Date => date_text(stored).is_ok(),
        Kind::Timestamp | Kind::Timestamptz => timestamp_of_micros(stored).is_ok(),
    }
}

/// The text of the stored integer, as PostgreSQL's output functions write it
/// in the ISO style: a timestamptz ends with the offset `+00`.
fn output(kind: Kind, value: &Value) -> Result<String> {
    let Value::Numeric(Numeric::Integer(stored)) = value else {
        return Err(sqlstate_error(
            SQLSTATE_DATATYPE_MISMATCH,
            format!("{value} is not a {}", kind.message_name()),
            None,
        ));
    };
    match kind {
        Kind::Date => date_text(*stored),
        Kind::Timestamp => timestamp_text(*stored),
        Kind::Timestamptz => timestamp_text(*stored).map(|text| format!("{text}+00")),
    }
}

/// The text of a timestamp with the fraction of its seconds without trailing
/// zeros, and without a dot that has no digits after it.
pub(crate) fn timestamp_text(micros: i64) -> Result<String> {
    let text = timestamp_of_micros(micros)?
        .format("%Y-%m-%d %H:%M:%S%.6f")
        .to_string();
    Ok(text.trim_end_matches('0').trim_end_matches('.').to_string())
}

/// The time that is `micros` microseconds from 2000-01-01, or an error when
/// it is outside the years 1 to 9999.
pub(crate) fn timestamp_of_micros(micros: i64) -> Result<NaiveDateTime> {
    use chrono::Datelike;
    epoch()
        .checked_add_signed(Duration::microseconds(micros))
        .filter(|time| (1..=9999).contains(&time.year()))
        .ok_or_else(|| out_of_range("timestamp"))
}

pub(crate) fn date_text(days: i64) -> Result<String> {
    use chrono::Datelike;
    let date = Duration::try_days(days)
        .and_then(|duration| epoch().date().checked_add_signed(duration))
        .ok_or_else(|| out_of_range("date"))?;
    if !(1..=9999).contains(&date.year()) {
        return Err(out_of_range("date"));
    }
    Ok(date.format(DATE_FORMAT).to_string())
}

/// The microseconds from 2000-01-01 to `time`, a time of the years 1 to 9999.
pub(crate) fn micros_of_timestamp(time: NaiveDateTime) -> i64 {
    time.signed_duration_since(epoch())
        .num_microseconds()
        .expect("a time of the years 1 to 9999 has microseconds from 2000 that fit an i64")
}

/// The microseconds from 2000-01-01 to the start of the day `days` days after
/// it, or None when they do not fit.
pub(crate) fn micros_of_days(days: i64) -> Option<i64> {
    days.checked_mul(MICROS_PER_DAY)
}

/// The day that the instant `micros` microseconds after 2000-01-01 is in.
pub(crate) fn days_of_micros(micros: i64) -> i64 {
    micros.div_euclid(MICROS_PER_DAY)
}

/// A date: the days since 2000-01-01. Returning one gives a function the type
/// `date`.
pub(crate) struct Date(pub(crate) i64);

impl ScalarReturn for Date {
    const TYPE: Option<ReturnType> = Some(ReturnType::Custom("date"));

    fn into_value(self) -> Value {
        Value::from_i64(self.0)
    }
}

/// A timestamptz: the microseconds since 2000-01-01 00:00:00 UTC. Returning
/// one gives a function the type `timestamptz`.
pub(crate) struct Timestamptz(pub(crate) i64);

impl ScalarReturn for Timestamptz {
    const TYPE: Option<ReturnType> = Some(ReturnType::Custom("timestamptz"));

    fn into_value(self) -> Value {
        Value::from_i64(self.0)
    }
}

/// The functions that run the operators of date: `date_pli` and
/// `integer_pl_date` for `+`, `date_mii` for `- integer` and `date_mi` for
/// `- date`.
pub(crate) fn register_temporal_functions(options: OpenOptions) -> OpenOptions {
    options
        .extension_function(pg_scalar_function(
            "date_pli",
            FunctionArity::Exact(2),
            true,
            |_, args| days_after(args, 0, 1),
        ))
        .extension_function(pg_scalar_function(
            "integer_pl_date",
            FunctionArity::Exact(2),
            true,
            |_, args| days_after(args, 1, 0),
        ))
        .extension_function(pg_scalar_function(
            "date_mii",
            FunctionArity::Exact(2),
            true,
            |_, args| {
                let Some((date, days)) = date_and_days(args, 0, 1)? else {
                    return Ok(None);
                };
                let before = days.checked_neg().and_then(|days| date.checked_add(days));
                Ok(Some(Date(in_date_range(before)?)))
            },
        ))
        .extension_function(pg_scalar_function(
            "date_mi",
            FunctionArity::Exact(2),
            true,
            |_, args| {
                let (
                    Value::Numeric(Numeric::Integer(left)),
                    Value::Numeric(Numeric::Integer(right)),
                ) = (args[0].get_value(), args[1].get_value())
                else {
                    return match (args[0].get_value(), args[1].get_value()) {
                        (Value::Null, _) | (_, Value::Null) => Ok(None),
                        _ => Err(not_days("a date can only be subtracted from a date")),
                    };
                };
                Ok(Some(left - right))
            },
        ))
}

fn days_after(args: &[Register], date: usize, days: usize) -> Result<Option<Date>> {
    let Some((date, days)) = date_and_days(args, date, days)? else {
        return Ok(None);
    };
    Ok(Some(Date(in_date_range(date.checked_add(days))?)))
}

/// The date and the number of days at the positions `date` and `days`, or
/// None when one of them is NULL.
fn date_and_days(args: &[Register], date: usize, days: usize) -> Result<Option<(i64, i64)>> {
    match (args[date].get_value(), args[days].get_value()) {
        (Value::Null, _) | (_, Value::Null) => Ok(None),
        (Value::Numeric(Numeric::Integer(date)), Value::Numeric(Numeric::Integer(days))) => {
            Ok(Some((*date, *days)))
        }
        _ => Err(not_days(
            "a date can only be added to an integer number of days",
        )),
    }
}

fn not_days(message: &str) -> LimboError {
    sqlstate_error(SQLSTATE_DATATYPE_MISMATCH, message, None)
}

/// `days` when it is a date of the years 1 to 9999.
fn in_date_range(days: Option<i64>) -> Result<i64> {
    let days = days.ok_or_else(|| out_of_range("date"))?;
    date_text(days).map(|_| days)
}

fn out_of_range(what: &str) -> LimboError {
    sqlstate_error(
        SQLSTATE_DATETIME_FIELD_OVERFLOW,
        format!("{what} out of range"),
        None,
    )
}

fn epoch() -> NaiveDateTime {
    NaiveDate::from_ymd_opt(2000, 1, 1)
        .and_then(|date| date.and_hms_opt(0, 0, 0))
        .expect("2000-01-01 is a date")
}
