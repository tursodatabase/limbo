//! The row of `pg_proc` that runs a call of a string function.
//!
//! FIXME(pg-catalog): This resolves the overloads of the string functions among the rows of pg_proc with a simplified `func_select_candidate`: the implicit casts of `pg_cast`, then the most exact matches, then the conversions to text, then text for an argument of unknown type. A resolver over every function replaces it.

use crate::error::not_supported;
use crate::functions::undefined_function;
use crate::operators::{implicitly_casts, operand_oid, operand_type_name};
use crate::procs::PROCS;
use turso_core::ast;
use turso_core::dialect::{ChosenFunction, EngineType, FunctionChoice, OperandType};
use turso_core::Result;

const BYTEA: i64 = 17;
const INT8: i64 = 20;
const INT4: i64 = 23;
const TEXT: i64 = 25;
const BPCHAR: i64 = 1042;

/// The rows of `pg_proc` that tursopg runs for the string functions, and the
/// function that runs each.
const FUNCTIONS: &[(i64, &str)] = &[
    (720, "byteaoctetlen"),
    (1317, "length"),
    (1318, "bpcharlen"),
    (1367, "bpcharlen"),
    (1369, "character_length"),
    (1372, "bpcharlen"),
    (1374, "octet_length"),
    (1375, "octet_length"),
    (1381, "char_length"),
    (1810, "bytea_bit_length"),
    (1811, "bit_length"),
    (2010, "byteaoctetlen"),
];

/// What a call knows about an operand.
#[derive(Clone, Copy)]
enum Operand {
    /// A string literal, a parameter or NULL: it takes the type of the row.
    Unknown,
    /// The type with this `oid`.
    Known(i64),
    /// An array.
    Array,
    /// A type that no row of a string function takes.
    Unmatchable,
}

/// A row of `pg_proc` that the call may run.
struct Candidate {
    oid: i64,
    arg_types: Vec<i64>,
}

/// The choice of a call of a string function, or None for another function.
pub(crate) fn choose_string_function(
    name: &str,
    args: &[OperandType],
) -> Option<Result<FunctionChoice>> {
    if !is_string_function_name(name) {
        return None;
    }
    let operands: Vec<Operand> = args.iter().map(operand).collect();
    Some(choose_row(name, &operands, args))
}

/// Whether `name` is a string function.
pub(crate) fn is_string_function_name(name: &str) -> bool {
    FUNCTIONS.iter().any(|(oid, _)| {
        PROCS
            .iter()
            .any(|row| row.oid == *oid && row.name.eq_ignore_ascii_case(name))
    })
}

fn choose_row(name: &str, operands: &[Operand], args: &[OperandType]) -> Result<FunctionChoice> {
    let Some(row) = best_candidate(name, operands) else {
        return Err(undefined(name, args));
    };
    let Some((_, function)) = FUNCTIONS.iter().find(|(oid, _)| *oid == row.oid) else {
        return Err(not_supported(signature(name, args)));
    };
    let function = function.to_string();
    let cast_args: Vec<Option<ast::Type>> = row
        .arg_types
        .iter()
        .zip(operands)
        .map(|(expected, operand)| cast_to(*expected, *operand))
        .collect();
    if function == name && cast_args.iter().all(Option::is_none) {
        return Ok(FunctionChoice::LeftToTheEngine);
    }
    Ok(FunctionChoice::Chosen(ChosenFunction {
        function: (function != name).then(|| function.to_string()),
        cast_args,
        cast_result: None,
    }))
}

/// The row of `pg_proc` that runs a call of `name` with these operands.
fn best_candidate(name: &str, operands: &[Operand]) -> Option<Candidate> {
    let mut best: Option<Candidate> = None;
    for row in candidates(name, operands.len()) {
        if takes(&row, operands)
            && best
                .as_ref()
                .is_none_or(|best| fit(&row, operands) > fit(best, operands))
        {
            best = Some(row);
        }
    }
    best
}

/// The rows of PostgreSQL that may run a call, those that tursopg does not run too.
fn candidates(name: &str, argument_count: usize) -> Vec<Candidate> {
    turso_pg_catalog::PG_PROC
        .iter()
        .filter(|row| row.proname == name && usize::try_from(row.pronargs) == Ok(argument_count))
        .map(|row| Candidate {
            oid: i64::from(row.oid),
            arg_types: row.proargtypes.iter().map(|oid| i64::from(*oid)).collect(),
        })
        .collect()
}

fn takes(row: &Candidate, operands: &[Operand]) -> bool {
    row.arg_types
        .iter()
        .zip(operands)
        .all(|(expected, operand)| match operand {
            Operand::Unknown => true,
            Operand::Known(oid) => implicitly_casts(*oid, *expected),
            Operand::Array | Operand::Unmatchable => false,
        })
}

/// How well a row fits the operands, as `func_select_candidate` ranks it.
fn fit(row: &Candidate, operands: &[Operand]) -> (usize, usize, usize) {
    let mut exact = 0;
    let mut to_text = 0;
    let mut unknown_as_text = 0;
    for (expected, operand) in row.arg_types.iter().zip(operands) {
        match operand {
            Operand::Known(oid) if oid == expected => exact += 1,
            Operand::Known(_) if *expected == TEXT => to_text += 1,
            Operand::Unknown if *expected == TEXT => unknown_as_text += 1,
            _ => {}
        }
    }
    (exact, to_text, unknown_as_text)
}

/// The type that a row of `pg_proc` needs an operand to be cast to.
fn cast_to(expected: i64, operand: Operand) -> Option<ast::Type> {
    let name = match (expected, operand) {
        (TEXT, Operand::Known(BPCHAR)) => "text",
        (BYTEA, Operand::Unknown) => "bytea",
        (INT4, Operand::Unknown) => "int4",
        (INT8, Operand::Unknown) => "bigint",
        _ => return None,
    };
    Some(ast::Type {
        name: name.to_string(),
        size: None,
        array_dimensions: 0,
    })
}

fn operand(arg: &OperandType) -> Operand {
    match arg {
        OperandType::StringLiteral(_) | OperandType::Untyped | OperandType::Unnamed => {
            Operand::Unknown
        }
        OperandType::Engine {
            ty: EngineType::Blob,
            array_dimensions: 0,
        } => Operand::Known(BYTEA),
        _ => match operand_oid(arg) {
            Some((oid, 0)) => Operand::Known(oid),
            Some(_) => Operand::Array,
            None => Operand::Unmatchable,
        },
    }
}

fn signature(name: &str, args: &[OperandType]) -> String {
    let names: Vec<String> = args.iter().map(operand_type_name).collect();
    format!("function {name}({})", names.join(", "))
}

fn undefined(name: &str, args: &[OperandType]) -> turso_core::LimboError {
    let names: Vec<String> = args.iter().map(operand_type_name).collect();
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    undefined_function(name, &names)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::procs::PROCS;

    fn registered(name: &str) -> OperandType {
        OperandType::Registered(ast::Type {
            name: name.to_string(),
            size: None,
            array_dimensions: 0,
        })
    }

    fn text() -> OperandType {
        OperandType::Engine {
            ty: EngineType::Text,
            array_dimensions: 0,
        }
    }

    fn integer() -> OperandType {
        OperandType::Engine {
            ty: EngineType::Integer,
            array_dimensions: 0,
        }
    }

    fn literal() -> OperandType {
        OperandType::StringLiteral("x".to_string())
    }

    fn choice(name: &str, args: &[OperandType]) -> Result<FunctionChoice> {
        choose_string_function(name, args).expect("a string function")
    }

    fn chosen(name: &str, args: &[OperandType]) -> (Option<String>, Vec<Option<String>>) {
        match choice(name, args).unwrap() {
            FunctionChoice::Chosen(chosen) => (
                chosen.function,
                chosen
                    .cast_args
                    .into_iter()
                    .map(|ty| ty.map(|ty| ty.name))
                    .collect(),
            ),
            FunctionChoice::LeftToTheEngine => (None, vec![]),
        }
    }

    #[test]
    fn every_function_has_a_row_that_tursopg_runs() {
        for (oid, _) in FUNCTIONS {
            assert!(PROCS.iter().any(|row| row.oid == *oid), "oid {oid}");
        }
        for row in PROCS.iter().filter(|row| is_string_function_name(row.name)) {
            assert!(
                FUNCTIONS.iter().any(|(oid, _)| *oid == row.oid),
                "oid {}",
                row.oid
            );
        }
    }

    #[test]
    fn a_text_argument_runs_the_function_of_the_name() {
        assert_eq!(chosen("length", &[text()]).0, None);
        assert_eq!(chosen("length", &[registered("varchar")]).0, None);
        assert_eq!(chosen("length", &[registered("name")]).0, None);
        assert_eq!(chosen("length", &[literal()]).0, None);
        assert_eq!(chosen("length", &[OperandType::Unnamed]).0, None);
    }

    #[test]
    fn a_bpchar_runs_the_function_of_its_own_row() {
        assert_eq!(
            chosen("length", &[registered("bpchar")]).0.as_deref(),
            Some("bpcharlen")
        );
        assert_eq!(
            chosen("character_length", &[registered("bpchar")])
                .0
                .as_deref(),
            Some("bpcharlen")
        );
        assert_eq!(chosen("octet_length", &[registered("bpchar")]).0, None);
    }

    #[test]
    fn a_bytea_runs_the_function_of_bytea() {
        assert_eq!(
            chosen("length", &[registered("bytea")]).0.as_deref(),
            Some("byteaoctetlen")
        );
        assert_eq!(
            chosen("bit_length", &[registered("bytea")]).0.as_deref(),
            Some("bytea_bit_length")
        );
    }

    #[test]
    fn a_type_that_does_not_cast_to_text_has_no_row() {
        for arg in [
            integer(),
            registered("uuid"),
            registered("date"),
            registered("inet"),
            OperandType::Engine {
                ty: EngineType::Decimal,
                array_dimensions: 0,
            },
        ] {
            let error = choice("char_length", &[arg]).unwrap_err().to_string();
            assert!(error.contains("does not exist"), "{error}");
        }
    }

    #[test]
    fn a_call_with_another_number_of_arguments_has_no_row() {
        let error = choice("length", &[text(), text()]).unwrap_err().to_string();
        assert!(error.contains("function length(text, text) does not exist"));
        let error = choice("length", &[registered("bytea"), registered("name")])
            .unwrap_err()
            .to_string();
        assert!(error.contains("function length(bytea, name) is not supported"));
    }
}
