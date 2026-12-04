//! The row of `pg_proc` that runs a call of a string function.
//!
//! FIXME(pg-catalog): This resolves the overloads of the string functions among the rows of pg_proc with a simplified `func_select_candidate`: the implicit casts of `pg_cast`, then the most exact matches, then the conversions to text, then text for an argument of unknown type. A resolver over every function replaces it.

use crate::catalog::pg_type_oid;
use crate::error::not_supported;
use crate::functions::undefined_function;
use crate::operators::{implicitly_casts, operand_oid, operand_type_name};
use crate::procs::PROCS;
use turso_core::ast;
use turso_core::dialect::{
    BuiltinType, ChosenFunction, EngineType, ExprType, ExprTyper, FunctionChoice, OperandType,
};
use turso_core::Result;

const BYTEA: i64 = 17;
const INT8: i64 = 20;
const INT4: i64 = 23;
const TEXT: i64 = 25;
const BPCHAR: i64 = 1042;
const NAME: i64 = 19;
const ANYELEMENT: i64 = 2283;

/// The rows of `pg_proc` that tursopg runs for the string functions, and the
/// function that runs each.
const FUNCTIONS: &[(i64, &str)] = &[
    (720, "byteaoctetlen"),
    (721, "get_byte"),
    (722, "set_byte"),
    (723, "get_bit"),
    (724, "set_bit"),
    (749, "bytea_overlay"),
    (752, "bytea_overlay"),
    (849, "position"),
    (868, "strpos"),
    (870, "lower"),
    (871, "upper"),
    (872, "initcap"),
    (873, "lpad"),
    (874, "rpad"),
    (875, "ltrim"),
    (876, "rtrim"),
    (877, "substr"),
    (878, "translate"),
    (879, "lpad"),
    (880, "rpad"),
    (881, "ltrim"),
    (882, "rtrim"),
    (883, "substr"),
    (884, "btrim"),
    (885, "btrim"),
    (936, "substring"),
    (937, "substring"),
    (1283, "quote_literal"),
    (1285, "quote_literal"),
    (1289, "quote_nullable"),
    (1290, "quote_nullable"),
    (1317, "length"),
    (1318, "bpcharlen"),
    (1367, "bpcharlen"),
    (1369, "character_length"),
    (1372, "bpcharlen"),
    (1374, "octet_length"),
    (1375, "octet_length"),
    (1381, "char_length"),
    (1404, "overlay"),
    (1405, "overlay"),
    (1620, "ascii"),
    (1621, "chr"),
    (1622, "repeat"),
    (1810, "bytea_bit_length"),
    (1811, "bit_length"),
    (1946, "encode"),
    (1947, "decode"),
    (2010, "byteaoctetlen"),
    (2012, "bytea_substr"),
    (2013, "bytea_substr"),
    (2014, "bytea_position"),
    (2015, "bytea_btrim"),
    (2085, "bytea_substr"),
    (2086, "bytea_substr"),
    (2087, "replace"),
    (2088, "split_part"),
    (2311, "md5"),
    (2321, "md5_bytea"),
    (3060, "left"),
    (3061, "right"),
    (3062, "reverse"),
    (3696, "starts_with"),
    (6195, "bytea_ltrim"),
    (6196, "bytea_rtrim"),
    (6198, "unistr"),
    (6382, "bytea_reverse"),
];

/// The functions that have a row for text and a row for bytea.
const TEXT_OR_BYTEA_RESULT: &[&str] = &[
    "substr",
    "substring",
    "overlay",
    "btrim",
    "ltrim",
    "rtrim",
    "reverse",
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
    result: i64,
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
    if row.arg_types.contains(&ANYELEMENT) && operands.iter().any(|o| matches!(o, Operand::Array)) {
        return Err(not_supported(signature(name, args)));
    }
    let function = function_for_collation(function, operands);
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

/// The type of a call of a function in `TEXT_OR_BYTEA_RESULT`, from its argument types.
pub(crate) fn text_or_bytea_call_type(
    name: &str,
    args: &[Box<ast::Expr>],
    typer: &ExprTyper,
) -> Option<ExprType> {
    let name = name.to_ascii_lowercase();
    if !TEXT_OR_BYTEA_RESULT.contains(&name.as_str()) {
        return None;
    }
    let operands: Vec<Operand> = args
        .iter()
        .map(|arg| operand_of_type(&typer.type_of(arg)))
        .collect();
    let row = best_candidate(&name, &operands)?;
    if row.result == BYTEA {
        let type_def = typer.schema().get_type_def_unchecked("bytea")?;
        return Some(ExprType::Custom {
            type_def: type_def.clone(),
            params: Vec::new(),
        });
    }
    Some(ExprType::Builtin(BuiltinType::Text))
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
            result: i64::from(row.prorettype),
        })
        .collect()
}

fn takes(row: &Candidate, operands: &[Operand]) -> bool {
    row.arg_types
        .iter()
        .zip(operands)
        .all(|(expected, operand)| match operand {
            Operand::Unknown => true,
            _ if *expected == ANYELEMENT => true,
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

fn operand_of_type(ty: &ExprType) -> Operand {
    match ty {
        ExprType::Untyped
        | ExprType::Null
        | ExprType::Unknown
        | ExprType::NotKnownYet
        | ExprType::RowValue => Operand::Unknown,
        ExprType::Array { .. } => Operand::Array,
        ExprType::Builtin(BuiltinType::Text) => Operand::Known(TEXT),
        ExprType::Builtin(BuiltinType::Blob) => Operand::Known(BYTEA),
        ExprType::Builtin(BuiltinType::Integer) => Operand::Known(INT4),
        ExprType::Builtin(BuiltinType::Any) => Operand::Unknown,
        ExprType::Builtin(_) => Operand::Unmatchable,
        ExprType::Custom { type_def, .. } => {
            pg_type_oid(&type_def.name).map_or(Operand::Unmatchable, Operand::Known)
        }
    }
}

/// FIXME(pg-collation): a `name` has the C collation, so `lower`, `upper` and `initcap` change ASCII letters only. A collation on each expression replaces this.
fn function_for_collation(function: &str, operands: &[Operand]) -> String {
    let takes_a_name = operands.iter().any(|o| matches!(o, Operand::Known(NAME)));
    match function {
        "lower" | "upper" | "initcap" if takes_a_name => format!("{function}_c"),
        _ => function.to_string(),
    }
}

/// The type that a row of `pg_proc` needs an operand to be cast to.
fn cast_to(expected: i64, operand: Operand) -> Option<ast::Type> {
    let name = match (expected, operand) {
        (TEXT, Operand::Known(BPCHAR)) => "text",
        (ANYELEMENT, Operand::Known(oid)) if oid != TEXT => "text",
        (ANYELEMENT, Operand::Unmatchable) => "text",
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

    #[test]
    fn an_unknown_argument_is_read_as_the_type_of_the_row() {
        let integer_type = || Some("int4".to_string());
        assert_eq!(
            chosen("substr", &[literal(), literal()]),
            (None, vec![None, integer_type()])
        );
        assert_eq!(
            chosen("substr", &[registered("bytea"), integer()]),
            (Some("bytea_substr".to_string()), vec![None, None])
        );
        assert_eq!(
            chosen("btrim", &[registered("bytea"), literal()]),
            (
                Some("bytea_btrim".to_string()),
                vec![None, Some("bytea".to_string())]
            )
        );
        assert_eq!(
            chosen("get_bit", &[OperandType::Unnamed, literal()]),
            (
                None,
                vec![Some("bytea".to_string()), Some("bigint".to_string())]
            )
        );
    }

    #[test]
    fn unknown_arguments_prefer_text() {
        assert_eq!(chosen("btrim", &[literal(), literal()]), (None, vec![]));
        assert_eq!(chosen("position", &[literal(), literal()]), (None, vec![]));
        assert_eq!(
            chosen("position", &[registered("bytea"), literal()]),
            (
                Some("bytea_position".to_string()),
                vec![None, Some("bytea".to_string())]
            )
        );
    }

    #[test]
    fn a_bpchar_is_cast_to_text_where_the_row_takes_text() {
        assert_eq!(
            chosen("lower", &[registered("bpchar")]),
            (None, vec![Some("text".to_string())])
        );
        assert_eq!(
            chosen("lpad", &[registered("bpchar"), integer()]),
            (None, vec![Some("text".to_string()), None])
        );
    }

    #[test]
    fn quote_literal_takes_the_text_of_any_other_type() {
        assert_eq!(chosen("quote_literal", &[text()]), (None, vec![]));
        assert_eq!(
            chosen("quote_literal", &[registered("boolean")]),
            (None, vec![Some("text".to_string())])
        );
        assert_eq!(
            chosen("quote_nullable", &[integer()]),
            (None, vec![Some("text".to_string())])
        );
        assert_eq!(
            chosen("quote_literal", &[registered("bpchar")]),
            (None, vec![Some("text".to_string())])
        );
    }

    #[test]
    fn varchar_and_name_run_as_text_without_a_cast() {
        assert_eq!(
            chosen(
                "replace",
                &[registered("varchar"), registered("name"), text()]
            ),
            (None, vec![])
        );
    }

    #[test]
    fn an_integer_that_is_not_an_integer_has_no_row() {
        for ty in ["bigint", "numeric", "float8"] {
            let error = choice("repeat", &[text(), registered(ty)])
                .unwrap_err()
                .to_string();
            assert!(error.contains("does not exist"), "{ty}: {error}");
        }
        assert!(choice("repeat", &[text(), registered("smallint")]).is_ok());
        assert!(choice("get_bit", &[registered("bytea"), registered("bigint")]).is_ok());
    }

    #[test]
    fn a_name_has_the_collation_c() {
        for function in ["lower", "upper", "initcap"] {
            assert_eq!(
                chosen(function, &[registered("name")]).0,
                Some(format!("{function}_c"))
            );
            assert_eq!(chosen(function, &[registered("varchar")]).0, None);
        }
    }

    #[test]
    fn a_row_that_tursopg_does_not_run_is_refused() {
        let error = choice("get_bit", &[literal(), integer()])
            .unwrap_err()
            .to_string();
        assert!(error.contains("function get_bit(unknown, integer) is not supported"));
        let array = OperandType::Engine {
            ty: EngineType::Integer,
            array_dimensions: 1,
        };
        let error = choice("quote_literal", &[array]).unwrap_err().to_string();
        assert!(error.contains("is not supported"));
    }
}
