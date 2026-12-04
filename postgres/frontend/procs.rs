//! The rows of `pg_proc` for the functions that tursopg executes.

use std::sync::LazyLock;
use turso_pg_catalog::PG_PROC;

/// A row of `pg_proc`. A type is the `oid` of its `pg_type` row.
pub(crate) struct Proc {
    pub oid: i64,
    pub name: &'static str,
    pub kind: &'static str,
    pub leakproof: bool,
    pub strict: bool,
    pub returns_set: bool,
    pub volatility: &'static str,
    pub parallel: &'static str,
    pub cost: f64,
    pub rows: f64,
    pub variadic_type: i64,
    pub arg_types: Vec<i64>,
    pub result: i64,
    pub source: &'static str,
}

/// The `oid` of each row of PostgreSQL's `pg_proc` that tursopg executes. A
/// function has a row here when the frontend implements it, and not when
/// it only runs through the engine.
const NATIVE: &[u32] = &[
    384,  // array_to_string
    395,  // array_to_string
    598,  // abbrev
    599,  // abbrev
    605,  // set_masklen
    635,  // set_masklen
    668,  // bpchar
    669,  // varchar
    683,  // network
    696,  // netmask
    697,  // masklen
    698,  // broadcast
    699,  // host
    711,  // family
    730,  // text
    927,  // network_sub
    928,  // network_subeq
    929,  // network_sup
    930,  // network_supeq
    1081, // format_type
    1282, // quote_ident
    1299, // now
    1362, // hostmask
    1387, // pg_get_constraintdef
    1598, // random
    1703, // numeric
    1715, // cidr
    2005, // bytealike
    2006, // byteanlike
    2011, // byteacat
    2508, // pg_get_constraintdef
    2627, // inetnot
    2628, // inetand
    2629, // inetor
    2630, // inetpl
    2632, // inetmi_int8
    2633, // inetmi
    3058, // concat
    3059, // concat_ws
    3539, // format
    3540, // format
    3551, // network_overlap
    3810, // pg_is_in_recovery
    4063, // inet_merge
    4071, // inet_same_family
    6367, // bytea
    6368, // bytea
    6369, // bytea
    6370, // int2
    6371, // int4
    6372, // int8
];

/// The rows of the functions in [NATIVE], as PostgreSQL 18 has them.
pub(crate) static PROCS: LazyLock<Vec<Proc>> = LazyLock::new(|| {
    NATIVE
        .iter()
        .map(|oid| {
            let row = PG_PROC
                .binary_search_by_key(oid, |row| row.oid)
                .map(|position| &PG_PROC[position])
                .unwrap_or_else(|_| panic!("pg_proc has no row with oid {oid}"));
            Proc {
                oid: i64::from(row.oid),
                name: row.proname,
                kind: kind_text(row.prokind),
                leakproof: row.proleakproof,
                strict: row.proisstrict,
                returns_set: row.proretset,
                volatility: volatility_text(row.provolatile),
                parallel: parallel_text(row.proparallel),
                cost: f64::from(row.procost),
                rows: f64::from(row.prorows),
                variadic_type: i64::from(row.provariadic),
                arg_types: row.proargtypes.iter().map(|oid| i64::from(*oid)).collect(),
                result: i64::from(row.prorettype),
                source: row.prosrc,
            }
        })
        .collect()
});

fn kind_text(kind: char) -> &'static str {
    match kind {
        'f' => "f",
        'a' => "a",
        'w' => "w",
        'p' => "p",
        other => unreachable!("prokind {other}"),
    }
}

fn volatility_text(volatility: char) -> &'static str {
    match volatility {
        'i' => "i",
        's' => "s",
        'v' => "v",
        other => unreachable!("provolatile {other}"),
    }
}

fn parallel_text(parallel: char) -> &'static str {
    match parallel {
        's' => "s",
        'r' => "r",
        'u' => "u",
        other => unreachable!("proparallel {other}"),
    }
}

/// Whether the function `name` has a row in `PROCS`. The engine does not run
/// a function of the SQLite functions of that name.
pub(crate) fn is_native(name: &str) -> bool {
    PROCS
        .iter()
        .any(|proc| proc.name.eq_ignore_ascii_case(name))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_native_oid_is_a_function_row() {
        for proc in PROCS.iter() {
            assert_eq!(proc.kind, "f", "{} is not a function", proc.name);
        }
    }

    #[test]
    fn the_oids_are_unique_and_sorted() {
        assert!(NATIVE.windows(2).all(|pair| pair[0] < pair[1]));
    }
}
