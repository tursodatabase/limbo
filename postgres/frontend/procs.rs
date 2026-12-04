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
    320,  // width_bucket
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
    720,  // octet_length
    721,  // get_byte
    722,  // set_byte
    723,  // get_bit
    724,  // set_bit
    730,  // text
    749,  // overlay
    752,  // overlay
    753,  // trunc
    849,  // position
    868,  // strpos
    870,  // lower
    871,  // upper
    872,  // initcap
    873,  // lpad
    874,  // rpad
    875,  // ltrim
    876,  // rtrim
    877,  // substr
    878,  // translate
    879,  // lpad
    880,  // rpad
    881,  // ltrim
    882,  // rtrim
    883,  // substr
    884,  // btrim
    885,  // btrim
    927,  // network_sub
    928,  // network_subeq
    929,  // network_sup
    930,  // network_supeq
    936,  // substring
    937,  // substring
    940,  // mod
    941,  // mod
    947,  // mod
    1081, // format_type
    1194, // log10
    1282, // quote_ident
    1283, // quote_literal
    1285, // quote_literal
    1289, // quote_nullable
    1290, // quote_nullable
    1299, // now
    1317, // length
    1318, // length
    1340, // log
    1341, // ln
    1342, // round
    1343, // trunc
    1344, // sqrt
    1345, // cbrt
    1346, // pow
    1347, // exp
    1362, // hostmask
    1367, // character_length
    1368, // power
    1369, // character_length
    1372, // char_length
    1374, // octet_length
    1375, // octet_length
    1376, // factorial
    1381, // char_length
    1387, // pg_get_constraintdef
    1394, // abs
    1395, // abs
    1396, // abs
    1397, // abs
    1398, // abs
    1404, // overlay
    1405, // overlay
    1481, // log10
    1598, // random
    1600, // asin
    1601, // acos
    1602, // atan
    1603, // atan2
    1604, // sin
    1605, // cos
    1606, // tan
    1607, // cot
    1608, // degrees
    1609, // radians
    1610, // pi
    1620, // ascii
    1621, // chr
    1622, // repeat
    1703, // numeric
    1705, // abs
    1706, // sign
    1707, // round
    1708, // round
    1709, // trunc
    1710, // trunc
    1711, // ceil
    1712, // floor
    1715, // cidr
    1728, // mod
    1730, // sqrt
    1732, // exp
    1734, // ln
    1736, // log
    1738, // pow
    1741, // log
    1810, // bit_length
    1811, // bit_length
    1946, // encode
    1947, // decode
    1973, // div
    2005, // bytealike
    2006, // byteanlike
    2010, // length
    2011, // byteacat
    2012, // substring
    2013, // substring
    2014, // position
    2015, // btrim
    2085, // substr
    2086, // substr
    2087, // replace
    2088, // split_part
    2167, // ceiling
    2169, // power
    2170, // width_bucket
    2308, // ceil
    2309, // floor
    2310, // sign
    2311, // md5
    2320, // ceiling
    2321, // md5
    2462, // sinh
    2463, // cosh
    2464, // tanh
    2465, // asinh
    2466, // acosh
    2467, // atanh
    2508, // pg_get_constraintdef
    2627, // inetnot
    2628, // inetand
    2629, // inetor
    2630, // inetpl
    2632, // inetmi_int8
    2633, // inetmi
    2731, // asind
    2732, // acosd
    2733, // atand
    2734, // atan2d
    2735, // sind
    2736, // cosd
    2737, // tand
    2738, // cotd
    3058, // concat
    3059, // concat_ws
    3060, // left
    3061, // right
    3062, // reverse
    3281, // scale
    3539, // format
    3540, // format
    3551, // network_overlap
    3696, // starts_with
    3810, // pg_is_in_recovery
    4063, // inet_merge
    4071, // inet_same_family
    4112, // trunc
    5042, // min_scale
    5043, // trim_scale
    5044, // gcd
    5045, // gcd
    5046, // lcm
    5047, // lcm
    5048, // gcd
    5049, // lcm
    6195, // ltrim
    6196, // rtrim
    6198, // unistr
    6367, // bytea
    6368, // bytea
    6369, // bytea
    6370, // int2
    6371, // int4
    6372, // int8
    6382, // reverse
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
