//! A result row whose values the translator knows, or that one instruction
//! gives.

use super::Operation;
use crate::{
    turso_assert_eq,
    vdbe::{
        builder::ProgramBuilder,
        insn::{Cookie, Insn},
    },
};

/// The registers of a result row. They follow each other, as `ResultRow`
/// needs.
#[derive(Debug, Clone, Copy)]
pub struct RowBuffer {
    start: usize,
    columns: usize,
}

impl RowBuffer {
    pub(super) fn declare(program: &mut ProgramBuilder, columns: usize) -> Self {
        Self {
            start: program.alloc_registers(columns),
            columns,
        }
    }
}

/// One column of a row.
#[derive(Debug, Clone)]
pub enum Value {
    Int(i64),
    Text(String),
    /// The value of a cookie of the header of database `db`.
    Cookie {
        db: usize,
        cookie: Cookie,
    },
    /// The number of pages of database `db`.
    PageCount {
        db: usize,
    },
    /// The journal mode of database `db`. `Some` sets the mode first.
    JournalMode {
        db: usize,
        new_mode: Option<String>,
    },
    /// The largest page count that database `db` allows. A `new_max` that is
    /// not zero sets it first.
    MaxPageCount {
        db: usize,
        new_max: usize,
    },
}

impl From<i64> for Value {
    fn from(value: i64) -> Self {
        Self::Int(value)
    }
}

impl From<bool> for Value {
    fn from(value: bool) -> Self {
        Self::Int(value as i64)
    }
}

impl From<String> for Value {
    fn from(value: String) -> Self {
        Self::Text(value)
    }
}

impl From<&str> for Value {
    fn from(value: &str) -> Self {
        Self::Text(value.to_string())
    }
}

impl Value {
    fn lower(self, program: &mut ProgramBuilder, dest: usize) {
        program.emit_insn(match self {
            Self::Int(value) => Insn::Integer { value, dest },
            Self::Text(value) => Insn::String8 { value, dest },
            Self::Cookie { db, cookie } => Insn::ReadCookie { db, dest, cookie },
            Self::PageCount { db } => Insn::PageCount { db, dest },
            Self::JournalMode { db, new_mode } => Insn::JournalMode { db, dest, new_mode },
            Self::MaxPageCount { db, new_max } => Insn::MaxPgcnt { db, dest, new_max },
        });
    }
}

/// Gives one row to the caller of the statement.
///
/// The lowering writes each value to its column, in the order of the
/// columns, and then emits `ResultRow`.
pub struct EmitRow<V> {
    into: Option<RowBuffer>,
    values: V,
}

impl<V: IntoIterator<Item = Value>> EmitRow<V> {
    /// A row with registers of its own.
    pub fn once(values: V) -> Self {
        Self { into: None, values }
    }

    /// A row in the registers of `row`. The values of the row before it are
    /// lost. `values` must have one value for each column of `row`.
    pub fn into(row: RowBuffer, values: V) -> Self {
        Self {
            into: Some(row),
            values,
        }
    }
}

impl<V: IntoIterator<Item = Value>> Operation for EmitRow<V> {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        let values: Vec<Value> = self.values.into_iter().collect();
        let row = match self.into {
            Some(row) => row,
            None => RowBuffer::declare(program, values.len()),
        };
        turso_assert_eq!(
            values.len(),
            row.columns,
            "a row needs one value for each of its columns"
        );
        for (column, value) in values.into_iter().enumerate() {
            value.lower(program, row.start + column);
        }
        program.emit_insn(Insn::ResultRow {
            start_reg: row.start,
            count: row.columns,
        });
    }
}
