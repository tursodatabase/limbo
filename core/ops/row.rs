//! A result row whose values the translator knows, or that one instruction
//! gives.

use super::{val::Val, Operation};
use crate::{
    storage::wal::CheckpointMode,
    turso_assert, turso_assert_eq,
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

/// One column of a row, or some columns that follow each other and that one
/// instruction fills.
#[derive(Debug, Clone)]
pub enum Value {
    Int(i64),
    /// An integer that the `Int64` instruction writes. `Int` uses the
    /// `Integer` instruction.
    Int64(i64),
    Text(String),
    Null,
    /// A copy of a value that an earlier operation made.
    Of(Val),
    /// The texts of the parts, joined from left to right. The first part is
    /// written to the column, and each later part is joined to it there. A
    /// part that is [`Value::Of`] is read where it is. Each other later part
    /// gets a register of its own.
    Concat(Vec<Value>),
    /// `columns` columns that one `Null` instruction fills.
    Nulls {
        columns: usize,
    },
    /// The 3 columns that a checkpoint of database `db` gives: busy, log and
    /// checkpointed.
    Checkpoint {
        db: usize,
        mode: CheckpointMode,
    },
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
    /// The number of columns that the value fills.
    pub(super) fn columns(&self) -> usize {
        match self {
            Self::Nulls { columns } => *columns,
            Self::Checkpoint { .. } => 3,
            Self::Int(_)
            | Self::Int64(_)
            | Self::Text(_)
            | Self::Null
            | Self::Of(_)
            | Self::Concat(_)
            | Self::Cookie { .. }
            | Self::PageCount { .. }
            | Self::JournalMode { .. }
            | Self::MaxPageCount { .. } => 1,
        }
    }

    /// Writes the value to the registers from `dest`.
    pub(super) fn lower(self, program: &mut ProgramBuilder, dest: usize) {
        let parts = match self {
            Self::Concat(parts) => parts,
            one => return one.lower_one(program, dest),
        };
        let mut parts = parts.into_iter();
        let first = parts.next();
        turso_assert!(first.is_some(), "a joined text has one part or more");
        if let Some(first) = first {
            first.lower(program, dest);
        }
        for part in parts {
            turso_assert_eq!(part.columns(), 1, "a part of a text is one value");
            let rhs = match part {
                Self::Of(val) => val.reg,
                part => {
                    let reg = program.alloc_register();
                    part.lower(program, reg);
                    reg
                }
            };
            program.emit_insn(Insn::Concat {
                lhs: dest,
                rhs,
                dest,
            });
        }
    }

    /// Writes a value that one instruction gives.
    fn lower_one(self, program: &mut ProgramBuilder, dest: usize) {
        program.emit_insn(match self {
            Self::Concat(_) => unreachable!("lower writes a joined text"),
            Self::Of(val) => Insn::Copy {
                src_reg: val.reg,
                dst_reg: dest,
                extra_amount: 0,
            },
            Self::Int(value) => Insn::Integer { value, dest },
            Self::Int64(value) => Insn::Int64 {
                _p1: 0,
                out_reg: dest,
                _p3: 0,
                value,
            },
            Self::Text(value) => Insn::String8 { value, dest },
            Self::Null => Insn::Null {
                dest,
                dest_end: None,
            },
            Self::Nulls { columns } => {
                turso_assert!(columns > 0, "a value fills one column or more");
                Insn::Null {
                    dest,
                    dest_end: Some(dest + columns - 1),
                }
            }
            Self::Checkpoint { db, mode } => Insn::Checkpoint {
                database: db,
                checkpoint_mode: mode,
                dest,
            },
            Self::Cookie { db, cookie } => Insn::ReadCookie { db, dest, cookie },
            Self::PageCount { db } => Insn::PageCount { db, dest },
            Self::JournalMode { db, new_mode } => Insn::JournalMode { db, dest, new_mode },
            Self::MaxPageCount { db, new_max } => Insn::MaxPgcnt { db, dest, new_max },
        });
    }
}

/// Gives one row to the caller of the statement.
///
/// The lowering writes each value to its columns, in the order of the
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
    /// lost. `values` must fill each column of `row`.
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
        let columns: usize = values.iter().map(Value::columns).sum();
        let row = match self.into {
            Some(row) => row,
            None => RowBuffer::declare(program, columns),
        };
        turso_assert_eq!(
            columns,
            row.columns,
            "the values of a row must fill each of its columns"
        );
        let mut column = 0;
        for value in values {
            let width = value.columns();
            value.lower(program, row.start + column);
            column += width;
        }
        program.emit_insn(Insn::ResultRow {
            start_reg: row.start,
            count: row.columns,
        });
    }
}
