//! A value in a register of its own, for later operations to name.

use super::{row::Value, Operation};
use crate::{
    turso_assert, turso_assert_eq,
    vdbe::{builder::ProgramBuilder, insn::Insn},
};

/// A value that an earlier operation made, for a later operation to name.
#[derive(Debug, Clone, Copy)]
pub struct Val {
    pub(super) reg: usize,
}

/// Puts the value in a new register and gives its handle. For a value that more
/// than one later operation names: a write stores it, and a change of the
/// in-memory catalog reads it back.
pub struct NewVal(pub Value);

impl Operation for NewVal {
    type Output = Val;

    fn lower(self, program: &mut ProgramBuilder) -> Val {
        turso_assert_eq!(self.0.columns(), 1, "a handle names a value of one column");
        let reg = program.alloc_register();
        self.0.lower(program, reg);
        Val { reg }
    }
}

impl Val {
    /// A seam of the migration: the handle of a register that hand-written
    /// code allocated. An operation can then read the register, or write it
    /// with [`Store`].
    ///
    /// A use of this function is a place where a raw register still crosses
    /// into the operations, for example a root page register that crosses
    /// the `Catalog` trait. Count the uses with `rg 'seam_from_register'`.
    /// The count can only go down.
    pub(crate) fn seam_from_register(reg: usize) -> Self {
        Self { reg }
    }

    /// A seam of the migration: the register of the value, for
    /// hand-written code that reads it. Sites: the root pages of the types
    /// table and its index when the statement creates them
    /// (`schema/sqlite_schema_rows.rs`), which the hand-written write of
    /// the row and its index entry opens. Count the uses with
    /// `rg 'seam_to_register'`. The count can only go down.
    pub(crate) fn seam_to_register(self) -> usize {
        self.reg
    }
}

/// Writes the value to the register of `into`. The value that was there is
/// lost.
///
/// Only for a handle of [`Val::seam_from_register`]: hand-written code
/// shares the register with a later instruction, so the value cannot get a
/// register of its own. Sites: the first scratch register of DROP TABLE
/// (`core/translate/schema/sqlite_schema_rows.rs`).
pub struct Store {
    pub into: Val,
    pub value: Value,
}

impl Operation for Store {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        turso_assert_eq!(
            self.value.columns(),
            1,
            "a handle names a value of one column"
        );
        self.value.lower(program, self.into.reg);
    }
}

/// Puts the value in a new register and gives its handle, as [`NewVal`]
/// does, and marks the instruction as a constant. The program then sets the
/// value once, after all other instructions, also when the operation runs
/// inside a loop.
///
/// The constants of a program are set in the order in which they were made.
pub struct NewConstant(pub Value);

impl Operation for NewConstant {
    type Output = Val;

    fn lower(self, program: &mut ProgramBuilder) -> Val {
        turso_assert!(
            matches!(self.0, Value::Text(_) | Value::Int(_) | Value::Null),
            "a constant is a value that one instruction with no input gives"
        );
        let reg = program.alloc_register();
        self.0.lower(program, reg);
        program.mark_last_insn_constant();
        Val { reg }
    }
}

/// A cursor that is open.
#[derive(Debug, Clone, Copy)]
pub struct OpenCursor {
    pub(super) cursor: usize,
}

impl OpenCursor {
    /// A seam of the migration: the handle of a cursor that hand-written
    /// code allocated and opened.
    ///
    /// A use of this function is a place where a raw cursor number still
    /// crosses into the operations, for example the `sqlite_schema` cursor
    /// of `CmdContext`. Count the uses with `rg 'seam_from_cursor_id'`. The
    /// count can only go down.
    pub(crate) fn seam_from_cursor_id(cursor: usize) -> Self {
        Self { cursor }
    }
}

/// Values in registers that follow each other, for example the key of an
/// index or the columns of a row image.
#[derive(Debug, Clone, Copy)]
pub struct Vals {
    pub(super) start: usize,
    pub(super) count: usize,
}

impl Vals {
    /// A seam of the migration: the handle of `count` registers from `start`
    /// that hand-written code allocated. The statements that write rows keep
    /// the row image and the index keys in such registers.
    ///
    /// Count the uses with `rg 'seam_from_registers'`. The count can only go
    /// down.
    pub(crate) fn seam_from_registers(start: usize, count: usize) -> Self {
        Self { start, count }
    }

    /// The value at `index`.
    pub fn at(self, index: usize) -> Val {
        turso_assert!(index < self.count, "the index is inside the values");
        Val {
            reg: self.start + index,
        }
    }

    /// The first `count` values.
    pub fn first(self, count: usize) -> Vals {
        turso_assert!(count <= self.count, "the part is inside the values");
        Vals {
            start: self.start,
            count,
        }
    }
}

/// Gives `0` new registers that follow each other and that have no value
/// yet, and their handle. Later operations write them.
///
/// Sites: the registers of a window: the accumulators and the results of
/// its functions, the columns that it carries from its source to the outer
/// query, and the ORDER BY values of the source row (`window.rs`).
pub struct DeclareVals(pub usize);

impl Operation for DeclareVals {
    type Output = Vals;

    fn lower(self, program: &mut ProgramBuilder) -> Vals {
        Vals {
            start: program.alloc_registers(self.0),
            count: self.0,
        }
    }
}

/// Copies the value `from` to the register of `into`.
///
/// Sites: the ORDER BY values of the source row of a window, which stand in
/// the order of the source columns and are copied into the order of the
/// ORDER BY terms (`window.rs`).
pub struct CopyVal {
    pub from: Val,
    pub into: Val,
}

impl Operation for CopyVal {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        program.emit_insn(Insn::Copy {
            src_reg: self.from.reg,
            dst_reg: self.into.reg,
            extra_amount: 0,
        });
    }
}

/// Gives a new register that has no value yet, and its handle. A later
/// operation writes it, for example a scan that reads a rowid into it with
/// `RowidRead::Into`.
///
/// For a register that more than one operation of a statement writes.
/// Sites: the register that each delete of a view row of one statement
/// reads the rowid into (`CmdContext` in `core/dialect/catalog.rs`).
pub struct DeclareVal;

impl Operation for DeclareVal {
    type Output = Val;

    fn lower(self, program: &mut ProgramBuilder) -> Val {
        Val {
            reg: program.alloc_register(),
        }
    }
}
