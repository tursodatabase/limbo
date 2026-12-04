//! A cursor that the statement moves by hand, and the reads of its row.
//!
//! A row loop (`row_loop.rs`) owns the moves of its cursor. Some code has no
//! such loop: it holds several cursors on one table and moves each of them
//! one row at a time, when a test says so. The operations are:
//! - [`Position`], which puts a cursor on an end of its table;
//! - [`Advance`], which moves a cursor to its next row;
//! - [`SeekFrom`], which puts a cursor on the first row from a rowid;
//! - [`ReadColumns`] and [`ReadTableColumns`], which read columns of the
//!   row that a cursor is on.
//!
//! The lowering does not track the position of a cursor. The site knows
//! that the cursor is on a row when it reads one.
//!
//! The paths in the comments are relative to `core/translate/`.

use super::{
    target::Target,
    val::{OpenCursor, Val, Vals},
    Operation,
};
use crate::{
    turso_assert_eq,
    vdbe::{builder::ProgramBuilder, insn::Insn},
};

/// An end of the rows of a table.
pub enum Place {
    /// The first row. Sites: the cursors of the row buffer of a window.
    First,
}

/// Puts the cursor on the row at `at`, and jumps to `if_empty` when the
/// table has no row.
///
/// Sites: the cursors of the row buffer of a window (`window.rs`): the
/// three frame cursors at the first row of a partition, where the buffer
/// has a row and `if_empty` is the next instruction, and the write cursor
/// at the start of the flush, as the test "the buffer has a row".
pub struct Position {
    pub cursor: OpenCursor,
    pub at: Place,
    pub if_empty: Target,
}

impl Operation for Position {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        match self.at {
            Place::First => program.emit_insn(Insn::Rewind {
                cursor_id: self.cursor.cursor,
                pc_if_empty: self.if_empty.label,
            }),
        }
    }
}

/// Moves the cursor to its next row and jumps to `has_row`. The program
/// continues after this operation when the cursor was on the last row.
///
/// Sites: the frame cursors of a window, and the scan of the frame of an
/// EXCLUDE clause (`window.rs`).
pub struct Advance {
    pub cursor: OpenCursor,
    pub has_row: Target,
}

impl Operation for Advance {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        program.emit_insn(Insn::Next {
            cursor_id: self.cursor.cursor,
            pc_if_next: self.has_row.label,
            fullscan: false,
            is_index: false,
        });
    }
}

/// Puts the table cursor on the first row whose rowid is `rowid` or more,
/// and jumps to `if_none` when the table has no such row.
///
/// Sites: the scan of the frame of an EXCLUDE clause, which starts at the
/// first rowid of the frame (`window.rs`).
pub struct SeekFrom {
    pub cursor: OpenCursor,
    pub rowid: Val,
    pub if_none: Target,
}

impl Operation for SeekFrom {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        program.emit_insn(Insn::SeekGE {
            is_index: false,
            cursor_id: self.cursor.cursor,
            start_reg: self.rowid.reg,
            num_regs: 1,
            target_pc: self.if_none.label,
            eq_only: false,
            null_matching_mask: Default::default(),
        });
    }
}

/// Reads the columns `columns` of the row that the cursor is on into new
/// registers that follow each other. A column is a position in the record
/// of the row.
///
/// Sites: the ORDER BY values of a row of the buffer of a window
/// (`window.rs`).
pub struct ReadColumns<'a> {
    pub cursor: OpenCursor,
    pub columns: &'a [usize],
}

impl Operation for ReadColumns<'_> {
    type Output = Vals;

    fn lower(self, program: &mut ProgramBuilder) -> Vals {
        let start = program.alloc_registers(self.columns.len());
        for (i, column) in self.columns.iter().enumerate() {
            program.emit_insn(Insn::Column {
                cursor_id: self.cursor.cursor,
                column: *column,
                dest: start + i,
                default: None,
            });
        }
        Vals {
            start,
            count: self.columns.len(),
        }
    }
}

/// Reads the columns `columns` of the row that the cursor is on into the
/// registers of `into`, which the site declared.
///
/// This is not [`ReadColumns`]: a column is a column of the table of the
/// cursor, so a rowid alias reads the rowid. Sites: the columns that a
/// window carries from its buffer to the outer query (`window.rs`).
pub struct ReadTableColumns<'a> {
    pub cursor: OpenCursor,
    pub columns: &'a [usize],
    pub into: Vals,
}

impl Operation for ReadTableColumns<'_> {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        turso_assert_eq!(
            self.columns.len(),
            self.into.count,
            "one register for each column"
        );
        for (i, column) in self.columns.iter().enumerate() {
            program.emit_column_or_rowid(self.cursor.cursor, *column, self.into.start + i);
        }
    }
}
