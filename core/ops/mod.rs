//! Operations: what translator code wants, as data.
//!
//! Translator code emits bytecode by hand today, with registers, labels and
//! cursors that the author manages. This module is the start of a layer that
//! takes that work away. Translator code builds an operation, which is a
//! value that says what it wants, and gives it to [`Scope::run`]. The
//! lowering of the operation, in this folder, is the only code that names a
//! register.
//!
//! `SPEC.md` in this folder is the plan for the layer and says what is
//! implemented.

pub mod aggregate;
pub mod control;
pub mod coroutine;
pub mod cursor_move;
pub mod env;
pub mod eval;
pub mod function_call;
pub mod hash_join;
pub mod index_build;
pub mod integrity;
pub mod new_row;
pub mod operator;
pub mod plain_rows;
pub mod query_source;
mod row;
pub mod row_loop;
pub mod row_write;
pub mod rowid_watermark;
pub mod scan;
pub mod schema_change;
pub mod schema_memory;
pub mod seek;
pub mod sequence_rows;
pub mod sink;
pub mod slot;
pub mod stat_rows;
pub mod state;
pub mod statement;
pub mod subroutine;
pub mod table_rows;
pub mod table_storage;
pub mod target;
pub mod temp_store;
mod val;
pub mod validate;
pub mod window_frame;

pub use control::{Block, Opens, Part, Repeat, TryOpens};
pub use row::{EmitRow, RowBuffer, Value};
pub use target::{Jump, NewTarget, PlaceTarget, PlaceWith, Target};
pub use val::{CopyVal, DeclareVal, DeclareVals};
pub use val::{NewConstant, NewVal, OpenCursor, Store, Val, Vals};

use crate::vdbe::builder::ProgramBuilder;

/// Something that translator code wants done, as data.
pub trait Operation {
    /// What the operation gives back, as handles. A handle does not show its
    /// register.
    type Output;

    /// Emits the bytecode of the operation. Only [`Scope::run`] calls this.
    fn lower(self, program: &mut ProgramBuilder) -> Self::Output;
}

/// The place where operations run. It holds the program and does not give
/// it out, so code that has only a `Scope` cannot emit an instruction or
/// allocate a register by hand.
pub struct Scope<'p> {
    program: &'p mut ProgramBuilder,
}

impl<'p> Scope<'p> {
    pub fn new(program: &'p mut ProgramBuilder) -> Self {
        Self { program }
    }

    /// Emits the bytecode of `operation` now, before this function returns.
    /// So operations and hand-written bytecode can follow each other in one
    /// program.
    pub fn run<O: Operation>(&mut self, operation: O) -> O::Output {
        operation.lower(self.program)
    }

    /// Declares the registers of a result row with `columns` columns. Code
    /// that emits many rows declares one buffer and uses it for each row.
    pub fn declare_row(&mut self, columns: usize) -> RowBuffer {
        RowBuffer::declare(self.program, columns)
    }

    /// A seam of the migration: the program, for hand-written code that a
    /// body of [`control`] calls. A body gets only a `Scope`, and the code
    /// that it calls is not all on operations yet.
    ///
    /// Count the uses with `rg 'seam_program'`. The count can only go down.
    pub(crate) fn seam_program(&mut self) -> &mut ProgramBuilder {
        self.program
    }

    /// Adds a comment to the next instruction, for `EXPLAIN`. A comment is
    /// not an instruction.
    pub fn comment(&mut self, text: &'static str) {
        let offset = self.program.offset();
        self.program.add_comment(offset, text);
    }
}
