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

mod row;

pub use row::{EmitRow, RowBuffer, Value};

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
}
