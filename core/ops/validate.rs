//! Checks of the rows that a table has, for a statement that changes the
//! definition of the table.
//!
//! The paths in the comments are relative to `core/translate/`.

use std::sync::Arc;

use super::Operation;
use crate::{
    ast,
    schema::{BTreeTable, Column},
    translate::{
        emitter::Resolver,
        expr::{emit_encoded_default, DefaultTarget},
    },
    vdbe::{
        builder::{CursorType, ProgramBuilder},
        insn::Insn,
    },
    Result, SQLITE_ERROR,
};

/// What a [`WhenTableHasRows`] does when the table has a row.
pub enum Then<'a, 'r, 's> {
    /// The statement fails with this message. Sites: ALTER TABLE ADD COLUMN
    /// with a definition that the rows of the table cannot have, for
    /// example NOT NULL with a NULL default (`alter.rs`).
    Halt(String),
    /// Computes `default`, the DEFAULT of the new column `column`, and
    /// encodes it as the custom type of the column stores it. The value is
    /// not kept. A default that the type cannot store fails the statement
    /// here, and not at each later read. Sites: ALTER TABLE ADD COLUMN with
    /// a custom type (`alter.rs`).
    EncodeDefault {
        column: &'a Column,
        default: &'a ast::Expr,
        resolver: &'r Resolver<'s>,
    },
}

/// Does `then` once when `table` of database `db` has one row or more, and
/// nothing when it is empty.
///
/// The operation opens a cursor of its own for reading and does not close
/// it.
pub struct WhenTableHasRows<'a, 'r, 's> {
    pub table: &'a Arc<BTreeTable>,
    pub db: usize,
    pub then: Then<'a, 'r, 's>,
}

impl Operation for WhenTableHasRows<'_, '_, '_> {
    type Output = Result<()>;

    fn lower(self, program: &mut ProgramBuilder) -> Result<()> {
        let cursor = program.alloc_cursor_id(CursorType::BTreeTable(self.table.clone()));
        program.emit_insn(Insn::OpenRead {
            cursor_id: cursor,
            root_page: self.table.root_page,
            db: self.db,
        });
        let empty = program.allocate_label();
        program.emit_insn(Insn::Rewind {
            cursor_id: cursor,
            pc_if_empty: empty,
        });
        match self.then {
            Then::Halt(message) => program.emit_insn(Insn::Halt {
                constraint_info: None,
                err_code: SQLITE_ERROR,
                description: message,
                on_error: None,
                description_reg: None,
            }),
            Then::EncodeDefault {
                column,
                default,
                resolver,
            } => {
                let default_reg = program.alloc_register();
                emit_encoded_default(
                    program,
                    column,
                    default,
                    &self.table.name.to_ascii_lowercase(),
                    DefaultTarget::Register(default_reg),
                    resolver,
                )?;
            }
        }
        program.preassign_label_to_next_insn(empty);
        Ok(())
    }
}
