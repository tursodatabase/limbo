//! The steps that only an INSERT takes for the row that it adds: the read
//! of its values from the coroutine of the statement, the rowid of the new
//! row, and the default that replaces a NULL in a NOT NULL column.
//!
//! The paths in the comments are relative to `core/translate/`.

use super::{
    target::Target,
    val::{OpenCursor, Val, Vals},
    Operation,
};
use crate::{
    ast,
    error::SQLITE_FULL,
    schema::{BTreeTable, Column},
    sync::Arc,
    translate::{
        collate::CollationSeq,
        emitter::Resolver,
        expr::{
            emit_column_expression_form, emit_encoded_default, translate_expr_no_constant_opt,
            DefaultTarget, NoConstantOptReason,
        },
    },
    vdbe::{affinity::Affinity, builder::ProgramBuilder, insn::Insn},
    Result,
};
use std::num::NonZeroUsize;

/// Checks the rowid that the statement gives for the new row. When `rowid`
/// is NULL, jumps to `when_null`, where the statement makes a new rowid.
/// Else makes `rowid` an integer, or fails when it cannot, and jumps to
/// `then`.
///
/// Sites: an INSERT that gives the rowid, or the value of an INTEGER
/// PRIMARY KEY (`insert.rs`).
pub struct CheckGivenRowid {
    pub rowid: Val,
    pub when_null: Target,
    pub then: Target,
}

impl Operation for CheckGivenRowid {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        let given = program.allocate_label();
        program.emit_insn(Insn::NotNull {
            reg: self.rowid.reg,
            target_pc: given,
        });
        program.emit_insn(Insn::Goto {
            target_pc: self.when_null.label,
        });
        program.preassign_label_to_next_insn(given);
        program.emit_insn(Insn::MustBeInt {
            reg: self.rowid.reg,
            target_pc: None,
        });
        program.emit_insn(Insn::Goto {
            target_pc: self.then.label,
        });
    }
}

/// The current row of the rows that an INSERT reads from its coroutine.
#[derive(Debug, Clone, Copy)]
pub enum SourceRow {
    /// The registers of the row that the coroutine gave.
    Coroutine(Vals),
    /// The row that this cursor is on, in the temporary table that holds a
    /// copy of the rows of the coroutine.
    Copy(OpenCursor),
}

/// Copies the value at `index` of the row `from` to `into`.
///
/// Sites: each value of a row of INSERT ... SELECT, or of an INSERT of a
/// VALUES list with more than one row, into a table or a virtual table
/// (`insert.rs`).
pub struct ReadSourceValue {
    pub from: SourceRow,
    pub index: usize,
    pub into: Val,
}

impl Operation for ReadSourceValue {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        match self.from {
            SourceRow::Coroutine(row) => program.emit_insn(Insn::Copy {
                src_reg: row.at(self.index).reg,
                dst_reg: self.into.reg,
                extra_amount: 0,
            }),
            SourceRow::Copy(cursor) => program.emit_insn(Insn::Column {
                cursor_id: cursor.cursor,
                column: self.index,
                dest: self.into.reg,
                default: None,
            }),
        }
    }
}

/// Puts in `rowid` a rowid that the table of `cursor` does not have.
///
/// Sites: an INSERT into a table without AUTOINCREMENT that does not give
/// the rowid (`insert.rs`).
pub struct GenerateRowid {
    pub cursor: OpenCursor,
    pub rowid: Val,
}

impl Operation for GenerateRowid {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        program.emit_insn(Insn::NewRowid {
            cursor: self.cursor.cursor,
            rowid_reg: self.rowid.reg,
            prev_largest_reg: 0,
        });
    }
}

/// Puts in `rowid` the rowid of AUTOINCREMENT: one more than the largest of
/// `sequence`, `largest` and each rowid of the table of `cursor`. Then
/// `largest` gets the new rowid. The statement fails with "database or
/// disk is full" when the largest is the largest integer.
///
/// `sequence` holds the value of the `sqlite_sequence` row of the table,
/// and `largest` the largest rowid that the statement used.
///
/// Sites: an INSERT into an AUTOINCREMENT table that does not give the
/// rowid, on a database without MVCC (`insert.rs`).
pub struct GenerateAutoincrementRowid {
    pub cursor: OpenCursor,
    pub rowid: Val,
    pub sequence: Val,
    pub largest: Val,
}

impl Operation for GenerateAutoincrementRowid {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        let rowid = self.rowid.reg;
        let largest_in_table = program.alloc_register();
        // NewRowid writes the largest rowid of the table to its third
        // register. The rowid that it gives is not used.
        let unused = program.alloc_register();
        program.emit_insn(Insn::NewRowid {
            cursor: self.cursor.cursor,
            rowid_reg: unused,
            prev_largest_reg: largest_in_table,
        });
        program.emit_insn(Insn::Copy {
            src_reg: self.sequence.reg,
            dst_reg: rowid,
            extra_amount: 0,
        });
        program.emit_insn(Insn::MemMax {
            dest_reg: rowid,
            src_reg: self.largest.reg,
        });
        program.emit_insn(Insn::MemMax {
            dest_reg: rowid,
            src_reg: largest_in_table,
        });

        let no_overflow = program.allocate_label();
        let max_i64 = program.alloc_register();
        program.emit_insn(Insn::Integer {
            dest: max_i64,
            value: i64::MAX,
        });
        program.emit_insn(Insn::Ne {
            lhs: rowid,
            rhs: max_i64,
            target_pc: no_overflow,
            flags: Default::default(),
            collation: CollationSeq::for_internal_values(),
        });
        program.emit_insn(Insn::Halt {
            constraint_info: None,
            err_code: SQLITE_FULL,
            description: "database or disk is full".to_string(),
            on_error: None,
            description_reg: None,
        });
        program.preassign_label_to_next_insn(no_overflow);

        program.emit_insn(Insn::AddImm {
            register: rowid,
            value: 1,
        });
        program.emit_insn(Insn::Copy {
            src_reg: rowid,
            dst_reg: self.largest.reg,
            extra_amount: 0,
        });
    }
}

/// Puts the value that the user sees for the stored value `stored` of
/// `column` in a new register, and gives its handle: the DECODE of a custom
/// type, or a copy.
///
/// Sites: the NOT NULL check of a column with a DECODE, which tests the
/// decoded value (`insert.rs`).
pub struct UserFacingValue<'a, 'r, 's> {
    pub stored: Val,
    pub column: &'a Column,
    pub is_strict: bool,
    pub resolver: &'r Resolver<'s>,
}

impl Operation for UserFacingValue<'_, '_, '_> {
    type Output = Result<Val>;

    fn lower(self, program: &mut ProgramBuilder) -> Result<Val> {
        let reg = program.alloc_register();
        emit_column_expression_form(
            program,
            self.stored.reg,
            reg,
            self.column,
            self.is_strict,
            self.resolver,
        )?;
        Ok(Val { reg })
    }
}

/// Makes `largest` the larger of `largest` and `value`.
///
/// Sites: an INSERT into an AUTOINCREMENT table that gives the rowid, which
/// keeps the largest rowid that the statement used (`insert.rs`).
pub struct KeepLargest {
    pub largest: Val,
    pub value: Val,
}

impl Operation for KeepLargest {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        program.emit_insn(Insn::MemMax {
            dest_reg: self.largest.reg,
            src_reg: self.value.reg,
        });
    }
}

/// Replaces a NULL in `value` with `default`, the DEFAULT of its column, as
/// the REPLACE algorithm of a NOT NULL constraint does. A value that is not
/// NULL stays.
///
/// The conversion of the row to the column types ran before on the NULL.
/// So with `affinity`, the default gets the affinity of the column here.
///
/// Sites: the NOT NULL checks of INSERT (`insert.rs`).
pub struct ReplaceNullWithDefault<'a, 'r, 's> {
    pub value: Val,
    pub default: &'a ast::Expr,
    pub form: DefaultForm<'a>,
    pub affinity: Option<Affinity>,
    pub resolver: &'r Resolver<'s>,
}

/// The form in which [`ReplaceNullWithDefault`] puts the default.
pub enum DefaultForm<'a> {
    /// The value that the expression computes.
    Computed,
    /// The value after the input conversion, its type check and ENCODE of a
    /// STRICT table, which ran before on the NULL. `column_index` is the
    /// position of the column in the row that starts at `first_column`.
    /// Sites: the NOT NULL checks that run after the conversion of the row.
    Encoded {
        column: &'a Column,
        table: &'a Arc<BTreeTable>,
        first_column: Val,
        column_index: usize,
    },
}

impl Operation for ReplaceNullWithDefault<'_, '_, '_> {
    type Output = Result<()>;

    fn lower(self, program: &mut ProgramBuilder) -> Result<()> {
        let skip = program.allocate_label();
        program.emit_insn(Insn::NotNull {
            reg: self.value.reg,
            target_pc: skip,
        });
        match self.form {
            DefaultForm::Computed => {
                translate_expr_no_constant_opt(
                    program,
                    None,
                    self.default,
                    self.value.reg,
                    self.resolver,
                    NoConstantOptReason::RegisterReuse,
                )?;
            }
            DefaultForm::Encoded {
                column,
                table,
                first_column,
                column_index,
            } => emit_encoded_default(
                program,
                column,
                self.default,
                &table.name.to_ascii_lowercase(),
                DefaultTarget::Row {
                    table,
                    start_reg: first_column.reg,
                    column_index,
                },
                self.resolver,
            )?,
        }
        if let Some(affinity) = self.affinity {
            program.emit_insn(Insn::Affinity {
                start_reg: self.value.reg,
                count: NonZeroUsize::MIN,
                affinities: affinity.aff_mask().to_string(),
            });
        }
        program.preassign_label_to_next_insn(skip);
        Ok(())
    }
}
