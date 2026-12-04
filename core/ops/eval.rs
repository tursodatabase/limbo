//! The value of an expression, and a test that a value must pass.
//!
//! `ast::Expr` stays the expression tree and `core/translate/expr/` stays
//! its lowering. [`Eval`] is the entry to it for code that works with
//! handles. The paths in the comments are relative to `core/translate/`.

use super::{target::Target, val::Val, Operation};
use crate::{
    ast,
    security::permission::PermissionDenied,
    translate::{
        collate::CollationSeq,
        emitter::Resolver,
        expr::{
            translate_condition_expr, translate_expr, translate_expr_no_constant_opt,
            ConditionMetadata, NoConstantOptReason,
        },
        plan::TableReferences,
    },
    vdbe::{
        builder::ProgramBuilder,
        insn::{CmpInsFlags, Insn},
    },
    Result,
};

pub use super::env::bind_expr;

/// Whether the program may compute a constant expression once, after all
/// other instructions.
pub enum Hoist {
    /// Yes. Sites: the path of VACUUM INTO (`vacuum.rs`).
    Allowed,
    /// No, for this reason. Sites: the conditions of row-level security
    /// (`row_security.rs`), whose columns are in registers that each row
    /// writes again.
    InPlace(NoConstantOptReason),
}

/// Computes `expr` into a new register and gives its handle.
///
/// `tables` are the tables that the columns of the expression name. The
/// expression must be bound.
pub struct Eval<'a, 'r, 's> {
    pub expr: &'a ast::Expr,
    pub tables: Option<&'a TableReferences>,
    pub resolver: &'r Resolver<'s>,
    pub hoist: Hoist,
}

impl Operation for Eval<'_, '_, '_> {
    type Output = Result<Val>;

    fn lower(self, program: &mut ProgramBuilder) -> Result<Val> {
        let reg = program.alloc_register();
        match self.hoist {
            Hoist::Allowed => translate_expr(program, self.tables, self.expr, reg, self.resolver)?,
            Hoist::InPlace(reason) => translate_expr_no_constant_opt(
                program,
                self.tables,
                self.expr,
                reg,
                self.resolver,
                reason,
            )?,
        };
        Ok(Val { reg })
    }
}

/// What a statement does when a value does not pass its test.
pub enum Failure {
    /// The statement fails with this denial of row-level security. Sites:
    /// the checks of a row that a statement writes (`row_security.rs`).
    RowSecurity(Box<PermissionDenied>),
}

/// The statement fails with `or` unless `value` is true. A value that is
/// NULL is not true.
pub struct RequireTrue {
    pub value: Val,
    pub or: Failure,
}

impl Operation for RequireTrue {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        let passed = program.allocate_label();
        program.emit_insn(Insn::If {
            reg: self.value.reg,
            target_pc: passed,
            jump_if_null: false,
        });
        match self.or {
            Failure::RowSecurity(denial) => {
                program.emit_insn(Insn::RowSecurityViolation { denial });
            }
        }
        program.preassign_label_to_next_insn(passed);
    }
}

/// Jumps to `to` unless the condition is true. A condition that is NULL is
/// not true. The program continues after this operation when the condition
/// is true.
///
/// `tables` are the tables that the columns of the condition name. The
/// condition must be bound.
///
/// Sites: each test "this row passes" of the row loops (`main_loop/`): a
/// term of WHERE or ON, the filter of row-level security, the WHERE of a
/// partial automatic index, the residual terms of a multi-index branch, and
/// the copied WHERE of the second read of a RIGHT JOIN.
pub struct JumpUnless<'a, 'r, 's> {
    pub condition: &'a ast::Expr,
    pub tables: &'a TableReferences,
    pub resolver: &'r Resolver<'s>,
    pub to: Target,
}

impl Operation for JumpUnless<'_, '_, '_> {
    type Output = Result<()>;

    fn lower(self, program: &mut ProgramBuilder) -> Result<()> {
        let passed = program.allocate_label();
        translate_condition_expr(
            program,
            self.tables,
            self.condition,
            ConditionMetadata {
                jump_if_condition_is_true: false,
                jump_target_when_true: passed,
                jump_target_when_false: self.to.label,
                jump_target_when_null: self.to.label,
            },
            self.resolver,
        )?;
        program.preassign_label_to_next_insn(passed);
        Ok(())
    }
}

/// How [`JumpIf`] compares its two values.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Is {
    Greater,
    GreaterOrEqual,
    LessOrEqual,
    Equal,
}

/// Jumps to `to` when `lhs` compares to `rhs` as `is` says. The values are
/// numbers that the statement made, such as rowids and counts. So the
/// comparison has no affinity, and a NULL does not jump.
///
/// Sites: the tests of a window on its frame offsets, on the rowids of its
/// buffer cursors and on the rowids of the frame of an EXCLUDE clause
/// (`window.rs`); the test "sqlite_sequence holds the largest rowid
/// already" of an INSERT into an AUTOINCREMENT table (`insert.rs`).
pub struct JumpIf {
    pub lhs: Val,
    pub is: Is,
    pub rhs: Val,
    pub to: Target,
}

impl Operation for JumpIf {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        let lhs = self.lhs.reg;
        let rhs = self.rhs.reg;
        let target_pc = self.to.label;
        let flags = CmpInsFlags::default();
        let collation = CollationSeq::for_internal_values();
        program.emit_insn(match self.is {
            Is::Greater => Insn::Gt {
                lhs,
                rhs,
                target_pc,
                flags,
                collation,
            },
            Is::GreaterOrEqual => Insn::Ge {
                lhs,
                rhs,
                target_pc,
                flags,
                collation,
            },
            Is::LessOrEqual => Insn::Le {
                lhs,
                rhs,
                target_pc,
                flags,
                collation,
            },
            Is::Equal => Insn::Eq {
                lhs,
                rhs,
                target_pc,
                flags,
                collation,
            },
        });
    }
}
