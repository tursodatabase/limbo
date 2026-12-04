//! Cells that the program changes while it runs: the row counters of LIMIT
//! and OFFSET.
//!
//! A [`Counter`] keeps its value across the turns of a loop. The operations
//! here set it before the loop and test it for each row. The paths in the
//! comments are relative to `core/translate/`.

use super::{target::Target, Operation};
use crate::{
    ast::{Expr, Literal},
    translate::{
        emitter::Resolver,
        expr::{translate_expr_no_constant_opt, NoConstantOptReason},
    },
    types::Value,
    util::parse_numeric_literal,
    vdbe::{builder::ProgramBuilder, insn::Insn},
    Numeric, Result,
};

/// A cell that holds a number of rows. The program counts it down.
#[derive(Debug, Clone, Copy)]
pub struct Counter {
    reg: usize,
}

impl Counter {
    /// A seam of the migration: the handle of a register that hand-written
    /// code allocated. `LimitCtx::reg_limit` and `TranslateCtx::reg_offset`
    /// are such registers: compound SELECT, VALUES, window functions and
    /// recursive CTEs read them as numbers.
    ///
    /// Count the uses with `rg 'Counter::seam_from_register'`. The count
    /// can only go down.
    pub(crate) fn seam_from_register(reg: usize) -> Self {
        Self { reg }
    }
}

/// What a counter counts. The two clauses do not check their value in the
/// same way.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Counts {
    /// The rows that LIMIT still lets through. An integer literal needs no
    /// check.
    RowsToGive,
    /// The rows that OFFSET still skips. The value is always checked, also
    /// when it is an integer literal.
    RowsToSkip,
}

/// Sets `counter` to the value of the expression of a LIMIT or OFFSET
/// clause. The statement fails when the value is not an integer.
///
/// The expression has no column. It is computed where the operation runs,
/// never as a hoisted constant, because the arms of a compound SELECT can
/// run the operation again on the same counter.
///
/// Sites: `init_limit` (`emitter/mod.rs`).
pub struct SetCounter<'a, 'r, 's> {
    pub counter: Counter,
    pub to: &'a Expr,
    pub counts: Counts,
    pub resolver: &'r Resolver<'s>,
}

impl Operation for SetCounter<'_, '_, '_> {
    type Output = Result<()>;

    fn lower(self, program: &mut ProgramBuilder) -> Result<()> {
        let reg = self.counter.reg;
        let is_limit = self.counts == Counts::RowsToGive;
        let must_be_int = Insn::MustBeInt {
            reg,
            target_pc: None,
        };
        match self.to {
            Expr::Literal(Literal::Numeric(text)) => match parse_numeric_literal(text)? {
                Value::Numeric(Numeric::Integer(value)) => {
                    if is_limit {
                        program.add_comment(program.offset(), "LIMIT counter");
                    }
                    program.emit_insn(Insn::Integer { value, dest: reg });
                }
                Value::Numeric(Numeric::Float(value)) => {
                    program.emit_insn(Insn::Real {
                        value: value.into(),
                        dest: reg,
                    });
                    if is_limit {
                        program.add_comment(program.offset(), "LIMIT counter");
                    }
                    program.emit_insn(must_be_int.clone());
                }
                _ => unreachable!("parse_numeric_literal only returns Integer or Float"),
            },
            expr => {
                translate_expr_no_constant_opt(
                    program,
                    None,
                    expr,
                    reg,
                    self.resolver,
                    NoConstantOptReason::RegisterReuse,
                )?;
                if is_limit {
                    program.emit_insn(must_be_int.clone());
                }
            }
        }
        if !is_limit {
            program.add_comment(program.offset(), "OFFSET counter");
            program.emit_insn(must_be_int);
        }
        Ok(())
    }
}

/// Sets `into` to the number of rows that a sort must keep: the limit plus
/// the offset. An offset that is negative counts as 0. The result is -1,
/// which means "keep each row", when the limit is not above 0 or the sum
/// is too large for an integer.
///
/// Sites: `init_limit` (`emitter/mod.rs`).
pub struct SetLimitPlusOffset {
    pub limit: Counter,
    pub offset: Counter,
    pub into: Counter,
}

impl Operation for SetLimitPlusOffset {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        program.add_comment(program.offset(), "OFFSET + LIMIT");
        program.emit_insn(Insn::OffsetLimit {
            limit_reg: self.limit.reg,
            offset_reg: self.offset.reg,
            combined_reg: self.into.reg,
        });
    }
}

/// Jumps to `to` when `counter` is 0. A LIMIT of 0 gives no row, so the
/// statement does not start its loop.
///
/// Sites: `init_limit` (`emitter/mod.rs`).
pub struct JumpIfZero {
    pub counter: Counter,
    pub to: Target,
}

impl Operation for JumpIfZero {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        program.emit_insn(Insn::IfNot {
            reg: self.counter.reg,
            target_pc: self.to.label,
            jump_if_null: false,
        });
    }
}

/// The gate of OFFSET for one row: when `left_to_skip` is above 0, takes 1
/// from it and jumps to `to`, which skips the row.
///
/// Sites: `emit_offset` (`result_row.rs`).
pub struct SkipRow {
    pub left_to_skip: Counter,
    pub to: Target,
}

impl Operation for SkipRow {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        program.emit_insn(Insn::IfPos {
            reg: self.left_to_skip.reg,
            target_pc: self.to.label,
            decrement_by: 1,
        });
    }
}

/// The gate of LIMIT after one row: takes 1 from `left_to_give` and jumps
/// to `at_zero` when it is then 0. A counter that is negative never
/// reaches 0, so a negative LIMIT gives each row.
///
/// Sites: `emit_result_row_and_limit` (`result_row.rs`).
pub struct CountRow {
    pub left_to_give: Counter,
    pub at_zero: Target,
}

impl Operation for CountRow {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        program.emit_insn(Insn::DecrJumpZero {
            reg: self.left_to_give.reg,
            target_pc: self.at_zero.label,
        });
    }
}
