//! The operators of an expression on values that are already computed:
//! an operator that is one instruction, a comparison, and a test as a value.
//!
//! The paths in the comments are relative to `core/translate/`.

use super::{target::Target, val::Val, Operation};
use crate::{
    ast,
    translate::collate::CollationSeq,
    vdbe::{
        affinity::Affinity,
        builder::ProgramBuilder,
        insn::{CmpInsFlags, Insn},
    },
};

/// An operator on two values that is one instruction.
#[derive(Clone, Copy)]
pub enum TwoValueOperator {
    Add,
    Subtract,
    Multiply,
    Divide,
    Remainder,
    And,
    Or,
    BitAnd,
    BitOr,
    ShiftRight,
    ShiftLeft,
}

impl TwoValueOperator {
    /// The operator of the instruction set for `op`. None for an operator
    /// that is not one instruction of two values for each type of operand,
    /// for example a comparison or `||`.
    pub fn of(op: &ast::Operator) -> Option<Self> {
        Some(match op {
            ast::Operator::Add => Self::Add,
            ast::Operator::Subtract => Self::Subtract,
            ast::Operator::Multiply => Self::Multiply,
            ast::Operator::Divide => Self::Divide,
            ast::Operator::Modulus => Self::Remainder,
            ast::Operator::And => Self::And,
            ast::Operator::Or => Self::Or,
            ast::Operator::BitwiseAnd => Self::BitAnd,
            ast::Operator::BitwiseOr => Self::BitOr,
            ast::Operator::RightShift => Self::ShiftRight,
            ast::Operator::LeftShift => Self::ShiftLeft,
            _ => return None,
        })
    }
}

/// Puts `lhs operator rhs` in `into`. Sites: the value of a binary
/// expression and a binary expression as a condition (`expr/binary.rs`).
pub struct ApplyOperator {
    pub operator: TwoValueOperator,
    pub lhs: Val,
    pub rhs: Val,
    pub into: Val,
}

impl Operation for ApplyOperator {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        let (lhs, rhs, dest) = (self.lhs.reg, self.rhs.reg, self.into.reg);
        program.emit_insn(match self.operator {
            TwoValueOperator::Add => Insn::Add { lhs, rhs, dest },
            TwoValueOperator::Subtract => Insn::Subtract { lhs, rhs, dest },
            TwoValueOperator::Multiply => Insn::Multiply { lhs, rhs, dest },
            TwoValueOperator::Divide => Insn::Divide { lhs, rhs, dest },
            TwoValueOperator::Remainder => Insn::Remainder { lhs, rhs, dest },
            TwoValueOperator::And => Insn::And { lhs, rhs, dest },
            TwoValueOperator::Or => Insn::Or { lhs, rhs, dest },
            TwoValueOperator::BitAnd => Insn::BitAnd { lhs, rhs, dest },
            TwoValueOperator::BitOr => Insn::BitOr { lhs, rhs, dest },
            TwoValueOperator::ShiftRight => Insn::ShiftRight { lhs, rhs, dest },
            TwoValueOperator::ShiftLeft => Insn::ShiftLeft { lhs, rhs, dest },
        });
    }
}

/// The relation that a comparison tests.
#[derive(Clone, Copy)]
pub enum Relation {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

/// What a comparison does with NULL.
#[derive(Clone, Copy)]
pub enum Nulls {
    /// A comparison with NULL is unknown: it does not hold. Sites: `=`,
    /// `<>`, `<`, `<=`, `>`, `>=`.
    Unknown,
    /// NULL is equal to NULL and not equal to each other value. Sites: IS
    /// and IS NOT.
    Equal,
}

impl Relation {
    /// The relation and the NULL rule of a comparison operator. None for an
    /// operator that is not a comparison.
    pub fn of(op: &ast::Operator) -> Option<(Self, Nulls)> {
        Some(match op {
            ast::Operator::Equals => (Self::Eq, Nulls::Unknown),
            ast::Operator::NotEquals => (Self::Ne, Nulls::Unknown),
            ast::Operator::Less => (Self::Lt, Nulls::Unknown),
            ast::Operator::LessEquals => (Self::Le, Nulls::Unknown),
            ast::Operator::Greater => (Self::Gt, Nulls::Unknown),
            ast::Operator::GreaterEquals => (Self::Ge, Nulls::Unknown),
            ast::Operator::Is => (Self::Eq, Nulls::Equal),
            ast::Operator::IsNot => (Self::Ne, Nulls::Equal),
            _ => return None,
        })
    }
}

/// A comparison of two values. The affinity and the collation come from the
/// expressions that the values are of: the registers do not carry them.
#[derive(Clone)]
pub struct Comparison {
    pub relation: Relation,
    pub lhs: Val,
    pub rhs: Val,
    /// The affinity that the values get before they are compared.
    pub affinity: Affinity,
    pub collation: CollationSeq,
    pub nulls: Nulls,
}

/// What a jump on a comparison does when the comparison is unknown.
#[derive(Clone, Copy)]
pub enum WhenUnknown {
    /// The next instruction runs.
    FallThrough,
    /// The jump is taken. Sites: a condition whose NULL target is its jump
    /// target, for example a WHERE term, which jumps when it is not true.
    Jump,
}

/// Jumps to `target` when `comparison` holds. Sites: a comparison as a
/// condition, and each component of a comparison of two row values
/// (`expr/binary.rs`).
pub struct JumpWhen {
    pub comparison: Comparison,
    pub target: Target,
    pub when_unknown: WhenUnknown,
}

impl Operation for JumpWhen {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        let jump_if_null = matches!(self.when_unknown, WhenUnknown::Jump);
        emit_comparison(program, &self.comparison, self.target.label, jump_if_null);
    }
}

/// A test that is true or false, or unknown for a comparison with
/// `Nulls::Unknown`.
pub enum Test {
    Holds(Comparison),
    /// Sites: `x IS NULL` and `x ISNULL` (`expr/translator.rs`).
    IsNull(Val),
    /// Sites: `x NOT NULL` and `x NOTNULL` (`expr/translator.rs`).
    IsNotNull(Val),
}

/// Puts the result of `test` in `into`: 1 when it is true, 0 when it is
/// false, NULL when it is unknown.
///
/// The lowering owns the jump over the instruction that sets "not true".
/// Sites: the value of a comparison (`expr/binary.rs`), and the two tests
/// for NULL.
pub struct TruthOf {
    pub test: Test,
    pub into: Val,
}

impl Operation for TruthOf {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        let dest = self.into.reg;
        let is_true = program.allocate_label();
        program.emit_insn(Insn::Integer { value: 1, dest });
        let mut null_operands = None;
        match &self.test {
            Test::Holds(comparison) => {
                emit_comparison(program, comparison, is_true, false);
                if matches!(comparison.nulls, Nulls::Unknown) {
                    null_operands = Some((comparison.lhs.reg, comparison.rhs.reg));
                }
            }
            Test::IsNull(value) => program.emit_insn(Insn::IsNull {
                reg: value.reg,
                target_pc: is_true,
            }),
            Test::IsNotNull(value) => program.emit_insn(Insn::NotNull {
                reg: value.reg,
                target_pc: is_true,
            }),
        }
        match null_operands {
            Some((rg1, rg2)) => program.emit_insn(Insn::ZeroOrNull { rg1, rg2, dest }),
            None => program.emit_insn(Insn::Integer { value: 0, dest }),
        }
        program.preassign_label_to_next_insn(is_true);
    }
}

/// Emits the one instruction of a comparison.
fn emit_comparison(
    program: &mut ProgramBuilder,
    comparison: &Comparison,
    target_pc: crate::vdbe::BranchOffset,
    jump_if_null: bool,
) {
    let mut flags = CmpInsFlags::default().with_affinity(comparison.affinity);
    if jump_if_null {
        flags = flags.jump_if_null();
    }
    if matches!(comparison.nulls, Nulls::Equal) {
        flags = flags.null_eq();
    }
    let (lhs, rhs, collation) = (
        comparison.lhs.reg,
        comparison.rhs.reg,
        comparison.collation.clone(),
    );
    program.emit_insn(match comparison.relation {
        Relation::Eq => Insn::Eq {
            lhs,
            rhs,
            target_pc,
            flags,
            collation,
        },
        Relation::Ne => Insn::Ne {
            lhs,
            rhs,
            target_pc,
            flags,
            collation,
        },
        Relation::Lt => Insn::Lt {
            lhs,
            rhs,
            target_pc,
            flags,
            collation,
        },
        Relation::Le => Insn::Le {
            lhs,
            rhs,
            target_pc,
            flags,
            collation,
        },
        Relation::Gt => Insn::Gt {
            lhs,
            rhs,
            target_pc,
            flags,
            collation,
        },
        Relation::Ge => Insn::Ge {
            lhs,
            rhs,
            target_pc,
            flags,
            collation,
        },
    });
}
