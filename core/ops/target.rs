//! A place of the program that an operation can jump to.
//!
//! The handle [`Target`] is the only form in which translator code holds
//! such a place. [`NewTarget`] gives one, [`PlaceTarget`] says where it is,
//! and an operation that takes a `Target` jumps to it.
//!
//! The paths in the comments are relative to `core/translate/`.

use super::Operation;
use crate::vdbe::{builder::ProgramBuilder, insn::Insn, BranchOffset};

/// A place of the program that an operation can jump to.
///
/// The handle has the size of the label that it holds, and it is `Copy`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Target {
    pub(super) label: BranchOffset,
}

// Translator code copies a target as freely as a label. Keep it as small.
const _: () = assert!(std::mem::size_of::<Target>() == std::mem::size_of::<BranchOffset>());

impl Target {
    /// A seam of the migration: the handle of a label that hand-written code
    /// allocated and places. Sites: the labels "this row is done" and "skip
    /// this row" of the statements that write rows, and the end labels that
    /// the code that emits a result row also jumps to.
    ///
    /// Count the uses with `rg 'seam_from_label'`. The count can only go
    /// down.
    pub(crate) fn seam_from_label(label: BranchOffset) -> Self {
        Self { label }
    }

    /// A seam of the migration, in the other direction: the label of the
    /// target, for an instruction that hand-written code emits. Sites: the
    /// instructions of the row loops that are not operations yet
    /// (`main_loop/`), and the functions of other files that take a label.
    ///
    /// Count the uses with `rg 'seam_to_label'`. The count can only go
    /// down.
    pub(crate) fn seam_to_label(self) -> BranchOffset {
        self.label
    }
}

/// Gives a new target. It has no place until a [`PlaceTarget`] or a
/// [`PlaceWith`] runs for it. An operation can jump to it before that.
pub struct NewTarget;

impl Operation for NewTarget {
    type Output = Target;

    fn lower(self, program: &mut ProgramBuilder) -> Target {
        Target {
            label: program.allocate_label(),
        }
    }
}

/// Puts the target here: at the instruction that the program emits next.
pub struct PlaceTarget(pub Target);

impl Operation for PlaceTarget {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        program.preassign_label_to_next_insn(self.0.label);
    }
}

/// Puts `target` at the place of `placed`, which has a place already.
///
/// For a target that several parts of a statement jump to, when the code
/// that knows its place runs at a time at which the program is past that
/// place. Sites: the exit "next row of the outer loop" of a semi-join or an
/// anti-join, whose place is the advance of the outer loop
/// (`main_loop/close.rs`).
pub struct PlaceWith {
    pub target: Target,
    pub placed: Target,
}

impl Operation for PlaceWith {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        program.link_label_to_other_label(self.target.label, self.placed.label);
    }
}

/// Jumps to a place of the statement. Sites: the arms of a conflict that
/// leave the row (IGNORE, DO NOTHING, the jump to an UPSERT handler), and
/// the exits of a row loop (`main_loop/`).
pub struct Jump(pub Target);

impl Operation for Jump {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        program.emit_insn(Insn::Goto {
            target_pc: self.0.label,
        });
    }
}
