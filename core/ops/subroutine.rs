//! Subroutines: a part of the program that other parts call and that goes
//! back to its caller.
//!
//! The handle [`Sub`] owns the label of the body and the register of the
//! return address. A site declares it first with [`DeclareSub`], because a
//! call can come before the body. The operations are [`Call`],
//! [`BeginSub`], [`Return`] and [`ReturnOrContinue`], and the pair
//! [`BeginFillOnce`] and [`EndFillOnce`] for a body that stands where it is
//! first called.
//!
//! The paths in the comments are relative to `core/translate/`.

use super::{Operation, Scope};
use crate::vdbe::{
    builder::{ProgramBuilder, Subroutine},
    insn::Insn,
    BranchOffset,
};

/// A subroutine of the statement.
#[derive(Debug, Clone, Copy)]
pub struct Sub {
    label: BranchOffset,
    return_reg: usize,
}

impl Sub {
    /// The form in which the plan and the program builder keep a
    /// subroutine between two translator modules. Sites: the fill of a
    /// shared CTE (`MaterializedCteInfo`), and the subroutine of a
    /// correlated subquery (`SubqueryState`).
    pub fn stored(self) -> Subroutine {
        Subroutine {
            label: self.label,
            return_reg: self.return_reg,
        }
    }

    /// A seam of the migration: the handle of a subroutine that the plan or
    /// the program builder kept as a label and a register. See
    /// [`Sub::stored`].
    ///
    /// Count the uses with `rg 'seam_from_stored'`. The count can only go
    /// down.
    pub(crate) fn seam_from_stored(subroutine: Subroutine) -> Self {
        Self {
            label: subroutine.label,
            return_reg: subroutine.return_reg,
        }
    }
}

/// Gives a new subroutine: its label and the register of its return
/// address. The body comes later, from [`BeginSub`].
pub struct DeclareSub;

impl Operation for DeclareSub {
    type Output = Sub;

    fn lower(self, program: &mut ProgramBuilder) -> Sub {
        Sub {
            label: program.allocate_label(),
            return_reg: program.alloc_register(),
        }
    }
}

/// Forgets the caller of the subroutine. A [`ReturnOrContinue`] that the
/// program reaches after this, without a [`Call`], continues after the
/// body.
///
/// For a body of [`Entry::RunsInPlaceFirst`] whose statement part can run
/// more than once, so that a run does not return to a caller of the run
/// before. Sites: the row body of a RIGHT or FULL JOIN, which a correlated
/// subquery can run again (`main_loop/init.rs`).
pub struct ForgetCaller(pub Sub);

impl Operation for ForgetCaller {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        program.emit_insn(Insn::Null {
            dest: self.0.return_reg,
            dest_end: None,
        });
    }
}

/// Runs the subroutine and continues after this operation when it returns.
pub struct Call(pub Sub);

impl Operation for Call {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        program.emit_insn(Insn::Gosub {
            target_pc: self.0.label,
            return_reg: self.0.return_reg,
        });
    }
}

/// How the program reaches the body of a subroutine.
pub enum Entry {
    /// Only by a [`Call`]. The code before the body ends with a jump or a
    /// return, so nothing runs into the body. Sites: the output subroutine
    /// and the clear subroutine of GROUP BY (`group_by.rs`).
    CalledOnly,
    /// The program runs into the body the first time, and a [`Call`]
    /// runs it again. The body ends with [`ReturnOrContinue`]. Sites: a
    /// subquery that is not in FROM and that can run again
    /// (`subquery.rs`).
    RunsInPlaceFirst,
    /// A [`Call`] runs the body, and the program runs into it the last
    /// time, after the loop that holds the calls. The body ends with
    /// [`ReturnOrContinue`]. The lowering forgets the caller on the path
    /// that runs into the body, so that the return continues after the
    /// body. Sites: the flush of the row buffer of a window, which each
    /// change of partition calls and which the end of the source rows runs
    /// into (`window.rs`).
    RunsInPlaceLast,
}

/// Starts the body of the subroutine here. The site emits the body after
/// this operation.
pub struct BeginSub {
    pub sub: Sub,
    pub entry: Entry,
}

impl Operation for BeginSub {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        match self.entry {
            Entry::CalledOnly => {}
            Entry::RunsInPlaceFirst => {
                // The return address is NULL when the program ran into the
                // body, and the return then continues after the body.
                program.emit_insn(Insn::BeginSubrtn {
                    dest: self.sub.return_reg,
                    dest_end: None,
                });
            }
            Entry::RunsInPlaceLast => {
                // A call jumps to the label, which is after this
                // instruction. Only the path that runs into the body
                // clears the return address.
                ForgetCaller(self.sub).lower(program);
            }
        }
        program.preassign_label_to_next_insn(self.sub.label);
    }
}

/// The body of a subroutine, here: [`BeginSub`], the body, and the return
/// that `entry` asks for. A body of [`Entry::CalledOnly`] ends with
/// [`Return`]; a body that the program also runs into ends with
/// [`ReturnOrContinue`]. The body can return earlier too.
pub struct SubBody<B> {
    sub: Sub,
    entry: Entry,
    body: B,
}

impl Sub {
    /// The body of this subroutine, here. See [`SubBody`].
    pub fn body<B, R>(self, entry: Entry, body: B) -> SubBody<B>
    where
        B: FnOnce(&mut Scope<'_>) -> R,
    {
        SubBody {
            sub: self,
            entry,
            body,
        }
    }
}

impl<B, R> Operation for SubBody<B>
where
    B: FnOnce(&mut Scope<'_>) -> R,
{
    type Output = R;

    fn lower(self, program: &mut ProgramBuilder) -> R {
        let called_only = matches!(self.entry, Entry::CalledOnly);
        BeginSub {
            sub: self.sub,
            entry: self.entry,
        }
        .lower(program);
        let out = (self.body)(&mut Scope::new(program));
        if called_only {
            Return(self.sub).lower(program);
        } else {
            ReturnOrContinue(self.sub).lower(program);
        }
        out
    }
}

/// Goes back to the caller of the subroutine.
pub struct Return(pub Sub);

impl Operation for Return {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        program.emit_insn(Insn::Return {
            return_reg: self.0.return_reg,
            can_fallthrough: false,
        });
    }
}

/// Goes back to the caller of the subroutine, or continues after the body
/// when the program ran into it. For a body of [`Entry::RunsInPlaceFirst`].
pub struct ReturnOrContinue(pub Sub);

impl Operation for ReturnOrContinue {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        program.emit_insn(Insn::Return {
            return_reg: self.0.return_reg,
            can_fallthrough: true,
        });
    }
}

/// A subroutine whose body stands where it is first called. See
/// [`BeginFillOnce`].
#[must_use = "EndFillOnce must end the body of the subroutine"]
pub struct FillOnce {
    sub: Sub,
    body_end: BranchOffset,
    after: BranchOffset,
}

/// Declares a subroutine, calls it here, and starts its body here. The body
/// runs only the first time that the statement calls the subroutine. A
/// later call returns at once. The site emits the body after this operation
/// and ends it with [`EndFillOnce`].
///
/// Sites: the fill of the table of a FROM subquery that does not read an
/// outer row (`subquery.rs`). Each later reference to a shared CTE calls
/// the subroutine too, because the first reference can be on a path that
/// never runs.
pub struct BeginFillOnce;

impl Operation for BeginFillOnce {
    type Output = FillOnce;

    fn lower(self, program: &mut ProgramBuilder) -> FillOnce {
        let sub = DeclareSub.lower(program);
        let body_end = program.allocate_label();
        let after = program.allocate_label();
        Call(sub).lower(program);
        program.emit_insn(Insn::Goto { target_pc: after });
        program.preassign_label_to_next_insn(sub.label);
        program.emit_insn(Insn::Once {
            target_pc_when_reentered: body_end,
        });
        FillOnce {
            sub,
            body_end,
            after,
        }
    }
}

/// A subroutine whose body stands where it is first called, with its body:
/// [`BeginFillOnce`], the body, and [`EndFillOnce`]. Gives what the body
/// gave and the subroutine for the later calls.
pub struct FillOnceBody<B>(B);

impl<B> FillOnceBody<B> {
    pub fn new<R>(body: B) -> Self
    where
        B: FnOnce(&mut Scope<'_>) -> R,
    {
        Self(body)
    }
}

impl<B, R> Operation for FillOnceBody<B>
where
    B: FnOnce(&mut Scope<'_>) -> R,
{
    type Output = (R, Sub);

    fn lower(self, program: &mut ProgramBuilder) -> (R, Sub) {
        let fill = BeginFillOnce.lower(program);
        let out = (self.0)(&mut Scope::new(program));
        (out, EndFillOnce(fill).lower(program))
    }
}

/// Ends the body of the subroutine of [`BeginFillOnce`], and gives the
/// subroutine for the later calls.
pub struct EndFillOnce(pub FillOnce);

impl Operation for EndFillOnce {
    type Output = Sub;

    fn lower(self, program: &mut ProgramBuilder) -> Sub {
        let FillOnce {
            sub,
            body_end,
            after,
        } = self.0;
        program.preassign_label_to_next_insn(body_end);
        Return(sub).lower(program);
        program.preassign_label_to_next_insn(after);
        sub
    }
}
