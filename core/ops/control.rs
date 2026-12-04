//! Control with bodies: an operation that opens a part of the program, the
//! body that fills the part, and the end of the part, as one value.
//!
//! An operation such as [`SkipWhenSet`](super::state::SkipWhenSet) opens a
//! part: it gives a handle (a [`Part`]) whose end must be placed after the
//! code of the part. The forms of this file take the body as a closure that
//! gets a [`Scope`], and place the end themselves, so a site cannot forget
//! the end or put it in the wrong place:
//!
//! ```ignore
//! cx.run(SkipWhenSet(flag).over(|cx| {
//!     cx.run(Return(sub));
//! }));
//! ```
//!
//! A body gets only a [`Scope`]. It runs operations. While the translator
//! is not all on operations, a body that calls hand-written code takes the
//! program through [`Scope::seam_program`].
//!
//! [`Block`] and [`Repeat`] are the two forms of a place in one sequence:
//! the exit after a body, and the start of a body that jumps back.
//!
//! The paths in the comments are relative to `core/translate/`.

use super::{
    target::{NewTarget, PlaceTarget, Target},
    Operation, Scope,
};
use crate::{vdbe::builder::ProgramBuilder, Result};

/// The handle of a part of the program that an operation opened. [`close`]
/// places the end of the part.
///
/// [`close`]: Part::close
pub trait Part {
    /// Places the end of the part here, after its body.
    fn close(self, program: &mut ProgramBuilder);
}

/// An operation that a site may leave out. `None` emits nothing. Sites: a
/// part that only an uncorrelated subquery skips after its first run
/// (`subquery.rs`).
impl<O: Operation> Operation for Option<O> {
    type Output = Option<O::Output>;

    fn lower(self, program: &mut ProgramBuilder) -> Self::Output {
        self.map(|operation| operation.lower(program))
    }
}

/// A part that an operation of an `Option` opened, or no part.
impl<P: Part> Part for Option<P> {
    fn close(self, program: &mut ProgramBuilder) {
        if let Some(part) = self {
            part.close(program);
        }
    }
}

/// An operation that opens a part of the program. Each such operation gets
/// the methods of this trait, which give it a body.
pub trait Opens: Operation + Sized
where
    Self::Output: Part,
{
    /// The part with `body`, which does not read the handle of the part.
    fn over<B, R>(self, body: B) -> Over<Self, B>
    where
        B: FnOnce(&mut Scope<'_>) -> R,
    {
        Over { open: self, body }
    }

    /// The part with `body`, which reads the handle of the part: a jump to
    /// one of its places, for example.
    fn with<B, R>(self, body: B) -> With<Self, B>
    where
        B: FnOnce(&mut Scope<'_>, &Self::Output) -> R,
    {
        With { open: self, body }
    }
}

impl<O> Opens for O
where
    O: Operation,
    O::Output: Part,
{
}

/// An operation that can fail and that opens a part of the program.
pub trait TryOpens<P: Part>: Operation<Output = Result<P>> + Sized {
    /// The part with `body`, which does not read the handle of the part.
    fn try_over<B, R>(self, body: B) -> TryWith<Self, impl FnOnce(&mut Scope<'_>, &P) -> Result<R>>
    where
        B: FnOnce(&mut Scope<'_>) -> Result<R>,
    {
        TryWith {
            open: self,
            body: move |cx: &mut Scope<'_>, _: &P| body(cx),
        }
    }

    /// The part with `body`, which reads the handle of the part.
    fn try_with<B, R>(self, body: B) -> TryWith<Self, B>
    where
        B: FnOnce(&mut Scope<'_>, &P) -> Result<R>,
    {
        TryWith { open: self, body }
    }
}

impl<O, P> TryOpens<P> for O
where
    O: Operation<Output = Result<P>>,
    P: Part,
{
}

/// A part of the program with a body that does not read the handle of the
/// part. See [`Opens::over`].
pub struct Over<O, B> {
    open: O,
    body: B,
}

impl<O, B, R> Operation for Over<O, B>
where
    O: Operation,
    O::Output: Part,
    B: FnOnce(&mut Scope<'_>) -> R,
{
    type Output = R;

    fn lower(self, program: &mut ProgramBuilder) -> R {
        let part = self.open.lower(program);
        let out = (self.body)(&mut Scope::new(program));
        part.close(program);
        out
    }
}

/// A part of the program with a body that reads the handle of the part.
/// See [`Opens::with`].
pub struct With<O, B> {
    open: O,
    body: B,
}

impl<O, B, R> Operation for With<O, B>
where
    O: Operation,
    O::Output: Part,
    B: FnOnce(&mut Scope<'_>, &O::Output) -> R,
{
    type Output = R;

    fn lower(self, program: &mut ProgramBuilder) -> R {
        let part = self.open.lower(program);
        let out = (self.body)(&mut Scope::new(program), &part);
        part.close(program);
        out
    }
}

/// A part of the program that an operation that can fail opened, with its
/// body. See [`TryOpens`]. When the opening or the body fails, the part is
/// not closed: the statement does not compile.
pub struct TryWith<O, B> {
    open: O,
    body: B,
}

impl<O, B, P, R> Operation for TryWith<O, B>
where
    O: Operation<Output = Result<P>>,
    P: Part,
    B: FnOnce(&mut Scope<'_>, &P) -> Result<R>,
{
    type Output = Result<R>;

    fn lower(self, program: &mut ProgramBuilder) -> Result<R> {
        let part = self.open.lower(program)?;
        let out = (self.body)(&mut Scope::new(program), &part)?;
        part.close(program);
        Ok(out)
    }
}

/// A sequence with an exit: the body gets a [`Target`] that is placed after
/// the body. A jump to it leaves the sequence.
pub struct Block<B>(B);

impl<B> Block<B> {
    pub fn new<R>(body: B) -> Self
    where
        B: FnOnce(&mut Scope<'_>, Target) -> R,
    {
        Self(body)
    }
}

impl<B, R> Operation for Block<B>
where
    B: FnOnce(&mut Scope<'_>, Target) -> R,
{
    type Output = R;

    fn lower(self, program: &mut ProgramBuilder) -> R {
        let exit = NewTarget.lower(program);
        let out = (self.0)(&mut Scope::new(program), exit);
        PlaceTarget(exit).lower(program);
        out
    }
}

/// A sequence that can start again: the body gets a [`Target`] that is
/// placed before the body. A jump to it runs the body again.
pub struct Repeat<B>(B);

impl<B> Repeat<B> {
    pub fn new<R>(body: B) -> Self
    where
        B: FnOnce(&mut Scope<'_>, Target) -> R,
    {
        Self(body)
    }
}

impl<B, R> Operation for Repeat<B>
where
    B: FnOnce(&mut Scope<'_>, Target) -> R,
{
    type Output = R;

    fn lower(self, program: &mut ProgramBuilder) -> R {
        let start = NewTarget.lower(program);
        PlaceTarget(start).lower(program);
        (self.0)(&mut Scope::new(program), start)
    }
}
