//! The environment of the expressions of a part of the program: the values
//! that its expressions are bound to.
//!
//! The resolver keeps the bindings ("the value of this expression is in
//! this register") that the lowering of an expression reads. Before, a site
//! saved the length of that list and the on/off state of its lookup,
//! changed both, and set them back by hand at the end. [`WithBindings`] is
//! the scope of section 4 of `SPEC.md`: its body adds bindings with
//! [`bind_expr`], and the bindings and the state end with the body.
//!
//! The paths in the comments are relative to `core/translate/`.

use super::val::Val;
use crate::{ast, translate::emitter::Resolver};
use std::borrow::Cow;

/// Says that the value of `expr` is in `val` in the current scope of
/// bindings. Code that computes an expression equal to `expr` then reads
/// `val`.
///
/// Sites: the results of the functions of a window and the columns that a
/// window carries from its source, which the outer query reads
/// (`window.rs`).
pub fn bind_expr<'a>(resolver: &mut Resolver<'a>, expr: Cow<'a, ast::Expr>, val: Val) {
    resolver.cache_expr_reg(expr, val.reg, false);
}

/// What the lookup of bindings is after a [`WithBindings`].
pub enum After {
    /// On or off, as it was before. Sites: the RETURNING row image
    /// (`expr/emission.rs`), the leaf columns of a sorted GROUP BY
    /// (`group_by.rs`).
    Restore,
    /// Off. Sites: the columns of a written row that a CHECK constraint or
    /// an index expression reads (`emitter/mod.rs`). This records the old
    /// code, which turned the lookup off and did not look at its state
    /// before.
    Off,
}

/// Runs `body` in a new scope of bindings, with the lookup of bindings on.
/// The bindings that `body` adds end with it, and the lookup is then as
/// `after` says.
pub struct WithBindings<B> {
    pub after: After,
    pub body: B,
}

impl<B> WithBindings<B> {
    pub fn run<'a, R>(self, resolver: &mut Resolver<'a>) -> R
    where
        B: FnOnce(&mut Resolver<'a>) -> R,
    {
        let bound = resolver.expr_to_reg_cache.len();
        let lookup_was_on = resolver.expr_to_reg_cache_enabled;
        resolver.enable_expr_to_reg_cache();
        let out = (self.body)(resolver);
        resolver.expr_to_reg_cache.truncate(bound);
        resolver.expr_to_reg_cache_enabled = match self.after {
            After::Restore => lookup_was_on,
            After::Off => false,
        };
        out
    }
}
