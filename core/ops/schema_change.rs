//! The parts of a schema change that are not rows: the schema cookie, the
//! reload of the in-memory schema, and the B-trees of the objects.
//!
//! Each operation here is one instruction. The order of the instructions of
//! a schema change is the order in which the site runs the operations. The
//! sites do not agree on it: some bump the cookie before they reload the
//! schema, some after. An operation for the whole frame of a schema change,
//! which would own that order, does not exist yet.

use super::{val::Val, Operation};
use crate::{
    storage::pager::CreateBTreeFlags,
    vdbe::{
        builder::ProgramBuilder,
        insn::{Cookie, Insn},
    },
};

/// Sets the schema cookie of database `db` to `value`. This marks the
/// transaction as one that changed the schema, so that a rollback restores
/// the schema of the connection.
///
/// `value` is the schema version that the statement was compiled with, plus
/// one.
pub struct SetSchemaCookie {
    pub db: usize,
    pub value: i32,
    pub flag: CookieFlag,
}

/// The fifth operand of the instruction that sets the cookie.
pub enum CookieFlag {
    /// 0. Sites: all but one.
    None,
    /// 1. Sites: DROP VIEW (`core/translate/view.rs`).
    One,
}

impl Operation for SetSchemaCookie {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        program.emit_insn(Insn::SetCookie {
            db: self.db,
            cookie: Cookie::SchemaVersion,
            value: self.value,
            p5: match self.flag {
                CookieFlag::None => 0,
                CookieFlag::One => 1,
            },
        });
    }
}

/// Loads again, into the in-memory schema of database `db`, the rows of
/// `sqlite_schema` that pass `filter`. `filter` is the text of a WHERE
/// clause. `None` loads each row.
pub struct ReloadSchemaRows {
    pub db: usize,
    pub filter: Option<String>,
    /// For a trigger of the temp database: the database of its table.
    pub trigger_target_db: Option<usize>,
}

impl Operation for ReloadSchemaRows {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        program.emit_insn(Insn::ParseSchema {
            db: self.db,
            where_clause: self.filter,
            trigger_target_database_id: self.trigger_target_db,
        });
    }
}

/// Makes an empty B-tree in database `db`. Gives its root page.
pub struct NewBtree {
    pub db: usize,
    pub flags: CreateBTreeFlags,
}

impl Operation for NewBtree {
    type Output = Val;

    fn lower(self, program: &mut ProgramBuilder) -> Val {
        let reg = program.alloc_register();
        program.emit_insn(Insn::CreateBtree {
            db: self.db,
            root: reg,
            flags: self.flags,
        });
        Val { reg }
    }
}

/// Frees the pages of the B-tree with the root page `root` in database
/// `db`.
///
/// It does not report a root page that auto-vacuum moved. The site that
/// needs the report, DROP TABLE for the table itself, emits its instruction
/// by hand.
pub struct DestroyBtree {
    pub db: usize,
    pub root: i64,
}

impl Operation for DestroyBtree {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        program.emit_insn(Insn::Destroy {
            db: self.db,
            root: self.root,
            former_root_reg: 0,
            is_temp: 0,
        });
    }
}
