//! Statements that are one action on a database: transaction control,
//! VACUUM, and the values of the database header that a PRAGMA sets.
//!
//! Each operation here is one instruction. The paths in the comments are
//! relative to `core/translate/`.

use super::{val::Val, Operation};
use crate::{
    translate::emitter::TransactionMode,
    vdbe::{
        builder::ProgramBuilder,
        insn::{Cookie, Insn},
    },
    CdcVersion,
};

/// Starts an explicit transaction: the connection leaves autocommit mode.
/// No database is locked here. Sites: BEGIN (`transaction.rs`).
pub struct BeginTransaction {
    /// The transaction is one of BEGIN CONCURRENT.
    pub concurrent: bool,
    /// The transaction may not write.
    pub read_only: bool,
}

impl Operation for BeginTransaction {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        program.emit_insn(Insn::AutoCommit {
            auto_commit: false,
            rollback: false,
            concurrent: self.concurrent,
            read_only: self.read_only,
        });
    }
}

/// Starts a write transaction on database `db` now. `schema_cookie` is the
/// schema version that the statement was compiled with. Sites: BEGIN
/// IMMEDIATE and BEGIN EXCLUSIVE, one for each database
/// (`transaction.rs`).
pub struct TakeWriteLock {
    pub db: usize,
    pub schema_cookie: u32,
}

impl Operation for TakeWriteLock {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        program.emit_insn(Insn::Transaction {
            db: self.db,
            tx_mode: TransactionMode::Write,
            schema_cookie: self.schema_cookie,
        });
    }
}

/// Commits the explicit transaction: the connection goes back to
/// autocommit mode. Sites: COMMIT (`transaction.rs`).
pub struct CommitTransaction;

impl Operation for CommitTransaction {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        program.emit_insn(Insn::AutoCommit {
            auto_commit: true,
            rollback: false,
            concurrent: false,
            read_only: false,
        });
    }
}

/// Rebuilds database `db` in place. Sites: VACUUM (`vacuum.rs`).
pub struct Vacuum {
    pub db: usize,
}

impl Operation for Vacuum {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        program.emit_insn(Insn::Vacuum { db: self.db });
    }
}

/// Writes a compact copy of the database with the name `schema_name` to the
/// file whose path is `path`. Sites: VACUUM INTO (`vacuum.rs`).
pub struct VacuumInto {
    pub schema_name: String,
    pub path: Val,
}

impl Operation for VacuumInto {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        program.emit_insn(Insn::VacuumInto {
            schema_name: self.schema_name,
            dest_reg: self.path.reg,
        });
    }
}

/// A value of the database header that an application owns.
pub enum HeaderField {
    /// Sites: PRAGMA application_id (`pragma.rs`).
    ApplicationId,
    /// Sites: PRAGMA user_version (`pragma.rs`).
    UserVersion,
}

/// Stores `value` in a field of the header of database `db`. For the schema
/// cookie, see [`super::schema_change::SetSchemaCookie`].
pub struct SetHeaderField {
    pub db: usize,
    pub field: HeaderField,
    pub value: i32,
}

impl Operation for SetHeaderField {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        program.emit_insn(Insn::SetCookie {
            db: self.db,
            cookie: match self.field {
                HeaderField::ApplicationId => Cookie::ApplicationId,
                HeaderField::UserVersion => Cookie::UserVersion,
            },
            value: self.value,
            p5: 1,
        });
    }
}

/// Does nothing. A statement that is accepted and has no effect still has
/// one instruction. Sites: PRAGMA schema_version with a value
/// (`pragma.rs`).
pub struct NoEffect;

impl Operation for NoEffect {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        program.emit_insn(Insn::Noop {});
    }
}

/// Turns change data capture of the connection on or off, as the text
/// `mode` says. To turn it on, the instruction creates the capture table
/// `table_name` and the version table when they are missing, and records
/// `version`. Sites: PRAGMA capture_data_changes_conn (`pragma.rs`).
pub struct SetCaptureMode {
    pub table_name: String,
    pub version: CdcVersion,
    pub mode: String,
}

impl Operation for SetCaptureMode {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        program.emit_insn(Insn::InitCdcVersion {
            cdc_table_name: self.table_name,
            version: self.version,
            cdc_mode: self.mode,
        });
    }
}
