//! Changes of the in-memory schema of a connection.
//!
//! A schema change writes the stored rows first, with the operations of
//! [`super::plain_rows`] and [`super::table_rows`] or through the `Catalog`
//! trait. Then it makes the same change in the schema that the connection
//! holds in memory, with [`ChangeSchemaInMemory`]. The other way to do the
//! second step is [`super::schema_change::ReloadSchemaRows`], which reads
//! the stored rows again.
//!
//! The paths in the comments are relative to `core/translate/`.

use std::sync::Arc;

use super::Operation;
use crate::{
    namespace::NamespaceId,
    schema::Index,
    vdbe::{
        builder::ProgramBuilder,
        insn::{AddColumnData, AddSequenceData, AlterColumnData, Insn, RenameTableData, TypeText},
    },
};

/// Makes one change in the in-memory schema of database `db`. It writes no
/// row and no page.
///
/// Each variant is one instruction. The site decides where the change
/// stands against the schema cookie: before it at some sites, after it at
/// others.
pub enum ChangeSchemaInMemory {
    /// Removes the table and its indexes. Sites: DROP TABLE
    /// (`schema/mod.rs`).
    DropTable {
        db: usize,
        namespace: NamespaceId,
        table_name: String,
    },
    /// Sites: DROP INDEX (`index.rs`).
    DropIndex {
        db: usize,
        namespace: NamespaceId,
        index: Arc<Index>,
    },
    /// Sites: DROP VIEW (`view.rs`).
    DropView {
        db: usize,
        namespace: NamespaceId,
        view_name: String,
    },
    /// Sites: DROP TRIGGER (`trigger.rs`).
    DropTrigger {
        db: usize,
        namespace: NamespaceId,
        trigger_name: String,
    },
    /// Adds the type that the text of a CREATE TYPE statement defines.
    /// Sites: CREATE TYPE (`schema/mod.rs`).
    AddType { db: usize, sql: TypeText },
    /// Sites: DROP TYPE (`schema/mod.rs`).
    DropType { db: usize, type_name: String },
    /// Sites: CREATE SCHEMA (`schema/mod.rs`).
    AddNamespace {
        db: usize,
        namespace: NamespaceId,
        name: String,
    },
    /// Sites: DROP SCHEMA (`schema/mod.rs`).
    DropNamespace { db: usize, namespace: NamespaceId },
    /// Sites: CREATE SEQUENCE (`sequence.rs`).
    AddSequence { data: Box<AddSequenceData> },
    /// Removes the sequence and its backing table. Sites: DROP SEQUENCE,
    /// and DROP TABLE for the sequence of an AUTOINCREMENT column
    /// (`sequence.rs`).
    DropSequence {
        db: usize,
        namespace: NamespaceId,
        seq_name: String,
    },
    /// Sites: ALTER TABLE ADD COLUMN (`alter.rs`).
    AddColumn { data: Box<AddColumnData> },
    /// Sites: ALTER TABLE DROP COLUMN (`alter.rs`).
    DropColumn {
        db: usize,
        namespace: NamespaceId,
        table: String,
        column_index: usize,
    },
    /// Sites: ALTER TABLE ALTER COLUMN and RENAME COLUMN (`alter.rs`).
    AlterColumn { data: Box<AlterColumnData> },
    /// Sites: ALTER TABLE RENAME TO, for a B-tree table and for a virtual
    /// table (`alter.rs`).
    RenameTable {
        db: usize,
        namespace: NamespaceId,
        from: String,
        to: String,
    },
}

impl Operation for ChangeSchemaInMemory {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        program.emit_insn(match self {
            Self::DropTable {
                db,
                namespace,
                table_name,
            } => Insn::DropTable {
                db,
                namespace,
                _p2: 0,
                _p3: 0,
                table_name,
            },
            Self::DropIndex {
                db,
                namespace,
                index,
            } => Insn::DropIndex {
                db,
                namespace,
                index,
            },
            Self::DropView {
                db,
                namespace,
                view_name,
            } => Insn::DropView {
                db,
                namespace,
                view_name,
            },
            Self::DropTrigger {
                db,
                namespace,
                trigger_name,
            } => Insn::DropTrigger {
                db,
                namespace,
                trigger_name,
            },
            Self::AddType { db, sql } => Insn::AddType { db, sql },
            Self::DropType { db, type_name } => Insn::DropType { db, type_name },
            Self::AddNamespace {
                db,
                namespace,
                name,
            } => Insn::AddNamespace {
                db,
                namespace,
                name,
            },
            Self::DropNamespace { db, namespace } => Insn::DropNamespace { db, namespace },
            Self::AddSequence { data } => Insn::AddSequence { data },
            Self::DropSequence {
                db,
                namespace,
                seq_name,
            } => Insn::DropSequence {
                db,
                namespace,
                seq_name,
            },
            Self::AddColumn { data } => Insn::AddColumn { data },
            Self::DropColumn {
                db,
                namespace,
                table,
                column_index,
            } => Insn::DropColumn {
                db,
                namespace,
                table,
                column_index,
            },
            Self::AlterColumn { data } => Insn::AlterColumn { data },
            Self::RenameTable {
                db,
                namespace,
                from,
                to,
            } => Insn::RenameTable {
                data: Box::new(RenameTableData {
                    db,
                    namespace,
                    from,
                    to,
                }),
            },
        });
    }
}
