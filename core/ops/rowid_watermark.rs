//! A new rowid that the table never had before, also not for a row that is
//! deleted now.
//!
//! The table `sqlite_sequence` keeps, under a name, the largest rowid that
//! was ever given: the watermark. It is the same row that an AUTOINCREMENT
//! table has there. `postgres/frontend/classes.rs` gives its oids this way.

use std::sync::Arc;

use super::{table_rows::OpenTable, val::Val, Operation};
use crate::{
    namespace::NamespaceId,
    schema::{BTreeTable, Schema, SQLITE_SEQUENCE_TABLE_NAME},
    translate::sequence::{emit_sqlite_sequence_row_read, emit_sqlite_sequence_row_write},
    vdbe::{
        builder::{CursorType, ProgramBuilder},
        insn::Insn,
    },
};

/// The table `sqlite_sequence` of a database, open for reading.
pub struct OpenWatermarks {
    table: Arc<BTreeTable>,
    db: usize,
    cursor: usize,
}

/// Opens `sqlite_sequence` of database `db` for reading. `schema` is the
/// schema of that database.
///
/// Gives `None`, and emits nothing, when the schema has no such table.
pub struct OpenWatermarksForRead<'a> {
    pub schema: &'a Schema,
    pub db: usize,
}

impl Operation for OpenWatermarksForRead<'_> {
    type Output = Option<OpenWatermarks>;

    fn lower(self, program: &mut ProgramBuilder) -> Self::Output {
        let table = self
            .schema
            .get_btree_table(NamespaceId::ROOT, SQLITE_SEQUENCE_TABLE_NAME)?;
        let cursor = program.alloc_cursor_id(CursorType::BTreeTable(Arc::clone(&table)));
        program.emit_insn(Insn::OpenRead {
            cursor_id: cursor,
            root_page: table.root_page,
            db: self.db,
        });
        Some(OpenWatermarks {
            table,
            db: self.db,
            cursor,
        })
    }
}

/// Gives a new rowid for `table` and stores it as the watermark with the
/// name `name`.
///
/// The rowid is larger than each rowid of the table, larger than the
/// watermark, and larger than `above`. So a rowid is not given a second
/// time when the row with the largest rowid is deleted.
///
/// The operation writes no row of `table`. Each use opens a cursor of its
/// own on `sqlite_sequence` to write the watermark, and closes it.
pub struct NewRowidNeverReused<'t> {
    pub table: &'t OpenTable,
    pub watermarks: &'t OpenWatermarks,
    pub name: &'t str,
    pub above: i64,
}

impl Operation for NewRowidNeverReused<'_> {
    type Output = Val;

    fn lower(self, program: &mut ProgramBuilder) -> Val {
        let name_reg = program.emit_string8_new_reg(self.name.to_string());
        let watermark_reg = program.alloc_register();
        let watermark_rowid_reg = program.alloc_register();
        emit_sqlite_sequence_row_read(
            program,
            self.watermarks.cursor,
            name_reg,
            None,
            watermark_reg,
            watermark_rowid_reg,
        );
        let rowid_reg = program.alloc_register();
        program.emit_insn(Insn::NewRowid {
            cursor: self.table.cursor,
            rowid_reg,
            prev_largest_reg: 0,
        });
        let above_reg = program.alloc_register();
        program.emit_insn(Insn::Integer {
            value: self.above,
            dest: above_reg,
        });
        program.emit_insn(Insn::MemMax {
            dest_reg: watermark_reg,
            src_reg: above_reg,
        });
        program.emit_insn(Insn::AddImm {
            register: watermark_reg,
            value: 1,
        });
        program.emit_insn(Insn::MemMax {
            dest_reg: rowid_reg,
            src_reg: watermark_reg,
        });
        emit_sqlite_sequence_row_write(
            program,
            Arc::clone(&self.watermarks.table),
            self.watermarks.db,
            self.name,
            rowid_reg,
        );
        Val { reg: rowid_reg }
    }
}
