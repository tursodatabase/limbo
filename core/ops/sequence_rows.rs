//! Rows of `sqlite_sequence`, and of the backing table of a sequence.
//!
//! `sqlite_sequence` has one row for each AUTOINCREMENT table: the name of
//! the table and the largest rowid that the table used. It has no index and
//! no unique name, so a write deletes each row with the name and adds one.
//! The backing table of a sequence gets a new row for each new value, and
//! [`KeepOnlyRow`] deletes the rows of before.
//!
//! An INSERT into an AUTOINCREMENT table keeps `sqlite_sequence` open from
//! its start to its end ([`OpenSequenceTable`], [`CloseSequenceTable`]),
//! reads the row of the table once ([`ReadSequenceRow`]) and writes it at
//! the end ([`SetSequenceRow`]).
//!
//! These writes are bookkeeping of the engine: `changes()` does not count
//! them. The operations are apart from `plain_rows.rs`, whose deletes and
//! inserts count as changes of the statement.
//!
//! The registers and cursors of the retry loops of a sequence come in
//! through seams, in the wrappers of `core/translate/sequence.rs`, because
//! those loops are hand-written code.

use super::{
    val::{OpenCursor, Val},
    Operation,
};
use crate::{
    schema::{BTreeTable, SQLITE_SEQUENCE_TABLE_NAME},
    translate::{collate::CollationSeq, insert::autoincrement_bookkeeping_insert_flags},
    vdbe::{
        builder::{CursorType, ProgramBuilder},
        insn::{to_u32, CmpInsFlags, InsertFlags, Insn, RegisterOrLiteral},
    },
};
use std::sync::Arc;

/// Deletes each row of the table of `cursor` whose first column is not
/// equal to `keep`. The first column of the backing table of a sequence is
/// its rowid, and `keep` is the value of the row that the statement just
/// added. So the table has one row after this.
///
/// The scan is bytecode of the statement, and not work at commit time, so
/// that each page read can yield.
pub struct KeepOnlyRow<'a> {
    pub cursor: OpenCursor,
    /// The name of the backing table, for the delete instruction.
    pub table_name: &'a str,
    pub keep: Val,
}

impl Operation for KeepOnlyRow<'_> {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        let cursor_id = self.cursor.cursor;
        let end = program.allocate_label();
        let loop_top = program.allocate_label();
        let kept = program.allocate_label();
        program.emit_insn(Insn::Rewind {
            cursor_id,
            pc_if_empty: end,
        });
        program.preassign_label_to_next_insn(loop_top);
        let row_value = program.alloc_register();
        program.emit_column_or_rowid(cursor_id, 0, row_value);
        program.emit_insn(Insn::Eq {
            lhs: row_value,
            rhs: self.keep.reg,
            target_pc: kept,
            flags: CmpInsFlags::default(),
            collation: CollationSeq::for_internal_values(),
        });
        program.emit_insn(Insn::Delete {
            cursor_id,
            table_name: self.table_name.to_string(),
            // The delete is bookkeeping, not a change of a row by SQL.
            is_part_of_update: true,
        });
        program.preassign_label_to_next_insn(kept);
        program.emit_insn(Insn::Next {
            cursor_id,
            pc_if_next: loop_top,
            fullscan: false,
            is_index: false,
        });
        program.preassign_label_to_next_insn(end);
    }
}

/// Looks in the `sqlite_sequence` table of `cursor` for the row with the
/// name `name`, without regard to case.
///
/// The operation writes three places that the site gives. `value` gets the
/// `seq` of the row as an integer, or zero when there is no such row.
/// `rowid` gets the rowid of the row, or NULL. `name` gets the name as the
/// row stores it, which can differ in case.
pub struct ReadSequenceRow {
    pub cursor: OpenCursor,
    /// The table name as CREATE TABLE wrote it. It gets the name as the
    /// row stores it.
    pub name: Val,
    /// The normalized name, with which an older Turso version wrote the
    /// row, or `None` when the two names are the same. A row with another
    /// spelling is not a row of the table, as in SQLite.
    pub normalized_name: Option<Val>,
    pub value: Val,
    pub rowid: Val,
}

impl Operation for ReadSequenceRow {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        let cursor_id = self.cursor.cursor;
        program.emit_insn(Insn::Integer {
            dest: self.value.reg,
            value: 0,
        });
        program.emit_insn(Insn::Null {
            dest: self.rowid.reg,
            dest_end: None,
        });

        let loop_start = program.allocate_label();
        let loop_end = program.allocate_label();
        let next = program.allocate_label();

        program.emit_insn(Insn::Rewind {
            cursor_id,
            pc_if_empty: loop_end,
        });
        program.preassign_label_to_next_insn(loop_start);

        let stored_name = program.alloc_register();
        program.emit_column_or_rowid(cursor_id, 0, stored_name);
        let found = program.allocate_label();
        if let Some(normalized_name) = self.normalized_name {
            program.emit_insn(Insn::Eq {
                lhs: stored_name,
                rhs: normalized_name.reg,
                target_pc: found,
                flags: CmpInsFlags::default(),
                collation: CollationSeq::for_internal_values(),
            });
        }
        program.emit_insn(Insn::Ne {
            lhs: self.name.reg,
            rhs: stored_name,
            target_pc: next,
            flags: CmpInsFlags::default().jump_if_null(),
            collation: CollationSeq::for_internal_values(),
        });
        program.preassign_label_to_next_insn(found);
        program.emit_insn(Insn::Copy {
            src_reg: stored_name,
            dst_reg: self.name.reg,
            extra_amount: 0,
        });

        program.emit_column_or_rowid(cursor_id, 1, self.value.reg);
        // SQLite emits AddImm r[seq], 0 here. OP_AddImm always leaves an integer.
        program.emit_insn(Insn::AddImm {
            register: self.value.reg,
            value: 0,
        });
        program.emit_insn(Insn::RowId {
            cursor_id,
            dest: self.rowid.reg,
        });
        program.emit_insn(Insn::Goto {
            target_pc: loop_end,
        });

        program.preassign_label_to_next_insn(next);
        program.emit_insn(Insn::Next {
            cursor_id,
            pc_if_next: loop_start,
            fullscan: false,
            is_index: false,
        });
        program.preassign_label_to_next_insn(loop_end);
    }
}

/// Makes `value` the `seq` of the row with the name `name` in
/// `sqlite_sequence`: deletes each row with that name and adds one.
///
/// `table` is the `sqlite_sequence` table of database `db`. The lowering
/// opens a cursor of its own on it and closes it. The write counts neither
/// for `changes()` nor for `last_insert_rowid()`.
pub struct WriteSequenceRow<'a> {
    pub table: Arc<BTreeTable>,
    pub db: usize,
    pub name: &'a str,
    /// Another spelling of `name` whose rows the write deletes too: the
    /// normalized name of an AUTOINCREMENT table, which older Turso
    /// versions wrote. The same as `name` for the other sites.
    pub normalized_name: &'a str,
    pub value: Val,
}

impl Operation for WriteSequenceRow<'_> {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        let root = self.table.root_page;
        let cursor = program.alloc_cursor_id(CursorType::BTreeTable(self.table));
        program.emit_insn(Insn::OpenWrite {
            cursor_id: cursor,
            root_page: RegisterOrLiteral::Literal(root),
            db: self.db,
        });

        let name = program.emit_string8_new_reg(self.name.to_string());

        // Delete each row with the name.
        let insert = program.allocate_label();
        let loop_top = program.allocate_label();
        let kept = program.allocate_label();
        program.emit_insn(Insn::Rewind {
            cursor_id: cursor,
            pc_if_empty: insert,
        });
        program.preassign_label_to_next_insn(loop_top);
        let stored_name = program.alloc_register();
        program.emit_column_or_rowid(cursor, 0, stored_name);
        let delete = program.allocate_label();
        if self.normalized_name != self.name {
            let spelling = program.emit_string8_new_reg(self.normalized_name.to_string());
            program.mark_last_insn_constant();
            program.emit_insn(Insn::Eq {
                lhs: stored_name,
                rhs: spelling,
                target_pc: delete,
                flags: CmpInsFlags::default(),
                collation: CollationSeq::for_internal_values(),
            });
        }
        program.emit_insn(Insn::Ne {
            lhs: stored_name,
            rhs: name,
            target_pc: kept,
            flags: CmpInsFlags::default().jump_if_null(),
            collation: CollationSeq::for_internal_values(),
        });
        program.preassign_label_to_next_insn(delete);
        program.emit_insn(Insn::Delete {
            cursor_id: cursor,
            table_name: SQLITE_SEQUENCE_TABLE_NAME.to_string(),
            // `changes()` does not count the upkeep of sqlite_sequence.
            is_part_of_update: true,
        });
        program.preassign_label_to_next_insn(kept);
        program.emit_insn(Insn::Next {
            cursor_id: cursor,
            pc_if_next: loop_top,
            fullscan: false,
            is_index: false,
        });
        program.preassign_label_to_next_insn(insert);

        // Add the row (name, seq) with a new rowid.
        let columns = program.alloc_registers(2);
        program.emit_insn(Insn::Copy {
            src_reg: name,
            dst_reg: columns,
            extra_amount: 0,
        });
        program.emit_insn(Insn::Copy {
            src_reg: self.value.reg,
            dst_reg: columns + 1,
            extra_amount: 0,
        });
        let record = program.alloc_register();
        program.emit_insn(Insn::MakeRecord {
            start_reg: to_u32(columns),
            count: to_u32(2),
            dest_reg: to_u32(record),
            index_name: None,
            affinity_str: None,
        });
        let rowid = program.alloc_register();
        program.emit_insn(Insn::NewRowid {
            cursor,
            rowid_reg: rowid,
            prev_largest_reg: 0,
        });
        program.emit_insn(Insn::Insert {
            cursor,
            key_reg: rowid,
            record_reg: record,
            flag: InsertFlags::new().require_seek().skip_all_change_counts(),
            table_name: SQLITE_SEQUENCE_TABLE_NAME.to_string(),
        });
        program.emit_insn(Insn::Close { cursor_id: cursor });
    }
}

/// Opens `table`, the `sqlite_sequence` table of database `db`, for
/// writing, and gives the cursor.
///
/// Sites: the AUTOINCREMENT rows of INSERT, which keep the cursor from the
/// start of the statement to its end (`insert.rs`).
pub struct OpenSequenceTable {
    pub table: Arc<BTreeTable>,
    pub db: usize,
}

impl Operation for OpenSequenceTable {
    type Output = OpenCursor;

    fn lower(self, program: &mut ProgramBuilder) -> OpenCursor {
        let root = self.table.root_page;
        let cursor = program.alloc_cursor_id(CursorType::BTreeTable(self.table));
        program.emit_insn(Insn::OpenWrite {
            cursor_id: cursor,
            root_page: RegisterOrLiteral::Literal(root),
            db: self.db,
        });
        OpenCursor { cursor }
    }
}

/// Closes the cursor of [`OpenSequenceTable`]. Sites: the end of an INSERT
/// into an AUTOINCREMENT table (`insert.rs`).
pub struct CloseSequenceTable(pub OpenCursor);

impl Operation for CloseSequenceTable {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        program.emit_insn(Insn::Close {
            cursor_id: self.0.cursor,
        });
    }
}

/// Makes `value` the `seq` of the row with the name `name` in
/// `sqlite_sequence`, through `cursor`. When `rowid` holds the rowid of that
/// row, the row is written again. When `rowid` is NULL, a row is added and
/// `rowid` gets its rowid.
///
/// `affinities` is the affinity string of the record. The write counts
/// neither for `changes()` nor for `last_insert_rowid()`.
///
/// This is not [`WriteSequenceRow`]: it writes one row whose rowid
/// [`ReadSequenceRow`] found, through a cursor that the site keeps open.
/// Sites: INSERT into an AUTOINCREMENT table (`insert.rs`).
pub struct SetSequenceRow {
    pub cursor: OpenCursor,
    pub rowid: Val,
    pub name: Val,
    pub value: Val,
    pub affinities: String,
}

impl Operation for SetSequenceRow {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        let cursor = self.cursor.cursor;
        let rowid = self.rowid.reg;
        let record = program.alloc_register();
        let columns = program.alloc_registers(2);
        program.emit_insn(Insn::Copy {
            src_reg: self.name.reg,
            dst_reg: columns,
            extra_amount: 0,
        });
        program.emit_insn(Insn::Copy {
            src_reg: self.value.reg,
            dst_reg: columns + 1,
            extra_amount: 0,
        });
        program.emit_insn(Insn::MakeRecord {
            start_reg: to_u32(columns),
            count: to_u32(2),
            dest_reg: to_u32(record),
            index_name: None,
            affinity_str: Some(self.affinities),
        });

        let update_existing = program.allocate_label();
        let end = program.allocate_label();
        program.emit_insn(Insn::NotNull {
            reg: rowid,
            target_pc: update_existing,
        });
        program.emit_insn(Insn::NewRowid {
            cursor,
            rowid_reg: rowid,
            prev_largest_reg: 0,
        });
        program.emit_insn(Insn::Insert {
            cursor,
            key_reg: rowid,
            record_reg: record,
            flag: autoincrement_bookkeeping_insert_flags(),
            table_name: SQLITE_SEQUENCE_TABLE_NAME.to_string(),
        });
        program.emit_insn(Insn::Goto { target_pc: end });

        program.preassign_label_to_next_insn(update_existing);
        // A trigger may have moved the cursor or removed the row since it was found.
        program.emit_insn(Insn::Insert {
            cursor,
            key_reg: rowid,
            record_reg: record,
            flag: autoincrement_bookkeeping_insert_flags().require_seek(),
            table_name: SQLITE_SEQUENCE_TABLE_NAME.to_string(),
        });
        program.preassign_label_to_next_insn(end);
    }
}
