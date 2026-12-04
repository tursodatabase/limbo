//! Rows of `sqlite_stat1`, the table that ANALYZE writes.
//!
//! A row has three columns: the name of a table, the name of an index of
//! that table or NULL, and the statistics as a text. The table has no index.
//! ANALYZE opens it as a `PlainTable` (`plain_rows.rs`).
//!
//! The operations here are apart from `plain_rows.rs` because ANALYZE
//! follows the bytecode of SQLite: its delete scan and its inserts do not
//! have the instruction order of the other internal tables.
//!
//! Not here: the scan of an index that computes the statistics text
//! (`emit_index_stats` in `core/translate/analyze.rs`). It jumps into the
//! middle of a sequence of instructions.

use super::{plain_rows::PlainTable, val::Val, Operation};
use crate::{
    schema::BTreeTable,
    translate::{collate::CollationSeq, emitter::emit_jump_if_other_spelling},
    vdbe::{
        affinity::Affinity,
        builder::{CursorType, ProgramBuilder},
        insn::{to_u32, Insn},
        BranchOffset,
    },
};
use std::sync::Arc;

/// The name of the statistics table, for its delete and insert
/// instructions.
const STAT_TABLE_NAME: &str = "sqlite_stat1";

/// Deletes the rows of the statistics table for the table with the name
/// `tbl`. With `idx`, deletes only the row of that index.
///
/// A row has the names as the CREATE statements wrote them, as in SQLite. A
/// row that an older Turso version wrote has the normalized names, so the
/// delete finds the rows of both spellings.
///
/// `changes()` counts each row.
pub struct DeleteStatRows<'t, 'n> {
    pub table: &'t PlainTable,
    pub tbl: StatName<'n>,
    pub idx: Option<StatName<'n>>,
}

/// The two spellings of the name of a table or an index in a row of the
/// statistics table.
#[derive(Clone, Copy)]
pub struct StatName<'n> {
    /// The name as the CREATE statement wrote it.
    pub written: &'n str,
    /// The normalized name.
    pub normalized: &'n str,
}

impl Operation for DeleteStatRows<'_, '_> {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        let cursor = self.table.cursor();
        let end = program.allocate_label();
        program.emit_insn(Insn::Rewind {
            cursor_id: cursor,
            pc_if_empty: end,
        });
        let loop_start = program.allocate_label();
        program.preassign_label_to_next_insn(loop_start);

        let other_row = program.allocate_label();
        lower_name_test(program, cursor, 0, self.tbl, other_row);
        if let Some(idx) = self.idx {
            lower_name_test(program, cursor, 1, idx, other_row);
        }
        // Nothing reads the rowid. SQLite reads it here too.
        let rowid = program.alloc_register();
        program.emit_insn(Insn::RowId {
            cursor_id: cursor,
            dest: rowid,
        });
        program.emit_insn(Insn::Delete {
            cursor_id: cursor,
            table_name: STAT_TABLE_NAME.to_string(),
            is_part_of_update: false,
        });
        // The path of a deleted row has an advance of its own. When the
        // table has no next row, it falls through to the second advance,
        // which then ends the scan.
        program.emit_insn(Insn::Next {
            cursor_id: cursor,
            pc_if_next: loop_start,
            fullscan: false,
            is_index: false,
        });

        program.preassign_label_to_next_insn(other_row);
        program.emit_insn(Insn::Next {
            cursor_id: cursor,
            pc_if_next: loop_start,
            fullscan: false,
            is_index: false,
        });
        program.preassign_label_to_next_insn(end);
    }
}

/// A table that ANALYZE gathers statistics of: a read cursor on it, and the
/// first registers of its row in the statistics table.
pub struct AnalyzedTable {
    cursor: usize,
    /// Three registers that follow each other, for the three columns of
    /// the row. The first has the table name.
    row: usize,
}

/// Opens the table `table` of database `db` for reading, and puts `name` in
/// the register of the first column of its statistics row.
///
/// ANALYZE runs this for each table, also when it then writes no row for
/// the table itself ([`AddRowCountStat`]), as SQLite does.
pub struct StartTableStats {
    pub table: Arc<BTreeTable>,
    pub db: usize,
    /// The name of the table as the statistics table stores it.
    pub name: String,
}

impl Operation for StartTableStats {
    type Output = AnalyzedTable;

    fn lower(self, program: &mut ProgramBuilder) -> AnalyzedTable {
        let root_page = self.table.root_page;
        let cursor = program.alloc_cursor_id(CursorType::BTreeTable(self.table));
        program.emit_insn(Insn::OpenRead {
            cursor_id: cursor,
            root_page,
            db: self.db,
        });
        let row = program.alloc_registers(3);
        program.emit_insn(Insn::String8 {
            value: self.name,
            dest: row,
        });
        program.mark_last_insn_constant();
        AnalyzedTable { cursor, row }
    }
}

/// Adds the row of the table itself to the statistics table: the name, a
/// NULL index name, and the number of rows as a text. Adds no row for an
/// empty table.
///
/// ANALYZE runs this only for a table that has no index without a WHERE
/// clause, as SQLite does: the row of such an index has the row count.
pub struct AddRowCountStat<'t> {
    pub stats: &'t PlainTable,
    pub of: AnalyzedTable,
}

impl Operation for AddRowCountStat<'_> {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        let row = self.of.row;
        let index_name = row + 1;
        let stat = row + 2;
        let record = program.alloc_register();
        let count = program.alloc_register();
        program.emit_insn(Insn::Count {
            cursor_id: self.of.cursor,
            target_reg: count,
            exact: true,
        });
        let no_rows = program.allocate_label();
        program.emit_insn(Insn::IfNot {
            reg: count,
            target_pc: no_rows,
            jump_if_null: false,
        });
        program.emit_insn(Insn::Null {
            dest: index_name,
            dest_end: None,
        });
        // The statistics text of a table is its row count as a text.
        program.emit_insn(Insn::Copy {
            src_reg: count,
            dst_reg: stat,
            extra_amount: 0,
        });
        program.emit_insn(Insn::Cast {
            reg: stat,
            affinity: Affinity::Text,
        });
        lower_insert(program, self.stats, row, record);
        program.preassign_label_to_next_insn(no_rows);
    }
}

/// Adds the row of the index `idx` of the table `tbl` to the statistics
/// table, with the statistics text `stat`.
pub struct AddIndexStatRow<'t, 'n> {
    pub stats: &'t PlainTable,
    pub tbl: &'n str,
    pub idx: &'n str,
    pub stat: Val,
}

impl Operation for AddIndexStatRow<'_, '_> {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        let row = program.alloc_registers(3);
        program.emit_insn(Insn::String8 {
            value: self.tbl.to_string(),
            dest: row,
        });
        program.mark_last_insn_constant();
        program.emit_insn(Insn::String8 {
            value: self.idx.to_string(),
            dest: row + 1,
        });
        program.mark_last_insn_constant();
        program.emit_insn(Insn::Copy {
            src_reg: self.stat.reg,
            dst_reg: row + 2,
            extra_amount: 0,
        });
        let record = program.alloc_register();
        lower_insert(program, self.stats, row, record);
    }
}

/// Emits the test that the column at `column` of the row under `cursor` is
/// equal to the text `name`. A row that fails goes to `other_row`. The
/// text is a constant of the program.
fn lower_name_test(
    program: &mut ProgramBuilder,
    cursor: usize,
    column: usize,
    name: StatName<'_>,
    other_row: BranchOffset,
) {
    let stored = program.alloc_register();
    program.emit_insn(Insn::Column {
        cursor_id: cursor,
        column,
        dest: stored,
        default: None,
    });
    let wanted = program.alloc_register();
    program.emit_insn(Insn::String8 {
        value: name.normalized.to_string(),
        dest: wanted,
    });
    program.mark_last_insn_constant();
    let matches = program.allocate_label();
    emit_jump_if_other_spelling(program, stored, name.written, name.normalized, matches);
    program.emit_insn(Insn::Ne {
        lhs: stored,
        rhs: wanted,
        target_pc: other_row,
        flags: Default::default(),
        collation: CollationSeq::for_internal_values(),
    });
    program.preassign_label_to_next_insn(matches);
}

/// Makes the record of the three registers from `row` in `record`, and
/// inserts it with a new rowid.
fn lower_insert(program: &mut ProgramBuilder, stats: &PlainTable, row: usize, record: usize) {
    program.emit_insn(Insn::MakeRecord {
        start_reg: to_u32(row),
        count: to_u32(3),
        dest_reg: to_u32(record),
        index_name: None,
        affinity_str: None,
    });
    let rowid = program.alloc_register();
    program.emit_insn(Insn::NewRowid {
        cursor: stats.cursor(),
        rowid_reg: rowid,
        prev_largest_reg: 0,
    });
    // FIXME: SQLite sets OPFLAG_APPEND on the insert, but that's not supported in turso right now.
    program.emit_insn(Insn::Insert {
        cursor: stats.cursor(),
        key_reg: rowid,
        record_reg: record,
        flag: Default::default(),
        table_name: STAT_TABLE_NAME.to_string(),
    });
}
