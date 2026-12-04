//! Temporary indexes of a statement, and the loops that send their rows on.
//!
//! The handle [`TempIndex`] is an index that lives as long as the statement
//! and that is open. [`OpenTempIndex`] makes one. The loops are:
//! - [`ForwardRows`], which sends each row of an index to a query
//!   destination, with OFFSET and LIMIT;
//! - [`SortRows`], which sorts the rows of an index and sends them to a
//!   query destination, with OFFSET and LIMIT.
//!
//! The handle [`TempTable`] is a cursor on a temporary table.
//! [`OpenTempTable`] makes the table, [`OpenSecondCursor`] gives one more
//! cursor on it, [`AppendRow`], [`CopyRowIn`], [`DeleteRowUnderCursor`]
//! and [`ClearTempTable`] change its rows, and [`CloseTempTable`] closes
//! the cursor.
//!
//! A query destination (`QueryDestination` of `plan.rs`) holds the cursor
//! number of its index, because the code that emits a result row reads it.
//! [`TempIndex::destination`] gives the destination of a handle, so a site
//! does not see the number.
//!
//! The paths in the comments are relative to `core/translate/`.

use super::{
    state::{Cell, Counter},
    val::{OpenCursor, Vals},
    Operation,
};
use crate::{
    alloc::TursoIteratorExt,
    ast::SortOrder,
    emit_explain,
    schema::{BTreeTable, Index, PseudoCursorType},
    sync::Arc,
    translate::{
        collate::CollationSeq,
        eqp::{EqpDetail, EqpSortMethod},
        order_by::sorter_insert,
        plan::{CompoundOrderByKey, QueryDestination},
        result_row::emit_columns_to_destination,
    },
    turso_assert_eq,
    vdbe::{
        builder::{CursorType, ProgramBuilder},
        insn::{to_u32, InsertFlags, Insn, SorterOpenData},
    },
    Result,
};

/// A temporary index of the statement that is open.
#[derive(Debug, Clone)]
pub struct TempIndex {
    cursor: usize,
    index: Arc<Index>,
}

/// What a query does with each of its rows in the index that is its
/// destination.
pub enum Rows {
    /// It inserts the row. Sites: the terms of UNION and INTERSECT, the
    /// left term of EXCEPT, and the terms of a compound SELECT with ORDER
    /// BY.
    Inserted,
    /// It deletes the entry that is equal to the row. Sites: the right term
    /// of EXCEPT.
    Deleted,
}

impl TempIndex {
    /// The columns of the index.
    pub fn index(&self) -> &Arc<Index> {
        &self.index
    }

    /// The query destination that puts the rows of a query in this index.
    /// `affinity` is the affinity that each row gets before the insert.
    pub fn destination(&self, affinity: Option<Arc<String>>, rows: Rows) -> QueryDestination {
        QueryDestination::EphemeralIndex {
            cursor_id: self.cursor,
            index: self.index.clone(),
            affinity_str: affinity,
            is_delete: matches!(rows, Rows::Deleted),
        }
    }

    /// A seam of the migration: the handle of the index of a query
    /// destination that other code made. `None` when the destination is not
    /// an index. Sites: a UNION or an EXCEPT that removes its duplicates
    /// directly in the index of the destination (`compound_select.rs`).
    ///
    /// Count the uses with `rg 'seam_from_destination'`. The count can only
    /// go down.
    pub(crate) fn seam_from_destination(destination: &QueryDestination) -> Option<Self> {
        match destination {
            QueryDestination::EphemeralIndex {
                cursor_id, index, ..
            } => Some(Self {
                cursor: *cursor_id,
                index: index.clone(),
            }),
            _ => None,
        }
    }
}

/// Opens a new temporary index with the columns of `0`, and gives its
/// handle.
pub struct OpenTempIndex(pub Arc<Index>);

impl Operation for OpenTempIndex {
    type Output = TempIndex;

    fn lower(self, program: &mut ProgramBuilder) -> TempIndex {
        let cursor = program.alloc_cursor_id(CursorType::BTreeIndex(self.0.clone()));
        program.emit_insn(Insn::OpenEphemeral {
            cursor_id: cursor,
            is_table: false,
        });
        TempIndex {
            cursor,
            index: self.0,
        }
    }
}

/// Where the loop of [`ForwardRows`] goes when the index has no row.
pub enum OnEmpty {
    /// To the instruction that steps to the next row, which then finds no
    /// row. Sites: the rows of UNION and EXCEPT.
    ToAdvance,
    /// To the end of the loop. Sites: the rows of INTERSECT.
    ToEnd,
}

/// Sends each row of the index `from` to the destination `to`, and closes
/// the index.
///
/// With `only_in`, a row is sent only when the other index has an equal
/// entry. The other index is closed too.
///
/// The OFFSET counter skips rows before they are read from the index. The
/// LIMIT counter ends the loop after the row that brings it to 0.
///
/// Sites: the rows of UNION, EXCEPT and INTERSECT that do not go directly
/// to the destination of the operator (`compound_select.rs`).
pub struct ForwardRows<'a> {
    pub from: &'a TempIndex,
    pub only_in: Option<&'a TempIndex>,
    pub offset: Option<Counter>,
    pub limit: Option<Counter>,
    /// The registers that each row is read into. All terms of a compound
    /// SELECT whose rows a parent query reads in place share them. `None`
    /// gives the loop registers of its own.
    pub row: Option<Vals>,
    pub to: &'a QueryDestination,
    pub on_empty: OnEmpty,
}

impl Operation for ForwardRows<'_> {
    type Output = Result<()>;

    fn lower(self, program: &mut ProgramBuilder) -> Result<()> {
        let from = self.from.cursor;
        let column_count = self.from.index.columns.len();
        let end = program.allocate_label();
        let next = program.allocate_label();
        let loop_start = program.allocate_label();
        let row_start = match self.row {
            Some(row) => {
                turso_assert_eq!(
                    row.count,
                    column_count,
                    "the row has the columns of the index"
                );
                row.start
            }
            None => program.alloc_registers(column_count),
        };
        program.emit_insn(Insn::Rewind {
            cursor_id: from,
            pc_if_empty: match self.on_empty {
                OnEmpty::ToAdvance => next,
                OnEmpty::ToEnd => end,
            },
        });
        program.preassign_label_to_next_insn(loop_start);
        if let Some(other) = self.only_in {
            let entry_reg = program.alloc_register();
            program.emit_insn(Insn::RowData {
                cursor_id: from,
                dest: entry_reg,
            });
            program.emit_insn(Insn::NotFound {
                cursor_id: other.cursor,
                target_pc: next,
                record_reg: entry_reg,
                num_regs: 0,
            });
        }
        if let Some(offset) = self.offset {
            program.emit_insn(Insn::IfPos {
                reg: offset.reg(),
                target_pc: next,
                decrement_by: 1,
            });
        }
        for column in 0..column_count {
            program.emit_insn(Insn::Column {
                cursor_id: from,
                column,
                dest: row_start + column,
                default: None,
            });
        }
        emit_columns_to_destination(program, self.to, row_start, column_count)?;
        if let Some(limit) = self.limit {
            program.emit_insn(Insn::DecrJumpZero {
                reg: limit.reg(),
                target_pc: end,
            });
        }
        program.preassign_label_to_next_insn(next);
        // The instruction steps as on a table. The index has no flag here.
        program.emit_insn(Insn::Next {
            cursor_id: from,
            pc_if_next: loop_start,
            fullscan: false,
            is_index: false,
        });
        program.preassign_label_to_next_insn(end);
        if let Some(other) = self.only_in {
            program.emit_insn(Insn::Close {
                cursor_id: other.cursor,
            });
        }
        program.emit_insn(Insn::Close { cursor_id: from });
        Ok(())
    }
}

/// The rows of [`SortRows`] in sorted order, before they go to their
/// destination. See [`SortRows`].
pub struct SortedRows {
    sorter: usize,
    record_reg: usize,
    column_count: usize,
    /// For each result column, its column in the sorter.
    columns: crate::alloc::Vec<usize>,
}

/// Moves the rows of the index `from` to a new sorter with the sort key
/// `order_by`, and closes the index. [`ForwardSortedRows`] sorts them and
/// sends them on.
///
/// The index holds the result columns and then a sequence number. The
/// sequence number is the last part of the sort key, so that rows with an
/// equal key keep the order in which the terms gave them. SQLite gives the
/// rows of the left term first, because it merges the terms.
///
/// Sites: a compound SELECT with ORDER BY (`compound_select.rs`).
pub struct SortRows<'a> {
    pub from: &'a TempIndex,
    pub order_by: &'a [CompoundOrderByKey],
    pub result_columns: usize,
}

impl Operation for SortRows<'_> {
    type Output = Result<SortedRows>;

    fn lower(self, program: &mut ProgramBuilder) -> Result<SortedRows> {
        let Self {
            from,
            order_by,
            result_columns: num_result_cols,
        } = self;
        let order_collations_nulls: crate::alloc::Vec<(
            SortOrder,
            CollationSeq,
            Option<crate::ast::NullsOrder>,
        )> = order_by
            .iter()
            .map(|(col_idx, order, nulls, explicit_collation)| {
                let collation = explicit_collation
                    .clone()
                    .unwrap_or_else(|| from.index.columns[*col_idx].collation.clone());
                (*order, collation, *nulls)
            })
            .chain(std::iter::once((
                SortOrder::Asc,
                CollationSeq::BINARY,
                None,
            )))
            .try_collect()?;

        // The columns of the sorter are the sort keys, the sequence number,
        // and then the result columns that are not a sort key. A result
        // column that is a sort key is stored once.
        let seq_slot = order_by.len();
        let data_start = order_by.len() + 1;
        let mut non_dedup_count = 0;
        let remappings: crate::alloc::Vec<(usize, bool)> = (0..num_result_cols)
            .map(|col_idx| {
                if let Some((sort_key_idx, _)) = order_by
                    .iter()
                    .enumerate()
                    .find(|(_, (ob_col, _, _, _))| *ob_col == col_idx)
                {
                    (sort_key_idx, true)
                } else {
                    let mapping = (data_start + non_dedup_count, false);
                    non_dedup_count += 1;
                    mapping
                }
            })
            .try_collect()?;
        let sorter_column_count = order_by.len() + 1 + non_dedup_count;

        let sort_cursor = program.alloc_cursor_id(CursorType::Sorter);
        program.emit_insn(Insn::SorterOpen {
            data: Box::new(SorterOpenData {
                cursor_id: sort_cursor,
                columns: order_collations_nulls.len(),
                order_collations_nulls,
            }),
        });

        let label_sorter_done = program.allocate_label();
        let label_sorter_loop = program.allocate_label();
        let read_regs = program.alloc_registers(num_result_cols + 1);
        let seq_reg = read_regs + num_result_cols;

        program.emit_insn(Insn::Rewind {
            cursor_id: from.cursor,
            pc_if_empty: label_sorter_done,
        });
        program.preassign_label_to_next_insn(label_sorter_loop);
        for col_idx in 0..num_result_cols {
            program.emit_insn(Insn::Column {
                cursor_id: from.cursor,
                column: col_idx,
                dest: read_regs + col_idx,
                default: None,
            });
        }
        // The sequence number follows the result columns in the index.
        program.emit_insn(Insn::Column {
            cursor_id: from.cursor,
            column: num_result_cols,
            dest: seq_reg,
            default: None,
        });

        let sorter_regs = program.alloc_registers(sorter_column_count);
        for (sort_key_idx, (col_idx, _, _, _)) in order_by.iter().enumerate() {
            program.emit_insn(Insn::Copy {
                src_reg: read_regs + col_idx,
                dst_reg: sorter_regs + sort_key_idx,
                extra_amount: 0,
            });
        }
        program.emit_insn(Insn::Copy {
            src_reg: seq_reg,
            dst_reg: sorter_regs + seq_slot,
            extra_amount: 0,
        });
        let mut sorter_data_idx = data_start;
        for (col_idx, &(_sorter_idx, deduplicated)) in remappings.iter().enumerate() {
            if !deduplicated {
                program.emit_insn(Insn::Copy {
                    src_reg: read_regs + col_idx,
                    dst_reg: sorter_regs + sorter_data_idx,
                    extra_amount: 0,
                });
                sorter_data_idx += 1;
            }
        }

        let record_reg = program.alloc_register();
        sorter_insert(
            program,
            sorter_regs,
            sorter_column_count,
            sort_cursor,
            record_reg,
        );

        // The instruction steps as on a table. The index has no flag here.
        program.emit_insn(Insn::Next {
            cursor_id: from.cursor,
            pc_if_next: label_sorter_loop,
            fullscan: false,
            is_index: false,
        });
        program.preassign_label_to_next_insn(label_sorter_done);
        program.emit_insn(Insn::Close {
            cursor_id: from.cursor,
        });
        Ok(SortedRows {
            sorter: sort_cursor,
            record_reg,
            column_count: sorter_column_count,
            columns: remappings
                .into_iter()
                .map(|(sorter_idx, _)| sorter_idx)
                .try_collect()?,
        })
    }
}

/// Sorts the rows of `rows` and sends each of them to the destination `to`,
/// in the order of the result columns.
///
/// The site makes the counters after [`SortRows`] and before this
/// operation. A LIMIT of 0 skips the sort. The OFFSET counter skips rows
/// before they are read from the sorter. The LIMIT counter ends the loop
/// after the row that brings it to 0.
///
/// `row` gets each row. Code that reads the result of the compound SELECT
/// in place reads these registers, so the site owns them.
///
/// Sites: a compound SELECT with ORDER BY (`compound_select.rs`).
pub struct ForwardSortedRows<'a> {
    pub rows: SortedRows,
    pub offset: Option<Counter>,
    pub limit: Option<Counter>,
    pub row: Vals,
    pub to: &'a QueryDestination,
}

impl Operation for ForwardSortedRows<'_> {
    type Output = Result<()>;

    fn lower(self, program: &mut ProgramBuilder) -> Result<()> {
        let SortedRows {
            sorter,
            record_reg,
            column_count,
            columns,
        } = self.rows;
        turso_assert_eq!(
            self.row.count,
            columns.len(),
            "the row has the result columns"
        );
        emit_explain!(
            program,
            false,
            EqpDetail::OrderBy {
                method: EqpSortMethod::Sorter,
            }
        );

        let pseudo_cursor =
            program.alloc_cursor_id(CursorType::Pseudo(PseudoCursorType { column_count }));
        program.emit_insn(Insn::OpenPseudo {
            cursor_id: pseudo_cursor,
            content_reg: record_reg,
            num_fields: column_count,
        });

        let sort_loop_start = program.allocate_label();
        let sort_loop_next = program.allocate_label();
        let sort_loop_end = program.allocate_label();

        if let Some(limit) = self.limit {
            program.emit_insn(Insn::IfNot {
                reg: limit.reg(),
                target_pc: sort_loop_end,
                jump_if_null: false,
            });
        }
        program.emit_insn(Insn::SorterSort {
            cursor_id: sorter,
            pc_if_empty: sort_loop_end,
        });
        program.preassign_label_to_next_insn(sort_loop_start);
        if let Some(offset) = self.offset {
            program.emit_insn(Insn::IfPos {
                reg: offset.reg(),
                target_pc: sort_loop_next,
                decrement_by: 1,
            });
        }
        program.emit_insn(Insn::SorterData {
            cursor_id: sorter,
            dest_reg: record_reg,
            pseudo_cursor,
        });
        for (col_idx, sorter_idx) in columns.iter().enumerate() {
            program.emit_column_or_rowid(pseudo_cursor, *sorter_idx, self.row.start + col_idx);
        }
        emit_columns_to_destination(program, self.to, self.row.start, columns.len())?;
        if let Some(limit) = self.limit {
            program.emit_insn(Insn::DecrJumpZero {
                reg: limit.reg(),
                target_pc: sort_loop_end,
            });
        }
        program.preassign_label_to_next_insn(sort_loop_next);
        program.emit_insn(Insn::SorterNext {
            cursor_id: sorter,
            pc_if_next: sort_loop_start,
        });
        program.preassign_label_to_next_insn(sort_loop_end);
        Ok(())
    }
}

/// A cursor on a temporary table of the statement. The table lives as long
/// as the statement. Several cursors can be open on one table, each with a
/// position of its own.
#[derive(Debug, Clone)]
pub struct TempTable {
    cursor: usize,
    table: Arc<BTreeTable>,
}

impl TempTable {
    /// The cursor, for an operation that moves it or reads its row.
    pub fn cursor(&self) -> OpenCursor {
        OpenCursor {
            cursor: self.cursor,
        }
    }
}

/// Opens a new temporary table with the columns of `0`, and gives the
/// cursor that owns it.
///
/// Sites: the row buffer of a window, which holds the rows of the current
/// partition (`window.rs`).
pub struct OpenTempTable(pub Arc<BTreeTable>);

impl Operation for OpenTempTable {
    type Output = TempTable;

    fn lower(self, program: &mut ProgramBuilder) -> TempTable {
        let cursor = program.alloc_cursor_id(CursorType::BTreeTable(self.0.clone()));
        program.emit_insn(Insn::OpenEphemeral {
            cursor_id: cursor,
            is_table: true,
        });
        TempTable {
            cursor,
            table: self.0,
        }
    }
}

/// Opens one more cursor on the table of `0`, and gives it. The new cursor
/// has a position of its own.
///
/// Sites: the cursors of the row buffer of a window: the one that writes,
/// the ones at the two ends of the frame, and the one that looks up a row
/// (`window.rs`).
pub struct OpenSecondCursor<'a>(pub &'a TempTable);

impl Operation for OpenSecondCursor<'_> {
    type Output = TempTable;

    fn lower(self, program: &mut ProgramBuilder) -> TempTable {
        let table = self.0.table.clone();
        let cursor = program.alloc_cursor_id(CursorType::BTreeTable(table.clone()));
        program.emit_insn(Insn::OpenDup {
            original_cursor_id: self.0.cursor,
            new_cursor_id: cursor,
        });
        TempTable { cursor, table }
    }
}

/// Adds the row `row` at the end of the table, through the cursor `table`.
/// `rowid` gets the rowid of the new row.
///
/// Sites: a source row of a window, which goes into the row buffer
/// (`window.rs`).
pub struct AppendRow<'a> {
    pub table: &'a TempTable,
    pub row: Vals,
    pub rowid: Cell,
}

impl Operation for AppendRow<'_> {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        let record = program.alloc_register();
        program.emit_insn(Insn::MakeRecord {
            start_reg: to_u32(self.row.start),
            count: to_u32(self.row.count),
            dest_reg: to_u32(record),
            index_name: None,
            affinity_str: None,
        });
        program.emit_insn(Insn::NewRowid {
            cursor: self.table.cursor,
            rowid_reg: self.rowid.reg(),
            prev_largest_reg: 0,
        });
        program.emit_insn(Insn::Insert {
            cursor: self.table.cursor,
            key_reg: self.rowid.reg(),
            record_reg: record,
            flag: InsertFlags::new().require_seek(),
            table_name: self.table.table.name.to_ascii_lowercase(),
        });
    }
}

/// Deletes the row that the cursor is on.
///
/// Sites: a row of the buffer of a window that no later frame holds
/// (`window.rs`).
pub struct DeleteRowUnderCursor<'a>(pub &'a TempTable);

impl Operation for DeleteRowUnderCursor<'_> {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        program.emit_insn(Insn::Delete {
            cursor_id: self.0.cursor,
            table_name: self.0.table.name.to_ascii_lowercase(),
            is_part_of_update: false,
        });
    }
}

/// Removes each row of the table. The cursors stay open.
///
/// Sites: the row buffer of a window, at the end of a partition
/// (`window.rs`).
pub struct ClearTempTable<'a>(pub &'a TempTable);

impl Operation for ClearTempTable<'_> {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        program.emit_insn(Insn::ResetSorter {
            cursor_id: self.0.cursor,
        });
    }
}

/// Adds the row `row` at the end of the table, through the cursor `table`.
///
/// This is not [`AppendRow`]: the rowid gets a register of its own that no
/// later operation reads, the insert names no table, and it is marked as an
/// insert into a temporary table. Sites: the rows of the coroutine of an
/// INSERT that the statement copies before it writes them, because its
/// SELECT reads the table that it writes or the table has triggers
/// (`insert.rs`).
pub struct CopyRowIn<'a> {
    pub table: &'a TempTable,
    pub row: Vals,
}

impl Operation for CopyRowIn<'_> {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        let record = program.alloc_register();
        program.emit_insn(Insn::MakeRecord {
            start_reg: to_u32(self.row.start),
            count: to_u32(self.row.count),
            dest_reg: to_u32(record),
            index_name: None,
            affinity_str: None,
        });
        let rowid = program.alloc_register();
        program.emit_insn(Insn::NewRowid {
            cursor: self.table.cursor,
            rowid_reg: rowid,
            prev_largest_reg: 0,
        });
        program.emit_insn(Insn::Insert {
            cursor: self.table.cursor,
            key_reg: rowid,
            record_reg: record,
            // NewRowid does not leave the cursor where the row goes, so the
            // insert seeks.
            flag: InsertFlags::new()
                .require_seek()
                .is_ephemeral_table_insert(),
            table_name: String::new(),
        });
    }
}

/// Closes the cursor `0`. Sites: the copy of the rows of an INSERT, after
/// the statement wrote them (`insert.rs`).
pub struct CloseTempTable<'a>(pub &'a TempTable);

impl Operation for CloseTempTable<'_> {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        program.emit_insn(Insn::Close {
            cursor_id: self.0.cursor,
        });
    }
}
