//! The place where a query sends its rows.
//!
//! A `QueryDestination` of the plan says where the rows of a SELECT go: to
//! the caller, into an ephemeral index or table, into the queue of a
//! recursive CTE, to the consumer of a coroutine, or into the registers of
//! a subquery result. [`SendRow`] is the one lowering of all kinds. The
//! paths in the comments are relative to `core/translate/`.

use super::{val::Vals, Operation};
use crate::{
    ast,
    schema::Index,
    translate::plan::{
        EphemeralRowidMode, QueryDestination, RecursiveCteQueue, RecursiveCteQueueKey,
    },
    turso_assert_eq,
    vdbe::{
        builder::ProgramBuilder,
        insn::{to_u32, IdxInsertFlags, InsertFlags, Insn},
        BranchOffset, CursorID,
    },
};

/// Sends the row in `row` to the destination `to`.
///
/// What each kind of destination does with the row:
/// - `ResultRows`: gives it to the caller of the statement.
/// - `EphemeralIndex`: inserts it as a key, in the column order of the
///   index, or deletes the key (`is_delete`). A row that is there stays.
/// - `EphemeralTable`: inserts it. The rowid is new, or is the last column.
/// - `RecursiveCteQueue`: adds it to the queue, unless the set of seen rows
///   has it.
/// - `CoroutineYield`: gives control to the consumer, which reads `row`.
/// - `ExistsSubqueryResult`: sets the result to 1.
/// - `RowValueSubqueryResult`: copies it to the result, and counts it.
/// - `RowSet`: adds its one column to the set.
///
/// The destination holds the cursors and registers that the plan made.
///
/// Sites: `emit_columns_to_destination` (`result_row.rs`), which each
/// query calls for each of its rows.
pub struct SendRow<'a> {
    pub row: Vals,
    pub to: &'a QueryDestination,
}

impl Operation for SendRow<'_> {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        let Vals { start, count } = self.row;
        match self.to {
            QueryDestination::ResultRows => {
                program.emit_insn(Insn::ResultRow {
                    start_reg: start,
                    count,
                });
            }
            QueryDestination::EphemeralIndex {
                cursor_id,
                index,
                affinity_str,
                is_delete,
            } => {
                if *is_delete {
                    program.emit_insn(Insn::IdxDelete {
                        start_reg: start,
                        num_regs: count,
                        cursor_id: *cursor_id,
                        raise_error_if_no_matching_entry: false,
                    });
                } else {
                    let key = key_in_index_order(program, self.row, *cursor_id, index);
                    let record = make_record(
                        program,
                        key,
                        index.name.as_str(),
                        affinity_str.as_ref().map(|affinity| (**affinity).clone()),
                    );
                    insert_key_once(program, *cursor_id, record);
                }
            }
            QueryDestination::EphemeralTable {
                cursor_id,
                table,
                rowid_mode,
            } => {
                // Each arm of a UNION ALL inserts its own values through
                // the same registers. A hoisted constant would be set once,
                // after all arms.
                program.constant_span_end_all();
                let record_reg = program.alloc_register();
                let record_of = |program: &mut ProgramBuilder, columns: usize| {
                    program.emit_insn(Insn::MakeRecord {
                        start_reg: to_u32(start),
                        count: to_u32(columns),
                        dest_reg: to_u32(record_reg),
                        index_name: Some(table.name.to_ascii_lowercase()),
                        affinity_str: None,
                    });
                };
                match rowid_mode {
                    EphemeralRowidMode::FromResultColumns { skip_null_key } => {
                        let key_reg = start + (count - 1);
                        let skip_row = skip_null_key.then(|| {
                            // No target row matches a NULL rowid.
                            let skip_row = program.allocate_label();
                            program.emit_insn(Insn::IsNull {
                                reg: key_reg,
                                target_pc: skip_row,
                            });
                            skip_row
                        });
                        // The last column is the rowid. A row of one column
                        // still gets a record of that column, so that a
                        // reader finds the rowid in the record too.
                        if count == 1 {
                            record_of(program, 1);
                        } else if count > 1 {
                            record_of(program, count - 1);
                        }
                        program.emit_insn(Insn::Insert {
                            cursor: *cursor_id,
                            key_reg,
                            record_reg,
                            flag: InsertFlags::new()
                                .require_seek()
                                .is_ephemeral_table_insert(),
                            table_name: table.name.to_ascii_lowercase(),
                        });
                        if let Some(skip_row) = skip_row {
                            program.preassign_label_to_next_insn(skip_row);
                        }
                    }
                    EphemeralRowidMode::Auto => {
                        if count > 0 {
                            record_of(program, count);
                        }
                        append_to_table(
                            program,
                            *cursor_id,
                            record_reg,
                            &table.name.to_ascii_lowercase(),
                        );
                    }
                }
            }
            QueryDestination::RecursiveCteQueue {
                cursor_id,
                queue,
                seen_rows,
            } => {
                // The probe and the insert use one record. The queue uses
                // it too when it is a table.
                let seen = seen_rows.as_ref().map(|(seen_cursor, seen_index)| {
                    let skip = program.allocate_label();
                    let record = make_record(program, self.row, seen_index.name.as_str(), None);
                    program.emit_insn(Insn::Found {
                        cursor_id: *seen_cursor,
                        target_pc: skip,
                        record_reg: record,
                        num_regs: 0,
                    });
                    // The probe that found nothing left the cursor at the
                    // place of the new key, so the insert does not seek
                    // again. SQLite does the same.
                    program.emit_insn(Insn::IdxInsert {
                        cursor_id: *seen_cursor,
                        record_reg: record,
                        unpacked_start: Some(start),
                        unpacked_count: Some(to_u32(count)),
                        flags: IdxInsertFlags::new().no_op_duplicate().use_seek(true),
                    });
                    (skip, record)
                });
                match queue {
                    RecursiveCteQueue::Fifo { table } => {
                        let record = match seen {
                            Some((_, record)) => record,
                            None => make_record(
                                program,
                                self.row,
                                &table.name.to_ascii_lowercase(),
                                None,
                            ),
                        };
                        append_to_table(
                            program,
                            *cursor_id,
                            record,
                            &table.name.to_ascii_lowercase(),
                        );
                    }
                    RecursiveCteQueue::Ordered { index, sort_keys } => {
                        let queue_row = ordered_queue_row(program, self.row, *cursor_id, sort_keys);
                        let record = make_record(program, queue_row, index.name.as_str(), None);
                        insert_key_once(program, *cursor_id, record);
                    }
                }
                if let Some((skip, _)) = seen {
                    program.preassign_label_to_next_insn(skip);
                }
            }
            QueryDestination::CoroutineYield { yield_reg, .. } => {
                program.emit_insn(Insn::Yield {
                    yield_reg: *yield_reg,
                    end_offset: BranchOffset::Offset(0),
                    subtype_clear_start_reg: start,
                    subtype_clear_count: count,
                });
            }
            QueryDestination::ExistsSubqueryResult { result_reg } => {
                program.emit_insn(Insn::Integer {
                    value: 1,
                    dest: *result_reg,
                });
            }
            QueryDestination::RowValueSubqueryResult {
                result_reg_start,
                num_regs,
                row_count_reg,
            } => {
                turso_assert_eq!(
                    count,
                    *num_regs,
                    "Row value subqueries should have the same number of result columns as the number of registers"
                );
                if let Some(row_count_reg) = *row_count_reg {
                    count_row_up_to_one(program, row_count_reg);
                }
                program.emit_insn(Insn::Copy {
                    src_reg: start,
                    dst_reg: *result_reg_start,
                    extra_amount: num_regs - 1,
                });
            }
            QueryDestination::RowSet { rowset_reg } => {
                turso_assert_eq!(
                    count,
                    1,
                    "RowSet should only have one result column (rowid)"
                );
                program.emit_insn(Insn::RowSetAdd {
                    rowset_reg: *rowset_reg,
                    value_reg: start,
                });
            }
            QueryDestination::Unset => {
                unreachable!("Unset query destination should not be reached")
            }
        }
    }
}

/// Gives the key of `row` for the ephemeral index `index`: the columns in
/// the order of the index, and after them a sequence number when the index
/// keeps rows with equal columns apart (`has_rowid`).
///
/// The registers of `row` are the key when nothing must change. In the
/// other cases the key is a copy in new registers.
fn key_in_index_order(
    program: &mut ProgramBuilder,
    row: Vals,
    cursor: CursorID,
    index: &Index,
) -> Vals {
    let Vals { start, count } = row;
    if !index.ephemeral || index.columns.len() != count {
        return row;
    }
    let reordered = index
        .columns
        .iter()
        .enumerate()
        .any(|(position, column)| column.pos_in_table != position);
    if !reordered && !index.has_rowid {
        return row;
    }
    let key = Vals {
        start: program.alloc_registers(count + usize::from(index.has_rowid)),
        count: count + usize::from(index.has_rowid),
    };
    if reordered {
        for (position, column) in index.columns.iter().enumerate() {
            program.emit_insn(Insn::Copy {
                src_reg: start + column.pos_in_table,
                dst_reg: key.start + position,
                extra_amount: 0,
            });
        }
    } else {
        program.emit_insn(Insn::Copy {
            src_reg: start,
            dst_reg: key.start,
            extra_amount: count - 1,
        });
    }
    if index.has_rowid {
        program.emit_insn(Insn::Sequence {
            cursor_id: cursor,
            target_reg: key.start + count,
        });
    }
    key
}

/// Gives the row of the ordered queue of a recursive CTE for `row`: the
/// sort keys, then a sequence number, then the columns of `row`.
///
/// A sort key with a NULLS FIRST or NULLS LAST rule has a rank before it:
/// the rank puts the NULL values at the end that the rule names.
fn ordered_queue_row(
    program: &mut ProgramBuilder,
    row: Vals,
    cursor: CursorID,
    sort_keys: &[RecursiveCteQueueKey],
) -> Vals {
    let Vals { start, count } = row;
    let key_columns = sort_keys
        .iter()
        .map(|key| 1 + usize::from(key.nulls_override.is_some()))
        .sum::<usize>();
    let queue_row = Vals {
        start: program.alloc_registers(key_columns + 1 + count),
        count: key_columns + 1 + count,
    };
    let mut key_reg = queue_row.start;
    for key in sort_keys {
        let value_reg = start + key.result_column_index;
        if let Some(nulls) = key.nulls_override {
            let nulls_last = matches!(nulls, ast::NullsOrder::Last);
            let rank_ready = program.allocate_label();
            program.emit_insn(Insn::Integer {
                value: i64::from(nulls_last),
                dest: key_reg,
            });
            program.emit_insn(Insn::IsNull {
                reg: value_reg,
                target_pc: rank_ready,
            });
            program.emit_insn(Insn::Integer {
                value: i64::from(!nulls_last),
                dest: key_reg,
            });
            program.preassign_label_to_next_insn(rank_ready);
            key_reg += 1;
        }
        program.emit_insn(Insn::Copy {
            src_reg: value_reg,
            dst_reg: key_reg,
            extra_amount: 0,
        });
        key_reg += 1;
    }
    program.emit_insn(Insn::Sequence {
        cursor_id: cursor,
        target_reg: queue_row.start + key_columns,
    });
    program.emit_insn(Insn::Copy {
        src_reg: start,
        dst_reg: queue_row.start + key_columns + 1,
        extra_amount: count - 1,
    });
    queue_row
}

/// Builds the record of `values` in a new register and gives the register.
/// `name` is the name of the index or table that gets the record.
fn make_record(
    program: &mut ProgramBuilder,
    values: Vals,
    name: &str,
    affinity: Option<String>,
) -> usize {
    let record_reg = program.alloc_register();
    program.emit_insn(Insn::MakeRecord {
        start_reg: to_u32(values.start),
        count: to_u32(values.count),
        dest_reg: to_u32(record_reg),
        index_name: Some(name.to_string()),
        affinity_str: affinity,
    });
    record_reg
}

/// Inserts the record into the index of `cursor`. A key that is in the
/// index stays, and the insert does nothing.
fn insert_key_once(program: &mut ProgramBuilder, cursor: CursorID, record_reg: usize) {
    program.emit_insn(Insn::IdxInsert {
        cursor_id: cursor,
        record_reg,
        unpacked_start: None,
        unpacked_count: None,
        flags: IdxInsertFlags::new().no_op_duplicate(),
    });
}

/// Inserts the record into the ephemeral table of `cursor`, with a rowid
/// that the table gives.
fn append_to_table(program: &mut ProgramBuilder, cursor: CursorID, record_reg: usize, name: &str) {
    let rowid_reg = program.alloc_register();
    program.emit_insn(Insn::NewRowid {
        cursor,
        rowid_reg,
        prev_largest_reg: 0,
    });
    program.emit_insn(Insn::Insert {
        cursor,
        key_reg: rowid_reg,
        record_reg,
        flag: InsertFlags::new().is_ephemeral_table_insert(),
        table_name: name.to_string(),
    });
}

/// Counts a row of a row-value subquery: 0 becomes 1, and each other value
/// becomes NULL, which says "more than one row".
fn count_row_up_to_one(program: &mut ProgramBuilder, row_count_reg: usize) {
    let first_row = program.allocate_label();
    let counted = program.allocate_label();
    program.emit_insn(Insn::IfNot {
        reg: row_count_reg,
        target_pc: first_row,
        jump_if_null: false,
    });
    program.emit_insn(Insn::Null {
        dest: row_count_reg,
        dest_end: None,
    });
    program.emit_insn(Insn::Goto { target_pc: counted });
    program.preassign_label_to_next_insn(first_row);
    program.emit_insn(Insn::Integer {
        value: 1,
        dest: row_count_reg,
    });
    program.preassign_label_to_next_insn(counted);
}
