use crate::ops::{
    coroutine::{BeginRows, Co, Coroutine, KeepRow, YieldRow},
    state::{Counter, SkipOffsetRow},
    Opens, Scope, Target, Vals,
};
use crate::translate::emitter::TranslateCtx;
use crate::translate::expr::{translate_expr_no_constant_opt, NoConstantOptReason};
use crate::translate::plan::{QueryDestination, SelectPlan};
use crate::translate::result_row::{emit_columns_to_destination, emit_result_row_and_limit};
use crate::vdbe::builder::ProgramBuilder;
use crate::vdbe::insn::{to_u32, IdxInsertFlags, InsertFlags, Insn};
use crate::vdbe::BranchOffset;
use crate::Result;

pub fn emit_values(
    program: &mut ProgramBuilder,
    plan: &SelectPlan,
    t_ctx: &mut TranslateCtx,
) -> Result<usize> {
    if plan.values.len() == 1 {
        let start_reg = emit_values_when_single_row(program, plan, t_ctx)?;
        return Ok(start_reg);
    }

    let reg_result_cols_start = match plan.query_destination {
        QueryDestination::ResultRows => emit_toplevel_values(program, plan, t_ctx)?,
        QueryDestination::CoroutineYield { yield_reg, .. } => emit_values_in_subquery(
            program,
            plan,
            t_ctx,
            Co::seam_from_yield_register(yield_reg),
        )?,
        QueryDestination::EphemeralIndex { .. } => emit_toplevel_values(program, plan, t_ctx)?,
        QueryDestination::EphemeralTable { .. } => emit_toplevel_values(program, plan, t_ctx)?,
        QueryDestination::RecursiveCteQueue { .. } => emit_toplevel_values(program, plan, t_ctx)?,
        QueryDestination::ExistsSubqueryResult { result_reg } => {
            program.emit_insn(Insn::Integer {
                value: 1,
                dest: result_reg,
            });
            result_reg
        }
        QueryDestination::RowValueSubqueryResult { .. } => {
            emit_toplevel_values(program, plan, t_ctx)?
        }
        QueryDestination::RowSet { .. } => {
            unreachable!("RowSet query destination should not be used in values emission")
        }
        QueryDestination::Unset => unreachable!("Unset query destination should not be reached"),
    };
    Ok(reg_result_cols_start)
}

fn emit_values_when_single_row(
    program: &mut ProgramBuilder,
    plan: &SelectPlan,
    t_ctx: &mut TranslateCtx,
) -> Result<usize> {
    let end_label = program.allocate_label();
    skip_offset_row(program, t_ctx, Target::seam_from_label(end_label));
    let first_row = &plan.values[0];
    let row_len = first_row.len();
    let start_reg = if let Some(reg) = t_ctx.reg_result_cols_start {
        program.reg_result_cols_start = Some(reg);
        reg
    } else {
        let reg = program.alloc_registers(row_len);
        t_ctx.reg_result_cols_start = Some(reg);
        program.reg_result_cols_start = Some(reg);
        reg
    };
    for (i, v) in first_row.iter().enumerate() {
        translate_expr_no_constant_opt(
            program,
            Some(&plan.table_references),
            v,
            start_reg + i,
            &t_ctx.resolver,
            NoConstantOptReason::RegisterReuse,
        )?;
    }
    emit_values_to_destination(program, plan, t_ctx, start_reg, row_len, end_label)?;
    program.preassign_label_to_next_insn(end_label);
    Ok(start_reg)
}

fn emit_toplevel_values(
    program: &mut ProgramBuilder,
    plan: &SelectPlan,
    t_ctx: &mut TranslateCtx,
) -> Result<usize> {
    let (start_reg, producer) = Scope::new(program).run(Coroutine::new(|cx, definition| {
        emit_values_in_subquery(cx.seam_program(), plan, t_ctx, definition.co())
    }));
    let start_reg = start_reg?;

    // The code that sends a row on jumps to this label when the LIMIT is
    // reached.
    let end_label = program.allocate_label();
    let rows = BeginRows {
        from: producer,
        end: Target::seam_from_label(end_label),
    };
    let copy_start_reg = Scope::new(program).run(rows.with(|cx, rows| -> Result<usize> {
        let program = cx.seam_program();
        skip_offset_row(program, t_ctx, rows.next_row());
        let row_len = plan.values[0].len();
        // The caller reads the result of the query in these registers.
        let copy_start_reg = program.alloc_registers(row_len);
        Scope::new(program).run(KeepRow {
            from: Vals::seam_from_registers(start_reg, row_len),
            into: Vals::seam_from_registers(copy_start_reg, row_len),
        });
        emit_values_to_destination(program, plan, t_ctx, copy_start_reg, row_len, end_label)?;
        Ok(copy_start_reg)
    }))?;
    program.preassign_label_to_next_insn(end_label);

    Ok(copy_start_reg)
}

/// Counts the current row against the OFFSET of the query, if it has one.
/// A row that the OFFSET skips continues at `to`.
fn skip_offset_row(program: &mut ProgramBuilder, t_ctx: &TranslateCtx, to: Target) {
    if let Some(offset_reg) = t_ctx.reg_offset {
        Scope::new(program).run(SkipOffsetRow {
            offset: Counter::seam_from_register(offset_reg),
            to,
        });
    }
}

fn emit_values_in_subquery(
    program: &mut ProgramBuilder,
    plan: &SelectPlan,
    t_ctx: &mut TranslateCtx,
    co: Co,
) -> Result<usize> {
    let row_len = plan.values[0].len();
    let start_reg = if let Some(reg) = t_ctx.reg_result_cols_start {
        program.reg_result_cols_start = Some(reg);
        reg
    } else {
        let reg = program.alloc_registers(row_len);
        t_ctx.reg_result_cols_start = Some(reg);
        program.reg_result_cols_start = Some(reg);
        reg
    };
    // Each value takes at least one instruction, and each row ends with a Yield.
    program.reserve_insns(plan.values.len() * (row_len + 1));
    for value in &plan.values {
        for (i, v) in value.iter().enumerate() {
            translate_expr_no_constant_opt(
                program,
                Some(&plan.table_references),
                v,
                start_reg + i,
                &t_ctx.resolver,
                NoConstantOptReason::RegisterReuse,
            )?;
        }
        Scope::new(program).run(YieldRow {
            co,
            row: Vals::seam_from_registers(start_reg, row_len),
        });
    }

    Ok(start_reg)
}

fn emit_values_to_destination(
    program: &mut ProgramBuilder,
    plan: &SelectPlan,
    t_ctx: &TranslateCtx,
    start_reg: usize,
    row_len: usize,
    end_label: BranchOffset,
) -> Result<()> {
    match &plan.query_destination {
        QueryDestination::ResultRows => {
            program.emit_insn(Insn::ResultRow {
                start_reg,
                count: row_len,
            });
            if let Some(limit_ctx) = t_ctx.limit_ctx {
                program.emit_insn(Insn::DecrJumpZero {
                    reg: limit_ctx.reg_limit,
                    target_pc: end_label,
                });
            }
        }
        QueryDestination::CoroutineYield { yield_reg, .. } => {
            Scope::new(program).run(YieldRow {
                co: Co::seam_from_yield_register(*yield_reg),
                row: Vals::seam_from_registers(start_reg, row_len),
            });
        }
        QueryDestination::EphemeralIndex { .. } => {
            emit_values_to_index(program, plan, start_reg, row_len)?;
        }
        QueryDestination::EphemeralTable { .. } => {
            emit_values_to_table(program, plan, start_reg, row_len);
        }
        destination @ QueryDestination::RecursiveCteQueue { .. } => {
            emit_columns_to_destination(program, destination, start_reg, row_len)?;
        }
        QueryDestination::ExistsSubqueryResult { result_reg } => {
            program.emit_insn(Insn::Integer {
                value: 1,
                dest: *result_reg,
            });
        }
        QueryDestination::RowValueSubqueryResult { .. } => {
            emit_result_row_and_limit(program, plan, start_reg, t_ctx.limit_ctx, Some(end_label))?;
        }
        QueryDestination::RowSet { .. } => {
            unreachable!("RowSet query destination should not be used in values emission")
        }
        QueryDestination::Unset => unreachable!("Unset query destination should not be reached"),
    }
    Ok(())
}

fn emit_values_to_index(
    program: &mut ProgramBuilder,
    plan: &SelectPlan,
    start_reg: usize,
    row_len: usize,
) -> Result<()> {
    let (cursor_id, index, affinity_str, is_delete) = match &plan.query_destination {
        QueryDestination::EphemeralIndex {
            cursor_id,
            index,
            affinity_str,
            is_delete,
        } => (cursor_id, index, affinity_str, is_delete),
        _ => unreachable!(),
    };

    if row_len != index.columns.len() {
        crate::bail_corrupt_error!(
            "VALUES column count {} does not match index column count {}",
            row_len,
            index.columns.len()
        );
    }

    if *is_delete {
        program.emit_insn(Insn::IdxDelete {
            start_reg,
            num_regs: row_len,
            cursor_id: *cursor_id,
            raise_error_if_no_matching_entry: false,
        });
    } else {
        let record_reg = program.alloc_register();

        // Seek indexes may reorder key columns relative to the subquery result
        // column layout, so materialized VALUES rows must be reordered to match
        // the index key definition before insertion.
        let needs_reorder = index
            .columns
            .iter()
            .enumerate()
            .any(|(idx_pos, col)| col.pos_in_table != idx_pos);
        let extra_for_rowid = usize::from(index.ephemeral && index.has_rowid);

        let (record_start, record_count) = if needs_reorder || extra_for_rowid != 0 {
            let record_count = row_len + extra_for_rowid;
            let record_start = program.alloc_registers(record_count);

            if needs_reorder {
                for (idx_pos, idx_col) in index.columns.iter().enumerate() {
                    program.emit_insn(Insn::Copy {
                        src_reg: start_reg + idx_col.pos_in_table,
                        dst_reg: record_start + idx_pos,
                        extra_amount: 0,
                    });
                }
            } else {
                for i in 0..row_len {
                    program.emit_insn(Insn::Copy {
                        src_reg: start_reg + i,
                        dst_reg: record_start + i,
                        extra_amount: 0,
                    });
                }
            }

            if extra_for_rowid != 0 {
                program.emit_insn(Insn::Sequence {
                    cursor_id: *cursor_id,
                    target_reg: record_start + row_len,
                });
            }

            (record_start, record_count)
        } else {
            (start_reg, row_len)
        };

        program.emit_insn(Insn::MakeRecord {
            start_reg: to_u32(record_start),
            count: to_u32(record_count),
            dest_reg: to_u32(record_reg),
            index_name: Some(index.name.as_str().to_string()),
            affinity_str: affinity_str.as_ref().map(|s| (**s).clone()),
        });
        program.emit_insn(Insn::IdxInsert {
            cursor_id: *cursor_id,
            record_reg,
            unpacked_start: None,
            unpacked_count: None,
            flags: IdxInsertFlags::new().no_op_duplicate(),
        });
    }
    Ok(())
}

fn emit_values_to_table(
    program: &mut ProgramBuilder,
    plan: &SelectPlan,
    start_reg: usize,
    row_len: usize,
) {
    let (cursor_id, table) = match &plan.query_destination {
        QueryDestination::EphemeralTable {
            cursor_id, table, ..
        } => (cursor_id, table),
        _ => unreachable!(),
    };
    let record_reg = program.alloc_register();
    let rowid_reg = program.alloc_register();
    program.emit_insn(Insn::MakeRecord {
        start_reg: to_u32(start_reg),
        count: to_u32(row_len),
        dest_reg: to_u32(record_reg),
        index_name: Some(table.name.to_ascii_lowercase()),
        affinity_str: None,
    });
    program.emit_insn(Insn::NewRowid {
        cursor: *cursor_id,
        rowid_reg,
        prev_largest_reg: 0,
    });
    program.emit_insn(Insn::Insert {
        cursor: *cursor_id,
        key_reg: rowid_reg,
        record_reg,
        flag: InsertFlags::new().is_ephemeral_table_insert(),
        table_name: table.name.to_ascii_lowercase(),
    });
}
