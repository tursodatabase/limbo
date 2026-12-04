use super::*;
use crate::translate::plan::{MultiIndexBranch, MultiIndexBranchAccess};

#[expect(clippy::too_many_arguments)]
fn emit_multi_index_rowset_update(
    program: &mut ProgramBuilder,
    is_intersection: bool,
    branch_idx: usize,
    rowid_reg: usize,
    rowset1_reg: usize,
    current_read_rowset: usize,
    current_write_rowset: usize,
    skip_row_label: Target,
    found_in_prev_label: Option<Target>,
) {
    if is_intersection {
        if branch_idx == 0 {
            program.emit_insn(Insn::RowSetAdd {
                rowset_reg: rowset1_reg,
                value_reg: rowid_reg,
            });
        } else {
            program.emit_insn(Insn::RowSetTest {
                rowset_reg: current_read_rowset,
                pc_if_found: found_in_prev_label
                    .expect("intersection branch must have found label")
                    .seam_to_label(),
                value_reg: rowid_reg,
                batch: -1,
            });
            Scope::new(program).run(Jump(skip_row_label));
            Scope::new(program).run(PlaceTarget(
                found_in_prev_label.expect("intersection branch must have found label"),
            ));
            program.emit_insn(Insn::RowSetAdd {
                rowset_reg: current_write_rowset,
                value_reg: rowid_reg,
            });
        }
    } else {
        program.emit_insn(Insn::RowSetAdd {
            rowset_reg: rowset1_reg,
            value_reg: rowid_reg,
        });
    }
}

#[expect(clippy::too_many_arguments)]
fn emit_multi_index_or_residual_filters(
    program: &mut ProgramBuilder,
    t_ctx: &mut TranslateCtx,
    table_references: &TableReferences,
    residual_exprs: &[Expr],
    jump_target: Target,
    index_cursor_id: Option<CursorID>,
    table_cursor_id: CursorID,
    requires_table_cursor: bool,
) -> Result<()> {
    if residual_exprs.is_empty() {
        return Ok(());
    }

    if requires_table_cursor {
        if let Some(index_cursor_id) = index_cursor_id {
            program.emit_deferred_seek(index_cursor_id, table_cursor_id);
        }
    }

    for residual_expr in residual_exprs {
        Scope::new(program).run(JumpUnless {
            condition: residual_expr,
            tables: table_references,
            resolver: &t_ctx.resolver,
            to: jump_target,
        })?;
    }

    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn emit_seek_multi_index_branch(
    program: &mut ProgramBuilder,
    t_ctx: &mut TranslateCtx,
    table: &JoinedTable,
    table_references: &TableReferences,
    branch: &MultiIndexBranch,
    table_cursor_id: CursorID,
    rowid_reg: usize,
    is_intersection: bool,
    branch_idx: usize,
    rowset1_reg: usize,
    current_read_rowset: usize,
    current_write_rowset: usize,
    found_in_prev_label: Option<Target>,
) -> Result<()> {
    let MultiIndexBranchAccess::Seek { seek_def } = &branch.access else {
        unreachable!("seek branch helper called for non-seek branch");
    };
    let branch_loop = Scope::new(program).run(DeclareLoop);
    let branch_loop_end = branch_loop.end();
    let branch_next = branch_loop.next();
    let is_index = branch.index.is_some();
    let branch_cursor_id = if let Some(index) = &branch.index {
        program.resolve_cursor_id(&CursorKey::index(table.internal_id, index.clone()))
    } else {
        table_cursor_id
    };

    if let Some(r) = &branch.union_residuals {
        emit_multi_index_or_residual_filters(
            program,
            t_ctx,
            table_references,
            &r.pre_filter_exprs,
            branch_loop_end,
            None,
            table_cursor_id,
            false,
        )?;
    }

    let branch_loop = Scope::new(program).run(BeginLoop {
        of: branch_loop,
        rows: Rows::Seek(SeekRows {
            cursor: OpenCursor::seam_from_cursor_id(branch_cursor_id),
            index: branch.index.as_ref(),
            seek: seek_def,
            tables: table_references,
            resolver: &t_ctx.resolver,
            probe_bloom_filter: false,
            key_registers: KeyRegisters::AtLeastOne,
        }),
    })?;

    if is_index {
        program.emit_insn(Insn::IdxRowId {
            cursor_id: branch_cursor_id,
            dest: rowid_reg,
        });
    } else {
        program.emit_insn(Insn::RowId {
            cursor_id: branch_cursor_id,
            dest: rowid_reg,
        });
    }

    if let Some(r) = &branch.union_residuals {
        emit_multi_index_or_residual_filters(
            program,
            t_ctx,
            table_references,
            &r.post_filter_exprs,
            branch_next,
            is_index.then_some(branch_cursor_id),
            table_cursor_id,
            r.requires_table_cursor,
        )?;
    }

    emit_multi_index_rowset_update(
        program,
        is_intersection,
        branch_idx,
        rowid_reg,
        rowset1_reg,
        current_read_rowset,
        current_write_rowset,
        branch_next,
        found_in_prev_label,
    );

    Scope::new(program).run(EndLoop(branch_loop));

    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn emit_in_seek_multi_index_branch(
    program: &mut ProgramBuilder,
    t_ctx: &mut TranslateCtx,
    table: &JoinedTable,
    table_references: &TableReferences,
    branch: &MultiIndexBranch,
    table_cursor_id: CursorID,
    rowid_reg: usize,
    is_intersection: bool,
    branch_idx: usize,
    rowset1_reg: usize,
    current_read_rowset: usize,
    current_write_rowset: usize,
    found_in_prev_label: Option<Target>,
) -> Result<()> {
    let MultiIndexBranchAccess::InSeek { source } = &branch.access else {
        unreachable!("IN-seek branch helper called for non-IN branch");
    };
    let branch_cursor_id = branch.index.as_ref().map(|index| {
        program.resolve_cursor_id(&CursorKey::index(table.internal_id, index.clone()))
    });
    let ephemeral_cursor_id = open_in_seek_source_cursor(
        program,
        table_references,
        &t_ctx.resolver,
        branch.index.as_ref(),
        source,
    )?;

    // The loop over the values of the IN list, and inside it the loop
    // over the rows that match one value.
    let values = Scope::new(program).run(DeclareLoop);
    let matches = Scope::new(program).run(DeclareLoop);
    let branch_loop_end = values.end();
    let branch_next = matches.next();

    if let Some(r) = &branch.union_residuals {
        emit_multi_index_or_residual_filters(
            program,
            t_ctx,
            table_references,
            &r.pre_filter_exprs,
            branch_loop_end,
            None,
            table_cursor_id,
            false,
        )?;
    }

    program.emit_insn(Insn::NullRow {
        cursor_id: ephemeral_cursor_id,
    });
    let values = BeginLoop {
        of: values,
        rows: Rows::Scan {
            cursor: OpenCursor::seam_from_cursor_id(ephemeral_cursor_id),
            direction: IterationDirection::Forwards,
            counted_as: Steps::Search,
        },
    };
    Scope::new(program).run(values.try_with(|cx, values| -> Result<()> {
        let key = emit_in_seek_key(
            cx.seam_program(),
            table_references,
            &t_ctx.resolver,
            branch.index.as_ref(),
            source,
            ephemeral_cursor_id,
            values.next(),
        )?;
        // The rows that match the value: the entries of the index with the
        // key, or the row with the key as its rowid.
        let rows = match branch_cursor_id {
            Some(branch_cursor_id) => Rows::IndexKey {
                cursor: OpenCursor::seam_from_cursor_id(branch_cursor_id),
                key,
            },
            None => Rows::RowWithRowid {
                cursor: OpenCursor::seam_from_cursor_id(table_cursor_id),
                rowid: key,
            },
        };
        let matches = BeginLoop { of: matches, rows };
        cx.run(matches.try_over(|cx| -> Result<()> {
            let program = cx.seam_program();
            program.emit_insn(match branch_cursor_id {
                Some(branch_cursor_id) => Insn::IdxRowId {
                    cursor_id: branch_cursor_id,
                    dest: rowid_reg,
                },
                None => Insn::RowId {
                    cursor_id: table_cursor_id,
                    dest: rowid_reg,
                },
            });
            if let Some(r) = &branch.union_residuals {
                emit_multi_index_or_residual_filters(
                    program,
                    t_ctx,
                    table_references,
                    &r.post_filter_exprs,
                    branch_next,
                    branch_cursor_id,
                    table_cursor_id,
                    r.requires_table_cursor,
                )?;
            }
            emit_multi_index_rowset_update(
                program,
                is_intersection,
                branch_idx,
                rowid_reg,
                rowset1_reg,
                current_read_rowset,
                current_write_rowset,
                branch_next,
                found_in_prev_label,
            );
            Ok(())
        }))
    }))
}

#[allow(clippy::too_many_arguments)]
pub(super) fn emit_multi_index_scan_loop(
    program: &mut ProgramBuilder,
    t_ctx: &mut TranslateCtx,
    table: &JoinedTable,
    table_references: &TableReferences,
    multi_idx_op: &MultiIndexScanOp,
    loop_start: Target,
    loop_end: Target,
) -> Result<()> {
    let table_cursor_id = program.resolve_cursor_id(&CursorKey::table(table.internal_id));
    let rowid_reg = program.alloc_register();
    let is_intersection = matches!(multi_idx_op.set_op, SetOperation::Intersection { .. });
    let rowset1_reg = program.alloc_register();
    let rowset2_reg = if is_intersection {
        program.alloc_register()
    } else {
        rowset1_reg
    };

    program.emit_insn(Insn::Null {
        dest: rowset1_reg,
        dest_end: None,
    });
    if is_intersection {
        program.emit_insn(Insn::Null {
            dest: rowset2_reg,
            dest_end: None,
        });
    }

    let mut current_read_rowset = rowset1_reg;
    let mut current_write_rowset = if is_intersection {
        rowset2_reg
    } else {
        rowset1_reg
    };

    for (branch_idx, branch) in multi_idx_op.branches.iter().enumerate() {
        let found_in_prev_label = if is_intersection && branch_idx > 0 {
            Some(Scope::new(program).run(NewTarget))
        } else {
            None
        };
        match &branch.access {
            MultiIndexBranchAccess::Seek { .. } => emit_seek_multi_index_branch(
                program,
                t_ctx,
                table,
                table_references,
                branch,
                table_cursor_id,
                rowid_reg,
                is_intersection,
                branch_idx,
                rowset1_reg,
                current_read_rowset,
                current_write_rowset,
                found_in_prev_label,
            )?,
            MultiIndexBranchAccess::InSeek { .. } => emit_in_seek_multi_index_branch(
                program,
                t_ctx,
                table,
                table_references,
                branch,
                table_cursor_id,
                rowid_reg,
                is_intersection,
                branch_idx,
                rowset1_reg,
                current_read_rowset,
                current_write_rowset,
                found_in_prev_label,
            )?,
        }

        if is_intersection && branch_idx > 0 && branch_idx < multi_idx_op.branches.len() - 1 {
            std::mem::swap(&mut current_read_rowset, &mut current_write_rowset);
            program.emit_insn(Insn::Null {
                dest: current_write_rowset,
                dest_end: None,
            });
        }
    }

    let final_rowset = if is_intersection && multi_idx_op.branches.len() > 1 {
        let num_swaps = multi_idx_op.branches.len().saturating_sub(2);
        if num_swaps % 2 == 0 {
            rowset2_reg
        } else {
            rowset1_reg
        }
    } else {
        rowset1_reg
    };

    Scope::new(program).run(PlaceTarget(loop_start));
    program.emit_insn(Insn::RowSetRead {
        rowset_reg: final_rowset,
        pc_if_empty: loop_end.seam_to_label(),
        dest_reg: rowid_reg,
    });

    let skip_label = Scope::new(program).run(NewTarget);
    program.emit_insn(Insn::SeekRowid {
        cursor_id: table_cursor_id,
        src_reg: rowid_reg,
        target_pc: skip_label.seam_to_label(),
    });

    let rowid_expr = Expr::RowId {
        database: None,
        table: table.internal_id,
    };
    t_ctx
        .resolver
        .cache_expr_reg(Cow::Owned(rowid_expr), rowid_reg, false);

    Scope::new(program).run(PlaceTarget(skip_label));
    Ok(())
}
