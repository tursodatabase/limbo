use crate::ast::{Expr, SortOrder, SubqueryType, TableInternalId};

use super::{
    aggregation::{emit_aggregate_step, AggArgumentSource, BareColumnRowCheck},
    emitter::{
        InSeekMetadata, MaterializedBuildInputMode, MaterializedColumnRef, OperationMode, Resolver,
        TranslateCtx, UpdateRowSource,
    },
    expr::{
        emit_stored_column, expr_references_subquery_id, translate_expr,
        translate_expr_no_constant_opt, walk_expr, walk_expr_mut, NoConstantOptReason, WalkControl,
    },
    group_by::{group_by_agg_phase, GroupByMetadata, GroupByRowSource},
    optimizer::{constraints::BinaryExprSide, Optimizable},
    order_by::sorter_insert,
    plan::{
        Aggregate, DistinctCtx, Distinctness, EvalAt, HashJoinOp, HashJoinType, InSeekSource,
        IterationDirection, JoinOrderMember, JoinedTable, MultiIndexBranchAccess, MultiIndexScanOp,
        NonFromClauseSubquery, Operation, QueryDestination, Scan, Search, SeekDef,
        SeekKeyComponent, SelectPlan, SetOperation, SubqueryEvalPhase, SubqueryState,
        TableReferences, UnmatchedRightRowsPlan, WhereTerm,
    },
};
use crate::{
    emit_explain,
    ops::{
        eval::JumpUnless,
        row_loop::{BeginLoop, DeclareLoop, EndLoop, Loop, RowLoop, Rows, Steps},
        seek::{KeyRegisters, SeekRows},
        state::{
            DeclareFlag, Flag, LeaveWhenSet, SetFlag, SkipAfterFirstRun, SkipWhenNull, SkipWhenSet,
        },
        subroutine::{
            BeginSub, Call, DeclareSub, Entry, ForgetCaller, Return, ReturnOrContinue, Sub,
        },
        Block, Jump, NewTarget, OpenCursor, Opens, PlaceTarget, PlaceWith, Repeat, Scope, Target,
        TryOpens, Val,
    },
    schema::{Index, IndexColumn, Table},
    translate::{
        collate::{comparison_collation, CollationSeq},
        emitter::{prepare_cdc_if_necessary, HashCtx},
        planner::{expr_reads_an_outer_query, table_mask_from_expr, TableMask},
        result_row::emit_select_result,
    },
    turso_assert, turso_assert_eq,
    vdbe::{
        builder::{CursorKey, CursorType, HashBuildSignature, ProgramBuilder},
        insn::{to_u32, CmpInsFlags, HashBuildData, IdxInsertFlags, Insn},
        CursorID,
    },
    Result,
};
use std::{borrow::Cow, collections::HashSet, ops::Range, sync::Arc};
use turso_macros::turso_assert_some;

mod body;
mod close;
mod conditions;
mod hash;
mod in_seek;
mod init;
mod multi_index;
mod open;
mod seek;

use body::emit_unmatched_row_conditions_and_loop;
pub(crate) use body::LoopBodyEmitter;
pub(crate) use close::CloseLoop;
use close::{emit_autoindex, AutoIndexResult};
use in_seek::{emit_in_seek_end, emit_in_seek_key, emit_in_seek_start, open_in_seek_source_cursor};
pub(crate) use init::{init_distinct, InitLoop};
use multi_index::emit_multi_index_scan_loop;
pub(crate) use open::OpenLoop;
pub(crate) use seek::encode_seek_keys_for_custom_types;

/// The match state of a JOIN that keeps unmatched left rows.
#[derive(Debug)]
pub struct LeftJoinMetadata {
    /// Whether the current left row has a matching right row.
    pub matched: Flag,
    /// The place in the body of the loop that sets the flag, after the ON
    /// terms. A left row without a match enters the body here again, with a
    /// right row of NULLs, so the WHERE terms see that row.
    pub row_matched: Target,
}

#[derive(Debug, Clone)]
/// State shared by the main join loop and the unmatched-right-row pass.
pub struct RightJoinMetadata {
    /// Ephemeral index that stores the key of each matched right-side row.
    pub matched_rows_cursor_id: CursorID,
    /// First register of the current right-side row's key.
    pub key_start_reg: usize,
    /// Primary key column positions of a WITHOUT ROWID right table. The key
    /// is these columns, or the rowid when this is `None`.
    pub primary_key_columns: Option<Vec<usize>>,
    /// The shared result-row subroutine. The main loop runs into it, and the
    /// unmatched-row pass calls it.
    pub body: Sub,
    /// The place that ends the result-row subroutine for the current row.
    pub row_done: Target,
}

impl RightJoinMetadata {
    pub fn key_len(&self) -> usize {
        self.primary_key_columns.as_ref().map_or(1, Vec::len)
    }
}

#[derive(Debug)]
pub struct SemiAntiJoinMetadata {
    pub label_body: Target,
    pub label_next_outer: Target,
    pub outer_table_idx: usize,
}

fn find_non_semi_anti_ancestor(
    join_order: &[JoinOrderMember],
    tables: &[JoinedTable],
    join_idx: usize,
) -> usize {
    assert!(join_idx > 0, "semi/anti-join cannot be the first table");
    let mut idx = join_idx - 1;
    while idx > 0 {
        let prev = &tables[join_order[idx].original_idx];
        if !prev
            .join_info
            .as_ref()
            .is_some_and(|ji| ji.is_semi_or_anti())
        {
            break;
        }
        idx -= 1;
    }
    join_order[idx].original_idx
}
