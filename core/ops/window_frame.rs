//! The frame of a window: its offsets, the test of a RANGE bound, the
//! lookups of a row by its position, and the sorted values of `min` and
//! `max`.
//!
//! The step machine of a window stays in `window.rs`, written with the
//! operations of `state.rs`, `cursor_move.rs`, `temp_store.rs`,
//! `aggregate.rs` and `subroutine.rs`. This file holds the parts that only a
//! window has:
//! - [`SetFrameOffset`], which computes the offset of a frame bound, and
//!   [`CheckFrameOffset`], which checks it;
//! - [`JumpIfInRange`], the test of a RANGE bound with an offset;
//! - [`ReadNeighborRow`] for `lag` and `lead`, and [`ReadFrameRow`] for
//!   `first_value` and `nth_value`;
//! - the handle [`FrameExtremes`] for `min` and `max` over a frame whose
//!   start moves, with [`OpenFrameExtremes`], [`ResetFrameExtremes`],
//!   [`AddToFrameExtremes`], [`RemoveFromFrameExtremes`] and
//!   [`ReadFrameExtreme`].
//!
//! The paths in the comments are relative to `core/translate/`.

use super::{
    state::{Counter, Skip},
    target::Target,
    val::{OpenCursor, Val},
    Operation,
};
use crate::{
    ast::{self, Expr, SortOrder},
    schema::Index,
    sync::Arc,
    translate::{
        collate::CollationSeq,
        emitter::Resolver,
        expr::{
            custom_operator_call, emit_operator_call_on_registers, translate_expr,
            translate_expr_no_constant_opt, NoConstantOptReason,
        },
        expr_context::ExprContext,
        plan::TableReferences,
    },
    vdbe::{
        affinity::Affinity,
        builder::{CursorType, ProgramBuilder},
        insn::{to_u32, CmpInsFlags, IdxInsertFlags, Insn},
        BranchOffset,
    },
    Result,
};

/// The bound of a frame that an offset belongs to. The error message of a
/// bad offset names it.
#[derive(Clone, Copy)]
pub enum FrameEdge {
    Start,
    End,
}

/// The values that a frame offset can have.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum OffsetValues {
    /// Integers that are 0 or more. Sites: an offset of ROWS or GROUPS, and
    /// an offset of RANGE over a column that takes only integer offsets.
    Integers,
    /// Numbers that are 0 or more. Sites: the other offsets of RANGE.
    Numbers,
}

/// Sets `counter` to the offset of a frame bound. [`CheckFrameOffset`]
/// then checks the value.
///
/// `expr` is `None` for an offset that is not a constant. The offset is
/// then NULL, which the check refuses, as in SQLite. So a statement over no
/// row never fails.
///
/// The expression is computed where the operation runs, never as a hoisted
/// constant: the countdown of a partition changes the counter, and the
/// first row of each partition runs the operation again.
pub struct SetFrameOffset<'a, 'r, 's> {
    pub counter: Counter,
    pub expr: Option<&'a Expr>,
    pub tables: &'a TableReferences,
    pub resolver: &'r Resolver<'s>,
}

impl Operation for SetFrameOffset<'_, '_, '_> {
    type Output = Result<()>;

    fn lower(self, program: &mut ProgramBuilder) -> Result<()> {
        let offset_reg = self.counter.reg();
        if let Some(expr) = self.expr {
            translate_expr_no_constant_opt(
                program,
                Some(self.tables),
                expr,
                offset_reg,
                self.resolver,
                NoConstantOptReason::RegisterReuse,
            )?;
        } else {
            program.emit_insn(Insn::Null {
                dest: offset_reg,
                dest_end: None,
            });
        }
        Ok(())
    }
}

/// Stops the statement with the error message of SQLite when the frame
/// offset in `counter` is not one of `accepts`. `edge` is the bound that
/// the message names. This is `windowCheckValue` of SQLite.
pub struct CheckFrameOffset {
    pub counter: Counter,
    pub accepts: OffsetValues,
    pub edge: FrameEdge,
}

impl Operation for CheckFrameOffset {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        let offset_reg = self.counter.reg();
        let integer_only = self.accepts == OffsetValues::Integers;
        let label_halt = program.allocate_label();
        let label_ok = program.allocate_label();
        let reg_zero = program.alloc_register();
        if !integer_only {
            // A comparison with NUMERIC affinity turns a number, or a text
            // that looks like one, into a number. A number sorts below each
            // text, also below the empty text. So a number does not jump,
            // and a text, a blob or a NULL does.
            let reg_empty = program.alloc_register();
            program.emit_insn(Insn::String8 {
                value: String::new(),
                dest: reg_empty,
            });
            program.emit_insn(Insn::Ge {
                lhs: offset_reg,
                rhs: reg_empty,
                target_pc: label_halt,
                flags: CmpInsFlags::default()
                    .jump_if_null()
                    .with_affinity(Affinity::Numeric),
                collation: CollationSeq::for_internal_values(),
            });
        } else {
            // The jump goes to the halt of this operation, so the user gets
            // the message about the frame offset and not "datatype
            // mismatch".
            program.emit_insn(Insn::MustBeInt {
                reg: offset_reg,
                target_pc: Some(label_halt),
            });
        }
        program.emit_insn(Insn::Integer {
            value: 0,
            dest: reg_zero,
        });
        program.emit_insn(Insn::Ge {
            lhs: offset_reg,
            rhs: reg_zero,
            target_pc: label_ok,
            flags: CmpInsFlags::default().with_affinity(Affinity::Numeric),
            collation: CollationSeq::for_internal_values(),
        });
        program.preassign_label_to_next_insn(label_halt);
        let msg = match (integer_only, self.edge) {
            (false, FrameEdge::Start) => "frame starting offset must be a non-negative number",
            (false, FrameEdge::End) => "frame ending offset must be a non-negative number",
            (true, FrameEdge::Start) => "frame starting offset must be a non-negative integer",
            (true, FrameEdge::End) => "frame ending offset must be a non-negative integer",
        };
        program.emit_insn(Insn::Halt {
            constraint_info: None,
            err_code: crate::error::SQLITE_ERROR,
            description: msg.to_string(),
            on_error: None,
            description_reg: None,
        });
        program.preassign_label_to_next_insn(label_ok);
    }
}

/// A comparison of [`JumpIfInRange`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RangeCmp {
    Lt,
    Le,
    Gt,
    Ge,
}

/// The test of a RANGE bound with an offset: jumps to `to` when the ORDER
/// BY value of the row of `left`, plus the offset, compares to the ORDER BY
/// value of the row of `right` as `test` says.
///
/// For a descending order the lowering subtracts the offset and turns the
/// comparison around. A value that is not a number gets no arithmetic. A
/// type with an operator of its own adds with that operator. NULLs that
/// sort last compare above each value. This is `windowCodeRangeTest` of
/// SQLite.
pub struct JumpIfInRange<'a, 'r, 's> {
    pub test: RangeCmp,
    pub left: OpenCursor,
    pub offset: Counter,
    /// The expression of the offset, for the type of the sum.
    pub offset_expr: &'a Expr,
    pub right: OpenCursor,
    /// The one ORDER BY term of the window. It is a column of the buffer.
    pub order_expr: &'a Expr,
    pub sort_order: SortOrder,
    pub nulls_order: Option<ast::NullsOrder>,
    pub tables: &'a TableReferences,
    pub resolver: &'r Resolver<'s>,
    pub to: Target,
}

impl Operation for JumpIfInRange<'_, '_, '_> {
    type Output = Result<()>;

    fn lower(self, program: &mut ProgramBuilder) -> Result<()> {
        let Self {
            test: op,
            left,
            offset,
            offset_expr,
            right,
            order_expr,
            sort_order,
            nulls_order,
            tables,
            resolver,
            to,
        } = self;
        let Expr::Column { column, .. } = order_expr else {
            unreachable!("window ORDER BY expressions are buffer columns after rewrite");
        };
        let offset_reg = offset.reg();
        let target_pc = to.label;
        let reg1 = program.alloc_register();
        let reg2 = program.alloc_register();
        program.emit_insn(Insn::Column {
            cursor_id: left.cursor,
            column: *column,
            dest: reg1,
            default: None,
        });
        program.emit_insn(Insn::Column {
            cursor_id: right.cursor,
            column: *column,
            dest: reg2,
            default: None,
        });

        let (op, subtract) = if sort_order == SortOrder::Desc {
            (
                match op {
                    RangeCmp::Ge => RangeCmp::Le,
                    RangeCmp::Gt => RangeCmp::Lt,
                    RangeCmp::Le => RangeCmp::Ge,
                    RangeCmp::Lt => RangeCmp::Gt,
                },
                true,
            )
        } else {
            (op, false)
        };
        let context = ExprContext::new(Some(tables), resolver);
        let env = context.type_env();
        // The offset is added with the `+` or `-` of the type of the ORDER
        // BY value, as in any other arithmetic. `None` means that the
        // operator of SQLite runs.
        let operator = if subtract {
            ast::Operator::Subtract
        } else {
            ast::Operator::Add
        };
        let arithmetic = Expr::Binary(
            Box::new(order_expr.clone()),
            operator,
            Box::new(offset_expr.clone()),
        );
        let type_arithmetic = custom_operator_call(&arithmetic, &env)?;
        let collation = context.expr_collation(order_expr)?;
        let big_null = matches!(
            (sort_order, nulls_order),
            (SortOrder::Asc, Some(ast::NullsOrder::Last))
                | (SortOrder::Desc, Some(ast::NullsOrder::First))
        );
        let label_done = program.allocate_label();

        // The NULLs sort at the high end, so a NULL compares above each
        // other value. The arithmetic below cannot do that.
        if big_null {
            let label_reg1_not_null = program.allocate_label();
            program.emit_insn(Insn::NotNull {
                reg: reg1,
                target_pc: label_reg1_not_null,
            });
            match op {
                RangeCmp::Ge => program.emit_insn(Insn::Goto { target_pc }),
                RangeCmp::Gt => program.emit_insn(Insn::NotNull {
                    reg: reg2,
                    target_pc,
                }),
                RangeCmp::Le => program.emit_insn(Insn::IsNull {
                    reg: reg2,
                    target_pc,
                }),
                RangeCmp::Lt => {}
            }
            program.emit_insn(Insn::Goto {
                target_pc: label_done,
            });
            program.preassign_label_to_next_insn(label_reg1_not_null);
            program.emit_insn(Insn::IsNull {
                reg: reg2,
                target_pc: if matches!(op, RangeCmp::Gt | RangeCmp::Ge) {
                    label_done
                } else {
                    target_pc
                },
            });
        }

        // For the operator of SQLite, a text or a blob sorts at or above
        // the empty text, so only a number reaches Add or Subtract. The
        // operator of a type always runs: numeric and date values are
        // texts, and their `+` and `-` read them.
        let label_after_arithmetic = program.allocate_label();
        if type_arithmetic.is_none() {
            let reg_empty = program.alloc_register();
            program.emit_insn(Insn::String8 {
                value: String::new(),
                dest: reg_empty,
            });
            program.emit_insn(Insn::Ge {
                lhs: reg1,
                rhs: reg_empty,
                target_pc: label_after_arithmetic,
                flags: CmpInsFlags::default(),
                collation: CollationSeq::for_internal_values(),
            });
        }

        // SQLite compares before the arithmetic in the two cases where an
        // overflow to an infinity cannot change a result that is true.
        if (op == RangeCmp::Ge && !subtract) || (op == RangeCmp::Le && subtract) {
            lower_range_cmp(
                program,
                op,
                reg1,
                reg2,
                target_pc,
                CmpInsFlags::default(),
                collation.clone(),
            );
        }
        if let Some(call) = &type_arithmetic {
            emit_operator_call_on_registers(program, call, &[reg1, offset_reg], reg1, resolver)?;
        } else if subtract {
            program.emit_insn(Insn::Subtract {
                lhs: reg1,
                rhs: offset_reg,
                dest: reg1,
            });
        } else {
            program.emit_insn(Insn::Add {
                lhs: reg1,
                rhs: offset_reg,
                dest: reg1,
            });
        }
        program.preassign_label_to_next_insn(label_after_arithmetic);
        lower_range_cmp(
            program,
            op,
            reg1,
            reg2,
            target_pc,
            CmpInsFlags::default().null_eq(),
            collation,
        );
        program.preassign_label_to_next_insn(label_done);
        Ok(())
    }
}

fn lower_range_cmp(
    program: &mut ProgramBuilder,
    op: RangeCmp,
    lhs: usize,
    rhs: usize,
    target_pc: BranchOffset,
    flags: CmpInsFlags,
    collation: CollationSeq,
) {
    program.emit_insn(match op {
        RangeCmp::Lt => Insn::Lt {
            lhs,
            rhs,
            target_pc,
            flags,
            collation,
        },
        RangeCmp::Le => Insn::Le {
            lhs,
            rhs,
            target_pc,
            flags,
            collation,
        },
        RangeCmp::Gt => Insn::Gt {
            lhs,
            rhs,
            target_pc,
            flags,
            collation,
        },
        RangeCmp::Ge => Insn::Ge {
            lhs,
            rhs,
            target_pc,
            flags,
            collation,
        },
    });
}

/// The side of the current row on which [`ReadNeighborRow`] looks.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Side {
    /// Rows before the current row: `lag`.
    Before,
    /// Rows after the current row: `lead`.
    After,
}

/// How far from the current row [`ReadNeighborRow`] looks.
pub enum Distance {
    /// One row: the function has no second argument.
    One,
    /// The value of this column of the current row.
    Column(usize),
}

/// Writes to `into` the column `value_column` of the row that is
/// `distance` rows away from the current row, for `lag` and `lead`. When
/// the partition has no such row, `into` gets the column `default` of the
/// current row, or NULL when there is no default.
///
/// `current` is on the current row. `lookup` is a cursor on the same table
/// that only lookups move. The rows of a partition have the rowids 1, 2, 3
/// and so on, so the lowering finds the row by its rowid.
pub struct ReadNeighborRow {
    pub current: OpenCursor,
    pub lookup: OpenCursor,
    pub value_column: usize,
    pub side: Side,
    pub distance: Distance,
    pub default: Option<usize>,
    pub into: Val,
}

impl Operation for ReadNeighborRow {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        let result_reg = self.into.reg;
        let current = self.current.cursor;
        let lookup = self.lookup.cursor;
        match self.default {
            None => program.emit_insn(Insn::Null {
                dest: result_reg,
                dest_end: None,
            }),
            Some(column) => program.emit_insn(Insn::Column {
                cursor_id: current,
                column,
                dest: result_reg,
                default: None,
            }),
        }

        let rowid_reg = program.alloc_register();
        program.emit_insn(Insn::RowId {
            cursor_id: current,
            dest: rowid_reg,
        });
        match self.distance {
            Distance::One => program.emit_insn(Insn::AddImm {
                register: rowid_reg,
                value: if self.side == Side::After { 1 } else { -1 },
            }),
            Distance::Column(column) => {
                let distance_reg = program.alloc_register();
                program.emit_insn(Insn::Column {
                    cursor_id: current,
                    column,
                    dest: distance_reg,
                    default: None,
                });
                if self.side == Side::After {
                    program.emit_insn(Insn::Add {
                        lhs: rowid_reg,
                        rhs: distance_reg,
                        dest: rowid_reg,
                    });
                } else {
                    program.emit_insn(Insn::Subtract {
                        lhs: rowid_reg,
                        rhs: distance_reg,
                        dest: rowid_reg,
                    });
                }
            }
        }

        // When the row is missing, the default that is in `into` stays.
        let missing = program.allocate_label();
        program.emit_insn(Insn::SeekRowid {
            cursor_id: lookup,
            src_reg: rowid_reg,
            target_pc: missing,
        });
        program.emit_insn(Insn::Column {
            cursor_id: lookup,
            column: self.value_column,
            dest: result_reg,
            default: None,
        });
        program.preassign_label_to_next_insn(missing);
    }
}

/// Which row of the frame [`ReadFrameRow`] reads.
pub enum Nth {
    /// The first row: `first_value`.
    First,
    /// The row whose number, from 1, is in this column of the current row:
    /// `nth_value`. The statement fails when the number is not an integer
    /// above 0.
    Column(usize),
}

/// Writes to `into` the column `value_column` of a row of the frame, for
/// `first_value` and `nth_value`. `into` gets NULL when the frame has fewer
/// rows.
///
/// `left` counts the rows that left the frame and `entered` counts the
/// rows that entered it. The rows of a partition have the rowids 1, 2, 3
/// and so on, so row N of the frame has the rowid N + `left`, and it is in
/// the frame when that is not above `entered`. `lookup` is a cursor on the
/// buffer that only lookups move.
pub struct ReadFrameRow {
    pub current: OpenCursor,
    pub lookup: OpenCursor,
    pub value_column: usize,
    pub nth: Nth,
    pub left: Counter,
    pub entered: Counter,
    pub into: Val,
}

impl Operation for ReadFrameRow {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        let result_reg = self.into.reg;
        program.emit_insn(Insn::Null {
            dest: result_reg,
            dest_end: None,
        });

        let target_reg = program.alloc_register();
        match self.nth {
            Nth::Column(column) => {
                program.emit_insn(Insn::Column {
                    cursor_id: self.current.cursor,
                    column,
                    dest: target_reg,
                    default: None,
                });
                let n_ok = program.allocate_label();
                let n_err = program.allocate_label();
                program.emit_insn(Insn::MustBeInt {
                    reg: target_reg,
                    target_pc: Some(n_err),
                });
                let reg_zero = program.alloc_register();
                program.emit_insn(Insn::Integer {
                    value: 0,
                    dest: reg_zero,
                });
                program.emit_insn(Insn::Gt {
                    lhs: target_reg,
                    rhs: reg_zero,
                    target_pc: n_ok,
                    flags: CmpInsFlags::default(),
                    collation: CollationSeq::for_internal_values(),
                });
                program.preassign_label_to_next_insn(n_err);
                program.emit_insn(Insn::Halt {
                    constraint_info: None,
                    err_code: crate::error::SQLITE_ERROR,
                    description: "second argument to nth_value must be a positive integer"
                        .to_string(),
                    on_error: None,
                    description_reg: None,
                });
                program.preassign_label_to_next_insn(n_ok);
            }
            Nth::First => program.emit_insn(Insn::Integer {
                value: 1,
                dest: target_reg,
            }),
        }

        program.emit_insn(Insn::Add {
            lhs: target_reg,
            rhs: self.left.reg(),
            dest: target_reg,
        });

        // A row past the end of the frame gives NULL. A row inside the
        // frame is in the buffer: rows are deleted only after they left the
        // frame. So a failed seek is an impossible state, and the statement
        // halts.
        let past_frame_end = program.allocate_label();
        let missing_row = program.allocate_label();
        let done = program.allocate_label();
        program.emit_insn(Insn::Gt {
            lhs: target_reg,
            rhs: self.entered.reg(),
            target_pc: past_frame_end,
            flags: CmpInsFlags::default(),
            collation: CollationSeq::for_internal_values(),
        });
        program.emit_insn(Insn::SeekRowid {
            cursor_id: self.lookup.cursor,
            src_reg: target_reg,
            target_pc: missing_row,
        });
        program.emit_insn(Insn::Column {
            cursor_id: self.lookup.cursor,
            column: self.value_column,
            dest: result_reg,
            default: None,
        });
        program.emit_insn(Insn::Goto { target_pc: done });
        program.preassign_label_to_next_insn(missing_row);
        program.emit_insn(Insn::Halt {
            constraint_info: None,
            err_code: crate::error::SQLITE_ERROR,
            description: "first_value/nth_value could not find a saved row within its frame"
                .to_string(),
            on_error: None,
            description_reg: None,
        });
        program.preassign_label_to_next_insn(past_frame_end);
        program.preassign_label_to_next_insn(done);
    }
}

/// The values of the argument of a `min` or a `max` for the rows that are
/// in the frame now, in a sorted temporary index. The index sorts so that
/// its last entry is the result. Each entry is the value and a sequence
/// number, so that equal values are separate entries.
#[derive(Debug, Clone, Copy)]
pub struct FrameExtremes {
    cursor: usize,
    /// Three registers: the value, the sequence number, and the record of
    /// both.
    registers: usize,
}

/// Opens the index `0` and gives the handle. The sequence starts at 0.
pub struct OpenFrameExtremes(pub Arc<Index>);

impl Operation for OpenFrameExtremes {
    type Output = FrameExtremes;

    fn lower(self, program: &mut ProgramBuilder) -> FrameExtremes {
        let cursor = program.alloc_cursor_id(CursorType::BTreeIndex(self.0));
        let registers = program.alloc_registers(3);
        program.emit_insn(Insn::OpenEphemeral {
            cursor_id: cursor,
            is_table: false,
        });
        program.emit_insn(Insn::Integer {
            value: 0,
            dest: registers + 1,
        });
        FrameExtremes { cursor, registers }
    }
}

/// Removes each value, and starts the sequence at 0 again. Sites: the
/// first row of a partition.
pub struct ResetFrameExtremes(pub FrameExtremes);

impl Operation for ResetFrameExtremes {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        program.emit_insn(Insn::ResetSorter {
            cursor_id: self.0.cursor,
        });
        program.emit_insn(Insn::Integer {
            value: 0,
            dest: self.0.registers + 1,
        });
    }
}

/// Adds the value of `value` for a row that enters the frame. A NULL is
/// not added.
///
/// `filter` is the part that the FILTER of the function jumps over. The
/// lowering ends it after the insert, at the place that a NULL jumps to.
pub struct AddToFrameExtremes<'a, 'r, 's> {
    pub extremes: FrameExtremes,
    pub value: &'a Expr,
    pub tables: &'a TableReferences,
    pub resolver: &'r Resolver<'s>,
    pub filter: Option<Skip>,
}

impl Operation for AddToFrameExtremes<'_, '_, '_> {
    type Output = Result<()>;

    fn lower(self, program: &mut ProgramBuilder) -> Result<()> {
        let FrameExtremes { cursor, registers } = self.extremes;
        let skip = match self.filter {
            Some(filter) => filter.end(),
            None => program.allocate_label(),
        };
        translate_expr(
            program,
            Some(self.tables),
            self.value,
            registers,
            self.resolver,
        )?;
        program.emit_insn(Insn::IsNull {
            reg: registers,
            target_pc: skip,
        });
        program.emit_insn(Insn::AddImm {
            register: registers + 1,
            value: 1,
        });
        program.emit_insn(Insn::MakeRecord {
            start_reg: to_u32(registers),
            count: 2,
            dest_reg: to_u32(registers + 2),
            index_name: None,
            affinity_str: None,
        });
        program.emit_insn(Insn::IdxInsert {
            cursor_id: cursor,
            record_reg: registers + 2,
            unpacked_start: Some(registers),
            unpacked_count: Some(2),
            flags: IdxInsertFlags::new(),
        });
        program.preassign_label_to_next_insn(skip);
        Ok(())
    }
}

/// Removes one entry with the value `value`, for a row that leaves the
/// frame. A NULL was never added, so it removes nothing.
///
/// `filter` is the part that the FILTER of the function jumps over. The
/// lowering ends it after the delete.
pub struct RemoveFromFrameExtremes {
    pub extremes: FrameExtremes,
    pub value: Val,
    pub filter: Option<Skip>,
}

impl Operation for RemoveFromFrameExtremes {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        let FrameExtremes { cursor, registers } = self.extremes;
        let skip = match self.filter {
            Some(filter) => filter.end(),
            None => program.allocate_label(),
        };
        program.emit_insn(Insn::Copy {
            src_reg: self.value.reg,
            dst_reg: registers,
            extra_amount: 0,
        });
        program.emit_insn(Insn::IsNull {
            reg: registers,
            target_pc: skip,
        });
        program.emit_insn(Insn::SeekGE {
            is_index: true,
            cursor_id: cursor,
            start_reg: registers,
            num_regs: 1,
            target_pc: skip,
            eq_only: false,
            null_matching_mask: Default::default(),
        });
        program.emit_insn(Insn::Delete {
            cursor_id: cursor,
            table_name: String::new(),
            is_part_of_update: false,
        });
        program.preassign_label_to_next_insn(skip);
    }
}

/// Writes the result of the function to `into`: the value of the last
/// entry, or NULL when the frame holds no value.
pub struct ReadFrameExtreme {
    pub extremes: FrameExtremes,
    pub into: Val,
}

impl Operation for ReadFrameExtreme {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        let empty = program.allocate_label();
        program.emit_insn(Insn::Null {
            dest: self.into.reg,
            dest_end: None,
        });
        program.emit_insn(Insn::Last {
            cursor_id: self.extremes.cursor,
            pc_if_empty: empty,
        });
        program.emit_insn(Insn::Column {
            cursor_id: self.extremes.cursor,
            column: 0,
            dest: self.into.reg,
            default: None,
        });
        program.preassign_label_to_next_insn(empty);
    }
}
