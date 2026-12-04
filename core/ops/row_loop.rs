//! Row loops: visit each row of a source, and run a body for each.
//!
//! The handle [`RowLoop`] holds the three places of a loop and how the loop
//! goes to its next row. [`DeclareLoop`] gives it, because code that comes
//! before the loop can jump to its places. [`BeginLoop`] goes to the first
//! row, and [`EndLoop`] goes to the next row. The body is the code that the
//! site emits between the two. It leaves the current row with a jump to
//! [`RowLoop::next`].
//!
//! The paths in the comments are relative to `core/translate/`.

use super::{
    coroutine::Producer,
    seek::{seek_first_row, SeekRows},
    target::Target,
    val::{OpenCursor, Val},
    Operation, Part, Scope,
};
use crate::{
    ast::Expr,
    translate::{
        emitter::Resolver,
        expr::translate_expr,
        plan::{IterationDirection, TableReferences},
    },
    vdbe::{builder::ProgramBuilder, insn::Insn},
    Result,
};

/// A loop over the rows of a source.
///
/// The handle is `Copy`. The statement keeps it from the start of the loop
/// to its end, and the code between the two reads the places of the loop
/// from it.
#[derive(Debug, Clone, Copy)]
pub struct RowLoop {
    start: Target,
    next: Target,
    end: Target,
    advance: Advance,
}

impl RowLoop {
    /// The place where the body starts for each row.
    pub fn start(&self) -> Target {
        self.start
    }

    /// The place that ends the current row: the loop goes to its next row.
    /// A condition that the row does not pass jumps here.
    pub fn next(&self) -> Target {
        self.next
    }

    /// The place after the loop. The loop is here when it has no more row.
    pub fn end(&self) -> Target {
        self.end
    }
}

/// How a loop goes to its next row. [`BeginLoop`] decides it, so that the
/// start and the end of a loop always agree.
#[derive(Debug, Clone, Copy)]
enum Advance {
    /// Hand-written code emits the start and the end of the loop.
    ByHand,
    /// The loop has one row at most.
    Nothing,
    /// The cursor steps to the row after or before.
    Step {
        cursor: usize,
        direction: IterationDirection,
        counted_as: Steps,
    },
    /// The cursor of a virtual table steps.
    VirtualStep { cursor: usize },
    /// The start of the loop reads the next row itself.
    StartAgain,
    /// The sorter steps to its next row.
    SorterStep { cursor: usize },
}

/// Gives a new loop that is not started. Its places have no position yet.
pub struct DeclareLoop;

impl Operation for DeclareLoop {
    type Output = RowLoop;

    fn lower(self, program: &mut ProgramBuilder) -> RowLoop {
        RowLoop {
            start: Target {
                label: program.allocate_label(),
            },
            next: Target {
                label: program.allocate_label(),
            },
            end: Target {
                label: program.allocate_label(),
            },
            advance: Advance::ByHand,
        }
    }
}

/// What the statement counts a step of a cursor as, in its metrics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Steps {
    /// A step of a scan with no constraint. Sites: the scan of a table, of
    /// a covering index, or of the prebuilt copy that an UPDATE reads
    /// (`main_loop/open.rs`).
    FullScan,
    /// A step of a search, or of a read of a temporary table.
    Search,
}

/// The rows that a loop visits.
pub enum Rows<'a, 'r, 's> {
    /// Each row of a cursor, from the first or from the last.
    Scan {
        cursor: OpenCursor,
        direction: IterationDirection,
        counted_as: Steps,
    },
    /// The rows that a virtual table gives for the plan `idx_num` and
    /// `idx_str` of its `best_index`, with the values of `arguments` in the
    /// order that `best_index` chose.
    VirtualTable {
        cursor: OpenCursor,
        idx_num: i32,
        idx_str: Option<&'a str>,
        arguments: &'a [Expr],
        tables: &'a TableReferences,
        resolver: &'r Resolver<'s>,
    },
    /// The rows of a coroutine. The loop starts the coroutine again from
    /// its first row, so a loop inside another loop reads all rows each
    /// time.
    Coroutine(Producer),
    /// The rows of a coroutine whose definition started it, and that no
    /// loop read before. The loop does not start the coroutine again, so
    /// it reads the rows once. Sites: the rows of INSERT ... SELECT and of
    /// an INSERT of a VALUES list with more than one row, and their copy
    /// into a temporary table (`insert.rs`).
    CoroutineOnce(Producer),
    /// The one row that the source holds now. The loop reads nothing.
    /// Sites: the input row of the recursive part of a recursive CTE.
    Current,
    /// The row with this rowid, when the table has it. The body runs once
    /// at most.
    RowWithRowid { cursor: OpenCursor, rowid: Val },
    /// The rows of an index whose first key column is equal to `key`. The
    /// key is not NULL. Sites: the rows for one value of an IN list
    /// (`main_loop/in_seek.rs`, `main_loop/multi_index.rs`).
    IndexKey { cursor: OpenCursor, key: Val },
    /// The rows that an index method gives for the pattern `pattern` of the
    /// method and the values of `arguments`.
    IndexMethod {
        cursor: OpenCursor,
        pattern: i64,
        arguments: &'a [Expr],
        tables: &'a TableReferences,
        resolver: &'r Resolver<'s>,
    },
    /// The rows of a table or an index whose key is in a range.
    Seek(SeekRows<'a, 'r, 's>),
    /// The rows of a sorter, in its order. The loop sorts the rows first.
    /// Sites: the sorted rows of GROUP BY (`group_by.rs`).
    Sorter { cursor: OpenCursor },
}

/// Goes to the first row of `rows` and starts the body of the loop here, or
/// jumps to the end of the loop when there is no row. Gives the loop for
/// [`EndLoop`].
///
/// Sites: each table of the join order, and the second read of the right
/// table of a RIGHT or FULL JOIN (`main_loop/open.rs`); the probe table of
/// a hash join (`main_loop/hash.rs`); a branch of a multi-index scan
/// (`main_loop/multi_index.rs`).
pub struct BeginLoop<'a, 'r, 's> {
    pub of: RowLoop,
    pub rows: Rows<'a, 'r, 's>,
}

impl Operation for BeginLoop<'_, '_, '_> {
    type Output = Result<RowLoop>;

    fn lower(self, program: &mut ProgramBuilder) -> Result<RowLoop> {
        let RowLoop {
            start, next, end, ..
        } = self.of;
        let advance = match self.rows {
            Rows::Scan {
                cursor,
                direction,
                counted_as,
            } => {
                match direction {
                    IterationDirection::Forwards => program.emit_insn(Insn::Rewind {
                        cursor_id: cursor.cursor,
                        pc_if_empty: end.label,
                    }),
                    IterationDirection::Backwards => program.emit_insn(Insn::Last {
                        cursor_id: cursor.cursor,
                        pc_if_empty: end.label,
                    }),
                }
                program.preassign_label_to_next_insn(start.label);
                Advance::Step {
                    cursor: cursor.cursor,
                    direction,
                    counted_as,
                }
            }
            Rows::VirtualTable {
                cursor,
                idx_num,
                idx_str,
                arguments,
                tables,
                resolver,
            } => {
                let start_reg = program.alloc_registers(arguments.len());
                for (argument_index, expr) in arguments.iter().enumerate() {
                    translate_expr(
                        program,
                        Some(tables),
                        expr,
                        start_reg + argument_index,
                        resolver,
                    )?;
                }
                let idx_str = idx_str.map(|value| {
                    let register = program.alloc_register();
                    program.emit_insn(Insn::String8 {
                        dest: register,
                        value: value.to_owned(),
                    });
                    register
                });
                program.emit_insn(Insn::VFilter {
                    cursor_id: cursor.cursor,
                    arg_count: arguments.len(),
                    args_reg: start_reg,
                    idx_str,
                    idx_num: idx_num as usize,
                    pc_if_empty: end.label,
                });
                program.preassign_label_to_next_insn(start.label);
                Advance::VirtualStep {
                    cursor: cursor.cursor,
                }
            }
            Rows::Coroutine(producer) => {
                producer.read_rows(program, start.label, end.label);
                Advance::StartAgain
            }
            Rows::CoroutineOnce(producer) => {
                producer.read_rows_once(program, start.label, end.label);
                Advance::StartAgain
            }
            Rows::Current => {
                program.preassign_label_to_next_insn(start.label);
                Advance::Nothing
            }
            Rows::RowWithRowid { cursor, rowid } => {
                program.emit_insn(Insn::SeekRowid {
                    cursor_id: cursor.cursor,
                    src_reg: rowid.reg,
                    target_pc: next.label,
                });
                Advance::Nothing
            }
            Rows::IndexKey { cursor, key } => {
                program.emit_insn(Insn::SeekGE {
                    cursor_id: cursor.cursor,
                    start_reg: key.reg,
                    num_regs: 1,
                    target_pc: end.label,
                    is_index: true,
                    eq_only: false,
                    null_matching_mask: Default::default(),
                });
                program.preassign_label_to_next_insn(start.label);
                program.emit_insn(Insn::IdxGT {
                    cursor_id: cursor.cursor,
                    start_reg: key.reg,
                    num_regs: 1,
                    target_pc: end.label,
                });
                Advance::Step {
                    cursor: cursor.cursor,
                    direction: IterationDirection::Forwards,
                    counted_as: Steps::Search,
                }
            }
            Rows::IndexMethod {
                cursor,
                pattern,
                arguments,
                tables,
                resolver,
            } => {
                let start_reg = program.alloc_registers(arguments.len() + 1);
                program.emit_int(pattern, start_reg);
                for (i, argument) in arguments.iter().enumerate() {
                    translate_expr(program, Some(tables), argument, start_reg + 1 + i, resolver)?;
                }
                program.emit_insn(Insn::IndexMethodQuery {
                    db: crate::MAIN_DB_ID,
                    cursor_id: cursor.cursor,
                    start_reg,
                    count_reg: arguments.len() + 1,
                    pc_if_empty: end.label,
                });
                program.preassign_label_to_next_insn(start.label);
                Advance::Step {
                    cursor: cursor.cursor,
                    direction: IterationDirection::Forwards,
                    counted_as: Steps::Search,
                }
            }
            Rows::Sorter { cursor } => {
                program.emit_insn(Insn::SorterSort {
                    cursor_id: cursor.cursor,
                    pc_if_empty: end.label,
                });
                program.preassign_label_to_next_insn(start.label);
                Advance::SorterStep {
                    cursor: cursor.cursor,
                }
            }
            Rows::Seek(rows) => {
                let cursor = rows.cursor.cursor;
                let direction = rows.seek.iter_dir;
                seek_first_row(program, rows, start.label, end.label)?;
                Advance::Step {
                    cursor,
                    direction,
                    counted_as: Steps::Search,
                }
            }
        };
        Ok(RowLoop {
            start,
            next,
            end,
            advance,
        })
    }
}

/// A loop over `rows` with its body: [`DeclareLoop`], [`BeginLoop`], the
/// body, and [`EndLoop`]. The body gets the loop, to leave the current row
/// with a jump to [`RowLoop::next`] or the loop with a jump to
/// [`RowLoop::end`]. A site whose earlier code jumps to the places of the
/// loop declares it first and gives [`BeginLoop`] a body with
/// [`TryOpens::try_with`](super::TryOpens::try_with).
pub struct Loop<'a, 'r, 's, B> {
    rows: Rows<'a, 'r, 's>,
    body: B,
}

impl<'a, 'r, 's, B> Loop<'a, 'r, 's, B> {
    pub fn new<R>(rows: Rows<'a, 'r, 's>, body: B) -> Self
    where
        B: FnOnce(&mut Scope<'_>, &RowLoop) -> Result<R>,
    {
        Self { rows, body }
    }
}

impl<B, R> Operation for Loop<'_, '_, '_, B>
where
    B: FnOnce(&mut Scope<'_>, &RowLoop) -> Result<R>,
{
    type Output = Result<R>;

    fn lower(self, program: &mut ProgramBuilder) -> Result<R> {
        let of = DeclareLoop.lower(program);
        let started = BeginLoop {
            of,
            rows: self.rows,
        }
        .lower(program)?;
        let out = (self.body)(&mut Scope::new(program), &started)?;
        EndLoop(started).lower(program);
        Ok(out)
    }
}

/// Ends the body of the loop of [`BeginLoop`]: goes to the next row and
/// runs the body again, or continues after the loop when there is no more
/// row. This operation places [`RowLoop::next`] and [`RowLoop::end`].
pub struct EndLoop(pub RowLoop);

impl Operation for EndLoop {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        let RowLoop {
            start,
            next,
            end,
            advance,
        } = self.0;
        program.preassign_label_to_next_insn(next.label);
        match advance {
            Advance::ByHand => unreachable!("BeginLoop did not start this loop"),
            Advance::Nothing => {}
            Advance::Step {
                cursor,
                direction,
                counted_as,
            } => {
                let fullscan = counted_as == Steps::FullScan;
                // `is_index` is false also for an index cursor. It only
                // feeds a metric.
                match direction {
                    IterationDirection::Forwards => program.emit_insn(Insn::Next {
                        cursor_id: cursor,
                        pc_if_next: start.label,
                        fullscan,
                        is_index: false,
                    }),
                    IterationDirection::Backwards => program.emit_insn(Insn::Prev {
                        cursor_id: cursor,
                        pc_if_prev: start.label,
                        fullscan,
                        is_index: false,
                    }),
                }
            }
            Advance::VirtualStep { cursor } => {
                program.emit_insn(Insn::VNext {
                    cursor_id: cursor,
                    pc_if_next: start.label,
                });
            }
            Advance::StartAgain => {
                program.emit_insn(Insn::Goto {
                    target_pc: start.label,
                });
            }
            Advance::SorterStep { cursor } => {
                program.emit_insn(Insn::SorterNext {
                    cursor_id: cursor,
                    pc_if_next: start.label,
                });
            }
        }
        program.preassign_label_to_next_insn(end.label);
    }
}

impl Part for RowLoop {
    fn close(self, program: &mut ProgramBuilder) {
        EndLoop(self).lower(program);
    }
}
