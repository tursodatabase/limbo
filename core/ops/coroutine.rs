//! Coroutines: a part of the program that gives its rows one at a time to
//! the code that reads them.
//!
//! The producer is the code between [`BeginCoroutine`] and
//! [`EndCoroutine`]. It gives a row with [`YieldRow`]. The consumer is a
//! loop from [`BeginRows`] to [`EndRows`]. It reads each row in the
//! registers of the producer, so it uses [`KeepRow`] when the row must
//! live longer than one turn of the loop.
//!
//! The paths in the comments are relative to `core/translate/`.

use super::{target::Target, val::Vals, Operation, Part, Scope};
use crate::{
    translate::plan::QueryDestination,
    turso_assert_eq,
    vdbe::{builder::ProgramBuilder, insn::Insn, BranchOffset},
};

/// A coroutine, as its body sees it: the place that a row is given to.
#[derive(Debug, Clone, Copy)]
pub struct Co {
    yield_reg: usize,
}

impl Co {
    /// A seam of the migration: the handle of a coroutine that other code
    /// declared and whose register a query destination holds. Sites: a
    /// VALUES list that is the body of a FROM subquery (`values.rs`).
    ///
    /// Count the uses with `rg 'seam_from_yield_register'`. The count can
    /// only go down.
    pub(crate) fn seam_from_yield_register(yield_reg: usize) -> Self {
        Self { yield_reg }
    }
}

/// A coroutine whose body is open. The body is the code that the site
/// emits from [`BeginCoroutine`] to [`EndCoroutine`].
#[must_use = "EndCoroutine must end the body of the coroutine"]
pub struct CoDefinition {
    co: Co,
    start: BranchOffset,
    end: BranchOffset,
}

impl CoDefinition {
    /// The coroutine, for the [`YieldRow`] of its body.
    pub fn co(&self) -> Co {
        self.co
    }

    /// The query destination that gives each row of a query to the reader
    /// of this coroutine. The plan keeps it, because the code that opens
    /// the loop of a FROM subquery finds the coroutine there.
    pub fn destination(&self) -> QueryDestination {
        QueryDestination::CoroutineYield {
            yield_reg: self.co.yield_reg,
            coroutine_implementation_start: self.start,
        }
    }
}

/// Declares a coroutine and starts its body here. The program jumps over
/// the body when it reaches this place. A reader starts the body.
pub struct BeginCoroutine;

impl Operation for BeginCoroutine {
    type Output = CoDefinition;

    fn lower(self, program: &mut ProgramBuilder) -> CoDefinition {
        let yield_reg = program.alloc_register();
        let start = program.allocate_label();
        let end = program.allocate_label();
        program.emit_insn(Insn::InitCoroutine {
            yield_reg,
            jump_on_definition: end,
            start_offset: start,
        });
        program.preassign_label_to_next_insn(start);
        CoDefinition {
            co: Co { yield_reg },
            start,
            end,
        }
    }
}

/// A coroutine with its body: [`BeginCoroutine`], the body, and
/// [`EndCoroutine`]. The body gets the definition, to give its rows to
/// [`CoDefinition::co`] or to record [`CoDefinition::destination`]. Gives
/// what the body gave and the coroutine for the loop that reads its rows.
pub struct Coroutine<B>(B);

impl<B> Coroutine<B> {
    pub fn new<R>(body: B) -> Self
    where
        B: FnOnce(&mut Scope<'_>, &CoDefinition) -> R,
    {
        Self(body)
    }
}

impl<B, R> Operation for Coroutine<B>
where
    B: FnOnce(&mut Scope<'_>, &CoDefinition) -> R,
{
    type Output = (R, Producer);

    fn lower(self, program: &mut ProgramBuilder) -> (R, Producer) {
        let definition = BeginCoroutine.lower(program);
        let out = (self.0)(&mut Scope::new(program), &definition);
        (out, EndCoroutine(definition).lower(program))
    }
}

/// A coroutine whose body is complete, for the loop that reads its rows.
#[derive(Debug, Clone, Copy)]
pub struct Producer {
    co: Co,
    start: BranchOffset,
}

impl Producer {
    /// A seam of the migration: the coroutine that a query destination
    /// names, or `None` when the destination is not a coroutine. The plan
    /// keeps the coroutine of a FROM subquery in this form (see
    /// [`CoDefinition::destination`]). Sites: the loop over the rows of a
    /// FROM subquery (`main_loop/open.rs`).
    ///
    /// Count the uses with `rg 'Producer::seam_from_destination'`. The
    /// count can only go down.
    pub(crate) fn seam_from_destination(destination: &QueryDestination) -> Option<Self> {
        match destination {
            QueryDestination::CoroutineYield {
                yield_reg,
                coroutine_implementation_start,
            } => Some(Self {
                co: Co {
                    yield_reg: *yield_reg,
                },
                start: *coroutine_implementation_start,
            }),
            _ => None,
        }
    }

    /// Starts the coroutine from its first row, and reads a row at `head`.
    /// The read jumps to `end` when the coroutine has no more row. A jump
    /// to `head` reads the next row.
    pub(super) fn read_rows(
        self,
        program: &mut ProgramBuilder,
        head: BranchOffset,
        end: BranchOffset,
    ) {
        program.emit_insn(Insn::InitCoroutine {
            yield_reg: self.co.yield_reg,
            // This instruction is not a definition: it does not jump.
            jump_on_definition: BranchOffset::Offset(0),
            start_offset: self.start,
        });
        program.preassign_label_to_next_insn(head);
        program.emit_insn(Insn::Yield {
            yield_reg: self.co.yield_reg,
            end_offset: end,
            subtype_clear_start_reg: 0,
            subtype_clear_count: 0,
        });
    }
}

impl Producer {
    /// Reads a row at `head`, from a coroutine that its definition started
    /// and that no reader read before. The read jumps to `end` when the
    /// coroutine has no more row. A jump to `head` reads the next row.
    pub(super) fn read_rows_once(
        self,
        program: &mut ProgramBuilder,
        head: BranchOffset,
        end: BranchOffset,
    ) {
        program.preassign_label_to_next_insn(head);
        program.emit_insn(Insn::Yield {
            yield_reg: self.co.yield_reg,
            end_offset: end,
            subtype_clear_start_reg: 0,
            subtype_clear_count: 0,
        });
    }
}

/// Gives the registers of the row that the query in the body of a
/// coroutine gives: the registers of the result columns that the query
/// recorded in the program, or else the `count` registers after the
/// register of the coroutine.
///
/// The site runs it right after the body, before other code records other
/// result columns. Sites: INSERT ... SELECT and an INSERT of a VALUES list
/// with more than one row (`insert.rs`).
pub struct RowOfQuery {
    pub from: Producer,
    pub count: usize,
}

impl Operation for RowOfQuery {
    type Output = Vals;

    fn lower(self, program: &mut ProgramBuilder) -> Vals {
        Vals {
            start: program
                .reg_result_cols_start
                .unwrap_or(self.from.co.yield_reg + 1),
            count: self.count,
        }
    }
}

/// Ends the body of the coroutine. A reader that gets no more row leaves
/// its loop.
pub struct EndCoroutine(pub CoDefinition);

impl Operation for EndCoroutine {
    type Output = Producer;

    fn lower(self, program: &mut ProgramBuilder) -> Producer {
        let CoDefinition { co, start, end } = self.0;
        program.emit_insn(Insn::EndCoroutine {
            yield_reg: co.yield_reg,
        });
        program.preassign_label_to_next_insn(end);
        Producer { co, start }
    }
}

/// Gives the row in `row` to the reader of the coroutine. The body
/// continues after this operation when the reader asks for the next row.
///
/// The subtypes of the registers of the row are cleared when the body
/// continues, because the body writes the next row to the same registers.
pub struct YieldRow {
    pub co: Co,
    pub row: Vals,
}

impl Operation for YieldRow {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        program.emit_insn(Insn::Yield {
            yield_reg: self.co.yield_reg,
            // The body does not use the end address of a yield.
            end_offset: BranchOffset::Offset(0),
            subtype_clear_start_reg: self.row.start,
            subtype_clear_count: self.row.count,
        });
    }
}

/// A loop over the rows of a coroutine. The body of the loop is the code
/// that the site emits from [`BeginRows`] to [`EndRows`].
#[must_use = "EndRows must end the loop"]
pub struct RowLoop {
    head: BranchOffset,
    next_row: BranchOffset,
}

impl RowLoop {
    /// The place that ends the current turn of the loop and asks for the
    /// next row.
    pub fn next_row(&self) -> Target {
        Target {
            label: self.next_row,
        }
    }
}

/// Starts the coroutine from its first row, and starts a loop over its
/// rows here. The loop jumps to `end` when the coroutine has no more row.
///
/// The site owns `end` and places it, because hand-written code that the
/// body of the loop calls jumps to it too, for example when a LIMIT is
/// reached.
///
/// Sites: the rows of a VALUES list with more than one row (`values.rs`).
pub struct BeginRows {
    pub from: Producer,
    pub end: Target,
}

impl Operation for BeginRows {
    type Output = RowLoop;

    fn lower(self, program: &mut ProgramBuilder) -> RowLoop {
        let head = program.allocate_label();
        self.from.read_rows(program, head, self.end.label);
        RowLoop {
            head,
            next_row: program.allocate_label(),
        }
    }
}

/// Ends the loop of [`BeginRows`]: asks the coroutine for the next row.
pub struct EndRows(pub RowLoop);

impl Operation for EndRows {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        let RowLoop { head, next_row } = self.0;
        program.preassign_label_to_next_insn(next_row);
        program.emit_insn(Insn::Goto { target_pc: head });
    }
}

impl Part for RowLoop {
    fn close(self, program: &mut ProgramBuilder) {
        EndRows(self).lower(program);
    }
}

/// Copies the row in `from` to the registers of `into`, one value at a
/// time. A reader does this before it sends the row on, because the next
/// row of the coroutine overwrites `from`.
pub struct KeepRow {
    pub from: Vals,
    pub into: Vals,
}

impl Operation for KeepRow {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        turso_assert_eq!(
            self.from.count,
            self.into.count,
            "both rows have the same columns"
        );
        for i in 0..self.from.count {
            program.emit_insn(Insn::Copy {
                src_reg: self.from.start + i,
                dst_reg: self.into.start + i,
                extra_amount: 0,
            });
        }
    }
}
