//! State that a statement changes while it runs: flags, the LIMIT and OFFSET
//! counters, and the key of the previous row.
//!
//! A value of this file keeps its value across the turns of a loop and
//! across the calls of a subroutine. The handles are:
//! - [`Flag`], with [`DeclareFlag`], [`SetFlag`], [`SkipWhenSet`],
//!   [`SkipWhenTrue`] and [`LeaveWhenSet`];
//! - [`Counter`], with [`DeclareCounter`], [`InitLimit`], [`InitOffset`], [`SkipWhenLimitIsZero`]
//!   and [`SkipOffsetRow`];
//! - [`PreviousKey`], with [`DeclareKey`], [`ForgetKey`], [`WhenKeyChanges`],
//!   [`RememberKey`], [`BranchOnKeys`] and [`KeepKey`];
//! - [`Cell`], with [`DeclareCell`], [`EmptyCell`] and [`JumpWhenFilled`].
//!
//! [`SetCount`], [`CountOne`] and [`SubtractFrom`] change a [`Counter`]
//! that is not a LIMIT or an OFFSET.
//!
//! A test that jumps forward over a part of the program gives a [`Skip`].
//! The site emits the part and ends it with [`EndSkip`], and does not see
//! the label.
//!
//! The paths in the comments are relative to `core/translate/`.

use super::{
    target::Target,
    val::{Val, Vals},
    Operation, Part,
};
use crate::{
    ast::{Expr, Literal},
    translate::{emitter::Resolver, expr::translate_expr},
    turso_assert_eq,
    types::KeyInfo,
    vdbe::{builder::ProgramBuilder, insn::Insn, BranchOffset},
    LimboError, Result,
};

/// A part of the program that a test jumps over. The part is the code that
/// the site emits from the test to [`EndSkip`].
#[must_use = "EndSkip must end the part that the test jumps over"]
pub struct Skip {
    end: BranchOffset,
}

impl Skip {
    /// A part that ends at `end`, for the lowering of a test in another
    /// file of this folder.
    pub(super) fn ending_at(end: BranchOffset) -> Self {
        Self { end }
    }

    /// The label of the end of the part, for the lowering of an operation
    /// in another file of this folder that ends the part itself.
    pub(super) fn end(&self) -> BranchOffset {
        self.end
    }
}

/// Ends the part that the test of `0` jumps over.
pub struct EndSkip(pub Skip);

impl Operation for EndSkip {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        program.preassign_label_to_next_insn(self.0.end);
    }
}

impl Part for Skip {
    fn close(self, program: &mut ProgramBuilder) {
        EndSkip(self).lower(program);
    }
}

/// Jumps over the part that follows when the statement ran the part before.
/// So the part runs one time for each run of the statement.
///
/// Sites: the fill of the index of a FROM subquery, and a subquery that is
/// not in FROM, when they do not read an outer row (`subquery.rs`).
pub struct SkipAfterFirstRun;

impl Operation for SkipAfterFirstRun {
    type Output = Skip;

    fn lower(self, program: &mut ProgramBuilder) -> Skip {
        let end = program.allocate_label();
        program.emit_insn(Insn::Once {
            target_pc_when_reentered: end,
        });
        Skip { end }
    }
}

/// A value that is 0 or 1 and that the statement changes while it runs.
#[derive(Debug, Clone, Copy)]
pub struct Flag {
    reg: usize,
}

impl Flag {
    /// The register of the flag, for the lowering of an operation in
    /// another file of this folder.
    pub(super) fn reg(self) -> usize {
        self.reg
    }
}

/// Gives a new flag. It has no value until a [`SetFlag`] runs.
pub struct DeclareFlag;

impl Operation for DeclareFlag {
    type Output = Flag;

    fn lower(self, program: &mut ProgramBuilder) -> Flag {
        Flag {
            reg: program.alloc_register(),
        }
    }
}

/// Sets the flag to `to`.
pub struct SetFlag {
    pub flag: Flag,
    pub to: bool,
}

impl Operation for SetFlag {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        program.emit_insn(Insn::Integer {
            value: i64::from(self.to),
            dest: self.flag.reg,
        });
    }
}

/// Jumps over the part that follows when the flag is set. Sites: the output
/// subroutine of GROUP BY, which returns at once for a group with no row
/// (`group_by.rs`).
pub struct SkipWhenSet(pub Flag);

impl Operation for SkipWhenSet {
    type Output = Skip;

    fn lower(self, program: &mut ProgramBuilder) -> Skip {
        let end = program.allocate_label();
        program.emit_insn(Insn::IfPos {
            reg: self.0.reg,
            target_pc: end,
            decrement_by: 0,
        });
        Skip { end }
    }
}

/// Jumps to `to` when the flag is set. Sites: the abort flag of GROUP BY
/// (`group_by.rs`).
pub struct LeaveWhenSet {
    pub flag: Flag,
    pub to: Target,
}

impl Operation for LeaveWhenSet {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        program.emit_insn(Insn::IfPos {
            reg: self.flag.reg,
            target_pc: self.to.label,
            decrement_by: 0,
        });
    }
}

/// Jumps over the part that follows when the value is true. A value that is
/// NULL is not true.
///
/// This is not [`SkipWhenSet`]: it tests the truth of a value that can be
/// other than 0 and 1. Sites: the test "this row does not give the bare
/// columns" of GROUP BY (`group_by.rs`), and the test "the loop read a row"
/// of an aggregate query without GROUP BY (`aggregation.rs`).
pub struct SkipWhenTrue(pub Val);

impl Operation for SkipWhenTrue {
    type Output = Skip;

    fn lower(self, program: &mut ProgramBuilder) -> Skip {
        let end = program.allocate_label();
        program.emit_insn(Insn::If {
            reg: self.0.reg,
            target_pc: end,
            jump_if_null: false,
        });
        Skip { end }
    }
}

/// Jumps over the part that follows when the value is NULL. The part
/// changes a value that is not NULL, and leaves NULL as it is.
///
/// Sites: the DECODE, ENCODE and COERCE of a value of a custom type
/// (`expr/custom_types.rs`), and the encode of a seek key
/// (`main_loop/seek.rs`).
pub struct SkipWhenNull(pub Val);

impl Operation for SkipWhenNull {
    type Output = Skip;

    fn lower(self, program: &mut ProgramBuilder) -> Skip {
        let end = program.allocate_label();
        program.emit_insn(Insn::IsNull {
            reg: self.0.reg,
            target_pc: end,
        });
        Skip { end }
    }
}

/// Jumps to `to` when the value is NULL.
///
/// Sites: a NOT NULL column whose conflict mode is IGNORE, which skips the
/// row, and the test "sqlite_sequence has no row for the table" of an
/// INSERT into an AUTOINCREMENT table (`insert.rs`).
pub struct LeaveWhenNull {
    pub value: Val,
    pub to: Target,
}

impl Operation for LeaveWhenNull {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        program.emit_insn(Insn::IsNull {
            reg: self.value.reg,
            target_pc: self.to.label,
        });
    }
}

/// A number that the statement counts down while it runs: the rows that a
/// LIMIT still lets through, or the rows that an OFFSET still skips.
#[derive(Debug, Clone, Copy)]
pub struct Counter {
    reg: usize,
}

impl Counter {
    /// A seam of the migration: the handle of a counter register that
    /// hand-written code allocated. The terms of a compound SELECT get the
    /// LIMIT and OFFSET counters through `TranslateCtx`, which holds
    /// registers (`compound_select.rs`).
    ///
    /// Count the uses with `rg 'Counter::seam_from_register'`. The count
    /// can only go down.
    pub(crate) fn seam_from_register(reg: usize) -> Self {
        Self { reg }
    }

    /// The register of the counter, for the lowering of an operation in
    /// another file of this folder.
    pub(super) fn reg(self) -> usize {
        self.reg
    }

    /// The value of the counter, for an operation that only reads it.
    pub fn value(self) -> Val {
        Val { reg: self.reg }
    }
}

/// Gives a new counter. It has no value until an [`InitLimit`] or an
/// [`InitOffset`] runs.
pub struct DeclareCounter;

impl Operation for DeclareCounter {
    type Output = Counter;

    fn lower(self, program: &mut ProgramBuilder) -> Counter {
        Counter {
            reg: program.alloc_register(),
        }
    }
}

/// Sets the counter to the value of the LIMIT expression `expr`. The
/// statement fails when the value is not an integer.
///
/// Sites: the LIMIT of a compound SELECT, without ORDER BY and with it
/// (`compound_select.rs`).
pub struct InitLimit<'a, 'r, 's> {
    pub counter: Counter,
    pub expr: &'a Expr,
    pub resolver: &'r Resolver<'s>,
}

impl Operation for InitLimit<'_, '_, '_> {
    type Output = Result<()>;

    fn lower(self, program: &mut ProgramBuilder) -> Result<()> {
        let reg = self.counter.reg;
        match self.expr {
            Expr::Literal(Literal::Numeric(n)) => {
                if let Ok(value) = n.parse::<i64>() {
                    program.add_comment(program.offset(), "LIMIT counter");
                    program.emit_insn(Insn::Integer { value, dest: reg });
                } else {
                    let value = n
                        .parse::<f64>()
                        .map_err(|_| LimboError::ParseError("invalid limit".to_string()))?;
                    program.emit_insn(Insn::Real { value, dest: reg });
                    program.add_comment(program.offset(), "LIMIT counter");
                    program.emit_insn(Insn::MustBeInt {
                        reg,
                        target_pc: None,
                    });
                }
            }
            _ => {
                _ = translate_expr(program, None, self.expr, reg, self.resolver)?;
                program.add_comment(program.offset(), "LIMIT counter");
                program.emit_insn(Insn::MustBeInt {
                    reg,
                    target_pc: None,
                });
            }
        }
        Ok(())
    }
}

/// The LIMIT counter that an OFFSET counter is combined with.
pub enum LimitOfOffset {
    /// The query has a LIMIT. The lowering asserts it. Sites: a compound
    /// SELECT without ORDER BY.
    Required(Option<Counter>),
    /// The query can have an OFFSET without a LIMIT. Then nothing is
    /// combined. Sites: a compound SELECT with ORDER BY.
    IfAny(Option<Counter>),
}

/// Sets the counter to the value of the OFFSET expression `expr`. The
/// statement fails when the value is not an integer. With a LIMIT, the sum
/// of both goes to a register that nothing reads, as in SQLite.
///
/// Sites: the OFFSET of a compound SELECT, without ORDER BY and with it
/// (`compound_select.rs`).
pub struct InitOffset<'a, 'r, 's> {
    pub counter: Counter,
    pub expr: &'a Expr,
    pub resolver: &'r Resolver<'s>,
    pub limit: LimitOfOffset,
}

impl Operation for InitOffset<'_, '_, '_> {
    type Output = Result<()>;

    fn lower(self, program: &mut ProgramBuilder) -> Result<()> {
        let reg = self.counter.reg;
        match self.expr {
            Expr::Literal(Literal::Numeric(n)) => {
                if let Ok(value) = n.parse::<i64>() {
                    program.emit_insn(Insn::Integer { value, dest: reg });
                } else {
                    let value = n
                        .parse::<f64>()
                        .map_err(|_| LimboError::ParseError("invalid offset".to_string()))?;
                    program.emit_insn(Insn::Real { value, dest: reg });
                }
            }
            _ => {
                _ = translate_expr(program, None, self.expr, reg, self.resolver)?;
            }
        }
        program.add_comment(program.offset(), "OFFSET counter");
        program.emit_insn(Insn::MustBeInt {
            reg,
            target_pc: None,
        });
        let limit = match self.limit {
            LimitOfOffset::Required(limit) => {
                Some(limit.expect("a compound SELECT with OFFSET and no ORDER BY has a LIMIT"))
            }
            LimitOfOffset::IfAny(limit) => limit,
        };
        if let Some(limit) = limit {
            let combined_reg = program.alloc_register();
            program.add_comment(program.offset(), "OFFSET + LIMIT");
            program.emit_insn(Insn::OffsetLimit {
                offset_reg: reg,
                combined_reg,
                limit_reg: limit.reg,
            });
        }
        Ok(())
    }
}

/// What the test of a LIMIT counter does when the counter is NULL.
pub enum NullLimit {
    /// The part runs. Sites: the first term of a compound SELECT, and the
    /// operators that set the destinations of their terms.
    Runs,
    /// The part is skipped. Sites: the right term of a UNION ALL.
    Skips,
}

/// Jumps over the part that follows when the LIMIT counter is 0. Without a
/// LIMIT, the part always runs.
///
/// Sites: the terms of a compound SELECT (`compound_select.rs`).
pub struct SkipWhenLimitIsZero {
    pub limit: Option<Counter>,
    pub null: NullLimit,
}

impl Operation for SkipWhenLimitIsZero {
    type Output = Skip;

    fn lower(self, program: &mut ProgramBuilder) -> Skip {
        let end = program.allocate_label();
        if let Some(limit) = self.limit {
            program.emit_insn(Insn::IfNot {
                reg: limit.reg,
                target_pc: end,
                jump_if_null: matches!(self.null, NullLimit::Skips),
            });
        }
        Skip { end }
    }
}

/// Counts the current row against the OFFSET: while the counter is above
/// 0, it goes down by one and the statement jumps to `to`, which skips the
/// row.
///
/// Sites: the one row of an aggregate query without GROUP BY
/// (`aggregation.rs`). A window uses it for a frame offset of ROWS or
/// GROUPS: the counter holds the rows that an operation on the frame still
/// waits, and `to` is the place after that operation (`window.rs`).
pub struct SkipOffsetRow {
    pub offset: Counter,
    pub to: Target,
}

impl Operation for SkipOffsetRow {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        program.emit_insn(Insn::IfPos {
            reg: self.offset.reg,
            target_pc: self.to.label,
            decrement_by: 1,
        });
    }
}

/// Sets the counter to the number `to`.
///
/// Sites: the counts of a window that start again for each partition: the
/// rows that entered and left the frame, and the first and last rowid of
/// the frame of an EXCLUDE clause (`window.rs`).
pub struct SetCount {
    pub counter: Counter,
    pub to: i64,
}

impl Operation for SetCount {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        program.emit_insn(Insn::Integer {
            value: self.to,
            dest: self.counter.reg,
        });
    }
}

/// Adds 1 to the counter.
///
/// Sites: the counts of a window, for a row that enters or leaves the frame
/// (`window.rs`).
pub struct CountOne(pub Counter);

impl Operation for CountOne {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        program.emit_insn(Insn::AddImm {
            register: self.0.reg,
            value: 1,
        });
    }
}

/// Sets `counter` to `from` minus `counter`.
///
/// Sites: a window whose frame is `N FOLLOWING AND M FOLLOWING`. The rows
/// leave the frame M - N rows after they enter it, so the start offset
/// becomes the difference of the two offsets (`window.rs`).
pub struct SubtractFrom {
    pub counter: Counter,
    pub from: Counter,
}

impl Operation for SubtractFrom {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        program.emit_insn(Insn::Subtract {
            lhs: self.from.reg,
            rhs: self.counter.reg,
            dest: self.counter.reg,
        });
    }
}

/// A place for one value that the statement fills and empties while it
/// runs. An empty cell holds NULL.
#[derive(Debug, Clone, Copy)]
pub struct Cell {
    reg: usize,
}

impl Cell {
    /// The register of the cell, for the lowering of an operation in
    /// another file of this folder.
    pub(super) fn reg(self) -> usize {
        self.reg
    }

    /// The value of the cell, for an operation that only reads it.
    pub fn value(self) -> Val {
        Val { reg: self.reg }
    }
}

/// Gives a new cell. It has no value until an [`EmptyCell`] or an
/// operation that fills it runs.
pub struct DeclareCell;

impl Operation for DeclareCell {
    type Output = Cell;

    fn lower(self, program: &mut ProgramBuilder) -> Cell {
        Cell {
            reg: program.alloc_register(),
        }
    }
}

/// Empties the cell.
///
/// Sites: the rowid of the last row that a window put in its buffer. The
/// cell is empty before the first row of each partition (`window.rs`).
pub struct EmptyCell(pub Cell);

impl Operation for EmptyCell {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        program.emit_insn(Insn::Null {
            dest: self.0.reg,
            dest_end: None,
        });
    }
}

/// Jumps to `to` when the cell holds a value.
///
/// Sites: the test "this is not the first row of the partition" of a
/// window (`window.rs`).
pub struct JumpWhenFilled {
    pub cell: Cell,
    pub to: Target,
}

impl Operation for JumpWhenFilled {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        program.emit_insn(Insn::NotNull {
            reg: self.cell.reg,
            target_pc: self.to.label,
        });
    }
}

/// The key of the previous row, for a loop that must see when the key
/// changes.
#[derive(Debug, Clone, Copy)]
pub struct PreviousKey {
    start: usize,
    count: usize,
}

impl PreviousKey {
    /// The values of the key, for an operation that only reads them.
    pub fn values(self) -> Vals {
        Vals {
            start: self.start,
            count: self.count,
        }
    }
}

/// Gives the place for a key of `0` columns. It has no value until a
/// [`ForgetKey`] or a [`RememberKey`] runs.
pub struct DeclareKey(pub usize);

impl Operation for DeclareKey {
    type Output = PreviousKey;

    fn lower(self, program: &mut ProgramBuilder) -> PreviousKey {
        PreviousKey {
            start: program.alloc_registers(self.0),
            count: self.0,
        }
    }
}

/// Sets each column of the key to NULL, so that the key of the first row is
/// a change.
pub struct ForgetKey(pub PreviousKey);

impl Operation for ForgetKey {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        let PreviousKey { start, count } = self.0;
        program.emit_insn(Insn::Null {
            dest: start,
            dest_end: if count > 1 {
                Some(start + count - 1)
            } else {
                None
            },
        });
    }
}

/// Compares the key of the current row with the key of the previous row.
/// The part that follows, up to [`EndSkip`], runs only when they differ.
///
/// `columns` gives the collation of each column of the key. Sites: the
/// start of a new group of GROUP BY (`group_by.rs`).
pub struct WhenKeyChanges {
    pub previous: PreviousKey,
    pub current: Vals,
    pub columns: Vec<KeyInfo>,
}

impl Operation for WhenKeyChanges {
    type Output = Skip;

    fn lower(self, program: &mut ProgramBuilder) -> Skip {
        turso_assert_eq!(
            self.previous.count,
            self.current.count,
            "both keys have the same columns"
        );
        program.emit_insn(Insn::Compare {
            start_reg_a: self.previous.start,
            start_reg_b: self.current.start,
            count: self.previous.count,
            key_info: self.columns,
        });
        program.add_comment(
            program.offset(),
            "start new group if comparison is not equal",
        );
        let changed = program.allocate_label();
        let same = program.allocate_label();
        program.emit_insn(Insn::Jump {
            target_pc_lt: changed,
            target_pc_eq: same,
            target_pc_gt: changed,
        });
        program.preassign_label_to_next_insn(changed);
        Skip { end: same }
    }
}

/// Makes the key of the current row the key of the previous row. The
/// registers of the current key have no value afterwards.
pub struct RememberKey {
    pub previous: PreviousKey,
    pub current: Vals,
}

impl Operation for RememberKey {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        turso_assert_eq!(
            self.previous.count,
            self.current.count,
            "both keys have the same columns"
        );
        program.emit_insn(Insn::Move {
            source_reg: self.current.start,
            dest_reg: self.previous.start,
            count: self.previous.count,
        });
    }
}

/// Which of its two keys [`BranchOnKeys`] gives to the comparison first.
/// The comparison only asks whether the keys are equal, so the order
/// changes the instruction and not the result.
pub enum KeyOperands {
    /// `a`, then `b`. Sites: the PARTITION BY key of a window.
    AsGiven,
    /// The key whose registers come first in the program, then the other.
    /// Sites: the ORDER BY keys of a window.
    LowerRegisterFirst,
}

/// Compares two keys, and jumps to `same` when they are equal and to
/// `different` when they are not. The program does not continue after this
/// operation, so the site places one of the two targets here.
///
/// This is not [`WhenKeyChanges`]: the site holds both targets, because
/// other tests jump to them too, and it decides what a change of the key
/// does. Sites: the PARTITION BY key and the ORDER BY keys (the peers) of a
/// window (`window.rs`).
pub struct BranchOnKeys {
    pub a: Vals,
    pub b: Vals,
    /// The collation of each column of the keys.
    pub columns: Vec<KeyInfo>,
    pub operands: KeyOperands,
    pub same: Target,
    pub different: Target,
}

impl Operation for BranchOnKeys {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        turso_assert_eq!(
            self.a.count,
            self.b.count,
            "both keys have the same columns"
        );
        let (first, second) = match self.operands {
            KeyOperands::AsGiven => (self.a.start, self.b.start),
            KeyOperands::LowerRegisterFirst => (
                self.a.start.min(self.b.start),
                self.a.start.max(self.b.start),
            ),
        };
        program.emit_insn(Insn::Compare {
            start_reg_a: first,
            start_reg_b: second,
            count: self.a.count,
            key_info: self.columns,
        });
        program.emit_insn(Insn::Jump {
            target_pc_lt: self.different.label,
            target_pc_eq: self.same.label,
            target_pc_gt: self.different.label,
        });
    }
}

/// Copies the key of the current row to the key of the previous row. The
/// registers of the current key keep their value.
///
/// This is not [`RememberKey`], which moves the key. Sites: the PARTITION
/// BY key and the ORDER BY keys of a window, whose current key is read
/// again after the copy (`window.rs`).
pub struct KeepKey {
    pub previous: PreviousKey,
    pub current: Vals,
}

impl Operation for KeepKey {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        turso_assert_eq!(
            self.previous.count,
            self.current.count,
            "both keys have the same columns"
        );
        program.emit_insn(Insn::Copy {
            src_reg: self.current.start,
            dst_reg: self.previous.start,
            extra_amount: self.previous.count - 1,
        });
    }
}
