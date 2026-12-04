//! Scans of a plain table, written as a pipeline: a source, a filter and an
//! action.
//!
//! ```ignore
//! cx.run(
//!     scan(&schema_table)
//!         .filter(TYPE.is(entry_type) & NAME.is(name).ignoring_case())
//!         .delete(),
//! )?;
//! ```
//!
//! - [`scan`] visits each row of a [`PlainTable`] in rowid order.
//! - [`Scan::filter`] keeps the rows for which a [`Cond`] is true. A
//!   condition is a value: `&` joins two conditions, and the lowering makes
//!   the jumps.
//! - [`Scan::delete`] deletes each row that the filter keeps.
//!
//! The pipeline is a value. `Scope::run` lowers it once, when the site runs
//! it. The order of the instructions follows the order of the pipeline: the
//! columns of a condition are read when the condition is tested, unless
//! [`Scan::read`] reads them at the start of each row.
//!
//! Some methods change only the bytecode, not the result. They keep the
//! bytecode of the code that was here before this layer. Each one has a
//! `FIXME(ops-parity)` mark that says what differs.

use std::ops::BitAnd;

use super::{
    plain_rows::{Capture, PlainTable},
    row::Value,
    val::Val,
    Operation,
};
use crate::{
    schema::BTreeTable,
    sync::Arc,
    translate::{
        collate::CollationSeq,
        emitter::{
            emit_cdc_autocommit_commit, emit_cdc_full_record, emit_cdc_insns, OperationMode,
        },
    },
    turso_assert,
    vdbe::{
        builder::{CursorType, ProgramBuilder},
        insn::{CmpInsFlags, Insn},
        BranchOffset,
    },
    Result,
};

/// Starts a scan of `table`. The scan visits each row in rowid order.
pub fn scan(table: &PlainTable) -> Scan<'_> {
    Scan {
        table,
        read_first: Vec::new(),
        read_into: None,
        filter: None,
        or_filter: None,
        first_only: false,
    }
}

/// A value that the loop loads again for each row, directly before the
/// comparison that reads it.
///
/// Use [`super::NewVal`] or [`super::NewConstant`] before the scan for a
/// value that the program loads once. FIXME(ops-parity): DROP TRIGGER loads
/// its values in the loop. A value loaded once gives the same result.
pub fn load_each_row(value: impl Into<Value>) -> Operand {
    Operand::LoadEachRow(value.into())
}

/// A column of the row that the scan is on.
#[derive(Debug, Clone, Copy)]
pub struct RowColumn(usize);

impl RowColumn {
    /// The column at `position` in the table.
    pub const fn at(position: usize) -> Self {
        Self(position)
    }
}

/// One side of a comparison.
pub enum Operand {
    RowColumn(RowColumn),
    Val(Val),
    LoadEachRow(Value),
}

impl From<RowColumn> for Operand {
    fn from(column: RowColumn) -> Self {
        Self::RowColumn(column)
    }
}

impl From<Val> for Operand {
    fn from(value: Val) -> Self {
        Self::Val(value)
    }
}

/// Makes conditions from a column or a value.
pub trait Compare: Into<Operand> + Sized {
    /// True when the two values are equal. NULL is equal to nothing, but a
    /// row with NULL in the column passes, because the comparison does not
    /// jump on NULL. The columns of the internal tables are not NULL.
    fn is(self, other: impl Into<Operand>) -> Cond {
        Cond::Equal {
            lhs: self.into(),
            rhs: other.into(),
            collation: CollationSeq::for_internal_values(),
            null_fails: false,
        }
    }

    /// True when the value is equal to one of `values`.
    fn one_of(self, values: Vec<Val>) -> Cond {
        Cond::OneOf {
            operand: self.into(),
            values,
            collation: CollationSeq::for_internal_values(),
        }
    }
}

impl Compare for RowColumn {}
impl Compare for Val {}

/// A condition on the row that the scan is on.
pub enum Cond {
    Equal {
        lhs: Operand,
        rhs: Operand,
        collation: CollationSeq,
        /// The comparison jumps on NULL, so a row with NULL fails.
        null_fails: bool,
    },
    OneOf {
        operand: Operand,
        values: Vec<Val>,
        collation: CollationSeq,
    },
    /// Each condition, tested in order.
    All(Vec<Cond>),
}

impl Cond {
    /// Compares text without regard to case. Use for the names in the
    /// internal tables, which keep the case that the statement gave them.
    pub fn ignoring_case(self) -> Self {
        match self {
            Cond::Equal {
                lhs,
                rhs,
                null_fails,
                ..
            } => Cond::Equal {
                lhs,
                rhs,
                collation: CollationSeq::NOCASE,
                null_fails,
            },
            Cond::OneOf {
                operand, values, ..
            } => Cond::OneOf {
                operand,
                values,
                collation: CollationSeq::NOCASE,
            },
            Cond::All(_) => panic!("ignoring_case applies to one comparison"),
        }
    }

    /// Makes a row with NULL in the column fail the comparison. Use for a
    /// table whose column can be NULL, such as `sqlite_sequence`.
    pub fn failing_on_null(self) -> Self {
        match self {
            Cond::Equal {
                lhs,
                rhs,
                collation,
                ..
            } => Cond::Equal {
                lhs,
                rhs,
                collation,
                null_fails: true,
            },
            _ => panic!("failing_on_null applies to one equality"),
        }
    }
}

impl BitAnd for Cond {
    type Output = Cond;

    fn bitand(self, rhs: Cond) -> Cond {
        let mut all = match self {
            Cond::All(all) => all,
            one => vec![one],
        };
        match rhs {
            Cond::All(more) => all.extend(more),
            one => all.push(one),
        }
        Cond::All(all)
    }
}

/// A scan of a plain table. See [`scan`].
pub struct Scan<'t> {
    table: &'t PlainTable,
    read_first: Vec<usize>,
    read_into: Option<Val>,
    filter: Option<Cond>,
    or_filter: Option<Cond>,
    first_only: bool,
}

impl<'t> Scan<'t> {
    /// Reads these columns at the start of each row, before the filter
    /// tests them, each into a register of its own.
    pub fn read<const N: usize>(mut self, columns: [RowColumn; N]) -> Self {
        turso_assert!(
            self.read_into.is_none(),
            "a scan reads columns first or into one register, not both"
        );
        self.read_first = columns.iter().map(|column| column.0).collect();
        self
    }

    /// Reads each column that the filter tests into `register`, directly
    /// before its comparison.
    ///
    /// FIXME(ops-parity): DROP INDEX and the delete of the rows of a
    /// dropped table read into one register. Registers of their own give
    /// the same result.
    pub fn reading_into(mut self, register: Val) -> Self {
        turso_assert!(
            self.read_first.is_empty(),
            "a scan reads columns first or into one register, not both"
        );
        self.read_into = Some(register);
        self
    }

    /// Keeps the rows for which `cond` is true.
    pub fn filter(mut self, cond: Cond) -> Self {
        self.filter = Some(match self.filter.take() {
            None => cond,
            Some(earlier) => earlier & cond,
        });
        self
    }

    /// Also runs the action for a row that fails the filter and for which
    /// `cond` is true. The action has instructions of its own for these
    /// rows. Only after [`Scan::read`], which reads the columns once for
    /// both conditions.
    ///
    /// FIXME(ops-parity): DROP VIEW of a materialized view deletes the rows
    /// of a state table and of its index in one scan. One filter with both
    /// conditions gives the same result.
    pub fn or_filter(mut self, cond: Cond) -> Self {
        self.or_filter = Some(cond);
        self
    }

    /// Stops after the first row that the action runs for.
    pub fn first(mut self) -> Self {
        self.first_only = true;
        self
    }

    /// Deletes each row that the filter keeps. `changes()` counts each row.
    pub fn delete(self) -> DeleteEach<'t, 'static, 'static, 'static> {
        DeleteEach {
            scan: self,
            rowid: RowidRead::No,
            once_marker: false,
            capture: None,
        }
    }
}

/// Where a [`DeleteEach`] reads the rowid of the row that it deletes.
enum RowidRead {
    No,
    New,
    Into(Val),
}

/// The capture of the deletes of a [`DeleteEach`].
struct CapturedDeletes<'c, 'r, 's> {
    capture: &'c Capture<'r, 's>,
    only_if: Option<Cond>,
}

/// Deletes each row that a scan keeps. See [`Scan::delete`].
pub struct DeleteEach<'t, 'c, 'r, 's> {
    scan: Scan<'t>,
    rowid: RowidRead,
    once_marker: bool,
    capture: Option<CapturedDeletes<'c, 'r, 's>>,
}

impl<'t, 'c, 'r, 's> DeleteEach<'t, 'c, 'r, 's> {
    /// Reads the rowid of each row before the delete, into a new register.
    /// A capture reads it.
    ///
    /// FIXME(ops-parity): the delete of the rows of a dropped table reads
    /// the rowid also when it captures nothing, and then nothing reads it.
    pub fn reading_rowid(mut self) -> Self {
        if matches!(self.rowid, RowidRead::No) {
            self.rowid = RowidRead::New;
        }
        self
    }

    /// Reads the rowid of each row before the delete, into `rowid`.
    ///
    /// FIXME(ops-parity): DROP VIEW reads the rowid, and nothing reads it.
    pub fn reading_rowid_into(mut self, rowid: Val) -> Self {
        self.rowid = RowidRead::Into(rowid);
        self
    }

    /// Writes a row to the capture table for each delete, when `capture` is
    /// `Some`, with the deleted row as its image when the connection
    /// captures that. After the scan, writes the commit row of a statement
    /// in autocommit mode.
    pub fn captured<'c2, 'r2, 's2>(
        self,
        capture: Option<&'c2 Capture<'r2, 's2>>,
    ) -> DeleteEach<'t, 'c2, 'r2, 's2> {
        self.captured_where(capture, None)
    }

    /// As [`DeleteEach::captured`], but captures only the rows for which
    /// `only_if` is true.
    pub fn captured_where<'c2, 'r2, 's2>(
        self,
        capture: Option<&'c2 Capture<'r2, 's2>>,
        only_if: Option<Cond>,
    ) -> DeleteEach<'t, 'c2, 'r2, 's2> {
        let rowid = match (&capture, self.rowid) {
            // A capture reads the rowid.
            (Some(_), RowidRead::No) => RowidRead::New,
            (_, rowid) => rowid,
        };
        DeleteEach {
            scan: self.scan,
            rowid,
            once_marker: self.once_marker,
            capture: capture.map(|capture| CapturedDeletes { capture, only_if }),
        }
    }

    /// Reads the rowid of each row before the delete, into a new register,
    /// and then emits a `Once` that jumps to the next instruction.
    ///
    /// FIXME(ops-parity): DROP INDEX has both, and nothing needs them.
    pub fn with_rowid_and_once_marker(mut self) -> Self {
        if matches!(self.rowid, RowidRead::No) {
            self.rowid = RowidRead::New;
        }
        self.once_marker = true;
        self
    }
}

impl Operation for DeleteEach<'_, '_, '_, '_> {
    type Output = Result<()>;

    fn lower(self, program: &mut ProgramBuilder) -> Result<()> {
        let scan = self.scan;
        let table = scan.table;
        let cursor = table.cursor();
        let rowid_reg = match self.rowid {
            RowidRead::No => None,
            RowidRead::New => Some(program.alloc_register()),
            RowidRead::Into(rowid) => Some(rowid.reg),
        };

        let loop_end = program.allocate_label();
        program.emit_insn(Insn::Rewind {
            cursor_id: cursor,
            pc_if_empty: loop_end,
        });
        let loop_start = program.allocate_label();
        program.preassign_label_to_next_insn(loop_start);
        let next = program.allocate_label();

        let mut reads = ColumnReads::start(program, cursor, &scan.read_first, scan.read_into);
        // A row that fails the filter goes to the second filter, when there
        // is one.
        let second_filter = scan.or_filter.as_ref().map(|_| program.allocate_label());
        if let Some(filter) = scan.filter {
            lower_jump_unless(program, &mut reads, filter, second_filter.unwrap_or(next));
        }

        if let Some(rowid_reg) = rowid_reg {
            program.emit_insn(Insn::RowId {
                cursor_id: cursor,
                dest: rowid_reg,
            });
        }
        if self.once_marker {
            let after = program.allocate_label();
            program.emit_insn(Insn::Once {
                target_pc_when_reentered: after,
            });
            program.preassign_label_to_next_insn(after);
        }
        let (capture, only_if) = match self.capture {
            Some(captured) => (Some(captured.capture), captured.only_if),
            None => (None, None),
        };
        if let Some(capture) = capture {
            let rowid_reg = rowid_reg.expect("a captured delete reads the rowid");
            lower_capture_of_delete(program, table, capture, only_if, rowid_reg)?;
        }
        program.emit_insn(Insn::Delete {
            cursor_id: cursor,
            table_name: table.name().to_string(),
            is_part_of_update: false,
        });
        if let (Some(or_filter), Some(second_filter)) = (scan.or_filter, second_filter) {
            turso_assert!(
                !scan.read_first.is_empty()
                    && !scan.first_only
                    && !self.once_marker
                    && capture.is_none(),
                "a second filter reads its columns first and has no other option"
            );
            program.emit_insn(Insn::Goto { target_pc: next });
            program.preassign_label_to_next_insn(second_filter);
            lower_jump_unless(program, &mut reads, or_filter, next);
            if let Some(rowid_reg) = rowid_reg {
                program.emit_insn(Insn::RowId {
                    cursor_id: cursor,
                    dest: rowid_reg,
                });
            }
            program.emit_insn(Insn::Delete {
                cursor_id: cursor,
                table_name: table.name().to_string(),
                is_part_of_update: false,
            });
        }
        let done = scan.first_only.then(|| {
            let done = program.allocate_label();
            program.emit_insn(Insn::Goto { target_pc: done });
            done
        });

        program.preassign_label_to_next_insn(next);
        program.emit_insn(Insn::Next {
            cursor_id: cursor,
            pc_if_next: loop_start,
            fullscan: false,
            is_index: false,
        });
        program.preassign_label_to_next_insn(loop_end);
        if let Some(done) = done {
            program.preassign_label_to_next_insn(done);
        }

        if let Some(capture) = capture {
            emit_cdc_autocommit_commit(program, capture.resolver(), Some(capture.cursor()))?;
        }
        Ok(())
    }
}

/// Where the lowering reads the columns that conditions test.
struct ColumnReads {
    cursor: usize,
    /// The columns that [`Scan::read`] read at the start of the row, with
    /// their registers.
    read_first: Vec<(usize, usize)>,
    read_into: Option<usize>,
}

impl ColumnReads {
    fn start(
        program: &mut ProgramBuilder,
        cursor: usize,
        read_first: &[usize],
        read_into: Option<Val>,
    ) -> Self {
        let first_reg = program.alloc_registers(read_first.len());
        let read_first: Vec<(usize, usize)> = read_first
            .iter()
            .enumerate()
            .map(|(offset, &column)| (column, first_reg + offset))
            .collect();
        for &(column, reg) in &read_first {
            program.emit_column_or_rowid(cursor, column, reg);
        }
        Self {
            cursor,
            read_first,
            read_into: read_into.map(|register| register.reg),
        }
    }

    /// The register that holds `column` for a comparison that comes next.
    fn column(&mut self, program: &mut ProgramBuilder, column: RowColumn) -> usize {
        if let Some(&(_, reg)) = self.read_first.iter().find(|(read, _)| *read == column.0) {
            return reg;
        }
        let reg = self.read_into.unwrap_or_else(|| program.alloc_register());
        program.emit_column_or_rowid(self.cursor, column.0, reg);
        reg
    }
}

/// Emits the tests of `cond`. The program goes to `otherwise` when `cond`
/// is false.
fn lower_jump_unless(
    program: &mut ProgramBuilder,
    reads: &mut ColumnReads,
    cond: Cond,
    otherwise: BranchOffset,
) {
    match cond {
        Cond::All(conds) => {
            for cond in conds {
                lower_jump_unless(program, reads, cond, otherwise);
            }
        }
        Cond::Equal {
            lhs,
            rhs,
            collation,
            null_fails,
        } => {
            // The column is read before a value that the loop loads, on
            // either side of the comparison.
            let (lhs, rhs) = lower_operands(program, reads, lhs, rhs);
            program.emit_insn(Insn::Ne {
                lhs,
                rhs,
                target_pc: otherwise,
                flags: if null_fails {
                    CmpInsFlags::default().jump_if_null()
                } else {
                    CmpInsFlags::default()
                },
                collation,
            });
        }
        Cond::OneOf {
            operand,
            values,
            collation,
        } => {
            let reg = lower_operand(program, reads, operand);
            let passed = program.allocate_label();
            for value in values {
                program.emit_insn(Insn::Eq {
                    lhs: reg,
                    rhs: value.reg,
                    target_pc: passed,
                    flags: CmpInsFlags::default(),
                    collation: collation.clone(),
                });
            }
            program.emit_insn(Insn::Goto {
                target_pc: otherwise,
            });
            program.preassign_label_to_next_insn(passed);
        }
    }
}

/// Puts both sides of a comparison in registers: a column first, then a
/// value that the loop loads.
fn lower_operands(
    program: &mut ProgramBuilder,
    reads: &mut ColumnReads,
    lhs: Operand,
    rhs: Operand,
) -> (usize, usize) {
    if matches!(rhs, Operand::RowColumn(_)) && !matches!(lhs, Operand::RowColumn(_)) {
        let rhs = lower_operand(program, reads, rhs);
        let lhs = lower_operand(program, reads, lhs);
        (lhs, rhs)
    } else {
        let lhs = lower_operand(program, reads, lhs);
        let rhs = lower_operand(program, reads, rhs);
        (lhs, rhs)
    }
}

fn lower_operand(program: &mut ProgramBuilder, reads: &mut ColumnReads, operand: Operand) -> usize {
    match operand {
        Operand::RowColumn(column) => reads.column(program, column),
        Operand::Val(value) => value.reg,
        Operand::LoadEachRow(value) => {
            turso_assert!(value.columns() == 1, "a comparison loads one value");
            let reg = program.alloc_register();
            value.lower(program, reg);
            reg
        }
    }
}

/// Writes the capture row of the delete of the row that the cursor is on.
fn lower_capture_of_delete(
    program: &mut ProgramBuilder,
    table: &PlainTable,
    capture: &Capture<'_, '_>,
    only_if: Option<Cond>,
    rowid_reg: usize,
) -> Result<()> {
    let cursor = table.cursor();
    let skip = only_if.map(|only_if| {
        let skip = program.allocate_label();
        // The condition reads its columns into registers of their own.
        let mut reads = ColumnReads {
            cursor,
            read_first: Vec::new(),
            read_into: None,
        };
        lower_jump_unless(program, &mut reads, only_if, skip);
        skip
    });
    let columns = table_of_cursor(program, cursor);
    let before_record_reg = emit_cdc_full_record(
        program,
        capture.resolver(),
        columns.columns(),
        cursor,
        rowid_reg,
    )?;
    emit_cdc_insns(
        program,
        capture.resolver(),
        OperationMode::DELETE,
        capture.cursor(),
        rowid_reg,
        before_record_reg,
        None,
        None,
        table.name(),
    )?;
    if let Some(skip) = skip {
        program.preassign_label_to_next_insn(skip);
    }
    Ok(())
}

/// The table that the cursor of a [`PlainTable`] is open on.
fn table_of_cursor(program: &ProgramBuilder, cursor: usize) -> Arc<BTreeTable> {
    match program.get_cursor_type(cursor) {
        Some(CursorType::BTreeTable(table)) => Arc::clone(table),
        _ => panic!("the cursor of a plain table is a cursor of a B-tree table"),
    }
}
