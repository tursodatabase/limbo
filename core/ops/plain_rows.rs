//! Rows of an internal table, written through one cursor with no index.
//!
//! For `sqlite_schema`, which has no index, and for the tables that DDL
//! writes in the same way: `sqlite_sequence`, the types table and the
//! namespaces table. The operations of [`super::table_rows`] are for a
//! table whose indexes the lowering maintains. The operations of this file
//! write only the row.
//!
//! The operations are:
//! - [`OpenPlainTable`], which opens a cursor and gives the [`PlainTable`]
//!   that the others take. [`PlainTable::over`] gives one for a cursor that
//!   is open;
//! - [`OpenCapture`], which gives the [`Capture`] that an [`AddRow`] or a
//!   [`DeleteRows`] writes its change data capture rows to;
//! - [`AddRow`], a new row;
//! - [`DeleteRows`], a scan that deletes the rows that pass its tests;
//! - [`DeleteRowWithRowid`], the delete of the row with a known rowid;
//! - [`UpdateRows`], a scan that stores new values in columns of the rows
//!   that pass its test;
//! - [`RewriteRowsWith`], a scan that stores, for each row, the row that a
//!   function makes of it.
//!
//! The sites that are moved onto these operations emit the same bytecode as
//! before. The loops of the sites were written by hand, one by one, and
//! differ in details that have no purpose. Each such detail is an option
//! with a name here, and the doc comment of the option says which sites use
//! it. The paths in these comments are relative to `core/translate/`.
//!
//! A value that a test or an update needs is a [`Val`] that the site makes
//! first, with [`super::NewVal`] or [`super::NewConstant`]. So the site
//! decides the order of these values and whether the program sets them once.

use std::sync::Arc;

pub use super::row::Value;
pub use super::val::{OpenCursor, Val};
use super::Operation;
use crate::{
    error::SQLITE_CONSTRAINT_PRIMARYKEY,
    function::{AlterTableFunc, Func, FuncCtx},
    schema::BTreeTable,
    translate::{
        emitter::{
            emit_cdc_autocommit_commit, emit_cdc_full_record, emit_cdc_insns,
            prepare_cdc_if_necessary, OperationMode, Resolver,
        },
        insert::autoincrement_bookkeeping_insert_flags,
    },
    turso_assert, turso_assert_eq,
    vdbe::{
        builder::{CursorType, ProgramBuilder},
        insn::{to_u32, CmpInsFlags, InsertFlags, Insn, RegisterOrLiteral},
    },
    CaptureDataChangesExt, CollationSeq, Result, SQLITE_ERROR,
};

/// A table that is open for writing through one cursor.
pub struct PlainTable {
    cursor: usize,
    /// The name of the table, for the change counts of the connection.
    name: String,
}

impl PlainTable {
    /// The table with the name `name` that `cursor` is open on.
    pub fn over(cursor: OpenCursor, name: &str) -> Self {
        Self {
            cursor: cursor.cursor,
            name: name.to_string(),
        }
    }
}

/// Where the B-tree of a table starts.
pub enum Root {
    /// A page number that the schema has. Sites: the types table and the
    /// namespaces table when the database has them
    /// (`schema/sqlite_schema_rows.rs`), and `sqlite_sequence`
    /// (`schema/sqlite_schema_alter_rows.rs`, `schema/mod.rs`).
    Page(i64),
    /// The page of a B-tree that the statement made. Sites: the types table
    /// and the namespaces table when the statement creates them.
    Of(Val),
}

/// Opens `table` of database `db` for writing. The indexes of the table are
/// not opened, and no write through the [`PlainTable`] changes them.
pub struct OpenPlainTable {
    pub table: Arc<BTreeTable>,
    pub db: usize,
    pub root: Root,
}

impl Operation for OpenPlainTable {
    type Output = PlainTable;

    fn lower(self, program: &mut ProgramBuilder) -> PlainTable {
        let name = self.table.name.to_ascii_lowercase();
        let cursor = program.alloc_cursor_id(CursorType::BTreeTable(self.table));
        program.emit_insn(Insn::OpenWrite {
            cursor_id: cursor,
            root_page: match self.root {
                Root::Page(page) => RegisterOrLiteral::Literal(page),
                Root::Of(root) => RegisterOrLiteral::Register(root.reg),
            },
            db: self.db,
        });
        PlainTable { cursor, name }
    }
}

/// The table of change data capture, open for writing.
pub struct Capture<'r, 's> {
    resolver: &'r Resolver<'s>,
    cursor: usize,
}

/// Opens the table of change data capture, for a statement that changes
/// the table `changed_table` of database `db`.
///
/// Gives `None`, and emits nothing, when the connection captures no
/// changes, when `db` is the temp database, and when `changed_table` is a
/// table of the capture itself.
pub struct OpenCapture<'r, 's, 'n> {
    pub resolver: &'r Resolver<'s>,
    pub db: usize,
    pub changed_table: &'n str,
}

impl<'r, 's> Operation for OpenCapture<'r, 's, '_> {
    type Output = Result<Option<Capture<'r, 's>>>;

    fn lower(self, program: &mut ProgramBuilder) -> Self::Output {
        let opened = prepare_cdc_if_necessary(
            program,
            self.resolver.schema(),
            self.db,
            Some(self.changed_table),
        )?;
        Ok(opened.map(|(cursor, _)| Capture {
            resolver: self.resolver,
            cursor,
        }))
    }
}

/// The rowid of a row that an [`AddRow`] adds.
pub enum NewRowid {
    /// A new rowid, larger than each rowid of the table. Sites: each new
    /// row of `sqlite_schema`, and the row of a new type
    /// (`schema/sqlite_schema_rows.rs`).
    Largest,
    /// This rowid. The statement halts with `taken`, and the code of a
    /// primary key constraint, when the table has a row with it. Sites: the
    /// row of a namespace (`schema/sqlite_schema_rows.rs`), whose rowid is
    /// the id of the namespace.
    Unused { rowid: i64, taken: String },
}

/// The table name that an insert reports to the connection.
pub enum ReportedAs {
    /// The name of the table that gets the row. Sites: the rows of the
    /// types table and the namespaces table, and [`UpdateRows`].
    TheTable,
    /// Another text. The table that gets the row is `sqlite_schema`. Sites:
    /// a new row of `sqlite_schema` reports the `tbl_name` of the row
    /// (`emit_schema_entry` in `schema/sqlite_schema_rows.rs`), and
    /// [`RewriteRowsWith`] reports the table that the statement alters, as
    /// the statement spells it (`schema/sqlite_schema_alter_rows.rs`).
    Text(String),
}

/// Adds a row.
///
/// `changes()` counts the row, and `last_insert_rowid()` sees it.
pub struct AddRow<'t, 'c, 'r, 's> {
    pub table: &'t PlainTable,
    pub rowid: NewRowid,
    /// One value for each column, in table order. The record stores NULL
    /// for a column that is the rowid, so the site gives [`Value::Null`]
    /// there.
    pub values: Vec<Value>,
    pub reported_as: ReportedAs,
    /// Writes the row to the capture table too, with the record of the row
    /// as its image, and then the commit row of a statement in autocommit
    /// mode. Sites: the row of a new table, of a new index with SQL text,
    /// and of a new virtual table (`schema/sqlite_schema_rows.rs`), and the
    /// row of `sqlite_sequence` when CREATE TABLE creates it
    /// (`schema/mod.rs`). The rows of automatic indexes, views, triggers
    /// and sequences are not captured.
    pub capture: Option<&'c Capture<'r, 's>>,
}

impl Operation for AddRow<'_, '_, '_, '_> {
    type Output = Result<()>;

    fn lower(self, program: &mut ProgramBuilder) -> Result<()> {
        let table = self.table;
        let rowid_reg = program.alloc_register();
        match self.rowid {
            NewRowid::Largest => program.emit_insn(Insn::NewRowid {
                cursor: table.cursor,
                rowid_reg,
                prev_largest_reg: 0,
            }),
            NewRowid::Unused { rowid, taken } => {
                program.emit_insn(Insn::Integer {
                    dest: rowid_reg,
                    value: rowid,
                });
                let unused = program.allocate_label();
                program.emit_insn(Insn::NotExists {
                    cursor: table.cursor,
                    rowid_reg,
                    target_pc: unused,
                });
                program.emit_insn(Insn::Halt {
                    constraint_info: None,
                    err_code: SQLITE_CONSTRAINT_PRIMARYKEY,
                    description: taken,
                    on_error: None,
                    description_reg: None,
                });
                program.preassign_label_to_next_insn(unused);
            }
        }

        let column_count = self.values.len();
        let first_column_reg = program.alloc_registers(column_count);
        for (column, value) in self.values.into_iter().enumerate() {
            turso_assert_eq!(value.columns(), 1, "a column takes a value of one column");
            value.lower(program, first_column_reg + column);
        }
        let record_reg = program.alloc_register();
        program.emit_insn(Insn::MakeRecord {
            start_reg: to_u32(first_column_reg),
            count: to_u32(column_count),
            dest_reg: to_u32(record_reg),
            index_name: None,
            affinity_str: None,
        });
        program.emit_insn(Insn::Insert {
            cursor: table.cursor,
            key_reg: rowid_reg,
            record_reg,
            flag: InsertFlags::new(),
            table_name: match self.reported_as {
                ReportedAs::TheTable => table.name.clone(),
                ReportedAs::Text(text) => text,
            },
        });

        if let Some(capture) = self.capture {
            let after_record_reg = program
                .capture_data_changes_info()
                .has_after()
                .then_some(record_reg);
            emit_cdc_insns(
                program,
                capture.resolver,
                OperationMode::INSERT,
                capture.cursor,
                rowid_reg,
                None,
                after_record_reg,
                None,
                &table.name,
            )?;
            emit_cdc_autocommit_commit(program, capture.resolver, Some(capture.cursor))?;
        }
        Ok(())
    }
}

/// A test of one column of the row that a scan is on.
pub enum Test {
    /// The column is equal to a value.
    Equal(Equal),
    /// The column at position `column` is equal to one of `values`,
    /// without regard to case, because the name column keeps the case that
    /// the statement gave the name. NULL is equal to nothing. Only
    /// the last test of a [`DeleteRows`] can be of this kind. Sites: the
    /// triggers of the temp database on a dropped table
    /// (`schema/sqlite_schema_rows.rs`).
    EqualToOneOf { column: usize, values: Vec<Val> },
}

/// The test that the column at position `column` is equal to `to`.
pub struct Equal {
    pub column: usize,
    pub to: Operand,
    pub collation: CollationSeq,
    pub operands: OperandOrder,
    pub null: NullColumn,
    /// A second value that the column passes the test with: the other
    /// spelling of a name. See [`Equal::or_spelling`].
    pub or_spelling: Option<Val>,
}

impl Test {
    /// The column at position `column` is equal to `to`, in the form that
    /// most sites use: the comparison for internal values, the column as
    /// the left operand, and [`NullColumn::Passes`].
    pub fn equal(column: usize, to: impl Into<Operand>) -> Equal {
        Equal {
            column,
            to: to.into(),
            collation: CollationSeq::for_internal_values(),
            operands: OperandOrder::ColumnFirst,
            null: NullColumn::Passes,
            or_spelling: None,
        }
    }
}

impl Equal {
    /// Compares without regard to case. Sites: the name of a dropped
    /// index, view or trigger and the `tbl_name` of the rows of a dropped
    /// table (`schema/sqlite_schema_rows.rs`), and the name of the row of a
    /// dropped table in `sqlite_sequence` (`schema/mod.rs`). The other
    /// sites compare names with the comparison for internal values.
    pub fn without_case(mut self) -> Self {
        self.collation = CollationSeq::NOCASE;
        self
    }

    /// See [`OperandOrder::ValueFirst`].
    pub fn value_first(mut self) -> Self {
        self.operands = OperandOrder::ValueFirst;
        self
    }

    /// See [`NullColumn::Fails`].
    pub fn null_fails(mut self) -> Self {
        self.null = NullColumn::Fails;
        self
    }

    /// The row passes also when the column is equal to `spelling`, which
    /// the test compares first. A row of `sqlite_sequence` names a table
    /// as CREATE TABLE wrote it, or with the normalized name that older
    /// Turso versions wrote. `None` when the two spellings are the same.
    /// Sites: the rename of the row of a table in `sqlite_sequence`
    /// (`schema/sqlite_schema_alter_rows.rs`).
    pub fn or_spelling(mut self, spelling: Option<Val>) -> Self {
        self.or_spelling = spelling;
        self
    }
}

impl From<Equal> for Test {
    fn from(equal: Equal) -> Self {
        Self::Equal(equal)
    }
}

/// The value that a test compares a column with.
pub enum Operand {
    /// A value that the site made before the scan.
    Is(Val),
    /// A value that the loop sets again for each row, in a new register,
    /// directly before the comparison. Sites: DROP TRIGGER
    /// (`schema/sqlite_schema_rows.rs`).
    SetForEachRow(Value),
}

impl From<Val> for Operand {
    fn from(value: Val) -> Self {
        Self::Is(value)
    }
}

/// Which operand of the comparison is the column. The result is the same.
pub enum OperandOrder {
    /// The column is the left operand. Sites: all but one.
    ColumnFirst,
    /// The value is the left operand. Sites: DROP INDEX
    /// (`schema/sqlite_schema_rows.rs`).
    ValueFirst,
}

/// What a test gives for a row whose column is NULL.
pub enum NullColumn {
    /// The row passes the test: the comparison instruction does not jump on
    /// NULL. The columns of these tests are not NULL in a correct database.
    /// Sites: each test of `sqlite_schema`, of the types table, and of the
    /// rename of the backing table of a sequence.
    Passes,
    /// The row fails the test. Sites: the tests of `sqlite_sequence`
    /// (`schema/sqlite_schema_alter_rows.rs`, `schema/mod.rs`).
    Fails,
}

/// Where a scan reads the columns of its tests.
pub enum Reads {
    /// Each column in a register of its own, all before the first
    /// comparison. The registers follow each other. Sites: DROP SEQUENCE,
    /// DROP VIEW and DROP TRIGGER (`schema/sqlite_schema_rows.rs`), and the
    /// rows of the state tables of a materialized view (`view.rs`).
    AllBeforeTheTests,
    /// Each column in a register of its own, directly before its
    /// comparison. Sites: the triggers of the temp database on a dropped
    /// table, and DROP TYPE (`schema/sqlite_schema_rows.rs`). The row of a
    /// dropped table in `sqlite_sequence` (`schema/mod.rs`).
    EachBeforeItsTest,
    /// One new register for the columns of all tests, read directly before
    /// each comparison. Sites: DROP INDEX (`schema/sqlite_schema_rows.rs`).
    OneRegister,
    /// As [`Reads::OneRegister`], in a register that the site gives. Sites:
    /// the rows of a dropped table (`schema/sqlite_schema_rows.rs`), which
    /// read into the second scratch register of DROP TABLE.
    Into(Val),
}

/// Whether a scan reads the rowid of a row that it deletes.
pub enum RowidRead {
    /// No. Sites: DROP SEQUENCE, DROP TRIGGER, DROP TYPE, the triggers of
    /// the temp database on a dropped table, and the row of a dropped table
    /// in `sqlite_sequence` (`schema/mod.rs`).
    No,
    /// Into a new register. Sites: DROP INDEX and the rows of a dropped
    /// table (`schema/sqlite_schema_rows.rs`), which capture the row.
    New,
    /// Into a register that the site gives. Nothing reads it. Sites: DROP
    /// VIEW, for the row of the view (`schema/sqlite_schema_rows.rs`) and
    /// for the rows of the state tables of a materialized view (`view.rs`),
    /// with the rowid register of the statement.
    Into(Val),
}

/// An instruction with no effect that a site has after it read the rowid.
pub enum Filler {
    None,
    /// A `Once` whose target is the next instruction. Sites: DROP INDEX
    /// (`schema/sqlite_schema_rows.rs`).
    Once,
}

/// When a scan stops.
pub enum Stop {
    /// After the last row. Sites: all but one.
    AtTheEnd,
    /// After the first row that it deletes. Sites: DROP TRIGGER
    /// (`schema/sqlite_schema_rows.rs`).
    AfterTheFirstDelete,
}

/// The capture of the rows that a [`DeleteRows`] deletes: a row of the
/// capture table for each, with the deleted row as its image when the
/// connection captures that, and the commit row of a statement in
/// autocommit mode after the scan. The scan must read the rowid.
///
/// Sites: DROP INDEX and the rows of a dropped table
/// (`schema/sqlite_schema_rows.rs`). The deletes of views, triggers,
/// sequences and types are not captured.
pub struct CaptureDeletes<'c, 'r, 's> {
    pub capture: &'c Capture<'r, 's>,
    /// Captures only a row whose column at this position is equal to this
    /// value. The scan reads the column into a new register. Sites: the
    /// rows of a dropped table, which capture the row of the table and not
    /// the rows of its indexes and triggers.
    pub only_if: Option<(usize, Val)>,
}

/// Visits each row of the table in rowid order and deletes the rows that
/// pass each test. A scan with no test deletes each row.
///
/// `changes()` counts each row.
pub struct DeleteRows<'t, 'c, 'r, 's> {
    pub table: &'t PlainTable,
    /// In the order of the comparisons.
    pub tests: Vec<Test>,
    /// A second list of tests, of the same columns in the same order. The
    /// scan deletes a row that fails `tests` and passes each of these, with
    /// instructions of its own. Only with [`Reads::AllBeforeTheTests`],
    /// [`Filler::None`], [`Stop::AtTheEnd`] and no capture. Sites: DROP VIEW
    /// of a materialized view (`view.rs`), which deletes the row of a state
    /// table and the row of the index of that table in one scan.
    pub or_tests: Option<Vec<Equal>>,
    pub reads: Reads,
    pub rowid: RowidRead,
    pub filler: Filler,
    pub stop: Stop,
    pub capture: Option<CaptureDeletes<'c, 'r, 's>>,
}

impl Operation for DeleteRows<'_, '_, '_, '_> {
    type Output = Result<()>;

    fn lower(self, program: &mut ProgramBuilder) -> Result<()> {
        let table = self.table;
        let rowid_reg = match self.rowid {
            RowidRead::No => None,
            RowidRead::New => Some(program.alloc_register()),
            RowidRead::Into(rowid) => Some(rowid.reg),
        };

        let loop_end = program.allocate_label();
        program.emit_insn(Insn::Rewind {
            cursor_id: table.cursor,
            pc_if_empty: loop_end,
        });
        let loop_start = program.allocate_label();
        program.preassign_label_to_next_insn(loop_start);
        let next = program.allocate_label();

        // A row that fails the first list of tests goes to the second list,
        // when there is one.
        let second_tests = self.or_tests.as_ref().map(|_| program.allocate_label());
        let column_regs = lower_tests(
            program,
            table,
            self.tests,
            self.reads,
            second_tests.unwrap_or(next),
        );

        if let Some(rowid_reg) = rowid_reg {
            program.emit_insn(Insn::RowId {
                cursor_id: table.cursor,
                dest: rowid_reg,
            });
        }
        match self.filler {
            Filler::None => {}
            Filler::Once => {
                let after = program.allocate_label();
                program.emit_insn(Insn::Once {
                    target_pc_when_reentered: after,
                });
                program.preassign_label_to_next_insn(after);
            }
        }
        if let Some(capture) = &self.capture {
            turso_assert!(rowid_reg.is_some(), "a captured delete reads the rowid");
            if let Some(rowid_reg) = rowid_reg {
                lower_capture_of_delete(program, table, capture, rowid_reg)?;
            }
        }
        program.emit_insn(Insn::Delete {
            cursor_id: table.cursor,
            table_name: table.name.clone(),
            is_part_of_update: false,
        });
        if let (Some(or_tests), Some(second_tests)) = (self.or_tests, second_tests) {
            turso_assert!(
                matches!(self.filler, Filler::None)
                    && matches!(self.stop, Stop::AtTheEnd)
                    && self.capture.is_none(),
                "no site has a second list of tests with these options"
            );
            turso_assert_eq!(
                or_tests.len(),
                column_regs.len(),
                "the second list tests the columns of the first list"
            );
            program.emit_insn(Insn::Goto { target_pc: next });
            program.preassign_label_to_next_insn(second_tests);
            for (equal, (column, column_reg)) in or_tests.into_iter().zip(column_regs) {
                turso_assert_eq!(
                    equal.column,
                    column,
                    "the second list tests the columns of the first list"
                );
                lower_equal(program, equal, column_reg, next);
            }
            if let Some(rowid_reg) = rowid_reg {
                program.emit_insn(Insn::RowId {
                    cursor_id: table.cursor,
                    dest: rowid_reg,
                });
            }
            program.emit_insn(Insn::Delete {
                cursor_id: table.cursor,
                table_name: table.name.clone(),
                is_part_of_update: false,
            });
        }
        let done = match self.stop {
            Stop::AtTheEnd => None,
            Stop::AfterTheFirstDelete => {
                let done = program.allocate_label();
                program.emit_insn(Insn::Goto { target_pc: done });
                Some(done)
            }
        };

        program.preassign_label_to_next_insn(next);
        program.emit_insn(Insn::Next {
            cursor_id: table.cursor,
            pc_if_next: loop_start,
            fullscan: false,
            is_index: false,
        });
        program.preassign_label_to_next_insn(loop_end);
        if let Some(done) = done {
            program.preassign_label_to_next_insn(done);
        }

        if let Some(capture) = self.capture {
            let capture = capture.capture;
            emit_cdc_autocommit_commit(program, capture.resolver, Some(capture.cursor))?;
        }
        Ok(())
    }
}

/// Emits the tests of the row that the cursor is on. A row that fails a
/// test goes to `next`.
///
/// Gives the column of each test and its register, when the columns are
/// read before the first comparison. Gives no column for the other ways to
/// read: a register can then have another column when the tests end.
fn lower_tests(
    program: &mut ProgramBuilder,
    table: &PlainTable,
    tests: Vec<Test>,
    reads: Reads,
    next: crate::vdbe::BranchOffset,
) -> Vec<(usize, usize)> {
    let test_count = tests.len();
    let column_of = |test: &Test| match test {
        Test::Equal(equal) => equal.column,
        Test::EqualToOneOf { column, .. } => *column,
    };
    // The register of the column of each test, when the columns are read
    // before the first comparison.
    let read_before: Option<usize> = match reads {
        Reads::AllBeforeTheTests => {
            let first_reg = program.alloc_registers(test_count);
            for (position, test) in tests.iter().enumerate() {
                program.emit_column_or_rowid(table.cursor, column_of(test), first_reg + position);
            }
            Some(first_reg)
        }
        Reads::EachBeforeItsTest | Reads::OneRegister | Reads::Into(_) => None,
    };
    let shared_reg = match reads {
        Reads::OneRegister => Some(program.alloc_register()),
        Reads::Into(into) => Some(into.reg),
        Reads::AllBeforeTheTests | Reads::EachBeforeItsTest => None,
    };

    let column_regs: Vec<(usize, usize)> = match read_before {
        Some(first_reg) => tests
            .iter()
            .enumerate()
            .map(|(position, test)| (column_of(test), first_reg + position))
            .collect(),
        None => Vec::new(),
    };
    for (position, test) in tests.into_iter().enumerate() {
        let column_reg = match (read_before, shared_reg) {
            (Some(first_reg), _) => first_reg + position,
            (None, shared_reg) => {
                let reg = shared_reg.unwrap_or_else(|| program.alloc_register());
                program.emit_column_or_rowid(table.cursor, column_of(&test), reg);
                reg
            }
        };
        match test {
            Test::Equal(equal) => lower_equal(program, equal, column_reg, next),
            Test::EqualToOneOf { values, .. } => {
                turso_assert_eq!(
                    position + 1,
                    test_count,
                    "a test against a list of values is the last test"
                );
                let passed = program.allocate_label();
                for value in values {
                    program.emit_insn(Insn::Eq {
                        lhs: column_reg,
                        rhs: value.reg,
                        target_pc: passed,
                        flags: CmpInsFlags::default(),
                        collation: CollationSeq::NOCASE,
                    });
                }
                program.emit_insn(Insn::Goto { target_pc: next });
                program.preassign_label_to_next_insn(passed);
            }
        }
    }
    column_regs
}

/// Writes the capture row of the delete of the row that the cursor is on.
fn lower_capture_of_delete(
    program: &mut ProgramBuilder,
    table: &PlainTable,
    capture_deletes: &CaptureDeletes<'_, '_, '_>,
    rowid_reg: usize,
) -> Result<()> {
    let capture = capture_deletes.capture;
    let skip = capture_deletes.only_if.map(|(column, value)| {
        let skip = program.allocate_label();
        let column_reg = program.alloc_register();
        program.emit_column_or_rowid(table.cursor, column, column_reg);
        program.emit_insn(Insn::Ne {
            lhs: column_reg,
            rhs: value.reg,
            target_pc: skip,
            flags: CmpInsFlags::default(),
            collation: CollationSeq::for_internal_values(),
        });
        skip
    });
    let columns = table_of_cursor(program, table.cursor);
    let before_record_reg = emit_cdc_full_record(
        program,
        capture.resolver,
        columns.columns(),
        table.cursor,
        rowid_reg,
    )?;
    emit_cdc_insns(
        program,
        capture.resolver,
        OperationMode::DELETE,
        capture.cursor,
        rowid_reg,
        before_record_reg,
        None,
        None,
        &table.name,
    )?;
    if let Some(skip) = skip {
        program.preassign_label_to_next_insn(skip);
    }
    Ok(())
}

/// Deletes the row with the rowid `rowid`. The statement halts with
/// `missing` when the table has no such row.
///
/// `changes()` counts the row.
///
/// Sites: DROP SCHEMA, for the row of the namespace
/// (`schema/sqlite_schema_rows.rs`).
pub struct DeleteRowWithRowid<'t> {
    pub table: &'t PlainTable,
    pub rowid: i64,
    pub missing: String,
}

impl Operation for DeleteRowWithRowid<'_> {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        let table = self.table;
        let rowid_reg = program.alloc_register();
        program.emit_insn(Insn::Integer {
            dest: rowid_reg,
            value: self.rowid,
        });
        let missing = program.allocate_label();
        let done = program.allocate_label();
        program.emit_insn(Insn::NotExists {
            cursor: table.cursor,
            rowid_reg,
            target_pc: missing,
        });
        program.emit_insn(Insn::Delete {
            cursor_id: table.cursor,
            table_name: table.name.clone(),
            is_part_of_update: false,
        });
        program.emit_insn(Insn::Goto { target_pc: done });
        program.preassign_label_to_next_insn(missing);
        program.emit_insn(Insn::Halt {
            constraint_info: None,
            err_code: SQLITE_ERROR,
            description: self.missing,
            on_error: None,
            description_reg: None,
        });
        program.preassign_label_to_next_insn(done);
    }
}

/// How a scan stores the new row over the old one.
pub enum OldRow {
    /// An `Insert` under the same rowid replaces it. For a database that
    /// does not use MVCC.
    Replaced,
    /// A `Delete` first, which ends the old version of the row. For a
    /// database that uses MVCC.
    DeletedFirst,
}

/// The value of a column of the row that an [`UpdateRows`] stores.
pub enum NewColumn {
    /// The value that the column has.
    Kept,
    /// A copy of this value.
    Is(Val),
}

/// Where an [`UpdateRows`] reads a column that keeps its value.
pub enum KeptColumns {
    /// Into its place in the new row, in the order of the columns. Sites:
    /// the rename of the backing table of a sequence
    /// (`schema/sqlite_schema_alter_rows.rs`).
    ReadIntoTheNewRow,
    /// Into a register of its own, before the new row is filled. The new
    /// row gets a copy. Sites: the rename of a table in `sqlite_sequence`
    /// (`schema/sqlite_schema_alter_rows.rs`).
    ReadThenCopied,
}

/// Whether the connection sees the write of an [`UpdateRows`].
pub enum UpdateCounts {
    /// `changes()` counts the row, and `last_insert_rowid()` sees it.
    /// Sites: the rename of the backing table of a sequence.
    Counted,
    /// Neither. Sites: the rename of a table in `sqlite_sequence`.
    Bookkeeping,
}

/// Visits each row of the table in rowid order. A row that passes `test`
/// gets the values of `columns`, under the same rowid.
pub struct UpdateRows<'t> {
    pub table: &'t PlainTable,
    /// The column of the test is read into a register of its own.
    pub test: Equal,
    /// One entry for each column, in table order.
    pub columns: Vec<NewColumn>,
    pub kept: KeptColumns,
    /// The affinities of the columns, for the record. Sites: the rename of
    /// a table in `sqlite_sequence` gives them. The rename of the backing
    /// table of a sequence gives `None`.
    pub affinities: Option<String>,
    pub old_row: OldRow,
    pub counts: UpdateCounts,
}

impl Operation for UpdateRows<'_> {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        let table = self.table;
        program.cursor_loop(table.cursor, |program, rowid_reg| {
            let next = program.allocate_label();
            let tested_reg = program.alloc_register();
            program.emit_column_or_rowid(table.cursor, self.test.column, tested_reg);
            lower_equal(program, self.test, tested_reg, next);

            let kept_regs: Vec<Option<usize>> = match self.kept {
                KeptColumns::ReadIntoTheNewRow => vec![None; self.columns.len()],
                KeptColumns::ReadThenCopied => self
                    .columns
                    .iter()
                    .enumerate()
                    .map(|(column, new_column)| match new_column {
                        NewColumn::Kept => {
                            let reg = program.alloc_register();
                            program.emit_column_or_rowid(table.cursor, column, reg);
                            Some(reg)
                        }
                        NewColumn::Is(_) => None,
                    })
                    .collect(),
            };
            let first_column_reg = program.alloc_registers(self.columns.len());
            for (column, new_column) in self.columns.iter().enumerate() {
                let dest = first_column_reg + column;
                let copied_reg = match new_column {
                    NewColumn::Is(value) => Some(value.reg),
                    NewColumn::Kept => kept_regs[column],
                };
                match copied_reg {
                    Some(src_reg) => program.emit_insn(Insn::Copy {
                        src_reg,
                        dst_reg: dest,
                        extra_amount: 0,
                    }),
                    None => program.emit_column_or_rowid(table.cursor, column, dest),
                }
            }
            lower_store_over_row(
                program,
                table,
                first_column_reg,
                self.columns.len(),
                self.affinities,
                rowid_reg,
                self.old_row,
                match self.counts {
                    UpdateCounts::Counted => InsertFlags::new(),
                    UpdateCounts::Bookkeeping => autoincrement_bookkeeping_insert_flags(),
                },
                table.name.clone(),
            );
            program.preassign_label_to_next_insn(next);
        });
    }
}

/// Visits each row of the table in rowid order and stores, under the same
/// rowid, the row that `func` makes of it. `func` gets the columns of the
/// row and then `arguments`, and gives as many columns as the row has.
///
/// The program sets the arguments once. `changes()` counts each row.
///
/// Sites: ALTER TABLE, for each row of `sqlite_schema`
/// (`schema/sqlite_schema_alter_rows.rs`).
pub struct RewriteRowsWith<'t> {
    pub table: &'t PlainTable,
    pub func: AlterTableFunc,
    pub arguments: Vec<String>,
    pub old_row: OldRow,
    pub reported_as: ReportedAs,
}

impl Operation for RewriteRowsWith<'_> {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        let table = self.table;
        let column_count = table_of_cursor(program, table.cursor).columns().len();
        program.cursor_loop(table.cursor, |program, rowid_reg| {
            // The function reads its arguments directly after the columns.
            let argument_count = self.arguments.len();
            let first_input_reg = program.alloc_registers(column_count + argument_count);
            for column in 0..column_count {
                program.emit_column_or_rowid(table.cursor, column, first_input_reg + column);
            }
            for (position, argument) in self.arguments.into_iter().enumerate() {
                program.emit_insn(Insn::String8 {
                    value: argument,
                    dest: first_input_reg + column_count + position,
                });
                program.mark_last_insn_constant();
            }

            let first_output_reg = program.alloc_registers(column_count);
            program.emit_insn(Insn::Function {
                constant_mask: 0,
                start_reg: to_u32(first_input_reg),
                dest: to_u32(first_output_reg),
                func: FuncCtx {
                    func: Func::AlterTable(self.func),
                    arg_count: column_count + argument_count,
                    collation: CollationSeq::BINARY,
                },
            });
            lower_store_over_row(
                program,
                table,
                first_output_reg,
                column_count,
                None,
                rowid_reg,
                self.old_row,
                InsertFlags::new(),
                match self.reported_as {
                    ReportedAs::TheTable => table.name.clone(),
                    ReportedAs::Text(text) => text,
                },
            );
        });
    }
}

/// Emits the comparison of the column in `column_reg`. A row that fails the
/// test goes to `next`.
fn lower_equal(
    program: &mut ProgramBuilder,
    equal: Equal,
    column_reg: usize,
    next: crate::vdbe::BranchOffset,
) {
    let value_reg = match equal.to {
        Operand::Is(value) => value.reg,
        Operand::SetForEachRow(value) => {
            turso_assert_eq!(value.columns(), 1, "a test compares one value");
            let reg = program.alloc_register();
            value.lower(program, reg);
            reg
        }
    };
    let (lhs, rhs) = match equal.operands {
        OperandOrder::ColumnFirst => (column_reg, value_reg),
        OperandOrder::ValueFirst => (value_reg, column_reg),
    };
    let other_spelling = equal.or_spelling.map(|spelling| {
        let passed = program.allocate_label();
        program.emit_insn(Insn::Eq {
            lhs: column_reg,
            rhs: spelling.reg,
            target_pc: passed,
            flags: CmpInsFlags::default(),
            collation: CollationSeq::for_internal_values(),
        });
        passed
    });
    program.emit_insn(Insn::Ne {
        lhs,
        rhs,
        target_pc: next,
        flags: match equal.null {
            NullColumn::Passes => CmpInsFlags::default(),
            NullColumn::Fails => CmpInsFlags::default().jump_if_null(),
        },
        collation: equal.collation,
    });
    if let Some(passed) = other_spelling {
        program.preassign_label_to_next_insn(passed);
    }
}

/// Stores the columns in the registers from `first_column_reg` over the row
/// that the cursor is on, whose rowid is in `rowid_reg`.
#[allow(clippy::too_many_arguments)]
fn lower_store_over_row(
    program: &mut ProgramBuilder,
    table: &PlainTable,
    first_column_reg: usize,
    column_count: usize,
    affinities: Option<String>,
    rowid_reg: usize,
    old_row: OldRow,
    flag: InsertFlags,
    reported_as: String,
) {
    let record_reg = program.alloc_register();
    program.emit_insn(Insn::MakeRecord {
        start_reg: to_u32(first_column_reg),
        count: to_u32(column_count),
        dest_reg: to_u32(record_reg),
        index_name: None,
        affinity_str: affinities,
    });
    match old_row {
        OldRow::Replaced => {}
        OldRow::DeletedFirst => program.emit_insn(Insn::Delete {
            cursor_id: table.cursor,
            table_name: table.name.clone(),
            is_part_of_update: true,
        }),
    }
    program.emit_insn(Insn::Insert {
        cursor: table.cursor,
        key_reg: rowid_reg,
        record_reg,
        flag,
        table_name: reported_as,
    });
}

/// The table that the cursor of a [`PlainTable`] is open on.
fn table_of_cursor(program: &ProgramBuilder, cursor: usize) -> Arc<BTreeTable> {
    match program.get_cursor_type(cursor) {
        Some(CursorType::BTreeTable(table)) => Arc::clone(table),
        _ => panic!("the cursor of a plain table is a cursor of a B-tree table"),
    }
}

impl PlainTable {
    /// The cursor of the table, for the lowering of an operation in another
    /// file of this folder.
    pub(super) fn cursor(&self) -> usize {
        self.cursor
    }
}
