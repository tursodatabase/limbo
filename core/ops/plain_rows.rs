//! Rows of an internal table, written through one cursor with no index.
//!
//! For `sqlite_schema`, which has no index, and for the tables that DDL
//! writes in the same way: `sqlite_sequence`, the types table and the
//! namespaces table. The operations of [`super::table_rows`] are for a
//! table whose indexes the lowering maintains. The operations of this file
//! write only the row.
//!
//! The operations are:
//! - [`OpenPlainTable`], which opens a cursor and returns the
//!   [`PlainTable`] that the others take. [`PlainTable::over`] returns one
//!   for a cursor that is open;
//! - [`OpenCapture`], which returns the [`Capture`] that a write sends its
//!   change data capture rows to;
//! - [`AddRow`], a new row;
//! - [`DeleteRowWithRowid`], the delete of the row with a known rowid;
//! - [`UpdateRows`], a scan that stores new values in columns of the rows
//!   that pass its test;
//! - [`RewriteRowsWith`], a scan that stores, for each row, the row that a
//!   function makes of it.
//!
//! To delete the rows that match a condition, use [`super::scan::scan`].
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
            emit_cdc_autocommit_commit, emit_cdc_insns, prepare_cdc_if_necessary, OperationMode,
            Resolver,
        },
        insert::autoincrement_bookkeeping_insert_flags,
    },
    turso_assert_eq,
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

/// The test that the column at position `column` is equal to `to`.
pub struct Equal {
    pub column: usize,
    pub to: Val,
    pub null: NullColumn,
    /// A second value that the column passes the test with: the other
    /// spelling of a name. See [`Equal::or_spelling`].
    pub or_spelling: Option<Val>,
}

impl Equal {
    /// The column at position `column` is equal to `to`, under the
    /// comparison for internal values. A row with NULL in the column passes
    /// ([`NullColumn::Passes`]).
    pub fn new(column: usize, to: Val) -> Self {
        Self {
            column,
            to,
            null: NullColumn::Passes,
            or_spelling: None,
        }
    }
}

impl Equal {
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
    let (lhs, rhs) = (column_reg, equal.to.reg);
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
        collation: CollationSeq::for_internal_values(),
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

    /// The name of the table, for the change counts of the connection.
    pub(super) fn name(&self) -> &str {
        &self.name
    }
}

impl<'r, 's> Capture<'r, 's> {
    pub(super) fn resolver(&self) -> &'r Resolver<'s> {
        self.resolver
    }

    pub(super) fn cursor(&self) -> usize {
        self.cursor
    }
}
