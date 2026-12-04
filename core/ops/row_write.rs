//! The parts of a statement that writes rows of a user table: INSERT,
//! UPDATE, DELETE and the DO UPDATE of an UPSERT.
//!
//! These statements are not operations yet. They keep the row image, the
//! index keys and their labels in registers and labels that hand-written
//! code owns. The operations of this file are the parts that the statements
//! have in common. A register comes in through a seam of `val.rs`
//! ([`Val::seam_from_register`], [`Vals::seam_from_registers`]), a row
//! image through [`RowImage::seam_from_registers`], and a label through
//! [`Target::seam_from_label`].
//!
//! The statements do not agree on the order of their steps, and SQLite
//! decides that order. So each operation here is one step, and the site
//! keeps the order. Where two sites did one step in two ways, the operation
//! has an option with a name, and the doc comment of the option says which
//! sites use it.
//!
//! The operations are:
//! - [`ConstraintHalt`], which stops the statement with a constraint error;
//! - [`InIndex`], [`SkipUnlessMember`] and [`EndGuard`], for a part of the
//!   program that runs only for a row that a partial index holds;
//! - [`IndexKey`], [`ConvertKey`] and [`IndexRecord`], which build the key
//!   and the record of a row in an index;
//! - [`InsertIndexEntry`] and [`DeleteIndexEntry`];
//! - [`ProbeUniqueIndex`] and [`ProbeRowid`], which look for another row with
//!   a key and start the part of the program that resolves the conflict.
//!   The site emits that part, with [`ConstraintHalt`], [`Jump`](super::target::Jump) or its own
//!   delete of the other row, and ends it with [`EndConflict`];
//! - [`SeekRow`], which puts the table cursor on a row again;
//! - [`ParentLookup`] and [`ChildrenWithKey`], the two lookups of a foreign
//!   key check, with [`FkStep`] for what a lookup does with its result;
//! - [`DeleteRow`], which deletes a row with its index entries, and
//!   [`FireFkActions`] for the foreign key actions that DELETE runs later;
//! - [`CdcBeforeImage`], [`CdcAfterImage`] and [`CdcRow`], for the rows of
//!   the CDC table;
//! - [`FireTriggers`], which runs the programs of the triggers of a row;
//! - [`RowRecord`] and [`WriteRow`], which make the table record of the new
//!   row and write it.

use super::{
    target::Target,
    val::{OpenCursor, Val, Vals},
    Operation, Part,
};
use crate::ast::ResolveType;
use crate::ast::TableInternalId;
use crate::namespace::NamespaceRef;
use crate::{
    error::{
        SQLITE_CONSTRAINT_FOREIGNKEY, SQLITE_CONSTRAINT_NOTNULL, SQLITE_CONSTRAINT_PRIMARYKEY,
    },
    schema::{
        BTreeTable, Column, ColumnLayout, ForeignKey, Index, ResolvedFkRef, Table, Trigger,
        EXPR_INDEX_SENTINEL,
    },
    translate::{
        collate::CollationSeq,
        emitter::{
            emit_cdc_full_record, emit_cdc_insns, emit_cdc_patch_record,
            emit_columns_and_dependencies, emit_index_column_value_old_image, emit_make_record,
            emit_partial_index_where_old_image, OperationMode, Resolver, UpdateRowSource,
        },
        expr::{
            emit_constraint_values_decode, emit_dml_expr_index_value, emit_stored_column,
            SelfReference,
        },
        fkeys::{
            build_index_affinity_string, open_read_index, open_read_table, ForeignKeyActions,
            PreparedFkDeleteAction,
        },
        insert::format_unique_violation_desc,
        plan::TableReferences,
        trigger_exec::{fire_trigger, TriggerContext},
    },
    turso_assert_eq,
    vdbe::{
        affinity::Affinity,
        builder::{DmlRowForm, ProgramBuilder},
        insn::{to_u32, CmpInsFlags, ConstraintInfo, IdxInsertFlags, InsertFlags, Insn},
        BranchOffset,
    },
    Connection, LimboError, Result, SQLITE_ERROR,
};
use std::{num::NonZeroUsize, sync::Arc};

/// Stops the statement with the error of a constraint that failed.
///
/// The lowering emits the decode of the reported values, if the constraint
/// has one, and then one `Halt` or `HaltIfNull`.
pub struct ConstraintHalt<'a> {
    pub failed: Failed<'a>,
    pub on_error: OnError,
}

/// What the statement does with its earlier changes when it stops.
#[derive(Debug, Clone, Copy)]
pub enum OnError {
    /// What the conflict mode of the constraint asks for. The mode of the
    /// statement wins over it, and a trigger can override it. Sites: INSERT
    /// and UPDATE.
    OfMode(ResolveType),
    /// The site gives the mode that the instruction names. Sites: the DO
    /// UPDATE of an UPSERT, which always aborts. It has one rule for the
    /// mode (`do_update_constraint_on_error` in `core/translate/upsert.rs`)
    /// and gives the result to its CHECK constraints too.
    Given(Option<ResolveType>),
    /// The instruction names no mode. Sites: [`Failed::RowUpdatedTwice`].
    Unnamed,
}

/// The constraint that failed, with the values that the error reports.
pub enum Failed<'a> {
    /// Another row has the new rowid. The error text is `table.column`.
    Rowid {
        table: &'a str,
        /// The name of the rowid in the error: the rowid alias column, or
        /// `rowid`.
        column: &'a str,
        report: RowidReport,
    },
    /// Another row of a table without a rowid has the primary key `key`.
    /// Sites: INSERT.
    PrimaryKey {
        table: &'a BTreeTable,
        key: Vals,
        resolver: &'a Resolver<'a>,
    },
    /// Another row has the key `key` in the unique index `index`. `key` has
    /// one value for each column of the index.
    UniqueIndex {
        table: &'a BTreeTable,
        index: &'a Index,
        key: Vals,
        resolver: &'a Resolver<'a>,
    },
    /// `value` is NULL in a NOT NULL column. The statement stops only if it
    /// is. The error text is `table.column`.
    NotNull {
        table: &'a str,
        column: &'a str,
        value: Val,
        report: NotNullReport<'a>,
    },
    /// The DO UPDATE of an UPSERT found a row that the statement wrote
    /// already. This is a plain error, not a constraint error.
    RowUpdatedTwice,
}

/// What the error of [`Failed::Rowid`] carries apart from its text.
pub enum RowidReport {
    /// The primary key constraint with its name, and the rowid `value`.
    /// Sites: INSERT, UPDATE.
    Constraint {
        constraint_name: Option<String>,
        value: Val,
    },
    /// Nothing. Sites: the DO UPDATE of an UPSERT.
    TextOnly,
}

/// What the error of [`Failed::NotNull`] carries apart from its text.
pub enum NotNullReport<'a> {
    /// Nothing. Sites: the DO UPDATE of an UPSERT.
    TextOnly,
    /// The table and the column. Sites: UPDATE.
    Column,
    /// The table, the column and the whole new row. Sites: INSERT.
    Row {
        /// The values of the row, one for each name of `names`.
        values: Vec<Val>,
        names: Vec<String>,
        /// `Some` when the row holds encoded values of custom types and the
        /// error shows values: the lowering then decodes the row, on the
        /// path of a NULL only.
        decode: Option<(&'a Resolver<'a>, &'a BTreeTable)>,
    },
}

/// What the error of a foreign key carries apart from its text. See
/// [`FkStep`].
pub enum ForeignKeyReport<'a> {
    /// Nothing. Sites: `core/translate/fkeys.rs`.
    TextOnly,
    /// The foreign key and the key values of the child row that has no
    /// parent. Sites: INSERT.
    ChildKey {
        resolver: &'a Resolver<'a>,
        child_table: &'a BTreeTable,
        fk: &'a ForeignKey,
        key: Vec<Val>,
    },
}

impl Operation for ConstraintHalt<'_> {
    type Output = Result<()>;

    fn lower(self, program: &mut ProgramBuilder) -> Result<()> {
        let on_error = lower_on_error(program, self.on_error);
        match self.failed {
            Failed::Rowid {
                table,
                column,
                report,
            } => {
                let constraint_info = match report {
                    RowidReport::Constraint {
                        constraint_name,
                        value,
                    } => Some(Box::new(ConstraintInfo::primary_key(
                        table,
                        constraint_name,
                        vec![column.to_string()],
                        vec![value.reg],
                    ))),
                    RowidReport::TextOnly => None,
                };
                program.emit_insn(Insn::Halt {
                    constraint_info,
                    err_code: SQLITE_CONSTRAINT_PRIMARYKEY,
                    description: format!("{table}.{column}"),
                    on_error,
                    description_reg: None,
                });
            }
            Failed::PrimaryKey {
                table,
                key,
                resolver,
            } => {
                let description = table
                    .primary_key_columns
                    .iter()
                    .map(|(name, _)| format!("{}.{}", table.name.as_str(), name))
                    .collect::<Vec<_>>()
                    .join(", ");
                let mut constraint_info = ConstraintInfo::primary_key(
                    table.name.as_str(),
                    table.primary_key_constraint_name.clone(),
                    table
                        .primary_key_columns
                        .iter()
                        .map(|(name, _)| name.clone())
                        .collect(),
                    (key.start..key.start + key.count).collect(),
                );
                emit_constraint_values_decode(program, resolver, table, &mut constraint_info)?;
                program.emit_insn(Insn::Halt {
                    constraint_info: Some(Box::new(constraint_info)),
                    err_code: SQLITE_CONSTRAINT_PRIMARYKEY,
                    description,
                    on_error,
                    description_reg: None,
                });
            }
            Failed::UniqueIndex {
                table,
                index,
                key,
                resolver,
            } => {
                let mut constraint_info = ConstraintInfo::unique_index(
                    table,
                    index,
                    (key.start..key.start + key.count).collect(),
                );
                emit_constraint_values_decode(program, resolver, table, &mut constraint_info)?;
                let err_code = constraint_info.kind.sqlite_extended_result_code();
                program.emit_insn(Insn::Halt {
                    constraint_info: Some(Box::new(constraint_info)),
                    err_code,
                    description: format_unique_violation_desc(table, index),
                    on_error,
                    description_reg: None,
                });
            }
            Failed::NotNull {
                table,
                column,
                value,
                report,
            } => lower_not_null_halt(program, table, column, value, report, on_error)?,
            Failed::RowUpdatedTwice => {
                program.emit_insn(Insn::Halt {
                    constraint_info: None,
                    err_code: SQLITE_ERROR,
                    description: "ON CONFLICT DO UPDATE command cannot affect row a second time"
                        .to_string(),
                    on_error,
                    description_reg: None,
                });
            }
        }
        Ok(())
    }
}

/// The values of one row in registers: one register for each column of the
/// table, in the order of the columns, and the register of the rowid.
///
/// The register of a rowid alias column can hold another value than the
/// rowid register. [`RowidAliasValue`] says which of the two a reader takes.
#[derive(Debug, Clone)]
pub struct RowImage {
    columns: Vec<usize>,
    rowid: usize,
}

impl RowImage {
    /// A seam of the migration: the handle of the registers of a row image
    /// that hand-written code allocated and fills. `columns` has the
    /// register of each column of the table.
    ///
    /// Count the uses with `rg 'RowImage::seam_from_registers'`. The count
    /// can only go down.
    pub(crate) fn seam_from_registers(columns: Vec<usize>, rowid: usize) -> Self {
        Self { columns, rowid }
    }

    /// The register of each column, with the rowid register for a rowid
    /// alias column. An expression on the row reads these.
    fn registers_with_rowid(&self, columns: &[Column]) -> Vec<usize> {
        turso_assert_eq!(
            columns.len(),
            self.columns.len(),
            "a row image has one register for each column"
        );
        columns
            .iter()
            .zip(&self.columns)
            .map(|(column, reg)| {
                if column.is_rowid_alias() {
                    self.rowid
                } else {
                    *reg
                }
            })
            .collect()
    }
}

/// The row that a table cursor is on, for an operation that reads it.
pub struct CursorRow<'a> {
    pub cursor: OpenCursor,
    /// The id of the table in `tables`.
    pub table_id: TableInternalId,
    pub tables: &'a mut TableReferences,
}

/// The row that an operation reads.
pub enum RowSource<'a> {
    /// The row that the table cursor is on: the row as it is stored now.
    Cursor(CursorRow<'a>),
    /// A row in registers.
    Image {
        row: &'a RowImage,
        table: &'a Arc<BTreeTable>,
    },
}

/// Whether a partial index holds a row. An index with no WHERE holds each
/// row.
#[derive(Debug, Clone, Copy)]
pub struct Membership {
    flag: Option<usize>,
}

/// Evaluates the WHERE of the partial index `index` on a row. Emits nothing
/// for an index with no WHERE.
///
/// INSERT evaluates the WHERE of the new row two times, before the probe and
/// before the write. UPDATE and the DO UPDATE of an UPSERT evaluate it one
/// time and keep the [`Membership`].
pub struct InIndex<'a> {
    pub index: &'a Index,
    pub row: RowSource<'a>,
    pub resolver: &'a Resolver<'a>,
}

impl Operation for InIndex<'_> {
    type Output = Result<Membership>;

    fn lower(self, program: &mut ProgramBuilder) -> Result<Membership> {
        let flag = match self.row {
            RowSource::Cursor(row) => emit_partial_index_where_old_image(
                program,
                self.resolver,
                row.tables,
                row.cursor.cursor,
                row.table_id,
                self.index,
            )?,
            RowSource::Image { row, table } => match &self.index.where_clause {
                None => None,
                Some(where_clause) => {
                    let registers = row.registers_with_rowid(table.columns());
                    let flag = program.alloc_register();
                    emit_dml_expr_index_value(
                        program,
                        self.resolver,
                        where_clause.as_ref().clone(),
                        SelfReference::PartialIndexWhere,
                        table.columns(),
                        &registers,
                        row.rowid,
                        table,
                        flag,
                    )?;
                    Some(flag)
                }
            },
        };
        Ok(Membership { flag })
    }
}

/// The start of a part of the program that runs only for a row that the
/// index holds. [`EndGuard`] ends the part.
pub struct SkipUnlessMember(pub Membership);

/// A part of the program that [`SkipUnlessMember`] started.
#[must_use = "EndGuard must end the guarded part"]
pub struct Guard {
    skip: Option<BranchOffset>,
}

impl Operation for SkipUnlessMember {
    type Output = Guard;

    fn lower(self, program: &mut ProgramBuilder) -> Guard {
        let skip = self.0.flag.map(|flag| {
            let skip = program.allocate_label();
            program.emit_insn(Insn::IfNot {
                reg: flag,
                target_pc: skip,
                jump_if_null: true,
            });
            skip
        });
        Guard { skip }
    }
}

/// The end of the part of the program that `SkipUnlessMember` started.
pub struct EndGuard(pub Guard);

impl Operation for EndGuard {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        if let Some(skip) = self.0.skip {
            program.preassign_label_to_next_insn(skip);
        }
    }
}

impl Part for Guard {
    fn close(self, program: &mut ProgramBuilder) {
        EndGuard(self).lower(program);
    }
}

/// The key of a row in an index: the values of the index columns, and then
/// the rowid, in registers that follow each other.
#[derive(Debug, Clone, Copy)]
pub struct Key {
    start: usize,
    /// The number of index columns. The rowid is not counted.
    columns: usize,
}

impl Key {
    /// The values of the index columns, without the rowid.
    pub fn columns(&self) -> Vals {
        Vals {
            start: self.start,
            count: self.columns,
        }
    }
}

/// Where the lowering of [`IndexKey`] takes the rowid of a cursor row.
pub enum RowidOf {
    /// From the table cursor. Sites: DELETE, and the delete of the old
    /// entries in UPDATE.
    Cursor,
    /// From a value that the site has. Sites: the delete of the row that
    /// REPLACE removes, in INSERT and UPDATE.
    Known(Val),
}

/// Where the lowering of [`IndexKey`] takes the value of an index column
/// that is the rowid alias column of the table.
pub enum RowidAliasValue {
    /// From the rowid register. The column register can hold NULL. Sites:
    /// INSERT, UPDATE.
    InRowid,
    /// From the column register. Sites: the DO UPDATE of an UPSERT, which
    /// sets the column register to NULL only after it built the keys.
    InColumn,
}

/// The row that [`IndexKey`] builds the key of.
pub enum KeyOf<'a> {
    Cursor {
        row: CursorRow<'a>,
        rowid: RowidOf,
    },
    Image {
        row: &'a RowImage,
        table: &'a Arc<BTreeTable>,
        rowid_alias: RowidAliasValue,
    },
}

/// Builds the key that a row has in `index`, in new registers.
///
/// The lowering applies no affinity. See [`ConvertKey`].
pub struct IndexKey<'a> {
    pub index: &'a Index,
    pub of: KeyOf<'a>,
    pub resolver: &'a Resolver<'a>,
}

impl Operation for IndexKey<'_> {
    type Output = Result<Key>;

    fn lower(self, program: &mut ProgramBuilder) -> Result<Key> {
        let columns = self.index.columns.len();
        let start = program.alloc_registers(columns + 1);
        match self.of {
            KeyOf::Cursor { row, rowid } => {
                for (offset, index_column) in self.index.columns.iter().enumerate() {
                    emit_index_column_value_old_image(
                        program,
                        self.resolver,
                        row.tables,
                        row.cursor.cursor,
                        row.table_id,
                        index_column,
                        start + offset,
                    )?;
                }
                program.emit_insn(match rowid {
                    RowidOf::Cursor => Insn::RowId {
                        cursor_id: row.cursor.cursor,
                        dest: start + columns,
                    },
                    RowidOf::Known(rowid) => Insn::Copy {
                        src_reg: rowid.reg,
                        dst_reg: start + columns,
                        extra_amount: 0,
                    },
                });
            }
            KeyOf::Image {
                row,
                table,
                rowid_alias,
            } => {
                let registers_with_rowid = row.registers_with_rowid(table.columns());
                for (offset, index_column) in self.index.columns.iter().enumerate() {
                    if let Some(expr) = index_column.expression() {
                        emit_dml_expr_index_value(
                            program,
                            self.resolver,
                            expr.clone(),
                            SelfReference::IndexExpression,
                            table.columns(),
                            &registers_with_rowid,
                            row.rowid,
                            table,
                            start + offset,
                        )?;
                    } else {
                        let position = index_column.pos_in_table;
                        let src_reg = match rowid_alias {
                            RowidAliasValue::InRowid => registers_with_rowid[position],
                            RowidAliasValue::InColumn => row.columns[position],
                        };
                        program.emit_insn(Insn::Copy {
                            src_reg,
                            dst_reg: start + offset,
                            extra_amount: 0,
                        });
                    }
                }
                program.emit_insn(Insn::Copy {
                    src_reg: row.rowid,
                    dst_reg: start + columns,
                    extra_amount: 0,
                });
            }
        }
        Ok(Key { start, columns })
    }
}

/// How the lowering of [`ConvertKey`] finds the affinity of an index
/// column. The two ways give the same text for an index whose columns agree
/// with the table.
pub enum Affinities {
    /// An expression column is one with no position in the table. Each
    /// other column has the affinity of the table column at its position.
    /// Sites: INSERT, UPDATE.
    ByPosition,
    /// An expression column is one that has an expression. Each other
    /// column has the affinity of the table column with its name, or BLOB
    /// when the table has no such column. Sites: the DO UPDATE of an UPSERT.
    ByName,
}

/// Applies the affinities of the table columns to the index columns of
/// `key`, in place. An expression column gets BLOB, which changes nothing.
///
/// The statements do not agree on when this runs. UPDATE runs it before it
/// makes the record of the key, for each index. The DO UPDATE of an UPSERT
/// runs it after it made the record, and only for a unique index, so its
/// record has the values of before. INSERT runs it only on the key that it
/// probes with, and builds the key again, without it, for the record.
pub struct ConvertKey<'a> {
    pub key: Key,
    pub index: &'a Index,
    pub table: &'a BTreeTable,
    pub affinities: Affinities,
}

impl Operation for ConvertKey<'_> {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        let affinities: String = self
            .index
            .columns
            .iter()
            .map(|index_column| match self.affinities {
                Affinities::ByPosition => {
                    if index_column.pos_in_table == EXPR_INDEX_SENTINEL {
                        Affinity::Blob.aff_mask()
                    } else {
                        self.table.columns()[index_column.pos_in_table]
                            .affinity()
                            .aff_mask()
                    }
                }
                Affinities::ByName => index_column.expr.as_ref().map_or_else(
                    || {
                        self.table
                            .get_column(&index_column.name)
                            .map(|(_, column)| column.affinity().aff_mask())
                            .unwrap_or('B')
                    },
                    |_| Affinity::Blob.aff_mask(),
                ),
            })
            .collect();
        program.emit_insn(Insn::Affinity {
            start_reg: self.key.start,
            count: NonZeroUsize::new(self.key.columns).expect("an index has a column"),
            affinities,
        });
    }
}

/// Where the record of [`IndexRecord`] goes.
pub enum RecordPlace {
    /// A new register. Sites: INSERT, the DO UPDATE of an UPSERT.
    New,
    /// A register that the statement allocated before. Sites: UPDATE, which
    /// allocates the record registers of all its indexes when it opens the
    /// index cursors.
    Declared(Val),
}

/// Makes the index record of `key`: the index columns and the rowid.
pub struct IndexRecord<'a> {
    pub key: Key,
    pub index: &'a Index,
    pub place: RecordPlace,
}

impl Operation for IndexRecord<'_> {
    type Output = Val;

    fn lower(self, program: &mut ProgramBuilder) -> Val {
        let reg = match self.place {
            RecordPlace::New => program.alloc_register(),
            RecordPlace::Declared(record) => record.reg,
        };
        program.emit_insn(Insn::MakeRecord {
            start_reg: to_u32(self.key.start),
            count: to_u32(self.key.columns + 1),
            dest_reg: to_u32(reg),
            index_name: Some(self.index.name.as_str().to_string()),
            affinity_str: None,
        });
        Val { reg }
    }
}

/// Writes the entry `record` of `key` into the index of `cursor`. The write
/// counts as a change.
pub struct InsertIndexEntry {
    pub cursor: OpenCursor,
    pub key: Key,
    pub record: Val,
}

impl Operation for InsertIndexEntry {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        program.emit_insn(Insn::IdxInsert {
            cursor_id: self.cursor.cursor,
            record_reg: self.record.reg,
            unpacked_start: Some(self.key.start),
            unpacked_count: Some((self.key.columns + 1) as u32),
            flags: IdxInsertFlags::new().nchange(true),
        });
    }
}

/// Deletes the entry with the key `key` from the index of `cursor`. The
/// program fails when the index has no such entry.
pub struct DeleteIndexEntry {
    pub cursor: OpenCursor,
    pub key: Key,
}

impl Operation for DeleteIndexEntry {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        program.emit_insn(Insn::IdxDelete {
            start_reg: self.key.start,
            num_regs: self.key.columns + 1,
            cursor_id: self.cursor.cursor,
            raise_error_if_no_matching_entry: true,
        });
    }
}

/// The entry that [`AddIndexEntry`] writes.
pub enum NewEntry<'a> {
    /// An entry that the statement built before, in the phase that checks
    /// the constraints. Sites: UPDATE and the DO UPDATE of an UPSERT, which
    /// build the key and the record of each index first, probe the unique
    /// indexes, delete the old entries, and only then insert.
    Built { key: Key, record: Val },
    /// An entry that the operation builds in the guard of the index, from a
    /// row: the key, then the record in a new register. Sites: INSERT, whose
    /// probes ran before on keys of their own.
    Build {
        index: &'a Index,
        of: KeyOf<'a>,
        resolver: &'a Resolver<'a>,
    },
}

/// Writes the entry of the new row into the index of `cursor`, when the row
/// is a member of the index (`only_if`; a partial index holds only the rows
/// that its WHERE accepts). The write counts as a change.
///
/// This is the index write of the three statements that write rows. Sites:
/// INSERT, and the last of the three index phases of UPDATE and of the DO
/// UPDATE of an UPSERT (`insert.rs`, `emitter/update.rs`, `upsert.rs`). The
/// statements differ in when the entry is built: see [`NewEntry`].
pub struct AddIndexEntry<'a> {
    pub cursor: OpenCursor,
    pub entry: NewEntry<'a>,
    pub only_if: Membership,
}

impl Operation for AddIndexEntry<'_> {
    type Output = Result<()>;

    fn lower(self, program: &mut ProgramBuilder) -> Result<()> {
        let guard = SkipUnlessMember(self.only_if).lower(program);
        let (key, record) = match self.entry {
            NewEntry::Built { key, record } => (key, record),
            NewEntry::Build {
                index,
                of,
                resolver,
            } => {
                let key = IndexKey {
                    index,
                    of,
                    resolver,
                }
                .lower(program)?;
                let record = IndexRecord {
                    key,
                    index,
                    place: RecordPlace::New,
                }
                .lower(program);
                (key, record)
            }
        };
        InsertIndexEntry {
            cursor: self.cursor,
            key,
            record,
        }
        .lower(program);
        guard.close(program);
        Ok(())
    }
}

/// Deletes the entry of the old row from the index of `cursor`, when the
/// old row is a member of the index (`only_if`). The operation builds the
/// key of the old row in the guard. The program fails when the index has
/// no such entry.
///
/// Sites: the second of the three index phases of UPDATE and of the DO
/// UPDATE of an UPSERT. UPDATE reads the old row from the table cursor,
/// the UPSERT from the registers of its row image.
pub struct RemoveIndexEntry<'a> {
    pub cursor: OpenCursor,
    pub index: &'a Index,
    pub of: KeyOf<'a>,
    pub only_if: Membership,
    pub resolver: &'a Resolver<'a>,
}

impl Operation for RemoveIndexEntry<'_> {
    type Output = Result<()>;

    fn lower(self, program: &mut ProgramBuilder) -> Result<()> {
        let guard = SkipUnlessMember(self.only_if).lower(program);
        let key = IndexKey {
            index: self.index,
            of: self.of,
            resolver: self.resolver,
        }
        .lower(program)?;
        DeleteIndexEntry {
            cursor: self.cursor,
            key,
        }
        .lower(program);
        guard.close(program);
        Ok(())
    }
}

/// A conflict that a uniqueness probe found. The code that the site emits
/// from the probe to [`EndConflict`] runs only when another row has the key.
/// It resolves the conflict: it halts, leaves the row, or deletes the other
/// row.
#[must_use = "EndConflict must end the part that resolves the conflict"]
pub struct Conflict {
    no_conflict: BranchOffset,
}

/// Where a probe of a unique index puts the rowid of the row that has the
/// key.
pub enum FoundRowid {
    /// It does not read the rowid. Sites: INSERT when the conflict halts,
    /// skips the row or does nothing.
    NotRead,
    /// In a register that the statement has. Sites: INSERT for DO UPDATE and
    /// REPLACE, with its conflict rowid register; UPDATE in its first pass,
    /// because its REPLACE delete is hand-written code that reads the
    /// register.
    Into(Val),
    /// In a new register. Sites: the second pass of UPDATE after a REPLACE,
    /// and the DO UPDATE of an UPSERT.
    New,
}

/// Looks in a unique index for a row with the key `key`. Starts the part of
/// the program that resolves the conflict.
///
/// The probe changes no index. The lowering reads the rowid of the other row
/// from the index cursor, which the probe left on its entry.
pub struct ProbeUniqueIndex {
    /// The cursor of the index. For a table without a rowid, the cursor of
    /// the table, with the primary key as `key`.
    pub cursor: OpenCursor,
    /// The values of the index columns, with the affinities applied.
    pub key: Vals,
    /// `Some` skips the probe for a row that the partial index does not
    /// hold. Sites: UPDATE, which builds the key of each row. INSERT and
    /// the DO UPDATE of an UPSERT put the key and the probe in one guard
    /// ([`SkipUnlessMember`]) and give `None`.
    pub only_if: Option<Membership>,
    pub found: FoundRowid,
    /// The rowid of the row that the statement changes. A hit on that row is
    /// not a conflict. Needs a `found` that reads the rowid. INSERT has no
    /// such row.
    pub own: Option<Val>,
}

impl Operation for ProbeUniqueIndex {
    type Output = Conflict;

    fn lower(self, program: &mut ProgramBuilder) -> Conflict {
        let no_conflict = program.allocate_label();
        if let Some(flag) = self.only_if.and_then(|member| member.flag) {
            program.emit_insn(Insn::IfNot {
                reg: flag,
                target_pc: no_conflict,
                jump_if_null: true,
            });
        }
        program.emit_insn(Insn::NoConflict {
            cursor_id: self.cursor.cursor,
            target_pc: no_conflict,
            record_reg: self.key.start,
            num_regs: self.key.count,
        });
        let rowid = match self.found {
            FoundRowid::NotRead => None,
            FoundRowid::Into(rowid) => Some(rowid),
            FoundRowid::New => Some(Val {
                reg: program.alloc_register(),
            }),
        };
        if let Some(rowid) = rowid {
            program.emit_insn(Insn::IdxRowId {
                cursor_id: self.cursor.cursor,
                dest: rowid.reg,
            });
        }
        if let Some(own) = self.own {
            let found = rowid.expect("a probe that knows its own row reads the rowid");
            program.emit_insn(Insn::Eq {
                lhs: own.reg,
                rhs: found.reg,
                target_pc: no_conflict,
                flags: CmpInsFlags::default(),
                collation: CollationSeq::for_internal_values(),
            });
        }
        Conflict { no_conflict }
    }
}

/// Looks in the table of `cursor` for a row with the rowid `rowid`. Starts
/// the part of the program that resolves the conflict.
///
/// The probe moves the table cursor. A site that reads the row under the
/// cursor after it must seek again.
pub struct ProbeRowid {
    pub cursor: OpenCursor,
    pub rowid: Val,
    /// The rowid of the row that the statement changes. A new rowid that is
    /// equal to it is not a conflict. INSERT has no such row.
    pub own: Option<Val>,
}

impl Operation for ProbeRowid {
    type Output = Conflict;

    fn lower(self, program: &mut ProgramBuilder) -> Conflict {
        let no_conflict = program.allocate_label();
        if let Some(own) = self.own {
            program.emit_insn(Insn::Eq {
                lhs: self.rowid.reg,
                rhs: own.reg,
                target_pc: no_conflict,
                flags: CmpInsFlags::default(),
                collation: CollationSeq::for_internal_values(),
            });
        }
        program.emit_insn(Insn::NotExists {
            cursor: self.cursor.cursor,
            rowid_reg: self.rowid.reg,
            target_pc: no_conflict,
        });
        Conflict { no_conflict }
    }
}

/// Jumps to the end of the part that resolves `0`. The jump goes to the
/// next instruction, and SQLite has it too. Sites: the REPLACE arms of
/// INSERT, after the delete of the other row.
pub struct ContinueAfterConflict<'a>(pub &'a Conflict);

impl Operation for ContinueAfterConflict<'_> {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        program.emit_insn(Insn::Goto {
            target_pc: self.0.no_conflict,
        });
    }
}

/// The end of the part of the program that resolves a conflict. A row with
/// no conflict continues here.
pub struct EndConflict(pub Conflict);

impl Operation for EndConflict {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        program.preassign_label_to_next_insn(self.0.no_conflict);
    }
}

impl Part for Conflict {
    fn close(self, program: &mut ProgramBuilder) {
        EndConflict(self).lower(program);
    }
}

/// The instruction that [`SeekRow`] emits. The two do the same work for a
/// rowid that is an integer.
pub enum SeekForm {
    /// `NotExists`. Sites: UPDATE and DELETE, the DO UPDATE of an UPSERT
    /// after its BEFORE triggers, and the row loop of DROP TABLE.
    NotExists,
    /// `SeekRowid`. Sites: the REPLACE deletes of INSERT and UPDATE, and the
    /// DO UPDATE of an UPSERT at its start and before its write.
    SeekRowid,
}

/// Puts the table cursor `cursor` on the row with the rowid `rowid`, and
/// jumps to `if_missing` when the table has no such row.
///
/// A statement runs this first to find the row that it changes, and again
/// each time something moved the cursor or changed the table under it: a
/// uniqueness probe on the rowid, a trigger, a REPLACE delete. The site
/// knows which earlier step did that. The lowering does not track the
/// position of the cursor.
pub struct SeekRow {
    pub cursor: OpenCursor,
    pub rowid: Val,
    pub form: SeekForm,
    pub if_missing: Target,
}

impl Operation for SeekRow {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        program.emit_insn(match self.form {
            SeekForm::NotExists => Insn::NotExists {
                cursor: self.cursor.cursor,
                rowid_reg: self.rowid.reg,
                target_pc: self.if_missing.label,
            },
            SeekForm::SeekRowid => Insn::SeekRowid {
                cursor_id: self.cursor.cursor,
                src_reg: self.rowid.reg,
                target_pc: self.if_missing.label,
            },
        });
    }
}

/// The start of a part of the program that runs only when the table of
/// `cursor` has a row with the rowid `rowid`. The cursor is on that row in
/// the part. [`EndGuard`] ends the part.
///
/// The lowering emits `SeekRowid`. Sites: the REPLACE delete of UPDATE for a
/// unique index, where an earlier delete of the same statement can have
/// removed the other row.
pub struct SkipUnlessRow {
    pub cursor: OpenCursor,
    pub rowid: Val,
}

impl Operation for SkipUnlessRow {
    type Output = Guard;

    fn lower(self, program: &mut ProgramBuilder) -> Guard {
        let skip = program.allocate_label();
        program.emit_insn(Insn::SeekRowid {
            cursor_id: self.cursor.cursor,
            src_reg: self.rowid.reg,
            target_pc: skip,
        });
        Guard { skip: Some(skip) }
    }
}

/// What a foreign key check does when it finds a violation, or a row that
/// repairs one. It is an operation too, for a site that knows the result
/// without a lookup.
pub enum FkStep<'a> {
    /// Counts one more violation. The statement, or the transaction for a
    /// deferred key, fails at its end when the count is not zero.
    Count {
        deferred: bool,
        report: ForeignKeyReport<'a>,
    },
    /// Stops the statement now.
    Halt { report: ForeignKeyReport<'a> },
    /// Counts one violation less, if the count is not zero. The counter
    /// does not know which key added to it, so this must stand only where a
    /// violation of before is repaired.
    Repair { deferred: bool },
}

impl Operation for FkStep<'_> {
    type Output = Result<()>;

    fn lower(self, program: &mut ProgramBuilder) -> Result<()> {
        match self {
            FkStep::Count { deferred, report } => {
                let constraint_info = lower_foreign_key_report(program, report)?;
                program.emit_insn(Insn::FkCounter {
                    constraint_info,
                    increment_value: 1,
                    deferred,
                });
            }
            FkStep::Halt { report } => {
                let constraint_info = lower_foreign_key_report(program, report)?;
                program.emit_insn(Insn::Halt {
                    constraint_info,
                    err_code: SQLITE_CONSTRAINT_FOREIGNKEY,
                    description: "FOREIGN KEY constraint failed".to_string(),
                    on_error: None,
                    description_reg: None,
                });
            }
            FkStep::Repair { deferred } => {
                let zero = program.allocate_label();
                program.emit_insn(Insn::FkIfZero {
                    deferred,
                    target_pc: zero,
                });
                program.emit_insn(Insn::FkCounter {
                    constraint_info: None,
                    increment_value: -1,
                    deferred,
                });
                program.preassign_label_to_next_insn(zero);
            }
        }
        Ok(())
    }
}

/// How [`ParentLookup`] finds the parent row.
pub enum Via<'a> {
    /// The parent key is the rowid of the parent table. The lookup takes
    /// the first value of the child key and makes it an integer. A value
    /// that is not an integer has no parent row.
    Rowid,
    /// The parent key is the key of a unique index of the parent table.
    Index {
        index: &'a Arc<Index>,
        form: IndexLookupForm,
    },
    /// The parent table does not exist, so no key has a parent row. Sites:
    /// DELETE of a child row.
    NoParentTable,
}

/// The form of the bytecode of a lookup in the parent index. The forms do
/// the same work.
pub enum IndexLookupForm {
    /// The two paths join, and one instruction closes the cursor. With
    /// `then_goto_end`, a jump to the next instruction follows. Sites:
    /// INSERT and the new child key of UPDATE with the jump, the old child
    /// key of UPDATE without it.
    CloseOnce { then_goto_end: bool },
    /// Each path closes the cursor. Sites: DELETE of a child row.
    CloseTwice,
}

/// The test of [`ParentLookup`] for a row that is its own parent. Such a row
/// is not in the table yet when the lookup runs, so the lookup would not
/// find it.
pub struct SameRow {
    /// The new rowid of the row. A lookup by rowid compares the child key
    /// with it, after the child key is an integer.
    pub rowid: Val,
    /// The values of the parent key columns in the new row. A lookup in an
    /// index compares the child key with them, before it applies an
    /// affinity.
    /// The comparison is BINARY, as in SQLite.
    pub parent_key: Vec<Val>,
}

/// Looks for the parent row of the child key `key` of a foreign key, and
/// runs `on_missing` when there is none.
///
/// The lowering opens a read cursor on the parent table or its index, and
/// closes it on each path.
pub struct ParentLookup<'a> {
    /// The parent table. Not read for [`Via::NoParentTable`].
    pub parent: Option<&'a Arc<BTreeTable>>,
    pub db: usize,
    /// The values of the child key, in the order of the child columns of
    /// the foreign key.
    pub key: Vec<Val>,
    pub via: Via<'a>,
    pub same_row: Option<SameRow>,
    pub on_missing: FkStep<'a>,
}

impl Operation for ParentLookup<'_> {
    type Output = Result<()>;

    fn lower(self, program: &mut ProgramBuilder) -> Result<()> {
        let end = program.allocate_label();
        // A key with a NULL names no row, so the lookup is skipped.
        for value in &self.key {
            program.emit_insn(Insn::IsNull {
                reg: value.reg,
                target_pc: end,
            });
        }
        match self.via {
            Via::NoParentTable => self.on_missing.lower(program)?,
            Via::Rowid => {
                let parent = self.parent.expect("a lookup by rowid has a parent table");
                let cursor = open_read_table(program, parent, self.db);
                let rowid = program.alloc_register();
                program.emit_insn(Insn::Copy {
                    src_reg: self.key[0].reg,
                    dst_reg: rowid,
                    extra_amount: 0,
                });
                let missing = program.allocate_label();
                program.emit_insn(Insn::MustBeInt {
                    reg: rowid,
                    target_pc: Some(missing),
                });
                if let Some(same_row) = &self.same_row {
                    program.emit_insn(Insn::Eq {
                        lhs: rowid,
                        rhs: same_row.rowid.reg,
                        target_pc: end,
                        flags: CmpInsFlags::default(),
                        collation: CollationSeq::for_internal_values(),
                    });
                }
                program.emit_insn(Insn::NotExists {
                    cursor,
                    rowid_reg: rowid,
                    target_pc: missing,
                });
                program.emit_insn(Insn::Close { cursor_id: cursor });
                program.emit_insn(Insn::Goto { target_pc: end });

                program.preassign_label_to_next_insn(missing);
                program.emit_insn(Insn::Close { cursor_id: cursor });
                self.on_missing.lower(program)?;
            }
            Via::Index { index, form } => {
                let parent = self
                    .parent
                    .expect("a lookup in an index has a parent table");
                if let Some(same_row) = &self.same_row {
                    let mismatch = program.allocate_label();
                    for (child, parent_value) in self.key.iter().zip(&same_row.parent_key) {
                        program.emit_insn(Insn::Ne {
                            lhs: child.reg,
                            rhs: parent_value.reg,
                            target_pc: mismatch,
                            flags: CmpInsFlags::default().jump_if_null(),
                            collation: CollationSeq::for_internal_values(),
                        });
                    }
                    program.emit_insn(Insn::Goto { target_pc: end });
                    program.preassign_label_to_next_insn(mismatch);
                }
                let cursor = open_read_index(program, index, self.db);
                let probe = lower_probe_key(program, &self.key, index, parent);
                let columns = self.key.len();
                match form {
                    IndexLookupForm::CloseOnce { then_goto_end } => {
                        let found = program.allocate_label();
                        let join = program.allocate_label();
                        program.emit_insn(Insn::Found {
                            cursor_id: cursor,
                            target_pc: found,
                            record_reg: probe,
                            num_regs: columns,
                        });
                        self.on_missing.lower(program)?;
                        program.emit_insn(Insn::Goto { target_pc: join });
                        program.preassign_label_to_next_insn(found);
                        program.preassign_label_to_next_insn(join);
                        program.emit_insn(Insn::Close { cursor_id: cursor });
                        if then_goto_end {
                            program.emit_insn(Insn::Goto { target_pc: end });
                        }
                    }
                    IndexLookupForm::CloseTwice => {
                        let found = program.allocate_label();
                        program.emit_insn(Insn::Found {
                            cursor_id: cursor,
                            target_pc: found,
                            record_reg: probe,
                            num_regs: columns,
                        });
                        program.emit_insn(Insn::Close { cursor_id: cursor });
                        self.on_missing.lower(program)?;
                        program.preassign_label_to_next_insn(found);
                        program.emit_insn(Insn::Close { cursor_id: cursor });
                    }
                }
            }
        }
        program.preassign_label_to_next_insn(end);
        Ok(())
    }
}

/// Runs `on_match` for each child row of the foreign key `fk` whose child
/// key is equal to the parent key `key`.
///
/// With `index`, the lowering seeks in that index of the child table.
/// Without it, the lowering scans the child table. The lowering opens a
/// read cursor and closes it.
pub struct ChildrenWithKey<'a> {
    pub fk: &'a ResolvedFkRef,
    /// The values of the parent key, in the order of the parent columns of
    /// the foreign key.
    pub key: Vals,
    pub index: Option<&'a Arc<Index>>,
    pub db: usize,
    pub resolver: &'a Resolver<'a>,
    pub on_match: FkStep<'a>,
}

impl Operation for ChildrenWithKey<'_> {
    type Output = Result<()>;

    fn lower(self, program: &mut ProgramBuilder) -> Result<()> {
        let end = program.allocate_label();
        // A key with a NULL names no row, so the lookup is skipped.
        for offset in 0..self.key.count {
            program.emit_insn(Insn::IsNull {
                reg: self.key.start + offset,
                target_pc: end,
            });
        }
        match self.index {
            Some(index) => {
                let cursor = open_read_index(program, index, self.db);
                let key: Vec<Val> = (0..self.key.count)
                    .map(|offset| Val {
                        reg: self.key.start + offset,
                    })
                    .collect();
                let probe = lower_probe_key(program, &key, index, &self.fk.child_table);
                lower_children_by_index(program, cursor, probe, self.key.count, self.on_match)?;
            }
            None => lower_children_by_scan(
                program,
                self.fk,
                self.key,
                self.db,
                self.resolver,
                self.on_match,
            )?,
        }
        program.preassign_label_to_next_insn(end);
        Ok(())
    }
}

/// Reads the rowid of the row that `0` is on into a new register.
///
/// Sites: UPDATE, for the CDC row of an update that changes the rowid: the
/// CDC row names the rowid of before, and the register of the old rowid is
/// not safe to read after the write.
pub struct RowidOfCursor(pub OpenCursor);

impl Operation for RowidOfCursor {
    type Output = Val;

    fn lower(self, program: &mut ProgramBuilder) -> Val {
        let reg = program.alloc_register();
        program.emit_insn(Insn::RowId {
            cursor_id: self.0.cursor,
            dest: reg,
        });
        Val { reg }
    }
}

/// Makes a record of the values `0`, in a new register. The record has no
/// affinity and belongs to no index.
///
/// Sites: UPDATE, for the record of the changed columns of a CDC row.
pub struct PlainRecord(pub Vals);

impl Operation for PlainRecord {
    type Output = Val;

    fn lower(self, program: &mut ProgramBuilder) -> Val {
        let reg = program.alloc_register();
        program.emit_insn(Insn::MakeRecord {
            start_reg: to_u32(self.0.start),
            count: to_u32(self.0.count),
            dest_reg: to_u32(reg),
            index_name: None,
            affinity_str: None,
        });
        Val { reg }
    }
}

/// Reads the record of the row that the table cursor is on, for the CDC row
/// of a change. Gives `None`, and emits nothing, when the capture mode keeps
/// no image of the row before a change.
///
/// The site runs this before the instruction that changes or deletes the
/// row. The CDC row itself is written later, with [`CdcRow`].
pub struct CdcBeforeImage<'a> {
    pub cursor: OpenCursor,
    pub columns: &'a [Column],
    pub rowid: Val,
    pub resolver: &'a Resolver<'a>,
}

impl Operation for CdcBeforeImage<'_> {
    type Output = Result<Option<Val>>;

    fn lower(self, program: &mut ProgramBuilder) -> Result<Option<Val>> {
        let reg = emit_cdc_full_record(
            program,
            self.resolver,
            self.columns,
            self.cursor.cursor,
            self.rowid.reg,
        )?;
        Ok(reg.map(|reg| Val { reg }))
    }
}

/// Makes the record of a row that the statement wrote, for the CDC row of
/// the change. Gives `None`, and emits nothing, when the capture mode keeps
/// no image of the row after a change.
///
/// The lowering copies `rowid` into the register of the rowid alias column
/// of the row, if the table has one. So the site runs this after it made
/// and wrote the table record.
pub struct CdcAfterImage<'a> {
    pub table: &'a Table,
    /// The first register of the new row.
    pub first_column: Val,
    /// The table record of the new row. It is the image when the table has
    /// no rowid alias column.
    pub record: Val,
    pub rowid: Val,
    pub layout: &'a ColumnLayout,
}

impl Operation for CdcAfterImage<'_> {
    type Output = Option<Val>;

    fn lower(self, program: &mut ProgramBuilder) -> Option<Val> {
        let reg = emit_cdc_patch_record(
            program,
            self.table,
            self.first_column.reg,
            self.record.reg,
            self.rowid.reg,
            self.layout,
        )?;
        Some(Val { reg })
    }
}

/// The change that a CDC row describes, with the images that it carries.
pub enum CdcChange {
    /// A new row. Sites: INSERT, and the second row of an UPDATE that
    /// changes the rowid.
    Insert { rowid: Val, after: Option<Val> },
    /// A row that is gone. Sites: DELETE, a REPLACE delete, and the first
    /// row of an UPDATE that changes the rowid.
    Delete { rowid: Val, before: Option<Val> },
    /// A row that changed and kept its rowid. `updates` is the record of
    /// the changed columns, when the capture mode keeps it. Only UPDATE
    /// gives it. The DO UPDATE of an UPSERT gives `None`.
    Update {
        rowid: Val,
        before: Option<Val>,
        after: Option<Val>,
        updates: Option<Val>,
        source: UpdateRowSource,
    },
}

/// Writes one row into the CDC table of the connection.
pub struct CdcRow<'a> {
    /// The cursor of the CDC table.
    pub cdc: OpenCursor,
    pub change: CdcChange,
    pub table_name: &'a str,
    pub resolver: &'a Resolver<'a>,
}

impl Operation for CdcRow<'_> {
    type Output = Result<()>;

    fn lower(self, program: &mut ProgramBuilder) -> Result<()> {
        let reg = |value: Option<Val>| value.map(|value| value.reg);
        let (mode, rowid, before, after, updates) = match self.change {
            CdcChange::Insert { rowid, after } => {
                (OperationMode::INSERT, rowid, None, reg(after), None)
            }
            CdcChange::Delete { rowid, before } => {
                (OperationMode::DELETE, rowid, reg(before), None, None)
            }
            CdcChange::Update {
                rowid,
                before,
                after,
                updates,
                source,
            } => (
                OperationMode::UPDATE(source),
                rowid,
                reg(before),
                reg(after),
                reg(updates),
            ),
        };
        emit_cdc_insns(
            program,
            self.resolver,
            mode,
            self.cdc.cursor,
            rowid.reg,
            before,
            after,
            updates,
            self.table_name,
        )
    }
}

/// Where the lowering of [`DeleteRow`] takes the rowid of the index keys.
#[derive(Debug, Clone, Copy)]
pub enum EntryRowid {
    /// It reads the rowid from the table cursor. Sites: DELETE.
    FromCursor,
    /// It copies the rowid of the operation. Sites: the REPLACE deletes of
    /// INSERT and UPDATE.
    Known,
}

/// How the delete of [`DeleteRow`] counts.
#[derive(Debug, Clone, Copy)]
pub enum DeleteCounts {
    /// As a deleted row. Sites: DELETE.
    AsDelete,
    /// As a part of the statement that replaces the row: the statement
    /// counts its own row, not this one. Sites: the REPLACE deletes of
    /// INSERT and UPDATE.
    AsPartOfUpdate,
}

/// When the actions of the foreign keys (CASCADE, SET NULL, SET DEFAULT)
/// run.
#[derive(Debug, Clone, Copy)]
pub enum FireActions {
    /// Right after the delete of the row. Sites: the REPLACE deletes.
    AfterDelete,
    /// The site runs them with [`FireFkActions`]. Sites: DELETE, which
    /// gives the RETURNING row between the delete and the actions.
    BySite,
}

/// What [`DeleteRow`] does for the foreign keys of the table.
pub struct ForeignKeysOnDelete<'a> {
    pub connection: &'a Arc<Connection>,
    pub namespace: NamespaceRef,
    pub fire: FireActions,
}

/// The foreign key actions that a [`DeleteRow`] with [`FireActions::BySite`]
/// prepared. It is empty for each other [`DeleteRow`].
#[must_use = "FireFkActions must run the prepared actions"]
pub struct PendingFkActions(ForeignKeyActions<PreparedFkDeleteAction>);

/// Deletes the row that the table cursor `cursor` is on, with its entry in
/// each index of `indexes`.
///
/// The order is the order of SQLite: the checks and the counters of the
/// foreign keys, the index entries in the order of `indexes`, the CDC row,
/// the row itself, and then the actions of the foreign keys.
pub struct DeleteRow<'a, 'r, 's> {
    pub cursor: OpenCursor,
    pub table_name: &'a str,
    pub columns: &'a [Column],
    /// The id of the table in `tables`.
    pub table_id: TableInternalId,
    pub tables: &'a mut TableReferences,
    /// The rowid of the row.
    pub rowid: Val,
    /// Each index that has an entry of the row, with its cursor. DELETE
    /// leaves out the index that it iterates, and deletes that entry
    /// itself, after the row.
    pub indexes: &'a [(Arc<Index>, OpenCursor)],
    pub entry_rowid: EntryRowid,
    /// The cursor of the CDC table, when the connection captures changes
    /// of this table.
    pub cdc: Option<OpenCursor>,
    pub counts: DeleteCounts,
    /// `None` for a table that is not a B-tree table.
    pub foreign_keys: Option<ForeignKeysOnDelete<'a>>,
    /// A flag that the lowering sets to 1 after the delete and the foreign
    /// key actions. Sites: the REPLACE deletes, for the second uniqueness
    /// check that a statement runs when a REPLACE delete ran.
    pub then_set: Option<Val>,
    pub resolver: &'r mut Resolver<'s>,
}

impl Operation for DeleteRow<'_, '_, '_> {
    type Output = Result<PendingFkActions>;

    fn lower(self, program: &mut ProgramBuilder) -> Result<PendingFkActions> {
        let foreign_keys = self
            .foreign_keys
            .filter(|foreign_keys| foreign_keys.connection.foreign_keys_enabled());
        // The foreign key checks of the row: the counters of its own child
        // keys, and the checks and actions of the keys that name its table.
        let prepared = match &foreign_keys {
            None => ForeignKeyActions::default(),
            Some(foreign_keys) => ForeignKeyActions::prepare_fk_delete_actions(
                program,
                self.resolver,
                self.table_name,
                self.cursor.cursor,
                self.rowid.reg,
                foreign_keys.namespace,
            )?,
        };

        for (index, index_cursor) in self.indexes {
            let member = InIndex {
                index,
                row: RowSource::Cursor(CursorRow {
                    cursor: self.cursor,
                    table_id: self.table_id,
                    tables: &mut *self.tables,
                }),
                resolver: &*self.resolver,
            }
            .lower(program)?;
            let guard = SkipUnlessMember(member).lower(program);
            let key = IndexKey {
                index,
                of: KeyOf::Cursor {
                    row: CursorRow {
                        cursor: self.cursor,
                        table_id: self.table_id,
                        tables: &mut *self.tables,
                    },
                    rowid: match self.entry_rowid {
                        EntryRowid::FromCursor => RowidOf::Cursor,
                        EntryRowid::Known => RowidOf::Known(self.rowid),
                    },
                },
                resolver: &*self.resolver,
            }
            .lower(program)?;
            DeleteIndexEntry {
                cursor: *index_cursor,
                key,
            }
            .lower(program);
            EndGuard(guard).lower(program);
        }

        // The CDC row needs the row as it is before the delete.
        if let Some(cdc) = self.cdc {
            let before = CdcBeforeImage {
                cursor: self.cursor,
                columns: self.columns,
                rowid: self.rowid,
                resolver: &*self.resolver,
            }
            .lower(program)?;
            CdcRow {
                cdc,
                change: CdcChange::Delete {
                    rowid: self.rowid,
                    before,
                },
                table_name: self.table_name,
                resolver: &*self.resolver,
            }
            .lower(program)?;
        }

        program.emit_insn(Insn::Delete {
            cursor_id: self.cursor.cursor,
            table_name: self.table_name.to_string(),
            is_part_of_update: matches!(self.counts, DeleteCounts::AsPartOfUpdate),
        });

        let pending = match &foreign_keys {
            Some(foreign_keys) if matches!(foreign_keys.fire, FireActions::AfterDelete) => {
                prepared.fire_prepared_fk_delete_actions(
                    program,
                    self.resolver,
                    foreign_keys.connection,
                    foreign_keys.namespace.database_id,
                )?;
                ForeignKeyActions::default()
            }
            _ => prepared,
        };
        if let Some(flag) = self.then_set {
            program.emit_insn(Insn::Integer {
                value: 1,
                dest: flag.reg,
            });
        }
        Ok(PendingFkActions(pending))
    }
}

/// Runs the foreign key actions that a [`DeleteRow`] prepared. The parent
/// row is deleted at this point, so a trigger that an action fires does not
/// see it.
pub struct FireFkActions<'a, 'r, 's> {
    pub pending: PendingFkActions,
    pub connection: &'a Arc<Connection>,
    pub database_id: usize,
    pub resolver: &'r mut Resolver<'s>,
}

impl Operation for FireFkActions<'_, '_, '_> {
    type Output = Result<()>;

    fn lower(self, program: &mut ProgramBuilder) -> Result<()> {
        self.pending.0.fire_prepared_fk_delete_actions(
            program,
            self.resolver,
            self.connection,
            self.database_id,
        )
    }
}

/// Where the program of a trigger goes when its body runs RAISE(IGNORE).
pub enum OnIgnore {
    /// To a place of the statement that leaves the row. Sites: each BEFORE
    /// trigger, and the AFTER triggers of DELETE.
    JumpTo(Target),
    /// To the end of the triggers of this operation: the rest of the work
    /// for the row still runs. Sites: the AFTER triggers of INSERT, UPDATE
    /// and the DO UPDATE of an UPSERT.
    EndTriggers,
}

/// Runs the programs of `triggers` for one row, in their order.
///
/// `new` and `old` are the rows that the trigger bodies see as NEW and OLD.
/// The lowering decodes the values of custom types for the bodies, in new
/// registers. The registers of the rows stay in use while a program runs.
pub struct FireTriggers<'a, 'r, 's> {
    pub triggers: Vec<Arc<Trigger>>,
    pub table: &'a Arc<BTreeTable>,
    pub new: Option<RowImage>,
    /// Which values of `new` are stored values, which the lowering decodes.
    /// The values of `old` are always stored values.
    pub new_form: DmlRowForm,
    pub old: Option<RowImage>,
    /// `Some` gives the statements of the trigger bodies this conflict
    /// mode in place of their own. The site decides it: INSERT and UPDATE
    /// give the mode of the statement, the DO UPDATE of an UPSERT gives
    /// ABORT, DELETE gives `None`.
    pub override_conflict: Option<ResolveType>,
    pub on_ignore: OnIgnore,
    pub connection: &'a Arc<Connection>,
    pub namespace: NamespaceRef,
    pub resolver: &'r mut Resolver<'s>,
}

impl Operation for FireTriggers<'_, '_, '_> {
    type Output = Result<()>;

    fn lower(self, program: &mut ProgramBuilder) -> Result<()> {
        let registers = |row: RowImage| {
            let mut registers = row.columns;
            registers.push(row.rowid);
            registers
        };
        let context = TriggerContext::new(
            self.table.clone(),
            self.new.map(registers),
            self.new_form,
            self.old.map(registers),
        );
        let context = match self.override_conflict {
            Some(mode) => context.with_override_conflict(mode),
            None => context,
        };
        let (ignore_target, end) = match self.on_ignore {
            OnIgnore::JumpTo(target) => (target.label, None),
            OnIgnore::EndTriggers => {
                let end = program.allocate_label();
                (end, Some(end))
            }
        };
        for trigger in self.triggers {
            fire_trigger(
                program,
                self.resolver,
                trigger,
                &context,
                self.connection,
                self.namespace,
                ignore_target,
            )?;
        }
        if let Some(end) = end {
            program.preassign_label_to_next_insn(end);
        }
        Ok(())
    }
}

/// Makes the table record of a row: the values of the columns that the
/// table stores, with the affinities of the columns. A virtual generated
/// column has no place in the record.
///
/// The statements do not write the record right away. INSERT checks the
/// foreign keys and writes the index entries first. UPDATE seeks the row
/// again and reads the CDC image first. So the write is [`WriteRow`].
pub struct RowRecord<'a, C: IntoIterator<Item = &'a Column>> {
    /// The columns of the row, in the order of its registers.
    pub columns: C,
    /// The first register of the row.
    pub first_column: Val,
    pub place: RecordPlace,
}

impl<'a, C: IntoIterator<Item = &'a Column>> Operation for RowRecord<'a, C> {
    type Output = Val;

    fn lower(self, program: &mut ProgramBuilder) -> Val {
        let reg = match self.place {
            RecordPlace::New => program.alloc_register(),
            RecordPlace::Declared(record) => record.reg,
        };
        emit_make_record(program, self.columns, self.first_column.reg, reg);
        Val { reg }
    }
}

/// What [`WriteRow`] does with the row that the new record replaces.
pub enum OldRow<'a> {
    /// The table has no such row: the write is an insert, and its rowid
    /// becomes the last inserted rowid. With `cursor_moved`, the write
    /// seeks first, because a REPLACE delete can have moved the cursor.
    /// Sites: INSERT.
    None { cursor_moved: bool },
    /// The old row has the same rowid and the cursor is on it. The write
    /// overwrites it. Sites: UPDATE and the DO UPDATE of an UPSERT, when
    /// the rowid does not change.
    Overwrite,
    /// As [`OldRow::Overwrite`], but the lowering deletes the old row first.
    /// MVCC needs the two steps to make a new version of the row. Sites:
    /// UPDATE on an MVCC database. The DO UPDATE of an UPSERT does not do
    /// this.
    DeleteFirst { table_name: &'a str },
    /// The rowid changes, or the cursor is not known to be on the old row:
    /// the lowering deletes the old row, and the write seeks the new
    /// rowid. Sites: UPDATE, the DO UPDATE of an UPSERT.
    Move { table_name: &'a str },
}

/// What the lowering of [`WriteRow`] does to the table cursor before the
/// write.
pub enum BeforeWrite {
    Nothing,
    /// It finishes a seek of the table cursor that an index scan deferred.
    /// Sites: UPDATE, when it iterates an index and read no column from the
    /// table for the new record.
    FinishDeferredSeek,
}

/// Writes the record `record` as the row with the rowid `rowid` of the
/// table of `cursor`.
pub struct WriteRow<'a> {
    pub cursor: OpenCursor,
    pub rowid: Val,
    pub record: Val,
    pub old_row: OldRow<'a>,
    pub before: BeforeWrite,
    /// The name that the change is counted under.
    pub changed_table: &'a str,
}

impl Operation for WriteRow<'_> {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        let cursor = self.cursor.cursor;
        match self.before {
            BeforeWrite::Nothing => {}
            BeforeWrite::FinishDeferredSeek => {
                program.emit_insn(Insn::FinishSeek { cursor_id: cursor });
            }
        }
        let flag = match self.old_row {
            OldRow::None {
                cursor_moved: false,
            } => InsertFlags::new().set_last_rowid(),
            OldRow::None { cursor_moved: true } => {
                InsertFlags::new().set_last_rowid().require_seek()
            }
            OldRow::Overwrite => InsertFlags::new(),
            OldRow::DeleteFirst { table_name } => {
                program.emit_insn(Insn::Delete {
                    cursor_id: cursor,
                    table_name: table_name.to_string(),
                    is_part_of_update: true,
                });
                InsertFlags::new()
            }
            OldRow::Move { table_name } => {
                program.emit_insn(Insn::Delete {
                    cursor_id: cursor,
                    table_name: table_name.to_string(),
                    is_part_of_update: true,
                });
                InsertFlags::new().require_seek().update_rowid_change()
            }
        };
        program.emit_insn(Insn::Insert {
            cursor,
            key_reg: self.rowid.reg,
            record_reg: self.record.reg,
            flag,
            table_name: self.changed_table.to_string(),
        });
    }
}

fn lower_on_error(program: &ProgramBuilder, on_error: OnError) -> Option<ResolveType> {
    match on_error {
        OnError::OfMode(mode) => program.constraint_halt_on_error(mode),
        OnError::Given(mode) => mode,
        OnError::Unnamed => None,
    }
}

fn lower_not_null_halt(
    program: &mut ProgramBuilder,
    table: &str,
    column: &str,
    value: Val,
    report: NotNullReport<'_>,
    on_error: Option<ResolveType>,
) -> Result<()> {
    // The test runs for each row. So the decode of the reported row is on
    // the path of a NULL only.
    let value_not_null = program.allocate_label();
    let constraint_info = match report {
        NotNullReport::TextOnly => None,
        NotNullReport::Column => Some(ConstraintInfo::not_null(table, column.to_string())),
        NotNullReport::Row {
            values,
            names,
            decode,
        } => {
            let mut constraint_info = ConstraintInfo {
                kind: crate::ConstraintKind::NotNull,
                constraint_name: None,
                index_name: None,
                table_name: table.to_string(),
                column_names: vec![column.to_string()],
                violation_regs: values.iter().map(|value| value.reg).collect(),
                row_col_names: names,
                parent_table: None,
            };
            if let Some((resolver, decoded_table)) = decode {
                program.emit_insn(Insn::NotNull {
                    reg: value.reg,
                    target_pc: value_not_null,
                });
                emit_constraint_values_decode(
                    program,
                    resolver,
                    decoded_table,
                    &mut constraint_info,
                )?;
            }
            Some(constraint_info)
        }
    };
    program.emit_insn(Insn::HaltIfNull {
        constraint_info: constraint_info.map(Box::new),
        target_reg: value.reg,
        err_code: SQLITE_CONSTRAINT_NOTNULL,
        description: format!("{table}.{column}"),
        on_error,
    });
    program.preassign_label_to_next_insn(value_not_null);
    Ok(())
}

/// Builds the error info for a child row with no parent row, and emits the
/// decode of the key values that it reports.
fn lower_child_key_report(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    child_table: &BTreeTable,
    fk: &ForeignKey,
    key: Vec<Val>,
) -> Result<ConstraintInfo> {
    let mut info = ConstraintInfo::fk(
        &child_table.name.to_ascii_lowercase(),
        fk.constraint_name.clone(),
        fk.child_columns.to_vec(),
        key.iter().map(|value| value.reg).collect(),
        fk.parent_table.as_str().to_string(),
    );
    emit_constraint_values_decode(program, resolver, child_table, &mut info)?;
    Ok(info)
}

/// Copies the key `key` to new registers that follow each other and applies
/// the affinities of the columns of `index`, which is an index of `table`.
/// Gives the first register.
fn lower_probe_key(
    program: &mut ProgramBuilder,
    key: &[Val],
    index: &Index,
    table: &BTreeTable,
) -> usize {
    let probe = program.alloc_registers(key.len());
    for (offset, value) in key.iter().enumerate() {
        program.emit_insn(Insn::Copy {
            src_reg: value.reg,
            dst_reg: probe + offset,
            extra_amount: 0,
        });
    }
    if let Some(count) = NonZeroUsize::new(key.len()) {
        program.emit_insn(Insn::Affinity {
            start_reg: probe,
            count,
            affinities: build_index_affinity_string(index, table),
        });
    }
    probe
}

/// Visits the entries of the child index whose first columns are equal to
/// the key in `probe`.
fn lower_children_by_index(
    program: &mut ProgramBuilder,
    cursor: usize,
    probe: usize,
    columns: usize,
    on_match: FkStep<'_>,
) -> Result<()> {
    let done = program.allocate_label();
    program.emit_insn(Insn::SeekGE {
        is_index: true,
        cursor_id: cursor,
        start_reg: probe,
        num_regs: columns,
        target_pc: done,
        eq_only: true,
        null_matching_mask: Default::default(),
    });

    let loop_top = program.allocate_label();
    program.preassign_label_to_next_insn(loop_top);
    program.emit_insn(Insn::IdxGT {
        cursor_id: cursor,
        start_reg: probe,
        num_regs: columns,
        target_pc: done,
    });

    let next_row = program.allocate_label();
    on_match.lower(program)?;

    program.preassign_label_to_next_insn(next_row);
    program.emit_insn(Insn::Next {
        cursor_id: cursor,
        pc_if_next: loop_top,
        fullscan: false,
        is_index: false,
    });

    program.preassign_label_to_next_insn(done);
    program.emit_insn(Insn::Close { cursor_id: cursor });
    Ok(())
}

/// Scans the child table and visits each row whose child key is equal to
/// the key `key`. A row with a NULL in its child key has no parent and is
/// not visited.
fn lower_children_by_scan(
    program: &mut ProgramBuilder,
    fk: &ResolvedFkRef,
    key: Vals,
    db: usize,
    resolver: &Resolver,
    on_match: FkStep<'_>,
) -> Result<()> {
    let child_table = &fk.child_table;
    let child_positions = fk
        .fk
        .child_columns
        .iter()
        .map(|name| {
            child_table
                .get_column(name)
                .map(|(position, _)| position)
                .ok_or_else(|| LimboError::InternalError(format!("child col {name} missing")))
        })
        .collect::<Result<Vec<_>>>()?;
    let some_fk_cols_are_virtual = child_positions
        .iter()
        .any(|&position| child_table.columns()[position].is_virtual_generated());

    let cursor = open_read_table(program, child_table, db);
    let done = program.allocate_label();
    program.emit_insn(Insn::Rewind {
        cursor_id: cursor,
        pc_if_empty: done,
    });

    let loop_top = program.allocate_label();
    program.preassign_label_to_next_insn(loop_top);
    let next_row = program.allocate_label();

    let dml_ctx = some_fk_cols_are_virtual
        .then(|| {
            let child_rowid = program.alloc_register();
            program.emit_insn(Insn::RowId {
                cursor_id: cursor,
                dest: child_rowid,
            });
            emit_columns_and_dependencies(
                program,
                child_table,
                cursor,
                child_rowid,
                child_positions.iter().copied(),
                resolver,
            )
        })
        .transpose()?;

    // Compare each column of the child key with its part of the parent key.
    for (offset, &position) in child_positions.iter().enumerate() {
        let value = program.alloc_register();
        if let Some(ref ctx) = dml_ctx {
            program.emit_insn(Insn::Copy {
                src_reg: ctx.to_column_reg(position),
                dst_reg: value,
                extra_amount: 0,
            });
        } else {
            emit_stored_column(program, cursor, position, value, resolver)?;
        }
        program.emit_insn(Insn::IsNull {
            reg: value,
            target_pc: next_row,
        });

        let equal = program.allocate_label();
        program.emit_insn(Insn::Eq {
            lhs: value,
            rhs: key.start + offset,
            target_pc: equal,
            flags: CmpInsFlags::default().with_affinity(fk.key_affinities[offset]),
            collation: fk.parent_collations[offset].clone(),
        });
        program.emit_insn(Insn::Goto {
            target_pc: next_row,
        });
        program.preassign_label_to_next_insn(equal);
    }

    on_match.lower(program)?;

    program.preassign_label_to_next_insn(next_row);
    program.emit_insn(Insn::Next {
        cursor_id: cursor,
        pc_if_next: loop_top,
        fullscan: false,
        is_index: false,
    });

    program.preassign_label_to_next_insn(done);
    program.emit_insn(Insn::Close { cursor_id: cursor });
    Ok(())
}

fn lower_foreign_key_report(
    program: &mut ProgramBuilder,
    report: ForeignKeyReport<'_>,
) -> Result<Option<Box<ConstraintInfo>>> {
    Ok(match report {
        ForeignKeyReport::TextOnly => None,
        ForeignKeyReport::ChildKey {
            resolver,
            child_table,
            fk,
            key,
        } => Some(Box::new(lower_child_key_report(
            program,
            resolver,
            child_table,
            fk,
            key,
        )?)),
    })
}
