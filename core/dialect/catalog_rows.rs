//! Bytecode that reads and writes the rows of a stored catalog table.
//!
//! A catalog writes its tables with bytecode of its own, which does not
//! maintain their indexes as an INSERT, UPDATE or DELETE statement does.
//! This module is the one place that does: an [`OpenTable`] knows every
//! index of its table, and each write through it changes them all.
//!
//! A caller does not emit the instructions. It says what the statement does
//! to the table, as a value, and `emit` turns that into bytecode:
//!
//! ```ignore
//! table
//!     .scan()
//!     .filter(col(NAME_COLUMN).eq(name))
//!     .delete()
//!     .then_apply(Dropped, [rowid()])
//!     .emit(program);
//! ```
//!
//! The parts are:
//! - a source of rows: [`OpenTable::scan`] or [`OpenTable::by_rowid`], with
//!   [`Rows::filter`];
//! - what to do with each row: [`Rows::delete`], [`Rows::update`], or one of
//!   several with [`Rows::case`];
//! - the values of all of them, each a [`Val`]: a literal, a column of the
//!   row, or its rowid;
//! - [`Plan::then_apply`], which makes the same change to the in-memory
//!   catalog with values of the row.
//!
//! [`OpenTable::insert`] adds a row in the same way. The caller never sees a
//! register, a label or a cursor.

use crate::{
    dialect::CatalogApply,
    namespace::NamespaceId,
    schema::{BTreeTable, Index, Schema},
    vdbe::{
        builder::{CursorType, ProgramBuilder},
        insn::{to_u32, CmpInsFlags, IdxInsertFlags, InsertFlags, Insn, RegisterOrLiteral},
        BranchOffset,
    },
    CollationSeq, LimboError, Result, MAIN_DB_ID, SQLITE_CONSTRAINT_UNIQUE, SQLITE_ERROR,
};
use std::sync::Arc;

/// A table of the main database that is open for writing, with all its
/// indexes.
pub struct OpenTable {
    table: Arc<BTreeTable>,
    cursor_id: usize,
    indexes: Vec<OpenIndex>,
    /// The position of the column that is the rowid, if the table has one.
    rowid_alias: Option<usize>,
}

struct OpenIndex {
    index: Arc<Index>,
    cursor_id: usize,
}

impl OpenTable {
    /// Opens the table `name` of the root namespace and its indexes for
    /// writing. Returns None when the schema has no such table.
    pub fn open_for_write(
        program: &mut ProgramBuilder,
        schema: &Schema,
        name: &str,
    ) -> Result<Option<Self>> {
        let Some(table) = schema.get_btree_table(NamespaceId::ROOT, name) else {
            return Ok(None);
        };
        let indexes: Vec<Arc<Index>> = schema
            .get_indices(NamespaceId::ROOT, name)
            .cloned()
            .collect();
        for index in &indexes {
            refuse_index_without_plain_keys(index)?;
        }

        let cursor_id = program.alloc_cursor_id(CursorType::BTreeTable(Arc::clone(&table)));
        program.emit_insn(Insn::OpenWrite {
            cursor_id,
            root_page: RegisterOrLiteral::Literal(table.root_page),
            db: MAIN_DB_ID,
        });
        let mut open_indexes = Vec::with_capacity(indexes.len());
        for index in indexes {
            let cursor_id = program.alloc_cursor_index(None, &index)?;
            program.emit_insn(Insn::OpenWrite {
                cursor_id,
                root_page: RegisterOrLiteral::Literal(index.root_page),
                db: MAIN_DB_ID,
            });
            open_indexes.push(OpenIndex { index, cursor_id });
        }
        let rowid_alias = table.get_rowid_alias_column().map(|(position, _)| position);
        Ok(Some(Self {
            table,
            cursor_id,
            indexes: open_indexes,
            rowid_alias,
        }))
    }

    /// Every row of the table, in rowid order.
    pub fn scan(&self) -> Rows<'_> {
        Rows {
            table: self,
            source: Source::Scan,
            filter: None,
            expect_one: None,
        }
    }

    /// The row with the rowid `rowid`, or no row. `rowid` cannot name a
    /// column.
    pub fn by_rowid(&self, rowid: impl Into<Val>) -> Rows<'_> {
        Rows {
            table: self,
            source: Source::ByRowid(rowid.into()),
            filter: None,
            expect_one: None,
        }
    }

    /// A new row, stored under a new rowid. `values` has one value for each
    /// column, in table order, and none of them names a column. The column
    /// that is the rowid takes [`rowid`].
    pub fn insert(&self, values: impl IntoIterator<Item = Val>) -> Insert<'_> {
        Insert {
            table: self,
            values: values.into_iter().collect(),
            on_duplicate: OnDuplicate::Halt(None),
            apply: None,
        }
    }

    fn column_count(&self) -> usize {
        self.table.columns().len()
    }

    /// Stores the columns in the registers from `first_column_reg` as the
    /// row with the rowid in `rowid_reg`.
    fn emit_write_row(
        &self,
        program: &mut ProgramBuilder,
        first_column_reg: usize,
        rowid_reg: usize,
        flags: InsertFlags,
    ) {
        let record_reg = program.alloc_register();
        program.emit_insn(Insn::MakeRecord {
            start_reg: to_u32(first_column_reg),
            count: to_u32(self.column_count()),
            dest_reg: to_u32(record_reg),
            index_name: None,
            affinity_str: None,
        });
        program.emit_insn(Insn::Insert {
            cursor: self.cursor_id,
            key_reg: rowid_reg,
            record_reg,
            // A catalog row is not a row that the user's statement inserts,
            // so last_insert_rowid() does not see it.
            flag: flags.skip_last_rowid(),
            table_name: self.table.name.clone(),
        });
    }
}

/// Fails for an index whose keys this module cannot build from the columns
/// of a row. Writing the table without maintaining such an index would
/// corrupt it.
fn refuse_index_without_plain_keys(index: &Index) -> Result<()> {
    let plain = index.index_method.is_none()
        && index.where_clause.is_none()
        && index.has_rowid
        && index.columns.iter().all(|column| column.expr.is_none());
    if plain {
        return Ok(());
    }
    Err(LimboError::Corrupt(format!(
        "the index {} of the catalog table {} is not an index on columns only",
        index.name, index.table_name
    )))
}

/// See [`OpenTable::insert`].
pub struct Insert<'t> {
    table: &'t OpenTable,
    values: Vec<Val>,
    on_duplicate: OnDuplicate,
    apply: Option<Apply>,
}

impl Insert<'_> {
    /// The description of the error when a unique index already has the key
    /// of the row.
    pub fn duplicate_error(mut self, description: String) -> Self {
        self.on_duplicate = OnDuplicate::Halt(Some(description));
        self
    }

    /// After the insert, makes the change `apply` to the in-memory catalog.
    /// In `values`, a column is the value that the row got, and [`rowid`]
    /// is its new rowid.
    pub fn then_apply(
        mut self,
        apply: impl CatalogApply + 'static,
        values: impl IntoIterator<Item = Val>,
    ) -> Self {
        self.apply = Some(Apply::new(apply, values));
        self
    }

    /// Emits the bytecode. The checks of all unique indexes come first,
    /// then the index entries, then the row, as in the bytecode of an
    /// INSERT statement.
    pub fn emit(self, program: &mut ProgramBuilder) {
        let table = self.table;
        let column_count = table.column_count();
        assert_eq!(
            self.values.len(),
            column_count,
            "{} takes one value for each column",
            table.table.name
        );
        let rowid_reg = program.alloc_register();
        program.emit_insn(Insn::NewRowid {
            cursor: table.cursor_id,
            rowid_reg,
            prev_largest_reg: 0,
        });
        let first_column_reg = program.alloc_registers(column_count);
        let mut no_row = RowRegs::without_row(table);
        for (column, value) in self.values.iter().enumerate() {
            let dest = first_column_reg + column;
            if table.rowid_alias == Some(column) {
                assert!(
                    matches!(value.0, ValKind::Rowid),
                    "the rowid column of {} takes rowid()",
                    table.table.name
                );
                // The record stores NULL for the column that is the rowid.
                program.emit_null(dest, None);
            } else {
                no_row.eval_into(program, value, dest);
            }
        }

        let mut row = RowRegs::of_new_row(table, rowid_reg, first_column_reg);
        let key_regs: Vec<usize> = table
            .indexes
            .iter()
            .map(|open_index| {
                let key_reg = row.emit_key(program, open_index);
                open_index.emit_duplicate_check(program, key_reg, &self.on_duplicate);
                key_reg
            })
            .collect();
        for (open_index, key_reg) in table.indexes.iter().zip(key_regs) {
            open_index.emit_insert(program, key_reg);
        }
        table.emit_write_row(program, first_column_reg, rowid_reg, InsertFlags::new());
        if let Some(apply) = self.apply {
            let value_regs = apply.eval(program, &mut row);
            apply.emit(program, value_regs);
        }
    }
}

/// Rows of an [`OpenTable`]. It becomes a [`Plan`] when it gets what to do
/// with each row.
pub struct Rows<'t> {
    table: &'t OpenTable,
    source: Source,
    filter: Option<Pred>,
    expect_one: Option<String>,
}

enum Source {
    Scan,
    ByRowid(Val),
}

impl<'t> Rows<'t> {
    /// The rows for which `pred` holds too.
    pub fn filter(mut self, pred: Pred) -> Self {
        self.filter = Some(match self.filter {
            Some(filter) => filter.and(pred),
            None => pred,
        });
        self
    }

    /// The plan stops after the first row that it changes. When it changes
    /// no row, the statement halts with `description`.
    pub fn expect_one(mut self, description: String) -> Self {
        self.expect_one = Some(description);
        self
    }

    /// Deletes each row and its key in every index.
    pub fn delete(self) -> Plan<'t> {
        self.plan(None, Action::Delete)
    }

    /// Changes each row as `update` says.
    pub fn update(self, update: Update) -> Plan<'t> {
        self.plan(None, Action::Update(update))
    }

    /// Does `action` with each row for which `when` holds. [`Plan::case`]
    /// adds what to do with the other rows.
    pub fn case(self, when: Pred, action: impl Into<Action>) -> Plan<'t> {
        self.plan(Some(when), action.into())
    }

    fn plan(self, when: Option<Pred>, action: Action) -> Plan<'t> {
        Plan {
            rows: self,
            arms: vec![Arm {
                when,
                action,
                apply: None,
            }],
        }
    }
}

/// What a statement does to rows of an [`OpenTable`]. A row gets the action
/// of the first case whose condition holds, and stays as it is when none
/// does.
pub struct Plan<'t> {
    rows: Rows<'t>,
    arms: Vec<Arm>,
}

struct Arm {
    when: Option<Pred>,
    action: Action,
    apply: Option<Apply>,
}

impl Plan<'_> {
    /// Does `action` with each row for which `when` holds and no earlier
    /// condition did.
    pub fn case(mut self, when: Pred, action: impl Into<Action>) -> Self {
        self.arms.push(Arm {
            when: Some(when),
            action: action.into(),
            apply: None,
        });
        self
    }

    /// After the action of the last case, makes the change `apply` to the
    /// in-memory catalog. `values` are of the row as it was before the
    /// action.
    pub fn then_apply(
        mut self,
        apply: impl CatalogApply + 'static,
        values: impl IntoIterator<Item = Val>,
    ) -> Self {
        let arm = self.arms.last_mut().expect("a plan has a case");
        arm.apply = Some(Apply::new(apply, values));
        self
    }

    /// Emits the bytecode.
    pub fn emit(self, program: &mut ProgramBuilder) {
        let Rows {
            table,
            source,
            mut filter,
            expect_one,
        } = self.rows;
        let mut arms = self.arms;
        // A value that is the same for every row is set once, before the
        // loop.
        let mut no_row = RowRegs::without_row(table);
        if let Some(filter) = &mut filter {
            filter.hoist_constants(program, &mut no_row);
        }
        for arm in &mut arms {
            if let Some(when) = &mut arm.when {
                when.hoist_constants(program, &mut no_row);
            }
        }

        // Where the bytecode of a row jumps when it is done with the row.
        let leave_row = program.allocate_label();
        // Where a scan jumps when it has no row left.
        let loop_end = program.allocate_label();
        // Where the plan jumps when it is done with all rows.
        let done = program.allocate_label();
        let mut row;
        let loop_start = match &source {
            Source::Scan => {
                program.emit_insn(Insn::Rewind {
                    cursor_id: table.cursor_id,
                    pc_if_empty: loop_end,
                });
                let loop_start = program.allocate_label();
                program.preassign_label_to_next_insn(loop_start);
                row = RowRegs::of_stored_row(table, None);
                Some(loop_start)
            }
            Source::ByRowid(rowid) => {
                let rowid_reg = no_row.eval(program, rowid);
                program.emit_insn(Insn::NotExists {
                    cursor: table.cursor_id,
                    rowid_reg,
                    target_pc: leave_row,
                });
                row = RowRegs::of_stored_row(table, Some(rowid_reg));
                None
            }
        };

        if let Some(filter) = &filter {
            filter.emit_jump_if_false(program, &mut row, leave_row);
        }
        let arm_count = arms.len();
        for (position, arm) in arms.into_iter().enumerate() {
            let next_arm = program.allocate_label();
            // Another case can jump around the bytecode of this one, so the
            // registers that it sets are not known after it.
            row.scoped(|row| {
                if let Some(when) = &arm.when {
                    when.emit_jump_if_false(program, row, next_arm);
                }
                let value_regs = arm.apply.as_ref().map(|apply| apply.eval(program, row));
                arm.action.emit(program, row);
                if let (Some(apply), Some(value_regs)) = (arm.apply, value_regs) {
                    apply.emit(program, value_regs);
                }
            });
            if expect_one.is_some() {
                program.emit_insn(Insn::Goto { target_pc: done });
            } else if position + 1 < arm_count {
                program.emit_insn(Insn::Goto {
                    target_pc: leave_row,
                });
            }
            program.preassign_label_to_next_insn(next_arm);
        }

        program.preassign_label_to_next_insn(leave_row);
        if let Some(loop_start) = loop_start {
            program.emit_insn(Insn::Next {
                cursor_id: table.cursor_id,
                pc_if_next: loop_start,
                fullscan: false,
                is_index: false,
            });
        }
        program.preassign_label_to_next_insn(loop_end);
        if let Some(description) = expect_one {
            program.emit_halt_err(SQLITE_ERROR, description);
        }
        program.preassign_label_to_next_insn(done);
    }
}

/// What a [`Plan`] does with a row.
pub enum Action {
    /// Deletes the row and its key in every index.
    Delete,
    Update(Update),
}

impl From<Update> for Action {
    fn from(update: Update) -> Self {
        Self::Update(update)
    }
}

impl Action {
    fn emit(self, program: &mut ProgramBuilder, row: &mut RowRegs<'_>) {
        match self {
            Self::Delete => emit_delete(program, row),
            Self::Update(update) => update.emit(program, row),
        }
    }
}

fn emit_delete(program: &mut ProgramBuilder, row: &mut RowRegs<'_>) {
    let table = row.table;
    for open_index in &table.indexes {
        let key_reg = row.emit_key(program, open_index);
        open_index.emit_delete(program, key_reg);
    }
    program.emit_insn(Insn::Delete {
        cursor_id: table.cursor_id,
        table_name: table.table.name.clone(),
        // Marked as part of an update so that changes() does not count a
        // catalog row.
        is_part_of_update: true,
    });
}

/// New values for columns of a row. The other columns keep their values,
/// and the rowid cannot change. Each index on a changed column loses the
/// old key of the row and gets the new one.
pub struct Update {
    /// The position of a column and its new value, which can name the
    /// columns of the row as they were.
    changes: Vec<(usize, Val)>,
    on_duplicate: OnDuplicate,
}

impl Update {
    /// The column at `column` gets `value`.
    pub fn set(column: usize, value: impl Into<Val>) -> Self {
        Self {
            changes: vec![(column, value.into())],
            on_duplicate: OnDuplicate::Halt(None),
        }
    }

    /// The column at `column` gets `value` too.
    pub fn and_set(mut self, column: usize, value: impl Into<Val>) -> Self {
        self.changes.push((column, value.into()));
        self
    }

    /// The description of the error when a unique index already has the new
    /// key of the row.
    pub fn duplicate_error(mut self, description: String) -> Self {
        self.on_duplicate = OnDuplicate::Halt(Some(description));
        self
    }

    /// Adds the new key to a unique index without a check. For a statement
    /// that leaves no duplicate when it ends, but has one between two of
    /// its writes.
    pub fn unchecked(mut self) -> Self {
        self.on_duplicate = OnDuplicate::Unchecked;
        self
    }

    fn emit(self, program: &mut ProgramBuilder, row: &mut RowRegs<'_>) {
        let table = row.table;
        for (column, _) in &self.changes {
            assert!(
                table.rowid_alias != Some(*column),
                "an update of {} cannot change the rowid",
                table.table.name
            );
        }
        let changed_indexes: Vec<&OpenIndex> = table
            .indexes
            .iter()
            .filter(|open_index| {
                open_index.index.columns.iter().any(|index_column| {
                    self.changes
                        .iter()
                        .any(|(column, _)| *column == index_column.pos_in_table)
                })
            })
            .collect();
        for open_index in &changed_indexes {
            let key_reg = row.emit_key(program, open_index);
            open_index.emit_delete(program, key_reg);
        }

        let rowid_reg = row.rowid(program);
        let column_count = table.column_count();
        let first_column_reg = program.alloc_registers(column_count);
        for column in 0..column_count {
            let dest = first_column_reg + column;
            let change = self.changes.iter().find(|(changed, _)| *changed == column);
            if let Some((_, value)) = change {
                row.eval_into(program, value, dest);
            } else if table.rowid_alias == Some(column) {
                program.emit_null(dest, None);
            } else {
                row.eval_into(program, &col(column), dest);
            }
        }

        let mut new_row = RowRegs::of_new_row(table, rowid_reg, first_column_reg);
        for open_index in &changed_indexes {
            let key_reg = new_row.emit_key(program, open_index);
            open_index.emit_duplicate_check(program, key_reg, &self.on_duplicate);
            open_index.emit_insert(program, key_reg);
        }
        // The row keeps its rowid, so the insert writes over it. No row is
        // added, so the change counts stay as they are.
        table.emit_write_row(
            program,
            first_column_reg,
            rowid_reg,
            InsertFlags::new().skip_all_change_counts(),
        );
    }
}

/// What a write does about a row that has the key of another row in a
/// unique index.
enum OnDuplicate {
    /// Halts with this description, or one that names the index, and the
    /// code of a unique constraint.
    Halt(Option<String>),
    Unchecked,
}

impl OpenIndex {
    /// The number of registers of a key: the columns of the index and the
    /// rowid.
    fn key_len(&self) -> usize {
        self.index.columns.len() + 1
    }

    /// Halts when the index is unique and has an entry with the columns of
    /// the key in the registers from `key_reg`.
    fn emit_duplicate_check(
        &self,
        program: &mut ProgramBuilder,
        key_reg: usize,
        on_duplicate: &OnDuplicate,
    ) {
        let OnDuplicate::Halt(description) = on_duplicate else {
            return;
        };
        if !self.index.unique {
            return;
        }
        let description = description.clone().unwrap_or_else(|| {
            format!(
                "{} already has a row with this key of {}",
                self.index.table_name, self.index.name
            )
        });
        let no_conflict = program.allocate_label();
        program.emit_insn(Insn::NoConflict {
            cursor_id: self.cursor_id,
            target_pc: no_conflict,
            record_reg: key_reg,
            num_regs: self.index.columns.len(),
        });
        program.emit_halt_err(SQLITE_CONSTRAINT_UNIQUE, description);
        program.preassign_label_to_next_insn(no_conflict);
    }

    /// Adds the key in the registers from `key_reg` to the index.
    fn emit_insert(&self, program: &mut ProgramBuilder, key_reg: usize) {
        let record_reg = program.alloc_register();
        program.emit_insn(Insn::MakeRecord {
            start_reg: to_u32(key_reg),
            count: to_u32(self.key_len()),
            dest_reg: to_u32(record_reg),
            index_name: Some(self.index.name.clone()),
            affinity_str: None,
        });
        program.emit_insn(Insn::IdxInsert {
            cursor_id: self.cursor_id,
            record_reg,
            unpacked_start: Some(key_reg),
            unpacked_count: Some(to_u32(self.key_len())),
            flags: IdxInsertFlags::new(),
        });
    }

    /// Deletes the key in the registers from `key_reg` from the index. The
    /// key belongs to a stored row, so the index must have it.
    fn emit_delete(&self, program: &mut ProgramBuilder, key_reg: usize) {
        program.emit_insn(Insn::IdxDelete {
            start_reg: key_reg,
            num_regs: self.key_len(),
            cursor_id: self.cursor_id,
            raise_error_if_no_matching_entry: true,
        });
    }
}

/// A change to the in-memory catalog, with the values it reads back.
struct Apply {
    apply: Arc<dyn CatalogApply>,
    values: Vec<Val>,
}

impl Apply {
    fn new(apply: impl CatalogApply + 'static, values: impl IntoIterator<Item = Val>) -> Self {
        Self {
            apply: Arc::new(apply),
            values: values.into_iter().collect(),
        }
    }

    /// Returns the registers of the values, as `row` has them now.
    fn eval(&self, program: &mut ProgramBuilder, row: &mut RowRegs<'_>) -> Vec<usize> {
        self.values
            .iter()
            .map(|value| row.eval(program, value))
            .collect()
    }

    fn emit(self, program: &mut ProgramBuilder, value_regs: Vec<usize>) {
        program.emit_insn(Insn::CatalogApply {
            db: MAIN_DB_ID,
            apply: self.apply,
            value_regs,
        });
    }
}

/// A condition on a row.
pub struct Pred(PredKind);

enum PredKind {
    Compare {
        op: CompareOp,
        lhs: Val,
        rhs: Val,
        collation: CollationSeq,
    },
    And(Box<Pred>, Box<Pred>),
}

#[derive(Clone, Copy)]
enum CompareOp {
    Eq,
    Lt,
    Gt,
}

impl Pred {
    /// Both conditions hold.
    pub fn and(self, other: Pred) -> Self {
        Self(PredKind::And(Box::new(self), Box::new(other)))
    }

    /// Compares text with `collation`. Without it, a comparison is the one
    /// for internal values.
    pub fn collate(mut self, collation: CollationSeq) -> Self {
        self.set_collation(collation);
        self
    }

    fn set_collation(&mut self, new: CollationSeq) {
        match &mut self.0 {
            PredKind::Compare { collation, .. } => *collation = new,
            PredKind::And(left, right) => {
                left.set_collation(new);
                right.set_collation(new);
            }
        }
    }

    fn compare(op: CompareOp, lhs: Val, rhs: Val) -> Self {
        Self(PredKind::Compare {
            op,
            lhs,
            rhs,
            collation: CollationSeq::for_internal_values(),
        })
    }

    /// Sets each value that names no column in a register now, so that the
    /// bytecode of a row does not set it again.
    fn hoist_constants(&mut self, program: &mut ProgramBuilder, no_row: &mut RowRegs<'_>) {
        match &mut self.0 {
            PredKind::Compare { lhs, rhs, .. } => {
                for value in [lhs, rhs] {
                    if value.is_constant() {
                        *value = Val(ValKind::Reg(no_row.eval(program, value)));
                    }
                }
            }
            PredKind::And(left, right) => {
                left.hoist_constants(program, no_row);
                right.hoist_constants(program, no_row);
            }
        }
    }

    /// Jumps to `target` when the condition does not hold for `row`. A
    /// comparison with NULL does not hold.
    fn emit_jump_if_false(
        &self,
        program: &mut ProgramBuilder,
        row: &mut RowRegs<'_>,
        target: BranchOffset,
    ) {
        match &self.0 {
            PredKind::Compare {
                op,
                lhs,
                rhs,
                collation,
            } => {
                let lhs = row.eval(program, lhs);
                let rhs = row.eval(program, rhs);
                let target_pc = target;
                let flags = CmpInsFlags::default().jump_if_null();
                let collation = *collation;
                // The instruction is the opposite comparison, which jumps
                // when this one does not hold.
                program.emit_insn(match op {
                    CompareOp::Eq => Insn::Ne {
                        lhs,
                        rhs,
                        target_pc,
                        flags,
                        collation,
                    },
                    CompareOp::Lt => Insn::Ge {
                        lhs,
                        rhs,
                        target_pc,
                        flags,
                        collation,
                    },
                    CompareOp::Gt => Insn::Le {
                        lhs,
                        rhs,
                        target_pc,
                        flags,
                        collation,
                    },
                });
            }
            PredKind::And(left, right) => {
                left.emit_jump_if_false(program, row, target);
                right.emit_jump_if_false(program, row, target);
            }
        }
    }
}

/// A value that the bytecode computes: a literal, or a value of the row
/// that a [`Plan`] or an [`Insert`] works on.
#[derive(Debug, Clone)]
pub struct Val(ValKind);

#[derive(Debug, Clone)]
enum ValKind {
    Int(i64),
    Text(String),
    Null,
    Column(usize),
    Rowid,
    Plus(Box<Val>, i64),
    /// A register that already holds the value.
    Reg(usize),
}

/// The value of the column at `column` of the row.
pub fn col(column: usize) -> Val {
    Val(ValKind::Column(column))
}

/// The rowid of the row.
pub fn rowid() -> Val {
    Val(ValKind::Rowid)
}

/// The integer `value`.
pub fn int(value: i64) -> Val {
    Val(ValKind::Int(value))
}

/// The text `value`.
pub fn text(value: impl Into<String>) -> Val {
    Val(ValKind::Text(value.into()))
}

/// NULL.
pub fn null() -> Val {
    Val(ValKind::Null)
}

impl From<i64> for Val {
    fn from(value: i64) -> Self {
        int(value)
    }
}

impl From<&str> for Val {
    fn from(value: &str) -> Self {
        text(value)
    }
}

impl From<String> for Val {
    fn from(value: String) -> Self {
        text(value)
    }
}

impl std::ops::Add<i64> for Val {
    type Output = Val;

    fn add(self, amount: i64) -> Val {
        Val(ValKind::Plus(Box::new(self), amount))
    }
}

impl std::ops::Sub<i64> for Val {
    type Output = Val;

    fn sub(self, amount: i64) -> Val {
        self + -amount
    }
}

impl Val {
    /// The value is equal to `other`. NULL is equal to nothing.
    pub fn eq(self, other: impl Into<Val>) -> Pred {
        Pred::compare(CompareOp::Eq, self, other.into())
    }

    /// The value is less than `other`.
    pub fn lt(self, other: impl Into<Val>) -> Pred {
        Pred::compare(CompareOp::Lt, self, other.into())
    }

    /// The value is greater than `other`.
    pub fn gt(self, other: impl Into<Val>) -> Pred {
        Pred::compare(CompareOp::Gt, self, other.into())
    }

    /// Whether the value is the same for every row.
    fn is_constant(&self) -> bool {
        match &self.0 {
            ValKind::Int(_) | ValKind::Text(_) | ValKind::Null | ValKind::Reg(_) => true,
            ValKind::Column(_) | ValKind::Rowid => false,
            ValKind::Plus(value, _) => value.is_constant(),
        }
    }
}

/// The registers that hold values of one row, for the bytecode at one
/// place. A value is read once and its register is kept, so the bytecode
/// that reads it must run before all bytecode that uses the register.
/// [`Self::scoped`] is for bytecode that does not always run.
struct RowRegs<'t> {
    table: &'t OpenTable,
    /// Whether the cursor is on the row, so that a value that has no
    /// register yet can be read.
    stored: bool,
    rowid_reg: Option<usize>,
    column_regs: Vec<Option<usize>>,
}

impl<'t> RowRegs<'t> {
    /// For values that name no column: there is no row.
    fn without_row(table: &'t OpenTable) -> Self {
        Self {
            table,
            stored: false,
            rowid_reg: None,
            column_regs: vec![None; table.column_count()],
        }
    }

    /// The row that the cursor is on. `rowid_reg` holds its rowid when the
    /// cursor was moved to it by rowid.
    fn of_stored_row(table: &'t OpenTable, rowid_reg: Option<usize>) -> Self {
        Self {
            stored: true,
            rowid_reg,
            ..Self::without_row(table)
        }
    }

    /// A row that the bytecode builds: its rowid is in `rowid_reg` and its
    /// columns are in the registers from `first_column_reg`.
    fn of_new_row(table: &'t OpenTable, rowid_reg: usize, first_column_reg: usize) -> Self {
        Self {
            table,
            stored: false,
            rowid_reg: Some(rowid_reg),
            column_regs: (0..table.column_count())
                .map(|column| Some(first_column_reg + column))
                .collect(),
        }
    }

    /// Runs `emit`, whose bytecode other bytecode of the row can jump
    /// around. The registers that it sets are not kept after it.
    fn scoped(&mut self, emit: impl FnOnce(&mut Self)) {
        let rowid_reg = self.rowid_reg;
        let column_regs = self.column_regs.clone();
        emit(self);
        self.rowid_reg = rowid_reg;
        self.column_regs = column_regs;
    }

    /// Fills new registers with the key of the row in `open_index` and
    /// returns the first.
    fn emit_key(&mut self, program: &mut ProgramBuilder, open_index: &OpenIndex) -> usize {
        let key_reg = program.alloc_registers(open_index.key_len());
        for (offset, index_column) in open_index.index.columns.iter().enumerate() {
            self.eval_into(program, &col(index_column.pos_in_table), key_reg + offset);
        }
        self.eval_into(program, &rowid(), key_reg + open_index.index.columns.len());
        key_reg
    }

    /// Sets `dest` to `value`.
    fn eval_into(&mut self, program: &mut ProgramBuilder, value: &Val, dest: usize) {
        match &value.0 {
            ValKind::Int(value) => program.emit_int(*value, dest),
            ValKind::Text(value) => program.emit_string8(value.clone(), dest),
            ValKind::Null => program.emit_null(dest, None),
            ValKind::Plus(value, amount) => {
                self.eval_into(program, value, dest);
                program.emit_insn(Insn::AddImm {
                    register: dest,
                    value: *amount,
                });
            }
            ValKind::Column(_) | ValKind::Rowid | ValKind::Reg(_) => {
                let src_reg = self.eval(program, value);
                program.emit_insn(Insn::Copy {
                    src_reg,
                    dst_reg: dest,
                    extra_amount: 0,
                });
            }
        }
    }

    /// Returns a register that holds `value`. The caller must not change
    /// the register.
    fn eval(&mut self, program: &mut ProgramBuilder, value: &Val) -> usize {
        match &value.0 {
            ValKind::Reg(reg) => *reg,
            ValKind::Rowid => self.rowid(program),
            ValKind::Column(column) => self.column(program, *column),
            ValKind::Int(_) | ValKind::Text(_) | ValKind::Null | ValKind::Plus(..) => {
                let reg = program.alloc_register();
                self.eval_into(program, value, reg);
                reg
            }
        }
    }

    fn column(&mut self, program: &mut ProgramBuilder, column: usize) -> usize {
        if self.table.rowid_alias == Some(column) {
            return self.rowid(program);
        }
        if let Some(reg) = self.column_regs[column] {
            return reg;
        }
        self.assert_stored();
        let reg = program.alloc_register();
        program.emit_column_or_rowid(self.table.cursor_id, column, reg);
        self.column_regs[column] = Some(reg);
        reg
    }

    fn rowid(&mut self, program: &mut ProgramBuilder) -> usize {
        if let Some(reg) = self.rowid_reg {
            return reg;
        }
        self.assert_stored();
        let reg = program.alloc_register();
        program.emit_insn(Insn::RowId {
            cursor_id: self.table.cursor_id,
            dest: reg,
        });
        self.rowid_reg = Some(reg);
        reg
    }

    fn assert_stored(&self) {
        assert!(
            self.stored,
            "a value for {} names a column where there is no row",
            self.table.table.name
        );
    }
}
