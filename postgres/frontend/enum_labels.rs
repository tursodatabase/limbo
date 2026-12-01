//! The rows of `pg_enum` that `CREATE TYPE ... AS ENUM` and `DROP TYPE`
//! write.
//!
//! `pg_enum` is a catalog of [`crate::catalog_table`]: the statements of the
//! engine write its stored table, and the user reads it through its overlay.
//! An oid comes from the next rowid of the table, never below
//! [`FIRST_NORMAL_OBJECT_ID`]. Under MVCC the rowid allocator of a table does
//! not go back when a transaction is rolled back, so an oid that a
//! rolled-back statement took is not given again.
//!
//! The bytecode writes the table through a cursor, which does not maintain
//! the indexes as an INSERT, a DELETE or an UPDATE does. So each row that it
//! writes also gets its keys in the two indexes, and a row that it deletes or
//! changes loses or changes them.

use std::sync::Arc;

use turso_core::ast::{Cmd, CreateTypeBody, Expr, Literal, Stmt};
use turso_core::namespace::NamespaceId;
use turso_core::schema::Schema;
use turso_core::{
    to_u32, CmpInsFlags, CollationSeq, CursorType, InsertFlags, Insn, LimboError, ProgramBuilder,
    RegisterOrLiteral, Result, MAIN_DB_ID,
};
use turso_pg_catalog::{CatalogTable, PgEnum};

use crate::catalog::user_type_oid;
use crate::classes::FIRST_NORMAL_OBJECT_ID;
use crate::unique_index::emit_unique_index_insert;

const TYPID_COLUMN: usize = 1;
const SORTORDER_COLUMN: usize = 2;
const LABEL_COLUMN: usize = 3;
const COLUMN_COUNT: usize = 4;
const LABEL_INDEX: &str = "pg_enum_typid_label_index";
const SORTORDER_INDEX: &str = "pg_enum_typid_sortorder_index";
const INDEX_KEY_LEN: usize = 3;

/// Emits the rows of `pg_enum` for the type `type_name` that the statement
/// `sql` creates. A type that is not an enum has none.
pub(crate) fn emit_create_enum_labels(
    program: &mut ProgramBuilder,
    schema: &Schema,
    type_name: &str,
    sql: &str,
) -> Result<()> {
    let Some(labels) = labels_of_create_type(sql) else {
        return Ok(());
    };
    let cursors = EnumCursors::open(program, schema)?;
    let typid_reg = program.alloc_register();
    program.emit_int(user_type_oid(type_name), typid_reg);
    for (position, label) in labels.iter().enumerate() {
        cursors.insert_label(program, typid_reg, position as i64 + 1, label);
    }
    Ok(())
}

/// The labels of the enum that the `CREATE TYPE` statement `sql` makes, as
/// the translator of `CREATE TYPE ... AS ENUM` writes them in the check of
/// the type.
fn labels_of_create_type(sql: &str) -> Option<Vec<String>> {
    let mut parser = turso_parser::parser::Parser::new(sql.as_bytes());
    let Ok(Some(Cmd::Stmt(Stmt::CreateType {
        body:
            CreateTypeBody::CustomType {
                encode: Some(encode),
                ..
            },
        ..
    }))) = parser.next_cmd()
    else {
        return None;
    };
    let Expr::Case {
        when_then_pairs,
        else_expr: Some(else_expr),
        ..
    } = *encode
    else {
        return None;
    };
    if !matches!(*else_expr, Expr::Raise(..)) {
        return None;
    }
    let [(condition, _)] = when_then_pairs.as_slice() else {
        return None;
    };
    let Expr::InList { rhs, .. } = condition.as_ref() else {
        return None;
    };
    rhs.iter()
        .map(|label| match label.as_ref() {
            Expr::Literal(Literal::String(text)) => text
                .strip_prefix('\'')
                .and_then(|text| text.strip_suffix('\''))
                .map(|text| text.replace("''", "'")),
            _ => None,
        })
        .collect()
}

/// Emits the deletion of the rows of `pg_enum` of the type `type_name`. A
/// type that is not an enum has none.
pub(crate) fn emit_delete_enum_labels(
    program: &mut ProgramBuilder,
    schema: &Schema,
    type_name: &str,
) -> Result<()> {
    let Some(cursors) = EnumCursors::open_if_stored(program, schema)? else {
        return Ok(());
    };
    let typid_reg = program.alloc_register();
    program.emit_int(user_type_oid(type_name), typid_reg);
    cursors.for_each_row(program, |program, row| {
        row.skip_unless_type(program, typid_reg);
        cursors.delete_index_keys(program, row);
        program.emit_insn(Insn::Delete {
            cursor_id: cursors.table,
            table_name: PgEnum::NAME.to_string(),
            is_part_of_update: true,
        });
    });
    Ok(())
}

/// The cursors of one statement's writes to `pg_enum`.
struct EnumCursors {
    table: usize,
    label_index: usize,
    label_index_name: String,
    sortorder_index: usize,
    sortorder_index_name: String,
}

/// The columns of the row that a loop of [`EnumCursors::for_each_row`] is on.
struct EnumRow {
    typid: usize,
    sortorder: usize,
    rowid: usize,
    next: turso_core::BranchOffset,
}

impl EnumRow {
    /// Goes on to the next row unless the row belongs to the type whose oid
    /// is in `typid_reg`.
    fn skip_unless_type(&self, program: &mut ProgramBuilder, typid_reg: usize) {
        program.emit_insn(Insn::Ne {
            lhs: self.typid,
            rhs: typid_reg,
            target_pc: self.next,
            flags: CmpInsFlags::default().jump_if_null(),
            collation: CollationSeq::for_internal_values(),
        });
    }
}

impl EnumCursors {
    fn open(program: &mut ProgramBuilder, schema: &Schema) -> Result<Self> {
        Self::open_if_stored(program, schema)?
            .ok_or_else(|| LimboError::Corrupt(format!("the database has no {}", PgEnum::NAME)))
    }

    /// None when the database has no stored `pg_enum`, which only happens
    /// for a database that the frontend never opened writable.
    fn open_if_stored(program: &mut ProgramBuilder, schema: &Schema) -> Result<Option<Self>> {
        let Some(table) = schema.get_btree_table(NamespaceId::ROOT, PgEnum::NAME) else {
            return Ok(None);
        };
        let table_cursor = program.alloc_cursor_id(CursorType::BTreeTable(Arc::clone(&table)));
        program.emit_insn(Insn::OpenWrite {
            cursor_id: table_cursor,
            root_page: RegisterOrLiteral::Literal(table.root_page),
            db: MAIN_DB_ID,
        });
        let mut open_index = |name: &str| -> Result<usize> {
            let index = schema
                .get_index(NamespaceId::ROOT, PgEnum::NAME, name)
                .cloned()
                .ok_or_else(|| {
                    LimboError::Corrupt(format!("{} has no index {name}", PgEnum::NAME))
                })?;
            let cursor = program.alloc_cursor_index(None, &index)?;
            program.emit_insn(Insn::OpenWrite {
                cursor_id: cursor,
                root_page: RegisterOrLiteral::Literal(index.root_page),
                db: MAIN_DB_ID,
            });
            Ok(cursor)
        };
        Ok(Some(Self {
            table: table_cursor,
            label_index: open_index(LABEL_INDEX)?,
            label_index_name: LABEL_INDEX.to_string(),
            sortorder_index: open_index(SORTORDER_INDEX)?,
            sortorder_index_name: SORTORDER_INDEX.to_string(),
        }))
    }

    /// Inserts the row of a new label at `sortorder`.
    fn insert_label(
        &self,
        program: &mut ProgramBuilder,
        typid_reg: usize,
        sortorder: i64,
        label: &str,
    ) {
        let oid_reg = program.alloc_register();
        program.emit_insn(Insn::NewRowid {
            cursor: self.table,
            rowid_reg: oid_reg,
            prev_largest_reg: 0,
        });
        let floor_reg = program.alloc_register();
        program.emit_int(FIRST_NORMAL_OBJECT_ID, floor_reg);
        program.emit_insn(Insn::MemMax {
            dest_reg: oid_reg,
            src_reg: floor_reg,
        });

        let row_reg = program.alloc_registers(COLUMN_COUNT);
        program.emit_insn(Insn::Null {
            dest: row_reg,
            dest_end: None,
        });
        program.emit_insn(Insn::Copy {
            src_reg: typid_reg,
            dst_reg: row_reg + TYPID_COLUMN,
            extra_amount: 0,
        });
        program.emit_insn(Insn::Real {
            value: sortorder as f64,
            dest: row_reg + SORTORDER_COLUMN,
        });
        program.emit_insn(Insn::String8 {
            value: label.to_string(),
            dest: row_reg + LABEL_COLUMN,
        });
        self.write_row(program, row_reg, oid_reg);

        let label_key = program.alloc_registers(INDEX_KEY_LEN);
        program.emit_insn(Insn::Copy {
            src_reg: typid_reg,
            dst_reg: label_key,
            extra_amount: 0,
        });
        program.emit_insn(Insn::String8 {
            value: label.to_string(),
            dest: label_key + 1,
        });
        program.emit_insn(Insn::Copy {
            src_reg: oid_reg,
            dst_reg: label_key + 2,
            extra_amount: 0,
        });
        emit_unique_index_insert(
            program,
            self.label_index,
            &self.label_index_name,
            label_key,
            INDEX_KEY_LEN,
            format!("enum label \"{label}\" already exists"),
        );

        let sortorder_key = program.alloc_registers(INDEX_KEY_LEN);
        program.emit_insn(Insn::Copy {
            src_reg: typid_reg,
            dst_reg: sortorder_key,
            extra_amount: 0,
        });
        program.emit_insn(Insn::Copy {
            src_reg: row_reg + SORTORDER_COLUMN,
            dst_reg: sortorder_key + 1,
            extra_amount: 0,
        });
        program.emit_insn(Insn::Copy {
            src_reg: oid_reg,
            dst_reg: sortorder_key + 2,
            extra_amount: 0,
        });
        emit_unique_index_insert(
            program,
            self.sortorder_index,
            &self.sortorder_index_name,
            sortorder_key,
            INDEX_KEY_LEN,
            format!("enum label \"{label}\" has a sort order that is taken"),
        );
    }

    /// Runs `body` for each row of the table. The columns of the row are in
    /// registers: `typid`, then `label` and `rowid`, which `body` reads. The
    /// registers of the first three columns are in the order of the
    /// keys of the label index, that is `typid`, `label` and `rowid`.
    fn for_each_row(
        &self,
        program: &mut ProgramBuilder,
        body: impl FnOnce(&mut ProgramBuilder, &EnumRow),
    ) {
        let loop_end = program.allocate_label();
        program.emit_insn(Insn::Rewind {
            cursor_id: self.table,
            pc_if_empty: loop_end,
        });
        let loop_start = program.allocate_label();
        program.preassign_label_to_next_insn(loop_start);
        let next = program.allocate_label();

        // The label index key is the typid, the label and the rowid, in
        // three registers in a row.
        let key_reg = program.alloc_registers(INDEX_KEY_LEN);
        let sortorder_reg = program.alloc_register();
        program.emit_column_or_rowid(self.table, TYPID_COLUMN, key_reg);
        program.emit_column_or_rowid(self.table, LABEL_COLUMN, key_reg + 1);
        program.emit_insn(Insn::RowId {
            cursor_id: self.table,
            dest: key_reg + 2,
        });
        program.emit_column_or_rowid(self.table, SORTORDER_COLUMN, sortorder_reg);
        let row = EnumRow {
            typid: key_reg,
            rowid: key_reg + 2,
            sortorder: sortorder_reg,
            next,
        };
        body(program, &row);

        program.preassign_label_to_next_insn(next);
        program.emit_insn(Insn::Next {
            cursor_id: self.table,
            pc_if_next: loop_start,
            fullscan: false,
            is_index: false,
        });
        program.preassign_label_to_next_insn(loop_end);
    }

    /// Removes the keys of the row from both indexes.
    fn delete_index_keys(&self, program: &mut ProgramBuilder, row: &EnumRow) {
        program.emit_insn(Insn::IdxDelete {
            start_reg: row.typid,
            num_regs: INDEX_KEY_LEN,
            cursor_id: self.label_index,
            raise_error_if_no_matching_entry: true,
        });
        self.delete_sortorder_key(program, row);
    }

    fn sortorder_key(&self, program: &mut ProgramBuilder, row: &EnumRow) -> usize {
        let key_reg = program.alloc_registers(INDEX_KEY_LEN);
        for (from, to) in [
            (row.typid, key_reg),
            (row.sortorder, key_reg + 1),
            (row.rowid, key_reg + 2),
        ] {
            program.emit_insn(Insn::Copy {
                src_reg: from,
                dst_reg: to,
                extra_amount: 0,
            });
        }
        key_reg
    }

    fn delete_sortorder_key(&self, program: &mut ProgramBuilder, row: &EnumRow) {
        let key_reg = self.sortorder_key(program, row);
        program.emit_insn(Insn::IdxDelete {
            start_reg: key_reg,
            num_regs: INDEX_KEY_LEN,
            cursor_id: self.sortorder_index,
            raise_error_if_no_matching_entry: true,
        });
    }

    fn write_row(&self, program: &mut ProgramBuilder, row_reg: usize, rowid_reg: usize) {
        let record_reg = program.alloc_register();
        program.emit_insn(Insn::MakeRecord {
            start_reg: to_u32(row_reg),
            count: to_u32(COLUMN_COUNT),
            dest_reg: to_u32(record_reg),
            index_name: None,
            affinity_str: None,
        });
        program.emit_insn(Insn::Insert {
            cursor: self.table,
            key_reg: rowid_reg,
            record_reg,
            flag: InsertFlags::new().skip_all_change_counts(),
            table_name: PgEnum::NAME.to_string(),
        });
    }
}
