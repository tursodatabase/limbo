//! Operations on a table that the statement made, or that it removes, apart
//! from the scans and the rows of [`super::plain_rows`].
//!
//! The paths in the comments are relative to `core/translate/`.

use super::{plain_rows::PlainTable, row::Value, val::Val, Operation};
use crate::{
    turso_assert, turso_assert_eq,
    vdbe::{
        builder::ProgramBuilder,
        insn::{to_u32, InsertFlags, Insn},
    },
};

/// Adds a row whose rowid is its first column. The table has an INTEGER
/// PRIMARY KEY as its first column, and no row with this rowid.
///
/// The connection does not see the write: `changes()` does not count the
/// row and `last_insert_rowid()` stays as it is.
///
/// Sites: the first row of the backing table of a new sequence
/// (`sequence.rs`).
pub struct AddRowKeyedByFirstColumn<'t> {
    pub table: &'t PlainTable,
    /// One value for each column, in table order.
    pub values: Vec<Value>,
    /// The table name that the insert reports. Sites: the name of the
    /// sequence, which is not the name of its backing table.
    pub reported_as: String,
}

impl Operation for AddRowKeyedByFirstColumn<'_> {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        let column_count = self.values.len();
        turso_assert!(column_count > 0, "the first column is the rowid");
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
            cursor: self.table.cursor(),
            key_reg: first_column_reg,
            record_reg,
            flag: InsertFlags::new().require_seek().skip_all_change_counts(),
            table_name: self.reported_as,
        });
    }
}

/// Closes the cursor of the table. Sites: the backing table of a new
/// sequence, after its first row (`sequence.rs`).
pub struct ClosePlainTable(pub PlainTable);

impl Operation for ClosePlainTable {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        program.emit_insn(Insn::Close {
            cursor_id: self.0.cursor(),
        });
    }
}

/// Fills the materialized view with the name `view` from its query, through
/// the open cursor of its table. Sites: CREATE MATERIALIZED VIEW
/// (`view.rs`).
pub struct FillMaterializedView<'t> {
    pub view: String,
    pub table: &'t PlainTable,
}

impl Operation for FillMaterializedView<'_> {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        program.emit_insn(Insn::PopulateMaterializedViews {
            cursors: vec![(self.view, self.table.cursor())],
        });
    }
}

/// Frees the pages of the B-tree with the root page `root` in database
/// `db`, as [`super::schema_change::DestroyBtree`] does, and gives the page
/// number that auto-vacuum moved into the freed root page, or 0.
///
/// Sites: the backing table of a dropped sequence (`sequence.rs`), which
/// does not read the value.
pub struct DestroyBtreeReportingMove {
    pub db: usize,
    pub root: i64,
}

impl Operation for DestroyBtreeReportingMove {
    type Output = Val;

    fn lower(self, program: &mut ProgramBuilder) -> Val {
        let reg = program.alloc_register();
        program.emit_insn(Insn::Destroy {
            db: self.db,
            root: self.root,
            former_root_reg: reg,
            is_temp: 0,
        });
        Val { reg }
    }
}
