//! The decisions of a dialect to accept or refuse a statement.

use super::{CastSource, TypeRef};
use crate::schema::ForeignKeyTargetProblem;
use crate::Result;

/// Decisions of a dialect to accept or refuse a statement that the engine
/// can execute.
///
/// No method has a default implementation. A default would accept the
/// statement for each dialect that did not consider it, so each dialect
/// decides each of these. `scripts/lint/run.sh` refuses a default here.
///
/// A dialect returns its implementation from [super::Dialect::checks].
pub trait DialectChecks {
    /// Checks whether this dialect permits ATTACH and DETACH.
    fn validate_attach(&self) -> Result<()>;

    /// Checks whether `PRAGMA capture_data_changes_conn` may create its change
    /// tables in a database of this dialect.
    ///
    /// The PostgreSQL frontend refuses it: CDC tables are created at run
    /// time, outside the DDL that maintains the dialect's schema state, so
    /// the PostgreSQL frontend would have relations missing from its
    /// relation catalog.
    fn check_capture_data_changes(&self) -> Result<()>;

    /// Checks the type of a result column of CREATE TABLE AS or SELECT INTO
    /// before the table is created. `type_name` is the custom type of the
    /// column, or `None` when its type is not known at that point.
    ///
    /// The new table types its columns with SQLite declared types, so a column
    /// of a custom type would become a plain column that compares and accepts
    /// values differently. SQLite has no custom types and accepts every
    /// column. PostgreSQL refuses the statement, which PostgreSQL itself
    /// executes with the type kept.
    fn check_ctas_column_type(&self, column: &str, type_name: Option<&str>) -> Result<()>;

    /// Called when a string literal that nothing read is compared with a value
    /// of a registered type that is stored as a blob and converts no operand.
    /// The engine compares the literal as written, which is text, and a blob
    /// is never equal to text, so the comparison is false for every row. A
    /// dialect may refuse it. A string literal in a statement is read by
    /// [super::Dialect::choose_operator] before this, so this is reached only
    /// for an expression that is compiled without that step.
    fn check_string_literal_comparison(&self, type_name: &str) -> Result<()>;

    /// Fails when the DEFAULT of the column `column_name` cannot be written to
    /// a column of the type `column_type`. `source` gives the type of the
    /// DEFAULT.
    fn check_column_default(
        &self,
        column_name: &str,
        source: &dyn Fn() -> CastSource,
        column_type: &TypeRef,
    ) -> Result<()>;

    /// Refuses a foreign key of a new table whose target cannot be its
    /// parent key. `problem` finds what is wrong with the table or columns
    /// that the foreign key references, or None when nothing is. It looks
    /// the target up in the schema, so a dialect that accepts every target
    /// does not call it.
    ///
    /// PostgreSQL refuses such a foreign key. SQLite accepts it and reports
    /// "foreign key mismatch" when a statement that writes the table runs
    /// with foreign keys on.
    fn check_foreign_key_target<'a>(
        &self,
        problem: &dyn Fn() -> Option<ForeignKeyTargetProblem<'a>>,
    ) -> Result<()>;

    /// Checks the `REFERENCES` clause of a column that ALTER TABLE ADD COLUMN
    /// adds, when a `FOREIGN KEY` table constraint of the table references
    /// the same table, `parent_table`.
    ///
    /// The key of the new column comes before the table constraints in the
    /// order in which the keys apply (see [super::Dialect::foreign_key_order]),
    /// as in SQLite, where ADD COLUMN puts the new column before the table
    /// constraints. SQLite accepts it. The PostgreSQL frontend refuses it,
    /// because PostgreSQL applies a new key after the older keys.
    fn check_added_column_foreign_key(&self, parent_table: &str) -> Result<()>;
}
