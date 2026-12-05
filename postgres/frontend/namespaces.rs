//! The rows of `pg_namespace`: the schemas of a database.
//!
//! `pg_namespace` is a catalog of [`crate::catalog_table`]. Its stored table
//! is where the database keeps the schemas that statements create:
//! `CREATE SCHEMA` inserts a row, `DROP SCHEMA` deletes it, and the schema
//! loader of core reads the rows to know the namespaces. As in PostgreSQL,
//! the oid of the row is the only identity of the schema, so it is also the
//! id of the namespace in core. A new schema takes its oid from the oid
//! counter of [`crate::oids`].
//!
//! `public` is a built-in row, as `pg_catalog` is, so no statement drops
//! it. It is the default namespace of the dialect.
//!
//! `pg_catalog` is the root namespace of core, which has the id 0, and its
//! oid is 11. It is the one namespace whose id is not its oid.

use std::ops::Range;
use std::sync::LazyLock;

use turso_core::namespace::NamespaceId;
use turso_core::schema::Schema;
use turso_core::{CmdContext, CreateSchema, DropSchema, Insn, ProgramBuilder, Result, Value};
use turso_pg_catalog::{BuiltinRows, CatalogTable, PgNamespace};

use crate::catalog_table::catalog;
use crate::catalog_writer::CatalogWriter;

/// The oid that initdb gives the schema `public`.
pub(crate) const PUBLIC_NAMESPACE_OID: i64 = 2200;

/// The namespace of the schema `public`.
pub(crate) const PUBLIC_NAMESPACE: NamespaceId = NamespaceId::new(PUBLIC_NAMESPACE_OID as u32);

/// The oid of the bootstrap superuser, which owns the schemas.
const BOOTSTRAP_SUPERUSER_OID: i64 = 10;

/// The oid that initdb of PostgreSQL 18 gives the schema
/// `information_schema`.
const INFORMATION_SCHEMA_OID: i64 = 11394;

const NAME_COLUMN: usize = 1;
const OWNER_COLUMN: usize = 2;

const ACL_COLUMN: usize = 3;

/// The privileges that initdb grants on `public` after the bootstrap: the
/// owner of the database uses it and creates in it, and every role uses it.
const PUBLIC_ACL: &str = "{pg_database_owner=UC/pg_database_owner,=U/pg_database_owner}";

/// The built-in rows of `pg_namespace`: the schemas that no statement
/// changes. They are the rows of `postgres.bki` with what initdb does after
/// the bootstrap: it grants the privileges on `public` and creates
/// `information_schema`.
pub(crate) static BUILTIN_ROWS: LazyLock<BuiltinNamespaces> = LazyLock::new(|| {
    let bootstrap = PgNamespace::ROWS;
    let mut rows: Vec<Vec<Value>> = (0..bootstrap.len())
        .map(|index| {
            let mut row = Vec::new();
            bootstrap.row(index, &mut row);
            row
        })
        .collect();
    let public = rows
        .iter_mut()
        .find(|row| row[0].as_int() == Some(PUBLIC_NAMESPACE_OID))
        .expect("public is a row of postgres.bki");
    public[ACL_COLUMN] = Value::build_text(PUBLIC_ACL);
    rows.push(vec![
        Value::from_i64(INFORMATION_SCHEMA_OID),
        Value::build_text("information_schema"),
        Value::from_i64(BOOTSTRAP_SUPERUSER_OID),
        Value::Null,
    ]);
    rows.sort_by_key(|row| row[0].as_int());
    BuiltinNamespaces { rows }
});

/// See [`BUILTIN_ROWS`]. The rows are in the order of `oid`.
pub(crate) struct BuiltinNamespaces {
    rows: Vec<Vec<Value>>,
}

impl BuiltinNamespaces {
    fn oid(&self, index: usize) -> i64 {
        self.rows[index][0]
            .as_int()
            .expect("the oid of a namespace is an integer")
    }
}

impl BuiltinRows for BuiltinNamespaces {
    fn len(&self) -> usize {
        self.rows.len()
    }

    fn row(&self, index: usize, out: &mut Vec<Value>) {
        out.extend(self.rows[index].iter().cloned());
    }

    fn rowid_column(&self) -> Option<usize> {
        PgNamespace::ROWS.rowid_column()
    }

    fn find(&self, rowid: i64) -> Option<usize> {
        (0..self.rows.len()).find(|&index| self.oid(index) == rowid)
    }

    fn version(&self) -> u32 {
        // The rows differ from those of the generated catalog, so the
        // version does too.
        PgNamespace::ROWS.version() ^ 1
    }

    fn key_columns(&self) -> &'static [usize] {
        PgNamespace::ROWS.key_columns()
    }

    fn key_range(&self, prefix: &[i64]) -> Range<usize> {
        match prefix {
            [] => 0..self.rows.len(),
            [oid, ..] => match self.find(*oid) {
                Some(index) => index..index + 1,
                None => 0..0,
            },
        }
    }
}

/// The oid of the schema of `namespace`.
pub(crate) fn namespace_oid(namespace: NamespaceId) -> i64 {
    if namespace.is_root() {
        return i64::from(PgNamespace::by_oid(11).expect("pg_catalog is built in").oid);
    }
    i64::from(namespace.as_u32())
}

/// The query that reads the `(id, name)` of each schema that a statement
/// created from the stored table of `pg_namespace`. None while the database
/// has no such table, which is until the open functions of the frontend
/// create it. The query is a statement of the engine, so it reads the
/// stored table and not the built-in rows: `public` is the default
/// namespace of the dialect, and the other built-in schemas are not
/// namespaces of core.
pub(crate) fn namespace_rows_query(schema: &Schema) -> Option<String> {
    schema
        .has_table(NamespaceId::ROOT, PgNamespace::NAME)
        .then(|| format!("SELECT oid, nspname FROM {}", PgNamespace::NAME))
}

/// Emits the insert of the row of a new schema, and puts its oid into the
/// register that core reads the id of the namespace from.
pub(crate) fn emit_create_schema(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    schema: &CreateSchema<'_>,
) -> Result<()> {
    let writer = open_writer(program, ctx.schema)?;
    let row = writer.alloc_row_with_oid(program, ctx)?;
    program.emit_insn(Insn::String8 {
        value: schema.name.to_string(),
        dest: row.column(NAME_COLUMN),
    });
    program.emit_int(BOOTSTRAP_SUPERUSER_OID, row.column(OWNER_COLUMN));
    writer.insert(program, &row);
    program.emit_insn(Insn::Copy {
        src_reg: row.rowid,
        dst_reg: schema.id_reg,
        extra_amount: 0,
    });
    Ok(())
}

/// Emits the deletion of the row of the schema that the statement drops.
pub(crate) fn emit_drop_schema(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    schema: &DropSchema<'_>,
) -> Result<()> {
    let writer = open_writer(program, ctx.schema)?;
    let oid_reg = program.alloc_register();
    program.emit_int(namespace_oid(schema.id), oid_reg);
    let row = writer.seek_row(
        program,
        oid_reg,
        format!(
            "{} has no row for schema {}",
            PgNamespace::NAME,
            schema.name
        ),
    );
    writer.delete(program, &row);
    Ok(())
}

fn open_writer(program: &mut ProgramBuilder, schema: &Schema) -> Result<CatalogWriter> {
    CatalogWriter::open(program, schema, catalog::<PgNamespace>())?.ok_or_else(|| {
        turso_core::LimboError::Corrupt(format!("the database has no {}", PgNamespace::NAME))
    })
}
