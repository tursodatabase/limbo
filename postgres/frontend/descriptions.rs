//! Comments, PostgreSQL's `pg_description` catalog.
//!
//! A row names its object as PostgreSQL does: `objoid` is the oid of the
//! object, `classoid` the oid of the catalog that lists it, and `objsubid`
//! the number of a column, 0 for the object itself. Relations, their columns
//! and schemas have comments. `COMMENT ON` any other kind of object is
//! refused.
//!
//! `pg_description` is a catalog table (see [`crate::catalog_table`]): a
//! stored table `pg_description`, which holds what statements wrote, with
//! an overlay of the same name that returns the built-in comments of
//! PostgreSQL, which are in the binary, and the stored rows. `COMMENT ON`
//! writes stored rows with statements of the engine in the user's
//! transaction. A statement that drops a relation or a column
//! deletes its comments in its own bytecode, and one that drops a schema is
//! followed by an engine statement that does.
//!
//! A statement does not change a built-in comment: `COMMENT ON` a built-in
//! object, such as the schema `public`, is refused. Objects that users
//! create have oids from `FirstNormalObjectId` on, so their comments never
//! have the key of a built-in comment.

use std::sync::Arc;

use turso_core::namespace::NamespaceId;
use turso_core::schema::{RelationKind, Schema};
use turso_core::table_rows::{
    Action, ChangeCounts, ChangeRows, Each, IndexKeys, OnDuplicate, OpenTableForWrite, Overwrite,
    Set, Update, Value as RowValue,
};
use turso_core::{Connection, LimboError, Result, Scope, Value, MAIN_DB_ID};
use turso_pg_parser::sqlstate::{
    SQLSTATE_INSUFFICIENT_PRIVILEGE, SQLSTATE_UNDEFINED_COLUMN, SQLSTATE_UNDEFINED_TABLE,
    SQLSTATE_WRONG_OBJECT_TYPE,
};
use turso_pg_parser::translator::{
    is_catalog_table_name, PgCommentObject, PgCommentOnStmt, PG_CLASS_OID, PG_NAMESPACE_OID,
};

use crate::catalog::namespace_oid;
use crate::catalog_table::Catalog;
use crate::classes::{class_catalog, RelationClass, FIRST_NORMAL_OBJECT_ID};
use crate::error::{not_supported, sqlstate_error};
use crate::roles::schema_roles;
use crate::session::relation_lookup_namespaces;

const OBJOID_COLUMN: usize = 0;
const CLASSOID_COLUMN: usize = 1;
const OBJSUBID_COLUMN: usize = 2;

/// The catalog table `pg_description`.
fn descriptions() -> &'static Catalog {
    crate::catalog_table::catalog::<turso_pg_catalog::PgDescription>()
}

/// The engine statements that `stmt` runs: they delete the comment of its
/// object, and insert the new one.
pub(crate) fn comment_statements(
    conn: &Arc<Connection>,
    stmt: &PgCommentOnStmt,
) -> Result<Vec<String>> {
    let object = described_object(conn, &stmt.object)?;
    if object.objoid < FIRST_NORMAL_OBJECT_ID {
        return Err(not_supported("COMMENT ON a built-in object"));
    }
    let mut statements = vec![object.delete_statement()];
    if let Some(comment) = &stmt.comment {
        statements.push(descriptions().insert_statement(&[
            Value::from_i64(object.objoid),
            Value::from_i64(object.classoid),
            Value::from_i64(object.objsubid),
            Value::from_text(comment.clone()),
        ])?);
    }
    Ok(statements)
}

/// The engine statements that remove the comment of the schema `namespace`
/// of `schema`, which the running statement drops.
///
/// The built-in comment of a built-in schema, such as `public`, stays: a
/// statement does not change a built-in row.
///
/// A database without the stored table has no stored comments, and the
/// statements are none. Only an open outside the frontend's own open path,
/// such as a core-level open in a test, gives such a database.
pub(crate) fn delete_schema_comment_statements(
    schema: &Schema,
    namespace: NamespaceId,
) -> Result<Vec<String>> {
    if schema
        .get_btree_table(NamespaceId::ROOT, descriptions().name())
        .is_none()
    {
        return Ok(Vec::new());
    }
    let comment = DescribedObject {
        objoid: namespace_oid(schema, namespace),
        classoid: PG_NAMESPACE_OID,
        objsubid: 0,
    };
    Ok(vec![comment.delete_statement()])
}

/// What `pg_description` names an object by.
struct DescribedObject {
    objoid: i64,
    classoid: i64,
    objsubid: i64,
}

impl DescribedObject {
    /// The engine statement that deletes the stored comment of the object.
    fn delete_statement(&self) -> String {
        descriptions().delete_statement(&[self.objoid, self.classoid, self.objsubid])
    }
}

/// Finds the object that a COMMENT ON statement names. Fails as PostgreSQL
/// does when the object does not exist, is of another kind than the
/// statement says, or belongs to a role whose privileges the current role
/// does not have.
fn described_object(conn: &Arc<Connection>, object: &PgCommentObject) -> Result<DescribedObject> {
    let schema = conn.current_schema();
    match object {
        PgCommentObject::Relation {
            kind,
            schema: schema_name,
            name,
        } => {
            let (_, class) = find_relation(conn, &schema, schema_name.as_deref(), name)?;
            if class.relkind != *kind {
                return Err(sqlstate_error(
                    SQLSTATE_WRONG_OBJECT_TYPE,
                    format!("\"{name}\" is not {}", kind.with_article()),
                    None,
                ));
            }
            check_owner(conn, &schema, class, kind.name())?;
            Ok(DescribedObject {
                objoid: class.oid,
                classoid: PG_CLASS_OID,
                objsubid: 0,
            })
        }
        PgCommentObject::Column {
            schema: schema_name,
            table,
            column,
        } => {
            let (namespace, class) = find_relation(conn, &schema, schema_name.as_deref(), table)?;
            let stored_table = match class.relkind {
                RelationKind::Table => schema.get_btree_table(namespace, &table.to_lowercase()),
                _ => None,
            };
            let Some(stored_table) = stored_table else {
                return Err(not_supported(format!(
                    "COMMENT ON COLUMN of {}",
                    class.relkind.with_article()
                )));
            };
            let Some((position, _)) = stored_table.get_column(column) else {
                return Err(sqlstate_error(
                    SQLSTATE_UNDEFINED_COLUMN,
                    format!("column \"{column}\" of relation \"{table}\" does not exist"),
                    None,
                ));
            };
            check_owner(conn, &schema, class, "relation")?;
            Ok(DescribedObject {
                objoid: class.oid,
                classoid: PG_CLASS_OID,
                objsubid: position as i64 + 1,
            })
        }
        PgCommentObject::Schema(name) => {
            let folded_name = name.to_lowercase();
            let Some(namespace) = conn
                .qualifier(&folded_name)
                .filter(|namespace| !namespace.is_database())
            else {
                if crate::catalog::namespace_exists(conn, &folded_name) {
                    return Err(not_supported(format!("COMMENT ON SCHEMA {name}")));
                }
                return Err(crate::session::undefined_schema(name));
            };
            if !conn.current_role_is_superuser() {
                return Err(sqlstate_error(
                    SQLSTATE_INSUFFICIENT_PRIVILEGE,
                    format!("must be owner of schema {name}"),
                    None,
                ));
            }
            Ok(DescribedObject {
                objoid: namespace_oid(&schema, namespace.target.id),
                classoid: PG_NAMESPACE_OID,
                objsubid: 0,
            })
        }
        PgCommentObject::Unsupported(kind) => Err(not_supported(format!("COMMENT ON {kind}"))),
    }
}

/// The relation `name` of the main database, in `schema_name` or else in
/// the first namespace of the search path that has it, with its namespace.
fn find_relation<'a>(
    conn: &Arc<Connection>,
    schema: &'a Schema,
    schema_name: Option<&str>,
    name: &str,
) -> Result<(NamespaceId, &'a RelationClass)> {
    if let Some(schema_name) = schema_name {
        if !crate::catalog::namespace_exists(conn, &schema_name.to_lowercase()) {
            return Err(crate::session::undefined_schema(schema_name));
        }
    }
    let classes = class_catalog(schema);
    let folded_name = name.to_lowercase();
    let namespaces: Vec<NamespaceId> = relation_lookup_namespaces(conn, schema_name)
        .into_iter()
        .filter(|namespace| namespace.database_id() == MAIN_DB_ID)
        .map(|namespace| namespace.target.id)
        .collect();
    namespaces
        .iter()
        .find_map(|namespace| Some((*namespace, classes?.get_by_name(*namespace, &folded_name)?)))
        .ok_or_else(|| {
            if is_catalog_relation(schema_name, name) {
                return not_supported("COMMENT ON a system catalog relation");
            }
            if is_constraint_index(schema, &namespaces, &folded_name) {
                return not_supported("COMMENT ON the index of a constraint");
            }
            let name = match schema_name {
                Some(schema_name) => format!("{schema_name}.{name}"),
                None => name.to_string(),
            };
            sqlstate_error(
                SQLSTATE_UNDEFINED_TABLE,
                format!("relation \"{name}\" does not exist"),
                None,
            )
        })
}

fn is_catalog_relation(schema_name: Option<&str>, name: &str) -> bool {
    match schema_name.map(str::to_lowercase).as_deref() {
        Some("information_schema") => true,
        Some("pg_catalog") | None => is_catalog_table_name(name),
        Some(_) => false,
    }
}

/// Whether `name` is the PostgreSQL name of the index of a PRIMARY KEY or
/// UNIQUE constraint of a table in one of `namespaces`.
fn is_constraint_index(schema: &Schema, namespaces: &[NamespaceId], name: &str) -> bool {
    let Some(classes) = class_catalog(schema) else {
        return false;
    };
    classes.classes().any(|class| {
        class.relkind == RelationKind::Index
            && namespaces.contains(&class.relnamespace)
            && class.relname.eq_ignore_ascii_case(name)
    })
}

/// Fails unless the current role has the privileges of the owner of
/// `class`, which the error names as `kind_name` and its name.
fn check_owner(
    conn: &Connection,
    schema: &Schema,
    class: &RelationClass,
    kind_name: &str,
) -> Result<()> {
    if conn.current_role_is_superuser()
        || schema_roles(schema).has_privileges_of(conn.current_role(), class.relowner)
    {
        return Ok(());
    }
    Err(sqlstate_error(
        SQLSTATE_INSUFFICIENT_PRIVILEGE,
        format!("must be owner of {kind_name} {}", class.relname),
        None,
    ))
}

/// What the running statement removes from a relation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Dropped {
    /// The relation itself: its comment and the comments of its columns go.
    Relation,
    /// The column with this number. Its comment goes, and the comments of
    /// the columns after it move to the numbers those columns now have.
    Column(i64),
}

/// Deletes the comments that go with what the running statement drops from
/// the relation with oid `oid`.
pub(crate) fn emit_delete_comments(
    cx: &mut Scope<'_>,
    schema: &Schema,
    oid: i64,
    dropped: Dropped,
) -> Result<()> {
    let table_name = descriptions().name();
    let index_name = descriptions().key_index();
    // A database that the frontend never opened writable has no stored
    // table, and so no comments.
    let Some(table) = cx.run(OpenTableForWrite {
        schema,
        db: MAIN_DB_ID,
        namespace: NamespaceId::ROOT,
        table: table_name,
    })?
    else {
        return Ok(());
    };
    if !table.has_index(index_name) {
        return Err(LimboError::Corrupt(format!(
            "{table_name} has no index {index_name}"
        )));
    }
    let each = match dropped {
        Dropped::Relation => Each::All(Action::Delete),
        Dropped::Column(number) => Each::Compare {
            column: OBJSUBID_COLUMN,
            with: RowValue::Int(number),
            equal: Action::Delete,
            // A later column gets the number before its own. The new key
            // can be equal, in its three columns, to the key of a row that
            // the scan has not reached. That row gets a new key too, or is
            // deleted, before the statement ends, so the new key is added
            // without a check for a duplicate.
            greater: Action::Update(Update {
                set: vec![Set::Add {
                    column: OBJSUBID_COLUMN,
                    amount: -1,
                }],
                on_duplicate: OnDuplicate::Unchecked,
                overwrite: Overwrite::InsertOnly,
                change_counts: ChangeCounts::NotCounted,
            }),
        },
    };
    cx.run(ChangeRows {
        table: &table,
        filter: vec![
            (OBJOID_COLUMN, RowValue::Int(oid)),
            (CLASSOID_COLUMN, RowValue::Int(PG_CLASS_OID)),
        ],
        index_keys: IndexKeys::FromRow,
        each,
    });
    Ok(())
}
