use crate::common::TempDatabase;
use turso_core::ast;
use turso_core::namespace::NamespaceId;
use turso_core::schema::alter_table::rewrite_select_table_refs;
use turso_core::schema::view::ViewColumnSchema;
use turso_core::schema::BTreeTable;
use turso_core::schema::Schema;

fn schema_with_tables(create_table_sqls: &[&str]) -> Schema {
    let mut schema = Schema::new();
    for (index, create_table_sql) in create_table_sqls.iter().enumerate() {
        let root_page = i64::try_from(index).expect("test table index should fit in i64") + 2;
        let table = BTreeTable::from_stored_sql(
            &turso_sqlite::SqliteDialect,
            create_table_sql,
            root_page,
            false,
        )
        .expect("test CREATE TABLE should parse");
        schema
            .add_btree_table(NamespaceId::ROOT, std::sync::Arc::new(table))
            .expect("test table should be added to schema");
    }

    schema
}

fn schema_with_table(create_table_sql: &str) -> Schema {
    schema_with_tables(&[create_table_sql])
}

/// A schema with table `t (a)` in the root namespace and table
/// `t (b, c)` in namespace 1.
pub(crate) fn schema_with_a_table_t_in_two_namespaces() -> (Schema, NamespaceId) {
    let mut schema = schema_with_table("CREATE TABLE t (a)");
    let other = NamespaceId::new(1);
    schema.add_namespace(other, "other");
    let table = BTreeTable::from_stored_sql(
        &turso_sqlite::SqliteDialect,
        "CREATE TABLE t (b, c)",
        3,
        false,
    )
    .expect("test CREATE TABLE should parse");
    schema
        .add_btree_table(other, std::sync::Arc::new(table))
        .expect("test table should be added to schema");
    (schema, other)
}

pub(crate) fn select(sql: &str) -> ast::Select {
    let Some(ast::Cmd::Stmt(ast::Stmt::Select(select))) =
        turso_core::dialect::parse_statement(&turso_sqlite::SqliteDialect, sql).unwrap()
    else {
        panic!("expected SELECT: {sql}");
    };
    select
}

pub(crate) fn column_names(columns: &ViewColumnSchema) -> Vec<String> {
    columns
        .flat_columns()
        .unwrap()
        .iter()
        .map(|column| column.name.clone().unwrap())
        .collect()
}

#[test]
fn test_rewrite_trigger_cmd_table_refs_cte_branch() {
    let sql = "CREATE TEMP TRIGGER trg AFTER INSERT ON temp.old BEGIN WITH cte AS (SELECT * FROM temp.old) SELECT * FROM cte; END";
    let cmd = turso_core::dialect::parse_statement(&turso_sqlite::SqliteDialect, sql)
        .expect("trigger SQL should parse")
        .expect("trigger SQL should produce a statement");
    let ast::Cmd::Stmt(ast::Stmt::CreateTrigger { commands, .. }) = cmd else {
        panic!("expected CREATE TRIGGER statement");
    };
    let mut commands = commands;
    let ast::TriggerCmd::Select(select) = &mut commands[0] else {
        panic!("expected SELECT trigger command");
    };

    rewrite_select_table_refs(select, "old", "new");

    let Some(with_clause) = &select.with else {
        panic!("expected WITH clause");
    };
    let ast::OneSelect::Select {
        from: Some(from), ..
    } = &with_clause.ctes[0].select.body.select
    else {
        panic!("expected CTE SELECT core");
    };
    let ast::SelectTable::Table(tbl_name, _, _) = from.select.as_ref() else {
        panic!("expected CTE SELECT FROM table");
    };

    assert_eq!(
        tbl_name.namespace.as_ref().map(ast::Name::as_str),
        Some("temp")
    );
    assert_eq!(tbl_name.name.as_str(), "new");
}

#[test]
fn test_rewrite_trigger_cmd_table_refs_expr_subquery_branch() {
    let sql = "CREATE TEMP TRIGGER trg AFTER INSERT ON temp.old BEGIN SELECT EXISTS(SELECT 1 FROM temp.old); END";
    let cmd = turso_core::dialect::parse_statement(&turso_sqlite::SqliteDialect, sql)
        .expect("trigger SQL should parse")
        .expect("trigger SQL should produce a statement");
    let ast::Cmd::Stmt(ast::Stmt::CreateTrigger { commands, .. }) = cmd else {
        panic!("expected CREATE TRIGGER statement");
    };
    let mut commands = commands;
    let ast::TriggerCmd::Select(select) = &mut commands[0] else {
        panic!("expected SELECT trigger command");
    };

    rewrite_select_table_refs(select, "old", "new");

    let ast::OneSelect::Select { columns, .. } = &select.body.select else {
        panic!("expected SELECT core");
    };
    let ast::ResultColumn::Expr(expr, _) = &columns[0] else {
        panic!("expected expression result column");
    };
    let ast::Expr::Exists(subquery) = expr.as_ref() else {
        panic!("expected EXISTS expression");
    };
    let ast::OneSelect::Select {
        from: Some(from), ..
    } = &subquery.body.select
    else {
        panic!("expected EXISTS subquery FROM clause");
    };
    let ast::SelectTable::Table(tbl_name, _, _) = from.select.as_ref() else {
        panic!("expected EXISTS subquery FROM table");
    };

    assert_eq!(
        tbl_name.namespace.as_ref().map(ast::Name::as_str),
        Some("temp")
    );
    assert_eq!(tbl_name.name.as_str(), "new");
}

/// An ALTER TABLE that breaks a view fails after it loaded the schema again.
/// Inside a transaction only the statement rolls back, so the connection
/// must go back to the schema from before the statement. Each case is an
/// ALTER TABLE statement, the view that it breaks and the error.
#[turso_macros::test(mvcc)]
fn failed_alter_in_transaction_keeps_the_schema_from_before_it(tmp_db: TempDatabase) {
    let cases = [
        (
            "ALTER TABLE t RENAME COLUMN a TO z",
            "CREATE VIEW v AS SELECT a FROM t, u",
            "error in view v after rename: ambiguous column name: z",
        ),
        (
            "ALTER TABLE t RENAME COLUMN a TO z",
            "CREATE VIEW v AS SELECT 1 FROM t JOIN t AS t2 USING (a)",
            "cannot join using column a - column not present in both tables",
        ),
        (
            "ALTER TABLE t RENAME TO w",
            "CREATE VIEW v AS SELECT x.a FROM t x WHERE a IN t",
            "error in view v after rename: no such table: main.t",
        ),
        (
            "ALTER TABLE t DROP COLUMN b",
            "CREATE VIEW v AS SELECT b FROM t",
            "cannot drop column \"b\": referenced in VIEW v",
        ),
        (
            "ALTER TABLE t ALTER COLUMN a TO z",
            "CREATE VIEW v AS SELECT 1 FROM t JOIN t AS t2 USING (a)",
            "cannot join using column a - column not present in both tables",
        ),
    ];
    let transactions = [("BEGIN", "COMMIT"), ("SAVEPOINT s", "RELEASE s")];
    for (alter, view, error) in cases {
        for (begin, end) in transactions {
            let db = TempDatabase::builder()
                .with_mvcc(tmp_db.enable_mvcc)
                .build();
            let conn = db.connect_limbo();
            for sql in [
                "CREATE TABLE t (a, b)",
                "CREATE TABLE u (z)",
                view,
                "INSERT INTO t VALUES (1, 2)",
                begin,
            ] {
                conn.execute(sql)
                    .unwrap_or_else(|e| panic!("{sql} failed: {e}"));
            }
            let err = conn.execute(alter).unwrap_err();
            assert!(
                err.to_string().contains(error),
                "{begin}; {alter}: wrong error: {err}"
            );
            let run = |sql: &str| {
                let rows = crate::common::limbo_exec_rows_fallible(&db, &conn, sql)
                    .map_err(|e| e.to_string());
                format!("{rows:?}")
            };
            let schema_sql =
                "SELECT name, sql FROM sqlite_schema WHERE name NOT LIKE '__turso%' ORDER BY name";
            let expected_schema = format!(
                "{:?}",
                Ok::<_, String>(vec![
                    vec![
                        rusqlite::types::Value::Text("t".into()),
                        rusqlite::types::Value::Text("CREATE TABLE t (a, b)".into()),
                    ],
                    vec![
                        rusqlite::types::Value::Text("u".into()),
                        rusqlite::types::Value::Text("CREATE TABLE u (z)".into()),
                    ],
                    vec![
                        rusqlite::types::Value::Text("v".into()),
                        rusqlite::types::Value::Text(view.into()),
                    ],
                ])
            );
            let rows = |values: &[(i64, i64)]| {
                format!(
                    "{:?}",
                    Ok::<_, String>(
                        values
                            .iter()
                            .map(|(a, b)| vec![
                                rusqlite::types::Value::Integer(*a),
                                rusqlite::types::Value::Integer(*b),
                            ])
                            .collect::<Vec<_>>()
                    )
                )
            };
            let context = format!("{begin}; {alter}");
            assert_eq!(run(schema_sql), expected_schema, "{context}");
            assert_eq!(run("SELECT * FROM t"), rows(&[(1, 2)]), "{context}");
            assert_eq!(run("INSERT INTO t VALUES (3, 4)"), "Ok([])", "{context}");
            assert_eq!(run(end), "Ok([])", "{context}");
            assert_eq!(run("SELECT * FROM t"), rows(&[(1, 2), (3, 4)]), "{context}");
            assert_eq!(run(schema_sql), expected_schema, "{context}");
        }
    }
}
