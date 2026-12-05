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
