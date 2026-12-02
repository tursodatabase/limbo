use std::sync::Arc;

use turso_core::{ast, Connection, Value};
use turso_parser::parser::Parser;
use turso_sync_engine::Result;

const USER_OBJECTS: &str = "tbl_name NOT GLOB 'sqlite_*' \
     AND tbl_name NOT GLOB '__turso_internal_*' \
     AND tbl_name NOT IN ('turso_sync_last_change_id', 'turso_cdc', 'turso_cdc_version')";

#[derive(Clone, Debug, PartialEq)]
pub struct Snapshot {
    schema: Vec<Vec<Value>>,
    tables: Vec<TableRows>,
}

#[derive(Clone, Debug, PartialEq)]
struct TableRows {
    table: String,
    rows: Vec<Vec<Value>>,
}

impl Snapshot {
    pub fn capture(conn: &Arc<Connection>) -> Result<Self> {
        let schema = query(
            conn,
            &format!(
                "SELECT type, name, tbl_name, sql FROM sqlite_schema WHERE {USER_OBJECTS} ORDER BY type, name"
            ),
        )?;
        let tables = query(
            conn,
            &format!("SELECT name FROM sqlite_schema WHERE type = 'table' AND {USER_OBJECTS} ORDER BY name"),
        )?
        .into_iter()
        .flatten()
        .map(|name| TableRows::capture(conn, name.to_string()))
        .collect::<Result<_>>()?;
        Ok(Self { schema, tables })
    }

    /// Returns the snapshot with the generated columns of each table after
    /// the regular columns, in the order of their names.
    pub fn with_generated_columns_last(&self) -> Self {
        let mut snapshot = self.clone();
        for row in &mut snapshot.schema {
            let [kind, name, _, sql] = row.as_mut_slice() else {
                continue;
            };
            if kind.to_string() != "table" {
                continue;
            }
            let text = sql.to_string();
            let mut parser = Parser::new(text.as_bytes());
            let Some(Ok(ast::Cmd::Stmt(mut stmt))) = parser.next() else {
                continue;
            };
            let ast::Stmt::CreateTable {
                body: ast::CreateTableBody::ColumnsAndConstraints { columns, .. },
                ..
            } = &mut stmt
            else {
                continue;
            };
            let mut order = (0..columns.len()).collect::<Vec<_>>();
            order.sort_by_key(|&index| {
                let column = &columns[index];
                is_generated(column).then(|| column.col_name.as_str().to_string())
            });
            *columns = order.iter().map(|&index| columns[index].clone()).collect();
            *sql = Value::build_text(stmt.to_string());
            let table = name.to_string();
            for table_rows in &mut snapshot.tables {
                if table_rows.table != table {
                    continue;
                }
                for values in &mut table_rows.rows {
                    *values = order.iter().map(|&index| values[index].clone()).collect();
                }
                table_rows.rows.sort();
            }
        }
        snapshot
    }
}

fn is_generated(column: &ast::ColumnDefinition) -> bool {
    column.constraints.iter().any(|constraint| {
        matches!(
            constraint.constraint,
            ast::ColumnConstraint::Generated { .. }
        )
    })
}

impl TableRows {
    fn capture(conn: &Arc<Connection>, table: String) -> Result<Self> {
        let mut rows = query(conn, &format!("SELECT * FROM \"{table}\""))?;
        rows.sort();
        Ok(Self { table, rows })
    }
}

fn query(conn: &Arc<Connection>, sql: &str) -> Result<Vec<Vec<Value>>> {
    Ok(conn.prepare(sql)?.run_collect_rows()?)
}
