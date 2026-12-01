use crate::ast;
use crate::ast::TableInternalId;
use crate::translate::emitter::Resolver;
use crate::translate::expr::{bind_self_reference, walk_expr, SelfReference, WalkControl};
use crate::translate::plan::{ColumnUsedMask, JoinedTable, TableReferences};
use crate::util::exprs_are_equivalent;
use crate::{schema::Index, sync::Arc, Result};

/// Find the selected index key that stores this complete expression.
///
/// GROUP BY and expression translation must use the same match rules.
pub fn selected_expression_index<'a>(
    expr: &ast::Expr,
    table_references: &'a TableReferences,
    resolver: &Resolver<'_>,
) -> Option<(&'a JoinedTable, &'a Arc<Index>, usize)> {
    let (table_id, _) = single_table_column_usage(expr)?;
    let table = table_references.find_joined_table_by_internal_id(table_id)?;
    let index = table.op.index()?;
    let expression_position = index_expression_position(index, expr, table, resolver)?;
    Some((table, index, expression_position))
}

/// The position of the key of `index` that stores `expr`, a bound expression
/// of `table_reference`.
pub fn index_expression_position(
    index: &Index,
    expr: &ast::Expr,
    table_reference: &JoinedTable,
    resolver: &Resolver<'_>,
) -> Option<usize> {
    index.columns.iter().position(|column| {
        column.expr.as_ref().is_some_and(|index_expr| {
            schema_expr_is(
                index_expr,
                SelfReference::IndexExpression,
                expr,
                table_reference,
                resolver,
            )
        })
    })
}

/// Whether `schema_expr`, an expression of `table_reference`'s schema of the
/// given `kind`, bound to `table_reference`, is the bound expression `expr`.
pub fn schema_expr_is(
    schema_expr: &ast::Expr,
    kind: SelfReference,
    expr: &ast::Expr,
    table_reference: &JoinedTable,
    resolver: &Resolver<'_>,
) -> bool {
    let mut bound = schema_expr.clone();
    // An unknown function makes the bind fail. SQLite ignores it while it
    // loads the schema (init.busy in resolve.c), and sqlite3ExprCompare then
    // finds no query expression equal to it, because the query cannot call an
    // unknown function. So a bind error means no match.
    bind_self_reference(
        &mut bound,
        &table_reference.table,
        table_reference.internal_id,
        table_reference.namespace,
        kind,
        resolver,
    )
    .is_ok()
        && exprs_are_equivalent(&bound, expr)
}

/// Determine whether an expression references columns from exactly one table
/// and, if so, which specific columns are used.
///
/// The optimizer only treats an expression index as covering if every column
/// required to compute that expression is satisfied by the index key itself.
/// This helper tells us:
///
/// - `a + b` on table `t` -> returns table `t` plus a mask for `a` and `b`.
/// - `t.a + u.b` -> returns `None` so we do not mis-apply a single-table expression index.
pub fn single_table_column_usage(expr: &ast::Expr) -> Option<(TableInternalId, ColumnUsedMask)> {
    let mut table_id: Option<TableInternalId> = None;
    let mut columns = ColumnUsedMask::default();
    let mut ok = true;
    let _ = walk_expr(expr, &mut |e: &ast::Expr| -> Result<WalkControl> {
        if let ast::Expr::Column { table, column, .. } = e {
            if let Some(existing) = table_id {
                if existing != *table {
                    ok = false;
                    return Ok(WalkControl::SkipChildren);
                }
            } else {
                table_id = Some(*table);
            }
            columns.set(*column)?;
        }
        Ok(WalkControl::Continue)
    });

    if ok {
        table_id.map(|id| (id, columns))
    } else {
        None
    }
}

/// The columns of `table_reference` that `expr`, an expression of its table's
/// schema of the given `kind`, reads.
pub fn expression_index_column_usage(
    expr: &ast::Expr,
    kind: SelfReference,
    table_reference: &JoinedTable,
    resolver: &Resolver<'_>,
) -> Result<ColumnUsedMask> {
    let mut bound_expr = expr.clone();
    bind_self_reference(
        &mut bound_expr,
        &table_reference.table,
        table_reference.internal_id,
        table_reference.namespace,
        kind,
        resolver,
    )?;

    Ok(single_table_column_usage(&bound_expr)
        .map(|(_, columns_mask)| columns_mask)
        .unwrap_or_default())
}
