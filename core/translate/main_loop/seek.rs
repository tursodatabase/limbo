use super::*;
use crate::ast;
use crate::schema::Column;
use crate::translate::expr::expr_type::{column_type, ExprType};

/// Converts the seek keys in `start_reg..` to the values the index holds.
/// `keys` are the keys' expressions, or None for a key that is not one, such
/// as a value read from a subquery. `in_list_affinity` is the comparison
/// affinity of an IN list's values, which a key gets before it is encoded.
#[allow(clippy::too_many_arguments)]
pub(crate) fn encode_seek_keys_for_custom_types<'e>(
    program: &mut ProgramBuilder,
    tables: &TableReferences,
    seek_index: &Arc<Index>,
    start_reg: usize,
    keys: impl IntoIterator<Item = Option<&'e ast::Expr>>,
    idx_col_offset: usize,
    in_list_affinity: Option<&str>,
    resolver: &Resolver<'_>,
) -> crate::Result<()> {
    let table = tables
        .find_table_by_identifier(&seek_index.table_name)
        .or_else(|| tables.find_table_by_table_name(&seek_index.table_name))
        .ok_or_else(|| {
            crate::LimboError::InternalError(format!(
                "seek index {} is on table {}, which is not in the query",
                seek_index.name.as_str(),
                seek_index.table_name
            ))
        })?;
    for (i, key) in keys.into_iter().enumerate() {
        let idx_col_pos = idx_col_offset + i;
        if idx_col_pos >= seek_index.columns.len() {
            break;
        }
        let idx_col = &seek_index.columns[idx_col_pos];
        let reg = start_reg + i;
        // A scan reads a string literal or parameter compared with a value of
        // a custom type as a value of the type, so the key is converted as the
        // scan converts it. A column holds the stored value; an expression
        // column holds the expression's value, which is the value as read.
        let read_as = match key {
            Some(key) => {
                crate::translate::expr::read_untyped_operand_as(key, resolver.schema(), || {
                    index_column_value_type(table, idx_col, resolver)
                })?
            }
            None => None,
        };
        if let Some(resolved) = read_as {
            crate::translate::expr::emit_untyped_operand_store(program, &resolved, reg, resolver)?;
            if idx_col.expression().is_some() {
                crate::translate::expr::emit_expression_form(program, &resolved, reg, resolver)?;
            }
            continue;
        }
        if let Some(affinities) = in_list_affinity {
            // ENCODE gets the value the scan compares: `1.0` with INTEGER
            // affinity is `1`, which boolean accepts.
            program.emit_insn(Insn::Affinity {
                start_reg: reg,
                count: std::num::NonZeroUsize::MIN,
                affinities: affinities.to_string(),
            });
        }
        // An expression column holds the expression's value, not a column's.
        if idx_col.expression().is_some() {
            continue;
        }
        let table_col = index_table_column(table, idx_col)?;
        let Some(resolved) = resolver
            .schema()
            .resolve_type(&table_col.ty_str, table.is_strict())?
        else {
            continue;
        };
        // A scan compares the key with the decoded column value. When DECODE
        // returns the stored value unchanged, the key is compared as it is,
        // so the seek must not encode it either.
        if resolved.reads_stored_values_unchanged()
            || resolved.chain.iter().all(|td| td.encode().is_none())
        {
            continue;
        }
        // The index holds encoded values, so the key is encoded too. COERCE
        // does not run: the column's limits apply to what it stores, not to
        // what it is compared with. `n = 3.504` on a numeric(10,2) column
        // matches no row instead of matching 3.50.
        // An array index holds arrays whose elements are encoded. A text key
        // such as '{1,2}' is parsed into an array first, as when it is stored.
        if table_col.is_array() {
            crate::translate::expr::emit_array_leaf_loop(
                program,
                reg,
                table_col.array_dimensions(),
                crate::translate::expr::ArrayInput::TextIfArray,
                |program, leaf_reg| emit_seek_key_encode(program, &resolved, leaf_reg, resolver),
            )?;
        } else {
            emit_seek_key_encode(program, &resolved, reg, resolver)?;
        }
    }
    Ok(())
}

/// The type of the values the index column holds, as a scan reads them.
fn index_column_value_type(
    table: &Table,
    idx_col: &IndexColumn,
    resolver: &Resolver<'_>,
) -> crate::Result<ExprType> {
    match idx_col.expression() {
        Some(expr) => {
            let btree = table.btree().ok_or_else(|| {
                crate::LimboError::InternalError(format!(
                    "expression index on {}, which is not a B-tree table",
                    table.name()
                ))
            })?;
            crate::translate::index::expression_type(
                expr,
                &btree,
                resolver.schema(),
                resolver.catalog.symbol_table,
            )
        }
        None => Ok(column_type(
            index_table_column(table, idx_col)?,
            table.is_strict(),
            resolver.schema(),
        )),
    }
}

fn index_table_column<'a>(table: &'a Table, idx_col: &IndexColumn) -> crate::Result<&'a Column> {
    table.columns().get(idx_col.pos_in_table).ok_or_else(|| {
        crate::LimboError::InternalError(format!(
            "index column {} is not a column of table {}",
            idx_col.pos_in_table,
            table.legacy_name()
        ))
    })
}

/// Emits the ENCODE of each of `chain`'s types on the key in `reg`. NULL is
/// left as it is.
fn emit_seek_key_encode(
    program: &mut ProgramBuilder,
    resolved: &crate::schema::ResolvedType,
    reg: usize,
    resolver: &Resolver<'_>,
) -> crate::Result<()> {
    // NULL is left as it is.
    Scope::new(program).run(SkipWhenNull(Val::seam_from_register(reg)).over(|cx| {
        crate::translate::expr::emit_encode_for_comparison(
            cx.seam_program(),
            &resolved.chain,
            resolved.storage_class()?,
            reg,
            resolver,
        )
    }))
}
