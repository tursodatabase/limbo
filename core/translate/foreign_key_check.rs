use crate::alloc::{vec, Arc, TursoIteratorExt, Vec};
use crate::namespace::NamespaceId;
use crate::ops::{
    row_loop::{Loop, Rows, Steps},
    Block, EmitRow, OpenCursor, Scope, Val, Value,
};
use crate::schema::{BTreeTable, FkCheckItem, FkCheckParent, Index, Schema, Table};
use crate::translate::emitter::{emit_columns_and_dependencies, Resolver};
use crate::translate::fkeys::{
    copy_context_columns_with_affinity, open_read_index, open_read_table,
};
use crate::translate::plan::IterationDirection;
use crate::vdbe::{builder::ProgramBuilder, insn::Insn};
use crate::{LimboError, Result};

struct ChildToCheck {
    table: Arc<BTreeTable>,
    items: Vec<FkCheckItem>,
}

pub fn translate_foreign_key_check(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    database_id: usize,
    namespace_id: NamespaceId,
    table_name: Option<&str>,
) -> Result<()> {
    let children = resolver.with_schema(database_id, |schema| match table_name {
        Some(table_name) => children_of_table(schema, namespace_id, table_name),
        None => children_of_all_tables(schema),
    })?;

    for child in &children {
        emit_check_of_child(program, resolver, database_id, child)?;
    }
    Ok(())
}

fn children_of_table(
    schema: &Schema,
    namespace_id: NamespaceId,
    table_name: &str,
) -> Result<Vec<ChildToCheck>> {
    let table = match schema.get_table(namespace_id, table_name) {
        Some(table) => table.btree(),
        None if schema.get_view(namespace_id, table_name).is_some()
            || schema
                .get_materialized_view(namespace_id, table_name)
                .is_some() =>
        {
            None
        }
        None => {
            return Err(LimboError::ParseError(format!(
                "no such table: {table_name}"
            )))
        }
    };
    let Some(table) = table else {
        return Ok(vec![]);
    };
    Ok(child_to_check(schema, namespace_id, table)?
        .into_iter()
        .try_collect()?)
}

fn children_of_all_tables(schema: &Schema) -> Result<Vec<ChildToCheck>> {
    let mut children = vec![];
    for namespace_id in schema.namespace_ids() {
        for table in schema.tables(namespace_id) {
            let Table::BTree(table) = table.as_ref() else {
                continue;
            };
            children.extend(child_to_check(schema, namespace_id, table.clone())?);
        }
    }
    Ok(children)
}

fn child_to_check(
    schema: &Schema,
    namespace_id: NamespaceId,
    table: Arc<BTreeTable>,
) -> Result<Option<ChildToCheck>> {
    if table.foreign_keys.is_empty() {
        return Ok(None);
    }
    let items = schema.resolved_fks_for_check(namespace_id, &table)?;
    Ok(Some(ChildToCheck { table, items }))
}

enum OpenParent {
    Missing,
    Rowid {
        cursor_id: usize,
    },
    Index {
        cursor_id: usize,
        parent_tbl: Arc<BTreeTable>,
        index: Arc<Index>,
    },
}

fn emit_check_of_child(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    database_id: usize,
    child: &ChildToCheck,
) -> Result<()> {
    let child_cursor_id = open_read_table(program, &child.table, database_id);
    let parents: Vec<OpenParent> = child
        .items
        .iter()
        .map(|item| match &item.parent {
            FkCheckParent::Missing => OpenParent::Missing,
            FkCheckParent::Rowid { parent_tbl } => OpenParent::Rowid {
                cursor_id: open_read_table(program, parent_tbl, database_id),
            },
            FkCheckParent::Index { parent_tbl, index } => OpenParent::Index {
                cursor_id: open_read_index(program, index, database_id),
                parent_tbl: parent_tbl.clone(),
                index: index.clone(),
            },
        })
        .try_collect()?;

    // Each row of the result goes through the same registers.
    let result_row = Scope::new(program).declare_row(4);
    let rowid_reg = program.alloc_register();
    let child_rowid = Val::seam_from_register(rowid_reg);
    let rows = Rows::Scan {
        cursor: OpenCursor::seam_from_cursor_id(child_cursor_id),
        direction: IterationDirection::Forwards,
        counted_as: Steps::Search,
    };
    Scope::new(program).run(Loop::new(rows, |cx, _| -> Result<()> {
        let program = cx.seam_program();
        program.emit_insn(Insn::RowId {
            cursor_id: child_cursor_id,
            dest: rowid_reg,
        });
        let key_columns = child
            .items
            .iter()
            .flat_map(|item| item.child_pos.iter().copied());
        let columns = emit_columns_and_dependencies(
            program,
            &child.table,
            child_cursor_id,
            rowid_reg,
            key_columns,
            resolver,
        )?;

        for (item, parent) in child.items.iter().zip(&parents) {
            // A key with a NULL, or with a parent row, jumps to the end of this
            // block: no violation.
            Scope::new(program).run(Block::new(|cx, next_fk| {
                let program = cx.seam_program();
                for &pos in item.child_pos.iter() {
                    program.emit_insn(Insn::IsNull {
                        reg: columns.to_column_reg(pos),
                        target_pc: next_fk.seam_to_label(),
                    });
                }

                match parent {
                    OpenParent::Missing => {}
                    OpenParent::Rowid { cursor_id } => {
                        let violation = program.allocate_label();
                        let key_reg = program.alloc_register();
                        program.emit_insn(Insn::Copy {
                            src_reg: columns.to_column_reg(item.child_pos[0]),
                            dst_reg: key_reg,
                            extra_amount: 0,
                        });
                        program.emit_insn(Insn::MustBeInt {
                            reg: key_reg,
                            target_pc: Some(violation),
                        });
                        program.emit_insn(Insn::NotExists {
                            cursor: *cursor_id,
                            rowid_reg: key_reg,
                            target_pc: violation,
                        });
                        program.emit_insn(Insn::Goto {
                            target_pc: next_fk.seam_to_label(),
                        });
                        program.preassign_label_to_next_insn(violation);
                    }
                    OpenParent::Index {
                        cursor_id,
                        parent_tbl,
                        index,
                    } => {
                        let key_len = item.child_pos.len();
                        let key_start = copy_context_columns_with_affinity(
                            program,
                            &columns,
                            &item.child_pos,
                            index,
                            parent_tbl,
                        );
                        program.emit_insn(Insn::Found {
                            cursor_id: *cursor_id,
                            target_pc: next_fk.seam_to_label(),
                            record_reg: key_start,
                            num_regs: key_len,
                        });
                    }
                }

                Scope::new(program).run(EmitRow::into(
                    result_row,
                    [
                        Value::Text(child.table.name.as_str().to_string()),
                        Value::Of(child_rowid),
                        Value::Text(item.parent_table.clone()),
                        Value::Int(item.fkid as i64),
                    ],
                ));
            }));
        }
        Ok(())
    }))?;

    program.emit_insn(Insn::Close {
        cursor_id: child_cursor_id,
    });
    for parent in &parents {
        match parent {
            OpenParent::Missing => {}
            OpenParent::Rowid { cursor_id } | OpenParent::Index { cursor_id, .. } => {
                program.emit_insn(Insn::Close {
                    cursor_id: *cursor_id,
                });
            }
        }
    }
    Ok(())
}
