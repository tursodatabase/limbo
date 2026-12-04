//! The build of an index from the rows of its table.
//!
//! The operations are:
//! - [`NewIndexStorage`], which makes the storage of a new index and gives
//!   the [`IndexStorage`] that the catalog row and the build name;
//! - [`BuildIndex`], which reads each row of the table and writes its key
//!   to the index.
//!
//! The paths in the comments are relative to `core/translate/`.

use std::sync::Arc;

use super::{val::Val, Operation};
use crate::{
    alloc::TursoIteratorExt,
    error::SQLITE_CONSTRAINT_UNIQUE,
    namespace::NamespaceRef,
    schema::{BTreeTable, Index, IndexColumn, PseudoCursorType, Table},
    storage::pager::CreateBTreeFlags,
    translate::{
        emitter::Resolver,
        expr::{
            bind_self_reference, emit_stored_column, emit_table_column, translate_condition_expr,
            translate_expr, ConditionMetadata, SelfReference,
        },
        insert::format_unique_violation_desc,
        plan::{
            ColumnUsedMask, IterationDirection, JoinedTable, Operation as PlanOperation, Scan,
            TableReferences,
        },
    },
    vdbe::{
        builder::{CursorKey, CursorType, ProgramBuilder, SelfTableContext},
        insn::{to_u32, ClearBtreeCount, IdxInsertFlags, Insn, RegisterOrLiteral, SorterOpenData},
        BranchOffset,
    },
    Result,
};

/// The storage of an index that the statement made, and the cursor that
/// the build writes it through.
pub struct IndexStorage {
    cursor: usize,
    root: Val,
}

impl IndexStorage {
    /// The root page of the index, for its row in the catalog. It is 0 for
    /// an index method that has no B-tree.
    pub fn root(&self) -> Val {
        self.root
    }
}

/// Makes the storage of the new index `index` in database `db`: an empty
/// B-tree, or what the index method of the index creates.
///
/// The cursor of the index gets its number here and is not opened.
/// [`BuildIndex`] opens it. Sites: CREATE INDEX (`index.rs`).
pub struct NewIndexStorage<'a> {
    pub db: usize,
    pub index: &'a Arc<Index>,
}

impl Operation for NewIndexStorage<'_> {
    type Output = Result<IndexStorage>;

    fn lower(self, program: &mut ProgramBuilder) -> Result<IndexStorage> {
        let root_reg = program.alloc_register();
        let cursor = program.alloc_cursor_index(None, self.index)?;
        if self.index.index_method.is_some() && !self.index.is_backing_btree_index() {
            program.emit_insn(Insn::IndexMethodCreate {
                db: self.db,
                cursor_id: cursor,
            });
            // The catalog row of an index method has the root page 0, as
            // the row of a virtual table has.
            program.emit_insn(Insn::Integer {
                value: 0,
                dest: root_reg,
            });
        } else {
            program.emit_insn(Insn::CreateBtree {
                db: self.db,
                root: root_reg,
                flags: CreateBTreeFlags::new_index(),
            });
        }
        Ok(IndexStorage {
            cursor,
            root: Val { reg: root_reg },
        })
    }
}

/// Where a [`BuildIndex`] writes the keys.
pub enum Target<'a> {
    /// The storage that the statement made. Sites: CREATE INDEX
    /// (`index.rs`).
    New(&'a IndexStorage),
    /// The B-tree that the index has. The build removes its entries first,
    /// after it has read and sorted each key of the table. So a statement
    /// journal can restore the entries when the build fails later. Sites:
    /// REINDEX (`index.rs`), and the indexes of a table whose rows ALTER
    /// TABLE wrote again (`alter.rs`).
    Replace,
}

/// Reads each row of `table` and writes its key to `index`. A row that
/// fails the WHERE clause of a partial index gets no key.
///
/// The keys go through a sorter, and the index gets them in key order. The
/// statement halts with the error of a UNIQUE constraint when a unique
/// index gets two equal keys. An index method with no B-tree gets each key
/// directly, in the order of the table.
///
/// The operation closes its cursors.
pub struct BuildIndex<'a, 'r, 's> {
    pub resolver: &'r Resolver<'s>,
    pub namespace: NamespaceRef,
    pub table: &'a Arc<BTreeTable>,
    pub index: &'a Arc<Index>,
    pub target: Target<'a>,
}

impl Operation for BuildIndex<'_, '_, '_> {
    type Output = Result<()>;

    fn lower(self, program: &mut ProgramBuilder) -> Result<()> {
        let (resolver, namespace, tbl, idx) =
            (self.resolver, self.namespace, self.table, self.index);
        let db = namespace.database_id;
        let (index_cursor, index_root, clear_root) = match self.target {
            Target::New(storage) => (
                storage.cursor,
                RegisterOrLiteral::Register(storage.root.reg),
                None,
            ),
            Target::Replace => (
                program.alloc_cursor_index(None, idx)?,
                RegisterOrLiteral::Literal(idx.root_page),
                Some(idx.root_page),
            ),
        };

        let table_ref = program.table_reference_counter.next();
        let table_cursor = program.alloc_cursor_id_keyed(
            CursorKey::table(table_ref),
            CursorType::BTreeTable(tbl.clone()),
        );
        let sorter_cursor = program.alloc_cursor_id(CursorType::Sorter);
        let pseudo_cursor = program.alloc_cursor_id(CursorType::Pseudo(PseudoCursorType {
            column_count: tbl.columns().len(),
        }));
        let key_columns = idx.columns.len();

        let mut table_references = TableReferences::new(
            vec![JoinedTable {
                op: PlanOperation::Scan(Scan::BTreeTable {
                    iter_dir: IterationDirection::Forwards,
                    index: None,
                }),
                unmatched_right_rows_plan: None,
                table: Table::BTree(tbl.clone()),
                identifier: tbl.name.to_ascii_lowercase(),
                has_alias: false,
                internal_id: table_ref,
                join_info: None,
                col_used_mask: ColumnUsedMask::default(),
                column_use_counts: Vec::new(),
                expression_index_usages: Vec::new(),
                namespace,
                indexed: None,
                plan_estimate: None,
                row_filter: None,
            }],
            vec![],
        );
        let where_clause = match &idx.where_clause {
            Some(where_clause) => {
                let mut where_clause = where_clause.as_ref().clone();
                bind_self_reference(
                    &mut where_clause,
                    &Table::BTree(tbl.clone()),
                    table_ref,
                    namespace,
                    SelfReference::PartialIndexWhere,
                    resolver,
                )?;
                Some(where_clause)
            }
            None => None,
        };
        let scan = KeyScan {
            resolver,
            table: tbl,
            index: idx,
            table_cursor,
            where_clause: where_clause.as_ref(),
        };

        if idx
            .index_method
            .as_ref()
            .is_some_and(|m| !m.definition().backing_btree)
        {
            program.emit_insn(Insn::OpenRead {
                cursor_id: table_cursor,
                root_page: tbl.root_page,
                db,
            });
            program.emit_insn(Insn::OpenWrite {
                cursor_id: index_cursor,
                root_page: index_root,
                db,
            });
            scan.lower(
                program,
                &mut table_references,
                |program, key_reg, record_reg| {
                    program.emit_insn(Insn::IdxInsert {
                        cursor_id: index_cursor,
                        record_reg,
                        unpacked_start: Some(key_reg),
                        unpacked_count: Some((key_columns + 1) as u32),
                        flags: IdxInsertFlags::new().use_seek(false),
                    });
                },
            )?;
        } else {
            let order_collations_nulls = idx
                .columns
                .iter()
                .map(|c| (c.order, c.collation.clone(), c.nulls_order))
                .try_collect()?;
            program.emit_insn(Insn::SorterOpen {
                data: Box::new(SorterOpenData {
                    cursor_id: sorter_cursor,
                    columns: key_columns,
                    order_collations_nulls,
                }),
            });
            // `SorterData` moves each sorted record into the content
            // register of the pseudo cursor. The two must name the same
            // register.
            let content_reg = program.alloc_register();
            program.emit_insn(Insn::OpenPseudo {
                cursor_id: pseudo_cursor,
                content_reg,
                num_fields: key_columns + 1,
            });
            program.emit_insn(Insn::OpenRead {
                cursor_id: table_cursor,
                root_page: tbl.root_page,
                db,
            });
            scan.lower(program, &mut table_references, |program, _, record_reg| {
                program.emit_insn(Insn::SorterInsert {
                    cursor_id: sorter_cursor,
                    record_reg,
                });
            })?;

            if let Some(root) = clear_root {
                program.emit_insn(Insn::ClearBtree {
                    db,
                    root,
                    count: ClearBtreeCount::Nothing,
                });
            }
            program.emit_insn(Insn::OpenWrite {
                cursor_id: index_cursor,
                root_page: index_root,
                db,
            });

            let sorted_loop_start = program.allocate_label();
            let sorted_loop_end = program.allocate_label();
            program.emit_insn(Insn::SorterSort {
                cursor_id: sorter_cursor,
                pc_if_empty: sorted_loop_end,
            });
            if idx.unique {
                // The first key has no key before it, so the first turn
                // jumps over the comparison. Each later turn starts at the
                // comparison, which jumps back to this `Goto` when the key
                // differs from the key before it.
                let keys_differ = program.allocate_label();
                let after_compare = program.allocate_label();
                program.preassign_label_to_next_insn(keys_differ);
                program.emit_insn(Insn::Goto {
                    target_pc: after_compare,
                });
                program.preassign_label_to_next_insn(sorted_loop_start);
                program.emit_insn(Insn::SorterCompare {
                    cursor_id: sorter_cursor,
                    sorted_record_reg: content_reg,
                    num_regs: key_columns,
                    pc_when_nonequal: keys_differ,
                });
                program.emit_insn(Insn::Halt {
                    constraint_info: None,
                    err_code: SQLITE_CONSTRAINT_UNIQUE,
                    description: format_unique_violation_desc(tbl, idx),
                    on_error: None,
                    description_reg: None,
                });
                program.preassign_label_to_next_insn(after_compare);
            } else {
                program.preassign_label_to_next_insn(sorted_loop_start);
            }
            program.emit_insn(Insn::SorterData {
                pseudo_cursor,
                cursor_id: sorter_cursor,
                dest_reg: content_reg,
            });
            program.emit_insn(Insn::SeekEnd {
                cursor_id: index_cursor,
            });
            program.emit_insn(Insn::IdxInsert {
                cursor_id: index_cursor,
                record_reg: content_reg,
                unpacked_start: None,
                unpacked_count: None,
                flags: IdxInsertFlags::new().use_seek(false),
            });
            program.emit_insn(Insn::SorterNext {
                cursor_id: sorter_cursor,
                pc_if_next: sorted_loop_start,
            });
            program.preassign_label_to_next_insn(sorted_loop_end);
        }

        program.close_cursors(&[sorter_cursor, table_cursor, index_cursor]);
        Ok(())
    }
}

/// The scan of the table that makes the key record of each row.
struct KeyScan<'a, 'r, 's> {
    resolver: &'r Resolver<'s>,
    table: &'a Arc<BTreeTable>,
    index: &'a Arc<Index>,
    table_cursor: usize,
    where_clause: Option<&'a crate::ast::Expr>,
}

impl KeyScan<'_, '_, '_> {
    /// Emits the loop over the table. `store` emits the instruction that
    /// takes the key of a row. It gets the first register of the key and
    /// the register of the key record.
    fn lower(
        &self,
        program: &mut ProgramBuilder,
        table_references: &mut TableReferences,
        store: impl FnOnce(&mut ProgramBuilder, usize, usize),
    ) -> Result<()> {
        let columns = &self.index.columns;
        let loop_start = program.allocate_label();
        let loop_end = program.allocate_label();
        program.emit_insn(Insn::Rewind {
            cursor_id: self.table_cursor,
            pc_if_empty: loop_end,
        });
        program.preassign_label_to_next_insn(loop_start);

        let mut skip_row: Option<BranchOffset> = None;
        if let Some(where_clause) = self.where_clause {
            let label = program.allocate_label();
            let condition_true = program.allocate_label();
            translate_condition_expr(
                program,
                table_references,
                where_clause,
                ConditionMetadata {
                    jump_if_condition_is_true: false,
                    jump_target_when_false: label,
                    jump_target_when_true: condition_true,
                    jump_target_when_null: label,
                },
                self.resolver,
            )?;
            program.preassign_label_to_next_insn(condition_true);
            skip_row = Some(label);
        }

        // The key is the columns of the index and then the rowid.
        let key_reg = program.alloc_registers(columns.len() + 1);
        for (position, column) in columns.iter().enumerate() {
            self.lower_key_column(program, table_references, column, key_reg + position)?;
        }
        program.emit_insn(Insn::RowId {
            cursor_id: self.table_cursor,
            dest: key_reg + columns.len(),
        });
        let record_reg = program.alloc_register();
        program.emit_insn(Insn::MakeRecord {
            start_reg: to_u32(key_reg),
            count: to_u32(columns.len() + 1),
            dest_reg: to_u32(record_reg),
            index_name: Some(self.index.name.as_str().to_string()),
            affinity_str: None,
        });
        store(program, key_reg, record_reg);

        if let Some(skip_row) = skip_row {
            program.preassign_label_to_next_insn(skip_row);
        }
        program.emit_insn(Insn::Next {
            cursor_id: self.table_cursor,
            pc_if_next: loop_start,
            fullscan: false,
            is_index: false,
        });
        program.preassign_label_to_next_insn(loop_end);
        Ok(())
    }

    /// Computes one column of the key of the row that the cursor is on.
    fn lower_key_column(
        &self,
        program: &mut ProgramBuilder,
        table_references: &mut TableReferences,
        column: &IndexColumn,
        dest_reg: usize,
    ) -> Result<()> {
        let resolver = self.resolver;
        let target = table_references
            .joined_tables()
            .first()
            .expect("the build of an index reads one table");
        let table_ref_id = target.internal_id;
        if let Some(expr) = column.expression() {
            let mut expr = expr.clone();
            bind_self_reference(
                &mut expr,
                &target.table,
                table_ref_id,
                target.namespace,
                SelfReference::IndexExpression,
                resolver,
            )?;
            let self_table_context = SelfTableContext::ForSelect {
                table_ref_id,
                referenced_tables: table_references.clone(),
            };
            resolver.with_self_table_context(
                program,
                Some(&self_table_context),
                |program, _| {
                    translate_expr(program, Some(table_references), &expr, dest_reg, resolver)?;
                    Ok(())
                },
            )?;
        } else if self.table.columns()[column.pos_in_table].is_virtual_generated() {
            emit_table_column(
                program,
                self.table_cursor,
                table_ref_id,
                table_references,
                &self.table.columns()[column.pos_in_table],
                column.pos_in_table,
                dest_reg,
                resolver,
            )?;
        } else {
            emit_stored_column(
                program,
                self.table_cursor,
                column.pos_in_table,
                dest_reg,
                resolver,
            )?;
        }
        Ok(())
    }
}
