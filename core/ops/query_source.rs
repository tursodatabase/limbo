//! The cursors of a source of a query.
//!
//! [`OpenSource`] gives each cursor that the access path of one table of
//! the FROM clause needs, and opens it for the statement. The paths in the
//! comments are relative to `core/translate/`.

use std::sync::Arc;

use super::{val::OpenCursor, Operation};
use crate::{
    schema::{Index, Table},
    translate::{
        emitter::{OperationMode, Resolver, UpdateRowSource},
        plan::{JoinedTable, Operation as PlanOperation, Scan, Search},
    },
    vdbe::{
        builder::{CursorKey, ProgramBuilder},
        insn::Insn,
        CursorID,
    },
    LimboError, Result,
};

/// Whether a statement may write a virtual table that is read-only.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadOnlyVirtualTables {
    /// A write is an error.
    Refuse,
    /// The page table of the database takes writes, and starts no
    /// transaction of its own. Only for tests of the command-line tool.
    WritePagesForTesting,
}

/// The cursors of one source. A cursor that the access path does not need
/// is `None`.
///
/// No site reads the handles yet: the code of the loop still finds each
/// cursor again by its key (`JoinedTable::resolve_cursors`).
#[derive(Debug, Clone, Copy)]
#[allow(dead_code)]
pub struct SourceCursors {
    pub table: Option<OpenCursor>,
    pub index: Option<OpenCursor>,
}

/// Gives the cursors of `table` and opens them, for the access path that
/// the plan chose (`table.op`) and for what the statement does with the
/// rows (`mode`).
///
/// After it, each cursor is open that the loop over the table reads, and
/// each cursor that the statement writes through:
/// - SELECT opens for read. A covering index needs no table cursor.
/// - UPDATE opens the table and the index of the access path for write.
///   The statement opens the other indexes later.
/// - DELETE opens the table and each of its indexes for write, because it
///   deletes the entry of the row from each.
/// - A virtual table is opened, and a write begins its transaction.
///
/// The cursor of an ephemeral index is not opened here: the code that
/// builds the index opens it.
///
/// Sites: each table of the join order (`main_loop/init.rs`).
pub struct OpenSource<'a, 'r, 's> {
    pub table: &'a JoinedTable,
    pub mode: &'a OperationMode,
    pub resolver: &'r Resolver<'s>,
    pub read_only_virtual_tables: ReadOnlyVirtualTables,
}

impl Operation for OpenSource<'_, '_, '_> {
    type Output = Result<SourceCursors>;

    fn lower(self, program: &mut ProgramBuilder) -> Result<SourceCursors> {
        let Self {
            table,
            mode,
            resolver,
            read_only_virtual_tables,
        } = self;
        let db = table.namespace.database_id;
        let (table_cursor, index_cursor) = table.open_cursors(program, mode.clone(), resolver)?;
        let cursors = SourceCursors {
            table: table_cursor.map(|cursor| OpenCursor { cursor }),
            index: index_cursor.map(|cursor| OpenCursor { cursor }),
        };
        match &table.op {
            PlanOperation::Scan(Scan::BTreeTable { index, .. }) => {
                let Table::BTree(btree) = &table.table else {
                    return Ok(cursors);
                };
                let index_root = || {
                    index
                        .as_ref()
                        .expect("a scan with an index cursor has an index")
                        .root_page
                };
                match mode {
                    OperationMode::SELECT => {
                        if let Some(cursor) = table_cursor {
                            open(program, Access::Read, cursor, btree.root_page, db);
                        }
                        if let Some(cursor) = index_cursor {
                            open(program, Access::Read, cursor, index_root(), db);
                        }
                    }
                    OperationMode::DELETE => {
                        let cursor = table_cursor
                            .expect("table cursor is always opened in OperationMode::DELETE");
                        open(program, Access::Write, cursor, btree.root_page, db);
                        if let Some(cursor) = index_cursor {
                            open(program, Access::Write, cursor, index_root(), db);
                        }
                        open_other_indexes_for_write(program, table, resolver)?;
                    }
                    OperationMode::UPDATE(UpdateRowSource::Normal) => {
                        let cursor = table_cursor
                            .expect("table cursor is always opened in OperationMode::UPDATE");
                        open(program, Access::Write, cursor, btree.root_page, db);
                        if let Some(cursor) = index_cursor {
                            open(program, Access::Write, cursor, index_root(), db);
                        }
                    }
                    // The loop reads a copy of the rows. The statement
                    // writes the table that the copy came from.
                    OperationMode::UPDATE(UpdateRowSource::PrebuiltEphemeralTable {
                        target_table,
                        ..
                    }) => {
                        let target_db = target_table.namespace.database_id;
                        let cursor =
                            program.resolve_cursor_id(&CursorKey::table(target_table.internal_id));
                        let root = target_table
                            .btree()
                            .expect("the target of an UPDATE through a copy is a B-tree table")
                            .root_page;
                        open(program, Access::Write, cursor, root, target_db);
                        if let Some(cursor) = index_cursor {
                            open(program, Access::Write, cursor, index_root(), target_db);
                        }
                    }
                    _ => {}
                }
            }
            PlanOperation::Scan(Scan::VirtualTable { .. }) => {
                let Table::Virtual(virtual_table) = &table.table else {
                    return Ok(cursors);
                };
                let is_write = matches!(
                    mode,
                    OperationMode::INSERT | OperationMode::UPDATE { .. } | OperationMode::DELETE
                );
                let writes_pages = {
                    #[cfg(feature = "cli_only")]
                    {
                        read_only_virtual_tables == ReadOnlyVirtualTables::WritePagesForTesting
                            && virtual_table.name == crate::dbpage::DBPAGE_TABLE_NAME
                    }
                    #[cfg(not(feature = "cli_only"))]
                    {
                        let _ = read_only_virtual_tables;
                        false
                    }
                };
                if is_write && virtual_table.readonly() && !writes_pages {
                    return Err(LimboError::ReadOnly);
                }
                if let Some(cursor_id) = table_cursor {
                    program.emit_insn(Insn::VOpen { cursor_id });
                    if is_write && !writes_pages {
                        program.emit_insn(Insn::VBegin { cursor_id });
                    }
                }
            }
            PlanOperation::Scan(_) => {}
            PlanOperation::Search(search) => {
                match mode {
                    OperationMode::SELECT => {
                        if let Some(cursor) = table_cursor {
                            open(
                                program,
                                Access::Read,
                                cursor,
                                table.table.get_root_page()?,
                                db,
                            );
                        }
                    }
                    OperationMode::DELETE | OperationMode::UPDATE { .. } => {
                        let cursor = table_cursor.expect(
                            "table cursor is always opened in OperationMode::DELETE or OperationMode::UPDATE",
                        );
                        open(
                            program,
                            Access::Write,
                            cursor,
                            table.table.get_root_page()?,
                            db,
                        );
                        // UPDATE opens the other indexes later, apart from
                        // the loop.
                        if matches!(mode, OperationMode::DELETE) {
                            open_other_indexes_for_write(program, table, resolver)?;
                        }
                    }
                    _ => {
                        return Err(LimboError::InternalError(
                            "INSERT mode is not supported for Search operations".to_string(),
                        ));
                    }
                }
                let search_index = match search {
                    Search::Seek {
                        index: Some(index), ..
                    }
                    | Search::InSeek {
                        index: Some(index), ..
                    } => Some(index),
                    _ => None,
                };
                // The code that builds an ephemeral index opens its cursor.
                if let Some(index) = search_index.filter(|index| !index.ephemeral) {
                    let cursor =
                        index_cursor.expect("index cursor is always opened in Seek with index");
                    match mode {
                        OperationMode::SELECT => {
                            open(program, Access::Read, cursor, index.root_page, db);
                        }
                        OperationMode::UPDATE { .. } | OperationMode::DELETE => {
                            open(program, Access::Write, cursor, index.root_page, db);
                        }
                        _ => {
                            return Err(LimboError::InternalError(
                                "INSERT mode is not supported for indexed Search operations"
                                    .to_string(),
                            ));
                        }
                    }
                }
            }
            PlanOperation::IndexMethodQuery(_) => {
                let index_root = |table: &JoinedTable| {
                    table
                        .op
                        .index()
                        .expect("an index method query has an index")
                        .root_page
                };
                let index_cursor =
                    index_cursor.expect("an index method query always has an index cursor");
                match mode {
                    OperationMode::SELECT => {
                        if let Some(cursor) = table_cursor {
                            open(
                                program,
                                Access::Read,
                                cursor,
                                table.table.get_root_page()?,
                                db,
                            );
                        }
                        open(program, Access::Read, index_cursor, index_root(table), db);
                    }
                    OperationMode::DELETE => {
                        if let Some(cursor) = table_cursor {
                            open(
                                program,
                                Access::Write,
                                cursor,
                                table.table.get_root_page()?,
                                db,
                            );
                        }
                        open(program, Access::Write, index_cursor, index_root(table), db);
                        open_other_indexes_for_write(program, table, resolver)?;
                    }
                    OperationMode::UPDATE { .. } => {
                        let cursor = table_cursor.expect(
                            "table cursor is always opened in OperationMode::UPDATE for IndexMethodQuery",
                        );
                        open(
                            program,
                            Access::Write,
                            cursor,
                            table.table.get_root_page()?,
                            db,
                        );
                        open(program, Access::Write, index_cursor, index_root(table), db);
                    }
                    _ => panic!("Unsupported operation mode for index method"),
                }
            }
            PlanOperation::HashJoin(_) => {
                only_select(mode, "Hash joins should only occur in SELECT operations");
                // This is the probe table. An earlier source opened the
                // build table.
                if let Some(cursor) = table_cursor {
                    let Table::BTree(btree) = &table.table else {
                        panic!("Expected hash join probe table to be a BTree table");
                    };
                    open(program, Access::Read, cursor, btree.root_page, db);
                }
            }
            PlanOperation::MultiIndexScan(multi_index) => {
                only_select(
                    mode,
                    "Multi-index scans should only occur in SELECT operations",
                );
                let Table::BTree(btree) = &table.table else {
                    panic!("Expected multi-index scan table to be a BTree table");
                };
                if let Some(cursor) = table_cursor {
                    open(program, Access::Read, cursor, btree.root_page, db);
                }
                // Each branch reads an index of its own.
                for index in multi_index
                    .branches
                    .iter()
                    .filter_map(|branch| branch.index.as_ref())
                {
                    let cursor = program.alloc_cursor_index_if_not_exists(
                        CursorKey::index(table.internal_id, index.clone()),
                        index,
                    )?;
                    open(program, Access::Read, cursor, index.root_page, db);
                }
            }
        }
        Ok(cursors)
    }
}

/// An access path that only a SELECT can have.
fn only_select(mode: &OperationMode, message: &str) {
    if !matches!(mode, OperationMode::SELECT) {
        unreachable!("{message}");
    }
}

/// Gives a cursor to each index of `table` that its access path does not
/// use, and opens it for write. A DELETE needs them: it deletes the entry
/// of the row from each index.
fn open_other_indexes_for_write(
    program: &mut ProgramBuilder,
    table: &JoinedTable,
    resolver: &Resolver,
) -> Result<()> {
    let db = table.namespace.database_id;
    let indexes: Vec<Arc<Index>> = resolver.with_schema(db, |schema| {
        schema
            .get_indices(table.namespace.id, table.table.name())
            .cloned()
            .collect()
    });
    let used = table.op.index();
    for index in &indexes {
        if used.is_some_and(|used| used.name.eq_ignore_ascii_case(index.name.as_str())) {
            continue;
        }
        let cursor = program.alloc_cursor_index(
            Some(CursorKey::index(table.internal_id, index.clone())),
            index,
        )?;
        open(program, Access::Write, cursor, index.root_page, db);
    }
    Ok(())
}

/// What the statement does through a cursor.
#[derive(Clone, Copy)]
enum Access {
    Read,
    Write,
}

/// Opens `cursor` on the B-tree with root page `root` of database `db`.
fn open(program: &mut ProgramBuilder, access: Access, cursor: CursorID, root: i64, db: usize) {
    program.emit_insn(match access {
        Access::Read => Insn::OpenRead {
            cursor_id: cursor,
            root_page: root,
            db,
        },
        Access::Write => Insn::OpenWrite {
            cursor_id: cursor,
            root_page: root.into(),
            db,
        },
    });
}
