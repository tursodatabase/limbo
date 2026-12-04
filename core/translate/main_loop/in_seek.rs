use super::*;
use crate::schema::ident::Ident;

/// Emit the start of the two-level loop for an `IN` search.
///
/// The outer loop reads one value from the `IN` list. The inner loop reads all
/// table or index rows that match that value.
/// The main loop and the unmatched-right read use this bytecode shape.
///
/// `row_loop` is the inner loop. The result is the started inner loop, and
/// the outer loop for [emit_in_seek_end].
#[allow(clippy::too_many_arguments)]
pub(super) fn emit_in_seek_start(
    program: &mut ProgramBuilder,
    table_references: &TableReferences,
    resolver: &Resolver<'_>,
    index: Option<&Arc<Index>>,
    source: &InSeekSource,
    table_cursor_id: Option<CursorID>,
    index_cursor_id: Option<CursorID>,
    row_loop: RowLoop,
) -> Result<(RowLoop, InSeekMetadata)> {
    let source_cursor_id =
        open_in_seek_source_cursor(program, table_references, resolver, index, source)?;
    program.emit_insn(Insn::NullRow {
        cursor_id: source_cursor_id,
    });
    let values = Scope::new(program).run(DeclareLoop);
    let values = Scope::new(program).run(BeginLoop {
        of: values,
        rows: Rows::Scan {
            cursor: OpenCursor::seam_from_cursor_id(source_cursor_id),
            direction: IterationDirection::Forwards,
            counted_as: Steps::Search,
        },
    })?;

    let key = emit_in_seek_key(
        program,
        table_references,
        resolver,
        index,
        source,
        source_cursor_id,
        values.next(),
    )?;
    let row_loop = if index.is_none() {
        Scope::new(program).run(BeginLoop {
            of: row_loop,
            rows: Rows::RowWithRowid {
                cursor: OpenCursor::seam_from_cursor_id(
                    table_cursor_id.expect("a rowid IN search must have a table cursor"),
                ),
                rowid: key,
            },
        })?
    } else {
        let index_cursor_id =
            index_cursor_id.expect("an indexed IN search must have an index cursor");
        let row_loop = Scope::new(program).run(BeginLoop {
            of: row_loop,
            rows: Rows::IndexKey {
                cursor: OpenCursor::seam_from_cursor_id(index_cursor_id),
                key,
            },
        })?;
        if let Some(table_cursor_id) = table_cursor_id {
            program.emit_deferred_seek(index_cursor_id, table_cursor_id);
        }
        row_loop
    };

    Ok((row_loop, InSeekMetadata { values }))
}

/// Read the current `IN` value into a new register and return it as a seek
/// key. A NULL value matches nothing, so it jumps to `next_value`. An index
/// holds encoded values, so the key is encoded as for any other index seek.
/// Values of a literal list are encoded when they are inserted into the
/// ephemeral index, so they are not encoded again here.
pub(super) fn emit_in_seek_key(
    program: &mut ProgramBuilder,
    table_references: &TableReferences,
    resolver: &Resolver<'_>,
    index: Option<&Arc<Index>>,
    source: &InSeekSource,
    source_cursor_id: CursorID,
    next_value: Target,
) -> Result<Val> {
    let seek_reg = program.alloc_register();
    program.emit_insn(Insn::Column {
        cursor_id: source_cursor_id,
        column: 0,
        dest: seek_reg,
        default: None,
    });
    program.emit_insn(Insn::IsNull {
        reg: seek_reg,
        target_pc: next_value.seam_to_label(),
    });
    if let (Some(index), InSeekSource::Subquery { .. }) = (index, source) {
        encode_seek_keys_for_custom_types(
            program,
            table_references,
            index,
            seek_reg,
            [None],
            0,
            None,
            resolver,
        )?;
    }
    Ok(Val::seam_from_register(seek_reg))
}

/// Open or reuse the ephemeral cursor that supplies RHS values for an IN-seek.
///
/// Literal lists are materialized once into a unique ephemeral index so both
/// ordinary `Search::InSeek` and multi-index OR branches can drive repeated
/// equality seeks from the same bytecode pattern. Each literal gets the
/// comparison affinity and, when the seek uses an index, is then encoded
/// before it is inserted, so two spellings of one value (`'12:00'` and
/// `'12:00:00'` for a time) become one entry and the matching rows are read
/// once. IN-subqueries already have an ephemeral cursor from subquery
/// translation, so they are reused directly.
pub(super) fn open_in_seek_source_cursor(
    program: &mut ProgramBuilder,
    table_references: &TableReferences,
    resolver: &Resolver<'_>,
    index: Option<&Arc<Index>>,
    source: &InSeekSource,
) -> Result<CursorID> {
    match source {
        InSeekSource::LiteralList { values, affinity } => {
            let filled_once = values
                .iter()
                .all(|value| value.is_constant(resolver))
                .then_some(SkipAfterFirstRun);
            Scope::new(program).run(filled_once.over(|cx| -> Result<CursorID> {
                let program = cx.seam_program();
                let collation = index
                    .as_ref()
                    .and_then(|idx| idx.columns.first())
                    .map_or(CollationSeq::BINARY, |c| c.collation.clone());
                let ephemeral_index = Arc::new(Index {
                    name: Ident::new(String::new()),
                    table_name: String::new(),
                    root_page: 0,
                    columns: crate::alloc::try_vec![IndexColumn {
                        name: String::new(),
                        order: SortOrder::Asc,
                        nulls_order: None,
                        pos_in_table: 0,
                        collation,
                        explicit_collation: None,
                        default: None,
                        expr: None,
                    }]?,
                    unique: true,
                    ephemeral: true,
                    has_rowid: false,
                    where_clause: None,
                    prefilter: None,
                    index_method: None,
                    on_conflict: None,
                    constraint_name: None,
                });
                let eph_cursor = program.alloc_cursor_id(CursorType::BTreeIndex(ephemeral_index));
                program.emit_insn(Insn::OpenEphemeral {
                    cursor_id: eph_cursor,
                    is_table: false,
                });
                let val_reg = program.alloc_register();
                let record_reg = program.alloc_register();
                let affinity_str = affinity.aff_mask().to_string();
                // Each value takes at least three instructions: the value, MakeRecord
                // and IdxInsert.
                program.reserve_insns(values.len() * 3);
                for value in values.iter() {
                    translate_expr_no_constant_opt(
                        program,
                        Some(table_references),
                        value,
                        val_reg,
                        resolver,
                        NoConstantOptReason::InListEphemeral,
                    )?;
                    if let Some(index) = index {
                        encode_seek_keys_for_custom_types(
                            program,
                            table_references,
                            index,
                            val_reg,
                            [Some(value)],
                            0,
                            Some(&affinity_str),
                            resolver,
                        )?;
                    }
                    program.emit_insn(Insn::MakeRecord {
                        start_reg: to_u32(val_reg),
                        count: 1,
                        dest_reg: to_u32(record_reg),
                        index_name: None,
                        affinity_str: index.is_none().then(|| affinity_str.clone()),
                    });
                    program.emit_insn(Insn::IdxInsert {
                        cursor_id: eph_cursor,
                        record_reg,
                        unpacked_start: Some(val_reg),
                        unpacked_count: Some(1),
                        flags: IdxInsertFlags::new().no_op_duplicate(),
                    });
                }
                Ok(eph_cursor)
            }))
        }
        InSeekSource::Subquery { cursor_id } => Ok(*cursor_id),
    }
}

/// Emit the end of the two-level loop for an `IN` search.
///
/// An index key can identify more than one row. The inner loop reads all
/// matching rows before the outer loop advances to the next `IN` value.
pub(super) fn emit_in_seek_end(
    program: &mut ProgramBuilder,
    row_loop: RowLoop,
    meta: &InSeekMetadata,
) {
    Scope::new(program).run(EndLoop(row_loop));
    Scope::new(program).run(EndLoop(meta.values));
}
