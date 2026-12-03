use std::num::NonZeroUsize;

use crate::ast;
use crate::dialect::{CastContext, CastDecision, CastSource};
use crate::schema::{BTreeTable, Column, ColumnLayout};
use crate::translate::expr::{
    emit_custom_type_decode_columns, emit_custom_type_encode_columns,
    translate_expr_no_constant_opt, NoConstantOptReason,
};
use crate::translate::plan::ColumnMask;
use crate::vdbe::affinity::Affinity;
use crate::vdbe::insn::Insn;
use crate::{Arc, Result};

use super::{ProgramBuilder, Resolver};

/// Which columns of a row hold a value that the statement gave. The other
/// columns hold stored values.
pub(crate) enum StatementValues<'a> {
    /// Every column, as in an INSERT.
    All,
    /// The columns of the mask, as the SET columns of an UPDATE.
    Only(&'a ColumnMask),
    /// No column: the statement copies stored rows.
    Stored,
}

impl StatementValues<'_> {
    /// The values of a row that an INSERT writes.
    pub(crate) fn of_insert(program: &ProgramBuilder) -> Self {
        if program.flags.writes_stored_values() {
            Self::Stored
        } else {
            Self::All
        }
    }
}

// FIXME: Each statement still emits its own NOT NULL checks, ENCODE and last type check. INSERT, UPDATE and ON CONFLICT DO UPDATE order them differently, also on a table with no custom type, so one order for all would change which error SQLite reports first.
/// Converts the values that a statement gave for a row of `table`, in the
/// registers that start at `start_reg`, to the input types of their columns:
/// affinity, or for a STRICT table the dialect's cast on assignment and then
/// the type check, which needs the converted values. `sources` has the source
/// of the value of each column of the table, and a column past its end has a
/// value with no known source type.
// INSERT, UPDATE, UPSERT and ALTER convert new values only here and in
// assignment_cast, so the cast, the type check and their order are the same
// for each statement (PR 12382). Insn::TypeCheck is not banned: the check
// after ENCODE (BTreeTable::type_check_table_ref) is a different step.
#[turso_macros::funnel(
    id = "input-conversion",
    bans = ["$T::input_type_check_table_ref($$$)", "CastContext::Assignment"],
    scope = ["core/translate/**/*.rs"],
)]
pub(crate) fn emit_input_conversion(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    table: &Arc<BTreeTable>,
    start_reg: usize,
    layout: &ColumnLayout,
    values: StatementValues,
    sources: &[CastSource],
) -> Result<()> {
    if table.is_strict {
        let only_columns = match values {
            StatementValues::Stored => return Ok(()),
            StatementValues::All => None,
            StatementValues::Only(columns) => Some(columns),
        };
        for (i, column) in table.columns().iter().enumerate() {
            let statement_gave_value = match only_columns {
                Some(columns) => columns.get(i),
                None => !column.is_generated(),
            };
            if statement_gave_value {
                let source = || sources.get(i).cloned().unwrap_or(CastSource::Unnamed);
                let reg = layout.to_register(start_reg, i);
                emit_assignment_cast(program, resolver, column, reg, &source)?;
            }
        }
        program.emit_insn(Insn::TypeCheck {
            start_reg,
            count: layout.num_non_virtual_cols(),
            check_generated: false,
            table_reference: BTreeTable::input_type_check_table_ref(
                table,
                resolver.schema(),
                only_columns,
            )?,
        });
        return Ok(());
    }
    if let StatementValues::Only(_) = values {
        // UPDATE gives the new values their affinity itself, earlier.
        return Ok(());
    }
    let affinities = table
        .columns()
        .iter()
        .filter(|column| !column.is_virtual_generated())
        .map(|column| column.affinity());
    if affinities
        .clone()
        .all(|affinity| affinity == Affinity::Blob)
    {
        return Ok(());
    }
    if let Ok(count) = NonZeroUsize::try_from(layout.num_non_virtual_cols()) {
        program.emit_insn(Insn::Affinity {
            start_reg,
            count,
            affinities: affinities.map(|affinity| affinity.aff_mask()).collect(),
        });
    }
    Ok(())
}

/// Emits a value for column `column_index` of `table` with `emit_value`, which
/// writes the register that it gets, and converts the value from the type
/// that `source` gives to the input type of the column, as
/// [emit_input_conversion] converts the values of a row. Returns the register
/// of the converted value.
pub(crate) fn emit_converted_value(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    table: &Arc<BTreeTable>,
    column_index: usize,
    source: CastSource,
    emit_value: impl FnOnce(&mut ProgramBuilder, usize) -> Result<()>,
) -> Result<usize> {
    if !table.is_strict {
        let reg = program.alloc_register();
        emit_value(program, reg)?;
        let affinity = table.columns()[column_index].affinity();
        if affinity != Affinity::Blob {
            program.emit_insn(Insn::Affinity {
                start_reg: reg,
                count: NonZeroUsize::MIN,
                affinities: std::iter::once(affinity.aff_mask()).collect(),
            });
        }
        return Ok(reg);
    }
    // emit_input_conversion converts a row, so the value goes into a row of
    // registers of its own, in the register of its column. The conversion
    // reads only that register.
    let layout = table.column_layout()?;
    let row_start = program.alloc_registers(table.columns().len());
    let value_reg = layout.to_register(row_start, column_index);
    emit_value(program, value_reg)?;
    let mut column = ColumnMask::default();
    column.set(column_index)?;
    let mut sources = vec![CastSource::Unnamed; table.columns().len()];
    sources[column_index] = source;
    emit_input_conversion(
        program,
        resolver,
        table,
        row_start,
        &layout,
        StatementValues::Only(&column),
        &sources,
    )?;
    emit_type_modifiers(program, resolver, table, row_start, &layout, &column)?;
    Ok(value_reg)
}

/// Applies the type modifiers of the columns of `table` in `columns`, such as
/// the scale of `numeric(10, 2)` or the length of `varchar(3)`, to the values
/// of the row of registers at `start_reg`. The values are as the user sees
/// them, and stay so: ENCODE runs the COERCE of the type modifier, and DECODE
/// gives the value back.
///
/// PostgreSQL applies the type modifier when it converts a value to the type
/// of its column, so a BEFORE trigger reads the value that the row stores.
/// The statement converts the values to the types of the columns first.
pub(crate) fn emit_type_modifiers(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    table: &BTreeTable,
    start_reg: usize,
    layout: &ColumnLayout,
    columns: &ColumnMask,
) -> Result<()> {
    if !table.is_strict {
        return Ok(());
    }
    let mut modified = ColumnMask::default();
    // `columns` can hold the rowid of a table that has no rowid alias, from
    // `SET rowid = ...`. The rowid is not a column, so the loop reads only
    // the columns of the table.
    for (index, column) in table.columns().iter().enumerate() {
        // The ENCODE of an array column applies the type modifier to each
        // element of the array.
        if columns.get(index) && !column.ty_params.is_empty() {
            modified.set(index)?;
        }
    }
    if modified.is_empty() {
        return Ok(());
    }
    emit_custom_type_encode_columns(
        program,
        resolver,
        table.columns(),
        start_reg,
        Some(&modified),
        table.name.as_str(),
        layout,
    )?;
    emit_custom_type_decode_columns(
        program,
        resolver,
        table.columns(),
        start_reg,
        Some(&modified),
        layout,
    )
}

/// Converts the value in `reg` to the type of `column` as the dialect does a
/// cast on assignment. `source` gives the source of the value.
pub(crate) fn emit_assignment_cast(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    column: &Column,
    reg: usize,
    source: &dyn Fn() -> CastSource,
) -> Result<()> {
    let Some(converted) = assignment_cast(&ast::Expr::register(reg), source, column, resolver)?
    else {
        crate::translate::expr::emit_output_for_assignment(
            program,
            source(),
            column,
            reg,
            resolver,
        )?;
        return Ok(());
    };
    translate_expr_no_constant_opt(
        program,
        None,
        &converted,
        reg,
        resolver,
        NoConstantOptReason::RegisterReuse,
    )?;
    Ok(())
}

/// `value` converted to the type of `column` as the dialect does a cast on
/// assignment, or None when the dialect leaves the value to the rules of the
/// engine: the type check and the ENCODE of the column.
#[turso_macros::funnel(id = "input-conversion")]
pub(crate) fn assignment_cast(
    value: &ast::Expr,
    source: &dyn Fn() -> CastSource,
    column: &Column,
    resolver: &Resolver,
) -> Result<Option<ast::Expr>> {
    if column.is_array() || column.ty_str.is_empty() {
        return Ok(None);
    }
    let target =
        crate::translate::expr::expr_type::type_ref_of_name(&column.ty_str, 0, resolver.schema());
    let applied =
        resolver
            .catalog
            .dialect
            .apply_cast(value, source, &target, CastContext::Assignment)?;
    Ok(match applied {
        CastDecision::Applied(converted) => Some(converted),
        CastDecision::EngineRules => None,
    })
}
