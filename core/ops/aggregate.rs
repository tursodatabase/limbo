//! The steps of an aggregate function: one step for each row, and the final
//! value.
//!
//! The operations are:
//! - [`AccumulatorStep`], which adds the arguments of one row to an
//!   accumulator;
//! - [`AggregateRowStep`], which does the same for an aggregate of a query,
//!   with its FILTER and its ORDER BY;
//! - [`AggregateFinal`], which turns an accumulator into the result;
//! - [`DeclareBareColumnRows`], which gives the [`BareColumnRows`] of a loop:
//!   the rows from which the loop reads the columns that are outside the
//!   aggregate functions.
//!
//! A window keeps one accumulator for each of its functions, and its rows
//! enter and leave the frame. Its operations are [`ClearAccumulators`],
//! [`LoadArguments`], [`SkipUnlessFilter`], [`WindowFunctionStep`],
//! [`AccumulatorInverse`], [`AccumulatorValue`] and
//! [`TakeAccumulatorResult`].
//!
//! The paths in the comments are relative to `core/translate/`.

use super::{
    state::{Flag, Skip},
    val::{OpenCursor, Val, Vals},
    Operation,
};
use crate::{
    ast,
    function::{AccumulatorFunc, AggFunc, WindowFunc},
    sync::Arc,
    translate::{
        aggregation::open_aggregate_sorter,
        collate::CollationSeq,
        emitter::Resolver,
        expr::{resolve_expr, translate_expr, walk_expr, WalkControl},
        expr_context::ExprContext,
        group_by::group_by_create_pseudo_table,
        order_by::sorter_insert,
        plan::{Aggregate, Distinctness, TableReferences},
    },
    turso_assert_eq,
    vdbe::{
        builder::ProgramBuilder,
        insn::{AggStepData, Insn},
    },
    LimboError, Result,
};

/// Where the arguments of an aggregate step come from.
pub enum AggArgumentSource<'a> {
    /// Earlier code put the arguments in registers that follow each other.
    /// Sites: GROUP BY without a sorter, where the main loop is in group
    /// order (`group_by.rs`), and the rows that an ordered aggregate reads
    /// back from its sorter.
    Register {
        args: Vals,
        aggregate: &'a Aggregate,
    },
    /// The step computes the arguments from their expressions. Sites:
    /// aggregates without GROUP BY, window functions, and GROUP BY with a
    /// sorter, where the columns of the arguments are in the expression
    /// cache.
    Expression {
        func: &'a AggFunc,
        args: &'a Vec<ast::Expr>,
        distinctness: &'a Distinctness,
    },
}

impl<'a> AggArgumentSource<'a> {
    pub fn new_from_expression(
        func: &'a AggFunc,
        args: &'a Vec<ast::Expr>,
        distinctness: &'a Distinctness,
    ) -> Self {
        Self::Expression {
            func,
            args,
            distinctness,
        }
    }

    pub fn distinctness(&self) -> &Distinctness {
        match self {
            AggArgumentSource::Register { aggregate, .. } => &aggregate.distinctness,
            AggArgumentSource::Expression { distinctness, .. } => distinctness,
        }
    }

    pub fn agg_func(&self) -> &AggFunc {
        match self {
            AggArgumentSource::Register { aggregate, .. } => &aggregate.func,
            AggArgumentSource::Expression { func, .. } => func,
        }
    }

    pub fn arg_at(&self, idx: usize) -> &ast::Expr {
        match self {
            AggArgumentSource::Register { aggregate, .. } => &aggregate.args[idx],
            AggArgumentSource::Expression { args, .. } => &args[idx],
        }
    }

    pub fn num_args(&self) -> usize {
        match self {
            AggArgumentSource::Register { aggregate, .. } => aggregate.args.len(),
            AggArgumentSource::Expression { args, .. } => args.len(),
        }
    }

    /// The register of argument `arg_idx`. An argument that is an expression
    /// is computed here, or found in a register that already holds it.
    fn lower_arg(
        &self,
        program: &mut ProgramBuilder,
        tables: &TableReferences,
        resolver: &Resolver,
        arg_idx: usize,
    ) -> Result<usize> {
        match self {
            AggArgumentSource::Register { args, .. } => Ok(args.start + arg_idx),
            AggArgumentSource::Expression { args, .. } => {
                resolve_expr(program, Some(tables), &args[arg_idx], resolver)
            }
        }
    }
}

/// Adds the arguments of the current row to the accumulator `into`.
///
/// A DISTINCT aggregate first tests its argument. For a value that it saw
/// before, it jumps to the conflict label of its distinct context, which the
/// site places after the step.
pub struct AccumulatorStep<'a, 'r, 's> {
    pub tables: &'a TableReferences,
    pub args: AggArgumentSource<'a>,
    pub into: Val,
    pub resolver: &'r Resolver<'s>,
    /// The fraction of `percentile_cont` and `percentile_disc`, which the
    /// statement computes once before the loop. `None` for other functions.
    pub fraction: Option<Val>,
    /// For min() and max(): the value that the step sets to 0 when the row
    /// is the new minimum or maximum, and to 1 when it is not.
    pub best_row: Option<Val>,
}

impl Operation for AccumulatorStep<'_, '_, '_> {
    type Output = Result<()>;

    fn lower(self, program: &mut ProgramBuilder) -> Result<()> {
        let Self {
            tables,
            args: source,
            into,
            resolver,
            fraction,
            best_row,
        } = self;
        let num_args = source.num_args();
        let func = source.agg_func();
        let best_row = best_row.map(|val| val.reg);
        // One argument, with the DISTINCT test. Most functions take this.
        let one_arg = |program: &mut ProgramBuilder| -> Result<usize> {
            let reg = source.lower_arg(program, tables, resolver, 0)?;
            lower_distinct(program, source.distinctness(), reg);
            Ok(reg)
        };
        let step = match func {
            AggFunc::Avg => {
                if num_args != 1 {
                    crate::bail_parse_error!("avg bad number of arguments");
                }
                StepInsn::plain(AggFunc::Avg, one_arg(program)?)
            }
            AggFunc::Count0 => {
                let expr = ast::Expr::Literal(ast::Literal::Numeric("1".to_string()));
                let reg = lower_const_arg(program, tables, resolver, &expr)?;
                lower_distinct(program, source.distinctness(), reg);
                StepInsn::plain(AggFunc::Count0, reg)
            }
            AggFunc::Count => {
                if num_args != 1 {
                    crate::bail_parse_error!("count bad number of arguments");
                }
                StepInsn::plain(AggFunc::Count, one_arg(program)?)
            }
            AggFunc::GroupConcat => {
                if num_args != 1 && num_args != 2 {
                    crate::bail_parse_error!("group_concat bad number of arguments");
                }
                // The delimiter comes before the value.
                let delimiter = if num_args == 2 {
                    source.lower_arg(program, tables, resolver, 1)?
                } else {
                    let delimiter_expr =
                        ast::Expr::Literal(ast::Literal::String(String::from("\",\"")));
                    lower_const_arg(program, tables, resolver, &delimiter_expr)?
                };
                StepInsn {
                    delimiter,
                    ..StepInsn::plain(AggFunc::GroupConcat, one_arg(program)?)
                }
            }
            AggFunc::Max | AggFunc::Min => {
                if num_args != 1 {
                    if matches!(func, AggFunc::Max) {
                        crate::bail_parse_error!("max bad number of arguments");
                    }
                    crate::bail_parse_error!("min bad number of arguments");
                }
                let col = one_arg(program)?;
                let collation =
                    ExprContext::new(Some(tables), resolver).expr_collation(source.arg_at(0))?;
                StepInsn {
                    collation,
                    best_row,
                    ..StepInsn::plain(func.clone(), col)
                }
            }
            #[cfg(feature = "json")]
            AggFunc::JsonGroupObject | AggFunc::JsonbGroupObject => {
                if num_args != 2 {
                    crate::bail_parse_error!("max bad number of arguments");
                }
                let key = one_arg(program)?;
                let value = source.lower_arg(program, tables, resolver, 1)?;
                // The instruction names the text form for both functions.
                StepInsn {
                    delimiter: value,
                    ..StepInsn::plain(AggFunc::JsonGroupObject, key)
                }
            }
            #[cfg(feature = "json")]
            AggFunc::JsonGroupArray | AggFunc::JsonbGroupArray => {
                if num_args != 1 {
                    crate::bail_parse_error!("max bad number of arguments");
                }
                // The instruction names the text form for both functions.
                StepInsn::plain(AggFunc::JsonGroupArray, one_arg(program)?)
            }
            AggFunc::StringAgg => {
                if num_args != 2 {
                    crate::bail_parse_error!("string_agg bad number of arguments");
                }
                // No DISTINCT test: string_agg does not take DISTINCT here.
                let col = source.lower_arg(program, tables, resolver, 0)?;
                let delimiter = source.lower_arg(program, tables, resolver, 1)?;
                StepInsn {
                    delimiter,
                    ..StepInsn::plain(AggFunc::StringAgg, col)
                }
            }
            AggFunc::Sum => {
                if num_args != 1 {
                    crate::bail_parse_error!("sum bad number of arguments");
                }
                StepInsn::plain(AggFunc::Sum, one_arg(program)?)
            }
            AggFunc::Total => {
                if num_args != 1 {
                    crate::bail_parse_error!("total bad number of arguments");
                }
                StepInsn::plain(AggFunc::Total, one_arg(program)?)
            }
            AggFunc::ArrayAgg => {
                resolver.require_custom_types("Array features")?;
                if num_args != 1 {
                    crate::bail_parse_error!("array_agg bad number of arguments");
                }
                StepInsn::plain(AggFunc::ArrayAgg, one_arg(program)?)
            }
            AggFunc::Mode => {
                // The planner rewrites `mode() WITHIN GROUP (ORDER BY x)` to
                // the one argument `[x]`.
                if num_args != 1 {
                    crate::bail_parse_error!("mode bad number of arguments");
                }
                let col = source.lower_arg(program, tables, resolver, 0)?;
                // The final step sorts text with the collation of the value.
                let collation = ordered_set_collation(
                    func,
                    source.arg_at(0),
                    &ExprContext::new(Some(tables), resolver),
                )?;
                StepInsn {
                    collation,
                    ..StepInsn::plain(AggFunc::Mode, col)
                }
            }
            AggFunc::PercentileCont | AggFunc::PercentileDisc => {
                // The planner rewrites `percentile_*(fraction) WITHIN GROUP
                // (ORDER BY x)` to the arguments `[x, fraction]`. The
                // statement computes and checks the fraction once, before
                // the loop.
                if num_args != 2 {
                    crate::bail_parse_error!("percentile bad number of arguments");
                }
                let col = source.lower_arg(program, tables, resolver, 0)?;
                let fraction =
                    fraction.expect("percentile fraction register must be set by InitLoop::emit");
                let collation = ordered_set_collation(
                    func,
                    source.arg_at(0),
                    &ExprContext::new(Some(tables), resolver),
                )?;
                StepInsn {
                    delimiter: fraction.reg,
                    collation,
                    ..StepInsn::plain(func.clone(), col)
                }
            }
            AggFunc::External(ref external) => {
                let registered_argc = external.agg_args().map_err(|_| {
                    LimboError::ExtensionError(
                        "External aggregate function called with wrong number of arguments"
                            .to_string(),
                    )
                })?;
                if registered_argc >= 0 && registered_argc as usize != num_args {
                    crate::bail_parse_error!(
                        "External aggregate function called with wrong number of arguments"
                    );
                }
                // The step reads the registers that follow the first one.
                // The register of an expression can be the register of an
                // equal constant that the statement loaded earlier, so each
                // argument gets a register of its own.
                let col = match &source {
                    _ if num_args == 0 => 0,
                    AggArgumentSource::Register { args, .. } => args.start,
                    AggArgumentSource::Expression { args, .. } => {
                        let start_reg = program.alloc_registers(num_args);
                        for (i, arg) in args.iter().enumerate() {
                            translate_expr(program, Some(tables), arg, start_reg + i, resolver)?;
                        }
                        start_reg
                    }
                };
                // Only an aggregate of one argument can be DISTINCT.
                if num_args == 1 {
                    lower_distinct(program, source.distinctness(), col);
                }
                StepInsn::plain(
                    AggFunc::External(if registered_argc < 0 {
                        Arc::new(external.with_aggregate_arg_count(num_args))
                    } else {
                        external.clone()
                    }),
                    col,
                )
            }
        };
        program.emit_insn(Insn::AggStep {
            data: Box::new(AggStepData {
                acc_reg: into.reg,
                col: step.col,
                delimiter: step.delimiter,
                func: AccumulatorFunc::Agg(step.func),
                collation: step.collation,
                minmax_keeps_best_reg: step.best_row,
            }),
        });
        Ok(())
    }
}

/// Where the test of a DISTINCT aggregate lands when it saw the value
/// before.
pub enum Duplicate {
    /// After the step and before the end of the FILTER guard. Sites: the
    /// steps of GROUP BY (`group_by.rs`).
    SkipsStep,
    /// The site places the conflict label of the distinct context. Sites:
    /// the callers of `emit_aggregate_step` (`aggregation.rs`) that
    /// hand-written code calls.
    PlacedBySite,
}

/// The rows from which a loop over the rows of a group reads the bare
/// columns: the columns that the query uses outside the aggregate functions.
/// As in `updateAccumulator()` of SQLite (select.c), a query with a min() or
/// a max() reads them from each row that sets a new minimum or maximum, and
/// other queries read them from the first row of the group.
///
/// `BareColumnRowCheck` of `aggregation.rs` is the same rule for the
/// hand-written loop of an aggregate query without GROUP BY.
pub struct BareColumnRows {
    /// The flag that is 0 on the first row of the group and 1 afterwards.
    first_row_done: Flag,
    /// The register that the steps of min() and max() write, or `None`
    /// without a min() or a max().
    best_row: Option<usize>,
    /// Whether each min() and max() with a FILTER starts with `best_row`
    /// set to `first_row_done`, so that the first row is read also when the
    /// filters skip every step. As in SQLite, a query with GROUP BY always
    /// does this, and a query without GROUP BY only when every min() and
    /// max() has a FILTER: otherwise one without a FILTER steps on the
    /// first row.
    copies_first_row_flag: bool,
}

impl BareColumnRows {
    /// The value that is not 0 when the loop does not read the bare columns
    /// from the current row. Valid after the steps of the row.
    pub fn row_is_skipped(&self) -> Val {
        Val {
            reg: self.best_row.unwrap_or_else(|| self.first_row_done.reg()),
        }
    }

    /// Emits what comes before the FILTER of `aggregate`, and gives the
    /// place that its step reports a new minimum or maximum in.
    fn lower_before_step(
        &self,
        program: &mut ProgramBuilder,
        aggregate: &Aggregate,
    ) -> Option<Val> {
        let reg = self
            .best_row
            .filter(|_| matches!(aggregate.func, AggFunc::Min | AggFunc::Max))?;
        if self.copies_first_row_flag && aggregate.filter_expr.is_some() {
            program.emit_insn(Insn::Copy {
                src_reg: self.first_row_done.reg(),
                dst_reg: reg,
                extra_amount: 0,
            });
        }
        Some(Val { reg })
    }
}

/// Gives the [`BareColumnRows`] of a loop over the rows of a group.
/// `first_row_done` is the flag that the loop sets after the first row of
/// each group.
///
/// Sites: the loop of GROUP BY (`group_by.rs`).
pub struct DeclareBareColumnRows<'a> {
    pub aggregates: &'a [Aggregate],
    pub first_row_done: Flag,
    pub grouped: bool,
}

impl Operation for DeclareBareColumnRows<'_> {
    type Output = BareColumnRows;

    fn lower(self, program: &mut ProgramBuilder) -> BareColumnRows {
        let mut minmax = self
            .aggregates
            .iter()
            .filter(|agg| matches!(agg.func, AggFunc::Min | AggFunc::Max))
            .peekable();
        let best_row = minmax.peek().is_some().then(|| program.alloc_register());
        BareColumnRows {
            first_row_done: self.first_row_done,
            best_row,
            copies_first_row_flag: self.grouped || minmax.all(|agg| agg.filter_expr.is_some()),
        }
    }
}

/// Where the step of a min() or a max() reports that the row is the new
/// minimum or maximum. See [`AccumulatorStep::best_row`].
pub enum BestRow<'a> {
    /// In the place that the site gives, or nowhere. Sites: the callers of
    /// `emit_aggregate_step` (`aggregation.rs`), which hand-written code
    /// calls.
    Given(Option<Val>),
    /// In the place of these rows. The step first prepares the place.
    /// Sites: the steps of GROUP BY (`group_by.rs`).
    Of(&'a BareColumnRows),
}

/// The step of an aggregate of a query for the current row.
///
/// An aggregate with ORDER BY does not step here. The row goes to the
/// sorter of the aggregate with its sort key, and [`AggregateFinal`] steps
/// over the sorted rows.
pub struct AggregateRowStep<'a, 'r, 's> {
    pub tables: &'a TableReferences,
    pub aggregate: &'a Aggregate,
    pub args: AggArgumentSource<'a>,
    pub into: Val,
    pub resolver: &'r Resolver<'s>,
    pub best_row: BestRow<'a>,
    /// The FILTER of the aggregate. A row for which it is false or NULL
    /// does not step.
    pub filter: Option<&'a ast::Expr>,
    pub duplicate: Duplicate,
}

impl Operation for AggregateRowStep<'_, '_, '_> {
    type Output = Result<()>;

    fn lower(self, program: &mut ProgramBuilder) -> Result<()> {
        let best_row = match self.best_row {
            BestRow::Given(best_row) => best_row,
            BestRow::Of(rows) => rows.lower_before_step(program, self.aggregate),
        };
        let filtered_out = match self.filter {
            Some(filter) => {
                let label = program.allocate_label();
                let filter_reg = program.alloc_register();
                translate_expr(
                    program,
                    Some(self.tables),
                    filter,
                    filter_reg,
                    self.resolver,
                )?;
                program.emit_insn(Insn::IfNot {
                    reg: filter_reg,
                    target_pc: label,
                    jump_if_null: true,
                });
                Some(label)
            }
            None => None,
        };
        match self.aggregate.order_cursor {
            None => AccumulatorStep {
                tables: self.tables,
                args: self.args,
                into: self.into,
                resolver: self.resolver,
                fraction: self.aggregate.fraction_reg.map(|reg| Val { reg }),
                best_row,
            }
            .lower(program)?,
            Some(sorter) => lower_row_to_sorter(
                program,
                self.tables,
                self.aggregate,
                &self.args,
                self.resolver,
                sorter,
            )?,
        }
        if let Duplicate::SkipsStep = self.duplicate {
            if let Distinctness::Distinct { ctx, .. } = &self.aggregate.distinctness {
                let ctx = ctx
                    .as_ref()
                    .expect("distinct aggregate context not populated");
                program.preassign_label_to_next_insn(ctx.label_on_conflict);
            }
        }
        if let Some(label) = filtered_out {
            program.preassign_label_to_next_insn(label);
        }
        Ok(())
    }
}

/// Turns the accumulator `into` into the result of the aggregate, in the
/// same place.
///
/// An aggregate with ORDER BY first sorts the rows that
/// [`AggregateRowStep`] kept, steps over them, and opens its sorter again
/// for the next group.
pub struct AggregateFinal<'a, 'r, 's> {
    pub tables: &'a TableReferences,
    pub aggregate: &'a Aggregate,
    pub into: Val,
    pub resolver: &'r Resolver<'s>,
}

impl Operation for AggregateFinal<'_, '_, '_> {
    type Output = Result<()>;

    fn lower(self, program: &mut ProgramBuilder) -> Result<()> {
        let Self {
            tables,
            aggregate,
            into,
            resolver,
        } = self;
        if let Some(cursor_id) = aggregate.order_cursor {
            let key_count = aggregate.order_by().len();
            let column_count = key_count + 1 + 2 * aggregate.args.len();
            let pseudo_cursor = group_by_create_pseudo_table(program, column_count);
            let record_reg = program.alloc_register();
            let args_start = program.alloc_registers(aggregate.args.len().max(1));
            let end = program.allocate_label();
            let next = program.allocate_label();
            program.emit_insn(Insn::OpenPseudo {
                cursor_id: pseudo_cursor,
                content_reg: record_reg,
                num_fields: column_count,
            });
            program.emit_insn(Insn::SorterSort {
                cursor_id,
                pc_if_empty: end,
            });
            program.preassign_label_to_next_insn(next);
            program.emit_insn(Insn::SorterData {
                cursor_id,
                dest_reg: record_reg,
                pseudo_cursor,
            });
            for i in 0..aggregate.args.len() {
                program.emit_column_or_rowid(pseudo_cursor, key_count + 1 + i, args_start + i);
            }
            let subtype_reg = program.alloc_register();
            for i in 0..aggregate.args.len() {
                program.emit_column_or_rowid(
                    pseudo_cursor,
                    key_count + 1 + aggregate.args.len() + i,
                    subtype_reg,
                );
                program.emit_insn(Insn::SetSubtype {
                    subtype_reg,
                    dest_reg: args_start + i,
                });
            }
            let mut sorted_aggregate = aggregate.clone();
            let duplicate = if aggregate.distinct_uses_order_key() {
                let label = program.allocate_label();
                let Distinctness::Distinct { ctx: Some(ctx), .. } =
                    &mut sorted_aggregate.distinctness
                else {
                    unreachable!("ordered DISTINCT requires a distinct context");
                };
                ctx.label_on_conflict = label;
                Some(label)
            } else {
                sorted_aggregate.distinctness = Distinctness::NonDistinct;
                None
            };
            AccumulatorStep {
                tables,
                args: AggArgumentSource::Register {
                    args: Vals {
                        start: args_start,
                        count: aggregate.args.len(),
                    },
                    aggregate: &sorted_aggregate,
                },
                into,
                resolver,
                fraction: aggregate.fraction_reg.map(|reg| Val { reg }),
                best_row: None,
            }
            .lower(program)?;
            if let Some(label) = duplicate {
                program.preassign_label_to_next_insn(label);
            }
            program.emit_insn(Insn::SorterNext {
                cursor_id,
                pc_if_next: next,
            });
            program.preassign_label_to_next_insn(end);
            open_aggregate_sorter(program, tables, resolver, aggregate)?;
        }
        let collation = match aggregate.func {
            AggFunc::Mode | AggFunc::PercentileCont | AggFunc::PercentileDisc => {
                Some(ordered_set_collation(
                    &aggregate.func,
                    &aggregate.args[0],
                    &ExprContext::new(Some(tables), resolver),
                )?)
            }
            _ => None,
        };
        program.emit_insn(Insn::AggFinal {
            register: into.reg,
            func: AccumulatorFunc::Agg(aggregate.func.clone()),
            collation,
        });
        Ok(())
    }
}

/// Sets each accumulator of `0` to NULL: no row was added yet.
///
/// Sites: the accumulators of the functions of a window, at the first row
/// of a partition and before each scan of the frame of an EXCLUDE clause
/// (`window.rs`).
pub struct ClearAccumulators(pub Vals);

impl Operation for ClearAccumulators {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        program.emit_insn(Insn::Null {
            dest: self.0.start,
            dest_end: Some(self.0.start + self.0.count - 1),
        });
    }
}

/// Reads the arguments `args` of a window function from rows of the buffer
/// of the window, into new registers that follow each other. Gives `None`
/// for a function with no argument.
///
/// Argument `i` is read from the row that `cursors[i]` is on. Most
/// arguments are one column of the buffer. An argument that is an
/// expression reads each column that it names and is computed here, so that
/// a JSON subtype is made after the row left the buffer.
///
/// The lowering says to the resolver where each argument is, and turns the
/// cache of the resolver on. The site puts the cache back to the state of
/// before when the step of the function is done.
pub struct LoadArguments<'a, 'r, 's> {
    pub args: &'a [ast::Expr],
    pub cursors: Vec<OpenCursor>,
    pub tables: &'a TableReferences,
    pub resolver: &'r mut Resolver<'s>,
}

impl Operation for LoadArguments<'_, '_, '_> {
    type Output = Result<Option<Vals>>;

    fn lower(self, program: &mut ProgramBuilder) -> Result<Option<Vals>> {
        let Self {
            args,
            cursors,
            tables,
            resolver,
        } = self;
        if args.is_empty() {
            return Ok(None);
        }
        turso_assert_eq!(args.len(), cursors.len(), "one cursor for each argument");
        let start = program.alloc_registers(args.len());
        for (i, (arg, cursor)) in args.iter().zip(cursors).enumerate() {
            let dest = start + i;
            if let ast::Expr::Column { column, .. } = arg {
                program.emit_insn(Insn::Column {
                    cursor_id: cursor.cursor,
                    column: *column,
                    dest,
                    default: None,
                });
            } else {
                walk_expr(arg, &mut |node| {
                    if let ast::Expr::Column { column, .. } = node {
                        let value_reg = program.alloc_register();
                        program.emit_insn(Insn::Column {
                            cursor_id: cursor.cursor,
                            column: *column,
                            dest: value_reg,
                            default: None,
                        });
                        resolver.cache_expr_reg(
                            std::borrow::Cow::Owned(node.clone()),
                            value_reg,
                            false,
                        );
                        return Ok(WalkControl::SkipChildren);
                    }
                    Ok(WalkControl::Continue)
                })?;
                resolver.expr_to_reg_cache_enabled = true;
                translate_expr(program, Some(tables), arg, dest, resolver)?;
            }
            resolver.cache_expr_reg(std::borrow::Cow::Owned(arg.clone()), dest, false);
        }
        Ok(Some(Vals {
            start,
            count: args.len(),
        }))
    }
}

/// Jumps over the part that follows unless the FILTER condition of a
/// window function is true for the row that `cursor` is on. A condition
/// that is NULL is not true.
///
/// The condition is one column of the buffer of the window, or an
/// expression. This is not the FILTER guard of [`AggregateRowStep`], which
/// reads the row of the query. Sites: the step and the inverse step of a
/// window function (`window.rs`).
pub struct SkipUnlessFilter<'a, 'r, 's> {
    pub cursor: OpenCursor,
    pub filter: &'a ast::Expr,
    pub tables: &'a TableReferences,
    pub resolver: &'r Resolver<'s>,
}

impl Operation for SkipUnlessFilter<'_, '_, '_> {
    type Output = Result<Skip>;

    fn lower(self, program: &mut ProgramBuilder) -> Result<Skip> {
        let end = program.allocate_label();
        let filter_reg = program.alloc_register();
        if let ast::Expr::Column { column, .. } = self.filter {
            program.emit_insn(Insn::Column {
                cursor_id: self.cursor.cursor,
                column: *column,
                dest: filter_reg,
                default: None,
            });
        } else {
            translate_expr(
                program,
                Some(self.tables),
                self.filter,
                filter_reg,
                self.resolver,
            )?;
        }
        program.emit_insn(Insn::IfNot {
            reg: filter_reg,
            target_pc: end,
            jump_if_null: true,
        });
        Ok(Skip::ending_at(end))
    }
}

/// Adds one row to the accumulator `into` of a function that only a window
/// can have, such as `row_number`. `args` are the arguments of the row.
///
/// Sites: a row that enters the frame of a window (`window.rs`).
pub struct WindowFunctionStep {
    pub func: WindowFunc,
    pub args: Option<Vals>,
    pub into: Val,
}

impl Operation for WindowFunctionStep {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        program.emit_insn(Insn::AggStep {
            data: Box::new(AggStepData {
                acc_reg: self.into.reg,
                // A function with no argument does not read the column.
                col: self.args.map_or(0, |args| args.start),
                delimiter: 0,
                func: AccumulatorFunc::Window(self.func),
                collation: CollationSeq::BINARY,
                minmax_keeps_best_reg: None,
            }),
        });
    }
}

/// Takes one row back out of the accumulator `from`. `args` are the
/// arguments of that row.
///
/// Sites: a row that leaves the frame of a window (`window.rs`).
pub struct AccumulatorInverse {
    pub func: AccumulatorFunc,
    pub args: Option<Vals>,
    pub from: Val,
}

impl Operation for AccumulatorInverse {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        program.emit_insn(Insn::AggInverse {
            acc_reg: self.from.reg,
            col: self.args.map_or(0, |args| args.start),
            delimiter: 0,
            func: self.func,
        });
    }
}

/// Writes the result of the function for the rows that the accumulator
/// holds now to `into`. The accumulator keeps its state, so more rows can
/// enter and leave it.
///
/// Sites: the result of a window function for one row (`window.rs`).
pub struct AccumulatorValue {
    pub func: AccumulatorFunc,
    pub accumulator: Val,
    pub into: Val,
}

impl Operation for AccumulatorValue {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        program.emit_insn(Insn::AggValue {
            acc_reg: self.accumulator.reg,
            dest_reg: self.into.reg,
            func: self.func,
            collation: None,
        });
    }
}

/// Writes the result of the function to `into` and clears the accumulator.
///
/// This is not [`AggregateFinal`], which leaves the result in the
/// accumulator. Sites: a window with an EXCLUDE clause, which computes each
/// function again for each row (`window.rs`).
pub struct TakeAccumulatorResult {
    pub func: AccumulatorFunc,
    pub accumulator: Val,
    pub into: Val,
}

impl Operation for TakeAccumulatorResult {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        program.emit_insn(Insn::AggFinal {
            register: self.accumulator.reg,
            func: self.func,
            collation: None,
        });
        program.emit_insn(Insn::Copy {
            src_reg: self.accumulator.reg,
            dst_reg: self.into.reg,
            extra_amount: 0,
        });
        program.emit_insn(Insn::Null {
            dest: self.accumulator.reg,
            dest_end: None,
        });
    }
}

/// The operands of one `AggStep` instruction, other than the accumulator.
struct StepInsn {
    func: AggFunc,
    col: usize,
    /// The second argument of the functions that have one. 0 for the others.
    delimiter: usize,
    collation: CollationSeq,
    best_row: Option<usize>,
}

impl StepInsn {
    /// A step with one argument, the BINARY collation and no report of a new
    /// minimum or maximum.
    fn plain(func: AggFunc, col: usize) -> Self {
        Self {
            func,
            col,
            delimiter: 0,
            collation: CollationSeq::BINARY,
            best_row: None,
        }
    }
}

/// The test of a DISTINCT aggregate on its argument. It jumps to the
/// conflict label of the distinct context when the group saw the value
/// before.
fn lower_distinct(program: &mut ProgramBuilder, distinctness: &Distinctness, arg_reg: usize) {
    let Distinctness::Distinct { ctx, .. } = distinctness else {
        return;
    };
    let distinct_ctx = ctx
        .as_ref()
        .expect("distinct aggregate context not populated");
    distinct_ctx.emit_deduplication_insns(program, 1, arg_reg);
}

/// Computes an argument that the lowering adds, in a register of its own.
fn lower_const_arg(
    program: &mut ProgramBuilder,
    tables: &TableReferences,
    resolver: &Resolver,
    expr: &ast::Expr,
) -> Result<usize> {
    let target_register = program.alloc_register();
    translate_expr(program, Some(tables), expr, target_register, resolver)
}

/// The collation that an ordered-set aggregate (mode, percentile) sorts its
/// values with.
fn ordered_set_collation(
    func: &AggFunc,
    expr: &ast::Expr,
    context: &ExprContext<'_, '_>,
) -> Result<CollationSeq> {
    let collation = context.expr_collation(expr)?;
    if collation.is_custom() {
        crate::bail_parse_error!(
            "{}() does not support the custom collation {}",
            func.as_str(),
            collation.name()
        );
    }
    Ok(collation)
}

/// Puts the current row of an aggregate with ORDER BY in its sorter: the
/// sort key, a sequence number, the arguments and their subtypes.
fn lower_row_to_sorter(
    program: &mut ProgramBuilder,
    tables: &TableReferences,
    aggregate: &Aggregate,
    source: &AggArgumentSource,
    resolver: &Resolver,
    sorter: usize,
) -> Result<()> {
    // The registers of the row are written again for each row, so their
    // values cannot move to the constants of the program.
    let span_idx = program.constants_in_place_start();
    let key_count = aggregate.order_by().len();
    let column_count = key_count + 1 + 2 * aggregate.args.len();
    let start = program.alloc_registers(column_count);
    let args_start = start + key_count + 1;
    for (i, term) in aggregate.order_by().iter().enumerate() {
        translate_expr(program, Some(tables), &term.expr, start + i, resolver)?;
    }
    program.emit_insn(Insn::Sequence {
        cursor_id: sorter,
        target_reg: start + key_count,
    });
    for i in 0..aggregate.args.len() {
        let src_reg = if aggregate.distinct_uses_order_key() {
            start
        } else {
            source.lower_arg(program, tables, resolver, i)?
        };
        program.emit_insn(Insn::Copy {
            src_reg,
            dst_reg: args_start + i,
            extra_amount: 0,
        });
    }
    for i in 0..aggregate.args.len() {
        program.emit_insn(Insn::GetSubtype {
            src_reg: args_start + i,
            dest_reg: args_start + aggregate.args.len() + i,
        });
    }
    if !aggregate.distinct_uses_order_key() {
        lower_distinct(program, &aggregate.distinctness, args_start);
    }
    let record_reg = program.alloc_register();
    sorter_insert(program, start, column_count, sorter, record_reg);
    program.constant_spans_invalidate_after(span_idx);
    Ok(())
}
