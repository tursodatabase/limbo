use super::*;
use crate::schema::{ResolvedType, TypeDefKind};
use crate::translate::expr::expr_type::same_type_def;
use crate::translate::order_by::sort_key_stored_form_type;
use crate::types::{Conversion, StorageClass, StrictType};

/// FIXME(pg-catalog): This types literals by the rules of SQLite: TRUE and FALSE are integer and 1.5 is real, where PostgreSQL types them boolean and numeric. The type decides whether an operator of a custom type encodes the literal to that type. A typed expression tree that gives literals the types of the dialect replaces this.
/// Get the effective type name of a literal expression.
pub(super) fn literal_type_name(expr: &ast::Expr) -> Option<&'static str> {
    match expr {
        ast::Expr::Literal(lit) => match lit {
            ast::Literal::Numeric(s) => {
                if s.contains('.') || s.contains('e') || s.contains('E') {
                    Some("real")
                } else {
                    Some("integer")
                }
            }
            ast::Literal::String(_) => Some("text"),
            ast::Literal::Blob(_) => Some("blob"),
            ast::Literal::True | ast::Literal::False => Some("integer"),
            _ => None,
        },
        _ => None,
    }
}

/// Whether a custom type takes values of the SQL type `type_name` as input,
/// such as `integer` for a type based on integer. A type whose input type is
/// `any` takes every value. A comparison of the type's values with such a
/// value is well typed, as it is for an operator of the type.
pub(crate) fn takes_input_of_type(type_def: &TypeDef, type_name: &str) -> bool {
    let value_input_type = type_def.value_input_type();
    value_input_type.eq_ignore_ascii_case("any") || type_name.eq_ignore_ascii_case(value_input_type)
}

/// Whether a custom type's function runs the operator expression `expr`, such
/// as `a < b` or `-a`. An operator that does not exist, such as `date * 2`,
/// counts too: emitting it fails.
pub(crate) fn runs_custom_type_function(expr: &ast::Expr, env: &TypeEnv) -> bool {
    !matches!(custom_operator_call(expr, env), Ok(None))
}

/// Emits the operator expression `expr` with a custom type's function, if one
/// runs it, and returns the register holding the result. `None` means SQLite's
/// operator runs.
pub(super) fn emit_custom_type_operator(
    program: &mut ProgramBuilder,
    referenced_tables: Option<&TableReferences>,
    expr: &ast::Expr,
    resolver: &Resolver,
) -> Result<Option<usize>> {
    let env = TypeEnv::new(referenced_tables, resolver);
    let Some(call) = custom_operator_call(expr, &env)? else {
        return Ok(None);
    };
    let result_reg = emit_operator_call(program, referenced_tables, expr, &call, resolver)?;
    Ok(Some(result_reg))
}

/// The form in which the operands of a comparison are compared.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ComparedForm {
    /// The stored values of a type with a DECODE.
    Stored,
    /// The values DECODE returns.
    Decoded,
}

/// The form of each component of a row value that is compared.
#[derive(Clone, Copy)]
pub(crate) enum ComparedForms<'a> {
    /// Every component.
    All(ComparedForm),
    /// One form for each component.
    Each(&'a [ComparedForm]),
}

impl ComparedForms<'_> {
    fn of(&self, component: usize) -> ComparedForm {
        match self {
            ComparedForms::All(form) => *form,
            ComparedForms::Each(forms) => forms[component],
        }
    }
}

/// Translates `operand`, which is compared with `other`, into `reg`. A string
/// literal or parameter compared with a value of a custom type is read as a
/// value of the type, as PostgreSQL reads it: it is stored as a column of the
/// type stores it, then read back. So `ts = '2024-01-05T09:31'` compares ts
/// with '2024-01-05 09:31:00', and a text the type does not accept is an
/// error. In a row value such as `(tm, id) = ('10:00', 2)`, each element is
/// compared with the element of `other` at its position.
pub(crate) fn translate_compared_operand(
    program: &mut ProgramBuilder,
    referenced_tables: Option<&TableReferences>,
    operand: &ast::Expr,
    other: &ast::Expr,
    forms: ComparedForms,
    reg: usize,
    resolver: &Resolver,
) -> Result<usize> {
    let len = row_value_len(operand)?;
    if len <= 1 {
        return translate_compared_value(
            program,
            referenced_tables,
            operand,
            other,
            forms.of(0),
            reg,
            resolver,
        );
    }
    // Each component is translated as one value, so a row value nested
    // inside another is "row value misused", as in SQLite.
    for i in 0..len {
        let component = row_value_component_expr(operand, i)?;
        let other_component = row_value_component_expr(other, i)?;
        translate_compared_value(
            program,
            referenced_tables,
            &component,
            &other_component,
            forms.of(i),
            reg + i,
            resolver,
        )?;
    }
    Ok(reg)
}

/// Translates `operand`, one value compared with `other`, into `reg`. See
/// [translate_compared_operand].
fn translate_compared_value(
    program: &mut ProgramBuilder,
    referenced_tables: Option<&TableReferences>,
    operand: &ast::Expr,
    other: &ast::Expr,
    form: ComparedForm,
    reg: usize,
    resolver: &Resolver,
) -> Result<usize> {
    if form == ComparedForm::Stored {
        if let Some(resolved) = stored_comparison_type(operand, other, referenced_tables, resolver)?
        {
            translate_compared_stored(
                program,
                referenced_tables,
                operand,
                &resolved,
                reg,
                resolver,
            )?;
            return Ok(reg);
        }
    }
    match untyped_operand_type(operand, other, referenced_tables, resolver)? {
        Some(resolved) => translate_untyped_operand_as(
            program,
            referenced_tables,
            operand,
            &resolved,
            reg,
            resolver,
        ),
        None => translate_expr(program, referenced_tables, operand, reg, resolver),
    }
}

/// Like [translate_compared_value], but returns the register that holds
/// `operand`. [resolve_expr()] chooses it, unless `operand` is read as a value
/// of a custom type.
pub(crate) fn resolve_compared_value(
    program: &mut ProgramBuilder,
    referenced_tables: Option<&TableReferences>,
    operand: &ast::Expr,
    other: &ast::Expr,
    resolver: &Resolver,
) -> Result<usize> {
    if let Some(resolved) = stored_comparison_type(operand, other, referenced_tables, resolver)? {
        let reg = program.alloc_register();
        translate_compared_stored(
            program,
            referenced_tables,
            operand,
            &resolved,
            reg,
            resolver,
        )?;
        return Ok(reg);
    }
    match untyped_operand_type(operand, other, referenced_tables, resolver)? {
        Some(resolved) => {
            let reg = program.alloc_register();
            translate_untyped_operand_as(
                program,
                referenced_tables,
                operand,
                &resolved,
                reg,
                resolver,
            )
        }
        None => resolve_expr(program, referenced_tables, operand, resolver),
    }
}

/// The type whose stored values `operand` and `other` are compared as, if
/// they are: both are columns of one custom type with a DECODE, or one is and
/// the other is a string literal or parameter. Any other value of the type
/// is the value DECODE returned, which ENCODE does not always turn back into
/// the stored value, so it is compared as DECODE returns it.
pub(crate) fn stored_comparison_type(
    operand: &ast::Expr,
    other: &ast::Expr,
    referenced_tables: Option<&TableReferences>,
    resolver: &Resolver,
) -> Result<Option<ResolvedType>> {
    if resolver.schema().type_registry.is_empty() {
        return Ok(None);
    }
    let env = TypeEnv::new(referenced_tables, resolver);
    let operand_type = type_of(operand, &env);
    let other_type = type_of(other, &env);
    let is_stored = |expr: &ast::Expr| is_stored_operand(expr, referenced_tables, resolver);
    let (type_def, dimensions) = match (stored_form_of(&operand_type), stored_form_of(&other_type))
    {
        (Some((a, a_dimensions)), Some((b, b_dimensions)))
            if a_dimensions == b_dimensions
                && same_type_def(a, b)
                && is_stored(operand)?
                && is_stored(other)? =>
        {
            (a, a_dimensions)
        }
        (Some(form), None) if is_untyped_operand(other)? && is_stored(operand)? => form,
        (None, Some(form)) if is_untyped_operand(operand)? && is_stored(other)? => form,
        _ => return Ok(None),
    };
    let resolved = resolver
        .schema()
        .resolve_type_unchecked(&type_def.name)?
        .ok_or_else(|| {
            LimboError::InternalError(format!("type {} does not resolve", type_def.name))
        })?
        .in_array(dimensions);
    Ok(resolved.has_decode().then_some(resolved))
}

/// The custom type of the values that `ty` holds, with the dimensions of the
/// array they are in, or 0 when `ty` is the type itself.
pub(crate) fn stored_form_of(ty: &ExprType) -> Option<(&Arc<TypeDef>, u32)> {
    match ty {
        ExprType::Custom { type_def, .. } => Some((type_def, 0)),
        ExprType::Array {
            element,
            dimensions,
        } => match element.as_ref() {
            ExprType::Custom { type_def, .. } => Some((type_def, *dimensions)),
            _ => None,
        },
        _ => None,
    }
}

/// Translates `operand`, which is compared with a value of `resolved`, into
/// `reg` as the type stores it. A string literal or parameter is converted as
/// [translate_untyped_operand_as] converts it, but not read back.
pub(crate) fn translate_compared_stored(
    program: &mut ProgramBuilder,
    referenced_tables: Option<&TableReferences>,
    operand: &ast::Expr,
    resolved: &ResolvedType,
    reg: usize,
    resolver: &Resolver,
) -> Result<()> {
    if is_untyped_operand(operand)? {
        if converts_untyped_operands(resolved) {
            emit_untyped_operand(
                program,
                referenced_tables,
                operand,
                resolved,
                false,
                reg,
                resolver,
            )?;
        } else {
            translate_expr(program, referenced_tables, operand, reg, resolver)?;
        }
        return Ok(());
    }
    if is_stored_table_column(operand, referenced_tables, resolver) {
        return translate_stored_column(program, referenced_tables, operand, reg, resolver);
    }
    if matches!(
        unwrap_parens(operand)?,
        ast::Expr::Literal(ast::Literal::Null)
    ) {
        return translate_expr(program, referenced_tables, operand, reg, resolver).map(|_| ());
    }
    if is_stored_returning(operand, referenced_tables, resolver)?
        || is_stored_scalar_subquery(operand, resolver)?
    {
        return translate_stored_returning(
            program,
            referenced_tables,
            operand,
            resolved,
            reg,
            resolver,
        );
    }
    turso_assert!(
        stored_cast_type(operand, referenced_tables, resolver)?.is_some(),
        "stored_comparison_type accepts only columns, casts, string literals and the values they return"
    );
    translate_stored_cast(program, referenced_tables, operand, reg, resolver)
}

/// The type of `expr` when it is a CAST to a custom type with a DECODE, with or
/// without parentheses or a unary plus, whose stored value the CAST can leave in
/// its register: not a domain, not an array, and not a CAST that the dialect
/// does by its own rules.
pub(crate) fn stored_cast_type(
    expr: &ast::Expr,
    referenced_tables: Option<&TableReferences>,
    resolver: &Resolver,
) -> Result<Option<ResolvedType>> {
    use super::translator::{apply_dialect_cast, custom_type_cast_chain};
    use crate::dialect::CastDecision;
    let cast = unwrap_parens_and_plus(expr)?;
    let ast::Expr::Cast {
        expr: operand,
        type_name: Some(type_name),
    } = cast
    else {
        return Ok(None);
    };
    let supplied_by_expression_index = referenced_tables.is_some_and(|tables| {
        tables
            .joined_tables()
            .iter()
            .any(|t| !t.expression_index_usages.is_empty())
    });
    if type_name.array_dimensions > 0
        || supplied_by_expression_index
        || resolver.resolve_cached_expr_reg(cast).is_some()
        || resolver.resolve_cached_expr_reg(expr).is_some()
    {
        return Ok(None);
    }
    let applied = apply_dialect_cast(
        referenced_tables,
        operand,
        Some(type_name),
        crate::dialect::CastContext::Explicit,
        resolver,
    )?;
    if !matches!(applied, CastDecision::EngineRules) {
        return Ok(None);
    }
    let Some(resolved) = custom_type_cast_chain(type_name, resolver.schema())? else {
        return Ok(None);
    };
    Ok((!resolved.is_domain() && resolved.has_decode()).then_some(resolved))
}

/// Translates the CAST `expr` into `reg` as the type stores it, without DECODE.
fn translate_stored_cast(
    program: &mut ProgramBuilder,
    referenced_tables: Option<&TableReferences>,
    expr: &ast::Expr,
    reg: usize,
    resolver: &Resolver,
) -> Result<()> {
    let cast = unwrap_parens_and_plus(expr)?;
    program.request_cast_stored_value();
    let result = translate_expr(program, referenced_tables, cast, reg, resolver);
    program.take_cast_stored_value_request();
    result.map(|_| ())
}

/// Whether the value of `expr`, of a custom type, can be read as stored: a
/// column of a table, or a CAST to the type.
pub(crate) fn is_stored_operand(
    expr: &ast::Expr,
    referenced_tables: Option<&TableReferences>,
    resolver: &Resolver,
) -> Result<bool> {
    Ok(is_stored_table_column(expr, referenced_tables, resolver)
        || stored_cast_type(expr, referenced_tables, resolver)?.is_some()
        || is_stored_returning(expr, referenced_tables, resolver)?
        || is_stored_scalar_subquery(expr, resolver)?)
}

/// The type whose stored value `expr` gives when it is read as stored, if it
/// has a DECODE and [is_stored_operand] accepts it.
pub(crate) fn stored_type_of_operand(
    expr: &ast::Expr,
    referenced_tables: Option<&TableReferences>,
    resolver: &Resolver,
) -> Result<Option<ResolvedType>> {
    if resolver.schema().type_registry.is_empty()
        || !is_stored_operand(expr, referenced_tables, resolver)?
    {
        return Ok(None);
    }
    let ty = type_of(expr, &TypeEnv::new(referenced_tables, resolver));
    let Some((type_def, dimensions)) = stored_form_of(&ty) else {
        return Ok(None);
    };
    let resolved = resolver
        .schema()
        .resolve_type_unchecked(&type_def.name)?
        .ok_or_else(|| {
            LimboError::InternalError(format!("type {} does not resolve", type_def.name))
        })?
        .in_array(dimensions);
    Ok(resolved.has_decode().then_some(resolved))
}

/// Whether `expr` is the result of a scalar subquery that leaves the stored
/// value in its register.
fn is_stored_scalar_subquery(expr: &ast::Expr, resolver: &Resolver) -> Result<bool> {
    let ast::Expr::SubqueryResult {
        subquery_id,
        lhs: None,
        query_type:
            ast::SubqueryType::RowValue {
                result_reg_start,
                num_regs: 1,
                ..
            },
        ..
    } = unwrap_parens_and_plus(expr)?
    else {
        return Ok(false);
    };
    if resolver.resolve_cached_expr_reg(expr).is_some() {
        return Ok(false);
    }
    let Some(subquery) = resolver.row_value_subqueries.get(*subquery_id) else {
        return Ok(false);
    };
    Ok(subquery
        .column(*result_reg_start)
        .is_some_and(|column| column.stored.is_some()))
}

/// The values that `expr` returns one of, when it is a coalesce, ifnull, iif
/// or CASE, with or without parentheses or a unary plus.
fn returned_values<'e>(
    expr: &'e ast::Expr,
    resolver: &Resolver,
) -> Result<Option<Vec<&'e ast::Expr>>> {
    use crate::function::{Func, ScalarFunc};
    Ok(match unwrap_parens_and_plus(expr)? {
        ast::Expr::Case {
            when_then_pairs,
            else_expr,
            ..
        } => Some(
            when_then_pairs
                .iter()
                .map(|(_, then)| then.as_ref())
                .chain(else_expr.as_deref())
                .collect(),
        ),
        ast::Expr::FunctionCall { name, args, .. } => {
            match resolver.resolve_function(name.as_str(), args.len())? {
                Some(Func::Scalar(ScalarFunc::Coalesce | ScalarFunc::IfNull)) => {
                    Some(args.iter().map(|arg| arg.as_ref()).collect())
                }
                Some(Func::Scalar(ScalarFunc::Iif)) => {
                    Some(iif_values(args).map(|arg| arg.as_ref()).collect())
                }
                _ => None,
            }
        }
        _ => None,
    })
}

/// Whether `expr` is a coalesce, ifnull, iif or CASE of values of one custom
/// type that can each be read as stored, string literals, parameters and NULL
/// among them, so that it can return one of them as stored.
fn is_stored_returning(
    expr: &ast::Expr,
    referenced_tables: Option<&TableReferences>,
    resolver: &Resolver,
) -> Result<bool> {
    let Some(values) = returned_values(expr, resolver)? else {
        return Ok(false);
    };
    let supplied_by_expression_index = referenced_tables.is_some_and(|tables| {
        tables
            .joined_tables()
            .iter()
            .any(|t| !t.expression_index_usages.is_empty())
    });
    if supplied_by_expression_index || resolver.resolve_cached_expr_reg(expr).is_some() {
        return Ok(false);
    }
    let env = TypeEnv::new(referenced_tables, resolver);
    let ExprType::Custom { type_def, .. } = type_of(expr, &env) else {
        return Ok(false);
    };
    for value in values {
        if is_untyped_operand(value)?
            || matches!(
                unwrap_parens(value)?,
                ast::Expr::Literal(ast::Literal::Null)
            )
        {
            continue;
        }
        let ExprType::Custom {
            type_def: value_type,
            ..
        } = type_of(value, &env)
        else {
            return Ok(false);
        };
        if !same_type_def(&type_def, &value_type)
            || !is_stored_operand(value, referenced_tables, resolver)?
        {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Translates the coalesce, ifnull, iif or CASE `expr` into `reg`, returning
/// its value as `resolved` stores it.
fn translate_stored_returning(
    program: &mut ProgramBuilder,
    referenced_tables: Option<&TableReferences>,
    expr: &ast::Expr,
    resolved: &ResolvedType,
    reg: usize,
    resolver: &Resolver,
) -> Result<()> {
    let inner = unwrap_parens_and_plus(expr)?;
    program.request_stored_returns(resolved.clone());
    let result = translate_expr(program, referenced_tables, inner, reg, resolver);
    program.take_stored_returns_request();
    result.map(|_| ())
}

/// Whether `expr` is a column of a table that holds the values as stored, so
/// reading it without its DECODE gives the stored value. A column whose value
/// is cached in a register as the user sees it is not.
pub(crate) fn is_stored_table_column(
    expr: &ast::Expr,
    referenced_tables: Option<&TableReferences>,
    resolver: &Resolver,
) -> bool {
    let holds_user_value = |expr: &ast::Expr| {
        resolver
            .resolve_cached_expr_reg(expr)
            .is_some_and(|(_, holds_stored_value)| !holds_stored_value)
    };
    if holds_user_value(expr) {
        return false;
    }
    let Ok(peeled) = unwrap_parens_and_plus(expr) else {
        return false;
    };
    // An expression index supplies the value of the whole expression, such as
    // `+c`, as the user sees it.
    let wrapped = !std::ptr::eq(peeled, expr);
    if wrapped
        && referenced_tables.is_some_and(|tables| {
            tables
                .joined_tables()
                .iter()
                .any(|t| !t.expression_index_usages.is_empty())
        })
    {
        return false;
    }
    let expr = peeled;
    let ast::Expr::Column { table, column, .. } = expr else {
        return false;
    };
    if table.is_self_table() {
        return false;
    }
    if holds_user_value(expr) {
        return false;
    }
    let Some((_, Table::BTree(btree))) =
        referenced_tables.and_then(|tables| tables.find_table_by_internal_id(*table))
    else {
        return false;
    };
    btree
        .columns()
        .get(*column)
        .is_some_and(|column| !column.is_virtual_generated())
}

/// Translates the two operands of a comparison into `lhs_reg` and `rhs_reg`.
/// See [translate_compared_operand].
#[allow(clippy::too_many_arguments)]
pub(crate) fn translate_compared_pair(
    program: &mut ProgramBuilder,
    referenced_tables: Option<&TableReferences>,
    lhs: &ast::Expr,
    rhs: &ast::Expr,
    forms: ComparedForms,
    lhs_reg: usize,
    rhs_reg: usize,
    resolver: &Resolver,
) -> Result<()> {
    translate_compared_operand(
        program,
        referenced_tables,
        lhs,
        rhs,
        forms,
        lhs_reg,
        resolver,
    )?;
    translate_compared_operand(
        program,
        referenced_tables,
        rhs,
        lhs,
        forms,
        rhs_reg,
        resolver,
    )?;
    Ok(())
}

/// How a string literal or parameter in a comparison is read.
enum ReadAs {
    /// As the value of the type that DECODE returns.
    Value(ResolvedType),
    /// As the stored value of the type.
    Stored(ResolvedType),
}

/// How `component`, which is compared with `other`, is read when it is a
/// string literal or parameter, or None when it is compared as written.
fn untyped_component_read_as(
    component: &ast::Expr,
    other: &ast::Expr,
    form: ComparedForm,
    referenced_tables: Option<&TableReferences>,
    resolver: &Resolver,
) -> Result<Option<ReadAs>> {
    if form == ComparedForm::Stored && is_untyped_operand(component)? {
        if let Some(resolved) =
            stored_comparison_type(component, other, referenced_tables, resolver)?
        {
            return Ok(Some(ReadAs::Stored(resolved)));
        }
    }
    Ok(untyped_operand_type(component, other, referenced_tables, resolver)?.map(ReadAs::Value))
}

/// The registers holding `lhs` as it is compared with `element`, an element of
/// the list on the right of IN. PostgreSQL reads `x IN (a, b)` as
/// `x = a OR x = b`, so a string literal or parameter in `lhs` is read as the
/// type of each element it is compared with. `lhs_reg` holds `lhs` as written
/// in `lhs_arity` registers; it is returned when nothing in `lhs` is read as a
/// custom type, and otherwise a copy with those components converted.
#[allow(clippy::too_many_arguments)]
pub(crate) fn translate_in_lhs_for_element(
    program: &mut ProgramBuilder,
    referenced_tables: Option<&TableReferences>,
    lhs: &ast::Expr,
    lhs_reg: usize,
    lhs_arity: usize,
    element: &ast::Expr,
    forms: ComparedForms,
    resolver: &Resolver,
) -> Result<usize> {
    if resolver.schema().type_registry.is_empty() {
        return Ok(lhs_reg);
    }
    let mut converted = Vec::new();
    match unwrap_parens(lhs)? {
        ast::Expr::Parenthesized(components) if components.len() > 1 => {
            for (i, component) in components.iter().enumerate() {
                let other = row_value_component_expr(element, i)?;
                if let Some(read_as) = untyped_component_read_as(
                    component,
                    &other,
                    forms.of(i),
                    referenced_tables,
                    resolver,
                )? {
                    converted.push((i, component.as_ref(), read_as));
                }
            }
        }
        _ => {
            if let Some(read_as) =
                untyped_component_read_as(lhs, element, forms.of(0), referenced_tables, resolver)?
            {
                converted.push((0, lhs, read_as));
            }
        }
    }
    if converted.is_empty() {
        return Ok(lhs_reg);
    }
    let reg = program.alloc_registers(lhs_arity);
    // A converted component is translated from its expression instead of being
    // copied from `lhs_reg` first: its conversion is a constant, which runs
    // before the copy would.
    for i in 0..lhs_arity {
        match converted.iter().find(|(index, _, _)| *index == i) {
            Some((_, component, ReadAs::Value(resolved))) => {
                translate_untyped_operand_as(
                    program,
                    referenced_tables,
                    component,
                    resolved,
                    reg + i,
                    resolver,
                )?;
            }
            Some((_, component, ReadAs::Stored(resolved))) => {
                translate_compared_stored(
                    program,
                    referenced_tables,
                    component,
                    resolved,
                    reg + i,
                    resolver,
                )?;
            }
            None => {
                program.emit_insn(Insn::Copy {
                    src_reg: lhs_reg + i,
                    dst_reg: reg + i,
                    extra_amount: 0,
                });
            }
        }
    }
    Ok(reg)
}

/// How the components of the left side of an IN list `lhs IN (elements)` and
/// the components of the elements are compared.
pub(crate) struct InListForms {
    /// The form of each component.
    pub forms: Vec<ComparedForm>,
    /// For each component, the type that the left side is stored as when it
    /// is compared stored.
    pub lhs_types: Vec<Option<ResolvedType>>,
}

/// The forms of an IN list. A component of the left side that is a value of a
/// type is compared stored when it is compared with a string literal, a
/// parameter or a value of its type in every element, because one register
/// holds it for all of them. A string literal on the left is read for each
/// element, so each element decides alone.
pub(crate) fn in_list_forms(
    lhs: &ast::Expr,
    elements: &[Box<ast::Expr>],
    referenced_tables: Option<&TableReferences>,
    resolver: &Resolver,
) -> Result<InListForms> {
    let arity = row_value_len(lhs)?;
    let mut forms = Vec::with_capacity(arity);
    let mut lhs_types = Vec::with_capacity(arity);
    if resolver.schema().type_registry.is_empty() {
        return Ok(InListForms {
            forms: vec![ComparedForm::Decoded; arity],
            lhs_types: vec![None; arity],
        });
    }
    let env = TypeEnv::new(referenced_tables, resolver);
    for i in 0..arity {
        let component = row_value_component_expr(lhs, i)?;
        if stored_form_of(&type_of(&component, &env)).is_none() {
            forms.push(ComparedForm::Stored);
            lhs_types.push(None);
            continue;
        }
        let element_components = elements
            .iter()
            .map(|element| row_value_component_expr(element, i))
            .collect::<Result<Vec<_>>>()?;
        let common = stored_common_type(
            &component,
            element_components.iter().map(|element| element.as_ref()),
            referenced_tables,
            resolver,
        )?;
        forms.push(match common {
            Some(_) => ComparedForm::Stored,
            None => ComparedForm::Decoded,
        });
        lhs_types.push(common);
    }
    Ok(InListForms { forms, lhs_types })
}

/// Whether the column `result` of the subquery of `lhs IN (SELECT ...)` is
/// stored as the type stores it, and `lhs` is compared with it as stored: both
/// are columns of one type with a DECODE, or `lhs` is a string literal or
/// parameter and `result` is such a column.
pub(crate) fn in_subquery_column_is_stored(
    lhs: &ast::Expr,
    lhs_tables: Option<&TableReferences>,
    result: &ast::Expr,
    subquery_tables: &TableReferences,
    resolver: &Resolver,
) -> Result<bool> {
    if resolver.schema().type_registry.is_empty()
        || !is_stored_operand(result, Some(subquery_tables), resolver)?
    {
        return Ok(false);
    }
    let result_type = type_of(result, &TypeEnv::new(Some(subquery_tables), resolver));
    let Some((result_def, dimensions)) = stored_form_of(&result_type) else {
        return Ok(false);
    };
    let resolved = resolver
        .schema()
        .resolve_type_unchecked(&result_def.name)?
        .ok_or_else(|| {
            LimboError::InternalError(format!("type {} does not resolve", result_def.name))
        })?;
    if !resolved.has_decode() {
        return Ok(false);
    }
    let lhs_type = type_of(lhs, &TypeEnv::new(lhs_tables, resolver));
    match stored_form_of(&lhs_type) {
        Some((type_def, lhs_dimensions)) => Ok(lhs_dimensions == dimensions
            && same_type_def(type_def, result_def)
            && is_stored_operand(lhs, lhs_tables, resolver)?),
        None => is_untyped_operand(lhs),
    }
}

/// The type of `expr` when it is a column of a table, with or without parentheses
/// or a unary plus, whose type has a DECODE: reading it as stored gives a value
/// that a register cache can decode when it is read.
pub(crate) fn stored_column_type(
    expr: &ast::Expr,
    referenced_tables: Option<&TableReferences>,
    resolver: &Resolver,
) -> Result<Option<ResolvedType>> {
    if resolver.schema().type_registry.is_empty()
        || !matches!(unwrap_parens_and_plus(expr)?, ast::Expr::Column { .. })
        || !is_stored_table_column(expr, referenced_tables, resolver)
    {
        return Ok(None);
    }
    let ty = type_of(expr, &TypeEnv::new(referenced_tables, resolver));
    let Some((type_def, dimensions)) = stored_form_of(&ty) else {
        return Ok(None);
    };
    let resolved = resolver
        .schema()
        .resolve_type_unchecked(&type_def.name)?
        .ok_or_else(|| {
            LimboError::InternalError(format!("type {} does not resolve", type_def.name))
        })?
        .in_array(dimensions);
    Ok(resolved.has_decode().then_some(resolved))
}

/// The type that the aggregate `func(args)` compares as stored, and returns as
/// stored until its result is read: min or max of one column of a table, with or
/// without parentheses or a unary plus, whose type has a DECODE. It depends only
/// on the schema, so the step and the end of the aggregate agree.
pub(crate) fn aggregate_stored_type(
    func: &crate::function::AggFunc,
    args: &[ast::Expr],
    referenced_tables: &TableReferences,
    resolver: &Resolver,
) -> Result<Option<ResolvedType>> {
    use crate::function::AggFunc;
    if !matches!(func, AggFunc::Min | AggFunc::Max)
        || args.len() != 1
        || resolver.schema().type_registry.is_empty()
    {
        return Ok(None);
    }
    let arg = &args[0];
    let ast::Expr::Column { table, column, .. } = unwrap_parens_and_plus(arg)? else {
        return Ok(None);
    };
    let Some((_, Table::BTree(btree))) = referenced_tables.find_table_by_internal_id(*table) else {
        return Ok(None);
    };
    if !btree
        .columns()
        .get(*column)
        .is_some_and(|column| !column.is_virtual_generated())
    {
        return Ok(None);
    }
    let ExprType::Custom { type_def, .. } =
        type_of(arg, &TypeEnv::new(Some(referenced_tables), resolver))
    else {
        return Ok(None);
    };
    let resolved = resolver
        .schema()
        .resolve_type_unchecked(&type_def.name)?
        .ok_or_else(|| {
            LimboError::InternalError(format!("type {} does not resolve", type_def.name))
        })?;
    Ok(resolved.has_decode().then_some(resolved))
}

/// Translates the argument `arg` of an aggregate that compares stored values
/// into `reg` as the type stores it.
pub(crate) fn translate_aggregate_argument_stored(
    program: &mut ProgramBuilder,
    referenced_tables: &TableReferences,
    arg: &ast::Expr,
    resolved: &ResolvedType,
    reg: usize,
    resolver: &Resolver,
) -> Result<()> {
    if is_stored_table_column(arg, Some(referenced_tables), resolver) {
        return translate_stored_column(program, Some(referenced_tables), arg, reg, resolver);
    }
    translate_expr(program, Some(referenced_tables), arg, reg, resolver)?;
    emit_encode_for_comparison(
        program,
        &resolved.chain,
        resolved.storage_class()?,
        reg,
        resolver,
    )
}

/// The type that `value`, a value of a custom type, and each of `others` are
/// compared as stored, one register holding `value` for all of them. None when
/// one of the comparisons is not of stored values, or when they differ in type.
pub(crate) fn stored_common_type<'e>(
    value: &ast::Expr,
    others: impl Iterator<Item = &'e ast::Expr>,
    referenced_tables: Option<&TableReferences>,
    resolver: &Resolver,
) -> Result<Option<ResolvedType>> {
    let mut common: Option<ResolvedType> = None;
    for other in others {
        let Some(resolved) = stored_comparison_type(value, other, referenced_tables, resolver)?
        else {
            return Ok(None);
        };
        if common
            .as_ref()
            .is_some_and(|seen| seen.leaf().name != resolved.leaf().name)
        {
            return Ok(None);
        }
        common = Some(resolved);
    }
    Ok(common)
}

/// The type whose stored values the arguments of a scalar min or max are
/// compared as: some argument is a column of a custom type with a DECODE, and
/// each other argument is a string literal, a parameter or a column of that
/// type. The function returns one of them, as stored.
pub(crate) fn stored_values_type(
    values: &[Box<ast::Expr>],
    referenced_tables: Option<&TableReferences>,
    resolver: &Resolver,
) -> Result<Option<ResolvedType>> {
    if resolver.schema().type_registry.is_empty() {
        return Ok(None);
    }
    let env = TypeEnv::new(referenced_tables, resolver);
    let Some(position) = values
        .iter()
        .position(|value| stored_form_of(&type_of(value, &env)).is_some())
    else {
        return Ok(None);
    };
    stored_common_type(
        &values[position],
        values
            .iter()
            .enumerate()
            .filter(|(i, _)| *i != position)
            .map(|(_, value)| value.as_ref()),
        referenced_tables,
        resolver,
    )
}

/// Translates the arguments of a scalar min or max into `start_reg..`. Their
/// string literals and parameters are read as described in
/// [untyped_values_type].
pub(crate) fn translate_compared_args(
    program: &mut ProgramBuilder,
    referenced_tables: Option<&TableReferences>,
    args: &[Box<ast::Expr>],
    start_reg: usize,
    resolver: &Resolver,
) -> Result<()> {
    let values_type = untyped_values_type(
        args.iter().map(|arg| arg.as_ref()),
        referenced_tables,
        resolver,
    )?;
    for (i, arg) in args.iter().enumerate() {
        let reg = start_reg + i;
        if !translate_untyped_value(
            program,
            referenced_tables,
            arg,
            values_type.as_ref(),
            reg,
            resolver,
        )? {
            translate_expr(program, referenced_tables, arg, reg, resolver)?;
        }
    }
    Ok(())
}

/// The type the string literals and parameters among `values` are read as,
/// where `values` are what an expression returns one of or compares with each
/// other: the arguments of coalesce, ifnull, min and max, the values of iif,
/// and the results of CASE. As in PostgreSQL, a string literal or parameter
/// is read as a value of the values' common type when that is a custom type:
/// in `coalesce(tm, '00:00')` on a time column, '00:00' is the time 00:00:00.
/// Values of two custom types leave no single type to read a string literal
/// as, which is an error. None when nothing is read as a custom type.
pub(crate) fn untyped_values_type<'e>(
    values: impl Iterator<Item = &'e ast::Expr> + Clone,
    referenced_tables: Option<&TableReferences>,
    resolver: &Resolver,
) -> Result<Option<ResolvedType>> {
    let schema = resolver.schema();
    if schema.type_registry.is_empty() {
        return Ok(None);
    }
    let mut has_untyped_value = false;
    for value in values.clone() {
        has_untyped_value |= is_untyped_operand(value)?;
    }
    if !has_untyped_value {
        return Ok(None);
    }
    let env = TypeEnv::new(referenced_tables, resolver);
    let common = common_type(values.clone(), &env);
    match common {
        ExprType::Custom { .. } => untyped_operands_read_as(schema, common),
        ExprType::Array { .. }
        | ExprType::Builtin(_)
        | ExprType::Untyped
        | ExprType::Null
        | ExprType::Unknown
        | ExprType::RowValue
        | ExprType::NotKnownYet => {
            refuse_two_custom_types(values, &env)?;
            Ok(None)
        }
    }
}

/// Fails when `values` have two different custom types. Called when string
/// literals or parameters among them would be read as their common type.
fn refuse_two_custom_types<'e>(
    values: impl Iterator<Item = &'e ast::Expr>,
    env: &TypeEnv,
) -> Result<()> {
    let mut seen: Option<Arc<TypeDef>> = None;
    for value in values {
        let type_def = match type_of(value, env) {
            ExprType::Custom { type_def, .. } => type_def,
            ExprType::Array { .. }
            | ExprType::Builtin(_)
            | ExprType::Untyped
            | ExprType::Null
            | ExprType::Unknown
            | ExprType::RowValue
            | ExprType::NotKnownYet => continue,
        };
        match &seen {
            None => seen = Some(type_def),
            Some(seen) if seen.name == type_def.name => {}
            Some(seen) => crate::bail_parse_error!(
                "cannot tell which type to read a string literal or parameter as: \
                 it is compared with type {} and type {}",
                seen.name,
                type_def.name
            ),
        }
    }
    Ok(())
}

/// Translates `value`, one of the values an expression returns one of (see
/// [untyped_values_type]), into `reg`, which the other values write too.
pub(crate) fn translate_returned_value(
    program: &mut ProgramBuilder,
    referenced_tables: Option<&TableReferences>,
    value: &ast::Expr,
    values_type: Option<&ResolvedType>,
    stored: Option<&ResolvedType>,
    reg: usize,
    resolver: &Resolver,
) -> Result<usize> {
    if let Some(resolved) = stored {
        if is_untyped_operand(value)? {
            let value_reg = program.alloc_register();
            translate_compared_stored(
                program,
                referenced_tables,
                value,
                resolved,
                value_reg,
                resolver,
            )?;
            program.emit_insn(Insn::Copy {
                src_reg: value_reg,
                dst_reg: reg,
                extra_amount: 0,
            });
        } else {
            translate_compared_stored(program, referenced_tables, value, resolved, reg, resolver)?;
        }
        return Ok(reg);
    }
    if translate_untyped_value(
        program,
        referenced_tables,
        value,
        values_type,
        reg,
        resolver,
    )? {
        return Ok(reg);
    }
    translate_expr_no_constant_opt(
        program,
        referenced_tables,
        value,
        reg,
        resolver,
        NoConstantOptReason::RegisterReuse,
    )
}

/// Translates `value` into `reg` if it is a string literal or parameter read
/// as `values_type` (see [untyped_values_type]), and returns whether it did.
/// The conversion is computed once in a register of its own and copied into
/// `reg`, so the other values may write `reg` too.
pub(crate) fn translate_untyped_value(
    program: &mut ProgramBuilder,
    referenced_tables: Option<&TableReferences>,
    value: &ast::Expr,
    values_type: Option<&ResolvedType>,
    reg: usize,
    resolver: &Resolver,
) -> Result<bool> {
    let Some(resolved) = values_type else {
        return Ok(false);
    };
    if !is_untyped_operand(value)? {
        return Ok(false);
    }
    let value_reg = program.alloc_register();
    translate_untyped_operand_as(
        program,
        referenced_tables,
        value,
        resolved,
        value_reg,
        resolver,
    )?;
    program.emit_insn(Insn::Copy {
        src_reg: value_reg,
        dst_reg: reg,
        extra_amount: 0,
    });
    Ok(true)
}

/// Translates the string literal or parameter `operand` into `reg` as a value
/// of `resolved`: stored as a column of the type stores it, then read back.
pub(crate) fn translate_untyped_operand_as(
    program: &mut ProgramBuilder,
    referenced_tables: Option<&TableReferences>,
    operand: &ast::Expr,
    resolved: &ResolvedType,
    reg: usize,
    resolver: &Resolver,
) -> Result<usize> {
    emit_untyped_operand(
        program,
        referenced_tables,
        operand,
        resolved,
        true,
        reg,
        resolver,
    )
}

/// Translates the string literal or parameter `operand` into `reg` as a
/// value of `resolved`, stored as a column of the type stores it, and read
/// back when `read_back` is set.
fn emit_untyped_operand(
    program: &mut ProgramBuilder,
    referenced_tables: Option<&TableReferences>,
    operand: &ast::Expr,
    resolved: &ResolvedType,
    read_back: bool,
    reg: usize,
    resolver: &Resolver,
) -> Result<usize> {
    // The operand is a constant, so its conversion is computed once with it.
    let constant_span = (!program.constant_span_is_open()).then(|| program.constant_span_start());
    translate_expr(program, referenced_tables, operand, reg, resolver)?;
    emit_untyped_operand_store(program, resolved, reg, resolver)?;
    if read_back {
        emit_decode(program, resolved, reg, resolver)?;
    }
    if let Some(span) = constant_span {
        program.constant_span_end(span);
    }
    Ok(reg)
}

/// The type a string literal or parameter compared with `other` is read as,
/// or None when it is compared as written.
pub(crate) fn untyped_operand_type(
    operand: &ast::Expr,
    other: &ast::Expr,
    referenced_tables: Option<&TableReferences>,
    resolver: &Resolver,
) -> Result<Option<ResolvedType>> {
    let mut other_type = None;
    let resolved = read_untyped_operand_as(operand, resolver.schema(), || {
        let ty = type_of(other, &TypeEnv::new(referenced_tables, resolver));
        other_type = Some(ty.clone());
        Ok(ty)
    })?;
    if let (None, Some(ExprType::Custom { type_def, .. })) = (&resolved, other_type) {
        check_string_literal_against_blob_type(operand, &type_def, resolver)?;
    }
    Ok(resolved)
}

/// Asks the dialect whether a string literal may be compared as written with
/// a value of `type_def`, when the type is stored as a blob: the comparison is
/// false for every row. A parameter is not asked: one that has a declared type
/// is bound as a value of that type, and the dialect guesses the type of one
/// that has none.
fn check_string_literal_against_blob_type(
    operand: &ast::Expr,
    type_def: &TypeDef,
    resolver: &Resolver,
) -> Result<()> {
    let stored_as_blob = matches!(
        &type_def.kind,
        TypeDefKind::Custom { kinds: Some(kinds), .. } if kinds.stored == BuiltinType::Blob
    );
    if stored_as_blob
        && type_def.ordering().is_none()
        && matches!(
            unwrap_parens(operand)?,
            ast::Expr::Literal(ast::Literal::String(_))
        )
    {
        resolver
            .catalog
            .dialect
            .check_string_literal_comparison(&type_def.name)?;
    }
    Ok(())
}

/// The type a string literal or parameter compared with a value of
/// `other_type` is read as, or None when it is compared as written. Scans and
/// index seeks both decide here, so they read the same rows.
pub(crate) fn read_untyped_operand_as(
    operand: &ast::Expr,
    schema: &crate::schema::Schema,
    other_type: impl FnOnce() -> Result<ExprType>,
) -> Result<Option<ResolvedType>> {
    if schema.type_registry.is_empty() || !is_untyped_operand(operand)? {
        return Ok(None);
    }
    untyped_operands_read_as(schema, other_type()?)
}

/// The type a string literal or parameter compared with a value of
/// `other_type` is read as, if it is a string literal or parameter.
fn untyped_operands_read_as(
    schema: &crate::schema::Schema,
    other_type: ExprType,
) -> Result<Option<ResolvedType>> {
    let type_def = match other_type {
        ExprType::Custom { type_def, .. } => type_def,
        // An array compares in its own order, which converts the other operand.
        ExprType::Array { .. }
        | ExprType::Builtin(_)
        | ExprType::Untyped
        | ExprType::Null
        | ExprType::Unknown
        | ExprType::RowValue
        // `value` in a type's ENCODE, DECODE or CHECK, which is compiled
        // without its type.
        | ExprType::NotKnownYet => return Ok(None),
    };
    let resolved = schema
        .resolve_type_unchecked(&type_def.name)?
        .ok_or_else(|| {
            LimboError::InternalError(format!("type {} does not resolve", type_def.name))
        })?;
    Ok(converts_untyped_operands(&resolved).then_some(resolved))
}

/// Whether `expr` takes its type from the value it is compared with: a string
/// literal, or a parameter. A parameter that stands for a column, such as a
/// foreign key's parent key, carries the column's type or collation and holds
/// the column's value. Parentheses don't change this: `('10:00')` is a string
/// literal too.
pub(crate) fn is_untyped_operand(expr: &ast::Expr) -> Result<bool> {
    Ok(match unwrap_parens(expr)? {
        ast::Expr::Literal(ast::Literal::String(_)) => true,
        ast::Expr::Variable(variable) => {
            variable.custom_type.is_none() && variable.col_collation.is_none()
        }
        _ => false,
    })
}

/// Whether a string literal or parameter compared with a value of `resolved`
/// is converted to the type. A type whose order reads text, such as numeric,
/// converts the other operand when it compares instead, and a type without
/// ENCODE or DECODE reads a value as it is written.
fn converts_untyped_operands(resolved: &ResolvedType) -> bool {
    if resolved.array_dimensions > 0 {
        return converts_untyped_operands(&resolved.element());
    }
    resolved
        .ordering()
        .is_none_or(|ordering| !ordering.reads_text_operands())
        && (resolved
            .chain
            .iter()
            .any(|type_def| type_def.encode().is_some())
            || !resolved.decode_returns_value_unchanged())
}

/// Stores the string literal or parameter in `reg` as a value of `resolved`,
/// as INSERT stores it in a column of the type, but without COERCE: as in
/// PostgreSQL, a column's limits, such as the scale of `numeric(10,1)`, do not
/// apply to the value it is compared with. NULL is left as it is.
pub(crate) fn emit_untyped_operand_store(
    program: &mut ProgramBuilder,
    resolved: &ResolvedType,
    reg: usize,
    resolver: &Resolver,
) -> Result<()> {
    if resolved.array_dimensions > 0 {
        let element = resolved.element();
        return emit_array_leaf_loop(
            program,
            reg,
            resolved.array_dimensions,
            ArrayInput::TextIfArray,
            |program, leaf_reg| emit_untyped_operand_store(program, &element, leaf_reg, resolver),
        );
    }
    emit_store_value(program, resolved, reg, Coerce::Skip, resolver)
}

/// Evaluate an expression-index expression in a DML context (INSERT/UPDATE/UPSERT)
/// from the row's stored values in `column_regs`. Reading a custom-type column
/// in the expression decodes it, so the expression sees the user's values.
pub(crate) fn emit_dml_expr_index_value(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    mut expr: ast::Expr,
    columns: &[Column],
    column_regs: &[usize],
    table: &Arc<BTreeTable>,
    dest_reg: usize,
) -> Result<()> {
    crate::schema::resolve_gencol_expr_columns(&mut expr, columns)?;

    let pairs = columns.iter().zip(column_regs.iter().copied());
    let ctx = SelfTableContext::ForDML {
        dml_ctx: DmlColumnContext::from_column_reg_mapping(pairs, DmlRowForm::Stored),
        table: Arc::clone(table),
    };
    resolver.with_self_table_context(program, Some(&ctx), |program, _| {
        translate_expr(program, None, &expr, dest_reg, resolver)?;
        Ok(())
    })?;
    Ok(())
}

/// Emit bytecode that transforms a stored column value into its user-facing
/// representation.
///
/// For regular columns this is a simple copy (or no-op when source == dest).
/// For custom type columns with a DECODE function the decode expression is
/// applied, converting the internal storage form back to the value the user
/// expects to see.
///
/// Every code path that surfaces a stored column value to the user — SELECT,
/// RETURNING, trigger OLD/NEW — should go through this function so decode
/// logic lives in one place.
pub(crate) fn emit_user_facing_column_value(
    program: &mut ProgramBuilder,
    source_reg: usize,
    dest_reg: usize,
    column: &Column,
    is_strict: bool,
    resolver: &Resolver,
) -> Result<()> {
    if source_reg != dest_reg {
        program.emit_insn(Insn::Copy {
            src_reg: source_reg,
            dst_reg: dest_reg,
            extra_amount: 0,
        });
    }
    // An array stays a record blob, holding the values its elements read as.
    // It is turned into text only for output.
    if column.is_array() {
        return emit_array_decode(program, dest_reg, column, resolver);
    }
    if let Ok(Some(resolved)) = resolver.schema().resolve_type(&column.ty_str, is_strict) {
        emit_decode(program, &resolved, dest_reg, resolver)?;
    }
    Ok(())
}

/// Emits the DECODE of each of `resolved`'s types on the stored value in
/// `reg`, which turns it into the value a column of the type reads back. NULL
/// is left as it is.
pub(crate) fn emit_decode(
    program: &mut ProgramBuilder,
    resolved: &ResolvedType,
    reg: usize,
    resolver: &Resolver,
) -> Result<()> {
    if !resolved.has_decode() {
        return Ok(());
    }
    if resolved.array_dimensions > 0 {
        let element = resolved.element();
        return emit_array_leaf_loop(
            program,
            reg,
            resolved.array_dimensions,
            ArrayInput::Blob,
            |program, leaf_reg| emit_decode(program, &element, leaf_reg, resolver),
        );
    }
    let skip_label = program.allocate_label();
    program.emit_insn(Insn::IsNull {
        reg,
        target_pc: skip_label,
    });

    // Apply decode in reverse order (parent/ancestor first, then child)
    for td in resolved.chain.iter().rev() {
        if let Some(decode) = td.decode() {
            emit_conversion(program, td, "DECODE", decode, reg, resolver)?;
        }
    }

    program.preassign_label_to_next_insn(skip_label);
    Ok(())
}

/// Emit domain constraint checks for CAST(expr AS domain).
/// Validates NOT NULL and CHECK constraints from the domain type chain.
pub(super) fn emit_domain_cast_constraints(
    program: &mut ProgramBuilder,
    resolved: &ResolvedType,
    cast_type: &ast::Type,
    reg: usize,
    resolver: &Resolver,
) -> Result<()> {
    use crate::error::{SQLITE_CONSTRAINT_CHECK, SQLITE_CONSTRAINT_NOTNULL};

    if resolved.not_null() {
        program.emit_insn(Insn::HaltIfNull {
            constraint_info: None,
            target_reg: reg,
            err_code: SQLITE_CONSTRAINT_NOTNULL,
            description: format!("domain {} does not allow null values", resolved.leaf().name),
            on_error: None,
        });
    }

    for td in &resolved.chain {
        for (i, dc) in td.domain_checks.iter().enumerate() {
            let constraint_name = dc
                .name
                .clone()
                .unwrap_or_else(|| format!("{}_{}", td.name, i));

            // `value` reads the CAST's result with the CAST's type, as a
            // column of the domain does, so `value < 100` on a domain over
            // numeric compares numbers, not numeric's decoded text.
            let mut check = dc.check.as_ref().clone();
            walk_expr_mut(&mut check, &mut |e| {
                if matches!(e, ast::Expr::Id(name) if name.as_str().eq_ignore_ascii_case("value")) {
                    *e = ast::Expr::Register {
                        register: reg,
                        custom_type: Some(Box::new(cast_type.clone())),
                    };
                }
                Ok(WalkControl::Continue)
            })?;

            let expr_result_reg = program.alloc_register();
            translate_expr_no_constant_opt(
                program,
                None,
                &check,
                expr_result_reg,
                resolver,
                NoConstantOptReason::RegisterReuse,
            )?;

            let passed_label = program.allocate_label();

            // NULL result passes CHECK constraints (SQLite semantics)
            program.emit_insn(Insn::IsNull {
                reg: expr_result_reg,
                target_pc: passed_label,
            });

            program.emit_insn(Insn::If {
                reg: expr_result_reg,
                target_pc: passed_label,
                jump_if_null: false,
            });

            program.emit_insn(Insn::Halt {
                constraint_info: None,
                err_code: SQLITE_CONSTRAINT_CHECK,
                description: format!(
                    "value for domain {} violates check constraint \"{}\"",
                    td.name, constraint_name
                ),
                on_error: None,
                description_reg: None,
            });

            program.preassign_label_to_next_insn(passed_label);
        }
    }
    Ok(())
}

/// Whether storing a value runs the type's COERCE.
#[derive(Clone, Copy)]
pub(crate) enum Coerce<'a> {
    /// Run COERCE with these arguments, the ones written after the type name,
    /// such as `10, 2` in `numeric(10, 2)`.
    WithArgs(&'a [Box<ast::Expr>]),
    /// Don't run COERCE: the value is only compared with values of the type.
    Skip,
}

/// Emits what storing the value in `reg` as a value of `resolved` runs: each
/// type's ENCODE, then its COERCE unless `coerce` is [Coerce::Skip]. The
/// result is converted to the kind of the type's BASE as a STRICT column of
/// the BASE converts it, so a type BASE integer whose ENCODE gives '5' stores
/// 5, and one whose ENCODE gives 'abc' is an error. COERCE sees the converted
/// value too. A CAST runs the same. NULL is left as it is, without running
/// ENCODE; a domain's NOT NULL is checked afterwards, by the column's NOT NULL
/// constraint or by the CAST.
pub(crate) fn emit_store_value(
    program: &mut ProgramBuilder,
    resolved: &ResolvedType,
    reg: usize,
    coerce: Coerce,
    resolver: &Resolver,
) -> Result<()> {
    let convert = Insn::ConvertToType {
        reg,
        storage_class: resolved.storage_class()?,
        description: format!(
            "as type {} (BASE {})",
            resolved.leaf().name,
            resolved.primitive.to_uppercase()
        ),
    };
    let skip_label = program.allocate_label();
    program.emit_insn(Insn::IsNull {
        reg,
        target_pc: skip_label,
    });
    for type_def in &resolved.chain {
        if let Some(encode) = type_def.encode() {
            emit_conversion(program, type_def, "ENCODE", encode, reg, resolver)?;
        }
        let type_params = match coerce {
            Coerce::WithArgs(type_params) => type_params,
            Coerce::Skip => continue,
        };
        if let Some(coerce) = coerce_to_run(type_def, type_params) {
            program.emit_insn(convert.clone());
            emit_coerce(program, type_def, coerce, reg, type_params, resolver)?;
        }
    }
    program.emit_insn(convert);
    program.preassign_label_to_next_insn(skip_label);
    Ok(())
}

/// Runs the COERCE of the type of the rowid alias column `column` on the
/// rowid in `reg`. A rowid alias of a custom type has no ENCODE (see
/// `Type::can_be_rowid_alias`).
pub(crate) fn emit_coerce_rowid(
    program: &mut ProgramBuilder,
    column: &Column,
    reg: usize,
    resolver: &Resolver,
) -> Result<()> {
    let Some(resolved) = resolver.schema().resolve_type_unchecked(&column.ty_str)? else {
        return Ok(());
    };
    emit_store_value(
        program,
        &resolved,
        reg,
        Coerce::WithArgs(&column.ty_params),
        resolver,
    )
}

/// FIXME(pg-catalog): This decides by type properties whether a pg_cast entry from `source` to `target` exists, and the text-reading target test stands in for the target side of that lookup. A source that casts to numbers and booleans skips the check for every target, so jsonb::bytea is not refused, although pg_cast has no entry from jsonb to bytea. It runs only when `Dialect::apply_cast` gives `CastDecision::EngineRules`: in the PostgreSQL frontend that is a source or a target of `ENGINE_RULE_TYPES`, a type made by CREATE TYPE or CREATE DOMAIN, an array, or a source with no known type. Rows for those types in the frontend's cast table replace this.
/// Fails when a CAST of a value of the custom type `source` to `target`, which
/// `custom_type_cast_chain` resolves for a custom type and is None for a plain
/// type written as `target_name`, would read the text of `source` as another
/// kind: `date '2020-01-01'::int` is 2020 in SQLite. Only a target that reads
/// text takes the text of such a source.
pub(crate) fn check_cast_from_text_input_type(
    source: &ExprType,
    target: Option<&ResolvedType>,
    target_name: &ast::Type,
    resolver: &Resolver,
) -> Result<()> {
    let ExprType::Custom { type_def, .. } = source else {
        return Ok(());
    };
    let Some(source_resolved) = resolver.schema().resolve_type_unchecked(&type_def.name)? else {
        return Ok(());
    };
    let schema = resolver.schema();
    if !schema.refuses_non_text_input(&source_resolved, &*resolver.catalog.dialect)?
        || schema.casts_to_numbers_and_booleans(&source_resolved)
    {
        return Ok(());
    }
    let target_reads_text = match target {
        Some(resolved) => matches!(
            resolver.schema().plain_input_type(resolved)?,
            StrictType::Stores(StorageClass::Text)
        ),
        None => {
            target_name.array_dimensions == 0
                && Affinity::of_written_type(&crate::util::dequote(&target_name.name))
                    == Affinity::Text
        }
    };
    if target_reads_text {
        return Ok(());
    }
    Err(LimboError::ParseError(format!(
        "cannot cast type {source} to type {}",
        crate::util::dequote(&target_name.name)
    )))
}

/// Emits what comparing the value in `reg` with stored values of `chain`'s
/// types runs: each type's ENCODE, then the affinity of `storage_class`, so
/// the value has the kind the stored values have. COERCE does not run, and a
/// value that doesn't convert is kept as it is.
pub(crate) fn emit_encode_for_comparison(
    program: &mut ProgramBuilder,
    chain: &[crate::sync::Arc<TypeDef>],
    storage_class: crate::types::StorageClass,
    reg: usize,
    resolver: &Resolver,
) -> Result<()> {
    for type_def in chain {
        if let Some(encode) = type_def.encode() {
            emit_conversion(program, type_def, "ENCODE", encode, reg, resolver)?;
        }
    }
    program.emit_insn(Insn::Affinity {
        start_reg: reg,
        count: std::num::NonZeroUsize::MIN,
        affinities: storage_class.affinity().aff_mask().to_string(),
    });
    Ok(())
}

/// Translates `expr`, a value of the type `to`, into `reg` as the type stores
/// it. A column of the type is read as it is stored, and any other value is
/// encoded: a literal may be translated into a register that is set once and
/// read on every row, so it is not encoded in place.
pub(crate) fn translate_expr_stored(
    program: &mut ProgramBuilder,
    referenced_tables: Option<&TableReferences>,
    expr: &ast::Expr,
    to: &Arc<TypeDef>,
    reg: usize,
    resolver: &Resolver,
) -> Result<()> {
    let is_stored_column = referenced_tables
        .and_then(|tables| sort_key_stored_form_type(expr, tables, resolver.schema()))
        .is_some_and(|ty| ty.array_dimensions == 0 && same_type_def(ty.leaf(), to));
    if is_stored_column {
        return translate_stored_column(program, referenced_tables, expr, reg, resolver);
    }
    let value_reg = program.alloc_register();
    translate_expr(program, referenced_tables, expr, value_reg, resolver)?;
    emit_encode(program, to, value_reg, reg, resolver)
}

/// Translates `expr`, which [is_stored_operand] accepts, into `reg` as the
/// type stores it.
pub(crate) fn translate_stored_value(
    program: &mut ProgramBuilder,
    referenced_tables: Option<&TableReferences>,
    expr: &ast::Expr,
    reg: usize,
    resolver: &Resolver,
) -> Result<()> {
    if is_stored_table_column(expr, referenced_tables, resolver) {
        return translate_stored_column(program, referenced_tables, expr, reg, resolver);
    }
    let ExprType::Custom { type_def, .. } =
        type_of(expr, &TypeEnv::new(referenced_tables, resolver))
    else {
        return Err(LimboError::InternalError(
            "a stored value has no custom type".to_string(),
        ));
    };
    let resolved = resolver
        .schema()
        .resolve_type_unchecked(&type_def.name)?
        .ok_or_else(|| {
            LimboError::InternalError(format!("type {} does not resolve", type_def.name))
        })?;
    translate_compared_stored(program, referenced_tables, expr, &resolved, reg, resolver)
}

/// Translates the column `expr` into `reg` as the column stores it.
pub(crate) fn translate_stored_column(
    program: &mut ProgramBuilder,
    referenced_tables: Option<&TableReferences>,
    expr: &ast::Expr,
    reg: usize,
    resolver: &Resolver,
) -> Result<()> {
    let suppressed = program.flags.suppress_custom_type_decode();
    program.flags.set_suppress_custom_type_decode(true);
    let result = translate_expr(program, referenced_tables, expr, reg, resolver);
    program.flags.set_suppress_custom_type_decode(suppressed);
    result.map(|_| ())
}

/// Converts an operand to the type. The column's type parameters are not
/// applied: `n = 3.504` on a numeric(10,2) column compares with 3.504, not
/// with 3.50.
pub(crate) fn emit_encode(
    program: &mut ProgramBuilder,
    to: &Arc<TypeDef>,
    value_reg: usize,
    dest_reg: usize,
    resolver: &Resolver,
) -> Result<()> {
    if to.encode().is_none() {
        return Err(LimboError::InternalError(format!(
            "type {} has no ENCODE",
            to.name
        )));
    }
    let resolved = resolver
        .schema()
        .resolve_type_unchecked(&to.name)?
        .ok_or_else(|| LimboError::InternalError(format!("type {} does not resolve", to.name)))?;
    program.emit_insn(Insn::Copy {
        src_reg: value_reg,
        dst_reg: dest_reg,
        extra_amount: 0,
    });
    emit_encode_for_comparison(
        program,
        std::slice::from_ref(to),
        resolved.storage_class()?,
        dest_reg,
        resolver,
    )
}

/// Emits `conversion`, which is the ENCODE, DECODE or CAST conversion of
/// `type_def` as `clause` says, on the value in `reg`. A SQL expression is
/// compiled with `value` referencing `reg`. A Rust function is called, unless
/// the value is NULL.
pub(crate) fn emit_conversion(
    program: &mut ProgramBuilder,
    type_def: &TypeDef,
    clause: &str,
    conversion: &Conversion,
    reg: usize,
    resolver: &Resolver,
) -> Result<()> {
    match conversion {
        Conversion::Unchanged => {}
        Conversion::Function(function) => program.emit_insn(Insn::TypeConversion {
            function: *function,
            reg,
            params_reg: reg,
            param_count: 0,
            description: format!("{} {clause}", type_def.name),
        }),
        Conversion::Expr(expr) => {
            emit_expr_with_bindings(program, expr, reg, reg, &[], resolver)?;
        }
    }
    Ok(())
}

/// The type's COERCE, unless the type has parameters and is used without
/// arguments, as a column declared `numeric`: it then has no limits.
fn coerce_to_run<'a>(
    type_def: &'a TypeDef,
    type_params: &[Box<ast::Expr>],
) -> Option<&'a Conversion> {
    let coerce = type_def.coerce()?;
    if type_params.is_empty() && type_def.user_params().next().is_some() {
        return None;
    }
    Some(coerce)
}

/// Emits `coerce`, the type's COERCE, on the value in `reg`, with the type's
/// parameters bound to `type_params` by position. NULL is left as it is.
fn emit_coerce(
    program: &mut ProgramBuilder,
    type_def: &TypeDef,
    coerce: &Conversion,
    reg: usize,
    type_params: &[Box<ast::Expr>],
    resolver: &Resolver,
) -> Result<()> {
    // A parameter without an argument, as scale in numeric(10), is NULL.
    let null = ast::Expr::Literal(ast::Literal::Null);
    let bindings: Vec<(&str, &ast::Expr)> = type_def
        .user_params()
        .enumerate()
        .map(|(i, param)| {
            let arg = type_params.get(i).map_or(&null, |arg| arg.as_ref());
            (param.name.as_str(), arg)
        })
        .collect();
    let skip_null = program.allocate_label();
    program.emit_insn(Insn::IsNull {
        reg,
        target_pc: skip_null,
    });
    match coerce {
        Conversion::Unchanged => {}
        Conversion::Function(function) => {
            let params_reg = program.alloc_registers(bindings.len());
            for (i, (_, arg)) in bindings.iter().enumerate() {
                translate_expr(program, None, arg, params_reg + i, resolver)?;
            }
            program.emit_insn(Insn::TypeConversion {
                function: *function,
                reg,
                params_reg,
                param_count: bindings.len(),
                description: format!("{} COERCE", type_def.name),
            });
        }
        Conversion::Expr(expr) => {
            emit_expr_with_bindings(program, expr, reg, reg, &bindings, resolver)?;
        }
    }
    program.preassign_label_to_next_insn(skip_null);
    Ok(())
}

/// Translates `expr` with `value` referencing `value_reg` and each name in
/// `bindings` referencing its expression's value.
fn emit_expr_with_bindings(
    program: &mut ProgramBuilder,
    expr: &ast::Expr,
    value_reg: usize,
    dest_reg: usize,
    bindings: &[(&str, &ast::Expr)],
    resolver: &Resolver,
) -> Result<usize> {
    program
        .id_register_overrides
        .insert("value".to_string(), value_reg);

    // Capture the result so the overrides are cleared even on error.
    let bind_result: Result<()> = (|| {
        for (name, bound_expr) in bindings {
            let reg = program.alloc_register();
            translate_expr(program, None, bound_expr, reg, resolver)?;
            program.id_register_overrides.insert(name.to_string(), reg);
        }
        Ok(())
    })();

    let result = bind_result.and_then(|()| {
        // The `value` placeholder refers to a register that changes per row,
        // so the expression must not be hoisted as a constant.
        translate_expr_no_constant_opt(
            program,
            None,
            expr,
            dest_reg,
            resolver,
            NoConstantOptReason::RegisterReuse,
        )
    });

    program.id_register_overrides.clear();

    result
}

/// Decode the custom type columns of a trigger's NEW or OLD row.
///
/// For each column that `holds_stored_value` and has a custom type decode
/// expression, copies the encoded register to a new register and emits the
/// decode expression. NULL values are skipped. Returns a Vec of registers: one
/// per column (decoded or original) plus the rowid at the end.
pub(crate) fn emit_trigger_decode_registers(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    columns: &[Column],
    source_regs: &dyn Fn(usize) -> usize,
    holds_stored_value: &dyn Fn(usize) -> bool,
    rowid_reg: usize,
    is_strict: bool,
) -> Result<Vec<usize>> {
    columns
        .iter()
        .enumerate()
        .map(|(i, col)| -> Result<usize> {
            if !holds_stored_value(i) || !resolver.schema().column_has_decode(col, is_strict) {
                return Ok(source_regs(i));
            }
            let decoded_reg = program.alloc_register();
            emit_user_facing_column_value(
                program,
                source_regs(i),
                decoded_reg,
                col,
                is_strict,
                resolver,
            )?;
            Ok(decoded_reg)
        })
        .chain(std::iter::once(Ok(rowid_reg)))
        .collect::<Result<Vec<usize>>>()
}

/// Decode the custom type and array values a constraint error reports, so the
/// error shows the values the user wrote instead of their stored encoding.
///
/// Emit this right before the instruction that raises the error, so only rows
/// that fail the constraint run the decode.
pub(crate) fn emit_constraint_values_decode(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    table: &BTreeTable,
    info: &mut ConstraintInfo,
) -> Result<()> {
    if !resolver.catalog.dialect.constraint_errors_show_values() {
        return Ok(());
    }
    let names = if info.row_col_names.is_empty() {
        &info.column_names
    } else {
        &info.row_col_names
    };
    for (i, name) in names.iter().enumerate() {
        let Some((_, column)) = table.get_column(name) else {
            continue;
        };
        let column_type = expr_type::column_type(column, table.is_strict, resolver.schema());
        let scalar_output = column_type.output(resolver.schema());
        if !column.is_array()
            && scalar_output.is_none()
            && !resolver.schema().column_has_decode(column, table.is_strict)
        {
            continue;
        }
        let decoded_reg = program.alloc_register();
        emit_user_facing_column_value(
            program,
            info.violation_regs[i],
            decoded_reg,
            column,
            table.is_strict,
            resolver,
        )?;
        if column.is_array() {
            program.emit_insn(Insn::ArrayDecode {
                reg: decoded_reg,
                element_output: column_type.element_output(resolver.schema()),
            });
        } else if let Some(output) = scalar_output {
            program.emit_insn(Insn::ValueOutput {
                reg: decoded_reg,
                output,
            });
        }
        info.violation_regs[i] = decoded_reg;
    }
    Ok(())
}
