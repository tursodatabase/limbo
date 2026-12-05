//! The type of an expression, in the PostgreSQL frontend.

use turso_core::ast;
use turso_core::dialect::{
    array_valued_type, cast_type, field_type, first_and_third_arguments, iif_values, is_domain,
    literal_default_value, same_type_def, without_domain, BuiltinType, ExprType, ExprTyper,
};
use turso_core::function::{AggFunc, Func, ResultType, ReturnType, ScalarFunc, WindowFunc};
use turso_core::schema::{Schema, TypeDef};
use turso_core::sync::Arc;
use turso_core::{Numeric, Value};

/// The type of `expr`. `expr` has no parentheses, unary plus or COLLATE around it.
pub fn type_of(expr: &ast::Expr, typer: &ExprTyper) -> ExprType {
    type_of_expression(expr, typer)
        .registered_equivalent(typer)
        .into_core()
}

/// The type of an expression in this module.
///
/// FIXME(registered-types): `Engine` is a type of the engine, which stands for
/// several types of PostgreSQL. The rules of this module stop building it, one
/// step at a time, and the variant goes away.
#[derive(Debug, Clone)]
enum Typed {
    Registered {
        type_def: Arc<TypeDef>,
        // The type of the parameters that core's `ExprType` has.
        #[allow(clippy::vec_box)]
        params: Vec<Box<ast::Expr>>,
    },
    Array {
        element: Box<Typed>,
        dimensions: u32,
    },
    Engine(BuiltinType),
    /// A string literal, whose type comes from where it is used.
    Untyped,
    Null,
    Unknown,
    NotKnownYet,
    RowValue,
}

impl Typed {
    fn array(element: Typed, dimensions: u32) -> Typed {
        match element {
            _ if dimensions == 0 => element,
            Typed::Array {
                element,
                dimensions: inner,
            } => Typed::Array {
                element,
                dimensions: inner + dimensions,
            },
            element => Typed::Array {
                element: Box::new(element),
                dimensions,
            },
        }
    }

    fn is_array(&self) -> bool {
        matches!(self, Typed::Array { .. })
    }

    fn is_unknown_element(&self) -> bool {
        matches!(
            self,
            Typed::Engine(BuiltinType::Any)
                | Typed::Null
                | Typed::Unknown
                | Typed::NotKnownYet
                | Typed::RowValue
        )
    }

    fn is_domain(&self) -> bool {
        is_domain(&self.clone().into_core())
    }

    fn without_domain(self, schema: &Schema) -> Typed {
        Typed::from_core(without_domain(self.into_core(), schema))
    }

    /// This type with each engine type replaced by the registered type that
    /// PostgreSQL gives the same values. An engine integer is int4, the integer
    /// that the engine described before. A value of any kind stays `Any`, which
    /// core reads as untyped.
    fn registered_equivalent(self, typer: &ExprTyper) -> Typed {
        match self {
            Typed::Engine(builtin) => match builtin {
                BuiltinType::Integer => registered(typer, "int4"),
                BuiltinType::Boolean => registered(typer, "bool"),
                BuiltinType::Real => registered(typer, "float8"),
                BuiltinType::Decimal => registered(typer, "numeric"),
                BuiltinType::Text => registered(typer, "text"),
                BuiltinType::Blob => registered(typer, "bytea"),
                BuiltinType::Numeric => Typed::Unknown,
                BuiltinType::Any => self,
            },
            Typed::Array {
                element,
                dimensions,
            } => Typed::array(element.registered_equivalent(typer), dimensions),
            other => other,
        }
    }

    /// The type that core gives a value, as this module sees it.
    fn from_core(ty: ExprType) -> Typed {
        match ty {
            ExprType::Custom { type_def, params } => Typed::Registered { type_def, params },
            ExprType::Array {
                element,
                dimensions,
            } => Typed::array(Typed::from_core(*element), dimensions),
            ExprType::Builtin(builtin) => Typed::Engine(builtin),
            ExprType::Untyped => Typed::Untyped,
            ExprType::Null => Typed::Null,
            ExprType::Unknown => Typed::Unknown,
            ExprType::NotKnownYet => Typed::NotKnownYet,
            ExprType::RowValue => Typed::RowValue,
        }
    }

    fn into_core(self) -> ExprType {
        match self {
            Typed::Registered { type_def, params } => ExprType::Custom { type_def, params },
            Typed::Array {
                element,
                dimensions,
            } => ExprType::array(element.into_core(), dimensions),
            Typed::Engine(builtin) => ExprType::Builtin(builtin),
            Typed::Untyped => ExprType::Untyped,
            Typed::Null => ExprType::Null,
            Typed::Unknown => ExprType::Unknown,
            Typed::NotKnownYet => ExprType::NotKnownYet,
            Typed::RowValue => ExprType::RowValue,
        }
    }
}

/// The type of the sub-expression `expr`.
fn sub(typer: &ExprTyper, expr: &ast::Expr) -> Typed {
    Typed::from_core(typer.type_of(expr))
}

fn type_of_expression(expr: &ast::Expr, typer: &ExprTyper) -> Typed {
    match expr {
        ast::Expr::Literal(literal) => literal_type(literal, typer),
        ast::Expr::Column { table, column, .. } => Typed::from_core(
            typer
                .column_reference_type(*table, *column)
                .unwrap_or_else(|| typer.affinity_type(expr)),
        ),
        ast::Expr::RowId { .. } => Typed::Engine(BuiltinType::Integer),
        ast::Expr::Register { .. } | ast::Expr::Parameter(_) => {
            Typed::from_core(match typer.column_custom_type(expr) {
                Some(ty) => ty,
                None => typer
                    .register_column_type(expr)
                    .unwrap_or_else(|| typer.affinity_type(expr)),
            })
        }
        ast::Expr::Cast {
            type_name: Some(type_name),
            ..
        } => Typed::from_core(cast_type(type_name, typer.schema())),
        ast::Expr::Unary(op, inner) => match op {
            ast::UnaryOperator::Not => registered(typer, "bool"),
            ast::UnaryOperator::BitwiseNot => {
                custom_operator_type(expr, &[sub(typer, inner)], typer)
                    .unwrap_or(Typed::Engine(BuiltinType::Integer))
            }
            ast::UnaryOperator::Negative => {
                let inner_type = sub(typer, inner);
                custom_operator_type(expr, core::slice::from_ref(&inner_type), typer)
                    .unwrap_or_else(|| negated_type(inner_type))
            }
            ast::UnaryOperator::Positive => {
                unreachable!("without_wrappers looks through unary +")
            }
        },
        ast::Expr::Binary(lhs, op, rhs) => binary_type(lhs, op, rhs, expr, typer),
        ast::Expr::Case {
            when_then_pairs,
            else_expr,
            ..
        } => common_type(
            when_then_pairs
                .iter()
                .map(|(_, then)| then.as_ref())
                .chain(else_expr.as_deref()),
            typer,
        ),
        ast::Expr::FunctionCall { name, args, .. } => function_type(name, args, typer),
        ast::Expr::AggregateOfEnclosingQuery { call, .. } => sub(typer, call),
        ast::Expr::SubqueryResult {
            subquery_id,
            query_type:
                ast::SubqueryType::RowValue {
                    num_regs: 1,
                    column,
                    ..
                },
            ..
        } => typer
            .row_value_subquery_type(*subquery_id, *column)
            .map_or(Typed::Unknown, Typed::from_core),
        // FULL JOIN ... USING (d): the value of `d` from whichever side has one.
        ast::Expr::MergedColumn(columns) => common_type(columns.iter().map(|c| c.as_ref()), typer),
        ast::Expr::FieldAccess {
            base,
            resolved: resolution,
            ..
        } => Typed::from_core(field_type(
            &sub(typer, base).into_core(),
            resolution,
            typer.schema(),
        )),
        // Like a comparison, these give 1, 0 or NULL. `x LIKE p` and `x GLOB p`
        // call like() and glob(), which do the same.
        ast::Expr::Between { .. }
        | ast::Expr::InList { .. }
        | ast::Expr::InSelect { .. }
        | ast::Expr::InTable { .. }
        | ast::Expr::IsNull(_)
        | ast::Expr::NotNull(_)
        | ast::Expr::Like {
            op: ast::LikeOperator::Like | ast::LikeOperator::Glob,
            ..
        }
        | ast::Expr::Exists(_)
        | ast::Expr::SubqueryResult {
            query_type: ast::SubqueryType::Exists { .. } | ast::SubqueryType::In { .. },
            ..
        } => registered(typer, "bool"),
        // `x REGEXP p` calls regexp(p, x), which an extension may define.
        ast::Expr::Like {
            op: ast::LikeOperator::Regexp,
            lhs,
            rhs,
            ..
        } => function_type(
            &ast::Name::exact(String::from("regexp")),
            &[rhs.clone(), lhs.clone()],
            typer,
        ),
        // MATCH is only allowed as an FTS index query, which gives no value.
        ast::Expr::Like {
            op: ast::LikeOperator::Match,
            ..
        } => Typed::Unknown,
        // RAISE stops the statement and gives no value, so like NULL it adds no
        // kind to a CASE or coalesce: `coalesce(CAST(value AS integer),
        // RAISE(ABORT, 'bad'))` is an integer.
        ast::Expr::Raise(..) => Typed::Null,
        // Expressions whose value is never a custom-type value. SQLite's affinity
        // gives their built-in type.
        ast::Expr::FunctionCallStar { name, .. } => proc_result_type(name.as_str(), 0, typer)
            .unwrap_or_else(|| Typed::from_core(typer.affinity_type(expr))),
        // `CAST(x AS)`, a SQLite cast with no type name.
        ast::Expr::Cast {
            type_name: None, ..
        } => Typed::from_core(typer.affinity_type(expr)),
        ast::Expr::Id(name) | ast::Expr::Name(name) => {
            Typed::from_core(typer.name_type(name.as_str()))
        }
        // Not bound or planned yet: subqueries and `DEFAULT`.
        ast::Expr::Qualified(..)
        | ast::Expr::DoublyQualified(..)
        | ast::Expr::Subquery(_)
        | ast::Expr::Default => Typed::NotKnownYet,
        ast::Expr::Parenthesized(_)
        | ast::Expr::SubqueryResult {
            query_type: ast::SubqueryType::RowValue { .. },
            ..
        } => Typed::RowValue,
        ast::Expr::Collate(..) => unreachable!("without_wrappers looks through COLLATE"),
        ast::Expr::Array { .. } | ast::Expr::Subscript { .. } => {
            unreachable!("Array and Subscript are desugared into function calls by the parser")
        }
    }
}

fn literal_type(literal: &ast::Literal, typer: &ExprTyper) -> Typed {
    match literal {
        ast::Literal::Null => Typed::Null,
        ast::Literal::String(_) => Typed::Untyped,
        ast::Literal::Blob(_) => registered(typer, "bytea"),
        ast::Literal::True | ast::Literal::False => registered(typer, "bool"),
        ast::Literal::Numeric(_) => match literal_default_value(literal) {
            Ok(Value::Numeric(Numeric::Integer(value))) => registered(
                typer,
                if i32::try_from(value).is_ok() {
                    "int4"
                } else {
                    "int8"
                },
            ),
            _ => registered(typer, "numeric"),
        },
        ast::Literal::CurrentDate => registered(typer, "date"),
        ast::Literal::CurrentTimestamp => registered(typer, "timestamptz"),
        ast::Literal::CurrentTime | ast::Literal::Keyword(_) => Typed::Unknown,
    }
}

fn registered(typer: &ExprTyper, name: &str) -> Typed {
    typer
        .registered_type(name)
        .map(Typed::from_core)
        .unwrap_or_else(|| panic!("the schema registers {name}"))
}

fn binary_type(
    lhs: &ast::Expr,
    op: &ast::Operator,
    rhs: &ast::Expr,
    expr: &ast::Expr,
    typer: &ExprTyper,
) -> Typed {
    use ast::Operator;
    match op {
        Operator::Add
        | Operator::Subtract
        | Operator::Multiply
        | Operator::Divide
        | Operator::Modulus => {
            let types = [sub(typer, lhs), sub(typer, rhs)];
            custom_operator_type(expr, &types, typer).unwrap_or_else(|| {
                let [lhs_type, rhs_type] = types;
                arithmetic_type(
                    &sqlite_operand_type(lhs_type),
                    &sqlite_operand_type(rhs_type),
                )
            })
        }
        Operator::BitwiseAnd | Operator::BitwiseOr | Operator::LeftShift | Operator::RightShift => {
            custom_operator_type(expr, &[sub(typer, lhs), sub(typer, rhs)], typer)
                .unwrap_or(Typed::Engine(BuiltinType::Integer))
        }
        Operator::BitwiseNot => Typed::Engine(BuiltinType::Integer),
        Operator::Equals
        | Operator::NotEquals
        | Operator::Less
        | Operator::LessEquals
        | Operator::Greater
        | Operator::GreaterEquals
        | Operator::Is
        | Operator::IsNot
        | Operator::And
        | Operator::Or
        | Operator::ArrayContains
        | Operator::ArrayOverlap => registered(typer, "bool"),
        // `||` joins arrays when either side is an array.
        Operator::Concat => {
            let types = [sub(typer, lhs), sub(typer, rhs)];
            if let Some(ty) = custom_operator_type(expr, &types, typer) {
                return ty;
            }
            let [lhs, rhs] =
                types.map(|ty| Typed::from_core(array_valued_type(ty.into_core(), typer.schema())));
            if lhs.is_array() {
                return lhs;
            }
            if rhs.is_array() {
                return rhs;
            }
            // `||` of two blobs is a blob at runtime (`Value::exec_concat`).
            if matches!(lhs, Typed::Engine(BuiltinType::Blob))
                && matches!(rhs, Typed::Engine(BuiltinType::Blob))
            {
                return rhs;
            }
            Typed::Engine(BuiltinType::Text)
        }
        // `->` gives the JSON text of what it extracts, or NULL (SQLite's
        // json.c registers it with JSON_JSON, "Result is always JSON").
        Operator::ArrowRight => Typed::Engine(BuiltinType::Text),
        // `->>` gives the SQL value it extracts, whose kind varies.
        Operator::ArrowRightShift => Typed::from_core(typer.affinity_type(expr)),
    }
}

/// The type of the operator expression `expr` when a custom type's function runs
/// it: what the function returns. `None` means SQLite's operator runs. An
/// operator that does not exist, such as `date * 2`, has no type: emitting it
/// fails. `types` are the operands' types.
fn custom_operator_type(expr: &ast::Expr, types: &[Typed], typer: &ExprTyper) -> Option<Typed> {
    let core_types: Vec<ExprType> = types.iter().cloned().map(Typed::into_core).collect();
    match typer.operator_call_result(expr, &core_types) {
        Ok(Some(result)) => Some(call_result_type(&result, typer)),
        Ok(None) => None,
        Err(_) => Some(Typed::Unknown),
    }
}

/// The type that every row of `pg_proc` named `name` with `arg_count` arguments
/// returns, when they all return the same registered type.
fn proc_result_type(name: &str, arg_count: usize, typer: &ExprTyper) -> Option<Typed> {
    let mut rows = crate::procs::PROCS
        .iter()
        .filter(|row| row.name.eq_ignore_ascii_case(name))
        .filter(|row| row.variadic_type != 0 || row.arg_types.len() == arg_count);
    let result = rows.next()?.result;
    if rows.any(|row| row.result != result) {
        return None;
    }
    typer
        .registered_type(crate::catalog::pg_type_name(result)?)
        .map(Typed::from_core)
}

fn function_type(name: &ast::Name, args: &[Box<ast::Expr>], typer: &ExprTyper) -> Typed {
    if let Some(ty) = proc_result_type(name.as_str(), args.len(), typer) {
        return ty;
    }
    let Ok(Some(func)) = typer.resolve_function(name.as_str(), args.len()) else {
        return Typed::Engine(BuiltinType::Any);
    };
    match func {
        Func::Scalar(ScalarFunc::Array) => {
            Typed::array(common_type(args.iter().map(|arg| arg.as_ref()), typer), 1)
        }
        Func::Scalar(ScalarFunc::StringToArray) => {
            Typed::array(Typed::Engine(BuiltinType::Text), 1)
        }
        Func::Agg(AggFunc::ArrayAgg) => Typed::array(
            args.first()
                .map_or(Typed::Engine(BuiltinType::Any), |arg| sub(typer, arg)),
            1,
        ),
        Func::Window(WindowFunc::FirstValue | WindowFunc::LastValue | WindowFunc::NthValue) => args
            .first()
            .map_or(Typed::Engine(BuiltinType::Any), |arg| sub(typer, arg)),
        func => result_type(func.result_type(), args, typer),
    }
}

/// The type of a call to a function, from the way its result type follows
/// from its arguments.
fn result_type(result_type: ResultType, args: &[Box<ast::Expr>], typer: &ExprTyper) -> Typed {
    let any = Typed::Engine(BuiltinType::Any);
    // A call with the wrong number of arguments is reported when it is translated.
    let first_argument = || args.first().map(|arg| sub(typer, arg));
    match result_type {
        ResultType::Declared(return_type) => declared_return_type(return_type, args, typer),
        ResultType::FirstArgument => first_argument().unwrap_or(any),
        // PostgreSQL resolves a domain argument as its base type.
        ResultType::Argument(index) => args.get(index).map_or(any, |arg| {
            let ty = sub(typer, arg);
            if typer.in_statement() {
                ty.without_domain(typer.schema())
            } else {
                ty
            }
        }),
        ResultType::OneOfTheArguments => common_type(args.iter().map(|arg| arg.as_ref()), typer),
        ResultType::OneOfTheIifValues => {
            common_type(iif_values(args).map(|arg| arg.as_ref()), typer)
        }
        ResultType::OneOfTheFirstAndThirdArguments => common_type(
            first_and_third_arguments(args).map(|arg| arg.as_ref()),
            typer,
        ),
        ResultType::NumberOfTheFirstArgumentsType => match first_argument() {
            Some(ty) => negated_type(ty),
            None => any,
        },
        ResultType::AbsOfTheFirstArgument => match first_argument() {
            Some(Typed::Engine(BuiltinType::Text | BuiltinType::Blob) | Typed::Untyped) => {
                Typed::Engine(BuiltinType::Real)
            }
            // abs of a custom type has the type of `-x`, so numeric's operators
            // still apply to `n + abs(n)`.
            Some(ty) => negated_type(ty),
            None => any,
        },
        ResultType::RealForARealArgument => {
            let is_real =
                |arg: &ast::Expr| matches!(sub(typer, arg), Typed::Engine(BuiltinType::Real));
            // A text or blob is not an exact number, so it is converted to a real.
            let first_is_not_a_number = matches!(
                first_argument(),
                Some(Typed::Engine(BuiltinType::Text | BuiltinType::Blob))
            );
            if first_is_not_a_number || args.iter().any(|arg| is_real(arg)) {
                Typed::Engine(BuiltinType::Real)
            } else {
                any
            }
        }
        ResultType::TextOrBlobLikeTheFirstArgument => match first_argument() {
            Some(ty @ (Typed::Engine(BuiltinType::Blob) | Typed::Null)) => ty,
            Some(
                Typed::Engine(
                    BuiltinType::Integer
                    | BuiltinType::Boolean
                    | BuiltinType::Real
                    | BuiltinType::Numeric
                    | BuiltinType::Decimal
                    | BuiltinType::Text,
                )
                | Typed::Untyped,
            ) => Typed::Engine(BuiltinType::Text),
            _ => any,
        },
        ResultType::ElementOfTheFirstArgument => match first_argument() {
            Some(Typed::Array {
                element,
                dimensions,
            }) => Typed::array(*element, dimensions - 1),
            _ => any,
        },
        ResultType::Unknown => any,
    }
}

/// The type of a call to a function that declares the type it returns.
fn declared_return_type(
    return_type: ReturnType,
    args: &[Box<ast::Expr>],
    typer: &ExprTyper,
) -> Typed {
    match return_type {
        ReturnType::Integer => Typed::Engine(BuiltinType::Integer),
        ReturnType::Boolean => registered(typer, "bool"),
        ReturnType::Real => Typed::Engine(BuiltinType::Real),
        ReturnType::Text => Typed::Engine(BuiltinType::Text),
        ReturnType::Blob => Typed::Engine(BuiltinType::Blob),
        // A function may name a type created with CREATE TYPE that this
        // schema doesn't have; then nothing is known about its values.
        ReturnType::Custom(type_name) => match typer.schema().get_type_def_unchecked(type_name) {
            Some(type_def) => Typed::Registered {
                type_def: Arc::clone(type_def),
                params: Vec::new(),
            },
            None => Typed::Unknown,
        },
        // An array of the type of the array argument: array_prepend(element,
        // array) and array_cat(array1, array2) take it second when the first
        // is not one.
        ReturnType::Array => args
            .iter()
            .map(|arg| sub(typer, arg))
            .find(Typed::is_array)
            .unwrap_or_else(|| Typed::array(Typed::Engine(BuiltinType::Any), 1)),
    }
}

/// The type of a value that comes from one of several expressions, such as the
/// branches of a CASE or the arguments of COALESCE, under SQLite's rules. The
/// PostgreSQL frontend will choose its own common type through the dialect.
///
/// NULLs don't count. An array wins over anything else, as main has always decoded
/// such a value as an array. Two arrays give an array of the common type of
/// their elements, where elements of unknown type take the other array's
/// element type. Numbers widen as in arithmetic, except that a decimal
/// written in the statement mixed with an integer stays a decimal: both are
/// exact, as in PostgreSQL. String literals count
/// as text. The same custom type with different parameters, such as numeric(10,2)
/// and numeric(5,1), is that type without parameters. A type that computes with
/// exact numbers, such as numeric, mixed with an integer or a decimal is that
/// type without parameters. A custom type mixed with any other type counts as
/// the type it is stored as. Any other mix is `Any`.
fn common_type<'e>(exprs: impl Iterator<Item = &'e ast::Expr>, typer: &ExprTyper) -> Typed {
    let exprs: Vec<&ast::Expr> = exprs.collect();
    if let Some(ty) = typer.chosen_common_type(&exprs) {
        return Typed::from_core(ty);
    }
    common_of_types(
        exprs.into_iter().map(|expr| sub(typer, expr)),
        typer.schema(),
    )
}

fn common_of_types(types: impl Iterator<Item = Typed>, schema: &Schema) -> Typed {
    let mut common: Option<Typed> = None;
    for ty in types {
        common = Some(match (common, ty) {
            (None, ty) | (Some(Typed::Null), ty) => ty,
            (Some(common), Typed::Null) => common,
            (
                Some(Typed::Array {
                    element: a,
                    dimensions: a_dimensions,
                }),
                Typed::Array {
                    element: b,
                    dimensions: b_dimensions,
                },
            ) => Typed::array(
                common_element_type(*a, *b, schema),
                a_dimensions.max(b_dimensions),
            ),
            (Some(common @ Typed::Array { .. }), _) => common,
            (_, ty @ Typed::Array { .. }) => ty,
            (Some(common), ty) => common_scalar_type(common, ty, schema),
        });
    }
    common.unwrap_or(Typed::Null)
}

fn common_element_type(a: Typed, b: Typed, schema: &Schema) -> Typed {
    match (a, b) {
        (a, b) if a.is_unknown_element() => b,
        (a, b) if b.is_unknown_element() => a,
        (a, b) => common_scalar_type(a, b, schema),
    }
}

fn common_scalar_type(a: Typed, b: Typed, schema: &Schema) -> Typed {
    use BuiltinType::{Decimal, Integer, Numeric, Real, Text};
    match (a, b) {
        (Typed::Unknown | Typed::RowValue, _) | (_, Typed::Unknown | Typed::RowValue) => {
            Typed::Unknown
        }
        (Typed::NotKnownYet, _) | (_, Typed::NotKnownYet) => Typed::NotKnownYet,
        (Typed::Untyped, Typed::Untyped) => Typed::Untyped,
        (Typed::Untyped | Typed::Engine(Text), Typed::Untyped | Typed::Engine(Text)) => {
            Typed::Engine(Text)
        }
        (Typed::Engine(a), Typed::Engine(b)) if a == b => Typed::Engine(a),
        // The result of a comparison mixed with a value of the schema's type
        // for conditions is a value of that type: `coalesce(a < b, flag)`.
        (Typed::Engine(BuiltinType::Boolean), conditions @ Typed::Registered { .. })
        | (conditions @ Typed::Registered { .. }, Typed::Engine(BuiltinType::Boolean))
            if matches!(&conditions, Typed::Registered { type_def, .. } if type_def.is_type_of_conditions) =>
        {
            conditions
        }
        // Mixed with another type it is an integer, as it is to SQLite:
        // `CASE WHEN c THEN a < b ELSE 5 END`.
        (Typed::Engine(BuiltinType::Boolean), other)
        | (other, Typed::Engine(BuiltinType::Boolean)) => {
            common_scalar_type(Typed::Engine(Integer), other, schema)
        }
        (Typed::Engine(Decimal), Typed::Engine(Integer))
        | (Typed::Engine(Integer), Typed::Engine(Decimal)) => Typed::Engine(Decimal),
        (
            a @ Typed::Engine(Integer | Real | Decimal | Numeric),
            b @ Typed::Engine(Integer | Real | Decimal | Numeric),
        ) => arithmetic_type(&sqlite_operand_type(a), &sqlite_operand_type(b)),
        (
            Typed::Registered {
                type_def,
                params: a_params,
            },
            Typed::Registered {
                type_def: b_type_def,
                params: b_params,
            },
        ) if same_type_def(&type_def, &b_type_def) => Typed::Registered {
            type_def,
            params: if a_params == b_params {
                a_params
            } else {
                Vec::new()
            },
        },
        // A string literal is a value of the custom type it is mixed with, as in
        // PostgreSQL: coalesce(date_column, '2024-01-01') is a date.
        (custom @ Typed::Registered { .. }, Typed::Untyped)
        | (Typed::Untyped, custom @ Typed::Registered { .. }) => custom,
        // As in PostgreSQL, a domain mixed with any other type is a value of the
        // type it is based on: with `CREATE DOMAIN money AS numeric`,
        // coalesce(money_column, 2) is a numeric.
        (a, b) if a.is_domain() || b.is_domain() => {
            common_scalar_type(a.without_domain(schema), b.without_domain(schema), schema)
        }
        // A number mixed with a type that computes with exact numbers is a value
        // of that type without parameters: coalesce(numeric_column, 0) is a
        // numeric, and in `SELECT n FROM t UNION SELECT 10` and `SELECT n FROM t
        // UNION SELECT real_column` the column compares in numeric order. Its
        // stored form, a blob, would not compare with the other SELECT's numbers.
        (Typed::Registered { type_def, .. }, Typed::Engine(Integer | Decimal | Real | Numeric))
        | (Typed::Engine(Integer | Decimal | Real | Numeric), Typed::Registered { type_def, .. })
            if type_def.computes_with_exact_numbers() =>
        {
            Typed::Registered {
                type_def,
                params: Vec::new(),
            }
        }
        // Mixed with anything else, a custom type that does not compute with
        // exact numbers is a value of the kind its type reads as:
        // coalesce(smallint_column, 0) is an integer, and
        // coalesce(numeric_column, bigint_column) is a numeric.
        (a, b) if lacks_exact_numbers(&a) || lacks_exact_numbers(&b) => common_scalar_type(
            stored_type_unless_exact_numbers(a),
            stored_type_unless_exact_numbers(b),
            schema,
        ),
        // Two different types that compute with exact numbers.
        (Typed::Registered { type_def, .. }, other)
        | (other, Typed::Registered { type_def, .. }) => {
            common_scalar_type(stored_type(&type_def), other, schema)
        }
        _ => Typed::Engine(BuiltinType::Any),
    }
}

/// The type of `-x` and `abs(x)`. Negating a decimal written in the statement
/// gives a decimal, as `-0.5` is one.
fn negated_type(ty: Typed) -> Typed {
    match ty {
        Typed::Engine(BuiltinType::Decimal) => ty,
        Typed::Engine(_)
        | Typed::Registered { .. }
        | Typed::Array { .. }
        | Typed::Untyped
        | Typed::Null
        | Typed::Unknown
        | Typed::NotKnownYet
        | Typed::RowValue => arithmetic_type(
            &Typed::Engine(BuiltinType::Integer),
            &sqlite_operand_type(ty),
        ),
    }
}

/// The type a function returns. Unlike a CAST target, a custom type needs no
/// arguments: `numeric_add` returns a numeric of any precision and scale.
fn call_result_type(type_name: &ast::Type, typer: &ExprTyper) -> Typed {
    match typer.schema().get_type_def_unchecked(&type_name.name) {
        Some(type_def) => Typed::Registered {
            type_def: Arc::clone(type_def),
            params: Vec::new(),
        },
        None => Typed::from_core(cast_type(type_name, typer.schema())),
    }
}

/// The result of SQLite's arithmetic: `INTEGER + INTEGER` is an integer, an
/// integer or real mixed with a real is a real, and any other mix of built-in
/// values is some number. With an array, a row value or an unknown value on
/// either side the result is unknown. Otherwise, with a value whose type is
/// not known yet on either side, the result's type is not known yet either.
fn arithmetic_type(lhs: &Typed, rhs: &Typed) -> Typed {
    use BuiltinType::{Integer, Numeric, Real};
    let is_custom_or_decimal = |ty: &Typed| {
        matches!(
            ty,
            Typed::Registered { .. } | Typed::Engine(BuiltinType::Decimal)
        )
    };
    assert!(
        !is_custom_or_decimal(lhs) && !is_custom_or_decimal(rhs),
        "operands of SQLite arithmetic must be typed as SQLite sees them first"
    );
    let has_no_number_type =
        |ty: &Typed| matches!(ty, Typed::Array { .. } | Typed::RowValue | Typed::Unknown);
    if has_no_number_type(lhs) || has_no_number_type(rhs) {
        return Typed::Unknown;
    }
    if matches!(lhs, Typed::NotKnownYet) || matches!(rhs, Typed::NotKnownYet) {
        return Typed::NotKnownYet;
    }
    Typed::Engine(match (lhs, rhs) {
        (Typed::Engine(Integer), Typed::Engine(Integer)) => Integer,
        (Typed::Engine(Integer | Real), Typed::Engine(Integer | Real)) => Real,
        _ => Numeric,
    })
}

/// The type an operand has for SQLite's own arithmetic. A custom value that no
/// function of its type runs goes to SQLite's operator as the kind of value its
/// type stores: `smallint * 2` is an integer. A decimal written in the
/// statement is a REAL to SQLite.
fn sqlite_operand_type(ty: Typed) -> Typed {
    operand_type(ty, stored_type)
}

/// The type an operand has for SQLite's own arithmetic, where `custom_type`
/// gives the type of a custom value.
fn operand_type(ty: Typed, custom_type: impl FnOnce(&TypeDef) -> Typed) -> Typed {
    match &ty {
        Typed::Registered { type_def, .. } => custom_type(type_def),
        Typed::Engine(BuiltinType::Decimal) => Typed::Engine(BuiltinType::Real),
        Typed::Engine(BuiltinType::Boolean) => Typed::Engine(BuiltinType::Integer),
        Typed::Engine(_)
        | Typed::Array { .. }
        | Typed::Untyped
        | Typed::Null
        | Typed::Unknown
        | Typed::NotKnownYet
        | Typed::RowValue => ty,
    }
}

fn stored_type_unless_exact_numbers(ty: Typed) -> Typed {
    match &ty {
        Typed::Registered { type_def, .. } if lacks_exact_numbers(&ty) => stored_type(type_def),
        Typed::Registered { .. }
        | Typed::Engine(_)
        | Typed::Array { .. }
        | Typed::Untyped
        | Typed::Null
        | Typed::Unknown
        | Typed::NotKnownYet
        | Typed::RowValue => ty,
    }
}

fn lacks_exact_numbers(ty: &Typed) -> bool {
    matches!(ty, Typed::Registered { type_def, .. } if !type_def.computes_with_exact_numbers())
}

/// The built-in type of the values a custom type stores.
fn stored_type(type_def: &TypeDef) -> Typed {
    Typed::Engine(type_def.stored_type())
}
