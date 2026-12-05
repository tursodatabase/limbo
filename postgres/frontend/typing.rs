//! The type of an expression, in the PostgreSQL frontend.

use turso_core::ast;
use turso_core::dialect::{
    array_valued_type, cast_type, field_type, first_and_third_arguments, iif_values, is_domain,
    literal_default_value, same_type_def, without_domain, BuiltinType, ExprType, ExprTyper,
};
use turso_core::function::{AggFunc, Func, ResultType, ReturnType, ScalarFunc, WindowFunc};
use turso_core::schema::TypeDef;
use turso_core::sync::Arc;
use turso_core::{Numeric, Value};

/// The type of `expr`. `expr` has no parentheses, unary plus or COLLATE around it.
pub fn type_of(expr: &ast::Expr, typer: &ExprTyper) -> ExprType {
    type_of_expression(expr, typer).into_core()
}

/// The type of an expression in this module. It has no variant for the types
/// of the engine, so no rule here can return one.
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
            Typed::Null | Typed::Unknown | Typed::NotKnownYet | Typed::RowValue
        ) || self.is_pseudo()
    }

    /// Whether the type is a pseudo-type, which a value has while nothing gives
    /// it a type, such as a parameter.
    fn is_pseudo(&self) -> bool {
        matches!(self, Typed::Registered { type_def, .. } if type_def.is_pseudo)
    }

    fn is_domain(&self) -> bool {
        is_domain(&self.clone().into_core())
    }

    fn without_domain(self, typer: &ExprTyper) -> Typed {
        Typed::from_core(without_domain(self.into_core(), typer.schema()), typer)
    }

    /// The type that core gives a value, as this module sees it. This is the
    /// one place that reads an engine type. It becomes the registered type
    /// that PostgreSQL gives the same values: an engine integer is int4, the
    /// integer that the engine described before, and a value of any kind, such
    /// as a parameter, is unknown.
    ///
    /// FIXME(registered-types): A column that a table declares with a SQLite
    /// type, a column of a table function, and a cast to a name that is not
    /// registered still give an engine type here. That loses int2, int8 and
    /// every other type that shares a storage. Once every column and every
    /// cast target has a registered type, an engine type here is an error.
    fn from_core(ty: ExprType, typer: &ExprTyper) -> Typed {
        match ty {
            ExprType::Custom { type_def, params } => Typed::Registered { type_def, params },
            ExprType::Array {
                element,
                dimensions,
            } => Typed::array(Typed::from_core(*element, typer), dimensions),
            ExprType::Builtin(builtin) => match builtin {
                BuiltinType::Integer => registered(typer, "int4"),
                BuiltinType::Boolean => registered(typer, "bool"),
                BuiltinType::Real => registered(typer, "float8"),
                BuiltinType::Decimal => registered(typer, "numeric"),
                BuiltinType::Text => registered(typer, "text"),
                BuiltinType::Blob => registered(typer, "bytea"),
                BuiltinType::Numeric => Typed::Unknown,
                BuiltinType::Any => registered(typer, "unknown"),
            },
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
    Typed::from_core(typer.type_of(expr), typer)
}

fn type_of_expression(expr: &ast::Expr, typer: &ExprTyper) -> Typed {
    match expr {
        ast::Expr::Literal(literal) => literal_type(literal, typer),
        // FIXME(registered-types): A column of a table that this statement does not
        // list, such as a column that a subquery reads while a clause of the outer
        // statement is checked, has no type in `ExprTyper`, and the affinity of its
        // declared type gives an engine type, which `Typed::from_core` replaces by
        // the registered type of the same storage. That loses int2, int8 and every
        // other type that shares a storage. The type of a column found by its
        // table id, in any statement, replaces this, and a column with no type is
        // an error.
        ast::Expr::Column { table, column, .. } => Typed::from_core(
            typer
                .column_reference_type(*table, *column)
                .unwrap_or_else(|| typer.affinity_type(expr)),
            typer,
        ),
        ast::Expr::RowId { .. } => registered(typer, "int8"),
        ast::Expr::Register { .. } | ast::Expr::Parameter(_) => Typed::from_core(
            match typer.column_custom_type(expr) {
                Some(ty) => ty,
                None => typer
                    .register_column_type(expr)
                    .unwrap_or_else(|| typer.affinity_type(expr)),
            },
            typer,
        ),
        ast::Expr::Cast {
            type_name: Some(type_name),
            ..
        } => Typed::from_core(cast_type(type_name, typer.schema()), typer),
        ast::Expr::Unary(op, inner) => match op {
            ast::UnaryOperator::Not => registered(typer, "bool"),
            ast::UnaryOperator::BitwiseNot | ast::UnaryOperator::Negative => {
                let inner_type = sub(typer, inner);
                custom_operator_type(expr, core::slice::from_ref(&inner_type), typer)
                    .unwrap_or(Typed::Unknown)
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
            .map_or(Typed::Unknown, |ty| Typed::from_core(ty, typer)),
        // FULL JOIN ... USING (d): the value of `d` from whichever side has one.
        ast::Expr::MergedColumn(columns) => common_type(columns.iter().map(|c| c.as_ref()), typer),
        ast::Expr::FieldAccess {
            base,
            resolved: resolution,
            ..
        } => Typed::from_core(
            field_type(&sub(typer, base).into_core(), resolution, typer.schema()),
            typer,
        ),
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
        ast::Expr::FunctionCallStar { name, .. } => {
            proc_result_type(name.as_str(), 0, typer).unwrap_or(Typed::Unknown)
        }
        // `CAST(x AS)`, a SQLite cast with no type name.
        ast::Expr::Cast {
            type_name: None, ..
        } => Typed::Unknown,
        ast::Expr::Id(name) | ast::Expr::Name(name) => {
            Typed::from_core(typer.name_type(name.as_str()), typer)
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
        .map(|ty| Typed::from_core(ty, typer))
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
        | Operator::Modulus
        | Operator::BitwiseAnd
        | Operator::BitwiseOr
        | Operator::LeftShift
        | Operator::RightShift
        | Operator::ArrowRight
        | Operator::ArrowRightShift => {
            let types = [sub(typer, lhs), sub(typer, rhs)];
            custom_operator_type(expr, &types, typer).unwrap_or(Typed::Unknown)
        }
        Operator::BitwiseNot => Typed::Unknown,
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
            let [lhs, rhs] = types.map(|ty| {
                Typed::from_core(array_valued_type(ty.into_core(), typer.schema()), typer)
            });
            if lhs.is_array() {
                return lhs;
            }
            if rhs.is_array() {
                return rhs;
            }
            registered(typer, "text")
        }
    }
}

/// The type of the operator expression `expr` when the dialect or a custom
/// type's function runs it: what the operator gives. `None` means that nothing
/// chose the operator. An operator that does not exist, such as `date * 2`,
/// has no type: emitting it fails. `types` are the operands' types.
fn custom_operator_type(expr: &ast::Expr, types: &[Typed], typer: &ExprTyper) -> Option<Typed> {
    let core_types: Vec<ExprType> = types.iter().cloned().map(Typed::into_core).collect();
    let result = match typer.operator_call_result(expr, &core_types) {
        Ok(Some(result)) => Ok(Some(result)),
        Ok(None) => typer.chosen_operator_result(expr, &core_types),
        Err(error) => Err(error),
    };
    match result {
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
        .map(|ty| Typed::from_core(ty, typer))
}

fn function_type(name: &ast::Name, args: &[Box<ast::Expr>], typer: &ExprTyper) -> Typed {
    if let Some(ty) = proc_result_type(name.as_str(), args.len(), typer) {
        return ty;
    }
    let Ok(Some(func)) = typer.resolve_function(name.as_str(), args.len()) else {
        return Typed::Unknown;
    };
    match func {
        Func::Scalar(ScalarFunc::Array) => {
            Typed::array(common_type(args.iter().map(|arg| arg.as_ref()), typer), 1)
        }
        Func::Scalar(ScalarFunc::StringToArray) => Typed::array(registered(typer, "text"), 1),
        Func::Agg(AggFunc::ArrayAgg) => Typed::array(
            args.first().map_or(Typed::Unknown, |arg| sub(typer, arg)),
            1,
        ),
        Func::Window(WindowFunc::FirstValue | WindowFunc::LastValue | WindowFunc::NthValue) => {
            args.first().map_or(Typed::Unknown, |arg| sub(typer, arg))
        }
        func => result_type(func.result_type(), args, typer),
    }
}

/// The type of a call to a function, from the way its result type follows
/// from its arguments.
fn result_type(result_type: ResultType, args: &[Box<ast::Expr>], typer: &ExprTyper) -> Typed {
    let any = Typed::Unknown;
    // A call with the wrong number of arguments is reported when it is translated.
    let first_argument = || args.first().map(|arg| sub(typer, arg));
    match result_type {
        ResultType::Declared(return_type) => declared_return_type(return_type, args, typer),
        ResultType::FirstArgument => first_argument().unwrap_or(any),
        // PostgreSQL resolves a domain argument as its base type.
        ResultType::Argument(index) => args.get(index).map_or(any, |arg| {
            let ty = sub(typer, arg);
            if typer.in_statement() {
                ty.without_domain(typer)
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
            Some(Typed::Untyped) => registered(typer, "float8"),
            // abs of a custom type has the type of `-x`, so numeric's operators
            // still apply to `n + abs(n)`.
            Some(ty) => negated_type(ty),
            None => any,
        },
        ResultType::RealForARealArgument => {
            let is_real = |arg: &ast::Expr| match sub(typer, arg) {
                Typed::Registered { type_def, .. } => {
                    matches!(type_def.name.as_str(), "float4" | "float8")
                }
                _ => false,
            };
            if args.iter().any(|arg| is_real(arg)) {
                registered(typer, "float8")
            } else {
                any
            }
        }
        ResultType::TextOrBlobLikeTheFirstArgument => match first_argument() {
            Some(Typed::Null) => Typed::Null,
            Some(Typed::Untyped) => registered(typer, "text"),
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
        ReturnType::Integer => registered(typer, "int4"),
        ReturnType::Boolean => registered(typer, "bool"),
        ReturnType::Real => registered(typer, "float8"),
        ReturnType::Text => registered(typer, "text"),
        ReturnType::Blob => registered(typer, "bytea"),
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
            .unwrap_or_else(|| Typed::array(Typed::Unknown, 1)),
    }
}

/// The type of a value that comes from one of several expressions, such as the
/// branches of a CASE or the arguments of COALESCE. The dialect chooses the
/// type when the inputs have different types. When it chooses none, they have
/// one type.
fn common_type<'e>(exprs: impl Iterator<Item = &'e ast::Expr>, typer: &ExprTyper) -> Typed {
    let exprs: Vec<&ast::Expr> = exprs.collect();
    if let Some(ty) = typer.chosen_common_type(&exprs) {
        return Typed::from_core(ty, typer);
    }
    same_type(exprs.into_iter().map(|expr| sub(typer, expr)), typer)
}

/// The type that inputs of one type have. NULLs do not count. An array wins
/// over anything else, and two arrays give an array of the type of their
/// elements. A string literal is a value of the type it is next to. Inputs of
/// different types have no type.
fn same_type(types: impl Iterator<Item = Typed>, typer: &ExprTyper) -> Typed {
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
                same_element_type(*a, *b, typer),
                a_dimensions.max(b_dimensions),
            ),
            (Some(common @ Typed::Array { .. }), _) => common,
            (_, ty @ Typed::Array { .. }) => ty,
            (Some(common), ty) => same_scalar_type(common, ty, typer),
        });
    }
    common.unwrap_or(Typed::Null)
}

fn same_element_type(a: Typed, b: Typed, typer: &ExprTyper) -> Typed {
    match (a, b) {
        (a, b) if a.is_unknown_element() => b,
        (a, b) if b.is_unknown_element() => a,
        (a, b) => same_scalar_type(a, b, typer),
    }
}

fn same_scalar_type(a: Typed, b: Typed, typer: &ExprTyper) -> Typed {
    match (a, b) {
        (Typed::Unknown | Typed::RowValue, _) | (_, Typed::Unknown | Typed::RowValue) => {
            Typed::Unknown
        }
        (Typed::NotKnownYet, _) | (_, Typed::NotKnownYet) => Typed::NotKnownYet,
        (Typed::Untyped, Typed::Untyped) => Typed::Untyped,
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
        (custom @ Typed::Registered { .. }, Typed::Untyped)
        | (Typed::Untyped, custom @ Typed::Registered { .. }) => custom,
        (known, pseudo) | (pseudo, known) if pseudo.is_pseudo() => known,
        (a, b) if a.is_domain() || b.is_domain() => {
            same_scalar_type(a.without_domain(typer), b.without_domain(typer), typer)
        }
        _ => Typed::Unknown,
    }
}

/// The type of `-x` and `abs(x)`: the type of `x`.
fn negated_type(ty: Typed) -> Typed {
    match ty {
        Typed::Registered { .. } | Typed::NotKnownYet => ty,
        Typed::Array { .. } | Typed::Untyped | Typed::Null | Typed::Unknown | Typed::RowValue => {
            Typed::Unknown
        }
    }
}

/// The type a function returns. Unlike a CAST target, a custom type needs no
/// arguments: `numeric_add` returns a numeric of any precision and scale.
fn call_result_type(type_name: &ast::Type, typer: &ExprTyper) -> Typed {
    match typer.schema().get_type_def_unchecked(&type_name.name) {
        Some(type_def) => Typed::array(
            Typed::Registered {
                type_def: Arc::clone(type_def),
                params: Vec::new(),
            },
            type_name.array_dimensions,
        ),
        None => Typed::Unknown,
    }
}
