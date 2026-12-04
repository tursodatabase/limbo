//! Types other than the storage types of SQLite (INTEGER, REAL, TEXT, BLOB).
//!
//! [`Type`] says what a type takes, stores and reads back. A type is written
//! in Rust, as the built-in types are (see `builtin.rs`), or in SQL with
//! CREATE TYPE, which is [`UserType`]. The schema keeps a
//! [`TypeDef`](crate::schema::TypeDef) for each registered type.

use super::{EnumValue, StorageClass};
use crate::ast;
use crate::schema::{OperatorSignature, RangeOffsets};
use crate::type_ordering::TypeOrdering;
use crate::{Connection, Result, Value};
use std::fmt::Debug;
use std::sync::Arc;

/// A Rust function that converts `value`, which is never NULL. `params` are
/// the values written after the type name, such as 10 and 2 in
/// `numeric(10, 2)`, with NULL for one that is left out. Only a COERCE gets
/// them. An ENCODE and a DECODE get none.
pub type ConversionFn = fn(value: &Value, params: &[Value]) -> Result<Value>;

/// A Rust function that reads `text` as a value of a type. `connection` is
/// the connection that reads the text, for a type whose text names an object
/// of the database, such as a relation. It is `None` where the caller has no
/// connection, and then only a type that does not look at the database reads
/// the text.
pub type TextInput = fn(connection: Option<&Arc<Connection>>, text: &str) -> Result<Value>;

/// A Rust function that writes `value`, a value of a type as it is read, as
/// the text of that type.
pub type TextOutputFn = fn(value: &Value) -> Result<String>;

type TextOutputClosure = dyn Fn(&Value) -> Result<String> + Send + Sync;

/// How a type writes a value as text: its OUTPUT. It can hold data, such as
/// the labels of an enum type.
#[derive(Clone)]
pub struct TextOutput(Arc<TextOutputClosure>);

impl TextOutput {
    /// An OUTPUT that a Rust function gives.
    pub fn from_fn(output: TextOutputFn) -> Self {
        Self(Arc::new(output))
    }

    /// An OUTPUT that a closure gives.
    pub fn new(output: impl Fn(&Value) -> Result<String> + Send + Sync + 'static) -> Self {
        Self(Arc::new(output))
    }

    /// The text of `value`, which is not NULL.
    pub fn write(&self, value: &Value) -> Result<String> {
        (self.0)(value)
    }
}

impl Debug for TextOutput {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("TextOutput")
    }
}

impl PartialEq for TextOutput {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for TextOutput {}

/// A Rust function that gives the element of `text` at `subscript`, or None
/// when the type has no element there.
pub type Subscript = fn(text: &str, subscript: i64) -> Option<String>;

/// How a type converts a value when it stores the value or reads it back.
#[derive(Debug, Clone)]
pub enum Conversion {
    /// The value stays as it is. `ENCODE value` and `DECODE value` say this in
    /// CREATE TYPE.
    Unchanged,
    /// A Rust function converts the value. NULL is not converted.
    Function(ConversionFn),
    /// A SQL expression gives the converted value. It reads the value as
    /// `value`. The translator compiles it into each statement that uses the
    /// type.
    Expr(Box<ast::Expr>),
}

impl Conversion {
    /// Whether the converted value is always the value itself.
    pub fn keeps_value(&self) -> bool {
        match self {
            Conversion::Unchanged => true,
            Conversion::Function(_) => false,
            Conversion::Expr(expr) => {
                matches!(&**expr, ast::Expr::Id(name) if name.as_str().eq_ignore_ascii_case("value"))
            }
        }
    }

    /// The SQL expression, when the conversion is written in SQL.
    pub fn expr(&self) -> Option<&ast::Expr> {
        match self {
            Conversion::Expr(expr) => Some(expr),
            Conversion::Unchanged | Conversion::Function(_) => None,
        }
    }
}

/// The conversion as the type listing of `PRAGMA list_types` shows it: the
/// SQL expression, or `built-in` for a Rust function, which has no SQL text.
impl std::fmt::Display for Conversion {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Conversion::Unchanged => f.write_str("value"),
            Conversion::Function(_) => f.write_str("built-in"),
            Conversion::Expr(expr) => write!(f, "{expr}"),
        }
    }
}

/// The form of a value of a type that expressions compute with.
///
/// FIXME(representation): `Decoded` is temporary. Computing with a decoded
/// value is a mistake: it makes an expression work on the form that is shown
/// to the user, and it makes an operator convert the value again. The goal is
/// that every type is `Encoded`, with INPUT and OUTPUT at the edges, and then
/// that this enum, DECODE and the `Decoded` code paths are deleted. A type
/// is `Decoded` only until its callers can read the stored value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Representation {
    /// The value DECODE gives. Reading a column runs DECODE.
    #[default]
    Decoded,
    /// The stored value. The type has no DECODE, and its OUTPUT writes the
    /// stored value where a value is shown.
    Encoded,
}

/// What a type takes, stores and reads back.
///
/// A column of the type stores a value in three steps. ENCODE turns the value
/// that was written into the form the type stores. The stored form is then
/// converted to the BASE as a STRICT column of the BASE converts it. COERCE
/// checks or adjusts the stored form with the parameters of the column, such
/// as the 10 and 2 of `numeric(10, 2)`. Reading a column runs DECODE on the
/// stored form.
///
/// The schema reads a `Type` once, when the type is registered.
pub trait Type: Debug + Send + Sync {
    /// The name of the type, in lowercase.
    fn name(&self) -> &str;

    /// Other names of the type, such as `bool` for `boolean`.
    fn aliases(&self) -> &[&str] {
        &[]
    }

    /// The parameters of the type, in the order CREATE TYPE writes them:
    /// `value` with the type of the values the type takes, then the
    /// parameters a column gives after the type name.
    fn params(&self) -> Vec<ast::TypeParam>;

    /// The SQLite type that holds the stored form: integer, real, text or
    /// blob.
    fn base(&self) -> &str;

    /// INPUT: reads text as a value that a column of the type takes, as the
    /// input function of a PostgreSQL type does (`typinput` in pg_type). A
    /// dialect calls it where its rules read text as the type: for a string
    /// literal, for a parameter with no type and for a cast from text. Core
    /// does not call it.
    ///
    /// FIXME(pg-catalog): Only a type written in Rust has an INPUT. PostgreSQL's CREATE TYPE names the input function of a new type (`CREATE TYPE name (INPUT = function, OUTPUT = function, ...)`). When the PostgreSQL frontend supports that statement, the function it names is the INPUT of the type it creates: [UserType] gets an INPUT that calls it, and the frontend's lookup of the INPUT of a type (`typinput` of its pg_type row) finds it as it finds the INPUT of a built-in type. Do not add another way to read the text of a type.
    fn input(&self) -> Option<TextInput> {
        None
    }

    /// OUTPUT: writes a value of the type as text, as the output function of a
    /// PostgreSQL type does (`typoutput` in pg_type). A dialect calls it where
    /// its rules write a value as the type, such as an element of an array.
    ///
    /// FIXME(pg-catalog): Only a type written in Rust has an OUTPUT. PostgreSQL's CREATE TYPE names the output function of a new type (`CREATE TYPE name (INPUT = function, OUTPUT = function, ...)`). When the PostgreSQL frontend supports that statement, the function it names is the OUTPUT of the type it creates, as for INPUT. Do not add another way to write the text of a type.
    fn output(&self) -> Option<TextOutput> {
        None
    }

    /// The subscripts of the type, as `typsubscript` in pg_type names them:
    /// gives the element of a value that `value[subscript]` reaches. A value
    /// of a type without one gives NULL for a subscript, as a value that is
    /// not an array does.
    fn subscript(&self) -> Option<Subscript> {
        None
    }

    /// ENCODE: turns a value that is written into the stored form.
    fn encode(&self) -> Option<Conversion> {
        None
    }

    /// COERCE: checks or adjusts the stored form with the parameters of the
    /// column.
    fn coerce(&self) -> Option<Conversion> {
        None
    }

    /// DECODE: turns the stored form into the value that is read.
    fn decode(&self) -> Option<Conversion> {
        None
    }

    /// The form of a value of the type that expressions compute with.
    fn representation(&self) -> Representation {
        Representation::Decoded
    }

    /// Turns a value that a CAST to the type takes into a value that a
    /// column of the type takes. The CAST then stores the result as a column
    /// does, with ENCODE and COERCE. Without one, a CAST takes the values
    /// that a column takes.
    fn cast(&self) -> Option<Conversion> {
        None
    }

    /// Whether a comparison and the other conditions (`NOT`, `AND`, `OR`,
    /// `IN`, `BETWEEN`, `IS NULL`, `LIKE`, `EXISTS`) give a value of this
    /// type. Their value is the integer 1 or 0 or NULL, so the type must
    /// store and read these as they are. Without such a type in the schema a
    /// condition is an integer, as in SQLite. A schema has at most one.
    fn is_type_of_conditions(&self) -> bool {
        false
    }

    /// The value of a column of the type that has no DEFAULT of its own.
    fn default(&self) -> Option<Box<ast::Expr>> {
        None
    }

    /// The operators that CREATE TYPE declares with OPERATOR.
    fn operators(&self) -> Vec<ast::TypeOperator> {
        Vec::new()
    }

    /// Whether values of the type take a COLLATE.
    fn accepts_collate(&self) -> bool {
        false
    }

    /// The offsets a RANGE frame over values of the type may have.
    fn range_offsets(&self) -> RangeOffsets {
        RangeOffsets::None
    }

    /// Whether the stored form sorts in the same order as the values.
    fn stored_form_sorts_in_value_order(&self) -> bool {
        false
    }

    /// FIXME(pg-catalog): This hand-codes the pg_cast entries from jsonb to boolean, smallint, integer, bigint, real, double precision and numeric. A lookup in a pg_cast table replaces this.
    /// Whether values of the type may be cast to number and boolean types, as
    /// PostgreSQL casts jsonb to the integer types, real, double precision,
    /// numeric and boolean.
    fn casts_to_numbers_and_booleans(&self) -> bool {
        false
    }

    /// Whether a column or a CAST may name the type without its parameters,
    /// as PostgreSQL's `numeric`, which then has no limits. When it may not,
    /// the bare name is SQLite's own type, as in `CAST(x AS NUMERIC)`.
    fn params_optional(&self) -> bool {
        false
    }

    /// Whether a PRIMARY KEY of one column of the type is the rowid of its
    /// table, as `INTEGER PRIMARY KEY` is. Such a type has BASE integer and
    /// no ENCODE or DECODE, so the rowid is the value.
    fn can_be_rowid_alias(&self) -> bool {
        false
    }

    /// The type of the elements, when values of the type are arrays.
    fn array_element(&self) -> Option<&str> {
        None
    }

    /// How values of the type compare, when the stored forms do not compare
    /// in the order of the values.
    fn ordering(&self) -> Option<TypeOrdering> {
        None
    }

    /// The labels of an enum type, in the order the type sorts them, each
    /// with the integer a column stores for it.
    fn enum_values(&self) -> Option<Vec<EnumValue>> {
        None
    }

    /// The identity of an enum type, which stays the same when its labels
    /// change.
    fn enum_identity(&self) -> Option<u64> {
        None
    }

    /// The kind of value DECODE gives. A type whose DECODE is a Rust function
    /// has to say it. Without one, a built-in type reads as the kind it
    /// stores, and the kind of a [`UserType`] is worked out from its DECODE.
    fn reads_as(&self) -> Option<StorageClass> {
        None
    }

    /// How operators such as `+` and `-x` run on values of the type.
    fn operator_signatures(&self) -> Vec<OperatorSignature> {
        Vec::new()
    }
}

/// A type that a CREATE TYPE statement defines. Its ENCODE, COERCE and DECODE
/// are the SQL expressions of the statement.
#[derive(Debug, Clone)]
pub struct UserType {
    pub name: String,
    pub params: Vec<ast::TypeParam>,
    pub base: String,
    pub encode: Option<Box<ast::Expr>>,
    pub coerce: Option<Box<ast::Expr>>,
    pub decode: Option<Box<ast::Expr>>,
    pub operators: Vec<ast::TypeOperator>,
    pub default: Option<Box<ast::Expr>>,
    pub ordering: Option<TypeOrdering>,
    pub enum_values: Option<Vec<EnumValue>>,
    pub enum_identity: Option<u64>,
}

impl UserType {
    /// The type that `CREATE TYPE name AS ENUM` defines: a column stores the
    /// id of a label, reads the label back and sorts by the order of `values`.
    /// `identity` tells the type from every other enum type and stays the same
    /// when its labels change.
    pub fn enumeration(
        name: &str,
        identity: u64,
        enum_ranks: &crate::type_ordering::EnumRanks,
        source: crate::type_ordering::RankSource,
        values: Vec<EnumValue>,
    ) -> Result<Self> {
        let ordering = enum_ranks.order(identity, &values, source)?;
        Ok(Self {
            name: name.to_string(),
            params: vec![ast::TypeParam {
                name: "value".to_string(),
                ty: Some("any".to_string()),
            }],
            base: "integer".to_string(),
            encode: Some(Box::new(super::enum_type::enum_encode(
                &crate::util::dequote(name),
                &values,
            ))),
            coerce: None,
            decode: None,
            operators: Vec::new(),
            default: None,
            ordering: Some(ordering),
            enum_values: Some(values),
            enum_identity: Some(identity),
        })
    }
}

impl Type for UserType {
    fn name(&self) -> &str {
        &self.name
    }

    fn params(&self) -> Vec<ast::TypeParam> {
        self.params.clone()
    }

    fn base(&self) -> &str {
        &self.base
    }

    fn encode(&self) -> Option<Conversion> {
        self.encode.clone().map(Conversion::Expr)
    }

    fn coerce(&self) -> Option<Conversion> {
        self.coerce.clone().map(Conversion::Expr)
    }

    fn decode(&self) -> Option<Conversion> {
        self.decode.clone().map(Conversion::Expr)
    }

    fn default(&self) -> Option<Box<ast::Expr>> {
        self.default.clone()
    }

    fn operators(&self) -> Vec<ast::TypeOperator> {
        self.operators.clone()
    }

    fn ordering(&self) -> Option<TypeOrdering> {
        self.ordering.clone()
    }

    fn enum_values(&self) -> Option<Vec<EnumValue>> {
        self.enum_values.clone()
    }

    fn enum_identity(&self) -> Option<u64> {
        self.enum_identity
    }

    fn output(&self) -> Option<TextOutput> {
        self.enum_values
            .as_deref()
            .map(super::enum_type::enum_output)
    }

    fn representation(&self) -> Representation {
        if self.enum_values.is_some() {
            Representation::Encoded
        } else {
            Representation::Decoded
        }
    }

    /// A user type takes a COLLATE when its values are text.
    fn accepts_collate(&self) -> bool {
        self.base.eq_ignore_ascii_case("text")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_output_can_hold_data() {
        let prefix = "n=".to_string();
        let output = TextOutput::new(move |value| Ok(std::format!("{prefix}{value}")));
        assert_eq!(output.write(&Value::from_i64(3)).unwrap(), "n=3");
        assert_eq!(output.clone(), output);
    }
}
