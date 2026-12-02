//! The rules that decide which names a statement can read and where they bind.
//!
//! The binder (`bind_names` in `translate/expr/binding.rs`, and the FROM
//! expansion in `translate/expand.rs` and `translate/planner.rs`) reads
//! these rules from [`crate::dialect::Dialect::binding_rules`]. Each dialect
//! gives one constant value, so all the scope differences between SQLite and
//! another dialect are in one struct.
//!
//! Each field names a behavior. The first variant of each enum is the SQLite
//! behavior, and [`BindingRules::SQLITE`] uses it for every field. The
//! PostgreSQL value is `POSTGRES_BINDING_RULES` in the PostgreSQL frontend.
//!
//! | Rule                                 | SQLite                  | PostgreSQL             |
//! |--------------------------------------|-------------------------|------------------------|
//! | result aliases in WHERE, ON, HAVING  | any name                | none                   |
//! | result aliases in GROUP BY, ORDER BY | any name                | a term that is a name  |
//! | enclosing queries in GROUP BY, ORDER BY | hidden               | visible                |
//! | `t.c` when `t` has no column `c`     | search outer queries    | stop, missing column   |
//! | `x.y` when no table is named `x`     | no such column          | no such table          |
//! | table function arguments             | all tables of the query | tables to its left     |
//! | join condition                       | all tables to its left  | tables since the comma |
//! | CTE body                             | bound where it is used  | bound where defined    |
//! | aggregates of EXISTS result columns  | not checked             | checked                |
//! | ORDER BY and DISTINCT ON terms       | SQLite matching         | SQL-92 matching        |
//! | `t.a` in an index term               | refused                 | allowed                |
//! | sequence and table names in stored expressions | bound at use  | bound at CREATE        |

/// The rules that decide which names a statement can read and where they
/// bind. A dialect gives one value of this struct.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BindingRules {
    /// The names that each clause of a SELECT can read besides the tables of
    /// its own FROM clause.
    pub clauses: ClauseScopes,
    /// What `t.c` does when the nearest query with a table named `t` has no
    /// column `c`.
    pub qualified_column: QualifiedColumnSearch,
    /// The error for a qualified name `x.y` when no table in scope is named
    /// `x`.
    pub unknown_qualifier: UnknownQualifierError,
    /// The tables that the arguments of a table function in FROM can name.
    pub table_function_arguments: TableFunctionArgumentScope,
    /// The tables that the ON, USING or NATURAL condition of a join can name.
    pub join_condition: JoinConditionScope,
    /// Where the body of a CTE is bound, which decides the enclosing queries
    /// it can name.
    pub cte_body: CteBodyScope,
    /// Whether an aggregate in the result columns or the ORDER BY of an
    /// EXISTS subquery is checked.
    pub exists_result_aggregates: ExistsResultAggregates,
    /// How an ORDER BY or DISTINCT ON term is matched to the output columns.
    pub sort_terms: SortTermMatching,
    /// Whether an indexed term of `CREATE INDEX` can name `t.a`.
    pub index_term_columns: IndexTermColumns,
    /// When the unqualified names of sequences and tables in a stored
    /// expression or view are bound to a schema.
    pub stored_object_names: StoredObjectNames,
}

impl BindingRules {
    /// The rules of SQLite.
    pub const SQLITE: BindingRules = BindingRules {
        clauses: ClauseScopes {
            where_clause: Visibility::ALL_NAMES,
            on: Visibility::ALL_NAMES,
            having: Visibility::ALL_NAMES,
            group_by: Visibility {
                result_aliases: ResultAliases::AnyName,
                enclosing_queries: false,
            },
            order_by: Visibility {
                result_aliases: ResultAliases::AnyName,
                enclosing_queries: false,
            },
        },
        qualified_column: QualifiedColumnSearch::ContinuesInOuterQueries,
        unknown_qualifier: UnknownQualifierError::NoSuchColumn,
        table_function_arguments: TableFunctionArgumentScope::AllTables,
        join_condition: JoinConditionScope::AllTablesOnTheLeft,
        cte_body: CteBodyScope::WhereUsed,
        exists_result_aggregates: ExistsResultAggregates::Unchecked,
        sort_terms: SortTermMatching::Sqlite,
        index_term_columns: IndexTermColumns::UnqualifiedOnly,
        stored_object_names: StoredObjectNames::BoundAtUse,
    };

    /// The names that `clause` can read besides its own FROM clause.
    pub const fn visibility(&self, clause: ClauseKind) -> Visibility {
        let clauses = &self.clauses;
        match clause {
            ClauseKind::Where => clauses.where_clause,
            ClauseKind::On => clauses.on,
            ClauseKind::GroupBy => clauses.group_by,
            ClauseKind::Having => clauses.having,
            ClauseKind::OrderBy => clauses.order_by,
        }
    }

    /// Whether `t.c` reads only the nearest query that has a table named
    /// `t`. See [QualifiedColumnSearch].
    pub const fn qualified_column_uses_nearest_table_only(&self) -> bool {
        matches!(
            self.qualified_column,
            QualifiedColumnSearch::StopsAtNearestTable
        )
    }

    /// Whether `x.y`, where no table in scope is named `x`, is reported as a
    /// missing table instead of a missing column. See [UnknownQualifierError].
    pub const fn unknown_qualifier_is_missing_table(&self) -> bool {
        matches!(self.unknown_qualifier, UnknownQualifierError::NoSuchTable)
    }

    /// Whether the arguments of a table function can only name the tables
    /// to its left in FROM. See [TableFunctionArgumentScope].
    pub const fn table_function_arguments_read_only_earlier_tables(&self) -> bool {
        matches!(
            self.table_function_arguments,
            TableFunctionArgumentScope::TablesOnTheLeft
        )
    }

    /// Whether the condition of a join can only name the tables listed since
    /// the last comma in FROM. See [JoinConditionScope].
    pub const fn join_condition_reads_only_tables_since_comma(&self) -> bool {
        matches!(self.join_condition, JoinConditionScope::TablesSinceComma)
    }

    /// Whether the body of a CTE can name the columns of the queries around
    /// the FROM clause that uses the CTE. See [CteBodyScope].
    pub const fn cte_body_sees_queries_around_its_use(&self) -> bool {
        matches!(self.cte_body, CteBodyScope::WhereUsed)
    }

    /// Whether an aggregate in the result columns or the ORDER BY of an
    /// EXISTS subquery is checked. See [ExistsResultAggregates].
    pub const fn exists_checks_aggregates_of_its_result_columns(&self) -> bool {
        matches!(
            self.exists_result_aggregates,
            ExistsResultAggregates::Checked
        )
    }

    /// How an ORDER BY or DISTINCT ON term is matched to the output columns.
    pub const fn sort_term_matching(&self) -> SortTermMatching {
        self.sort_terms
    }

    /// Whether an indexed term of `CREATE INDEX` can name `t.a`. See
    /// [IndexTermColumns].
    pub const fn allows_qualified_columns_in_index_terms(&self) -> bool {
        matches!(self.index_term_columns, IndexTermColumns::QualifiedAllowed)
    }

    /// Whether unqualified names of sequences and tables in a stored
    /// expression or view are bound when it is created. See
    /// [StoredObjectNames].
    pub const fn binds_names_at_create(&self) -> bool {
        matches!(self.stored_object_names, StoredObjectNames::BoundAtCreate)
    }
}

/// A clause of a SELECT whose names [ClauseScopes] describes. [BindingRules::visibility]
/// gives the rule of one clause.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClauseKind {
    Where,
    On,
    GroupBy,
    Having,
    /// ORDER BY and DISTINCT ON.
    OrderBy,
}

/// The names that each clause of a SELECT can read besides the tables of its
/// own FROM clause.
///
/// SQLite (resolve.c, resolveSelectStep) binds WHERE, ON and HAVING with the
/// result aliases (NC_UEList), and GROUP BY and ORDER BY with them in
/// resolveOrderGroupBy. A subquery in such a clause reads the aliases too.
/// SQLite binds GROUP BY and ORDER BY without the enclosing queries: "The
/// ORDER BY and GROUP BY clauses may not refer to terms in outer queries".
/// The tables on the left of a LATERAL subquery, which SQLite does not have,
/// are not an enclosing query, so every clause of the subquery reads them, as
/// in PostgreSQL.
///
/// PostgreSQL finds a result alias only in a GROUP BY or ORDER BY term that
/// is only a name (parse_clause.c, findTargetlistEntrySQL92), and every
/// clause reads the enclosing queries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClauseScopes {
    pub where_clause: Visibility,
    pub on: Visibility,
    pub group_by: Visibility,
    pub having: Visibility,
    /// ORDER BY and DISTINCT ON.
    pub order_by: Visibility,
}

/// The names that a clause of a SELECT can read besides its own FROM clause.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Visibility {
    /// Where the clause can name the aliases of the result columns.
    pub result_aliases: ResultAliases,
    /// Whether the clause can name the columns of the enclosing queries, and
    /// the result aliases that the enclosing clause can name. The tables on
    /// the left of a LATERAL subquery are not an enclosing query.
    pub enclosing_queries: bool,
}

impl Visibility {
    /// The clause can name the result aliases anywhere and the enclosing
    /// queries.
    pub const ALL_NAMES: Visibility = Visibility {
        result_aliases: ResultAliases::AnyName,
        enclosing_queries: true,
    };
}

/// Where a clause can name the aliases of the result columns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResultAliases {
    /// Nowhere.
    None,
    /// Only as a term that is only a name. A subquery in the clause cannot
    /// name them.
    WholeTerm,
    /// Anywhere in the clause, the subqueries in it included.
    AnyName,
}

/// What `t.c` does when the nearest query that has a table named `t` has no
/// column `c`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QualifiedColumnSearch {
    /// SQLite keeps searching the outer queries (resolve.c, lookupName).
    ContinuesInOuterQueries,
    /// PostgreSQL stops at that table and reports that the column does not
    /// exist (parse_relation.c, refnameNamespaceItem and scanNSItemForColumn).
    StopsAtNearestTable,
}

/// The error for a qualified name `x.y` when no table in scope is named `x`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnknownQualifierError {
    /// SQLite reports "no such column: x.y" (resolve.c, lookupName).
    NoSuchColumn,
    /// PostgreSQL reports a missing FROM-clause entry for `x`, which is an
    /// undefined table (parse_relation.c, errorMissingRTE).
    NoSuchTable,
}

/// The tables that the arguments of a table function in FROM can name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TableFunctionArgumentScope {
    /// SQLite looks in every table of the query, so `json_each(value)` reads
    /// `json_each.value` and `json_each(t.x), t` is accepted.
    AllTables,
    /// PostgreSQL only lets a function in FROM read the tables to its left
    /// (parse_clause.c, transformRangeFunction).
    TablesOnTheLeft,
}

/// The tables that the ON, USING or NATURAL condition of a join can name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinConditionScope {
    /// In SQLite a comma is one more join operator, so the condition of
    /// `a, b JOIN c ON ...` sees `a`.
    AllTablesOnTheLeft,
    /// In PostgreSQL JOIN binds tighter than a comma, so the condition only
    /// sees `b` and `c` (parse_clause.c, transformJoinOnClause).
    TablesSinceComma,
}

/// Where the body of a CTE is bound.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CteBodyScope {
    /// SQLite binds the body where a FROM clause names the CTE (select.c,
    /// resolveFromTermToCte), so in
    /// `WITH c AS (SELECT a) SELECT (SELECT a FROM c) FROM t` the body reads
    /// `t.a`.
    WhereUsed,
    /// PostgreSQL binds the body where the WITH clause is (parse_cte.c,
    /// transformWithClause): it sees only the queries around the query that
    /// has the WITH clause, and PostgreSQL 18 reports that `a` does not
    /// exist (42703).
    WhereDefined,
}

/// Whether an aggregate in the result columns or the ORDER BY of an EXISTS
/// subquery is checked as if EXISTS evaluated it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExistsResultAggregates {
    /// SQLite reports a misused aggregate when it generates the code that
    /// reads it (expr.c, TK_AGG_FUNCTION), and EXISTS generates no code for
    /// its result columns or its ORDER BY (select.c, SRT_Exists). So
    /// `SELECT a FROM t WHERE EXISTS (SELECT sum(t.a))` returns rows.
    Unchecked,
    /// PostgreSQL checks every aggregate when it analyzes the query
    /// (parse_agg.c), and PostgreSQL 18 reports 42803 for it.
    Checked,
}

/// How an ORDER BY or DISTINCT ON term is matched to the output columns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SortTermMatching {
    /// A name anywhere in the term can be an output column name, and the first output
    /// column with that name is used. A term that is only a name is an output column
    /// name before it is a table column; in other terms a table column comes first.
    Sqlite,
    /// Only a term that is a bare name can be an output column name, and it is an error
    /// when output columns with different expressions share that name. Every ORDER BY
    /// term of a SELECT DISTINCT must be an output column.
    Sql92,
}

/// Whether an indexed term of `CREATE INDEX` can name a column as `t.a`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexTermColumns {
    /// SQLite raises an error (resolve.c, resolveExprStep, NC_IdxExpr).
    UnqualifiedOnly,
    /// PostgreSQL accepts them.
    QualifiedAllowed,
}

/// When the unqualified names of sequences in a stored expression, and of
/// tables in a view, are bound to a schema.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoredObjectNames {
    /// SQLite looks the name up each time the statement that reads the
    /// expression or view is prepared.
    BoundAtUse,
    /// PostgreSQL binds the name to the schema it is found in when the
    /// expression or view is created (a regclass constant for `nextval`, and
    /// the range table of a view).
    BoundAtCreate,
}
