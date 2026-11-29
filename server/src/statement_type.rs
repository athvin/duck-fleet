//! Coarse statement metadata from the existing bounded SQL parse.
use crate::sql_limits::CheckedTokens;
use sqlparser::{
    ast::{SetExpr, Statement, TableFactor},
    keywords::Keyword,
    tokenizer::Token,
};

pub(crate) const HOUSEKEEPING_SQL: &str =
    "('transaction_control','session_setting','catalog_lookup')";

pub(crate) const TYPES: &[&str] = &[
    "select",
    "create_table_as",
    "insert",
    "update",
    "delete",
    "merge",
    "other_ddl",
    "transaction_control",
    "catalog_lookup",
    "session_setting",
    "other",
];

fn catalog_source(source: &TableFactor) -> bool {
    let TableFactor::Table { name, args, .. } = source else {
        return false;
    };
    let names: Vec<_> = name
        .0
        .iter()
        .filter_map(|p| p.as_ident())
        .map(|p| p.value.to_ascii_lowercase())
        .collect();
    let Some((last, prefix)) = names.split_last() else {
        return false;
    };
    if prefix
        .last()
        .is_some_and(|s| matches!(s.as_str(), "information_schema" | "pg_catalog"))
    {
        return true;
    }
    // Known DuckDB introspection functions. Names of user tables and scalar
    // values containing similar words do not identify a metadata read.
    args.is_some()
        && prefix.is_empty()
        && matches!(
            last.as_str(),
            "duckdb_databases"
                | "duckdb_schemas"
                | "duckdb_tables"
                | "duckdb_views"
                | "duckdb_columns"
                | "duckdb_constraints"
                | "duckdb_types"
                | "duckdb_functions"
                | "duckdb_indexes"
                | "duckdb_sequences"
                | "pragma_table_info"
        )
}

fn query_type(body: &SetExpr, tokens: &CheckedTokens) -> &'static str {
    match body {
        SetExpr::Insert(_) => "insert",
        SetExpr::Update(_) => "update",
        SetExpr::Delete(_) => "delete",
        SetExpr::Merge(_) => "merge",
        SetExpr::Query(query) => query_type(&query.body, tokens),
        SetExpr::Select(select)
            if !select.from.is_empty()
                // An outer catalog scan can contain a subquery that reads user data.
                && tokens.tokens().filter(|t| matches!(t, Token::Word(w) if w.keyword == Keyword::FROM)).count() == 1
                && !tokens.tokens().any(|t| matches!(t, Token::Word(w) if w.keyword == Keyword::TABLE))
                && select.from.iter().all(|t| {
                    catalog_source(&t.relation)
                        && t.joins.iter().all(|j| catalog_source(&j.relation))
                }) =>
        {
            "catalog_lookup"
        }
        _ => "select",
    }
}

pub(crate) fn classify(statement: &Statement, tokens: &CheckedTokens) -> &'static str {
    use Statement::*;
    match statement {
        Query(q) => query_type(&q.body, tokens),
        CreateTable(t) if t.query.is_some() => "create_table_as",
        Insert(_) => "insert",
        Update(_) => "update",
        Delete(_) => "delete",
        Merge(_) => "merge",
        StartTransaction { .. }
        | Commit { .. }
        | Rollback { .. }
        | Savepoint { .. }
        | ReleaseSavepoint { .. } => "transaction_control",
        ExplainTable { .. } => "catalog_lookup",
        Set(_) | Reset(_) | Use(_) | AlterSession { .. } => "session_setting",
        _ => match tokens.tokens().next() {
            Some(Token::Word(word)) => match word.keyword {
                Keyword::SHOW | Keyword::DESCRIBE | Keyword::DESC => "catalog_lookup",
                Keyword::PRAGMA => "session_setting",
                Keyword::CREATE
                | Keyword::ALTER
                | Keyword::DROP
                | Keyword::TRUNCATE
                | Keyword::COMMENT => "other_ddl",
                _ => "other",
            },
            _ => "other",
        },
    }
}
