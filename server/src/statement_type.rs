//! Coarse statement metadata from the existing bounded SQL parse.
use crate::sql_limits::CheckedTokens;
use sqlparser::{
    ast::{SetExpr, Statement, TableFactor},
    keywords::Keyword,
    tokenizer::{Token, TokenWithSpan},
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

/// Identify an ordinary CTAS header when only the query body's AST is too
/// expensive. The caller has already checked bytes, tokens and balanced nesting.
pub(crate) fn classify_flat(tokens: &[TokenWithSpan]) -> &'static str {
    let tokens = match tokens.split_last() {
        Some((last, rest)) if last.token == Token::SemiColon => rest,
        _ => tokens,
    };
    if tokens.iter().any(|t| t.token == Token::SemiColon) {
        return "other";
    }
    let mut iter = tokens.iter().map(|t| &t.token).peekable();
    let keyword =
        |token: &&Token, expected| matches!(token, Token::Word(w) if w.keyword == expected);
    if iter.next_if(|t| keyword(t, Keyword::CREATE)).is_none() {
        return "other";
    }
    if iter.next_if(|t| keyword(t, Keyword::OR)).is_some()
        && iter.next_if(|t| keyword(t, Keyword::REPLACE)).is_none()
    {
        return "other";
    }
    iter.next_if(|t| keyword(t, Keyword::TEMP) || keyword(t, Keyword::TEMPORARY));
    if iter.next_if(|t| keyword(t, Keyword::TABLE)).is_none() {
        return "other";
    }
    if iter.next_if(|t| keyword(t, Keyword::IF)).is_some()
        && (iter.next_if(|t| keyword(t, Keyword::NOT)).is_none()
            || iter.next_if(|t| keyword(t, Keyword::EXISTS)).is_none())
    {
        return "other";
    }
    loop {
        if !matches!(iter.next(), Some(Token::Word(_))) {
            return "other";
        }
        if iter.next_if(|t| **t == Token::Period).is_none() {
            break;
        }
    }
    if iter.next_if(|t| keyword(t, Keyword::AS)).is_none() {
        return "other";
    }
    let start = iter.find(|t| **t != Token::LParen);
    if matches!(start, Some(Token::Word(w)) if matches!(w.keyword, Keyword::SELECT | Keyword::WITH | Keyword::VALUES | Keyword::FROM | Keyword::TABLE))
    {
        "create_table_as"
    } else {
        "other"
    }
}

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
