//! Best-effort, versioned token shape; never an execution or deduplication identity.
use crate::sql_limits::{self, GuardError, Limits};
use ring::digest::{Context, SHA256};
use serde_json::Value;
use sqlparser::{dialect::DuckDbDialect, keywords::Keyword, tokenizer::Token};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ShapeStatus {
    Captured,
    Unsupported,
    TooLarge,
    ParseError,
}
impl ShapeStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Captured => "captured",
            Self::Unsupported => "unsupported",
            Self::TooLarge => "too_large",
            Self::ParseError => "parse_error",
        }
    }
}
pub(crate) struct QueryShape {
    pub statement_type: &'static str,
    pub fingerprint: Option<String>,
    pub version: i32,
    pub status: ShapeStatus,
}
fn failed(status: ShapeStatus) -> QueryShape {
    QueryShape {
        statement_type: "other",
        fingerprint: None,
        version: 1,
        status,
    }
}
fn field(hash: &mut Context, value: &str) {
    hash.update(&(value.len() as u64).to_be_bytes());
    hash.update(value.as_bytes());
}

pub(crate) fn capture(sql: &str, parameters: &[Value]) -> QueryShape {
    let dialect = DuckDbDialect {};
    let checked = match sql_limits::bounded_tokens(sql, &dialect, Limits::SYSTEM) {
        Ok(sql_limits::BoundedTokens::Parseable(t)) => t,
        Ok(sql_limits::BoundedTokens::FlatOnly(tokens)) => {
            return QueryShape {
                statement_type: crate::statement_type::classify_flat(&tokens),
                ..failed(ShapeStatus::TooLarge)
            };
        }
        Err(e) => {
            return failed(match e {
                GuardError::TooLarge => ShapeStatus::TooLarge,
                GuardError::Unsupported => ShapeStatus::Unsupported,
                GuardError::ParseError => ShapeStatus::ParseError,
            });
        }
    };
    let statement_type = match sql_limits::parse(&checked, &dialect) {
        Ok(ast) if ast.len() == 1 => crate::statement_type::classify(&ast[0], &checked),
        Ok(_) => return failed(ShapeStatus::Unsupported),
        Err(_) if checked.is_merge_by_name(&dialect) => {
            return QueryShape {
                statement_type: "merge",
                ..failed(ShapeStatus::ParseError)
            };
        }
        Err(_) => return failed(ShapeStatus::ParseError),
    };
    let failed = |status| QueryShape {
        statement_type,
        ..failed(status)
    };
    if parameters.len() > 512 {
        return failed(ShapeStatus::TooLarge);
    }
    let mut hash = Context::new(&SHA256);
    field(&mut hash, "duckfleet/query-shape/v1");
    for token in checked.tokens() {
        match token {
            Token::Word(w) if w.quote_style.is_some() => {
                field(&mut hash, "quoted_identifier");
                field(&mut hash, &w.quote_style.unwrap().to_string());
                field(&mut hash, &w.value);
            }
            Token::Word(w) if matches!(w.keyword, Keyword::TRUE | Keyword::FALSE) => {
                field(&mut hash, "literal:bool")
            }
            Token::Word(w) if w.keyword == Keyword::NULL => field(&mut hash, "literal:null"),
            Token::Word(w) if w.keyword != Keyword::NoKeyword => {
                field(&mut hash, "keyword");
                field(&mut hash, &w.value.to_ascii_uppercase());
            }
            Token::Word(w) => {
                field(&mut hash, "identifier");
                field(&mut hash, &w.value);
            }
            Token::Number(n, long) => {
                field(
                    &mut hash,
                    if *long {
                        "literal:long"
                    } else if n.contains(['e', 'E']) {
                        "literal:exponent"
                    } else if n.contains('.') {
                        "literal:decimal"
                    } else {
                        "literal:integer"
                    },
                );
            }
            Token::SingleQuotedString(_) => field(&mut hash, "literal:text"),
            Token::DollarQuotedString(_) => field(&mut hash, "literal:dollar_text"),
            Token::EscapedStringLiteral(_) => field(&mut hash, "literal:escaped_text"),
            Token::NationalStringLiteral(_) => field(&mut hash, "literal:national_text"),
            Token::HexStringLiteral(_) => field(&mut hash, "literal:hex"),
            Token::Placeholder(p) => {
                field(&mut hash, "parameter");
                field(&mut hash, p);
            }
            Token::SemiColon => {}
            Token::Comma
            | Token::Period
            | Token::LParen
            | Token::RParen
            | Token::LBracket
            | Token::RBracket
            | Token::LBrace
            | Token::RBrace
            | Token::Eq
            | Token::DoubleEq
            | Token::Neq
            | Token::Lt
            | Token::Gt
            | Token::LtEq
            | Token::GtEq
            | Token::Plus
            | Token::Minus
            | Token::Mul
            | Token::Div
            | Token::Mod
            | Token::DuckIntDiv
            | Token::StringConcat
            | Token::DoubleColon
            | Token::Colon
            | Token::Assignment
            | Token::Arrow
            | Token::LongArrow
            | Token::RArrow
            | Token::Ampersand
            | Token::Pipe
            | Token::Caret => {
                field(&mut hash, "punctuation");
                field(&mut hash, &token.to_string());
            }
            _ => return failed(ShapeStatus::Unsupported),
        }
    }
    field(&mut hash, "parameter_types");
    for value in parameters {
        let tag = match value {
            Value::Null => "null",
            Value::Bool(_) => "bool",
            Value::String(_) => "text",
            Value::Number(n) if n.is_i64() => "bigint",
            Value::Number(n) if n.is_u64() => "ubigint",
            Value::Number(_) => "double",
            _ => return failed(ShapeStatus::Unsupported),
        };
        field(&mut hash, tag);
    }
    let fingerprint = hash
        .finish()
        .as_ref()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    QueryShape {
        statement_type,
        fingerprint: Some(fingerprint),
        version: 1,
        status: ShapeStatus::Captured,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn classifies_statement_structure_without_revealing_identifiers() {
        for (sql, kind) in [
            ("CREATE TABLE t AS SELECT 1", "create_table_as"),
            ("CREATE TABLE t (x INTEGER)", "other_ddl"),
            ("/* context */ insert into t values (1)", "insert"),
            ("WITH x AS (SELECT 1 AS i) SELECT * FROM x", "select"),
            (
                "WITH x AS (SELECT 1 AS i) INSERT INTO t SELECT i FROM x",
                "insert",
            ),
            ("SHOW TABLES", "catalog_lookup"),
            ("DESCRIBE t", "catalog_lookup"),
            ("update t set a=1", "update"),
            ("delete from t", "delete"),
            (
                "merge into t using s on t.i=s.i when matched then update set i=s.i",
                "merge",
            ),
            ("begin transaction", "transaction_control"),
            ("commit", "transaction_control"),
            ("rollback", "transaction_control"),
            ("set threads=2", "session_setting"),
            (
                "select * from system.information_schema.tables",
                "catalog_lookup",
            ),
            ("select * from duckdb_databases()", "catalog_lookup"),
            ("select * from duckdb_databases", "select"),
            ("select 'information_schema.tables'", "select"),
            (
                "select * from information_schema.tables a join orders b on true",
                "select",
            ),
            (
                "select (select max(i) from orders) from information_schema.tables",
                "select",
            ),
            ("select 1;select 2", "other"),
            ("select from from", "other"),
        ] {
            assert_eq!(capture(sql, &[]).statement_type, kind, "{sql}");
        }
    }

    #[test]
    fn classifies_duckdb_incremental_merge_by_name() {
        let sql = r#"MERGE INTO "lake"."demo"."fact_events" AS dest
            USING "fact_events__dbt_tmp" AS source ON (source.event_id = dest.event_id)
            WHEN MATCHED THEN UPDATE BY NAME WHEN NOT MATCHED THEN INSERT BY NAME"#;
        let shape = capture(sql, &[]);
        assert_eq!(shape.statement_type, "merge");
        assert_eq!(shape.status, ShapeStatus::ParseError);
        assert!(shape.fingerprint.is_none());
        for other in [
            format!("{sql}; SELECT 1"),
            sql.replace("USING", "NONSENSE"),
            sql.replace("BY NAME", "BY 'NAME'"),
        ] {
            assert_eq!(capture(&other, &[]).statement_type, "other");
        }
    }

    #[test]
    fn classifies_a_table_built_from_generated_events() {
        let sql = r#"create table "lake"."demo"."raw_events__dbt_tmp" as (
-- Isolated pod, sized up: synthesizes ~30M order events. This is the heavy
-- transformation the persistent tier should never have to absorb.

select
    i as event_id,
    (hash(i) % 200 + 200) % 200 + 1 as customer_id,
    timestamp '2026-01-01' + to_seconds(i % 28512000) as event_at,
    round(((hash(i * 7) % 50000 + 50000) % 50000) / 100.0, 2)::decimal(18, 2) as amount,
    case (hash(i * 13) % 4 + 4) % 4
        when 0 then 'web' when 1 then 'mobile' when 2 then 'store' else 'partner'
    end as channel
from range(30000000) t(i)
        )"#;
        let shape = capture(sql, &[]);
        assert_eq!(shape.statement_type, "create_table_as");
        assert_eq!(shape.status, ShapeStatus::TooLarge);
        assert!(shape.fingerprint.is_none());
        for other in [
            format!("SELECT 1; {sql}"),
            format!("{sql}; SELECT 1"),
            sql.replace("create table", "create view"),
            sql.replace("as (", "as nonsense ("),
        ] {
            assert_eq!(capture(&other, &[]).statement_type, "other");
        }
    }

    #[test]
    fn literal_values_disappear_but_types_and_identifiers_do_not() {
        let a = capture("select x from t where x=1 and y='secret'", &[]);
        let b = capture(
            "SELECT x FROM t WHERE x = 999 AND y = 'other' -- comment",
            &[],
        );
        assert_eq!(a.status, ShapeStatus::Captured);
        assert_eq!(a.fingerprint, b.fingerprint);
        assert_ne!(
            a.fingerprint,
            capture("SELECT x FROM t WHERE x=1.0 AND y='secret'", &[]).fingerprint
        );
        assert_ne!(
            a.fingerprint,
            capture("SELECT x FROM other WHERE x=1 AND y='secret'", &[]).fingerprint
        );
        assert_ne!(
            capture("SELECT \"Case\" FROM t", &[]).fingerprint,
            capture("SELECT \"case\" FROM t", &[]).fingerprint
        );
        assert_ne!(
            capture("SELECT $1", &[json!(1)]).fingerprint,
            capture("SELECT $1", &[json!(1.0)]).fingerprint
        );
        assert_eq!(
            capture("SELECT $1", &[json!(1)]).fingerprint,
            capture("SELECT $1", &[json!(900)]).fingerprint
        );
    }
    #[test]
    fn version_one_shape_is_frozen() {
        assert_eq!(
            capture("SELECT 1", &[]).fingerprint.as_deref(),
            Some("e8981225e97de704cc1bda09bbf4cce84e5268d6051fb02fca71b0d2fdc9f356")
        );
    }
    #[test]
    fn capture_failure_is_explicit_and_never_an_execution_error() {
        assert_eq!(capture("SELECT (", &[]).status, ShapeStatus::ParseError);
        assert_eq!(
            capture(&"x".repeat(65537), &[]).status,
            ShapeStatus::TooLarge
        );
        assert_eq!(
            capture("SELECT $1", &[json!({"x":1})]).status,
            ShapeStatus::Unsupported
        );
        assert_eq!(
            capture("SELECT 1; SELECT 2", &[]).status,
            ShapeStatus::Unsupported
        );
        assert_eq!(capture("SELECT (", &[]).version, 1);
    }
}
