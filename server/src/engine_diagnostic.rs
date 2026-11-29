//! Publish only stable DuckDB error classes. Identifiers, literals and SQL excerpts
//! in the engine message remain behind the existing SQL-detail permission.
use crate::failure::{self, Failure};
use postgres::Transaction;

#[derive(Debug, Clone, Copy)]
pub(crate) struct Diagnostic {
    pub class: &'static str,
    pub failure: Failure,
}

pub(crate) fn classify(message: &str) -> Option<Diagnostic> {
    let mut lines = message.trim_start().lines();
    let line = lines.next()?;
    let (prefix, detail) = line.split_once(':').unwrap_or((line, ""));
    let class = match prefix {
        "Out of Memory Error" => "out_of_memory",
        "Parser Error" => "parser",
        "Binder Error" => "binder",
        "Catalog Error" => "catalog",
        "Constraint Error" => "constraint",
        "TransactionContext Error" | "Transaction Error" => "transaction",
        "IO Error" | "IOException" => "io",
        "INTERRUPT Error" | "Interrupt Error" | "Interrupted!" => "interrupted",
        "Conversion Error" => "conversion",
        "Invalid Input Error" => "invalid_input",
        "Invalid Configuration Error" => "invalid_configuration",
        "Out of Range Error" => "out_of_range",
        "Not implemented Error" | "Not Implemented Error" => "not_implemented",
        "Permission Error" => "permission",
        "Dependency Error" => "dependency",
        "Serialization Error" => "serialization",
        "Internal Error" | "INTERNAL Error" => "internal",
        "HTTP Error" => "http",
        "Connection Error" => "connection",
        "Syntax Error" => "syntax",
        "Invalid Type Error" => "invalid_type",
        "Type Mismatch Error" => "type_mismatch",
        "Invalid Column Error" => "invalid_column",
        "Parameter Not Resolved Error" => "parameter_not_resolved",
        "Not Supported Error" => "not_supported",
        "Fatal Error" | "FATAL Error" => "fatal",
        "Sequence Error" => "sequence",
        "Settings Error" => "settings",
        _ => return None,
    };
    let failure = match class {
        "out_of_memory"
            if detail
                .trim_start()
                .starts_with("failed to offload data block")
                && lines
                    .next()
                    .is_some_and(|s| s.contains("max_temp_directory_size")) =>
        {
            failure::OUT_OF_TEMP_DISK
        }
        "out_of_memory" => failure::OUT_OF_MEMORY,
        "io" if detail.contains("No space left on device")
            && (detail.contains("duckdb_temp_storage") || detail.contains(".tmp/duckdb_temp")) =>
        {
            failure::OUT_OF_TEMP_DISK
        }
        "transaction" if message.contains("Transaction conflict") => failure::CONFLICT,
        _ => failure::SQL_ERROR,
    };
    Some(Diagnostic {
        class: if failure == failure::CONFLICT {
            "transaction_conflict"
        } else {
            class
        },
        failure,
    })
}

pub(crate) fn history_class(
    message: Option<&str>,
    failure: Option<Failure>,
) -> Option<&'static str> {
    let failure = failure?;
    message.and_then(classify).map(|d| d.class).or_else(|| {
        (failure == failure::SQL_ERROR || failure == failure::CONFLICT).then_some(
            if failure == failure::CONFLICT {
                "transaction_conflict"
            } else {
                "other"
            },
        )
    })
}

pub(crate) fn migrate(tx: &mut Transaction<'_>) -> anyhow::Result<()> {
    tx.batch_execute(
        "ALTER TABLE query_history ADD COLUMN engine_error_class TEXT;
        ALTER TABLE query_jobs ADD COLUMN engine_failure_kind TEXT;",
    )?;
    let mut after = 0_i64;
    loop {
        let rows=tx.query("SELECT history_id,query_id,failure_kind,error FROM query_history
            WHERE history_id>$1 AND failure_kind IS NOT NULL AND error IS NOT NULL ORDER BY history_id LIMIT 500",&[&after])?;
        if rows.is_empty() {
            break;
        }
        for row in rows {
            after = row.get(0);
            let id: &str = row.get(1);
            let old: &str = row.get(2);
            let message: &str = row.get(3);
            let class = history_class(Some(message), failure::by_kind(old));
            let kind = if old == failure::SQL_ERROR.kind {
                classify(message)
                    .filter(|d| {
                        matches!(
                            d.failure,
                            failure::OUT_OF_MEMORY | failure::OUT_OF_TEMP_DISK
                        )
                    })
                    .map(|d| d.failure.kind)
                    .unwrap_or(old)
            } else {
                old
            };
            if let Some(class) = class {
                tx.execute("UPDATE query_history SET engine_error_class=$2,failure_kind=$3 WHERE query_id=$1",&[&id,&class,&kind])?;
                if old != kind {
                    tx.execute("UPDATE requests SET failure_kind=$2 WHERE request_id=$1 AND failure_kind=$3",&[&id,&kind,&old])?;
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn misspelled_column_keeps_the_binder_class() -> anyhow::Result<()> {
        let conn = duckdb::Connection::open_in_memory()?;
        let message = conn
            .execute_batch("SELECT misspelled FROM (SELECT 1 AS correct_name) t")
            .unwrap_err()
            .to_string();
        let diagnostic = classify(&message).expect("known DuckDB binder header");
        assert_eq!(diagnostic.class, "binder");
        assert_eq!(diagnostic.failure, failure::SQL_ERROR);
        Ok(())
    }

    #[test]
    fn class_is_derived_only_from_the_engine_header() {
        assert_eq!(
            classify("Binder Error: Referenced column \"Out of Memory Error\" not found")
                .unwrap()
                .class,
            "binder"
        );
        assert_eq!(
            classify("Invalid Input Error: Out of Memory Error: failed")
                .unwrap()
                .failure,
            failure::SQL_ERROR
        );
        assert!(classify("sensitive value: disallowed").is_none());
        assert_eq!(
            classify("Out of Memory Error: could not allocate block")
                .unwrap()
                .failure,
            failure::OUT_OF_MEMORY
        );
        let disk = "Out of Memory Error: failed to offload data block of size 96.0 KiB (511.9 MiB/512.0 MiB used).\nThis limit was set by the 'max_temp_directory_size' setting.";
        let d = classify(disk).unwrap();
        assert_eq!(d.class, "out_of_memory");
        assert_eq!(d.failure, failure::OUT_OF_TEMP_DISK);
        assert_eq!(failure::classify(disk, Some("timed_out")), failure::TIMEOUT);
    }
}
