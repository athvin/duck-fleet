//! Numeric write information from the executed DuckDB result and physical operators.
use crate::{Connection, ffi};
use std::ffi::{CStr, c_char};

/// The operation reported by DuckDB for a writing result.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WriteOperation {
    /// INSERT, including upserts lowered to MERGE.
    Insert,
    /// CREATE TABLE AS with a changed-row result.
    CreateTableAs,
    /// UPDATE.
    Update,
    /// DELETE.
    Delete,
    /// MERGE INTO.
    Merge,
}

/// Evidence from the prepared statement and its single native execution.
/// Streamed RETURNING results require a complete fetch to establish their total.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WriteEffect {
    /// Engine statement kind.
    pub operation: WriteOperation,
    /// A changed-row count or the cardinality of materialized RETURNING results.
    pub changed: Option<u64>,
}

pub(crate) unsafe fn effect(
    statement: ffi::duckdb_prepared_statement,
    result: *mut ffi::duckdb_result,
) -> Option<WriteEffect> {
    // SAFETY: the caller owns a successfully executed, live result throughout this call.
    let returns = unsafe { ffi::duckdb_result_return_type(*result) };
    let is_count = returns == ffi::duckdb_result_type_DUCKDB_RESULT_TYPE_CHANGED_ROWS;
    if !is_count && returns != ffi::duckdb_result_type_DUCKDB_RESULT_TYPE_QUERY_RESULT {
        return None;
    }
    let operation = match unsafe { ffi::duckdb_prepared_statement_type(statement) } {
        ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_CREATE if is_count => WriteOperation::CreateTableAs,
        ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_INSERT => WriteOperation::Insert,
        ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_UPDATE => WriteOperation::Update,
        ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_DELETE => WriteOperation::Delete,
        ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_MERGE_INTO => WriteOperation::Merge,
        _ => return None,
    };
    Some(WriteEffect {
        operation,
        changed: if is_count {
            Some(unsafe { ffi::duckdb_rows_changed(result) })
        } else if unsafe { !ffi::duckdb_result_is_streaming(*result) } {
            Some(unsafe { ffi::duckdb_row_count(result) })
        } else {
            None
        },
    })
}

struct Value(ffi::duckdb_value);

impl Value {
    fn text(&self) -> Option<String> {
        if self.0.is_null() {
            return None;
        }
        // The value owns its underlying data. DuckDB allocates the returned string separately.
        let string = unsafe { ffi::duckdb_get_varchar(self.0) };
        if string.is_null() {
            return None;
        }
        let text = unsafe { CStr::from_ptr(string) }.to_str().ok().map(str::to_owned);
        unsafe { ffi::duckdb_free(string.cast()) };
        text
    }
}

impl Drop for Value {
    fn drop(&mut self) {
        unsafe { ffi::duckdb_destroy_value(&mut self.0) };
    }
}

fn metric(node: ffi::duckdb_profiling_info, key: *const c_char) -> Value {
    Value(unsafe { ffi::duckdb_profiling_info_get_value(node, key) })
}

/// Rows affected by each write action in a completed statement.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WriteCounts {
    /// Rows inserted.
    pub inserted: u64,
    /// Rows updated.
    pub updated: u64,
    /// Rows deleted.
    pub deleted: u64,
}

impl WriteEffect {
    /// Resolve the count from this statement before using the connection again.
    /// Pass the number of RETURNING rows only after the complete result was fetched.
    pub fn counts(self, connection: &Connection, returned_rows: Option<u64>) -> Option<WriteCounts> {
        let total = self.changed.or(returned_rows)?;
        let mut counts = WriteCounts::default();
        if total > 0 {
            match self.operation {
                WriteOperation::CreateTableAs => counts.inserted = total,
                WriteOperation::Update => counts.updated = total,
                WriteOperation::Delete => counts.deleted = total,
                WriteOperation::Insert | WriteOperation::Merge => {
                    return connection.insert_or_merge_counts(self.operation, total);
                }
            }
        }
        Some(counts)
    }
}

impl Connection {
    /// Read operator counters before running another statement on this connection.
    /// An absent profile, unfamiliar action or unavailable metric yields no counts.
    fn insert_or_merge_counts(&self, operation: WriteOperation, total: u64) -> Option<WriteCounts> {
        let connection = self.db.borrow();
        // All profiling nodes are borrowed from the connection until its next execution.
        let root = unsafe { ffi::duckdb_get_profiling_info(connection.con) };
        if root.is_null() {
            return None;
        }
        let mut pending = vec![root];
        let mut counts = WriteCounts::default();
        let mut merge_action = false;
        let mut plain_insert = false;
        let mut merge_plan = false;
        let mut visited = 0_u64;
        while let Some(node) = pending.pop() {
            let name = metric(node, c"NAME".as_ptr()).text();
            merge_plan |= matches!(name.as_deref(), Some("MERGE_INTO" | "DUCKLAKE_MERGE_INTO"));
            plain_insert |= matches!(name.as_deref(), Some("BATCH_INSERT" | "INSERT" | "DUCKLAKE_INSERT"));
            if name.as_deref() == Some("MERGE_ACTION_SOURCE") {
                let extra = metric(node, c"EXTRA_INFO".as_ptr());
                if extra.0.is_null() {
                    return None;
                }
                let mut action = None;
                for i in 0..unsafe { ffi::duckdb_get_map_size(extra.0) } {
                    if Value(unsafe { ffi::duckdb_get_map_key(extra.0, i) }).text().as_deref() == Some("Action") {
                        action = Value(unsafe { ffi::duckdb_get_map_value(extra.0, i) }).text();
                        break;
                    }
                }
                let label = action?;
                let count = match label.rsplit_once(" THEN ")?.1 {
                    "INSERT" => &mut counts.inserted,
                    "UPDATE" => &mut counts.updated,
                    "DELETE" => &mut counts.deleted,
                    _ => return None,
                };
                let rows: u64 = metric(node, c"INTERMEDIATE_ROWS".as_ptr()).text()?.parse().ok()?;
                *count = count.checked_add(rows)?;
                merge_action = true;
            }
            let children = unsafe { ffi::duckdb_profiling_info_get_child_count(node) };
            visited += 1;
            if visited + pending.len() as u64 + children > 4096 {
                return None;
            }
            for i in 0..children {
                let child = unsafe { ffi::duckdb_profiling_info_get_child(node, i) };
                if child.is_null() {
                    return None;
                }
                pending.push(child);
            }
        }
        if merge_action {
            (counts
                .inserted
                .checked_add(counts.updated)?
                .checked_add(counts.deleted)?
                == total)
                .then_some(counts)
        } else if operation == WriteOperation::Insert && plain_insert && !merge_plan {
            Some(WriteCounts {
                inserted: total,
                ..WriteCounts::default()
            })
        } else {
            None
        }
    }
}
