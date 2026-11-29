-- Attach the metadata database read-only as meta and set its schema as search_path.
-- Parameters bind the metadata format's root data path and the maximum sample size.
WITH all_files AS (
    SELECT data_file_id AS file_id, table_id, begin_snapshot, end_snapshot, path, path_is_relative,
           file_size_bytes, 'data' AS kind
    FROM ducklake_data_file
    UNION ALL
    SELECT d.delete_file_id AS file_id, d.table_id, greatest(d.begin_snapshot, f.begin_snapshot) AS begin_snapshot,
           least(d.end_snapshot, f.end_snapshot) AS end_snapshot,
           d.path, d.path_is_relative, d.file_size_bytes, 'delete' AS kind
    FROM ducklake_delete_file d JOIN ducklake_data_file f
        ON d.data_file_id=f.data_file_id AND d.table_id=f.table_id
),
-- Resolve every catalog location which was valid during this file's interval.
-- Duplicate rows from a rename collapse below. No snapshot is counted as bytes.
locations AS (
    SELECT f.*, t.table_name, s.schema_name, t.path AS table_path,
           t.path_is_relative AS relative_table, s.path AS schema_path,
           s.path_is_relative AS relative_schema
    FROM all_files f
    JOIN ducklake_table t ON f.table_id=t.table_id
        AND t.begin_snapshot < coalesce(f.end_snapshot, 9223372036854775807)
        AND f.begin_snapshot < coalesce(t.end_snapshot, 9223372036854775807)
    JOIN ducklake_schema s ON t.schema_id=s.schema_id
        AND greatest(f.begin_snapshot,t.begin_snapshot) < coalesce(s.end_snapshot, 9223372036854775807)
        AND s.begin_snapshot < least(coalesce(f.end_snapshot,9223372036854775807),
                                     coalesce(t.end_snapshot,9223372036854775807))
), directories AS (
    SELECT *, CASE WHEN NOT relative_table THEN table_path ELSE
        rtrim(CASE WHEN relative_schema THEN rtrim($root, '/') || '/' || schema_path
                  ELSE schema_path END, '/') || '/' || table_path
        END AS directory
    FROM locations
)
SELECT DISTINCT file_id, table_id, schema_name, table_name, kind, begin_snapshot, end_snapshot,
       CASE WHEN path_is_relative THEN rtrim(directory, '/') || '/' || path
            ELSE path END AS object_path, file_size_bytes
FROM directories
LIMIT $cap
