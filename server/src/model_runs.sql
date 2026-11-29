WITH statements AS (
    SELECT h.namespace_id, {owner} AS owner_principal_id, h.principal AS owner_principal_name,
           h.context::jsonb #>> '{{dbt,node_id}}' AS model_id,
           h.context::jsonb #>> '{{dbt,invocation_id}}' AS invocation_id,
           h.context::jsonb ->> 'model_run_id' AS model_run_id,
           h.dbt_status, h.dbt_failures, h.history_id, h.accepted_at, h.finished_at, h.status, h.failure_kind, h.elapsed_ms,
           h.profile_cpu_seconds, h.profile_rows_scanned, h.peak_buffer_memory_bytes, h.peak_temp_dir_bytes,
           h.bytes_spilled, h.bytes_read, h.bytes_written, h.rows_inserted, h.rows_updated, h.rows_deleted,
           CASE WHEN h.placement::jsonb ->> 'engine_memory_limit_bytes' ~ '^[0-9]{{1,18}}$'
                THEN (h.placement::jsonb ->> 'engine_memory_limit_bytes')::bigint END AS engine_memory_limit_bytes,
           h.tags::text AS tags, d.selected_mode, d.selected_pool, d.selected_cpu,
           d.selected_memory_bytes, d.selected_disk_bytes, {sql_visible} AS sql_visible,
           pw.session_pod_ready_wait_ms, pw.session_capacity_wait_ms, pw.session_pod_startup_ms,
           ROW_NUMBER() OVER (
               PARTITION BY h.namespace_id, {owner}, h.principal, h.context::jsonb ->> 'model_run_id',
                   h.context::jsonb #>> '{{dbt,node_id}}', h.context::jsonb #>> '{{dbt,invocation_id}}', h.session_id
               ORDER BY h.accepted_at, h.history_id
           ) AS session_statement
    FROM {members} {enrichment} {wait}
)
SELECT namespace_id, owner_principal_id, owner_principal_name, invocation_id, model_id, model_run_id,
       COALESCE(MAX(dbt_status),'unknown') AS dbt_status, MAX(dbt_failures) AS dbt_failures,
       BOOL_AND(sql_visible) AS sql_visible, COUNT(*)::bigint AS statement_count,
       MIN(accepted_at) AS started_at,
       CASE WHEN COUNT(finished_at)=COUNT(*) THEN MAX(finished_at) END AS finished_at,
       (ARRAY_AGG(status ORDER BY (status='running') DESC, (status<>'succeeded') DESC,
                  accepted_at DESC, history_id DESC))[1] AS status,
       (ARRAY_AGG(failure_kind ORDER BY (status='running') DESC, (status<>'succeeded') DESC,
                  accepted_at DESC, history_id DESC))[1] AS failure_kind,
       CASE WHEN MIN(tags)=MAX(tags) THEN MIN(tags) END AS tags,
       CASE WHEN MIN(selected_mode)=MAX(selected_mode) THEN MIN(selected_mode) END AS selected_mode,
       CASE WHEN MIN(selected_pool)=MAX(selected_pool) THEN MIN(selected_pool) END AS selected_pool,
       CASE WHEN MIN(selected_cpu)=MAX(selected_cpu) THEN MIN(selected_cpu) END AS selected_cpu,
       CASE WHEN MIN(selected_memory_bytes)=MAX(selected_memory_bytes) THEN MIN(selected_memory_bytes) END AS selected_memory_bytes,
       CASE WHEN MIN(selected_disk_bytes)=MAX(selected_disk_bytes) THEN MIN(selected_disk_bytes) END AS selected_disk_bytes,
       CASE WHEN COUNT(engine_memory_limit_bytes)=COUNT(*) AND MIN(engine_memory_limit_bytes)=MAX(engine_memory_limit_bytes)
            THEN MIN(engine_memory_limit_bytes) END AS engine_memory_limit_bytes,
       SUM(elapsed_ms)::bigint AS engine_elapsed_ms, SUM(profile_cpu_seconds) AS profile_cpu_seconds,
       SUM(profile_rows_scanned)::bigint AS profile_rows_scanned, MAX(peak_buffer_memory_bytes) AS peak_buffer_memory_bytes,
       MAX(peak_temp_dir_bytes) AS peak_temp_dir_bytes, SUM(bytes_spilled)::bigint AS bytes_spilled,
       SUM(bytes_read)::bigint AS bytes_read, SUM(bytes_written)::bigint AS bytes_written,
       SUM(rows_inserted)::bigint AS rows_inserted, SUM(rows_updated)::bigint AS rows_updated,
       SUM(rows_deleted)::bigint AS rows_deleted,
       SUM(session_pod_ready_wait_ms) FILTER (WHERE session_statement=1)::bigint AS session_pod_ready_wait_ms,
       SUM(session_capacity_wait_ms) FILTER (WHERE session_statement=1)::bigint AS session_capacity_wait_ms,
       SUM(session_pod_startup_ms) FILTER (WHERE session_statement=1)::bigint AS session_pod_startup_ms
FROM statements
GROUP BY namespace_id, owner_principal_id, owner_principal_name, invocation_id, model_id, model_run_id
