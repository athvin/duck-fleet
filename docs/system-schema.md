# Query operational metadata with SQL

DuckFleet exposes five version 1 relations: `duckfleet_system.query_history`,
`duckfleet_system.query_attempts`, `duckfleet_system.usage`, `duckfleet_system.compute_history`, and `duckfleet_system.model_runs`. They read the
authoritative platform PostgreSQL database through the gateway. They need no
execution worker, compute session, lake attachment, or additional service.

Use the CLI, HTTP, or pgwire with the explicit database `duckfleet_system`:

```sh
duckfleet system tables
duckfleet system describe query_history
duckfleet system sql 'SHOW TABLES' --format json
PGPASSWORD="$DUCKFLEET_TOKEN" psql -h localhost -p 5432 -d duckfleet_system
```

`GET /v1/system/schema` returns the authorized column catalog, including types,
nullability, units, descriptions, and whether access is readable, partially
masked, or masked. The checked-in [v1 contract](system-schema-v1.json) defines the
complete column set. `SHOW TABLES`, `DESCRIBE query_history`, and `SHOW COLUMNS
FROM query_history` provide SQL discovery. Discovery requires history or usage
read permission. It does not require query execution or a compute grant.

The ordinary pgwire database continues to execute warehouse SQL. System SQL is
a bounded inspection dialect: it cannot join user lake tables, access arbitrary
PostgreSQL tables, or fall back to a worker. DuckDB's ordinary `information_schema`
continues to describe the user catalog. Generic BI connection probes are not a
compatibility promise; use the documented queries and discovery statements.

## HTTP and result types

POST `/v1/system/query` with the usual bearer credential:

```json
{
  "contract_version": 1,
  "sql": "SELECT status, COUNT(*) AS runs FROM query_history WHERE accepted_at >= $1 AND accepted_at < $2 GROUP BY status",
  "parameters": ["2026-11-20T00:00:00Z", "2026-11-21T00:00:00Z"],
  "format": "json"
}
```

The CLI accepts repeated `--param` string arguments, which work for these UTC
bounds and request IDs. The Rust client's `Client::system_sql` accepts typed JSON
parameters. Pgwire supports simple SQL and parameterless unnamed extended
queries; bound pgwire parameters remain unsupported. Use UTC literals in psql.

JSON returns column descriptors and row arrays, plus `system_contract_version`,
`snapshot_at`, `namespace_id`, and `applied_bounds`. BIGINT and DECIMAL cells are
strings, preserving integers beyond JavaScript's exact range. NULL remains JSON
null; booleans and finite doubles retain their types. JSON-bearing columns are
opaque strings. Request `format: "arrow"` for typed Arrow IPC; its schema metadata
carries the same snapshot and bounds. Pgwire uses BIGINT, exact NUMERIC, and
TIMESTAMPTZ with an explicit offset. `SUM(BIGINT)` is DECIMAL(38,0), and
`AVG(BIGINT)` is DECIMAL(38,6), rounded by PostgreSQL to six decimal places.
An out-of-range result fails rather than silently losing precision.

## Useful queries

Each source requires its own explicit time window or request-ID filter. These
examples use bound parameters over HTTP/CLI. Substitute offset-bearing timestamp
literals in psql.

```sql
SELECT query_fingerprint, query_fingerprint_version,
       COUNT(*) AS runs, AVG(engine_elapsed_ms) AS average_engine_ms,
       AVG(queue_wait_ms) AS average_queue_ms
FROM duckfleet_system.query_history
WHERE accepted_at >= $1 AND accepted_at < $2
  AND query_fingerprint IS NOT NULL
GROUP BY query_fingerprint, query_fingerprint_version
ORDER BY average_engine_ms DESC LIMIT 50;

SELECT failure_kind, outcome, COUNT(*) AS attempts
FROM duckfleet_system.query_attempts
WHERE accepted_at >= $1 AND accepted_at < $2
  AND state = 'terminal' AND status <> 'succeeded'
GROUP BY failure_kind, outcome ORDER BY attempts DESC LIMIT 100;

SELECT owner_principal_name, model_id, rate_card_version,
       SUM(amount_micro_usd) AS amount_micro_usd
FROM duckfleet_system.usage
WHERE observed_at >= $1 AND observed_at < $2
GROUP BY owner_principal_name, model_id, rate_card_version
ORDER BY amount_micro_usd DESC LIMIT 100;

SELECT h.request_id, h.status, h.engine_elapsed_ms,
       u.event_id, u.amount_micro_usd, u.rate_card_version, u.source
FROM duckfleet_system.query_history h
LEFT JOIN duckfleet_system.usage u
  ON h.request_id = u.request_id
 AND u.observed_at >= $3 AND u.observed_at < $4
WHERE h.accepted_at >= $1 AND h.accepted_at < $2
ORDER BY h.history_id DESC LIMIT 100;
```

The LEFT JOIN retains requests without usage. One request can have several usage
events; summing history durations after such a join can double-count them. Missing
usage is not proof that work was free. Model and fingerprint grouping requires
SQL-read permission over all visible rows.

## Isolated pod usage and budgets

`duckfleet usage` reports the `compute` meter for statement engine time and
`isolated_reserved` for an isolated pod’s scheduled lifetime. The reserved
interval starts at the Kubernetes PodScheduled transition and ends when the
gateway confirms that the pod is gone. It includes startup, idle time, failed
opens after scheduling, and sessions that execute zero statements. Use the
reserved event’s `execution_id` to look up the pod’s `request_id` in compute
history. Both timestamps come from that same history row.

The gateway snapshots `DUCKFLEET_RESERVED_MICRO_USD_PER_UNIT_HOUR` and the
rate-card version when it reserves the pod. The default development rate is
100,000 micro-USD per normalized unit-hour. The charge uses the requested size
and rounds up to the next micro-USD. Operators can set this rate independently
of the engine rate. An installation that measures allocation without attaching
a price can configure it to zero. The rate is a deployment price estimate.
Historical worker-only observations lack a scheduled timestamp and a recorded
reserved-time rate. They remain available in compute history.

Prepaid budgets and per-job checks use engine charges. The reserved-time meter
reports allocation cost separately, including time before admission of the
first statement. Reservations, budget reconciliation, and historical engine
charges retain the existing prepaid accounting. The `page_summary` in
`duckfleet usage` shows both meter amounts and their combined total for the
returned page, in integer micro-USD formatted as decimal strings. The combined
amount includes two overlapping meters. For an entire reporting window use
`SUM(amount_micro_usd)` grouped by `meter_name` in system SQL.

## Engine profile metrics

A captured DuckDB 2.0.1 profile supplies query latency, cumulative rows scanned,
peak buffer memory and peak temporary-directory size. For returned rows,
DuckFleet uses the engine profile when available, then the recorded result row
count. A terminal failure that returned no rows has a count of zero.
`bytes_spilled` counts bytes the engine wrote to spill data. A nonzero value
means the work exceeded the available engine memory. An observed zero means
no spill. A missing profile or missing engine counter leaves this value NULL.
The history table, query detail and system SQL expose the counter. Schema 13
also fills the typed fields for retained, readable profile JSON.

A migration replay used the numeric profile fields and recorded result counts
from 63 retained `er-dev` statements. All 63 filled the five typed metrics and
the spill counter. The 61 `customer_ltv` records reached 30,000,200 scanned rows
and reported zero spill. The 30-million-row memory-tight statement reported
151,257,088 spilled bytes and a 232,325,120-byte peak temp directory. These
figures were read from query history after migrating a disposable PostgreSQL
copy of those observations.

## Session tags

Send a top-level `tags` object with `POST /v1/sessions`. Each session accepts up to
16 string pairs. Keys must contain 1–64 UTF-8 bytes and values may contain up to
256 UTF-8 bytes. Control characters are refused. Anyone who can read a history
or usage row can see its labels. Keep secrets out of tags.

```json
{"compute":{"pool":"small"},"tags":{"team":"finance","pipeline":"daily"}}
```

In a pgwire connection, set the labels before the first warehouse statement.
`RESET duckfleet.tags` clears them before the session opens.

```sql
SET duckfleet.tags TO '{"team":"finance","pipeline":"daily"}';
```

Filter by key and value, or supply only a key to match any row carrying that key.

```sh
duckfleet history --tag-key team --tag-value finance --format json
duckfleet usage --tag-key pipeline --tag-value daily
```

System SQL supports `tags ->> 'key'` in projections, filters, and grouping. A
missing key yields SQL NULL. To report engine time by team for a calendar month,
bind its UTC start and the start of the next month to this query.

```sql
SELECT tags ->> 'team' AS team, SUM(engine_elapsed_ms) AS engine_ms
FROM query_history
WHERE accepted_at >= $1 AND accepted_at < $2
GROUP BY tags ->> 'team';

SELECT SUM(amount_micro_usd) AS team_micro_usd
FROM usage
WHERE observed_at >= $1 AND observed_at < $2 AND tags ->> 'team' = 'finance';
```

## dbt model runs

`duckfleet_system.model_runs` has one row for each retained node execution with a
node ID, invocation ID and model run ID. Its key includes namespace and immutable
principal ownership. It excludes connection housekeeping without a run ID.
The time window selects runs by the first retained statement's `started_at`.
The result includes later statements in each selected run, even across midnight.
Statement retention and history-read permissions apply. Node, invocation and
model run IDs follow the same SQL-text masking rules as query history.

```sql
SELECT model_id, selected_mode, selected_cpu, statement_count, started_at,
       finished_at, status, failure_kind, engine_elapsed_ms, profile_cpu_seconds,
       bytes_read, bytes_written, peak_buffer_memory_bytes, engine_memory_limit_bytes,
       bytes_spilled, rows_inserted, rows_updated, rows_deleted, session_pod_ready_wait_ms
FROM duckfleet_system.model_runs
WHERE started_at >= $1 AND started_at < $2 AND invocation_id = $3
ORDER BY started_at;
```

The view also includes principal name and ID, session tags, selected pool,
container memory and disk limits, rows scanned, peak temporary-directory bytes
and the capacity/startup split of the pod wait. It sums additive observations,
takes memory and disk peaks, and counts each session's pod wait once. Absent
measurements remain NULL. A running statement keeps the run active. Otherwise
the latest unsuccessful statement determines its status and failure kind, so a
successful rollback cannot hide an earlier error. This status describes the
SQL statements. The DuckDB memory limit is available on newly started workers.
Use `DESCRIBE model_runs` for the column names and units.

A reporting dbt client sends its finalized node verdict and optional failure
count after execution. `dbt_status` and `dbt_failures` follow the SQL-read
scope of the node ID. A data test may have successful SQL and a dbt verdict of
`warn` or `fail`. An older or interrupted client leaves `dbt_status` as
`unknown` and its failure count as NULL. The verdict expires with its statement
history.

```sh
duckfleet history --invocation-id "$invocation" --dbt-status fail,warn
```

The filter returns one row per matching execution. Its default window is the
last 31 days. Supply both `--from` and `--to` as UTC timestamps to narrow the
window or read an earlier retained invocation.

The authenticated endpoint `POST /v1/dbt/results` accepts an `invocation_id`
and up to 100 `results`, each containing `model_id`, `model_run_id`, `status`
and an optional nonnegative `failures` count. A report only matches retained
history with the same namespace, owner and execution identifiers. The response
contains the count of distinct matched executions. Identical replays preserve
the original verdict. A conflicting verdict rejects the batch atomically.


## Isolated compute history

Every authorized isolated pod request gets one row, even if it never executes a
statement. List a UTC window with the CLI. The same columns are available over
HTTP system SQL and pgwire.

```sh
duckfleet system compute-history --param 2026-11-29T00:00:00Z --param 2026-11-30T00:00:00Z
```

`request_id` identifies the pod open request. Join on `session_id` to see its
statements. A refused open can have a NULL session ID. Each relation needs its own
time bound. A session's pod timestamps repeat on every joined statement.

```sql
SELECT c.pod_name, c.requested_at, c.ready_at, h.request_id, h.engine_elapsed_ms
FROM duckfleet_system.compute_history c
LEFT JOIN duckfleet_system.query_history h
  ON h.session_id = c.session_id AND h.accepted_at >= $1 AND h.accepted_at < $2
WHERE c.requested_at >= $1 AND c.requested_at < $2
ORDER BY c.requested_at LIMIT 100;
```

For new opens, `requested_at` precedes admission, `pod_created_at` comes from the
Kubernetes object, `started_at` is the scheduler's successful transition, and
`ready_at` comes from the Ready condition. `ended_at` records confirmed absence
or refusal before provisioning. Missing observations are NULL. `node_newly_added`
compares the scheduled node's registration time with the request time. The
optional operator manifest `infra/kubernetes/boundary/optional/node-metadata.yaml`
grants the gateway read access to individual nodes. Substitute the deployment
namespace for `${namespace}` before applying it. Node type and registration
time remain unknown if the cluster omits them or the gateway lacks access.

Migration imports retained evidence with `observation_source='worker_lifecycle'`.
For these older rows, readiness and retirement describe the worker process. Pod
allocation times and node facts were never recorded. Both sources follow the
configured history retention period and immutable principal ownership rules.

### Pod wait on statement rows

Each isolated statement repeats its session's `session_capacity_wait_ms`
(request to scheduling) and `session_pod_startup_ms` (scheduling to Ready).
`session_pod_ready_wait_ms` spans request to Ready and is also available for
retained worker lifecycles with both endpoint timestamps. The older worker
source lacks the scheduling split. `session_node_newly_added` follows the
node-registration observation in compute history. A later member reusing
an already allocated pod has zero physical provisioning wait and a warm node.
Persistent rows have NULL in all four fields.

**Count the pod wait once per session.** Group isolated statements by session,
take the maximum of their repeated pod wait, and sum their engine durations.
The resulting session subtotal covers observed provisioning and engine time.
A caller can also spend time in dbt, opening its worker connection, between
statements, and receiving results.

```sql
SELECT session_id, MAX(session_pod_ready_wait_ms) AS pod_wait_ms,
       SUM(engine_elapsed_ms) AS engine_ms
FROM duckfleet_system.query_history
WHERE accepted_at >= $1 AND accepted_at < $2 AND invocation_id = $3
GROUP BY session_id ORDER BY session_id;
```

### Statement types

`query_history.statement_type` records one of `select`, `create_table_as`,
`insert`, `update`, `delete`, `merge`, `other_ddl`, `transaction_control`,
`catalog_lookup`, `session_setting` or `other`. The HTTP and PostgreSQL paths
use the same bounded parser. An ordinary CTAS header can identify a table build
even when the query body exceeds the fingerprint parser's complexity limit.
Unrecognized statements and older records use `other`. These fields are available to readers who can see the history row.

`is_housekeeping` is true for transaction control, catalog lookups and session
settings. It describes the SQL operation, including equivalent statements sent
manually. Use `duckfleet history --hide-housekeeping` for the remaining work
or `duckfleet history --statement-type create_table_as` for table builds.

### Historical 16-model qualification

The er-dev invocation `01a225c8-e953-7090-85bf-9ae6a4b3ef16` ran on
2026-11-29 UTC. The gateway's system SQL and operator compute report identified
16 distinct dbt models, sessions, and isolated workers. A local PostgreSQL
schema-9 replay used their retained identifiers, dimensions, and lifecycle times.
The schema-10 migration returned the following rows. Request time here is the
recorded reservation time. Readiness is the worker process observation. The
old deployment did not capture Kubernetes scheduling or node-registration times.

| Model | Requested UTC | Ready UTC | Wait (s) |
| --- | --- | --- | ---: |
| fan_12 | 05:31:28.617388 | 05:31:50.295588 | 21.678 |
| fan_05 | 05:31:23.258582 | 05:31:50.313531 | 27.055 |
| fan_14 | 05:31:43.258324 | 05:31:54.562655 | 11.304 |
| fan_01 | 05:31:46.658447 | 05:31:58.995228 | 12.337 |
| fan_06 | 05:31:53.520302 | 05:32:04.949789 | 11.429 |
| fan_07 | 05:31:35.857924 | 05:32:07.995852 | 32.138 |
| fan_15 | 05:31:50.019124 | 05:32:12.931994 | 22.913 |
| fan_08 | 05:31:56.321294 | 05:32:12.957787 | 16.636 |
| fan_16 | 05:31:22.357942 | 05:32:14.807706 | 52.450 |
| fan_09 | 05:31:49.417553 | 05:32:15.77384 | 26.356 |
| fan_02 | 05:31:33.558661 | 05:32:20.786628 | 47.228 |
| fan_11 | 05:31:44.717077 | 05:32:22.811303 | 38.094 |
| fan_10 | 05:32:00.217644 | 05:32:30.305238 | 30.088 |
| fan_13 | 05:32:02.95883 | 05:32:32.690861 | 29.732 |
| fan_03 | 05:31:58.517621 | 05:32:38.497422 | 39.980 |
| fan_04 | 05:32:54.417594 | 05:32:59.604938 | 5.187 |

## Permissions, bounds, and freshness

The existing history/usage policy applies before predicates, joins, aggregation,
and limits. Own visibility uses immutable authenticated principal identity within
the configured namespace. Direct SQL/context/error/fingerprint/model projections
are NULL-masked where SQL-read permission is absent. Raw profiles require both
SQL-read and profile-read permission. Filtering, ordering, grouping, or aggregating
on sensitive columns requires permission covering every visible row. Fixed
numeric profile metrics need ordinary metadata visibility. No caller header,
SQL identifier, parameter, or context value selects an authorization identity.

The supported grammar includes SELECT, aliases, comparisons, AND/OR/NOT,
IS NULL, IN, COUNT/SUM/AVG/MIN/MAX, GROUP BY/HAVING/ORDER BY/LIMIT, and INNER/LEFT
joins on request identity (session identity for compute and query history) across at most three distinct relations. There are no
self joins, CTEs, subqueries, windows, arbitrary functions, casts, arithmetic,
CASE, OFFSET, EXPLAIN, DDL, or writes. Unsupported statements fail explicitly.
GROUP BY and ORDER BY use names or supported expressions, not numeric ordinals.

Every source needs a necessary time-bound conjunct of at most 31 days, or at most
100 explicit request IDs. An OR that can bypass the bound is rejected. A LEFT
JOIN's ON predicate may bound its right side, not its preserved left side. HTTP
may also supply `bounds` keyed by canonical relation name, with paired `from` and
`until`, or `request_ids`; unused envelope entries are rejected. Timestamps need
explicit offsets and at most microsecond precision. LIMIT does not bound source
input. Each source is capped at 50,000 eligible rows, or 100 when raw profiles are
selected, and at most 8 MiB of visible referenced text/JSON payloads. Sources that
emit text share a stricter 7 MiB allowance divided by the number of text output
occurrences; repeating a large column or emitting text from several sources
reduces that allowance before execution. This prevents one PostgreSQL result
row from multiplying a large payload beyond the gateway's buffer budget. Exceeding these limits
rejects the query; aggregate input is never silently truncated.

Results are limited to 10,000 rows and 8 MiB. SQL is at most 64 KiB, with additional
token, nesting, expression, and 32-output-column limits. Request bodies are at
most 256 KiB. Two admitted queries per gateway share no worker execution slot;
their memory permit remains held until the response is delivered or dropped.
Authentication has a separate bounded lane. The read deadline is three seconds
including body collection, authentication, parsing, database work, and encoding.
HTTP result delivery has a separate absolute five-second allowance. If response
bytes remain held past that deadline, the gateway closes the HTTP connection
and releases its buffered result and admission slot. This also closes other
streams sharing that HTTP/2 connection; use a separate connection for system
downloads when that matters. Completed delivery cancels the deadline, and other
API responses retain their existing behavior. Pgwire result writes are likewise
bounded to five seconds; password frames are limited before authentication to
8,192 token bytes.
Pgwire may perform a separate bounded authentication check after a permission
denial to decide whether the connection can remain open. Database spill is
limited to at most 16 MiB per gateway backend by administrator provisioning.
Closing a socket does not acknowledge that PostgreSQL stopped its query. An
abandoned read therefore retains its admission slot until the original deadline
plus the three-second database statement timeout, unless acknowledged COMMIT or
ROLLBACK releases it sooner. A canceled client can temporarily receive `capacity`
on replacement reads. This bounds cancellation churn under ordinary transport
and database timeout behavior; it is not distributed backend fencing.

Each result uses one read-only REPEATABLE READ snapshot for authorization, source
caps, and data. A subsequent statement sees current committed policy and data.
Existing HTTP history/usage cursors remain live keyset pages with their existing
500-row ceiling; they are not a reusable SQL snapshot. There is no result cache
or automatic retry. Reading system metadata creates no warehouse history or
usage record; permission denials produce bounded, best-effort audit events.

## Capture and upgrades

Schema 4 adds nullable observations without rewriting historical rows. Unknown
legacy dimensions remain NULL. Requested compute preserves omitted choices;
selected compute records the allocation actually chosen. Engine version is
captured from the worker. Query-shape fingerprints have their own version and
capture status; unsupported/large SQL can execute normally with a NULL shape.
The immutable request-deduplication fingerprints are unchanged.

Queue/preparation/lifecycle durations use documented database observations.
`engine_elapsed_ms` preserves the worker's monotonic execution and Arrow
serialization interval, excluding later profiling and settlement; usage
accounting start/end values retain their separate billing meaning. Numeric
profile metrics describe the captured profile, which may cover only the final
statement of a multi-statement warehouse request. Missing profiles are not zero
resource use. Usage stores saved pricing and attribution independently of
diagnostic history retention.

Follow the [quiesced upgrade instructions](../infra/README.md). Rerun database
provisioning to install the gateway spill limit, migrate to schema 4, and restart
compute. Runtime roles cannot repair their own grants or raise the spill limit.
System SQL reuses those constrained roles; no owner connection or raw platform
DSN is exposed to SQL users.

For a grouped dbt invocation, compute history has one physical row per pod.
The SQL-visible `group_name` identifies its group. `group_members` lists each
member's dbt node, session, tags, open time and close time. Query history has
one row per member statement, with its worker ID and group name. The group's
compute row supplies its one reserved-time charge. Member statements continue
to contribute their individual engine-time charges.


### Engine failures

`query_history.engine_error_class` exposes the DuckDB error category to readers
who can see the row. The error message stays under the SQL-text permission.
Resource failures use `out_of_memory` or `out_of_temp_disk` as their
`failure_kind`. Both have `retry_safe = false`. DuckDB can report the
`out_of_memory` class when spilling exhausts its temp directory. The failure
kind identifies that temp-disk limit. Parser and binder failures keep
`sql_error`. Use `duckfleet history --failure-kind out_of_temp_disk` to find
individual queries.

An interactive resource failure reports the session CPU, memory and disk. The
response includes the engine's measured usage and limit when available, or the
recorded profile peak. For the demo sort with a 1Gi disk, DuckDB reported
511.9 MiB used out of its 512.0 MiB spill allowance. With a sufficient grant,
the dbt response suggests setting `meta.platform.disk` to `2Gi`. Members of a
shared compute group change the group's declared size. A pgwire client can
open a new connection with `PGOPTIONS='-c duckfleet.cpu=1 -c duckfleet.memory=1Gi -c duckfleet.disk=2Gi'`.

The example doubles the exhausted dimension and keeps the other dimensions.
The worker checks the current principal's isolated grants and the configured
cluster CPU and memory ceilings. Set `DUCKFLEET_ISOLATED_MAX_CPU` and
`DUCKFLEET_ISOLATED_MAX_MEMORY` consistently on gateways and workers in a
custom deployment. The Helm chart distributes these values from
`isolatedCompute.maxCpu` and `isolatedCompute.maxMemory`. The original
scrubbed engine text remains in the authorized query detail for support.

```sql
SELECT date_trunc('day', accepted_at) AS day, failure_kind, count(*) AS failures FROM duckfleet_system.query_history WHERE accepted_at >= $1 AND accepted_at < $2 AND failure_kind IS NOT NULL GROUP BY date_trunc('day', accepted_at), failure_kind ORDER BY day, failure_kind
```

Day boundaries are UTC. Recognized classes include `parser`, `binder`,
`catalog`, `constraint`, `transaction`, `transaction_conflict`, `io`,
`out_of_memory`, `interrupted`, `conversion`, `out_of_range`, `invalid_input`,
`invalid_configuration`, `permission`, `dependency`, `serialization`,
`internal`, `http`, `connection`, `syntax`, `invalid_type`, `type_mismatch`,
`invalid_column`, `parameter_not_resolved`, `not_implemented`, `not_supported`,
`fatal`, `sequence` and `settings`. An unrecognized SQL error returns `other`.
An operation with no recorded engine error can have a null class.


### Rows affected by a statement

The `rows_inserted`, `rows_updated`, and `rows_deleted` columns count rows affected by
a completed write inside its transaction. A later rollback can undo those changes.
`result_rows` counts rows in the statement's result. For example, a CTAS that copies
30 million rows returns one count row and records 30 million in `rows_inserted`.
A MERGE records the number of rows routed to each action. Unused actions on a known
write have zero counts. Reads, older history, and statements with an unknown write
outcome have NULL counts. The same fields appear in query detail and `duckfleet history`.

### Client and gateway versions

Each history row identifies the application that submitted the statement.
HTTP clients report their product name and version through the first product
in their `User-Agent` header. PostgreSQL clients report `application_name`
in the startup packet and supply no version. Missing values and history from
before this feature read `unknown`. The accepting gateway records its own
release version, including the source revision in published EKS images.

Client names and versions are self-reported diagnostics. Access decisions
must use authenticated identity and policy. These fields are visible to
readers who can see the statement's metadata. To filter the CLI by the
exact application name, run `duckfleet history --client dbt-duckfleet`.
