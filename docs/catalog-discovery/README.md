# Catalog discovery benchmark

The target is a single-host development deployment with DuckDB 2.0.1, the
released DuckFleet adapter and a PostgreSQL-backed DuckLake. The acceptance
limits below were set before collecting timings or comparing implementations.

* Target-schema listing must finish within 1.5 seconds at cold p95 and 750 ms
  at warm p95.
* Adding 256 unrelated relations or 64 unrelated snapshots must add no more
  than 250 ms to warm p95 listing time and no more than four PostgreSQL
  statements per lookup.
* Cold and warm dbt compile and build must keep returning the expected tables,
  views and relation types. Report their caller latency separately from the
  listing measurements.

The numerical limits apply to the recorded development deployment. PostgreSQL
commit time and connection counts are controls for interpreting the timings.

## Repeat the measurement

The Catalog discovery benchmark workflow runs the two sizes on separate
Ubuntu 24.04 hosts and uploads each baseline and comparison as JSON. To repeat
one size locally, choose a fresh Compose project starting with `dfcatalog` and
an unused loopback port. These commands use the released DuckFleet dbt binary
on the caller's PATH.

```sh
export COMPOSE_PROJECT_NAME=dfcatalogtrial256
export COMPOSE_FILE=compose.yaml:docs/catalog-discovery/compose.yaml
export DUCKFLEET_PORT=18080
docker compose build worker-small bucket-init object-store-tls
docker compose up -d --wait server
uv run --with pyarrow python docs/catalog-discovery/benchmark.py \
  --project "$COMPOSE_PROJECT_NAME" --port "$DUCKFLEET_PORT" \
  --unrelated-relations 256 --output baseline-256.json
uv run --with pyarrow python docs/catalog-discovery/compare.py \
  --project "$COMPOSE_PROJECT_NAME" --port "$DUCKFLEET_PORT" \
  --output comparison-256.json
```

Use a separate disposable project for zero unrelated relations. The fixture
creates a named analyst with a bounded compute grant, a fixed table, a quoted
view and an empty schema. Every method exercises the same gateway credential.
In the 256-object arm, half the unrelated objects are tables and half are views.
The 64 extra snapshots come from individual commits against the unrelated
table. dbt's own builds advance lake history, so each result also records the
actual snapshot count at measurement time.

A cold query is the first measured statement after a worker restart. Its warm
pair immediately follows on the same session. Cold and warm dbt commands run
in separate processes on the same worker. Each direct cell has ten repetitions
and each dbt cell has five. PostgreSQL calls and execution time come from
`pg_stat_statements` for the lake database. The platform database supplies the
sampler's controls, including the observed peak number of lake connections.
Session-open to close time measures reserved session time on the persistent
worker. The host also runs between measured windows.

The candidate comparison rotates the filtered information schema query, the
documented table/view functions and a constant read. It checks both relation
names and types after every lookup. [DuckDB metadata functions](https://duckdb.org/docs/2.0/sql/meta/duckdb_table_functions)
