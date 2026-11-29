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

The Catalog discovery benchmark workflow runs both sizes on each of two
Ubuntu 24.04 hosts, in opposite order. It uploads each baseline and comparison
as JSON. To repeat
one size locally, choose a fresh Compose project starting with `dfcatalog` and
an unused loopback port. These commands use the released DuckFleet dbt binary
on the caller's PATH.

```sh
export COMPOSE_PROJECT_NAME=dfcatalogtrial256
export COMPOSE_FILE=compose.yaml:docs/catalog-discovery/compose.yaml
export DUCKFLEET_PORT=18080
docker compose build worker-small bucket-init object-store-tls
docker compose up -d --wait server
UNRELATED=256 DBT_BIN="$(command -v dbt)" docs/catalog-discovery/run.sh
```

The runner extracts the matching Linux harness from the worker image. On macOS, build the server locally and set `CATALOG_HARNESS` to that executable. Raw samples are written to `artifacts/catalog`.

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

## Results on dedicated runners

The first qualification ran adapter v0.1.9 with DuckDB 2.0.1. It collected 240
baseline samples and 120 comparison samples. Both sizes passed the declared
latency and database-work limits, including the build's check of the
materialized view. [CI measurements](https://github.com/athvin/duck-fleet/actions/runs/46249190163) · [Per-cell measurements](baseline.csv)

| Unrelated relations | Extra snapshots | Cold list p50 / p95 (ms) | Warm list p50 / p95 (ms) | Median lake calls cold / warm |
| ---: | ---: | ---: | ---: | ---: |
| 0 | 0 | 365 / 555 | 323 / 528 | 16 / 14 |
| 0 | 64 | 374 / 756 | 287 / 332 | 16 / 14 |
| 256 | 0 | 259 / 277 | 165 / 272 | 16 / 14 |
| 256 | 64 | 261 / 350 | 166 / 227 | 16 / 14 |

The two unrelated-relation sizes ran on different hosts. Both the constant read
and the catalog lookup were faster on the 256-relation host. Each snapshot
comparison ran on the same host. Adding the 64 commits increased the actual
snapshot count from 12 to 96 including dbt's intervening builds. The PostgreSQL
sampler observed one lake connection in every cell. Commit p50/p95 was 295/555
ms on the zero-relation host and 203/344 ms on the 256-relation host.

Compile issued one schema listing per command and build issued two. Both used
the relation cache for the explicit model lookup and issued zero direct
relation-type statements. The separate direct type probes exercised that
fallback. Across all cells, median cumulative reserved session time per compile
ranged from 1.17 to 2.15 seconds and per build from 10.43 to 15.93 seconds.
Concurrent sessions can overlap. The benchmark made no EC2 cost estimate.

Keep the filtered information-schema implementation on this deployment. The
supported table/view functions returned the same objects and used the same 16
cold and 14 warm lake calls. Each implementation had the lower warm p95 on one
of the two hosts. A separate loaded workstation exceeded the warm latency
target with either query shape, so it warrants a separate request-latency
investigation. The published limits apply to the dedicated development fixture.


The Rust harness repeated both sizes on separate hosts. Every cold and warm
cell passed the absolute limit. The warm p95 with zero extra snapshots rose
from 257 to 576 ms across the two hosts, exceeding the 250 ms growth threshold.
PostgreSQL calls stayed at 14. The workflow now runs both sizes on each host in
opposite order so the growth check compares the same machine. [Rust harness measurements](https://github.com/athvin/duck-fleet/actions/runs/46250195605)

The crossover repeated each table-count comparison within one runner. Both hosts
met the 1,500 ms cold and 750 ms warm listing targets. Adding 256 unrelated
relations changed warm p95 by at most +199 ms, below the 250 ms growth limit.
The largest increase from adding 64 snapshots within a table-count arm was
84 ms. Each baseline listing made 16 PostgreSQL calls cold and 14 warm. Each
cell contains ten listings at each temperature. [Paired measurements](https://github.com/athvin/duck-fleet/actions/runs/46252867263) · [All crossover stages](crossover.csv)

| Host order | Extra snapshots | Warm p95 at 0 unrelated | Warm p95 at 256 unrelated | Change |
| --- | ---: | ---: | ---: | ---: |
| 0 then 256 | 0 | 361 ms | 264 ms | −98 ms |
| 0 then 256 | 64 | 266 ms | 217 ms | −49 ms |
| 256 then 0 | 0 | 235 ms | 434 ms | +199 ms |
| 256 then 0 | 64 | 320 ms | 230 ms | −90 ms |
