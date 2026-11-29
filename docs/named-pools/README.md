# Named persistent pools for dbt models

The DuckFleet adapter accepts a pool name in a node's `meta.platform.pool`.
CPU, memory and disk alongside a pool select a persistent worker meeting those
minimums. A size alone requests an isolated worker. The server resolves the
pool from the deployment registry and verifies the principal's authorization.

```yaml
models:
  my_project:
    marts:
      +meta: {platform: {pool: interactive, cpu: 1, memory: 1Gi, disk: 2Gi}}
```

## EKS comparison

Project `placement_a` used the existing `small` pool in er-dev on 29 November
2026 UTC. Both arms requested one CPU, 1Gi of memory and 2Gi of disk, used one
dbt thread and ran with the same principal. A pre-hook created a temporary
table. The model read it while aggregating 9 million rows. The post-hook read
back the materialized table. All 20 builds returned 9,000,000 rows counted and
the checksum 431,998,866. All seven statements of each node used one session
and the requested placement. Each pooled model started zero isolated workers.
Each isolated model used one new worker.

The idle cases had no offered background queries. The busy cases added two
sessions continuously aggregating 45 million integers on the named pool. Each
of five rounds alternated the ordering of the modes and idle/busy cases. The
p95 uses nearest rank, so it is the largest observation among the five.
Statement queue time sums selected minus queued across a model's seven
statements. dbt model time comes from `run_results.json`. Caller time includes
the dbt process startup and project work.

| Offered load | Placement | Model p50 / p95, s | Caller p50 / p95, s | Statement queue p50 / p95, ms | Mean full-window host-min/build |
| --- | --- | ---: | ---: | ---: | ---: |
| Idle | small pool | 11.71 / 12.40 | 20.19 / 21.36 | 82.49 / 84.28 | 0.917 |
| Idle | Isolated | 22.20 / 23.51 | 34.63 / 37.23 | 85.20 / 120.31 | 0.923 |
| Busy | small pool | 17.79 / 19.23 | 30.60 / 31.06 | 205.78 / 245.29 | 0.975 |
| Busy | Isolated | 26.31 / 30.09 | 43.97 / 48.58 | 84.64 / 88.14 | 1.219 |

The slowest caller finished 52.60 seconds after its observation window opened.
Every case therefore used **0.917 host-minutes per build in the same 55-second
window**. All 269 paired Kubernetes and EC2 observations saw the same running
on-demand m6a.xlarge. The full windows include result verification, schema
cleanup, background drain and at least four seconds after drain. Their different
lengths account for the last column. Busy pooled windows completed 420
background statements in total and busy isolated windows completed 572.

Choosing the existing pool reduced median caller time by 14.44 seconds idle and
13.37 seconds under this offered load. Contention increased the pooled model's
median queue time by 123 ms. These trials established a latency benefit on the
measured host. The matched host-minute difference was zero. [Per-build measurements](eks.csv)

## Second project and pressure limit

Project `placement_b` selected an independently configured `interactive` pool on
a single local Kind node. It ran the same model, hooks, resource shape and
two-session background workload as `placement_a`. All 20 confirmation builds
returned the same checksum. The seven model and hook statements shared one
session in every run. Every isolated build used one isolated worker. Every
pooled model used the named worker. The 404 successful node observations saw
one local node throughout. [Per-build measurements](kind.csv)

| Offered load | Placement | Model p50 / p95, s | Caller p50 / p95, s | Statement queue p50 / p95, ms |
| --- | --- | ---: | ---: | ---: |
| Idle | interactive pool | 12.68 / 16.11 | 19.91 / 25.42 | 451.27 / 539.96 |
| Idle | Isolated | 24.48 / 115.71 | 37.37 / 137.98 | 518.92 / 3130.83 |
| Busy | interactive pool | 15.93 / 17.79 | 29.39 / 30.74 | 1761.52 / 3852.45 |
| Busy | Isolated | 28.58 / 63.70 | 46.67 / 94.12 | 449.98 / 1092.85 |

In the busy pool, the median caller waited 9.48 seconds longer than in the idle
pool, and median cumulative statement-queue time rose by 1.31 seconds. Busy
pooled windows completed 414 background statements and busy isolated windows
completed 528. The longest isolated caller took 137.98 seconds during a period
of host contention. Local node uptime gives no EC2 billing evidence.

The initial four-case pilot had three successful builds. One busy pooled build
expired in the statement queue before engine execution. The gateway restarted
under host load, and the cleanup request returned HTTP 503. The disposable
schema was subsequently removed. That pilot failure is separate from the 20
confirmation runs. At this pressure the existing pool could fail its queue
deadline. An operator with a similar workload can use queue history and the
caller's deadline to decide which models to place there.

A real gateway returned HTTP 400 `invalid_request` for an unknown pool and for a
request exceeding the pool's CPU. A named analyst without a compute grant
received HTTP 403 `forbidden`. Scaling the disposable pool to zero produced
HTTP 503 `no_ready_worker`. Each refusal returned no session. After restoring
its one worker, a new session selected `pool-interactive-0`.

## Repeat a comparison

Use the DuckFleet dbt release with named-pool support. Configure a gateway and
an authorized credential in `DUCKFLEET_URL` and `DUCKFLEET_TOKEN`. The named
pool and the isolated shape must support 1 CPU, 1Gi memory and 2Gi disk.
This example runs a single placement. Repeat with each mode and load and
alternate their order across rounds.

```sh
uv run --with pyarrow python docs/named-pools/trial.py \
  --pool interactive --project placement_b --mode pool --load busy \
  --output placement-b-busy-pool.json
```

The driver removes its unique fixture schema after checking the output. Record
host lifecycle observations throughout the window for a host-cost comparison.
[Host-cost measurement and accounting](../host-cost/README.md)
