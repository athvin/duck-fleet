# Reader cache and snapshot probe

Measure how many object payload bytes an independent DuckDB reader needs when
it opens a new cursor, observes a commit, or starts with an empty cache.

```sh
uv run --no-project --with duckdb==2.0.1 python prototypes/reader-routing/cache_probe.py > cache-probe.json
```

The default is three independent trials. Each uses a temporary DuckLake with
a SQLite WAL catalog, a writer, and read-only readers. The fixture serves
only the writer's immutable Parquet files through a loopback HTTP origin and
counts GETs, HEADs and response body bytes. Each DuckDB engine uses one thread.
Each scan checks its count and sum against the expected writer snapshot.

| Observation in each of three trials | Rows | GETs | Payload bytes |
| --- | ---: | ---: | ---: |
| New reader on the original snapshot | 800,000 | 8 | 3,974,338 |
| Fresh cursor on a warm reader | 800,000 | 0 | 0 |
| Transaction stays open across the writer's commit | 800,000 | 0 | 0 |
| Primed reader opens the new snapshot | 900,000 | 1 | 893,726 |
| Fresh cursor repeats the new snapshot | 900,000 | 0 | 0 |
| Empty reader opens the new snapshot | 900,000 | 9 | 4,868,064 |

The original sum was 399,850,660,889. After the writer appended 100,000 rows
the sum was 449,831,323,874. A second read-only reader saw that commit while
the first reader's open transaction still saw its original snapshot. Ending
the transaction exposed the new snapshot on the first reader as well.

These are engine and object-origin measurements. A comparison of DuckFleet
routing policies requires observing actual new session destinations, queue
interference under load, host allocation and storage pricing.

## Observe DuckFleet session placement

The `Disposable reader-cache observations` workflow starts a private Compose
project with a writer and two equivalent read-only workers in the same reader
pool. It keeps a session open to exercise the gateway's normal least-loaded
selection and checks the worker and session IDs in query history. It observes
a transaction across a writer commit, a new session on a warm worker and a
new session after restarting the idle second reader. The loopback TLS proxy
provides GET counts and response body bytes for the fixture's data files.
The artifact contains query timings and snapshot checks for every completed
scan. A terminal `complete` state also confirms session and schema cleanup.

On a host with Docker Compose, jq, OpenSSL and PyArrow, run the same trial
with `bash prototypes/reader-routing/run_gateway.sh "$PWD/reader-cache.json"`.
It creates its own Compose project, volumes, expiring viewer credential and
generated schema. The reader gateway binds to loopback port 18982 by default.

### Two matched hosted runs

Each run alternated four pairs of trials on new sales and inventory files. In every pair the sales reader already held the old snapshot, and the writer committed 100,000 new rows before the measured sessions opened. The hint saved eight Parquet GETs and 3,974,304 bytes in each of the eight pairs. All 64 measured queries returned the expected row count and sum. The active-query and worker-restart controls both opened their next session on the available sibling.

| Both runs, 32 fresh sessions per policy | Default | Workload hint |
| --- | ---: | ---: |
| Parquet GETs | 72 | 8 |
| Parquet bytes | 38,944,264 | 7,149,832 |
| Open through decoded result, median / p95 | 2,324 / 3,319 ms | 2,249 / 3,117 ms |
| Gateway queue, median / p95 | 5.91 / 9.89 ms | 6.57 / 9.44 ms |

Within each run the client p95 was 2,187 versus 1,879 ms and 3,354 versus 3,135 ms, respectively. These are nearest-rank estimates from 16 sessions per arm per run. The fixed two-reader test used an unmetered local object store. The observation windows totaled 123.32 seconds on the control and 122.45 seconds on the treatment, including the harness's worker-status and origin checks. A paid cost comparison requires host lifetime and applicable request and transfer charges. [First raw run](observations/46421516520-attempt-1.json) · [Independent repeat](observations/46421516520-attempt-2.json) · [Tested revision](https://github.com/athvin/duck-fleet/commit/f185b2ab541ba4ea8d0d0d8c2a2837a5434f5846)
