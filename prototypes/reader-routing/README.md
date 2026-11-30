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
