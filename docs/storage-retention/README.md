# DuckLake storage retention preview

The operator report takes one consistent, read-only catalog sample and reconciles
the distinct object paths with an independent inventory. It reports current
bytes, bytes reachable only from historical snapshots, files awaiting physical
cleanup, and untracked objects. The retention cutoff always keeps the head
snapshot. A historical file becomes potentially reclaimable only when the
proposed set of retained snapshots releases its last reference. The preview
also reports the contribution by stable table ID, including names observed in
the catalog. A file attributed to several tables goes in a shared bucket.

## Measured on DuckDB 2.0.1

The trial used PostgreSQL 17.6, DuckLake format 1.1 and RustFS 1.0.4. DuckDB
wrote two tables with 60,000 and 200,000 rows, then deleted every seventh row
of the second table and replaced its contents with 180,000 rows. A third
table contained one inlined row. The bucket also contained a separate 16-byte
object. Each inventory came from paginated S3 ListObjectsV2. An independent
check compared every retained snapshot's public file listing with those
object sizes. [DuckLake file listing](https://ducklake.select/docs/stable/duckdb/metadata/list_files)

| Stage | Current bytes | History-only bytes | Pending bytes | Untracked bytes | Potentially reclaimable bytes |
| --- | ---: | ---: | ---: | ---: | ---: |
| Baseline | 2,642,905 | 0 | 0 | 16 | 0 |
| Partial delete | 2,758,854 | 0 | 0 | 16 | 0 |
| Rewrite, keep head | 2,402,853 | 2,517,750 | 0 | 16 | 2,517,750 |
| Same objects, keep history | 2,402,853 | 2,517,750 | 0 | 16 | 0 |
| Historical snapshots expired | 2,402,853 | 0 | 2,517,750 | 16 | 0 |
| Physical cleanup complete | 2,402,853 | 0 | 0 | 16 | 0 |

All 2,517,750 historical bytes belonged to `main.churn`, including the previous
data object and its delete file. A delete file's useful lifetime ends when
either it or its parent data file becomes invisible. The untouched table's
241,104-byte object appeared in multiple snapshot listings and counted once.
Expiry queued two objects and freed zero bytes. Cleanup removed both and left
the unrelated object intact. Compression and delete-file sizes can vary between
runs. [DuckLake data file intervals](https://ducklake.select/docs/stable/specification/tables/ducklake_data_file) · [File cleanup](https://ducklake.select/docs/stable/duckdb/maintenance/cleanup_of_files)

## Run the report

Use `DUCKLAKE_METADATA` for a PostgreSQL connection string supplied by your
operator environment, or for the path to a DuckDB metadata database. The
connection needs read access to the metadata schema and its registered
inline tables. The report opens its own read-only connection and transaction.
Supply the independent inventory as JSON. Its root must match the catalog's
data path and its timestamp must have a UTC offset.

```json
{
  "observed_at": "2026-11-29T09:00:00Z",
  "root": "s3://example/lake/",
  "objects": [{"path": "s3://example/lake/main/orders/sample.parquet", "bytes": 1234}]
}
```

```sh
uv run --with 'duckdb==2.0.1' python docs/storage-retention/report.py sample \
  --backend postgres --schema public --inventory inventory.json \
  --retain-since 2026-11-22T00:00:00Z > sample.json
```

`object_bytes` uses observed inventory sizes. Diagnostics list missing objects,
unknown catalog sizes and differing sizes separately. Pending paths receive
their sizes from the inventory. The inline section checks which registered
metadata tables contain rows. PostgreSQL storage for inlined rows and indexes
is outside object storage. Sample timestamps expose inventory age. A changing
bucket can yield mismatches while the catalog transaction and inventory are
taken at different times. Repeat the sample before acting on a discrepancy.

The sampler limits rows per projection to 200,000 by default. Set `--limit`
lower for a smaller deployment. It interrupts a catalog sample after 120
seconds and rejects incomplete file mappings or oversized projections. A
missing file has no verified physical byte count. An untracked path has no
verified ownership and contributes zero reclaimable bytes.

## Integrate physical usage over time

Collect samples at a fixed interval and pass a maximum gap. Each observed
object-byte value applies from that sample until the next sample. Oversized
gaps, stale inventories, and intervals starting with unresolved inventory
discrepancies appear as unsampled time. The optional rate uses USD per GiB-day.
The estimate covers the inventoried objects during the covered intervals.
Requests, transfer, object versions absent from the inventory, minimum-duration
fees and metadata database charges are outside the estimate.

```sh
uv run --with 'duckdb==2.0.1' python docs/storage-retention/report.py integrate \
  --max-gap-seconds 900 sample-*.json
```

## Reproduce the fixture

```sh
docs/storage-retention/s3-trial.sh --output /tmp/retention-samples.json
```

The script creates a uniquely named Compose project, a fresh PostgreSQL database
and an S3-compatible bucket on loopback. The fixture performs the write,
expiry and cleanup stages there, then removes the project's containers and
volumes. To run the same assertions with file storage and a private temporary
catalog, use the following command.

```sh
uv run --with 'duckdb==2.0.1' python docs/storage-retention/fixture.py
```
