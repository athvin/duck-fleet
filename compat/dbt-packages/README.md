# dbt package compatibility

A dbt project that installs popular packages with `dbt deps` and uses their
macros and tests against a DuckFleet gateway, on the persistent tier and on an
isolated pod (`models/isolated/`). DuckFleet dispatches package macros as
`duckfleet__`, then `duckdb__`, then `default__`, so packages' DuckDB
implementations apply as they are.

```sh
brew install athvin/duckfleet/dbt-duckfleet
DUCKFLEET_URL=https://... DUCKFLEET_TOKEN=... compat/dbt-packages/run.sh
```

## Support matrix

Last run: 2026-11-27, `duckfleet-demo` on EKS (er-dev), dbt-duckfleet 0.1.7
(dbt-oss 2.0.11), as a named `analyst` principal, 4 threads.

| Package | Version | Exercised | Result |
| --- | --- | --- | --- |
| dbt-labs/dbt_utils | 1.4.1 | `generate_surrogate_key`, `star`, `safe_divide`, `pivot` + `get_column_values`, `date_spine`, `union_relations`, `deduplicate`; tests `unique_combination_of_columns`, `equal_rowcount`, `fewer_rows_than`, `accepted_range`, `not_empty_string`, `expression_is_true`, `recency` | pass |
| metaplane/dbt_expectations | 0.10.10 | row counts, column set, value ranges, column type, regex, distinct count, increasing, column sum | pass |
| godatadriven/dbt_date | 0.21.0 | installed as a dbt_expectations dependency | pass |
| dbt-labs/audit_helper | 0.14.0 | `compare_queries` | pass |
| dbt-labs/codegen | 0.14.1 | `generate_model_yaml`, `generate_source` (with `table_names`), `generate_base_model` | pass |

### Storing test failures

The `audit_compare_queries` singular test sets `store_failures: true`.
The package build creates the audit schema and stores the rows returned by the
test. A passing test leaves an empty audit table. To store failure rows for
every test in an invocation, pass `--store-failures` to `dbt test` or `dbt build`.

The Kubernetes harness also checks a deliberately failing test with an isolated
pod and a failing test on the persistent tier. It creates the audit schema on
the first build, uses the existing schema on the second, checks the dbt result
for each node and reads back the exact stored row for each test.

### Test placement in CI

The hosted Kind lane runs `sized_order_amounts` (singular) and
`sized_unique_order_keys` (generic) with 1 CPU, 1 GiB memory and 2 GiB spill disk.
It reads each test's statement history for that invocation and checks the worker
ID, compute mode and selected size. The remaining tests run on persistent
workers. The Compose lane exercises the same two tests on its persistent pool.

### dbt features

| Feature | Since | Exercised | Result |
| --- | --- | --- | --- |
| Unit tests | dbt-duckfleet 0.1.16 | `region_spend_sums_each_region`: inline rows for two inputs and the expected output. `run.sh` also checks that a wrong expectation fails with dbt's row diff and that the lake gains no relation. | pass |
| Snapshots | dbt-duckfleet 0.1.14 | `customer_regions_check` (check) and `customer_regions_ts` (timestamp), both with `hard_deletes: invalidate`. `run.sh` re-runs them unchanged (no new rows), then changes one row and deletes another: the old version closes at the new version's `dbt_valid_from`, the deleted row closes, and no staging table is left. | pass |

Before 0.1.12 every unit test failed during schema inference with
`expect schema as string` and skipped the model under test (#251). In 0.1.12 to
0.1.15 a project with a unit test could fail an unrelated model whose render
phase opened a transaction, such as `dbt_utils.date_spine`, with `cannot start a
transaction within a transaction`. 0.1.16 fixes that.

Before 0.1.14 a snapshot ran once: its second run failed with `expect schema as
string`, or merged with no columns (#252).

## Known gaps

- **`dbt_utils.get_relations_by_pattern`, and anything built on it.** That
  includes `codegen.generate_source` without `table_names` and
  `dbt_utils.union_relations` over a pattern. Its default implementation reads
  `<database>.information_schema.tables`, and DuckDB has no database-qualified
  `information_schema`. This is the same on plain dbt-duckdb. Pass explicit
  relations or `table_names`.
- **Column types of seeds.** DuckDB infers CSV numbers as `DOUBLE`, so set
  `column_types` when a test such as `expect_column_values_to_be_of_type`
  expects a decimal.
