#!/usr/bin/env bash
# Prove popular dbt packages work against a DuckFleet gateway (#216):
# install them, build models and tests that use their macros on both the
# persistent tier and an isolated pod, then run codegen's introspective macros.
#
#   DUCKFLEET_URL=... DUCKFLEET_TOKEN=... compat/dbt-packages/run.sh
#
# Needs the DuckFleet dbt (`brew install athvin/duckfleet/dbt-duckfleet`).
# CI runs it in the harness's dbt image: `make test-dbt-packages`.
set -euo pipefail
cd "$(dirname "$0")"
: "${DUCKFLEET_TOKEN:?set DUCKFLEET_URL and DUCKFLEET_TOKEN for the gateway}"
dbt=(dbt --profiles-dir .)

"${dbt[@]}" deps
# DUCKFLEET_COMPAT_ISOLATED=false where the gateway has no isolated compute.
if [[ ${DUCKFLEET_COMPAT_ISOLATED:-true} == true ]]; then
  build_vars='{isolated: true}'
else
  build_vars='{isolated: false, sized_test_platform: {tags: {suite: package-compat}}}'
fi
"${dbt[@]}" build --full-refresh --vars "$build_vars"
if [[ ${DUCKFLEET_VERIFY_PACKAGE_TAGS:-false} == true ]]; then
  duckfleet-server --dbt-package-tags
fi

# Unit tests (#251): the build above ran region_spend_sums_each_region. A wrong
# expectation must fail with dbt's row diff rather than an internal error, and no
# unit test may leave a relation behind in the lake.
relations_before=$("${dbt[@]}" show --inline "select count(*) as n from information_schema.tables where table_catalog = 'lake' and table_schema like 'package_compat%'" --output json | grep -o '"n": *[0-9]*' | grep -o '[0-9]*$')
sed 's/orders: 1, spend: 1.25/orders: 1, spend: 9.99/' models/unit_tests.yml > models/unit_tests.yml.wrong
mv models/unit_tests.yml models/unit_tests.yml.right && mv models/unit_tests.yml.wrong models/unit_tests.yml
wrong=$("${dbt[@]}" test --select test_type:unit 2>&1) && { mv models/unit_tests.yml.right models/unit_tests.yml; echo "a wrong unit-test expectation passed" >&2; echo "$wrong" >&2; exit 1; }
mv models/unit_tests.yml.right models/unit_tests.yml
grep -q "differ" <<< "$wrong" || { echo "a failing unit test did not print dbt's row diff" >&2; echo "$wrong" >&2; exit 1; }
relations_after=$("${dbt[@]}" show --inline "select count(*) as n from information_schema.tables where table_catalog = 'lake' and table_schema like 'package_compat%'" --output json | grep -o '"n": *[0-9]*' | grep -o '[0-9]*$')
[ "$relations_before" = "$relations_after" ] || { echo "a unit test left relations behind: $relations_before before, $relations_after after" >&2; exit 1; }

# Snapshots (#252): the build above took each snapshot's first version. An
# unchanged re-run must add no rows. Then customer 1 moves region and customer 3
# is deleted. The next run must close customer 1's old version at its new
# version's valid-from, add the new version, and close customer 3 (hard_deletes:
# invalidate).
vars="{isolated: ${DUCKFLEET_COMPAT_ISOLATED:-true}}"
scalar() { "${dbt[@]}" show --inline "$1" --output json | grep -o '"v": *[^,}]*' | sed 's/"v": *//; s/"//g'; }
"${dbt[@]}" snapshot --vars "$vars"
for snap in customer_regions_check customer_regions_ts; do
  rows=$(scalar "select count(*) as v from {{ ref('$snap') }}")
  [ "$rows" = 3 ] || { echo "$snap: an unchanged re-run left $rows rows, expected 3" >&2; exit 1; }
done
"${dbt[@]}" run --select customer_regions --vars "{isolated: ${DUCKFLEET_COMPAT_ISOLATED:-true}, snapshot_round: 2}"
"${dbt[@]}" snapshot --vars "$vars"
for snap in customer_regions_check customer_regions_ts; do
  summary=$(scalar "select string_agg(customer_id || ':' || region || ':' || case when dbt_valid_to is null then 'open' else 'closed' end, ' ' order by customer_id, region) as v from {{ ref('$snap') }}")
  [ "$summary" = "1:east:open 1:north:closed 2:south:open 3:west:closed" ] || { echo "$snap after the change: $summary" >&2; exit 1; }
done
window=$(scalar "select count(*) as v from {{ ref('customer_regions_ts') }} o join {{ ref('customer_regions_ts') }} n on n.customer_id = o.customer_id and o.region = 'north' and n.region = 'east' where o.dbt_valid_to = n.dbt_valid_from and n.dbt_valid_from = timestamp '2026-02-01 00:00:00'")
[ "$window" = 1 ] || { echo "customer_regions_ts: the old version does not close at the new version's valid-from" >&2; exit 1; }
leftover=$(scalar "select count(*) as v from information_schema.tables where table_catalog = 'lake' and table_schema like 'package_compat%' and table_name like '%dbt_tmp%'")
[ "$leftover" = 0 ] || { echo "a snapshot left $leftover staging tables behind" >&2; exit 1; }

# codegen reads the catalog back through the adapter's introspection.
yaml=$("${dbt[@]}" run-operation codegen.generate_model_yaml --args '{"model_names": ["orders_enriched"]}')
grep -q "name: order_key" <<< "$yaml" || { echo "codegen.generate_model_yaml did not list order_key" >&2; echo "$yaml" >&2; exit 1; }
# table_names is required on DuckDB: without it codegen discovers tables through
# dbt_utils.get_relations_by_pattern, which reads <database>.information_schema,
# and DuckDB has no database-qualified information_schema (a dbt_utils gap on
# DuckDB generally, not DuckFleet-specific). See README.md.
source=$("${dbt[@]}" run-operation codegen.generate_source --args '{"schema_name": "package_compat", "database_name": "lake", "table_names": ["orders", "orders_enriched"], "generate_columns": true}')
grep -q "name: orders_enriched" <<< "$source" || { echo "codegen.generate_source did not find orders_enriched" >&2; echo "$source" >&2; exit 1; }
base=$("${dbt[@]}" run-operation codegen.generate_base_model --args '{"source_name": "package_compat", "table_name": "orders"}')
grep -q "amount" <<< "$base" || { echo "codegen.generate_base_model did not list amount" >&2; echo "$base" >&2; exit 1; }
echo "PASS: dbt_utils, dbt_expectations, audit_helper, codegen, unit tests and snapshots on DuckFleet"

