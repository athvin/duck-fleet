#!/usr/bin/env bash
# A paired arm gets a fresh local node, database, catalog, object store and worker caches.
set -euo pipefail
[[ "${GITHUB_ACTIONS:-}" == true && "${DUCKFLEET_KIND_CLUSTER:-}" == duckfleet-handoff ]]
[[ "${PGHOST:-}" == 127.0.0.1 && "${PGDATABASE:-}" == physical_dispatch ]]
ctx=kind-duckfleet-handoff
ns=duckfleet-dev
kube=(kubectl --context "$ctx" --namespace "$ns")
evidence="$PWD/artifacts/kind/paired"
mkdir -p "$evidence"
control=$(mktemp -d "$RUNNER_TEMP/pilot-pairs.XXXXXX")
dbt="$RUNNER_TEMP/observed-dbt/dbt"
images=(duckfleet-worker:local duckfleet-dbt:local duckfleet-s3:local)
image_ids() {
  docker image inspect "${images[@]}" |
    jq -ec '[.[] | .Id as $id | .RepoTags[] |
      select(. == "duckfleet-worker:local" or . == "duckfleet-dbt:local" or . == "duckfleet-s3:local") |
      {key:.,value:$id}] | from_entries | select(length == 3 and all(.[];test("^sha256:[0-9a-f]{64}$")))'
}
jq -n --arg candidate "$(git rev-parse HEAD)" --arg server_tree "$(git rev-parse HEAD:server)" \
  --arg kind_version "$(kind version)" --argjson images "$(image_ids)" \
  '{candidate:$candidate,server_tree:$server_tree,kind_version:$kind_version,images:$images}' > "$control/source.json"
docker run --rm --network none --user "$(id -u):$(id -g)" \
  -e HOME=/tmp -e UV_CACHE_DIR=/tmp/uv-cache -e GITHUB_RUN_ID -e GITHUB_RUN_ATTEMPT \
  -v "$PWD/prototypes/prewarm:/trial:ro" -v "$evidence:/evidence" -v "$dbt:/dbt:ro" \
  -v "$control/source.json:/source.json:ro" ghcr.io/astral-sh/uv:0.9.13-python3.12-bookworm-slim \
  uv run --offline --no-project /trial/pilot_manifest.py /evidence /dbt /source.json > "$control/plan.tsv"
PGPASSWORD=postgres-fixture psql -X -U postgres -v ON_ERROR_STOP=1 -c "CREATE ROLE trial LOGIN PASSWORD 'trial-fixture'"
job_started=$(cat "$RUNNER_TEMP/prewarm-job-start")
first=true
while IFS=$'\t' read -r block policy; do
  [[ "$block" =~ ^([1-9]|10)$ && "$policy" =~ ^(jit|on-demand)$ ]]
  if (( $(date +%s) - job_started >= 130 * 60 )); then
    jq -n --arg policy "$policy" --argjson block "$block" \
      '{block:$block,policy:$policy,status:"unobserved",reason:"predeclared runner time limit"}' \
      > "$evidence/block-${block}-$policy-exit.json"
    continue
  fi
  if [[ "$first" != true ]]; then
    DUCKFLEET_PREBUILT_IMAGES=1 DUCKFLEET_KEEP_CLUSTER=true DUCKFLEET_K8S_PART=setup make test-k8s
  fi
  first=false
  jq -e --argjson observed "$(image_ids)" '.images == $observed' "$evidence/frozen-pilot.json" >/dev/null
  kind get kubeconfig --name duckfleet-handoff > "$control/config"
  chmod 600 "$control/config"
  "${kube[@]}" get configmap duckfleet-isolated-pod -o json |
    jq -ec '.data["pod.json"] | fromjson | select((.spec.readinessGates // [] | length) == 0) |
      .spec.readinessGates = [{conditionType:"trial.duckfleet.dev/Dispatched"}] | {data:{"pod.json":tojson}}' > "$control/gate.json"
  "${kube[@]}" patch configmap duckfleet-isolated-pod --type merge --patch-file "$control/gate.json"
  "${kube[@]}" set env deployment/server DUCKFLEET_ISOLATED_READY_SECONDS=150
  "${kube[@]}" rollout status deployment/server --timeout=180s
  # All names come from the fixed manifest above and are unique to this job.
  schema="pilot_${block}_${policy//-/_}"
  PGPASSWORD=postgres-fixture psql -X -U postgres -v ON_ERROR_STOP=1 -c "CREATE SCHEMA $schema AUTHORIZATION trial"
  result=0
  PGUSER=trial PGPASSWORD=trial-fixture PGOPTIONS="-c search_path=$schema,pg_catalog" \
    bash scripts/ci/kind-with-gateway.sh "$ctx" "$ns" "$control" \
      docker run --rm --network host --user "$(id -u):$(id -g)" \
        -e DUCKFLEET_URL -e DUCKFLEET_TOKEN -e DUCKFLEET_KIND_CLUSTER -e HOME=/tmp -e UV_CACHE_DIR=/tmp/uv-cache \
        -e PGHOST -e PGPORT -e PGDATABASE -e PGUSER -e PGPASSWORD -e PGOPTIONS \
        -e KUBECONFIG=/kind/config -v "$control/config:/kind/config:ro" \
        -v "$(command -v kubectl):/usr/local/bin/kubectl:ro" -v "$dbt:/usr/local/bin/dbt:ro" \
        -v "$PWD/prototypes/prewarm:/repo/prototypes/prewarm:ro" \
        -v "$PWD/docs/client-timing:/repo/docs/client-timing:ro" -v "$evidence:/evidence" \
        ghcr.io/astral-sh/uv:0.9.13-python3.12-bookworm-slim \
        uv run --quiet --no-project --with pyarrow==25.0.1 --with 'psycopg[binary]==3.3.4' --with kubernetes==33.1.0 \
        /repo/prototypes/prewarm/pilot_smoke.py /evidence --block "$block" --policy "$policy" || result=$?
  jq -n --arg policy "$policy" --argjson block "$block" --argjson exit "$result" \
    '{block:$block,policy:$policy,fixture_exit:$exit}' > "$evidence/block-${block}-$policy-exit.json"
  # A failed timing/SQL assertion remains a failed arm. Destroy its cluster and
  # start the next registered arm with a fresh catalog. Never rerun that arm.
done < "$control/plan.tsv"
