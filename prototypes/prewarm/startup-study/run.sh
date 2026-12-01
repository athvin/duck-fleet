#!/usr/bin/env bash
# The workflow gives each sample its own Kind cluster and local PostgreSQL service.
set -euo pipefail
sample=${1:?sample number required}
case "$sample" in
  1|3) arms=(stock faster) ;;
  2|4) arms=(faster stock) ;;
  *) exit 2 ;;
esac
if (( sample <= 2 )); then modes=(ordinary prepared); else modes=(prepared ordinary); fi
ctx=kind-duckfleet-handoff
kube=(kubectl --context "$ctx" --namespace duckfleet-dev)
test "$DUCKFLEET_KIND_CLUSTER" = duckfleet-handoff
directory="$PWD/artifacts/kind/startup-study"
mkdir -p "$directory"
kind get kubeconfig --name "$DUCKFLEET_KIND_CLUSTER" > "$RUNNER_TEMP/startup-config"
chmod 600 "$RUNNER_TEMP/startup-config"
export KUBECONFIG="$RUNNER_TEMP/startup-config"
"${kube[@]}" get configmap duckfleet-isolated-pod -o json |
  jq -ec '.data["pod.json"] | fromjson | select((.spec.readinessGates // []) == [])
      | select(.spec.containers[0].startupProbe.periodSeconds == 5 and .spec.containers[0].startupProbe.failureThreshold == 120)' > "$RUNNER_TEMP/startup-original.json"
PGPASSWORD=postgres-fixture psql -U postgres -v ON_ERROR_STOP=1 -c "CREATE ROLE trial LOGIN PASSWORD 'fixture-trial'" -c 'CREATE SCHEMA physical_trial AUTHORIZATION trial'
export PGUSER=trial PGPASSWORD=fixture-trial PGOPTIONS='-c search_path=physical_trial,pg_catalog'
study_python="$RUNNER_TEMP/startup-venv/bin/python"
PYTHONPATH="$PWD/prototypes/prewarm" "$study_python" - <<'PY'
import psycopg
import claim_store
with psycopg.connect() as db:
    db.execute(claim_store.SCHEMA)
PY
"${kube[@]}" set env deployment/server DUCKFLEET_ISOLATED_READY_SECONDS=150
"${kube[@]}" rollout status deployment/server --timeout=180s
# Capture actual worker specs independently of the ConfigMap and gateway report.
"${kube[@]}" get pods -l duckfleet-compute=isolated --watch --output-watch-events -o json > "$RUNNER_TEMP/startup-pod-events" &
watcher=$!
trap 'kill "$watcher" 2>/dev/null || true' EXIT
for arm in "${arms[@]}"; do
  for mode in "${modes[@]}"; do
    out="$directory/$arm/$mode"
    mkdir -p "$out"
    jq -ec --arg arm "$arm" --arg mode "$mode" '
      (if $arm == "faster" then .spec.containers[0].startupProbe |= (.periodSeconds=1 | .failureThreshold=600) else . end) |
      (if $mode == "prepared" then .spec.readinessGates=[{conditionType:"trial.duckfleet.dev/Dispatched"}] else . end) |
      {data:{"pod.json":tojson}}' "$RUNNER_TEMP/startup-original.json" > "$RUNNER_TEMP/startup-patch.json"
    "${kube[@]}" patch configmap duckfleet-isolated-pod --type merge --patch-file "$RUNNER_TEMP/startup-patch.json"
    # The gateway loads the template at startup. Treat both arms identically.
    "${kube[@]}" rollout restart deployment/server
    "${kube[@]}" rollout status deployment/server --timeout=180s
    if [[ "$mode" = ordinary ]]; then
      script=ordinary_priority.py
      destination="$out/ordinary.json"
    else
      script=priority_transactions.py
      destination="$out"
    fi
    bash scripts/ci/kind-with-gateway.sh "$ctx" duckfleet-dev "$RUNNER_TEMP" \
      "$study_python" "prototypes/prewarm/$script" "$destination"
  done
done
kill -0 "$watcher"
kill "$watcher"
wait "$watcher" || true
trap - EXIT
jq -c 'select(.object.metadata.uid != null) | .object |
  {uid:.metadata.uid,name:.metadata.name,startup:.spec.containers[0].startupProbe,
   readiness:.spec.containers[0].readinessProbe,liveness:.spec.containers[0].livenessProbe,
   gates:(.spec.readinessGates // []),node:.spec.nodeName}' "$RUNNER_TEMP/startup-pod-events" > "$directory/observed-pods.jsonl"
"$study_python" prototypes/prewarm/startup-study/check.py "$directory"
