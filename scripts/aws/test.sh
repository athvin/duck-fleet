#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/common.sh"
cd "$ROOT"
assert_cluster
mkdir -p artifacts/aws
# Capture independently of what the server reports about itself.
"${KUBE[@]}" get pods -o json > artifacts/aws/pods.json
status=0
helm test duckfleet --kube-context "$KUBE_CONTEXT" --namespace "$NAMESPACE" --timeout 42m || status=$?
"${KUBE[@]}" logs job/duckfleet-harness -c dbt > artifacts/aws/harness.log || status=1
"${KUBE[@]}" get events --sort-by=.lastTimestamp > artifacts/aws/events.txt
if [[ "$status" != 0 ]]; then
  cat artifacts/aws/harness.log
  # Retained development data differs from the disposable cluster. Report only
  # fixed error categories, without printing SQL, bound parameters or messages.
  "${KUBE[@]}" logs -l app=duckfleet-postgres -c postgres --since=45m --tail=10000 2>/dev/null |
    awk '/ERROR:/ {
      if (/canceling statement due to statement timeout/) kind="statement timeout"
      else if (/canceling statement due to lock timeout/) kind="lock timeout"
      else if (/permission denied/) kind="permission denied"
      else if (/violates.*constraint/) kind="constraint violation"
      else if (/does not exist/) kind="missing database object"
      else if (/deadlock detected/) kind="deadlock"
      else kind="other"
      counts[kind]++
    } END {for (kind in counts) print "PostgreSQL", kind, counts[kind]}' || true
  exit "$status"
fi
"${KUBE[@]}" get pods -o json > artifacts/aws/pods-after.json
bash scripts/ops.sh aws-verify

if [[ "${DUCKFLEET_FAN_ACCOUNTING:-false}" == true ]]; then
  sed -n 's/^FAN_ACCOUNTING //p' artifacts/aws/harness.log | jq -es 'select(length == 1 and (.[0].models | length) == 16) | .[0]' > artifacts/aws/fan-accounting.json
fi
