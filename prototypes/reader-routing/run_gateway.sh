#!/usr/bin/env bash
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
cd "$root"
out=${1:?supply an output JSON path}
work=$(mktemp -d)
export COMPOSE_PROJECT_NAME="df-reader-trial-$(openssl rand -hex 6)"
export COMPOSE_FILE="$root/compose.yaml:$root/prototypes/reader-routing/compose.yml"
export COMPOSE_PROFILES=readers
export DUCKFLEET_READERS_PORT=${DUCKFLEET_READERS_PORT:-18982}
export DUCKFLEET_TRIAL_POOLS="$work/reader-pools.json"
DUCKFLEET_TOKEN=$(openssl rand -hex 32)
export DUCKFLEET_TOKEN
cleanup() {
  local status=$?
  trap - EXIT
  if (( status != 0 )); then
    docker compose ps --all --format 'table {{.Service}}\t{{.Status}}' >&2 || true
    for service in worker-small worker-small-reader worker-small-reader-b; do
      echo "Startup diagnostics for $service" >&2
      docker compose logs --no-color --tail 40 "$service" |
        grep -Eio 'waiting for compatible platform schema|validating scoped catalog role|catalog role validation|attaching the DuckLake catalog|loading extensions|permission denied|schema version [0-9]+|connection refused|authentication failed|out of memory|timed out|does not exist|incompatible schema|failed to initialize ducklake|policy_unavailable|SQLSTATE [0-9A-Z]{5}' |
        sort | uniq -c >&2 || true
    done
  fi
  docker compose down --volumes --timeout 15 >/dev/null || status=1
  rm -rf "$work"
  exit "$status"
}
jq '.pools["small-reader"].endpoints += ["http://worker-small-reader-b:8080"]' \
  examples/pools/compose-reader.json > "$DUCKFLEET_TRIAL_POOLS"
# Only this randomly named Compose project's containers and volumes are removed.
trap cleanup EXIT
docker compose config --quiet
docker compose build worker-small object-store-tls
docker compose up --detach --wait --wait-timeout 240 server-readers
python3 prototypes/reader-routing/gateway_probe.py "$out"
