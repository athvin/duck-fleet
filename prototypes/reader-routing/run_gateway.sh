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
