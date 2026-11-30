#!/usr/bin/env bash
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
cd "$root"
out=${1:?supply an output JSON path}
work=$(mktemp -d)
control_pid=""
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
  if [[ -n "$control_pid" ]]; then
    kill "$control_pid" 2>/dev/null || true
    wait "$control_pid" 2>/dev/null || true
  fi
  if [[ -f "$work/evidence/reader-cache.json" ]]; then
    cp "$work/evidence/reader-cache.json" "$out" || status=1
  fi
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
# The Arrow client can request these two operations on the disposable project.
# Docker stays on the host. The client only receives Parquet request counts/paths.
mkdir "$work/control" "$work/evidence"
mkfifo "$work/control/request" "$work/control/reply"
serve_control() {
  trap - EXIT
  local action result
  while IFS= read -r action < "$work/control/request"; do
    result=ok
    case "$action" in
      traffic)
        docker compose logs --no-color --no-log-prefix object-store-tls |
          awk '{for(i=1;i+4<=NF;i++) if($i=="\"GET" || $i=="\"HEAD"){split($(i+1),p,"?"); if(p[1] ~ /[.]parquet$/) print $i,p[1],$(i+2),$(i+3),$(i+4)}}' \
          > "$work/control/access.log" || result=failed ;;
      restart) docker compose restart worker-small-reader-b >&2 || result=failed ;;
      *) result=unknown ;;
    esac
    printf '%s\n' "$result" > "$work/control/reply"
  done
}
serve_control &
control_pid=$!
docker run --rm --network "${COMPOSE_PROJECT_NAME}_default" --user "$(id -u):$(id -g)" \
  -e HOME=/tmp -e UV_CACHE_DIR=/tmp/uv-cache -e DUCKFLEET_TOKEN \
  -e DUCKFLEET_TRIAL_READER_HINTS -e DUCKFLEET_READER_STUDY -e DUCKFLEET_READERS_URL=http://server-readers:8080 -e DUCKFLEET_READER_CONTROL=/control \
  -v "$root/prototypes/reader-routing:/repo/prototypes/reader-routing:ro" \
  -v "$root/docs/client-timing:/repo/docs/client-timing:ro" \
  -v "$work/control:/control:ro" -v "$work/evidence:/evidence" \
  ghcr.io/astral-sh/uv:0.9.13-python3.12-bookworm-slim \
  uv run --quiet --no-project --with pyarrow==25.0.1 /repo/prototypes/reader-routing/gateway_probe.py /evidence/reader-cache.json
