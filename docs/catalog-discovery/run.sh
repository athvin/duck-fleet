#!/usr/bin/env bash
set -euo pipefail
: "${COMPOSE_PROJECT_NAME:?set a fresh dfcatalog Compose project name}"
: "${DUCKFLEET_PORT:?set the loopback port of the fixture}"
: "${UNRELATED:?set the unrelated relation count to 0 or 256}"
: "${DBT_BIN:?set the path to the released dbt binary}"
export CATALOG_ARTIFACTS="${CATALOG_ARTIFACTS:-artifacts/catalog}"
export DUCKFLEET_URL="http://127.0.0.1:$DUCKFLEET_PORT"
export DUCKFLEET_TOKEN="${DUCKFLEET_TOKEN:-duckfleet-local-development-token}"
export DUCKFLEET_ROLE=harness
work=$(mktemp -d)
container=
cleanup() {
    if [ -n "$container" ]; then docker rm "$container" >/dev/null; fi
    rm -rf "$work"
}
trap cleanup EXIT
cp -R docs/catalog-discovery/fixture "$work/project"
export CATALOG_DBT_PROJECT="$work/project"
if [ -z "${CATALOG_HARNESS:-}" ]; then
    container=$(docker create "duckfleet-worker:${DUCKFLEET_IMAGE_TAG:-local}")
    docker cp "$container:/usr/local/bin/duckfleet-server" "$work/duckfleet-server"
    docker cp "$container:/usr/local/lib/libduckdb.so" "$work/libduckdb.so"
    export LD_LIBRARY_PATH="$work${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
    CATALOG_HARNESS="$work/duckfleet-server"
fi
"$CATALOG_HARNESS" --catalog-discovery
