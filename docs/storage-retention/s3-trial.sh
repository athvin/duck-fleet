#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
export COMPOSE_PROJECT_NAME="dfretention$(openssl rand -hex 8)"
export RETENTION_FIXTURE_PASSWORD
RETENTION_FIXTURE_PASSWORD=$(openssl rand -hex 24)
compose=(docker compose -f compose.yaml)
trap '"${compose[@]}" down --volumes --remove-orphans' EXIT
"${compose[@]}" up -d --wait --wait-timeout 120
export RETENTION_FIXTURE_S3 RETENTION_FIXTURE_PGPORT
RETENTION_FIXTURE_S3=$("${compose[@]}" port object-store 9000)
RETENTION_FIXTURE_PGPORT=$("${compose[@]}" port postgres 5432 | cut -d: -f2)
uv run --with 'duckdb==2.0.1' --with boto3 python fixture.py --s3 "$@"
