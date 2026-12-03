#!/usr/bin/env bash
# Writer workers that attach one catalog at the same moment must all become ready
# (#371). Every managed writer makes its data inlining limit 0 while it starts, and
# DuckLake writes that option with an UPDATE in a REPEATABLE READ transaction. Two
# writers doing so at once collided in PostgreSQL (SQLSTATE 40001) and the loser
# exited. Left to timing the collision is rare locally and common on a fresh EKS
# node, so this test makes it certain: a psql session holds the option row while
# both workers start.
#
#  1. The row holds a limit other than 0, so both workers must write. Both queue
#     behind the held row, the holder commits, and both collide. Both must retry,
#     become ready and leave 0 recorded.
#  2. The row already holds 0, the start after every lake's first. A lock held on
#     the row must stop neither worker, which proves they read rather than write.
set -euo pipefail
trap 'echo "startup race test failed at line $LINENO" >&2' ERR

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$root"
mkdir -p artifacts
if [[ -n "${DUCKFLEET_CATALOG_METADATA_SCHEMA:-}" ]]; then
  echo 'an existing metadata schema keeps its own inlining policy; run against a managed lake' >&2
  exit 1
fi
if [[ "${DUCKFLEET_PREBUILT_IMAGES:-}" != 1 ]]; then
  docker compose build worker-small bucket-init object-store-tls
fi

option="key = 'data_inlining_row_limit' AND scope IS NULL"
lake() { docker compose exec -T postgres psql -X -U duckfleet -d lake -v ON_ERROR_STOP=1 -qAt "$@"; }
recorded() { lake -c "SELECT string_agg(value, ',') FROM ducklake_metadata WHERE $option"; }

# Polls a boolean query until it is true.
wait_for() {
  local what=$1 seconds=$2 query=$3 deadline=$((SECONDS + $2))
  until [[ "$(lake -c "$query")" == t ]]; do
    if ((SECONDS >= deadline)); then
      echo "timed out after ${seconds}s waiting for $what" >&2
      return 1
    fi
    sleep 0.2
  done
}

# A psql session reading from a FIFO, so its transaction stays open between calls.
fifo="$root/artifacts/startup-race.fifo"
holder=""
hold() {
  rm -f "$fifo"
  mkfifo "$fifo"
  docker compose exec -T -e PGAPPNAME=startup-race-holder postgres \
    psql -X -U duckfleet -d lake -v ON_ERROR_STOP=1 -qAt <"$fifo" >>artifacts/startup-race-holder.log 2>&1 &
  holder=$!
  exec 3>"$fifo"
  printf '%s\n' 'BEGIN;' "$1" >&3
  wait_for 'the lock holder' 30 "SELECT count(*) = 1 FROM pg_stat_activity
    WHERE application_name = 'startup-race-holder' AND state = 'idle in transaction'"
}
release() {
  printf '%s\n' "$1" >&3
  exec 3>&-
  wait "$holder"
  holder=""
  rm -f "$fifo"
}

small=""
small_b=""
# The two existing scale-out identities, started by one `docker start` so neither
# waits on the other's health the way `compose up` would.
start_pair() {
  docker compose stop -t 30 worker-small >/dev/null
  docker compose --profile scale-out up -d --no-deps --no-start worker-small-b
  small=$(docker compose ps -aq worker-small)
  small_b=$(docker compose --profile scale-out ps -aq worker-small-b)
  test -n "$small" && test -n "$small_b"
  docker start "$small" "$small_b" >/dev/null
}
# This run's output only: the containers are reused, and the daemon's clock is
# the one their log timestamps come from.
run_log() { docker logs --since "$(docker inspect -f '{{.State.StartedAt}}' "$1")" "$1" 2>&1; }
stop_pair() {
  docker compose --profile scale-out stop -t 30 worker-small worker-small-b >/dev/null
}
# Every worker of the pair reaches healthy, and none stops on the way.
await_ready() {
  local label=$1 deadline=$((SECONDS + 120)) id state
  for id in "$small" "$small_b"; do
    until [[ "$(docker inspect -f '{{.State.Health.Status}}' "$id")" == healthy ]]; do
      state=$(docker inspect -f '{{.Name}} {{.State.Status}} exit={{.State.ExitCode}}' "$id")
      if [[ "$state" != *" running "* ]]; then
        echo "$label: worker stopped before readiness: $state" >&2
        run_log "$id" | tail -n 5 >&2
        return 1
      fi
      if ((SECONDS >= deadline)); then
        echo "$label: worker not ready within 120s: $state" >&2
        return 1
      fi
      sleep 1
    done
  done
}
keep_logs() {
  run_log "$small" >"artifacts/startup-race-$1-worker-small.log" || true
  run_log "$small_b" >"artifacts/startup-race-$1-worker-small-b.log" || true
}

cleanup() {
  status=$?
  if [[ -n "$holder" ]]; then
    printf 'ROLLBACK;\n' >&3 || true
    exec 3>&- || true
    wait "$holder" || true
  fi
  rm -f "$fifo"
  if [[ -n "$small" ]]; then keep_logs failed; fi
  stop_pair || true
  # Leave the lake and the default topology as the next stage expects them.
  [[ "$(recorded)" == 0 ]] || lake -c "UPDATE ducklake_metadata SET value = '0' WHERE $option" >/dev/null || true
  docker compose up -d --wait worker-small >/dev/null || true
  exit "$status"
}

# The first writer to attach creates the lake and records 0.
docker compose up -d --wait worker-small
test "$(recorded)" = 0
trap cleanup EXIT

# 1. Both workers must write, and both collide on the held row.
lake -c "UPDATE ducklake_metadata SET value = '10' WHERE $option" >/dev/null
hold "UPDATE ducklake_metadata SET value = '10' WHERE $option;"
start_pair
wait_for 'both workers to queue behind the held option row' 120 "SELECT count(*) = 2
  FROM pg_stat_activity WHERE datname = 'lake' AND wait_event_type = 'Lock'
    AND query LIKE 'UPDATE %ducklake_metadata%'"
release 'COMMIT;'
await_ready 'collision'
keep_logs collision
for worker in worker-small worker-small-b; do
  grep -q 'updated the data inlining option at the same moment; retrying' \
    "artifacts/startup-race-collision-$worker.log" || {
    echo "$worker became ready without colliding, so this proved nothing" >&2
    exit 1
  }
done
test "$(recorded)" = 0
stop_pair
echo 'PASS: two writers that collided on the inlining option both retried and became ready'

# 2. Already 0: both workers become ready while the row is locked.
hold "SELECT value FROM ducklake_metadata WHERE $option FOR UPDATE;"
start_pair
await_ready 'no write'
keep_logs no-write
release 'COMMIT;'
test "$(recorded)" = 0
stop_pair
small=""
echo 'PASS: two writers started on a lake already at 0 without writing the option'
