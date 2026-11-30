#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/common.sh"
cd "$ROOT"
assert_cluster

case "${DUCKFLEET_DEMO_TRIAL:?}" in
  scale-1|scale-10|scale-100|fanout|https-default) ;;
  *) echo "unknown demo trial" >&2; exit 64 ;;
esac
umask 077
work=$(mktemp -d)
forward=''
credential_id=''
schema=''
issuer_url=http://127.0.0.1:18080
analyst_url=$issuer_url

analyst() {
  (
    cd "$ROOT/demo-project"
    env -i HOME="$work/home" PATH="$work/bin:/usr/local/bin:/usr/bin:/bin" LANG=C.UTF-8 \
      DUCKFLEET_URL="$analyst_url" DUCKFLEET_SCHEMA="$schema" DBT_SEND_ANONYMOUS_USAGE_STATS=false \
      bash -c 'IFS= read -r DUCKFLEET_TOKEN; export DUCKFLEET_TOKEN; exec "$@"' analyst "$@" < "$work/analyst"
  )
}

finish() {
  local status=$?
  trap - EXIT
  if [[ -n "$schema" && -s "$work/analyst" ]]; then
    analyst timeout 120 dbt --profiles-dir . run-operation cleanup_verification \
      --args "$(jq -nc --arg schema "$schema" '{schema:$schema}')" --target-path target/fanout-cleanup || status=1
  fi
  if [[ -n "$credential_id" ]]; then
    curl -fsS --max-time 30 -H @"$work/issuer" -X DELETE "$issuer_url/v1/credentials/$credential_id" -o /dev/null || status=1
  fi
  if [[ -n "$forward" ]]; then kill "$forward" 2>/dev/null || true; fi
  rm -rf "$work"
  exit "$status"
}
trap finish EXIT

release=$(sed -n 's/^ARG DBT_RELEASE=//p' docker/dbt.Dockerfile)
[[ "$release" =~ ^duckfleet-v[0-9]+\.[0-9]+\.[0-9]+$ ]]
mkdir "$work/bin" "$work/home"
asset=dbt-linux-x86_64.tar.gz
for file in "$asset" "$asset.sha256"; do
  curl --fail --silent --show-error --location --retry 3 \
    "https://github.com/athvin/dbt/releases/download/$release/$file" -o "$work/$file"
done
(cd "$work" && sha256sum --check "$asset.sha256" && tar -xzf "$asset" -C bin dbt)

"${KUBE[@]}" port-forward --address 127.0.0.1 svc/server 18080:8080 > "$work/forward.log" 2>&1 &
forward=$!
for _ in $(seq 1 30); do
  if ! kill -0 "$forward" 2>/dev/null; then
    echo 'Private gateway port-forward exited before the demo started.' >&2
    if grep -qi forbidden "$work/forward.log"; then echo 'Kubernetes denied the port-forward.' >&2; fi
    if grep -qi 'address already in use' "$work/forward.log"; then echo 'Local forwarding port is in use.' >&2; fi
    exit 1
  fi
  if curl -sf -o /dev/null http://127.0.0.1:18080/healthz; then break; fi
  sleep 1
done
curl -sf -o /dev/null http://127.0.0.1:18080/healthz
# The authorization header stays outside the demo checkout and its environment.
{
  printf 'Authorization: Bearer '
  "${KUBE[@]}" get secret duckfleet-dev -o jsonpath='{.data.DUCKFLEET_TOKEN}' | base64 -d
  printf '\n'
} > "$work/issuer"
if [[ "$DUCKFLEET_DEMO_TRIAL" == https-default ]]; then
  host=$("${KUBE[@]}" get configmap duckfleet-exposure -o jsonpath='{.data.host}')
  [[ "$host" == duckfleet-demo.dupezero.com ]] || {
    echo 'HTTPS demo requires the configured duckfleet-demo.dupezero.com Ingress.' >&2; exit 1;
  }
  bash scripts/aws/check-exposure.sh
  analyst_url="https://$host"
fi
trial_id=$(bash scripts/ops.sh random-id)
principal="demo-eks-$trial_id"
jq -nc --arg name "$principal" '{principal:$name,expires_seconds:7200}' | \
  curl -fsS --max-time 30 -H @"$work/issuer" -H 'Content-Type: application/json' --data-binary @- \
    "$issuer_url/v1/credentials" -o "$work/issued"
credential_id=$(jq -er .credential_id "$work/issued")
jq -er .token "$work/issued" > "$work/analyst"
curl -fsS --max-time 30 -H @"$work/issuer" -H 'Content-Type: application/json' -X PUT \
  --data-binary @"$ROOT/demo-project/policy.json" "$issuer_url/v1/principals/$principal/policy" -o /dev/null

case "$DUCKFLEET_DEMO_TRIAL" in
  fanout)
    schema="demo_verify_$trial_id"
    analyst timeout 6900 ./fanout ;;
  https-default)
    analyst timeout 6900 ./verify --scale 1 --measure-storage ;;
  scale-*)
    analyst timeout 6900 ./verify --scale "${DUCKFLEET_DEMO_TRIAL#scale-}" --measure-storage ;;
esac
