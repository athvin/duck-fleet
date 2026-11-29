#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/common.sh"
cd "$ROOT"
assert_cluster

case "${DUCKFLEET_DEMO_TRIAL:?}" in
  scale-1|scale-10|scale-100|fanout) ;;
  *) echo "unknown demo trial" >&2; exit 64 ;;
esac
work=$(mktemp -d)
forward=''
finish() {
  if [[ -n "$forward" ]]; then kill "$forward" 2>/dev/null || true; fi
  rm -rf "$work"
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
  kill -0 "$forward"
  if curl -sf -o /dev/null http://127.0.0.1:18080/healthz; then break; fi
  sleep 1
done
curl -sf -o /dev/null http://127.0.0.1:18080/healthz
# Only the credential issuer reads the bootstrap token on the private tunnel.
"${KUBE[@]}" get secret duckfleet-dev -o jsonpath='{.data.DUCKFLEET_TOKEN}' | base64 -d | \
  python3 scripts/aws/demo_trial.py "$work" "$ROOT/demo-project" "$DUCKFLEET_DEMO_TRIAL"
