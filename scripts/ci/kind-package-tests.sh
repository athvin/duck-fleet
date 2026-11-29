#!/usr/bin/env bash
# Run the locked package project against the CI job's existing Kind gateway.
set -euo pipefail
ctx=$1 namespace=$2 work=$3
kube=(kubectl --context "$ctx" --namespace "$namespace")
package_project="$work/packages"
mkdir -p "$package_project"
cp -R compat/dbt-packages/. "$package_project/"
"${kube[@]}" port-forward --address 127.0.0.1 svc/server :8080 > "$work/package-forward.log" 2>&1 &
forward=$!
trap 'kill "$forward" 2>/dev/null || true' EXIT
port=''
for ((attempt=0; attempt<100; attempt++)); do
  kill -0 "$forward" || { cat "$work/package-forward.log" >&2; exit 1; }
  port=$(sed -nE 's/^Forwarding from 127\.0\.0\.1:([0-9]+) -> .*$/\1/p' "$work/package-forward.log" | head -1)
  [[ -z "$port" ]] || break
  sleep .1
done
: "${port:?Kind gateway port-forward did not start}"
DUCKFLEET_TOKEN=$("${kube[@]}" get secret duckfleet-dev -o jsonpath='{.data.DUCKFLEET_TOKEN}' | base64 --decode)
export DUCKFLEET_TOKEN
docker run --rm --network host --user "$(id -u):$(id -g)" \
  -e DUCKFLEET_TOKEN -e "DUCKFLEET_URL=http://127.0.0.1:$port" -e HOME=/tmp \
  -e DUCKFLEET_COMPAT_ISOLATED=true -e DUCKFLEET_VERIFY_PACKAGE_TAGS=true \
  -v "$package_project:/project" -w /project duckfleet-dbt:local bash ./run.sh \
  | tee artifacts/kind/dbt-package-placement.log
