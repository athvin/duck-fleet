#!/usr/bin/env bash
# Pass a disposable Kind gateway URL and its temporary bootstrap token to one command.
set -euo pipefail
ctx=$1 namespace=$2 work=$3
shift 3
kube=(kubectl --context "$ctx" --namespace "$namespace")
"${kube[@]}" port-forward --address 127.0.0.1 svc/server :8080 > "$work/gateway-forward.log" 2>&1 &
forward=$!
trap 'kill "$forward" 2>/dev/null || true' EXIT
port=''
for ((attempt=0; attempt<100; attempt++)); do
  kill -0 "$forward" || { cat "$work/gateway-forward.log" >&2; exit 1; }
  port=$(sed -nE 's/^Forwarding from 127\.0\.0\.1:([0-9]+) -> .*$/\1/p' "$work/gateway-forward.log" | head -1)
  [[ -z "$port" ]] || break
  sleep .1
done
: "${port:?Kind gateway port-forward did not start}"
DUCKFLEET_TOKEN=$("${kube[@]}" get secret duckfleet-dev -o jsonpath='{.data.DUCKFLEET_TOKEN}' | base64 --decode)
export DUCKFLEET_TOKEN
export DUCKFLEET_URL="http://127.0.0.1:$port"
"$@"
