#!/usr/bin/env bash
# Rotate the gateway recovery token using the Secret projection, keeping every gateway up.
set -euo pipefail
set +x
root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
source "$root/scripts/aws/common.sh"
cd "$root"
case ${1:-} in
  --apply|--verify) mode=$1 ;;
  *) echo "usage: $0 --verify | --apply" >&2; exit 2 ;;
esac
assert_cluster

work=$(mktemp -d)
forward_pid=
stop_forward() {
  if [[ -n $forward_pid ]]; then
    kill "$forward_pid" 2>/dev/null || true
    wait "$forward_pid" 2>/dev/null || true
    forward_pid=
  fi
}
cleanup() { stop_forward; rm -rf "$work"; }
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

start_forward() {
  stop_forward
  "${KUBE[@]}" port-forward --address 127.0.0.1 "pod/$1" :8080 >"$work/forward" 2>&1 &
  forward_pid=$!
  for ((attempt=0; attempt<100; attempt++)); do
    port=$(sed -nE 's/^Forwarding from 127\.0\.0\.1:([0-9]+) -> 8080$/\1/p' "$work/forward")
    [[ -n $port ]] && return
    kill -0 "$forward_pid" 2>/dev/null || break
    sleep .1
  done
  echo "could not open a private port-forward to $1" >&2
  return 1
}
status() {
  printf 'Authorization: Bearer %s\n' "$1" |
    curl --silent --max-time 5 --header @- --output /dev/null --write-out '%{http_code}' \
      "http://127.0.0.1:$port/v1/credentials?limit=1"
}
gateways() {
  "${KUBE[@]}" get pods -l app=duckfleet-gateway --field-selector=status.phase=Running \
    -o 'jsonpath={range .items[*]}{.metadata.name}{"\n"}{end}'
}

"${KUBE[@]}" rollout status deployment/server --timeout=60s
secret=$("${KUBE[@]}" get deployment/server -o 'jsonpath={.spec.template.spec.volumes[?(@.name=="recovery-token")].secret.secretName}')
[[ -n $secret ]] || { echo "deployment/server needs the projected recovery credential first" >&2; exit 1; }
original=$(gateways)
[[ -n $original ]] || { echo "no running gateway to verify" >&2; exit 1; }
state=$("${KUBE[@]}" get secret "$secret" -o 'jsonpath={.metadata.resourceVersion}{" "}{.data.DUCKFLEET_TOKEN}')
read -r version previous_encoded <<<"$state"
previous=$(printf %s "$previous_encoded" | base64 --decode)
[[ -n $version && ${#previous} -ge 16 && $previous != *$'\r'* && $previous != *$'\n'* ]]
for pod in $original; do
  projection=$("${KUBE[@]}" get pod "$pod" -o 'jsonpath={.spec.containers[?(@.name=="gateway")].env[?(@.name=="DUCKFLEET_TOKEN_FILE")].value}')
  [[ $projection == /etc/duckfleet-recovery/token ]] || { echo "$pod needs the projected recovery credential first" >&2; exit 1; }
  start_forward "$pod"
  [[ $(status "$previous") == 200 ]] || { echo "$pod refused the current recovery credential" >&2; exit 1; }
done
stop_forward
if [[ $mode == --verify ]]; then
  echo "Verified the current recovery credential on all running gateways in $NAMESPACE."
  exit 0
fi

replacement=$(bash scripts/ops.sh random-id --token)
encoded=$(printf %s "$replacement" | base64 | tr -d '\r\n')
# Compare-and-swap. Other Secret keys and concurrent operator updates are preserved.
printf '[{"op":"test","path":"/metadata/resourceVersion","value":"%s"},{"op":"replace","path":"/data/DUCKFLEET_TOKEN","value":"%s"}]\n' "$version" "$encoded" |
  "${KUBE[@]}" patch secret "$secret" --type=json --patch-file=/dev/stdin >/dev/null 2>&1 || {
    echo "Secret update failed. Verify access and re-run --verify against the current version." >&2
    exit 1
  }

for pod in $(gateways); do
  start_forward "$pod"
  observed=false
  for ((attempt=0; attempt<120; attempt++)); do
    if [[ $(status "$replacement") == 200 && $(status "$previous") == 401 ]]; then
      observed=true
      break
    fi
    sleep 2
  done
  [[ $observed == true ]] || { echo "Secret updated; $pod has not confirmed rotation" >&2; exit 1; }
done
[[ $(gateways) == "$original" ]] || { echo "Gateway set changed during rotation. Run --verify against the current set." >&2; exit 1; }
echo "Rotated the recovery credential and verified the previous token was refused on every gateway in $NAMESPACE."
