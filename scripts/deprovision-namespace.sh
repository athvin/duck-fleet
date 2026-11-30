#!/usr/bin/env bash
# Removes a provisioned namespace whole: compute, catalog, credentials, and the
# bundled PostgreSQL's volume go with it. The lake prefix in the bucket does
# not — objects belong to the operator's storage, and the command that deletes
# them is printed rather than run, because deleting data is said out loud here
# the same way the restore guard says it.
#
#   DUCKFLEET_CONFIRM_DEPROVISION=yes DUCKFLEET_KUBE_CONTEXT=<ctx> \
#     scripts/deprovision-namespace.sh <namespace>
set -euo pipefail
ns="${1:?usage: deprovision-namespace.sh <namespace>}"
context="${DUCKFLEET_KUBE_CONTEXT:?set DUCKFLEET_KUBE_CONTEXT}"
if [ "${DUCKFLEET_CONFIRM_DEPROVISION:-}" != yes ]; then
  echo "set DUCKFLEET_CONFIRM_DEPROVISION=yes: this removes $ns — its compute," \
    "catalog, credentials, and PostgreSQL volume" >&2
  exit 64
fi
# The primary namespace dies only with a second, different confession.
if [ "$ns" = "${DUCKFLEET_NAMESPACE:-duckfleet-dev}" ] \
  && [ "${DUCKFLEET_DEPROVISION_PRIMARY:-}" != yes ]; then
  echo "$ns is the primary namespace; set DUCKFLEET_DEPROVISION_PRIMARY=yes as well" >&2
  exit 64
fi
kube=(kubectl --context "$context")
# The kubelet starts each pod's grace period when it sees the deletion. Leave
# 90 seconds after the longest declared grace for controller/PVC finalization.
# The 300-second floor covers namespaces with short-lived or already gone pods.
grace=$("${kube[@]}" -n "$ns" get pods -o jsonpath='{range .items[*]}{.spec.terminationGracePeriodSeconds}{"\n"}{end}' | awk 'BEGIN { max = 30 } $1 > max { max = $1 } END { print max }')
timeout=$((grace + 90))
(( timeout >= 300 )) || timeout=300
started=$SECONDS
printf 'Removing %s (longest pod grace %ss, wait limit %ss)\n' "$ns" "$grace" "$timeout"
"${kube[@]}" delete namespace "$ns" --wait=false
# Record what actually remains if termination runs past the normal idle drain.
# Waiting for absence returns immediately when the namespace is already gone.
if ! "${kube[@]}" wait --for=delete "namespace/$ns" --timeout=30s > /dev/null 2>&1; then
  echo "Checking the remaining resources in $ns while deletion is pending." >&2
  "${kube[@]}" --request-timeout=5s -n "$ns" get pods,pvc \
    -o 'custom-columns=KIND:.kind,NAME:.metadata.name,PHASE:.status.phase,DELETING:.metadata.deletionTimestamp,FINALIZERS:.metadata.finalizers' >&2 || true
  for app in duckfleet-gateway duckfleet-worker; do
    "${kube[@]}" --request-timeout=5s -n "$ns" logs -l "app=$app" --prefix --since=2m --tail=50 2>/dev/null \
      | awk '/termination signal received|drain complete; shutting down/' >&2 || true
  done
  remaining=$((timeout - (SECONDS - started)))
  if (( remaining <= 0 )) || ! "${kube[@]}" wait --for=delete "namespace/$ns" --timeout="${remaining}s"; then
    printf 'Namespace %s teardown is incomplete after %ss.\n' "$ns" "$((SECONDS-started))" >&2
    "${kube[@]}" --request-timeout=5s get namespace "$ns" -o 'jsonpath={range .status.conditions[*]}{.type}{" "}{.reason}{" "}{.message}{"\n"}{end}' >&2 || true
    exit 1
  fi
fi
printf 'Namespace %s removed in %ss.\n' "$ns" "$((SECONDS-started))"
echo "removed namespace $ns; its lake prefix survives in the bucket until you run:"
echo "  aws s3 rm --recursive s3://<bucket>/$ns/"
