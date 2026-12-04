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
# DuckFleet's compute: the gateway, the persistent workers and isolated session
# pods. Everything else in the namespace (the catalog's PostgreSQL, jobs, and in
# kind the stand-in object store) is what that compute settles its work into.
compute='app in (duckfleet-gateway,duckfleet-worker)'
longest_grace() {
  "${kube[@]}" -n "$ns" get pods "$@" -o jsonpath='{range .items[*]}{.spec.terminationGracePeriodSeconds}{"\n"}{end}' |
    awk 'BEGIN { max = 30 } $1 > max { max = $1 } END { print max }'
}
# The kubelet starts each pod's grace period when it sees the deletion, and the
# compute drains before the rest stops, so the bound is both graces in turn plus
# 90 seconds for controller/PVC finalization. The 300-second floor covers
# namespaces with short-lived or already gone pods.
compute_grace=$(longest_grace -l "$compute")
other_grace=$(longest_grace -l "app notin (duckfleet-gateway,duckfleet-worker)")
timeout=$((compute_grace + other_grace + 90))
(( timeout >= 300 )) || timeout=300
started=$SECONDS
printf 'Removing %s (compute grace %ss, other grace %ss, wait limit %ss)\n' \
  "$ns" "$compute_grace" "$other_grace" "$timeout"

reported=
report_remaining() {
  echo "Checking the remaining resources in $ns while deletion is pending." >&2
  "${kube[@]}" --request-timeout=5s -n "$ns" get pods,pvc \
    -o 'custom-columns=KIND:.kind,NAME:.metadata.name,PHASE:.status.phase,DELETING:.metadata.deletionTimestamp,FINALIZERS:.metadata.finalizers' >&2 || true
  for app in duckfleet-gateway duckfleet-worker; do
    "${kube[@]}" --request-timeout=5s -n "$ns" logs -l "app=$app" --prefix --since=2m --tail=50 2>/dev/null \
      | awk '/termination signal received|drain complete; shutting down/' >&2 || true
  done
}
incomplete() {
  printf 'Namespace %s teardown is incomplete after %ss: %s.\n' "$ns" "$((SECONDS - started))" "$1" >&2
  "${kube[@]}" --request-timeout=5s -n "$ns" get pods -o wide >&2 || true
  "${kube[@]}" --request-timeout=5s get namespace "$ns" -o 'jsonpath={range .status.conditions[*]}{.type}{" "}{.reason}{" "}{.message}{"\n"}{end}' >&2 || true
  exit 1
}
# Waits until no pod matches the arguments, reporting what remains once the
# teardown has run 30 seconds, and fails the teardown at the bound.
await_no_pods() {
  while [ -n "$("${kube[@]}" -n "$ns" get pods "$@" -o name)" ]; do
    if [ -z "$reported" ] && (( SECONDS - started >= 30 )); then
      reported=yes
      report_remaining
    fi
    (( SECONDS - started < timeout )) || incomplete "pods are still terminating"
    sleep 2
  done
}
# Stops every Deployment and StatefulSet the selector picks out by pod template.
stop_workloads() {
  local kind names
  for kind in deployments statefulsets; do
    names=$("${kube[@]}" -n "$ns" get "$kind" \
      -o jsonpath='{range .items[*]}{.metadata.name}{" "}{.spec.template.metadata.labels.app}{"\n"}{end}' |
      awk -v want="$1" '(want == "compute") == ($2 == "duckfleet-gateway" || $2 == "duckfleet-worker") { print "'"$kind"'/" $1 }')
    if [ -n "$names" ]; then
      # One resource name per word; Kubernetes names never contain spaces.
      # shellcheck disable=SC2086
      "${kube[@]}" -n "$ns" scale --replicas=0 $names > /dev/null
    fi
  done
}

# The pods go before the namespace, in two steps. Kubernetes deletes a
# namespace's pods before anything else and, while any remain, looks again only
# after half the longest pod grace: 316 seconds for DuckFleet's 630. Pods that
# drain in seconds then leave the namespace waiting out that recheck, which is
# why idle teardown took anywhere from 16 to 267 seconds in kind (#129). With
# no pods left, the namespace goes in one pass. And the compute drains first,
# while the catalog and the lake it settles accepted SQL into are still up.
stop_workloads compute
"${kube[@]}" -n "$ns" delete pods -l "$compute" --wait=false > /dev/null
await_no_pods -l "$compute"
printf 'Compute in %s drained in %ss.\n' "$ns" "$((SECONDS - started))"
stop_workloads other
"${kube[@]}" -n "$ns" delete jobs --all --wait=false > /dev/null
"${kube[@]}" -n "$ns" delete pods --all --wait=false > /dev/null
await_no_pods
"${kube[@]}" delete namespace "$ns" --wait=false
remaining=$((timeout - (SECONDS - started)))
(( remaining > 0 )) || incomplete "the bound expired before the namespace was deleted"
"${kube[@]}" wait --for=delete "namespace/$ns" --timeout="${remaining}s" > /dev/null ||
  incomplete "the namespace is still finalizing"
printf 'Namespace %s removed in %ss.\n' "$ns" "$((SECONDS-started))"
echo "removed namespace $ns; its lake prefix survives in the bucket until you run:"
echo "  aws s3 rm --recursive s3://<bucket>/$ns/"
