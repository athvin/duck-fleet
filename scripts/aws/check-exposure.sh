#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/common.sh"
cd "$ROOT"
config=$("${KUBE[@]}" get configmap duckfleet-exposure --ignore-not-found -o json)
[[ -n "$config" ]] || exit 0
host=$(jq -er '.data.host | select(length > 0)' <<< "$config")
class=$(jq -er '.data.ingressClassName | select(length > 0)' <<< "$config")
arn=$(jq -r '.data.certificateArn // empty' <<< "$config")
if [[ -z "$arn" ]]; then
  # The original operator boundary stored the ARN only in the class parameters.
  # A namespace-scoped deploy can use its configured ARN until the boundary is refreshed.
  arn=${DUCKFLEET_EXPOSURE_CERTIFICATE_ARN:-}
  if [[ -z "$arn" ]]; then
    arn=$(kubectl --context "$KUBE_CONTEXT" get ingressclassparams.eks.amazonaws.com "$class" \
      -o jsonpath='{.spec.certificateARNs[0]}') || {
      echo 'Cannot read the configured ACM ARN. Refresh the duckfleet-exposure boundary or set DUCKFLEET_EXPOSURE_CERTIFICATE_ARN.' >&2
      exit 1
    }
  fi
fi
: "${arn:?No ACM certificate configured for the IngressClass}"
"${KUBE[@]}" wait ingress/duckfleet --for='jsonpath={.status.loadBalancer.ingress[0].hostname}' --timeout=3m
ingress=$("${KUBE[@]}" get ingress duckfleet -o json)
if ! jq -e --arg host "$host" --arg class "$class" '
  (.spec.ingressClassName == $class) and any(.spec.rules[]; .host == $host)
' <<< "$ingress" >/dev/null; then
  echo "DuckFleet Ingress does not serve $host with configured class $class" >&2
  exit 1
fi
alb=$(jq -er '.status.loadBalancer.ingress[0].hostname' <<< "$ingress")
: "${alb:?Ingress has no ALB hostname}"
certificate=$(aws acm get-certificate --region "$AWS_REGION" --certificate-arn "$arn" --query Certificate --output text)
bash scripts/ops.sh aws-verify-exposure "$host" "$alb" <<< "$certificate"
