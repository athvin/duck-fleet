#!/usr/bin/env bash
# Run the locked package project against the CI job's existing Kind gateway.
set -euo pipefail
ctx=$1 namespace=$2 work=$3
package_project="$work/packages"
mkdir -p "$package_project"
cp -R compat/dbt-packages/. "$package_project/"
bash scripts/ci/kind-with-gateway.sh "$ctx" "$namespace" "$work" docker run --rm --network host --user "$(id -u):$(id -g)" \
  -e DUCKFLEET_TOKEN -e DUCKFLEET_URL -e HOME=/tmp \
  -e DUCKFLEET_COMPAT_ISOLATED=true -e DUCKFLEET_VERIFY_PACKAGE_TAGS=true \
  -v "$package_project:/project" -w /project duckfleet-dbt:local bash ./run.sh \
  | tee artifacts/kind/dbt-package-placement.log
