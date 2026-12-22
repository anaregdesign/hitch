#!/bin/sh
# Use this checkout for both sides, even when standalone CI sets GOWORK=off.
set -eu
cd "$(dirname "$0")"
sh verify-health.sh
dir=$(mktemp -d)
trap 'rm -rf "$dir"' EXIT
export HITCH_LEAN_CASES="$dir/cases.json"
lake env lean -DwarningAsError=true --run Differential.lean > "$HITCH_LEAN_CASES" || {
  cat "$HITCH_LEAN_CASES" >&2
  exit 1
}
cd ..
export GOWORK="$PWD/go.work"
go test -count=1 -tags leandiff -v -run '^TestLean(Lifecycle|Retention|Admission|Ingress|SDK|Store|Catalog|Handoff|Grant|Opening|AssignmentBatch|SubscriptionSet|StoreHealth|GatewayHealth)$' \
    ./sdk ./store/internal/node ./sdk/internal/kv ./store/internal/config ./store/internal/catalog ./store/internal/messaging ./store/cmd/store ./gateway/cmd/gateway > "$dir/results" 2>&1 || {
  cat "$dir/results" >&2
  exit 1
}
cat "$dir/results"
for suite in Lifecycle Retention Admission Ingress SDK Store Catalog Handoff Grant Opening AssignmentBatch SubscriptionSet StoreHealth GatewayHealth; do
  grep -q "^--- PASS: TestLean$suite " "$dir/results" || {
    echo "Missing differential suite: $suite" >&2
    exit 1
  }
done
