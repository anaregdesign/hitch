#!/bin/sh
set -eu
cd "$(dirname "$0")"
dir=$(mktemp -d)
trap 'rm -rf "$dir"' EXIT
lake env leanchecker Hitch.Health
lake env lean -DwarningAsError=true --run HealthCases.lean > "$dir/cases"
for role in store gateway; do
  (cd "../$role" && GOWORK=off HITCH_HEALTH_CASES="$dir/cases" go test -count=1 -tags leandiff -v -run '^TestLeanHealth$' ./internal/health) >"$dir/result" 2>&1 || {
    cat "$dir/result" >&2
    exit 1
  }
  cat "$dir/result"
  grep -q '^--- PASS: TestLeanHealth ' "$dir/result"
done
