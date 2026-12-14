#!/bin/sh
# Use the Go module selected by the Store, even inside a developer workspace.
set -eu
cd "$(dirname "$0")"
export GOWORK=off
module=github.com/anaregdesign/tarp
go -C ../store mod download "$module"
src=$(go -C ../store list -mod=readonly -m -f '{{.Dir}}' "$module")
test -n "$src"
cmp lean-toolchain "$src/formal/lean-toolchain"
work=$(mktemp -d)
trap 'rm -f "$work/Tarp.olean" "$work/Tarp.lean"; rmdir "$work"' EXIT
cp "$src/formal/Tarp.lean" "$work/Tarp.lean"
lean --root="$work" -DwarningAsError=true -o "$work/Tarp.olean" "$work/Tarp.lean"
LEAN_PATH="$work${LEAN_PATH:+:$LEAN_PATH}" lake env lean -DwarningAsError=true VerifyComposition.lean
