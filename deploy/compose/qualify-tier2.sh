#!/usr/bin/env bash
set -euo pipefail
umask 077

race=false
if [[ ${1:-} == -race ]]; then
  race=true
  shift
fi
if [[ $# -lt 1 || $# -gt 2 ]]; then
  echo "usage: $0 [-race] NEW_OUTPUT_DIRECTORY [TEST_REGEX]" >&2
  exit 2
fi
root=$(cd "$(dirname "$0")/../.." && pwd -P)
mkdir "$1"
export HITCH_TIER2_OUTPUT
HITCH_TIER2_OUTPUT=$(cd "$1" && pwd -P)
scratch=$(mktemp -d "${TMPDIR:-/tmp}/hitch-tier2.XXXXXXXX")
trap 'rm -rf -- "$scratch"' EXIT
export TMPDIR="$scratch" GOTMPDIR="$scratch" GOWORK="$root/go.work"
export HITCH_TIER2_STORE="$scratch/store" HITCH_TIER2_STORE_STALL="$scratch/store-stall"
export HITCH_TIER2_GATEWAY="$scratch/gateway" HITCH_TIER2_PKI

printf 'revision=%s\n' "$(git -C "$root" rev-parse HEAD)" > "$HITCH_TIER2_OUTPUT/build.log"
printf 'driver_race=%s\n' "$race" >> "$HITCH_TIER2_OUTPUT/build.log"
go version >> "$HITCH_TIER2_OUTPUT/build.log"
go -C "$root/store" list -m github.com/anaregdesign/tarp >> "$HITCH_TIER2_OUTPUT/build.log"
go -C "$root/store" build -o "$HITCH_TIER2_STORE" ./cmd/store
go -C "$root/gateway" build -o "$HITCH_TIER2_GATEWAY" ./cmd/gateway
pki_env=$(go -C "$root" run deploy/compose/pki.go)
HITCH_TIER2_PKI=$(dirname "$pki_env")

# Gate 2 stalls the selected Raft journal after writing a frame and its
# selector, immediately before the real fsync. Only the fault binary uses
# the overlay. Match the following index operation to exclude startup syncs.
python3 - "$root/store/internal/consensus/wal.go" "$scratch" <<'PY'
import json
from pathlib import Path
import sys

path, scratch = map(Path, sys.argv[1:])
original = path.read_text()
sync = """	if err := w.active.Sync(); err != nil {
		return err
	}
	if err := w.indexFrame(w.last, w.end, buf); err != nil {"""
if original.count(sync) != 1 or original.count('"syscall"') != 1:
    raise SystemExit("StoreWAL append changed; inspect the frame durability path")
hook = r'''	if arm := os.Getenv("HITCH_TIER2_WAL_ARM"); arm != "" {
		if selected, err := os.ReadFile(arm); err == nil {
			if dir, err := filepath.EvalSymlinks(w.dir.Name()); err == nil && dir == string(selected) {
				start := time.Now()
				fmt.Fprintln(os.Stderr, "tier2 raft journal data.sync stall begin")
				time.Sleep(350 * time.Millisecond)
				fmt.Fprintf(os.Stderr, "tier2 raft journal data.sync stall end ms=%d\n", time.Since(start).Milliseconds())
			}
		}
	}
'''
overlay = scratch / "wal.go"
overlay.write_text(original.replace('"syscall"', '"syscall"\n\t"time"').replace(sync, hook + sync))
(scratch / "overlay.json").write_text(json.dumps({"Replace": {str(path): str(overlay)}}))
PY
go -C "$root/store" build -overlay="$scratch/overlay.json" -o "$HITCH_TIER2_STORE_STALL" ./cmd/store

test_flags=(-count=1 -v -timeout=70m -run "${2:-^Test(Tier2|RegisterHistoryChecker)}")
if [[ $race == true ]]; then
  test_flags+=(-race)
fi
go -C "$root/sdk" test "${test_flags[@]}" ./integration 2>&1 | tee "$HITCH_TIER2_OUTPUT/go-test.log"
du -sk "$scratch" | awk '{ print "scratch_final_kib=" $1 }' >> "$HITCH_TIER2_OUTPUT/build.log"
