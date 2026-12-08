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

# Gate 2 stalls only the test binary, immediately before the actual Tarp
# data fsync for the selected Raft journal. Production builds get no hook.
tarp=$(go -C "$root/store" list -m -f '{{.Dir}}' github.com/anaregdesign/tarp)
cp -R "$tarp" "$scratch/tarp"
chmod -R u+w "$scratch/tarp"
GOWORK=off go -C "$scratch" work init "$root/store" "$root/pb"
GOWORK="$scratch/go.work" go work edit -replace "github.com/anaregdesign/tarp=$scratch/tarp"
python3 - "$scratch/tarp/internal/storage/io.go" "$scratch" <<'PY'
import json
from pathlib import Path
import sys

path, scratch = map(Path, sys.argv[1:])
original = path.read_text()
sync = 'func (i *IO) Sync(f *os.File, point string) error { return i.Do(point, f.Sync) }'
if original.count(sync) != 1 or original.count('"path/filepath"') != 1:
    raise SystemExit("Tarp sync seam changed; inspect the pinned durability path")
hook = '''func (i *IO) Sync(f *os.File, point string) error {
    if arm := os.Getenv("HITCH_TIER2_WAL_ARM"); arm != "" && point == "data.sync" {
        dir, err := os.ReadFile(arm)
        if err == nil && string(dir) == filepath.Dir(f.Name()) {
            start := time.Now()
            fmt.Fprintln(os.Stderr, "tier2 raft journal data.sync stall begin")
            time.Sleep(350 * time.Millisecond)
            fmt.Fprintf(os.Stderr, "tier2 raft journal data.sync stall end ms=%d\\n", time.Since(start).Milliseconds())
        }
    }
    return i.Do(point, f.Sync)
}'''
overlay = scratch / "tarp-io.go"
overlay.write_text(original.replace('"path/filepath"', '"path/filepath"\n\t"time"').replace(sync, hook))
(scratch / "overlay.json").write_text(json.dumps({"Replace": {str(path): str(overlay)}}))
PY
GOWORK="$scratch/go.work" go -C "$root/store" build -overlay="$scratch/overlay.json" -o "$HITCH_TIER2_STORE_STALL" ./cmd/store

test_flags=(-count=1 -v -timeout=70m -run "${2:-^Test(Tier2|RegisterHistoryChecker)}")
if [[ $race == true ]]; then
  test_flags+=(-race)
fi
go -C "$root/sdk" test "${test_flags[@]}" ./integration 2>&1 | tee "$HITCH_TIER2_OUTPUT/go-test.log"
du -sk "$scratch" | awk '{ print "scratch_final_kib=" $1 }' >> "$HITCH_TIER2_OUTPUT/build.log"
