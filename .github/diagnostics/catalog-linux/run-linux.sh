#!/usr/bin/env bash
set -euo pipefail
umask 077

here="$(cd "$(dirname "$0")" && pwd -P)"
repo="$(git -C "$here" rev-parse --show-toplevel)"
out="${1:?evidence directory required}"
case "$out" in /*) ;; *) exit 2 ;; esac
mkdir "$out"
source_commit=13a807c296f8466a63de1c05ad971277f846e689
source_tree=d31561d63b6dc7cd9a045ccd6630fc131a28beeb
workspace="$(mktemp -d "${RUNNER_TEMP:?}/hitch-catalog.XXXXXXXX")"
src="$workspace/source"
pb=github.com/anaregdesign/hitch/pb
test "$(git -C "$repo" rev-parse HEAD)" = "${GITHUB_SHA:?}"
test "$(git -C "$repo" rev-parse HEAD^)" = "$source_commit"
test "$(git -C "$repo" rev-parse "$source_commit^{tree}")" = "$source_tree"
test "$(go env GOOS)/$(go env GOARCH)/$(go env GOVERSION)" = linux/arm64/go1.27.3

export GOENV=off GOTOOLCHAIN=local GOTELEMETRY=off
export GOPROXY=https://proxy.golang.org GOSUMDB=sum.golang.org
export GOMODCACHE="$workspace/modcache" GOCACHE="$workspace/go-cache"

status() {
    printf '%s\n' "$1" | tee "$out/status.txt"
}

filesystem="$(findmnt -n -o FSTYPE -T "$workspace")"
mount_opts="$(findmnt -n -o OPTIONS -T "$workspace")"
{
    printf 'source_commit=%s\nsource_tree=%s\nworkflow_commit=%s\n' "$source_commit" "$source_tree" "$GITHUB_SHA"
    go version
    uname -srmo
    printf 'vcpus=%s\nfilesystem=%s\nmount_options=%s\n' "$(nproc)" "$filesystem" "$mount_opts"
    for metric in cpu.max cpuset.cpus.effective memory.max; do
        if [[ -r "/sys/fs/cgroup/$metric" ]]; then
            printf '%s=' "$metric"
            cat "/sys/fs/cgroup/$metric"
        fi
    done
    df -Pk "$workspace" | awk 'NR==2 { print "available_kib=" $4 }'
} | tee "$out/environment.log"
case "$filesystem" in ext4|xfs|btrfs) ;; *) status 'blocked: filesystem is not a qualifying durable local mount'; exit 1 ;; esac
if [[ ",$mount_opts," =~ ,(nobarrier|barrier=0), ]]; then
    status 'blocked: durable mount options have changed'
    exit 1
fi

mkdir "$src"
git -C "$repo" archive "$source_commit" store sdk deploy/compose/pki.go | tar -xf - -C "$src"
GOENV=off GOWORK=off go -C "$workspace" work init ./source/store ./source/sdk
export GOWORK="$workspace/go.work"
go -C "$src/store" mod download -json "$pb@v0.4.0" > "$workspace/pb.json"
python3 - "$workspace/pb.json" "$src" <<'PY' | tee "$out/dependency.log"
import json, sys
from pathlib import Path

v = json.loads(Path(sys.argv[1]).read_text())
src = Path(sys.argv[2])
assert v["Path"] == "github.com/anaregdesign/hitch/pb" and v["Version"] == "v0.4.0"
prefix = f'{v["Path"]} {v["Version"]}'
for module in ("store", "sdk"):
    sums = (src / module / "go.sum").read_text().splitlines()
    assert prefix + " " + v["Sum"] in sums, module
    assert prefix + "/go.mod " + v["GoModSum"] in sums, module
print(prefix, v["Sum"], v["GoModSum"])
PY
pin="$(go -C "$src/store" list -mod=readonly -m -f '{{.Version}} main={{.Main}} replace={{.Replace}}' "$pb")"
test "$pin" = 'v0.4.0 main=false replace=<nil>'
printf '%s\n' "$pin" | tee -a "$out/dependency.log"
git -C "$src" apply --unidiff-zero "$here/fixture-receipts.patch"
cp "$here/catalog_timestamp_diagnosis_test.go" "$here/qualification_periodic_test.go" "$src/store/internal/node/"
GOWORK=off GOPROXY=off go build -trimpath -o "$workspace/pki" "$src/deploy/compose/pki.go"

build() {
    go -C "$src/store" test -mod=readonly -c -trimpath -o "$workspace/$1.test" ./internal/node
    (cd "$workspace" && sha256sum "$1.test") >> "$out/binaries.sha256"
}

idle() {
    local label="$1"
    df -Pk "$workspace" | awk 'NR==2 { print "available_kib=" $4; if ($4 < 10485760) exit 1 }' >> "$out/$label-idle.log" || return 1
    date -u '+idle_utc=%Y-%m-%dT%H:%M:%SZ' >> "$out/$label-idle.log"
    vmstat -n 1 6 >> "$out/$label-idle.log" || return 1
    tail -n 5 "$out/$label-idle.log" | awk '
        NF < 16 { bad=1 }
        $9+$10 > 8192 { streak++ }
        $9+$10 <= 8192 { streak=0 }
        streak >= 2 { bad=1 }
        END { if (bad || NR != 5) exit 1 }'
}

run_case() {
    local label="$1" bin="$2" testname="$3" order="$4" limit="$5" samples="$6"
    local cut="$workspace/$label" pkifile monitor rc
    mkdir "$cut"
    pkifile="$(TMPDIR="$cut" "$workspace/pki")"
    if ! idle "$label"; then
        status "blocked: shared I/O or disk guard ($label); test was not started"
        return 1
    fi
    date -u '+measurement_start_utc=%Y-%m-%dT%H:%M:%SZ' > "$out/$label-io.log"
    if [[ -r /proc/pressure/io ]]; then cat /proc/pressure/io >> "$out/$label-io.log"; fi
    vmstat -n 1 "$samples" > "$cut/vmstat.log" &
    monitor=$!
    rc=0
    HITCH_NATIVE_PKI_DIR="$(dirname "$pkifile")" TMPDIR="$cut" HITCH_CATALOG_DIAG_ORDER="$order" \
        "$workspace/$bin.test" -test.run "^$testname\$" -test.v -test.count=1 -test.timeout="$limit" \
        > "$cut/test.log" 2>&1 || rc=$?
    date -u '+measurement_end_utc=%Y-%m-%dT%H:%M:%SZ' >> "$out/$label-io.log"
    if [[ -r /proc/pressure/io ]]; then cat /proc/pressure/io >> "$out/$label-io.log"; fi
    cp "$cut/test.log" "$out/$label.log"
    printf 'exit=%s\n' "$rc" >> "$out/$label.log"
    wait "$monitor"
    cat "$cut/vmstat.log" >> "$out/$label-io.log"
    grep -v ' DIAG ' "$out/$label.log" | tail -n 42
    if [[ "$rc" != 0 ]] || ! grep -Eq -- "^--- PASS: $testname " "$out/$label.log"; then
        status "failed: $label; recorded original outcomes, no rerun"
        return 1
    fi
}

status 'starting: metrics-only matched comparison'
build metrics
run_case metrics metrics TestQualificationCatalogTimestampDiagnosis abba 3m15s 84
python3 "$here/analyze.py" "$out/metrics.log" > "$out/metrics-summary.json"

status 'running: one correlation trace for the unresolved durability spans'
git -C "$src" apply --unidiff-zero "$here/ready-trace.patch"
build trace
run_case trace trace TestQualificationCatalogTimestampDiagnosis ba 3m15s 53
python3 "$here/analyze.py" "$out/trace.log" > "$out/trace-summary.json"

if ! python3 "$here/analyze.py" --health "$out/metrics-summary.json" "$out/trace-summary.json" | tee "$out/health.log"; then
    status 'blocked: short persistent Linux controls did not establish healthy evidence; no policy CAS'
    exit 1
fi
git -C "$src" apply --unidiff-zero -R "$here/ready-trace.patch"
cmp "$src/store/internal/node/catalog_timestamp_diagnosis_test.go" "$here/catalog_timestamp_diagnosis_test.go"
cmp "$src/store/internal/node/node.go" <(git -C "$repo" show "$source_commit:store/internal/node/node.go")
cmp "$src/store/internal/consensus/replica.go" <(git -C "$repo" show "$source_commit:store/internal/consensus/replica.go")
test ! -e "$src/store/internal/consensus/catalog_diagnostic.go"

status 'running: original three-window/150 ms qualification with Ready tracing removed'
run_case periodic metrics TestQualificationPeriodicSplitMeasured abba 4m30s 165
grep -q 'stale_cas=409 enabled_revision=2' "$out/periodic.log"
grep -q 'child_raft_voter_stores=' "$out/periodic.log"
grep -q 'original cursor resumed' "$out/periodic.log"
status 'verified: periodic opt-in, split and physical voter move with original ACK and Scan witnesses (single runner only)'
