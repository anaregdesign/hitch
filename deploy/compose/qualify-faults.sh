#!/usr/bin/env bash
set -euo pipefail
umask 077

here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
if [[ $# != 2 ]]; then
    echo "usage: bash deploy/compose/qualify-faults.sh direct|gateway|both NEW_EVIDENCE_DIRECTORY" >&2
    exit 2
fi
case "$1" in
    direct|gateway) paths=("$1") ;;
    both) paths=(direct gateway) ;;
    *) echo "unknown path: $1" >&2; exit 2 ;;
esac
mkdir "$2"
evidence=$(cd "$2" && pwd)
scratch=$(mktemp -d -t hitch-parity)
fixture=''
compose() { sh "$here/hitch-compose.sh" "$fixture" "$@"; }
cleanup_fixture() {
    if [[ -z "$fixture" ]]; then
        return
    fi
    compose --profile '*' ps -a >"$evidence/$path/compose-ps.txt" || true
    compose --profile '*' logs --no-color --timestamps >"$evidence/$path/stores.log" 2>&1 || true
    compose --profile '*' down -v --remove-orphans --rmi local >"$evidence/$path/cleanup.log" 2>&1
    fixture=''
}
cleanup() {
    cleanup_fixture || true
    rm -rf "$scratch"
}
trap cleanup EXIT

cd "$root"
export GOTOOLCHAIN=${GOTOOLCHAIN:-go1.26.11}
unset GOWORK
{
    git --no-pager log -1 --format='source %H'
    git status --short
    go version
    docker version --format '{{.Server.Os}}/{{.Server.Arch}} engine {{.Server.Version}}'
    docker compose version
} >"$evidence/source.txt"
go build -o "$scratch/gateway" ./gateway/cmd/gateway

for path in "${paths[@]}"; do
    export HITCH_QUAL_PATH=$path HITCH_QUAL_LOG_DIR="$evidence/$path" HITCH_QUAL_GATEWAY="$scratch/gateway"
    mkdir "$HITCH_QUAL_LOG_DIR"
    fixture=$(TMPDIR="$scratch" go run "$here/pki.go")
    export HITCH_COMPOSE_RELEASE_ENV=$fixture
    sed -n '/^COMPOSE_PROJECT_NAME=/p; /^HITCH_CLUSTER_INCARNATION=/p' "$fixture" >"$HITCH_QUAL_LOG_DIR/fixture.txt"
    compose up -d --build store-1 store-2 store-3 2>&1 | tee "$HITCH_QUAL_LOG_DIR/setup.log"
    go -C sdk test -json -count=1 -timeout=5m -run '^TestFaultParity$' ./integration | tee "$HITCH_QUAL_LOG_DIR/test.jsonl"
    jq -es '
        map(select(.Action == "pass").Test) as $passed |
        all(.[]; .Action != "skip") and
        all([
            "TestFaultParity",
            "TestFaultParity/catalog_leader",
            "TestFaultParity/shard_leader",
            "TestFaultParity/minority_rejoin",
            "TestFaultParity/lost_responses/1pc/before_forwarding",
            "TestFaultParity/lost_responses/1pc/after_durable_apply",
            "TestFaultParity/lost_responses/2pc/before_forwarding",
            "TestFaultParity/lost_responses/2pc/after_durable_apply",
            "TestFaultParity/coordinator_exit/after_prewrite",
            "TestFaultParity/coordinator_exit/after_primary_commit",
            "TestFaultParity/split_and_relocate",
            "TestFaultParity/adopter_examples",
            "TestFaultParity/flashlight_compatibility",
            "TestFaultParity/roles_and_backup_fence"
        ][]; . as $required | $passed | index($required) != null)
    ' "$HITCH_QUAL_LOG_DIR/test.jsonl"
    cleanup_fixture
done
echo "Fault qualification evidence: $evidence"
