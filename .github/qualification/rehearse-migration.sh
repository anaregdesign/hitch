#!/usr/bin/env bash
set -euo pipefail
umask 077

fail() { printf '%s\n' "$*" >&2; exit 1; }
[[ $# == 2 && "$2" == /* && -x "$2/hitch-smoke" ]] ||
    fail 'usage: rehearse-migration.sh VERIFIED_RELEASE_RECORD ABSOLUTE_WORK_DIR'
: "${HITCH_MIGRATION_HELPER_IMAGE:?set the pinned qualification helper image}"
[[ "$HITCH_MIGRATION_HELPER_IMAGE" =~ ^alpine:3\.24@sha256:[0-9a-f]{64}$ ]] ||
    fail 'The helper image must be pinned by digest'
work=$2
helpers=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$helpers/../.." && pwd)
record="$work/verified-release.json"
resolved=$(bash "$helpers/resolve-release.sh" "$1") || fail "Invalid qualification record: $1"
if [[ ! -f "$record" ]] || ! cmp -s "$record" - <<<"$resolved"; then
    fail 'Run public pin verification for this exact release record before migration'
fi
HITCH_MIGRATION_SOURCE_TAG=$(jq -er .migration.tag "$record")
export HITCH_MIGRATION_SOURCE_TAG
source_revision=$(jq -er .migration.revision "$record")
export HITCH_MIGRATION_SOURCE_STORE_IMAGE HITCH_MIGRATION_SOURCE_GATEWAY_IMAGE
export HITCH_RELEASE_STORE_IMAGE HITCH_RELEASE_GATEWAY_IMAGE
image_ref() {
    local digest
    digest=$(jq -er "$1.images.$2.index | select(test(\"^sha256:[0-9a-f]{64}$\"))" "$record")
    printf 'ghcr.io/anaregdesign/hitch-%s@%s\n' "$2" "$digest"
}
HITCH_MIGRATION_SOURCE_STORE_IMAGE=$(image_ref '.migration' store)
HITCH_MIGRATION_SOURCE_GATEWAY_IMAGE=$(image_ref '.migration' gateway)
HITCH_RELEASE_STORE_IMAGE=$(image_ref '' store)
HITCH_RELEASE_GATEWAY_IMAGE=$(image_ref '' gateway)
export HITCH_MIGRATION_SMOKE_BINARY="$work/hitch-smoke"
export HITCH_MIGRATION_COMPOSE="$helpers/migration-compose.sh"
export HITCH_MIGRATION_EVIDENCE="$work/migration"
runtime="$HITCH_MIGRATION_EVIDENCE/fixture"
export HITCH_MIGRATION_SOURCE_COMPOSE="$runtime/legacy/deploy/compose"
export HITCH_COMPOSE_BACKUP_SOURCE_ENV='' HITCH_COMPOSE_BACKUP_RESTORE_ENV=''
export GOWORK=off GOENV=off GOTOOLCHAIN=local
export GOPROXY=https://proxy.golang.org GOSUMDB=sum.golang.org GOPRIVATE='' GONOSUMDB='' GONOPROXY=''
export GOMODCACHE="$work/modcache" GOCACHE="$work/buildcache" GOFLAGS=-modcacherw
mkdir "$HITCH_MIGRATION_EVIDENCE"
mkdir -p "$runtime/legacy"
owned=false
cleanup() {
    local status=$? failed=0 fixture volume volumes
    if [[ "$owned" == true ]]; then
        if ((status != 0)); then
            for fixture in "$HITCH_COMPOSE_BACKUP_SOURCE_ENV" "$HITCH_COMPOSE_BACKUP_RESTORE_ENV"; do
                sh "$HITCH_MIGRATION_COMPOSE" "$fixture" --profile '*' logs --no-color >&2 ||
                    echo "Could not collect migration fixture logs" >&2
            done
        fi
        sh "$HITCH_MIGRATION_COMPOSE" "$HITCH_COMPOSE_BACKUP_RESTORE_ENV" \
            --profile '*' down --volumes --remove-orphans || failed=1
        HITCH_COMPOSE_BACKUP_CUT_ID=integration-cut sh "$HITCH_MIGRATION_COMPOSE" \
            "$HITCH_COMPOSE_BACKUP_SOURCE_ENV" -f ../../deploy/compose/backup.yaml \
            --profile '*' down --volumes --remove-orphans || failed=1
        if volumes=$(docker volume ls -q); then
            for volume in "${source_project}_cut-copy-"{1,2,3} \
                          "${source_project}_backup-data-rejected-"{0,1} \
                          "${source_project}_migrated-backup-data" \
                          "${source_project}_migrated-backup-data-rejected-"{0,1}; do
                if grep -Fxq "$volume" <<<"$volumes"; then
                    docker volume rm "$volume" || failed=1
                fi
            done
        else
            failed=1
        fi
    fi
    if ((failed == 0)); then
        rm -rf -- "$runtime" || failed=1
    else
        echo "Migration fixture cleanup failed; retained $runtime for cleanup" >&2
    fi
    if ((status != 0)); then exit "$status"; fi
    exit "$failed"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

cd "$root"
printf 'Migration source: %s (%s); destination: %s (%s)\n' \
    "$HITCH_MIGRATION_SOURCE_TAG" "$source_revision" "$(jq -er .tag "$record")" "$(jq -er .revision "$record")"
git archive "$source_revision" deploy/compose/ | tar -xf - -C "$runtime/legacy"
HITCH_COMPOSE_BACKUP_SOURCE_ENV=$(TMPDIR="$runtime" go run "$HITCH_MIGRATION_SOURCE_COMPOSE/pki.go")
HITCH_COMPOSE_BACKUP_RESTORE_ENV=$(TMPDIR="$runtime" go run ./deploy/compose/pki.go)
source_project=$(sed -n 's/^COMPOSE_PROJECT_NAME=//p' "$HITCH_COMPOSE_BACKUP_SOURCE_ENV")
restore_project=$(sed -n 's/^COMPOSE_PROJECT_NAME=//p' "$HITCH_COMPOSE_BACKUP_RESTORE_ENV")
source_incarnation=$(sed -n 's/^HITCH_CLUSTER_INCARNATION=//p' "$HITCH_COMPOSE_BACKUP_SOURCE_ENV")
restore_incarnation=$(sed -n 's/^HITCH_CLUSTER_INCARNATION=//p' "$HITCH_COMPOSE_BACKUP_RESTORE_ENV")
[[ "$source_project" =~ ^hitch-store-[a-f0-9]{16}$ && "$restore_project" =~ ^hitch-store-[a-f0-9]{16}$ &&
   "$source_project" != "$restore_project" && "$source_incarnation" =~ ^[a-f0-9]{32}$ &&
   "$restore_incarnation" =~ ^[a-f0-9]{32}$ && "$source_incarnation" != "$restore_incarnation" ]] ||
    fail 'Expected distinct migration fixture projects and incarnation inputs'
volumes=$(docker volume ls -q)
for project in "$source_project" "$restore_project"; do
    containers=$(docker ps -aq --filter "label=com.docker.compose.project=$project")
    networks=$(docker network ls -q --filter "label=com.docker.compose.project=$project")
    if [[ -n "$containers" || -n "$networks" ]] || grep -q "^${project}_" <<<"$volumes"; then
        fail "Migration fixture project already exists: $project"
    fi
done
owned=true

docker pull "$HITCH_MIGRATION_HELPER_IMAGE"
for image in "$HITCH_MIGRATION_SOURCE_STORE_IMAGE" "$HITCH_MIGRATION_SOURCE_GATEWAY_IMAGE" \
             "$HITCH_RELEASE_STORE_IMAGE" "$HITCH_RELEASE_GATEWAY_IMAGE"; do
    docker pull "$image"
done
go -C store test -count=1 -timeout 4m -v -run '^TestPublishedClusterMigrationCompose$' ./integration |
    tee "$HITCH_MIGRATION_EVIDENCE/test.log"
grep -q '^--- PASS: TestPublishedClusterMigrationCompose' "$HITCH_MIGRATION_EVIDENCE/test.log" ||
    fail 'Published migration test did not pass'
sh "$HITCH_MIGRATION_COMPOSE" "$HITCH_COMPOSE_BACKUP_SOURCE_ENV" hash-stopped-source \
    >"$HITCH_MIGRATION_EVIDENCE/source-after.sha256"
diff -u "$HITCH_MIGRATION_EVIDENCE/source-before.sha256" "$HITCH_MIGRATION_EVIDENCE/source-after.sha256"
printf 'Verified distinct incarnations and unchanged stopped source files.\n'
printf 'Source and destination images (service reference and config ID):\n'
cat "$HITCH_MIGRATION_EVIDENCE/source-images.txt" "$HITCH_MIGRATION_EVIDENCE/migrator-image.txt" \
    "$HITCH_MIGRATION_EVIDENCE/isolated-images.txt" "$HITCH_MIGRATION_EVIDENCE/destination-images.txt"
