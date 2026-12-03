#!/usr/bin/env bash
set -euo pipefail
umask 077

[[ $# == 1 && "$1" == /* && ! -e "$1" ]]
evidence=$1
helpers=$(cd "$(dirname "$0")" && pwd)
mkdir -- "$evidence"
runtime="$evidence/disposable"
mkdir "$runtime"
candidate=c3c673a7b4531db8330e64d2357f1d956f7525b1
source_revision=fae08f8566a952b512da93f9be7d92173b54948a
published=${HITCH_MIGRATION_PUBLIC_RECORD:-}
if [[ -n "$published" ]]; then
    [[ "$published" == /* ]]
    candidate=$(jq -er '.source_revision | select(test("^[0-9a-f]{40}$"))' "$published")
    export HITCH_MIGRATION_DEST_STORE_IMAGE
    HITCH_MIGRATION_DEST_STORE_IMAGE=$(jq -er '.images[] | select(.service=="store") |
        .reference | select(test("^ghcr\\.io/anaregdesign/hitch-store@sha256:[0-9a-f]{64}$"))' "$published")
    export HITCH_MIGRATION_DEST_GATEWAY_IMAGE
    HITCH_MIGRATION_DEST_GATEWAY_IMAGE=$(jq -er '.images[] | select(.service=="gateway") |
        .reference | select(test("^ghcr\\.io/anaregdesign/hitch-gateway@sha256:[0-9a-f]{64}$"))' "$published")
    sdk_version=$(jq -er '.modules[] | select(.path=="github.com/anaregdesign/hitch/sdk") |
        .version | select(test("^v[0-9]+\\.[0-9]+\\.[0-9]+$"))' "$published")
    pb_version=$(jq -er '.modules[] | select(.path=="github.com/anaregdesign/hitch/pb") |
        .version | select(test("^v[0-9]+\\.[0-9]+\\.[0-9]+$"))' "$published")
    cp "$published" "$evidence/destination-provenance.json"
fi
export HITCH_RELEASE_STORE_IMAGE=ghcr.io/anaregdesign/hitch-store@sha256:fe666c35a6045abc4e76359b28d2ba6cd5cce97abe5ff4f50f6cf61f50e75ec2
export HITCH_RELEASE_GATEWAY_IMAGE=ghcr.io/anaregdesign/hitch-gateway@sha256:6b13dff2895c185beaf3ada775105b53614a7b8b39c5d22419afcf596df29ed1
export GOWORK=off GOTOOLCHAIN=go1.26.11
export GOPROXY=https://proxy.golang.org GOSUMDB=sum.golang.org
export GOPRIVATE='' GONOSUMDB='' GONOPROXY='' GOFLAGS=''
export HITCH_COMPOSE_BACKUP_SOURCE_ENV='' HITCH_COMPOSE_BACKUP_RESTORE_ENV=''
mkdir "$runtime/candidate" "$runtime/released" "$runtime/docker"

here="$runtime/candidate/deploy/compose"
released="$runtime/released/deploy/compose"
export HITCH_MIGRATION_EVIDENCE="$evidence"
export HITCH_MIGRATION_RELEASED_COMPOSE="$released"
cleanup() {
    local failed=0 status=$?
    for fixture in "$HITCH_COMPOSE_BACKUP_SOURCE_ENV" "$HITCH_COMPOSE_BACKUP_RESTORE_ENV"; do
        if [[ -n "$fixture" ]]; then
            sh "$here/hitch-compose.sh" "$fixture" --profile '*' ps -a >>"$evidence/compose-ps.txt" 2>&1 || true
            sh "$here/hitch-compose.sh" "$fixture" --profile '*' logs --no-color --timestamps >>"$evidence/stores.log" 2>&1 || true
            if [[ "$status" == 0 && "$fixture" == "$HITCH_COMPOSE_BACKUP_RESTORE_ENV" ]]; then
                sh "$here/hitch-compose.sh" "$fixture" down --volumes >>"$evidence/cleanup.log" 2>&1 || failed=1
            else
                sh "$here/hitch-compose.sh" "$fixture" down >>"$evidence/cleanup.log" 2>&1 || failed=1
            fi
        fi
    done
    if [[ "$status" == 0 && -n "${source_project:-}" ]]; then
        for id in 1 2 3; do
            docker volume rm "${source_project}_cut-copy-$id" >>"$evidence/cleanup.log" 2>&1 || failed=1
        done
        docker volume rm "${source_project}_backup-data-rejected-0" \
            "${source_project}_backup-data-rejected-1" >>"$evidence/cleanup.log" 2>&1 || failed=1
    fi
    if [[ -f "$evidence/projects.txt" ]]; then
        while read -r role project; do
            printf '[%s]\n' "$role"
            docker volume ls --filter "label=com.docker.compose.project=$project" --format '{{.Name}}'
        done <"$evidence/projects.txt" >"$evidence/retained-volumes.txt"
    fi
    if [[ -d "$runtime/module-cache" ]]; then
        chmod -R u+w "$runtime/module-cache"
    fi
    if [[ "$status" == 0 && "$failed" == 0 ]]; then
        rm -r -- "$evidence/disposable"
    elif [[ "$failed" != 0 ]]; then
        echo "Failed to stop a disposable migration fixture; retained $runtime" >&2
        return 1
    fi
}
trap cleanup EXIT

{
    printf 'source_public_image_revision=%s\ncandidate_source_revision=%s\n' "$source_revision" "$candidate"
    printf 'store_source_image=%s\ngateway_source_image=%s\n' "$HITCH_RELEASE_STORE_IMAGE" "$HITCH_RELEASE_GATEWAY_IMAGE"
    if [[ -n "$published" ]]; then
        printf 'store_destination_image=%s\ngateway_destination_image=%s\n' "$HITCH_MIGRATION_DEST_STORE_IMAGE" "$HITCH_MIGRATION_DEST_GATEWAY_IMAGE"
        printf 'destination_sdk=%s\ndestination_pb=%s\n' "$sdk_version" "$pb_version"
    fi
    docker version --format '{{.Server.Os}}/{{.Server.Arch}} Docker {{.Server.Version}}'
    docker compose version
    go version
    git ls-remote --heads --tags origin refs/heads/main 'refs/tags/v*' 'refs/tags/sdk/v*' 'refs/tags/pb/v*'
} >"$evidence/source.txt"

docker_endpoint=${DOCKER_HOST:-$(docker context inspect --format '{{.Endpoints.docker.Host}}')}
for service in store gateway; do
    case "$service" in
        store) image=$HITCH_RELEASE_STORE_IMAGE ;;
        gateway) image=$HITCH_RELEASE_GATEWAY_IMAGE ;;
    esac
    for attempt in 1 2 3; do
        if docker buildx imagetools inspect --raw "$image" >"$evidence/source-$service-index.json"; then break; fi
        sleep "$attempt"
    done
    jq -e '[.manifests[] | select(.platform.os == "linux") | .platform.os + "/" + .platform.architecture] | sort == ["linux/amd64","linux/arm64"]' \
        "$evidence/source-$service-index.json" >/dev/null
    env -u DOCKER_CONTEXT DOCKER_HOST="$docker_endpoint" docker --config "$runtime/docker" pull "$image" >"$evidence/source-$service-pull.log"
    [[ "$(docker image inspect --format '{{index .Config.Labels "org.opencontainers.image.revision"}}' "$image")" == "$source_revision" ]]
    docker image inspect --format '{{.Id}} {{json .RepoDigests}} {{.Architecture}} {{json .Config.Labels}}' \
        "$image" >>"$evidence/selected-images.txt"
    if [[ -n "$published" ]]; then
        case "$service" in
            store) destination_image=$HITCH_MIGRATION_DEST_STORE_IMAGE ;;
            gateway) destination_image=$HITCH_MIGRATION_DEST_GATEWAY_IMAGE ;;
        esac
        env -u DOCKER_CONTEXT DOCKER_HOST="$docker_endpoint" docker --config "$runtime/docker" pull "$destination_image" \
            >"$evidence/destination-$service-pull.log"
        [[ "$(docker image inspect --format '{{index .Config.Labels "org.opencontainers.image.revision"}}' "$destination_image")" == "$candidate" ]]
        docker image inspect --format '{{.Id}} {{json .RepoDigests}} {{.Architecture}} {{json .Config.Labels}}' \
            "$destination_image" >>"$evidence/selected-images.txt"
    fi
done

git archive "$candidate" | tar -xf - -C "$runtime/candidate"
git archive "$source_revision" deploy/compose/ | tar -xf - -C "$runtime/released"
cd "$runtime/candidate"
HITCH_COMPOSE_BACKUP_SOURCE_ENV=$(TMPDIR="$runtime" go run "$released/pki.go")
HITCH_COMPOSE_BACKUP_RESTORE_ENV=$(TMPDIR="$runtime" go run ./deploy/compose/pki.go)
source_project=$(sed -n 's/^COMPOSE_PROJECT_NAME=//p' "$HITCH_COMPOSE_BACKUP_SOURCE_ENV")
restore_project=$(sed -n 's/^COMPOSE_PROJECT_NAME=//p' "$HITCH_COMPOSE_BACKUP_RESTORE_ENV")
[[ "$source_project" != "$restore_project" && "$source_project" =~ ^hitch-store-[a-f0-9]{16}$ && "$restore_project" =~ ^hitch-store-[a-f0-9]{16}$ ]]
printf 'source %s\nrestored %s\n' "$source_project" "$restore_project" >"$evidence/projects.txt"
for fixture in "$HITCH_COMPOSE_BACKUP_SOURCE_ENV" "$HITCH_COMPOSE_BACKUP_RESTORE_ENV"; do
    grep '^HITCH_CLUSTER_INCARNATION=' "$fixture"
done >"$evidence/configured-incarnations.txt"
if [[ -z "$published" ]]; then
    sh "$here/hitch-compose.sh" "$HITCH_COMPOSE_BACKUP_RESTORE_ENV" build store-1 gateway-1 >"$evidence/candidate-build.log" 2>&1
    for service in store gateway; do
        docker image inspect --format '{{.Id}} {{json .RepoTags}} {{.Architecture}}' "hitch-$service-dev:$restore_project" >>"$evidence/selected-images.txt"
    done
else
    cp "$helpers/migration-published-verifier.yaml" "$evidence/published-verifier.yaml"
fi

# Adapt only the test harness after building the unmodified candidate images.
mv -- "$here/hitch-compose.sh" "$here/hitch-compose-base.sh"
cp "$helpers/migration-compose-wrapper.sh" "$here/hitch-compose.sh"
cp "$helpers/migration-source-copies.yaml" "$evidence/source-copies.yaml"
cp "$helpers/migration-compose-wrapper.sh" "$helpers/migration-test.patch" "$helpers/rehearse-v020-migration.sh" "$evidence/"
git apply --recount --check "$evidence/migration-test.patch"
git apply --recount "$evidence/migration-test.patch"
gofmt -w store/integration/backup_test.go store/integration/transaction_test.go deploy/smoke.go
arch=$(docker version --format '{{.Server.Arch}}')
if [[ -z "$published" ]]; then
    CGO_ENABLED=0 GOOS=linux GOARCH="$arch" go -C sdk build -trimpath -o "$runtime/hitch-smoke" ../deploy/smoke.go
else
    mkdir "$runtime/smoke"
    cp deploy/smoke.go "$runtime/smoke/smoke.go"
    go1="$(go env GOROOT)/bin/go"
    (
        set -e
        cd "$runtime/smoke"
        export GOMODCACHE="$runtime/module-cache" GOENV=off GOTOOLCHAIN=local
        "$go1" mod init example.com/hitch-public-migration
        "$go1" get "github.com/anaregdesign/hitch/sdk@$sdk_version"
        test "$("$go1" list -m -f '{{.Version}}' github.com/anaregdesign/hitch/sdk)" = "$sdk_version"
        test "$("$go1" list -m -f '{{.Version}}' github.com/anaregdesign/hitch/pb)" = "$pb_version"
        "$go1" mod verify
        CGO_ENABLED=0 GOOS=linux GOARCH="$arch" "$go1" build -trimpath -o "$runtime/hitch-smoke" smoke.go
        "$go1" version -m "$runtime/hitch-smoke"
    ) >"$evidence/published-client-build.log" 2>&1
fi
HITCH_MIGRATION_SMOKE_BINARY="$runtime/hitch-smoke" go -C store test -count=1 -timeout 4m -v -run '^TestClusterBackupCompose$' ./integration \
    | tee "$evidence/test.log"

grep -q '^--- PASS: TestClusterBackupCompose' "$evidence/test.log"
grep -q 'verified migration records via the direct SDK after restart' "$evidence/test.log"
sh "$here/hitch-compose.sh" "$HITCH_COMPOSE_BACKUP_SOURCE_ENV" migration-hash after
diff -u "$evidence/source-before.sha256" "$evidence/source-after.sha256" >"$evidence/source-immutable.diff"
docker run --rm --pull=never --network none --read-only --cap-drop ALL \
    --security-opt no-new-privileges --user 65532:65532 \
    --mount "type=volume,source=${source_project}_backup-data,target=/backup,readonly" \
    alpine:3.24 cat /backup/cut/manifest.json >"$evidence/cut-manifest.json"
jq -e '.Format == 1 and (.Shards | length == 3) and ([.Shards[].Records] | add == 6)' "$evidence/cut-manifest.json" >/dev/null
if [[ -n "$published" ]]; then
    test -s "$evidence/destination-running-image-ids.txt"
    test -s "$evidence/destination-verifier-image.json"
fi
