#!/usr/bin/env bash
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
dir=$(mktemp -d "${TMPDIR:-/tmp}/hitch-online-backup-smoke.XXXXXXXX")
source_fixture=''
restore_fixture=''
backup_volume=''
owned=false
compose_source() { sh "$here/hitch-compose.sh" "$source_fixture" -f "$here/release.yaml" "$@"; }
compose_restore() {
    HITCH_COMPOSE_RESTORE_VOLUME="$backup_volume" \
        sh "$here/hitch-compose.sh" "$restore_fixture" -f "$here/restore.yaml" -f "$here/release.yaml" "$@"
}
cleanup() {
    local status=$? cleanup_status=0
    if [[ "$owned" == true ]]; then
        if ((status != 0)); then
            [[ -n "$source_fixture" ]] && { compose_source --profile '*' logs --no-color >&2 || echo 'Could not collect source Compose logs' >&2; }
            [[ -n "$restore_fixture" ]] && { compose_restore --profile '*' logs --no-color >&2 || echo 'Could not collect restore Compose logs' >&2; }
        fi
        [[ -n "$restore_fixture" ]] && { compose_restore --profile '*' down --volumes --remove-orphans || cleanup_status=$?; }
        [[ -n "$source_fixture" ]] && { compose_source --profile '*' down --volumes --remove-orphans || cleanup_status=$?; }
        if [[ -n "$backup_volume" ]] && docker volume inspect "$backup_volume" >/dev/null 2>&1; then
            docker volume rm "$backup_volume" >/dev/null || cleanup_status=$?
        fi
    fi
    if ((cleanup_status == 0)); then
        # A downloaded Go toolchain can leave read-only directories even
        # with -modcacherw. Only touch the fixture's private module cache.
        if [[ -d "$dir/modules" ]]; then
            find "$dir/modules" -type d -exec chmod u+w {} + || cleanup_status=$?
        fi
        rm -rf -- "$dir" || cleanup_status=$?
    else
        echo "Online backup Compose fixture cleanup failed; retained $dir for cleanup" >&2
    fi
    if ((status != 0)); then exit "$status"; fi
    exit "$cleanup_status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

: "${HITCH_RELEASE_STORE_IMAGE:?set the Store image reference by digest}"
: "${HITCH_RELEASE_GATEWAY_IMAGE:?set the Gateway image reference by digest}"
helper_image=${HITCH_RELEASE_HELPER_IMAGE:-alpine:3.24@sha256:f59abe656b692d901e184be3445e084786602108599d2a51d229c0f5a48c71bf}
client=${HITCH_RELEASE_SMOKE_BINARY:-}
if [[ -n "$client" ]]; then
    [[ "$client" == /* && -x "$client" ]] || { echo 'Expected an absolute path to the executable release probe' >&2; exit 2; }
else
    : "${HITCH_RELEASE_SDK_VERSION:?set the published SDK version}"
fi

export GOWORK=off GOENV=off
if [[ -n "$client" ]]; then
    export GOTOOLCHAIN=local
else
    export GOTOOLCHAIN=go1.26.11
fi
source_fixture=$(TMPDIR="$dir" go run "$here/pki.go")
restore_fixture=$(TMPDIR="$dir" go run "$here/pki.go")
source_pki_dir="$(dirname "$source_fixture")"
restore_pki_dir="$(dirname "$restore_fixture")"
source_project=$(sed -n 's/^COMPOSE_PROJECT_NAME=//p' "$source_fixture")
restore_project=$(sed -n 's/^COMPOSE_PROJECT_NAME=//p' "$restore_fixture")
source_incarnation=$(sed -n 's/^HITCH_CLUSTER_INCARNATION=//p' "$source_fixture")
restore_incarnation=$(sed -n 's/^HITCH_CLUSTER_INCARNATION=//p' "$restore_fixture")
if [[ ! "$source_project" =~ ^hitch-store-[a-f0-9]{16}$ ||
      ! "$restore_project" =~ ^hitch-store-[a-f0-9]{16}$ ||
      "$source_project" == "$restore_project" ||
      "$source_incarnation" == "$restore_incarnation" ]]; then
    echo 'Expected distinct source and restore Compose fixtures and incarnations' >&2
    exit 1
fi
for project in "$source_project" "$restore_project"; do
    containers=$(docker ps -aq --filter "label=com.docker.compose.project=$project")
    networks=$(docker network ls -q --filter "label=com.docker.compose.project=$project")
    volumes=$(docker volume ls -q --filter "label=com.docker.compose.project=$project")
    if [[ -n "$containers$networks$volumes" ]]; then
        echo "Compose fixture project already exists: $project" >&2
        exit 1
    fi
done

linux_client=$client
if [[ -z "$client" ]]; then
    sdk_version=$HITCH_RELEASE_SDK_VERSION
    pb_version=${HITCH_RELEASE_PB_VERSION:?set the matching Protobuf module version}
    mkdir "$dir/module"
    cp "$root/deploy/smoke.go" "$dir/module/smoke.go"
    export GOMODCACHE="$dir/modules" GOPROXY=https://proxy.golang.org GOSUMDB=sum.golang.org
    export GOPRIVATE='' GONOSUMDB='' GONOPROXY='' GOFLAGS=-modcacherw
    (
        cd "$dir/module"
        go mod init example.com/hitch-online-backup-smoke
        go get "github.com/anaregdesign/hitch/sdk@$sdk_version"
        if [[ "$(go list -m -f '{{.Version}}' github.com/anaregdesign/hitch/sdk)" != "$sdk_version" ||
              "$(go list -m -f '{{.Version}}' github.com/anaregdesign/hitch/pb)" != "$pb_version" ]]; then
            echo "Expected published SDK $sdk_version and PB $pb_version" >&2
            exit 1
        fi
        CGO_ENABLED=0 GOOS=linux GOARCH="$(docker version --format '{{.Server.Arch}}')" \
            go build -trimpath -o "$dir/hitch-smoke-linux" smoke.go
    )
    linux_client="$dir/hitch-smoke-linux"
    chmod 0755 "$linux_client"
fi

probe() {
    local network=$1 pki_dir=$2 role=$3 phase=$4 run_id=${5:-} origin=${6:-}
    docker run --rm --network "$network" --read-only --cap-drop ALL \
        --security-opt no-new-privileges --user 65532:65532 \
        --volume "$pki_dir/$role:/fixture/$role:ro" --volume "$linux_client:/hitch-smoke:ro" \
        --env HITCH_SMOKE_PKI_DIR=/fixture --env "HITCH_SMOKE_PHASE=$phase" \
        --env "HITCH_SMOKE_RUN=$run_id" --env "HITCH_SMOKE_ORIGIN=$origin" \
        "$helper_image" /hitch-smoke
}

backup_volume="${source_project}_online-backup"
owned=true
docker volume create "$backup_volume" >/dev/null
docker run --rm --network none --cap-drop ALL --cap-add CHOWN --security-opt no-new-privileges \
    --volume "$backup_volume:/backup" "$helper_image" \
    sh -ceu 'chmod 0700 /backup && chown 65532:65532 /backup'

compose_source up -d --no-build store-1 store-2 store-3 gateway-1
probe "${source_project}_default" "$source_pki_dir" coordinator write "" ""

docker run --rm --network "${source_project}_default" --read-only --cap-drop ALL \
    --security-opt no-new-privileges --user 65532:65532 \
    --volume "$source_pki_dir/operator:/etc/hitch/pki:ro" \
    --volume "$backup_volume:/var/lib/hitch-backup" \
    --env "HITCH_STORE_SEEDS=1=https://store-1:8443,2=https://store-2:8443,3=https://store-3:8443" \
    --env "HITCH_BACKUP_OPERATOR_ID=test-operator" \
    --env "HITCH_BACKUP_CUT_ID=published-online-cut" \
    --env "HITCH_BACKUP_DEST_DIR=/var/lib/hitch-backup/cut" \
    --env "HITCH_TLS_CA_FILE=/etc/hitch/pki/ca.pem" \
    --env "HITCH_TLS_CERT_FILE=/etc/hitch/pki/cert.pem" \
    --env "HITCH_TLS_KEY_FILE=/etc/hitch/pki/key.pem" \
    --entrypoint /usr/local/bin/hitch-cluster-backup \
    "$HITCH_RELEASE_STORE_IMAGE"

# Confirm live writes continue unblocked on the source cluster after the online cut.
probe "${source_project}_default" "$source_pki_dir" coordinator write "-post-cut" ""
probe "${source_project}_default" "$source_pki_dir" client read "-post-cut" "https://gateway-1:8443"
compose_source --profile '*' down --volumes --remove-orphans
source_fixture=''

compose_restore up -d --no-build store-1 store-2 store-3
compose_restore --profile restore-verify run --rm --no-deps restore-verify
probe "${restore_project}_default" "$restore_pki_dir" coordinator read "" ""
probe "${restore_project}_default" "$restore_pki_dir" coordinator absent "-post-cut" ""
compose_restore up -d --no-build gateway-1
probe "${restore_project}_default" "$restore_pki_dir" client read "" "https://gateway-1:8443"
probe "${restore_project}_default" "$restore_pki_dir" client absent "-post-cut" "https://gateway-1:8443"
echo "Published images passed online backup, hitch-verify-restore, and fresh-incarnation Direct and Gateway readback."
