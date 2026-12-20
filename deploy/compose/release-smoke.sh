#!/usr/bin/env bash
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
dir=$(mktemp -d "${TMPDIR:-/tmp}/hitch-release-smoke.XXXXXXXX")
fixture=''
owned=false
compose() { sh "$here/hitch-compose.sh" "$fixture" -f "$here/release.yaml" "$@"; }
cleanup() {
    local status=$? cleanup_status=0
    if [[ "$owned" == true ]]; then
        if ((status != 0)); then
            compose --profile '*' logs --no-color >&2 || echo 'Could not collect Compose fixture logs' >&2
        fi
        compose --profile '*' down --volumes || cleanup_status=$?
    fi
    if ((cleanup_status == 0)); then
        # A downloaded Go toolchain can leave read-only directories even
        # with -modcacherw. Only touch the fixture's private module cache.
        if [[ -d "$dir/modules" ]]; then
            find "$dir/modules" -type d -exec chmod u+w {} + || cleanup_status=$?
        fi
        rm -rf -- "$dir" || cleanup_status=$?
    else
        echo "Compose fixture cleanup failed; retained $dir for cleanup" >&2
    fi
    if ((status != 0)); then exit "$status"; fi
    exit "$cleanup_status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

: "${HITCH_RELEASE_STORE_IMAGE:?set the Store image reference by digest}"
: "${HITCH_RELEASE_GATEWAY_IMAGE:?set the Gateway image reference by digest}"
client=${HITCH_RELEASE_SMOKE_BINARY:-}
if [[ -n "$client" ]]; then
    [[ "$client" == /* && -x "$client" ]] || { echo 'Expected an absolute path to the executable release probe' >&2; exit 2; }
else
    : "${HITCH_RELEASE_SDK_VERSION:?set the published SDK version}"
fi
docker_endpoint=${DOCKER_HOST:-$(docker context inspect --format '{{.Endpoints.docker.Host}}')}
mkdir "$dir/docker"
for image in "$HITCH_RELEASE_STORE_IMAGE" "$HITCH_RELEASE_GATEWAY_IMAGE"; do
    if [[ ! "$image" =~ ^ghcr\.io/.+@sha256:[0-9a-f]{64}$ ]]; then
        echo "expected a GHCR reference pinned by digest: $image" >&2
        exit 2
    fi
    env -u DOCKER_CONTEXT DOCKER_HOST="$docker_endpoint" docker --config "$dir/docker" pull "$image"
    docker buildx imagetools inspect --raw "$image" |
        jq -e '[.manifests[].platform | select(.os == "linux") | .os + "/" + .architecture] | sort == ["linux/amd64","linux/arm64"]'
done

export GOWORK=off GOENV=off
if [[ -n "$client" ]]; then
    export GOTOOLCHAIN=local
else
    export GOTOOLCHAIN=go1.26.11
fi
fixture=$(TMPDIR="$dir" go run "$here/pki.go")
pki_dir="$(dirname "$fixture")"
project=$(sed -n 's/^COMPOSE_PROJECT_NAME=//p' "$fixture")
if [[ ! "$project" =~ ^hitch-store-[a-f0-9]{16}$ ]]; then
    echo 'Invalid Compose fixture project' >&2
    exit 1
fi
containers=$(docker ps -aq --filter "label=com.docker.compose.project=$project")
networks=$(docker network ls -q --filter "label=com.docker.compose.project=$project")
volumes=$(docker volume ls -q --filter "label=com.docker.compose.project=$project")
if [[ -n "$containers$networks$volumes" ]]; then
    echo "Compose fixture project already exists: $project" >&2
    exit 1
fi
linux_client=$client
if [[ -z "$client" ]]; then
    sdk_version=$HITCH_RELEASE_SDK_VERSION
    pb_version=${HITCH_RELEASE_PB_VERSION:?set the matching Protobuf module version}
    mkdir "$dir/module"
    cp "$root/deploy/smoke.go" "$dir/module/smoke.go"
    export GOMODCACHE="$dir/modules" GOPROXY=https://proxy.golang.org GOSUMDB=sum.golang.org
    export GOPRIVATE='' GONOSUMDB='' GONOPROXY='' GOFLAGS=-modcacherw
    cd "$dir/module"
    go mod init example.com/hitch-release-smoke
    go get "github.com/anaregdesign/hitch/sdk@$sdk_version"
    if [[ "$(go list -m -f '{{.Version}}' github.com/anaregdesign/hitch/sdk)" != "$sdk_version" ||
          "$(go list -m -f '{{.Version}}' github.com/anaregdesign/hitch/pb)" != "$pb_version" ]]; then
        echo "Expected published SDK $sdk_version and PB $pb_version" >&2
        exit 1
    fi
    go list -m github.com/anaregdesign/hitch/sdk github.com/anaregdesign/hitch/pb
    client="$dir/hitch-smoke-host"
    linux_client="$dir/hitch-smoke-linux"
    CGO_ENABLED=0 GOOS="$(go env GOHOSTOS)" GOARCH="$(go env GOHOSTARCH)" \
        go build -trimpath -o "$client" smoke.go
    CGO_ENABLED=0 GOOS=linux GOARCH="$(docker version --format '{{.Server.Arch}}')" \
        go build -trimpath -o "$linux_client" smoke.go
    chmod 0755 "$linux_client"
fi

direct() {
    docker run --rm --network "${project}_default" --read-only --cap-drop ALL \
        --security-opt no-new-privileges --user 65532:65532 \
        --volume "$pki_dir/coordinator:/fixture/coordinator:ro" --volume "$linux_client:/hitch-smoke:ro" \
        --env HITCH_SMOKE_PKI_DIR=/fixture --env "HITCH_SMOKE_PHASE=$1" \
        "${HITCH_RELEASE_HELPER_IMAGE:-alpine:3.24@sha256:f59abe656b692d901e184be3445e084786602108599d2a51d229c0f5a48c71bf}" \
        /hitch-smoke
}

owned=true
compose up -d --no-build store-1 store-2 store-3
direct write
compose restart store-1 store-2 store-3
direct read
compose up -d --no-build gateway-1
HITCH_SMOKE_PKI_DIR="$pki_dir" HITCH_SMOKE_ORIGIN=https://localhost:18451 HITCH_SMOKE_PHASE=read "$client"
echo "Published images and Go modules passed direct mTLS write, restart, and Gateway read smoke checks."
