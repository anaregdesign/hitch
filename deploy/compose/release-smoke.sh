#!/usr/bin/env bash
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
dir=$(mktemp -d -t hitch-release-smoke)
fixture=''
compose() { sh "$here/hitch-compose.sh" "$fixture" -f "$here/release.yaml" "$@"; }
cleanup() {
    if [[ -n "$fixture" ]]; then
        compose --profile '*' down || true
    fi
    if [[ -d "$dir/modules" ]]; then
        chmod -R u+w "$dir/modules"
    fi
    rm -rf "$dir"
}
trap cleanup EXIT

: "${HITCH_RELEASE_STORE_IMAGE:?set the Store image reference by digest}"
: "${HITCH_RELEASE_GATEWAY_IMAGE:?set the Gateway image reference by digest}"
: "${HITCH_RELEASE_SDK_VERSION:?set the published direct SDK version}"
sdk_version=$HITCH_RELEASE_SDK_VERSION
pb_version=${HITCH_RELEASE_PB_VERSION:-v0.2.0}
docker_endpoint=${DOCKER_HOST:-$(docker context inspect --format '{{.Endpoints.docker.Host}}')}
mkdir "$dir/docker" "$dir/module"
for image in "$HITCH_RELEASE_STORE_IMAGE" "$HITCH_RELEASE_GATEWAY_IMAGE"; do
    if [[ ! "$image" =~ ^ghcr\.io/.+@sha256:[0-9a-f]{64}$ ]]; then
        echo "expected a GHCR reference pinned by digest: $image" >&2
        exit 2
    fi
    env -u DOCKER_CONTEXT DOCKER_HOST="$docker_endpoint" docker --config "$dir/docker" pull "$image"
    docker buildx imagetools inspect --raw "$image" |
        jq -e '[.manifests[].platform | select(.os == "linux") | .os + "/" + .architecture] | sort == ["linux/amd64","linux/arm64"]'
done

export GOWORK=off GOTOOLCHAIN=go1.26.11
fixture=$(TMPDIR="$dir" go run "$here/pki.go")
pki_dir="$(dirname "$fixture")"
project=$(sed -n 's/^COMPOSE_PROJECT_NAME=//p' "$fixture")
cp "$root/deploy/smoke.go" "$dir/module/smoke.go"
export GOMODCACHE="$dir/modules" GOPROXY=https://proxy.golang.org GOSUMDB=sum.golang.org
export GOPRIVATE='' GONOSUMDB='' GONOPROXY='' GOFLAGS=''
cd "$dir/module"
go mod init example.com/hitch-release-smoke
go get "github.com/anaregdesign/hitch/sdk@$sdk_version"
[[ "$(go list -m -f '{{.Version}}' github.com/anaregdesign/hitch/sdk)" == "$sdk_version" ]]
[[ "$(go list -m -f '{{.Version}}' github.com/anaregdesign/hitch/pb)" == "$pb_version" ]]
go list -m github.com/anaregdesign/hitch/sdk github.com/anaregdesign/hitch/pb
CGO_ENABLED=0 GOOS=linux GOARCH="$(docker version --format '{{.Server.Arch}}')" \
    go build -trimpath -o "$dir/module/hitch-smoke" smoke.go

direct() {
    docker run --rm --network "${project}_default" \
        --volume "$pki_dir:/fixture:ro" --volume "$dir/module/hitch-smoke:/hitch-smoke:ro" \
        --env HITCH_SMOKE_PKI_DIR=/fixture --env "HITCH_SMOKE_PHASE=$1" \
        golang:1.26.11-bookworm /hitch-smoke
}

compose up -d --no-build store-1 store-2 store-3
direct write
compose restart store-1 store-2 store-3
direct read
compose up -d --no-build gateway-1
HITCH_SMOKE_PKI_DIR="$pki_dir" HITCH_SMOKE_ORIGIN=https://localhost:18451 HITCH_SMOKE_PHASE=read go run smoke.go
echo "Published images and Go modules passed direct mTLS write, restart, and Gateway read smoke checks."
