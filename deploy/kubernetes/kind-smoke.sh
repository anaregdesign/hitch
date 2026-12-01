#!/usr/bin/env bash
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
root="$(cd "$here/../.." && pwd)"
dir="$(mktemp -d -t hitch-kind)"
cluster_name="hitch-$(openssl rand -hex 4)"
printf '%s\n' "$cluster_name" >"$dir/name"
local_store=""
local_gateway=""
smoke_image="hitch-smoke-kind:$cluster_name"
export KIND_EXPERIMENTAL_PROVIDER=docker

cleanup() {
    kind delete cluster --name "$cluster_name" --kubeconfig "$dir/kubeconfig" || true
    if [[ -n "$local_store" ]]; then
        docker image rm "$local_store" "$local_gateway" >/dev/null 2>&1 || true
    fi
    docker image rm "$smoke_image" >/dev/null 2>&1 || true
    rm -rf "$dir"
}
trap cleanup EXIT

kind create cluster --name "$cluster_name" --kubeconfig "$dir/kubeconfig" --wait 4m

if [[ -z "${HITCH_KUBE_STORE_IMAGE:-}" && -z "${HITCH_KUBE_GATEWAY_IMAGE:-}" ]]; then
    local_store="hitch-store-kind:$cluster_name"
    local_gateway="hitch-gateway-kind:$cluster_name"
    export HITCH_KUBE_STORE_IMAGE="$local_store"
    export HITCH_KUBE_GATEWAY_IMAGE="$local_gateway"
    docker build --tag "$local_store" "$root/store"
    docker build --tag "$local_gateway" "$root/gateway"
    kind load docker-image --name "$cluster_name" "$local_store" "$local_gateway"
else
    : "${HITCH_KUBE_STORE_IMAGE:?set both image references or leave both unset}"
    : "${HITCH_KUBE_GATEWAY_IMAGE:?set both image references or leave both unset}"
fi

mkdir "$dir/smoke"
(cd "$root" && CGO_ENABLED=0 GOOS=linux GOARCH="$(docker version --format '{{.Server.Arch}}')" \
    go build -trimpath -o "$dir/smoke/hitch-smoke" ./deploy/smoke.go)
docker build --tag "$smoke_image" --file - "$dir/smoke" <<'EOF'
FROM scratch
COPY hitch-smoke /hitch-smoke
USER 65532:65532
ENTRYPOINT ["/hitch-smoke"]
EOF
kind load docker-image --name "$cluster_name" "$smoke_image"

HITCH_KIND_DIR="$dir" "$here/verify.sh"
