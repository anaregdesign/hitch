#!/usr/bin/env bash
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
root="$(cd "$here/../.." && pwd)"
dir="$(mktemp -d -t hitch-kind)"
cluster_name="hitch-$(openssl rand -hex 4)"
printf '%s\n' "$cluster_name" >"$dir/name"
local_store=""
local_gateway=""

cleanup() {
    kind delete cluster --name "$cluster_name" --kubeconfig "$dir/kubeconfig" || true
    if [[ -n "$local_store" ]]; then
        docker image rm "$local_store" "$local_gateway" >/dev/null 2>&1 || true
    fi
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

HITCH_KIND_DIR="$dir" "$here/verify.sh"
