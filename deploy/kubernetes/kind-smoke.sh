#!/usr/bin/env bash
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
root="$(cd "$here/../.." && pwd)"
profile="${HITCH_KUBE_PROFILE:-both}"
case "$profile" in
    store-only|gateway|both) ;;
    *) echo 'HITCH_KUBE_PROFILE must be store-only, gateway or both' >&2; exit 1 ;;
esac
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
        docker image rm "$local_store" >/dev/null 2>&1 || true
    fi
    if [[ -n "$local_gateway" ]]; then
        docker image rm "$local_gateway" >/dev/null 2>&1 || true
    fi
    docker image rm "$smoke_image" >/dev/null 2>&1 || true
    rm -rf "$dir"
}
trap cleanup EXIT

cat >"$dir/cluster.yaml" <<'EOF'
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
nodes:
  - role: control-plane
  - role: worker
  - role: worker
  - role: worker
EOF
kind_args=()
if [[ -n "${HITCH_KIND_NODE_IMAGE:-}" ]]; then
    kind_args=(--image "$HITCH_KIND_NODE_IMAGE")
fi
kind create cluster --name "$cluster_name" --kubeconfig "$dir/kubeconfig" --config "$dir/cluster.yaml" --wait 4m ${kind_args[@]+"${kind_args[@]}"}

if [[ -z "${HITCH_KUBE_STORE_IMAGE:-}" && ( "$profile" == store-only || -z "${HITCH_KUBE_GATEWAY_IMAGE:-}" ) ]]; then
    local_store="hitch-store-kind:$cluster_name"
    export HITCH_KUBE_STORE_IMAGE="$local_store"
    docker build --tag "$local_store" "$root/store"
    kind load docker-image --name "$cluster_name" "$local_store"
    if [[ "$profile" != store-only ]]; then
        local_gateway="hitch-gateway-kind:$cluster_name"
        export HITCH_KUBE_GATEWAY_IMAGE="$local_gateway"
        docker build --tag "$local_gateway" --file "$root/gateway/Dockerfile" "$root"
        kind load docker-image --name "$cluster_name" "$local_gateway"
    fi
else
    : "${HITCH_KUBE_STORE_IMAGE:?set matching image references or leave them unset}"
    if [[ "$profile" != store-only ]]; then
        : "${HITCH_KUBE_GATEWAY_IMAGE:?set matching image references or leave them unset}"
    fi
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

if [[ "$profile" != gateway ]]; then
    HITCH_KUBE_PROFILE=store-only HITCH_KIND_DIR="$dir" "$here/verify.sh"
fi
if [[ "$profile" != store-only ]]; then
    HITCH_KUBE_PROFILE=gateway HITCH_KIND_DIR="$dir" "$here/verify.sh"
fi
