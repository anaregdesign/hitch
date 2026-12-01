#!/usr/bin/env bash
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
root="$(cd "$here/../.." && pwd)"
dir="${HITCH_KIND_DIR:?set the private kind fixture directory}"
cluster_name="$(cat "$dir/name")"
if [[ ! "$cluster_name" =~ ^hitch-[a-f0-9]+$ || ! -s "$dir/kubeconfig" ]]; then
    echo 'expected a dedicated Hitch kind fixture' >&2
    exit 1
fi
kubectl_fixture() {
    kubectl --kubeconfig "$dir/kubeconfig" --context "kind-$cluster_name" "$@"
}

export HITCH_KUBE_NAMESPACE=hitch
export HITCH_KUBE_CLUSTER_DOMAIN=cluster.local
export HITCH_KUBE_PKI_DIR="$dir/pki"
export HITCH_CLUSTER_INCARNATION="$(openssl rand -hex 16)"

port_forward=""
stop_forward() {
    if [[ -n "$port_forward" ]]; then
        kill "$port_forward" 2>/dev/null || true
        wait "$port_forward" 2>/dev/null || true
        port_forward=""
    fi
}
diagnose() {
    local result=$?
    stop_forward
    if (( result != 0 )); then
        kubectl_fixture -n hitch get pods,services,endpointslices,pvc -o wide || true
        kubectl_fixture -n hitch logs --selector app.kubernetes.io/name=hitch --all-containers --tail=12 --prefix || true
        kubectl_fixture -n hitch get events --sort-by=.lastTimestamp | tail -20 || true
    fi
}
trap diagnose EXIT

kubectl_fixture create namespace hitch
(cd "$root" && go run ./deploy/kubernetes/pki.go)
for instance in store-1 store-2 store-3 gateway-1 gateway-2; do
    kubectl_fixture -n hitch create secret generic "hitch-$instance-tls" \
        --from-file="cert.pem=$HITCH_KUBE_PKI_DIR/$instance/cert.pem" \
        --from-file="key.pem=$HITCH_KUBE_PKI_DIR/$instance/key.pem" \
        --from-file="ca.pem=$HITCH_KUBE_PKI_DIR/$instance/ca.pem"
done
"$here/render.sh" | kubectl_fixture apply -f -

for instance in 1 2 3; do
    kubectl_fixture -n hitch rollout status "statefulset/hitch-store-$instance" --timeout=150s
done
for instance in 1 2; do
    kubectl_fixture -n hitch rollout status "deployment/hitch-gateway-$instance" --timeout=150s
done

wait_gateways() {
    local expected="$1" ready
    for ((attempt = 0; attempt < 90; attempt++)); do
        ready="$(kubectl_fixture -n hitch get endpointslice -l kubernetes.io/service-name=hitch-gateway \
            -o 'jsonpath={range .items[*].endpoints[*]}{.conditions.ready}{"\n"}{end}' | awk '$0=="true"{n++} END {print n+0}')"
        if [[ "$ready" == "$expected" ]]; then
            return
        fi
        sleep 1
    done
    echo "expected $expected ready Gateway endpoints, got $ready" >&2
    return 1
}

smoke() {
    local phase="$1" port=""
    kubectl_fixture -n hitch port-forward --address 127.0.0.1 service/hitch-gateway :8443 >"$dir/port-forward.log" 2>&1 &
    port_forward=$!
    for ((attempt = 0; attempt < 40; attempt++)); do
        port="$(awk '/^Forwarding from 127[.]0[.]0[.]1:[0-9]+/{split($3,a,":"); print a[2]; exit}' "$dir/port-forward.log")"
        if [[ "$port" =~ ^[0-9]+$ ]]; then
            break
        fi
        sleep 0.25
    done
    if [[ ! "$port" =~ ^[0-9]+$ ]]; then
        cat "$dir/port-forward.log" >&2
        return 1
    fi
    (cd "$root" && HITCH_SMOKE_PKI_DIR="$HITCH_KUBE_PKI_DIR" HITCH_SMOKE_ORIGIN="https://127.0.0.1:$port" \
        HITCH_SMOKE_PHASE="$phase" go run ./deploy/smoke.go)
    stop_forward
}

wait_gateways 2
smoke write
echo 'Kubernetes mTLS: cross-shard Apply and both Keyspaces verified'

kubectl_fixture -n hitch scale deployment/hitch-gateway-1 --replicas=0
wait_gateways 1
smoke read
echo 'Kubernetes mTLS: surviving Gateway serves the acknowledged values'
kubectl_fixture -n hitch scale deployment/hitch-gateway-1 --replicas=1
kubectl_fixture -n hitch rollout status deployment/hitch-gateway-1 --timeout=120s
wait_gateways 2

pod_uid="$(kubectl_fixture -n hitch get pod/hitch-store-1-0 -o jsonpath='{.metadata.uid}')"
pvc_uid="$(kubectl_fixture -n hitch get pvc/data-hitch-store-1-0 -o jsonpath='{.metadata.uid}')"
kubectl_fixture -n hitch delete pod hitch-store-1-0 --wait=true --timeout=100s
kubectl_fixture -n hitch rollout status statefulset/hitch-store-1 --timeout=150s
kubectl_fixture -n hitch wait --for=condition=Ready pod/hitch-store-1-0 --timeout=150s
test "$pod_uid" != "$(kubectl_fixture -n hitch get pod/hitch-store-1-0 -o jsonpath='{.metadata.uid}')"
test "$pvc_uid" = "$(kubectl_fixture -n hitch get pvc/data-hitch-store-1-0 -o jsonpath='{.metadata.uid}')"
smoke read
echo 'Kubernetes mTLS: Store pod restarted on the original claim and the Gateway read all acknowledged values'
