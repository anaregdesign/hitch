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
kubectl_args=(--kubeconfig "$dir/kubeconfig" --context "kind-$cluster_name")
kubectl_fixture() { kubectl "${kubectl_args[@]}" "$@"; }

export HITCH_KUBE_NAMESPACE=hitch
export HITCH_KUBE_CLUSTER_DOMAIN=cluster.local
export HITCH_KUBE_PROFILE="${HITCH_KUBE_PROFILE:?select a fixture profile}"
export HITCH_KUBE_PKI_DIR="$dir/pki-$HITCH_KUBE_PROFILE"
HITCH_CLUSTER_INCARNATION="$(openssl rand -hex 16)"
export HITCH_CLUSTER_INCARNATION
seeds="$("$here/render.sh" --seeds)"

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
instances=(store-1 store-2 store-3)
if [[ "$HITCH_KUBE_PROFILE" == store-only ]]; then
    instances+=(coordinator)
    last_worker="$(kubectl_fixture get nodes -l '!node-role.kubernetes.io/control-plane' -o name | LC_ALL=C sort | tail -1)"
    [[ "$last_worker" == "node/$cluster_name-worker"* ]]
    kubectl_fixture cordon "$last_worker"
    caller=coordinator
    origin=""
else
    instances+=(gateway-1 gateway-2 client)
    caller=client
    origin=https://hitch-gateway.hitch.svc.cluster.local:8443
fi
for instance in "${instances[@]}"; do
    outbound=()
    if [[ "$instance" == gateway-* ]]; then
        outbound=(--from-file="signing.key=$HITCH_KUBE_PKI_DIR/gateway-signing.key"
                  --from-file="coordinator-cert.pem=$HITCH_KUBE_PKI_DIR/$instance-coordinator/cert.pem"
                  --from-file="coordinator-key.pem=$HITCH_KUBE_PKI_DIR/$instance-coordinator/key.pem")
    fi
    kubectl_fixture -n hitch create secret generic "hitch-$instance-tls" \
        --from-file="cert.pem=$HITCH_KUBE_PKI_DIR/$instance/cert.pem" \
        --from-file="key.pem=$HITCH_KUBE_PKI_DIR/$instance/key.pem" \
        --from-file="ca.pem=$HITCH_KUBE_PKI_DIR/$instance/ca.pem" ${outbound[@]+"${outbound[@]}"}
done
"$here/render.sh" | kubectl_fixture apply -f -

nodes_for() {
    kubectl_fixture -n hitch get pods -l "app.kubernetes.io/component=$1" \
        -o 'jsonpath={range .items[*]}{.spec.nodeName}{"\n"}{end}' | awk 'NF' | LC_ALL=C sort -u
}

if [[ "$HITCH_KUBE_PROFILE" == store-only ]]; then
    lacking_hosts=false
    for ((attempt = 0; attempt < 60; attempt++)); do
        pending="$(kubectl_fixture -n hitch get pods -l app.kubernetes.io/component=store \
            -o 'jsonpath={range .items[*]}{.status.conditions[?(@.type=="PodScheduled")].reason}{"\n"}{end}' \
            | awk '$1=="Unschedulable"{n++} END{print n+0}')"
        if [[ "$pending" == 1 && "$(nodes_for store | wc -l | tr -d ' ')" == 2 ]]; then
            lacking_hosts=true
            break
        fi
        sleep 1
    done
    test "$lacking_hosts" = true
    kubectl_fixture uncordon "$last_worker"
    if kubectl_fixture -n hitch get deployments,services,secrets -o name | grep -Eq 'hitch-(gateway|client)'; then
        echo 'Store-only profile created a Gateway or public credential' >&2
        exit 1
    fi
    echo 'Only two Stores can schedule on two eligible node hosts'
fi

for instance in 1 2 3; do
    kubectl_fixture -n hitch rollout status "statefulset/hitch-store-$instance" --timeout=150s
done
test "$(nodes_for store | wc -l | tr -d ' ')" = 3

wait_gateways() {
    local expected ready attempt
    expected="$(printf '%s\n' "$@" | LC_ALL=C sort)"
    for ((attempt = 0; attempt < 60; attempt++)); do
        ready="$(kubectl_fixture -n hitch get endpointslice -l kubernetes.io/service-name=hitch-gateway \
            -o 'jsonpath={range .items[*].endpoints[*]}{.targetRef.name}{" "}{.conditions.ready}{"\n"}{end}' \
            | awk '$2=="true"{print $1}' | LC_ALL=C sort -u)"
        if [[ "$ready" == "$expected" ]]; then
            return
        fi
        sleep 1
    done
    printf 'Expected ready Gateway Pods:\n%s\nObserved:\n%s\n' "$expected" "$ready" >&2
    return 1
}

smoke() {
    local phase="$1" job="hitch-smoke-$2" run="${3:-}"
    kubectl_fixture -n hitch apply -f - <<EOF
apiVersion: batch/v1
kind: Job
metadata:
  name: $job
spec:
  activeDeadlineSeconds: 60
  backoffLimit: 0
  template:
    spec:
      automountServiceAccountToken: false
      restartPolicy: Never
      securityContext:
        runAsNonRoot: true
        runAsUser: 65532
        runAsGroup: 65532
        fsGroup: 65532
        seccompProfile:
          type: RuntimeDefault
      containers:
        - name: smoke
          image: hitch-smoke-kind:$cluster_name
          imagePullPolicy: Never
          securityContext:
            allowPrivilegeEscalation: false
            readOnlyRootFilesystem: true
            capabilities:
              drop: ["ALL"]
          env:
            - {name: HITCH_SMOKE_PKI_DIR, value: "/etc/hitch/pki"}
            - {name: HITCH_SMOKE_ORIGIN, value: "$origin"}
            - {name: HITCH_SMOKE_STORE_SEEDS, value: "$seeds"}
            - {name: HITCH_SMOKE_PHASE, value: "$phase"}
            - {name: HITCH_SMOKE_RUN, value: "$run"}
          volumeMounts:
            - {name: credentials, mountPath: /etc/hitch/pki/$caller, readOnly: true}
      volumes:
        - name: credentials
          secret:
            secretName: hitch-$caller-tls
            defaultMode: 0440
EOF
    if ! kubectl_fixture -n hitch wait --for=condition=Complete "job/$job" --timeout=75s; then
        kubectl_fixture -n hitch logs "job/$job" --all-containers || true
        return 1
    fi
    kubectl_fixture -n hitch logs "job/$job"
}

if [[ "$HITCH_KUBE_PROFILE" == store-only ]]; then
    smoke write direct-initial
    leader="$(smoke leader leader | sed -n 's/^leader_store=//p')"
    [[ "$leader" =~ ^[123]$ ]]
    pod="hitch-store-$leader-0"
    claim="data-$pod"
    pod_uid="$(kubectl_fixture -n hitch get "pod/$pod" -o jsonpath='{.metadata.uid}')"
    pvc_uid="$(kubectl_fixture -n hitch get "pvc/$claim" -o jsonpath='{.metadata.uid}')"
    kubectl_fixture -n hitch delete pod "$pod" --wait=true --timeout=100s
    kubectl_fixture -n hitch rollout status "statefulset/hitch-store-$leader" --timeout=150s
    kubectl_fixture -n hitch wait --for=condition=Ready "pod/$pod" --timeout=150s
    test "$pod_uid" != "$(kubectl_fixture -n hitch get "pod/$pod" -o jsonpath='{.metadata.uid}')"
    test "$pvc_uid" = "$(kubectl_fixture -n hitch get "pvc/$claim" -o jsonpath='{.metadata.uid}')"
    smoke read direct-reread
    smoke write direct-restarted -after-restart
    echo "Store-only mTLS: shard leader Store $leader restarted on the original PVC"
    kubectl_fixture delete namespace hitch --wait=true --timeout=150s
    exit
fi

for instance in 1 2; do
    kubectl_fixture -n hitch rollout status "deployment/hitch-gateway-$instance" --timeout=150s
done
test "$(nodes_for gateway | wc -l | tr -d ' ')" = 2

check_direct_https() {
    local pod="$1" log="$dir/port-forward.log" port="" attempt status
    : >"$log"
    kubectl "${kubectl_args[@]}" -n hitch port-forward \
        --address 127.0.0.1 "pod/$pod" :8443 >>"$log" 2>&1 &
    port_forward=$!
    for ((attempt = 0; attempt < 40; attempt++)); do
        port="$(awk '/^Forwarding from 127[.]0[.]0[.]1:[0-9]+/{split($3,a,":"); print a[2]; exit}' "$log")"
        if [[ "$port" =~ ^[0-9]+$ ]]; then
            break
        fi
        if ! kill -0 "$port_forward" 2>/dev/null; then
            break
        fi
        sleep 0.25
    done
    if [[ ! "$port" =~ ^[0-9]+$ ]]; then
        echo 'Gateway port-forward did not report a listening port' >&2
        cat "$log" >&2
        return 1
    fi
    status="$(curl --silent --show-error --max-time 5 --noproxy 127.0.0.1 \
        --cacert "$HITCH_KUBE_PKI_DIR/client/ca.pem" --cert "$HITCH_KUBE_PKI_DIR/client/cert.pem" \
        --key "$HITCH_KUBE_PKI_DIR/client/key.pem" --output /dev/null --write-out '%{http_code}' \
        "https://127.0.0.1:$port/")"
    stop_forward
    if [[ "$status" != 404 ]]; then
        echo "expected an HTTPS response from the disconnected Gateway, got $status" >&2
        return 1
    fi
}

gateway_pod() {
    local instance="$1" pod
    pod="$(kubectl_fixture -n hitch get pods -l "app.kubernetes.io/instance=hitch-gateway-$instance" \
        --field-selector=status.phase=Running -o 'jsonpath={range .items[*]}{.metadata.name}{"\n"}{end}')"
    [[ "$pod" =~ ^hitch-gateway-$instance-[a-z0-9]+-[a-z0-9]+$ ]] || return 1
    printf '%s\n' "$pod"
}

gateway_process() {
    kubectl_fixture -n hitch get "pod/$1" \
        -o 'jsonpath={.metadata.uid}/{.status.containerStatuses[?(@.name=="gateway")].restartCount}'
}

set_catalog_fault() {
    local pod="$1" action="$2" node sandbox pid pod_net node_net store ip
    node="$(kubectl_fixture -n hitch get "pod/$pod" -o 'jsonpath={.spec.nodeName}')"
    if [[ "$(docker inspect --format '{{index .Config.Labels "io.x-k8s.kind.cluster"}}' "$node")" != "$cluster_name" ]]; then
        echo 'Gateway must run in the disposable Docker-backed kind cluster' >&2
        return 1
    fi
    sandbox="$(docker exec "$node" crictl pods --namespace hitch --name "^$pod$" --quiet)"
    if [[ ! "$sandbox" =~ ^[a-f0-9]{64}$ ]]; then
        echo "expected one sandbox for Gateway Pod $pod" >&2
        return 1
    fi
    pid="$(docker exec "$node" crictl inspectp --output go-template --template '{{.info.pid}}' "$sandbox")"
    [[ "$pid" =~ ^[1-9][0-9]*$ ]] || return 1
    pod_net="$(docker exec "$node" readlink "/proc/$pid/ns/net")"
    node_net="$(docker exec "$node" readlink /proc/1/ns/net)"
    if [[ ! "$pod_net" =~ ^net:\[[0-9]+\]$ || "$pod_net" == "$node_net" ]]; then
        echo 'Gateway smoke requires a dedicated Pod network namespace' >&2
        return 1
    fi
    for store in 1 2 3; do
        ip="$(kubectl_fixture -n hitch get "pod/hitch-store-$store-0" -o 'jsonpath={.status.podIP}')"
        [[ "$ip" =~ ^([0-9]{1,3}\.){3}[0-9]{1,3}$ ]] || return 1
        docker exec "$node" nsenter --target "$pid" --net iptables --wait 5 "$action" OUTPUT \
            -d "$ip"/32 -p tcp --dport 8443 -j REJECT --reject-with tcp-reset
    done
}

isolated_gateway="$(gateway_pod 1)"
healthy_gateway="$(gateway_pod 2)"
gateway_before="$(gateway_process "$isolated_gateway")"
wait_gateways "$isolated_gateway" "$healthy_gateway"
smoke write initial
echo 'Kubernetes mTLS: cross-shard Apply and both Keyspaces verified'

set_catalog_fault "$isolated_gateway" -I
kubectl_fixture -n hitch wait --for=condition=Ready=false "pod/$isolated_gateway" --timeout=60s
wait_gateways "$healthy_gateway"
test "$gateway_before" = "$(gateway_process "$isolated_gateway")"
check_direct_https "$isolated_gateway"
smoke read isolated
smoke write only-gateway-two -via-gateway-two
wait_gateways "$healthy_gateway"
echo 'Kubernetes mTLS: the disconnected Gateway still listens, and only its ready sibling serves through the Service'

set_catalog_fault "$isolated_gateway" -D
kubectl_fixture -n hitch wait --for=condition=Ready "pod/$isolated_gateway" --timeout=60s
wait_gateways "$isolated_gateway" "$healthy_gateway"
test "$gateway_before" = "$(gateway_process "$isolated_gateway")"
echo 'Kubernetes readiness: both Gateway endpoints recovered without restarting the disconnected Pod'

set_catalog_fault "$healthy_gateway" -I
wait_gateways "$isolated_gateway"
smoke write only-gateway-one -via-gateway-one
set_catalog_fault "$healthy_gateway" -D
wait_gateways "$isolated_gateway" "$healthy_gateway"
echo 'Both isolated Gateway paths committed writes with the same client identity'

lost_node="$(kubectl_fixture -n hitch get "pod/$isolated_gateway" -o jsonpath='{.spec.nodeName}')"
if [[ "$lost_node" != "$cluster_name-worker"* ||
    "$(docker inspect --format '{{index .Config.Labels "io.x-k8s.kind.cluster"}}' "$lost_node")" != "$cluster_name" ]]; then
    echo 'expected a worker node of this disposable kind fixture' >&2
    exit 1
fi
kubectl_fixture cordon "$lost_node"
docker stop "$lost_node"
node_lost=false
for ((attempt = 0; attempt < 90; attempt++)); do
    if [[ "$(kubectl_fixture get "node/$lost_node" -o 'jsonpath={.status.conditions[?(@.type=="Ready")].status}')" != True ]]; then
        node_lost=true
        break
    fi
    sleep 1
done
test "$node_lost" = true
smoke read lost-node
smoke write surviving-quorum -surviving-quorum
docker start "$lost_node"
kubectl_fixture uncordon "$lost_node"
kubectl_fixture wait --for=condition=Ready "node/$lost_node" --timeout=150s
echo 'One kind node lost: remaining Stores and Gateway served read and write requests (not physical-host evidence)'
