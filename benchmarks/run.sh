#!/usr/bin/env bash
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
cd "$root"
if [[ $# != 1 ]]; then
    echo 'usage: benchmarks/run.sh NEW_OR_EMPTY_RESULTS_DIRECTORY' >&2
    exit 2
fi
mkdir -p "$1"
results=$(cd "$1" && pwd)
if [[ -n "$(find "$results" -mindepth 1 -maxdepth 1 -print)" ]]; then
    echo 'choose a new or empty results directory' >&2
    exit 2
fi

export GOWORK=off GOTOOLCHAIN=go1.26.11
export HITCH_WORKLOAD_SUITE=${HITCH_WORKLOAD_SUITE:-baseline}
export HITCH_WORKLOAD_PAUSE=${HITCH_WORKLOAD_PAUSE:-3s}
export HITCH_WORKLOAD_PATH=${HITCH_WORKLOAD_PATH:-gateway}
default_balance=false
default_timeout=15m
case "$HITCH_WORKLOAD_SUITE" in
    crud|crud-mixed|crud-openloop)
        default_balance=true
        default_timeout=30m
        ;;
esac
balance_leaders=${HITCH_WORKLOAD_BALANCE_LEADERS:-$default_balance}
store_services=(store-1 store-2 store-3)
services=("${store_services[@]}")
ports=(18441 18442 18443)
case "$HITCH_WORKLOAD_PATH" in
    gateway) services+=(gateway-1 gateway-2); ports+=(18451 18452); credential=client ;;
    direct) credential=coordinator ;;
    *) echo 'HITCH_WORKLOAD_PATH must be direct or gateway' >&2; exit 2 ;;
esac
timeout=${HITCH_WORKLOAD_TEST_TIMEOUT:-$default_timeout}
runtime=$(mktemp -d -t hitch-workloads)
fixture=''
stats_pid=''
export HITCH_BENCHMARK_PROMETHEUS_CONFIG="$runtime/prometheus.yaml"
compose() { sh "$root/deploy/compose/hitch-compose.sh" "$fixture" -f "$root/deploy/compose/benchmark.yaml" "$@"; }
cleanup() {
    if [[ -n "$stats_pid" ]]; then
        kill "$stats_pid" 2>/dev/null || true
        wait "$stats_pid" 2>/dev/null || true
    fi
    if [[ -n "$fixture" ]]; then
        compose logs --tail 80 >"$results/services.log" 2>&1 || true
        compose --profile '*' down --volumes >"$results/cleanup.log" 2>&1 || cat "$results/cleanup.log" >&2
    fi
    rm -r -- "$runtime"
}
trap cleanup EXIT

if [[ "$HITCH_WORKLOAD_PATH" == direct ]]; then
    sed '/^  - job_name: hitch-gateway/,$d' benchmarks/prometheus.yaml >"$HITCH_BENCHMARK_PROMETHEUS_CONFIG"
else
    cp benchmarks/prometheus.yaml "$HITCH_BENCHMARK_PROMETHEUS_CONFIG"
fi
fixture=$(TMPDIR="$runtime" go run ./deploy/compose/pki.go)
project=$(sed -n 's/^COMPOSE_PROJECT_NAME=//p' "$fixture")
if [[ -n "${HITCH_BENCHMARK_SUBNET:-}" ]]; then
    docker network create --driver bridge --subnet "$HITCH_BENCHMARK_SUBNET" \
        --label "com.docker.compose.project=$project" --label com.docker.compose.network=default "${project}_default" >/dev/null
fi
{
    git rev-parse HEAD
    git status --short
    python3 - benchmarks/run.sh benchmarks/analyze.py sdk/integration/workload*_test.go <<'PY'
import hashlib
from pathlib import Path
from sys import argv

for name in argv[1:]:
    print(hashlib.sha256(Path(name).read_bytes()).hexdigest(), name)
PY
    uname -s -m
    if command -v sw_vers >/dev/null; then
        sw_vers
        sysctl -n machdep.cpu.brand_string
    fi
    go version
    docker context show
    docker context inspect "$(docker context show)" --format '{{.Endpoints.docker.Host}}'
    printf 'DOCKER_HOST=%s\nDOCKER_CONTEXT=%s\n' "${DOCKER_HOST:-}" "${DOCKER_CONTEXT:-}"
    docker version --format 'Docker Engine {{.Server.Version}}'
    docker info --format '{{.OperatingSystem}} | {{.Architecture}} | {{.NCPU}} CPUs | {{.MemTotal}} bytes'
    docker compose version
    printf 'suite=%s path=%s balance_leaders=%s network_rtt=%s wal_sync_delay=%s driver_cpus=2 driver_memory=2g driver_timeout=%s\n' \
        "$HITCH_WORKLOAD_SUITE" "$HITCH_WORKLOAD_PATH" "$balance_leaders" \
        "${HITCH_BENCHMARK_NETWORK_RTT:-0s}" "${HITCH_BENCHMARK_WAL_SYNC_DELAY:-0s}" "$timeout"
} >"$results/environment.txt"

images=(store-1)
if [[ "$HITCH_WORKLOAD_PATH" == gateway ]]; then images+=(gateway-1); fi
compose build "${images[@]}" >"$results/build.log" 2>&1 || { tail -60 "$results/build.log" >&2; exit 1; }
pki=$(dirname "$fixture")
compose up -d --no-build "${store_services[@]}"

wait_store_layout() {
    local attempt layout
    for attempt in $(seq 1 40); do
        layout=$(python3 benchmarks/analyze.py inspect-layout --pki "$pki" 2>/dev/null || true)
        if [[ -n "$layout" ]] && python3 -c '
import json, sys
d = json.loads(sys.argv[1])
ok = (
    d.get("catalog_leader_store") is not None
    and d.get("lower_shard_leader_store") is not None
    and d.get("upper_shard_leader_store") is not None
    and len(d.get("local_leaders_by_store", {})) == 3
)
sys.exit(0 if ok else 1)
' "$layout"; then
            printf '%s\n' "$layout"
            return 0
        fi
        sleep 0.5
    done
    echo 'timed out waiting for initial Store shard leader placement' >&2
    return 1
}

raw_initial_layout=$(wait_store_layout)
initial_layout="$raw_initial_layout"
rebalanced=false
if [[ "$balance_leaders" == true ]]; then
    if ! python3 -c 'import json, sys; sys.exit(0 if json.loads(sys.argv[1]).get("joint_leaders_balanced") else 1)' "$initial_layout"; then
        balance_opts=(--noproxy '*' --silent --show-error --max-time 12 --cacert "$pki/ca.pem" \
            --cert "$pki/operator/cert.pem" --key "$pki/operator/key.pem" \
            -H 'Content-Type: application/json' -d '{"timeout_ms":10000}')
        balanced_ok=false
        for port in 18441 18442 18443; do
            if curl "${balance_opts[@]}" --fail -X POST "https://localhost:$port/operator/topology/balance-leaders" >"$results/balance-leaders.json" 2>/dev/null; then
                balanced_ok=true
                rebalanced=true
                break
            fi
        done
        if [[ "$balanced_ok" != true ]]; then
            echo "operator leadership balance endpoint failed to reach joint 1/1/1 placement" >&2
            exit 1
        fi
        initial_layout=$(wait_store_layout)
        python3 -c 'import json, sys; sys.exit(0 if json.loads(sys.argv[1]).get("joint_leaders_balanced") else 1)' "$initial_layout"
    fi
fi
before_layout=$(wait_store_layout)

compose up -d --no-build "${services[@]}" prometheus
compose images --format json >"$results/images.json"
compose ps --format json >"$results/instances.ndjson"
compose exec -T prometheus /bin/promtool check config /etc/prometheus/prometheus.yml >"$results/promtool.txt"
prometheus="http://$(compose port prometheus 9090)"
python3 benchmarks/analyze.py ready --path "$HITCH_WORKLOAD_PATH" "$prometheus" "$results"
for port in "${ports[@]}"; do
    endpoint="https://localhost:$port/metrics"
    body="$results/metrics-$port.txt"
    options=(--noproxy '*' --silent --show-error --max-time 5 --cacert "$pki/ca.pem")
    curl "${options[@]}" --fail --cert "$pki/operator/cert.pem" --key "$pki/operator/key.pem" "$endpoint" >"$body"
    status=$(curl "${options[@]}" --output /dev/null --write-out '%{http_code}' \
        --cert "$pki/client/cert.pem" --key "$pki/client/key.pem" "$endpoint")
    [[ "$status" == 403 ]]
    if curl "${options[@]}" --fail "$endpoint" >/dev/null 2>&1; then
        echo "unauthenticated metrics request succeeded on port $port" >&2
        exit 1
    fi
    printf '%s operator=200 client=%s unauthenticated=denied\n' "$port" "$status" >>"$results/metrics-access.txt"
    # Exporters can omit HELP for operationally obvious metrics. Keep the
    # linter's output and fail on parsing errors or any other lint diagnostic.
    lint="$results/promtool-$port.txt"
    if ! compose exec -T prometheus /bin/promtool check metrics <"$body" >"$lint" 2>&1; then
        if grep -Ev '^[a-zA-Z_:][a-zA-Z0-9_:]* no help text$' "$lint"; then
            exit 1
        fi
        grep -q ' no help text$' "$lint"
    fi
done

arch=$(docker version --format '{{.Server.Arch}}')
CGO_ENABLED=0 GOOS=linux GOARCH="$arch" go -C sdk test -c -o "$runtime/hitch-workload" ./integration
ids=$(compose ps -q "${services[@]}")
(
    while true; do
        date -u '+%Y-%m-%dT%H:%M:%SZ'
        printf '%s\n' "$ids" | xargs docker stats --no-stream --format '{{json .}}'
        sleep 3
    done
) >"$results/resources.ndjson" 2>&1 &
stats_pid=$!

docker run --rm --network "${project}_default" --cpus 2 --memory 2g \
    --read-only --cap-drop ALL --security-opt no-new-privileges --user 0:0 \
    -v "$runtime/hitch-workload:/hitch-workload:ro" -v "$pki/ca.pem:/fixture/ca.pem:ro" \
    -v "$pki/operator:/fixture/operator:ro" -v "$pki/$credential:/fixture/$credential:ro" \
    --env HITCH_COMPOSE_WORKLOAD_ENV=/fixture/benchmark.env --env HITCH_WORKLOAD_CLOCK=compose_vm \
    --env HITCH_WORKLOAD_STORE_ORIGINS=https://store-1:8443,https://store-2:8443,https://store-3:8443 \
    --env HITCH_WORKLOAD_GATEWAY_ORIGINS=https://gateway-1:8443,https://gateway-2:8443 \
    --env HITCH_WORKLOAD_SUITE --env HITCH_WORKLOAD_PATH --env HITCH_WORKLOAD_DURATION --env HITCH_WORKLOAD_REPEATS \
    --env HITCH_WORKLOAD_PAUSE --env HITCH_WORKLOAD_PROFILES --env HITCH_WORKLOAD_OFFER_RATE --env HITCH_WORKLOAD_SWEEP_RATES \
    --entrypoint /hitch-workload "hitch-store-dev:$project" -test.count=1 "-test.timeout=$timeout" -test.v \
    -test.run '^TestComposeWorkloads$' 2>&1 | tee "$results/workloads.log"
sleep 3
after_layout=$(wait_store_layout)
python3 -c '
import json, pathlib, sys
raw_initial = json.loads(sys.argv[1])
before = json.loads(sys.argv[2])
after = json.loads(sys.argv[3])
rebalanced = sys.argv[4] == "true"
payload = {
    "rebalanced_before_prometheus": rebalanced,
    "simulated_latency": {
        "network_rtt": sys.argv[6] or "0s",
        "wal_sync_delay": sys.argv[7] or "0s",
    },
    "initial_bootstrap": raw_initial,
    "before": before,
    "after": after,
    "joint_leaders_balanced": bool(before.get("joint_leaders_balanced") and after.get("joint_leaders_balanced")),
    "leaders_unchanged_during_run": (
        before.get("catalog_leader_store") == after.get("catalog_leader_store")
        and before.get("lower_shard_leader_store") == after.get("lower_shard_leader_store")
        and before.get("upper_shard_leader_store") == after.get("upper_shard_leader_store")
    ),
}
pathlib.Path(sys.argv[5]).write_text(json.dumps(payload, indent=2) + "\n")
' "$raw_initial_layout" "$before_layout" "$after_layout" "$rebalanced" "$results/leader-layout.json" "${HITCH_BENCHMARK_NETWORK_RTT:-0s}" "${HITCH_BENCHMARK_WAL_SYNC_DELAY:-0s}"
python3 benchmarks/analyze.py collect "$prometheus" "$results"
printf '%s\n' "$results"
