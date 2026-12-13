#!/usr/bin/env bash
set -euo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$root"

usage() {
    cat <<'EOF' >&2
usage:
  benchmarks/run-tier3.sh preseed <cut_dir>
  benchmarks/run-tier3.sh cleanup-preseed <cut_dir>
  benchmarks/run-tier3.sh scaleout-arm <cut_dir> <out_dir> <regime:0ms|2ms_1ms> <path:direct|gateway> <arm:recommend-3s|split-only-3s|split-move-4s|split-move-6s>
  benchmarks/run-tier3.sh soak <out_dir> <regime:0ms|2ms_1ms> <path:direct|gateway>
  benchmarks/run-tier3.sh catchup-rto <cut_dir> <out_dir> <mode:log-tail|snapshot> <regime:0ms|2ms_1ms> <path:direct|gateway>
  benchmarks/run-tier3.sh backup-restore-rto <out_dir> <regime:0ms|2ms_1ms>
EOF
    exit 2
}

[[ $# -ge 2 ]] || usage
subcommand=$1
shift

case "$subcommand" in
    preseed)
        [[ $# -eq 1 ]] || usage
        cut_dir=$(mkdir -p "$1" && cd "$1" && pwd)
        if [[ -n "$(find "$cut_dir" -mindepth 1 -maxdepth 1 -print)" ]]; then
            echo 'choose a new or empty preseed directory' >&2
            exit 2
        fi
        fixture=$(TMPDIR="$cut_dir" go run ./deploy/compose/pki.go)
        project=$(sed -n 's/^COMPOSE_PROJECT_NAME=//p' "$fixture")
        pki=$(dirname "$fixture")

        cleanup_seed_fail() {
            HITCH_COMPOSE_BACKUP_CUT_ID="tier3-preseed-cut" \
                sh "$root/deploy/compose/hitch-compose.sh" "$fixture" -f "$root/deploy/compose/backup.yaml" --profile '*' down --volumes >/dev/null 2>&1 || true
            docker rmi "hitch-store-dev:$project" "hitch-gateway-dev:$project" >/dev/null 2>&1 || true
            rm -rf -- "$pki"
            rm -f -- "$cut_dir/hitch-workload"
        }
        trap cleanup_seed_fail ERR

        sh "$root/deploy/compose/hitch-compose.sh" "$fixture" build store-1 >"$cut_dir/build.log" 2>&1
        sh "$root/deploy/compose/hitch-compose.sh" "$fixture" up -d --no-build store-1 store-2 store-3

        for _ in $(seq 1 40); do
            if python3 benchmarks/analyze.py inspect-layout --pki "$pki" --ports 18441,18442,18443 >"$cut_dir/seed-layout.json" 2>/dev/null; then
                break
            fi
            sleep 0.5
        done

        arch=$(docker version --format '{{.Server.Arch}}')
        CGO_ENABLED=0 GOOS=linux GOARCH="$arch" go -C sdk test -c -o "$cut_dir/hitch-workload" ./integration
        suite=${HITCH_TIER3_PRESEED_SUITE:-scaleout}
        docker run --rm --network "${project}_default" --cpus 2 --memory 2g \
            --read-only --cap-drop ALL --security-opt no-new-privileges --user 0:0 \
            -v "$cut_dir/hitch-workload:/hitch-workload:ro" -v "$pki/ca.pem:/fixture/ca.pem:ro" \
            -v "$pki/operator:/fixture/operator:ro" -v "$pki/coordinator:/fixture/coordinator:ro" \
            --env HITCH_COMPOSE_WORKLOAD_ENV=/fixture/benchmark.env --env HITCH_WORKLOAD_CLOCK=compose_vm \
            --env HITCH_WORKLOAD_STORE_ORIGINS=https://store-1:8443,https://store-2:8443,https://store-3:8443 \
            --env HITCH_WORKLOAD_GATEWAY_ORIGINS=https://gateway-1:8443,https://gateway-2:8443 \
            --env HITCH_WORKLOAD_SUITE="$suite" --env HITCH_WORKLOAD_PATH=direct \
            --env HITCH_WORKLOAD_DATA_MODE=seed-only \
            --entrypoint /hitch-workload "hitch-store-dev:$project" -test.count=1 -test.timeout=5m -test.v \
            -test.run '^TestComposeWorkloads$' >"$cut_dir/seed.log" 2>&1
        rm -f "$cut_dir/hitch-workload"

        HITCH_COMPOSE_BACKUP_CUT_ID="tier3-preseed-cut" \
            sh "$root/deploy/compose/hitch-compose.sh" "$fixture" -f "$root/deploy/compose/backup.yaml" run --rm cluster-backup >"$cut_dir/cluster-backup.txt"

        # Tear down containers and source store volumes while keeping ${project}_backup-data for matched arms.
        HITCH_COMPOSE_BACKUP_CUT_ID="tier3-preseed-cut" \
            sh "$root/deploy/compose/hitch-compose.sh" "$fixture" -f "$root/deploy/compose/backup.yaml" --profile '*' down >/dev/null 2>&1
        docker volume rm "${project}_store-1-data" "${project}_store-2-data" "${project}_store-3-data" \
            "${project}_store-4-data" "${project}_store-5-data" "${project}_store-6-data" >/dev/null 2>&1 || true
        docker rmi "hitch-store-dev:$project" "hitch-gateway-dev:$project" >/dev/null 2>&1 || true

        backup_vol="${project}_backup-data"
        printf '%s\n' "$backup_vol" >"$cut_dir/backup_volume.txt"
        trap - ERR
        echo "Created verified preseeded backup volume: $backup_vol"
        ;;

    cleanup-preseed)
        [[ $# -eq 1 && -n "$1" ]] || usage
        cut_dir=$(cd "$1" && pwd -P)
        vol=$(cat "$cut_dir/backup_volume.txt")
        # Only remove the generated PKI for this exact backup project.
        if [[ ! "$vol" =~ ^hitch-store-[[:xdigit:]]{16}_backup-data$ ]]; then
            echo "invalid preseed volume" >&2
            exit 2
        fi
        for pki in "$cut_dir"/hitch-store-*; do
            [[ ${pki##*/} =~ ^hitch-store-[0-9]+$ && ! -L "$pki" && -f "$pki/.env" && ! -L "$pki/.env" ]] || continue
            # Match the canonical path and quoting used by deploy/compose/pki.go.
            escaped_pki=$(printf '%s' "$pki" | sed "s/'/\\\\'/g")
            if grep -Fqx "COMPOSE_PROJECT_NAME=${vol%_backup-data}" "$pki/.env" &&
                grep -Fqx "HITCH_COMPOSE_PKI_DIR='$escaped_pki'" "$pki/.env"; then
                docker volume rm "$vol" >/dev/null
                rm -rf -- "$pki"
                rm -f -- "$cut_dir/backup_volume.txt"
                exit 0
            fi
        done
        echo "missing matching preseed project" >&2
        exit 2
        ;;

    scaleout-arm)
        [[ $# -eq 5 ]] || usage
        cut_dir=$1
        out_dir=$2
        regime=$3
        path_mode=$4
        arm=$5
        backup_vol=$(cat "$cut_dir/backup_volume.txt")

        net_rtt=""
        wal_delay=""
        if [[ "$regime" == "2ms_1ms" ]]; then
            net_rtt="2ms"
            wal_delay="1ms"
        elif [[ "$regime" != "0ms" ]]; then
            echo "unsupported regime: $regime" >&2
            exit 2
        fi

        extra_compose="deploy/compose/store-cpus.yaml"
        split_mode="off"
        stores=3
        transition_dur=${HITCH_TIER3_TRANSITION_DURATION:-}
        sidecar_cmd=""

        case "$arm" in
            recommend-3s)
                stores=3
                split_mode="recommend"
                transition_dur=${transition_dur:-125s}
                sidecar_cmd="python3 benchmarks/tier3_driver.py sidecar-scaleout --mode recommend --max-shards 2 --target-moves 0"
                ;;
            split-only-3s)
                stores=3
                split_mode="execute"
                extra_compose="deploy/compose/store-cpus.yaml,deploy/compose/split-execute.yaml"
                transition_dur=${transition_dur:-145s}
                sidecar_cmd="python3 benchmarks/tier3_driver.py sidecar-scaleout --mode execute --max-shards 3 --target-moves 0"
                ;;
            split-move-4s)
                stores=4
                split_mode="execute"
                extra_compose="deploy/compose/store-cpus.yaml,deploy/compose/split-execute.yaml"
                transition_dur=${transition_dur:-155s}
                sidecar_cmd="python3 benchmarks/tier3_driver.py sidecar-scaleout --mode execute --max-shards 3 --target-moves 1 --destinations 4"
                ;;
            split-move-6s)
                stores=6
                split_mode="execute"
                extra_compose="deploy/compose/store-cpus.yaml,deploy/compose/split-execute.yaml"
                transition_dur=${transition_dur:-300s}
                sidecar_cmd="python3 benchmarks/tier3_driver.py sidecar-scaleout --mode execute --max-shards 5 --target-moves 3 --destinations 4,5,6"
                ;;
            *)
                echo "unsupported arm: $arm" >&2
                exit 2
                ;;
        esac

        steady_dur=${HITCH_TIER3_STEADY_DURATION:-20s}
        profiles=${HITCH_TIER3_SCALEOUT_PROFILES:-scaleout-live-transition,scaleout-write-1pc,scaleout-read-scan,scaleout-mixed-80r-20w}

        HITCH_WORKLOAD_SUITE=scaleout \
        HITCH_WORKLOAD_PATH="$path_mode" \
        HITCH_WORKLOAD_DATA_MODE=preseeded \
        HITCH_WORKLOAD_PROFILES="$profiles" \
        HITCH_WORKLOAD_DURATION="$steady_dur" \
        HITCH_WORKLOAD_REPEATS=1 \
        HITCH_WORKLOAD_PAUSE=3s \
        HITCH_WORKLOAD_TEST_TIMEOUT=20m \
        HITCH_SCALEOUT_TRANSITION_DURATION="$transition_dur" \
        HITCH_SCALEOUT_TRANSITION_OFFER_RATE="${HITCH_TIER3_TRANSITION_OFFER_RATE:-400}" \
        HITCH_BENCHMARK_STORES="$stores" \
        HITCH_BENCHMARK_STORE_CPUS="${HITCH_BENCHMARK_STORE_CPUS:-1.5}" \
        HITCH_BENCHMARK_GATEWAY_CPUS="${HITCH_BENCHMARK_GATEWAY_CPUS:-2.0}" \
        HITCH_BENCHMARK_DRIVER_CPUS="${HITCH_BENCHMARK_DRIVER_CPUS:-3}" \
        HITCH_BENCHMARK_RESTORE_VOLUME="$backup_vol" \
        HITCH_BENCHMARK_EXTRA_COMPOSE="$extra_compose" \
        HITCH_STORE_TRAFFIC_SPLIT_MODE="$split_mode" \
        HITCH_BENCHMARK_NETWORK_RTT="$net_rtt" \
        HITCH_BENCHMARK_WAL_SYNC_DELAY="$wal_delay" \
        HITCH_BENCHMARK_SIDECAR_CMD="$sidecar_cmd" \
            bash benchmarks/run.sh "$out_dir"
        ;;

    soak)
        [[ $# -eq 3 ]] || usage
        out_dir=$1
        regime=$2
        path_mode=$3
        net_rtt=""
        wal_delay=""
        if [[ "$regime" == "2ms_1ms" ]]; then
            net_rtt="2ms"
            wal_delay="1ms"
        elif [[ "$regime" != "0ms" ]]; then
            usage
        fi
        soak_profiles=${HITCH_TIER3_SOAK_PROFILES:-mixed-80r-20w-2pc-8,held-out-mix,overwrite-fixed,update-uniform,update-skew,ordered-queue,scan-under-write,read-hit-8,read-scan-32}
        HITCH_WORKLOAD_SUITE=capacity \
        HITCH_WORKLOAD_PROFILES="$soak_profiles" \
        HITCH_WORKLOAD_PATH="$path_mode" \
        HITCH_WORKLOAD_DURATION="${HITCH_TIER3_SOAK_DURATION:-20s}" \
        HITCH_WORKLOAD_REPEATS="${HITCH_TIER3_SOAK_REPEATS:-2}" \
        HITCH_WORKLOAD_PAUSE=4s \
        HITCH_WORKLOAD_OFFER_RATE="${HITCH_TIER3_SOAK_OFFER_RATE:-400}" \
        HITCH_WORKLOAD_TEST_TIMEOUT=30m \
        HITCH_STORE_RECLAIM_TRANSACTIONS=true \
        HITCH_BENCHMARK_EXTRA_COMPOSE="deploy/compose/store-cpus.yaml" \
        HITCH_BENCHMARK_STORE_CPUS="${HITCH_BENCHMARK_STORE_CPUS:-1.5}" \
        HITCH_BENCHMARK_GATEWAY_CPUS="${HITCH_BENCHMARK_GATEWAY_CPUS:-2.0}" \
        HITCH_BENCHMARK_DRIVER_CPUS=3 \
        HITCH_BENCHMARK_NETWORK_RTT="$net_rtt" \
        HITCH_BENCHMARK_WAL_SYNC_DELAY="$wal_delay" \
        HITCH_BENCHMARK_SIDECAR_CMD="python3 benchmarks/tier3_driver.py sidecar-soak --interval 8" \
            bash benchmarks/run.sh "$out_dir"
        ;;

    catchup-rto)
        [[ $# -eq 5 ]] || usage
        cut_dir=$1
        out_dir=$2
        mode=$3
        regime=$4
        path_mode=$5
        backup_vol=$(cat "$cut_dir/backup_volume.txt")
        net_rtt=""
        wal_delay=""
        if [[ "$regime" == "2ms_1ms" ]]; then
            net_rtt="2ms"
            wal_delay="1ms"
        elif [[ "$regime" != "0ms" ]]; then
            usage
        fi
        trans_dur="40s"
        trans_offer="400"
        if [[ "$mode" == "log-tail" ]]; then
            profile="scaleout-live-transition,scaleout-mixed-80r-20w"
            dur="15s"
            offer=""
            sidecar="python3 benchmarks/tier3_driver.py sidecar-catchup --target-store 3 --warmup-seconds 8 --outage-seconds 8"
        elif [[ "$mode" == "snapshot" ]]; then
            profile="scaleout-write-1pc,scaleout-mixed-80r-20w"
            dur="35s"
            offer=""
            sidecar="python3 benchmarks/tier3_driver.py sidecar-catchup --target-store 3 --warmup-seconds 5 --wait-for-checkpoint --max-outage-seconds 25"
        else
            echo "unsupported catchup mode: $mode" >&2
            exit 2
        fi
        HITCH_WORKLOAD_SUITE=scaleout \
        HITCH_WORKLOAD_PATH="$path_mode" \
        HITCH_WORKLOAD_DATA_MODE=preseeded \
        HITCH_WORKLOAD_PROFILES="$profile" \
        HITCH_WORKLOAD_DURATION="$dur" \
        HITCH_WORKLOAD_REPEATS=1 \
        HITCH_WORKLOAD_PAUSE=3s \
        HITCH_WORKLOAD_OFFER_RATE="$offer" \
        HITCH_SCALEOUT_TRANSITION_DURATION="$trans_dur" \
        HITCH_SCALEOUT_TRANSITION_OFFER_RATE="$trans_offer" \
        HITCH_BENCHMARK_ALLOW_PARTIAL_WINDOWS=true \
        HITCH_WORKLOAD_TEST_TIMEOUT=15m \
        HITCH_BENCHMARK_RESTORE_VOLUME="$backup_vol" \
        HITCH_BENCHMARK_EXTRA_COMPOSE="deploy/compose/store-cpus.yaml" \
        HITCH_BENCHMARK_STORE_CPUS="${HITCH_BENCHMARK_STORE_CPUS:-1.5}" \
        HITCH_BENCHMARK_GATEWAY_CPUS="${HITCH_BENCHMARK_GATEWAY_CPUS:-2.0}" \
        HITCH_BENCHMARK_DRIVER_CPUS=3 \
        HITCH_BENCHMARK_NETWORK_RTT="$net_rtt" \
        HITCH_BENCHMARK_WAL_SYNC_DELAY="$wal_delay" \
        HITCH_BENCHMARK_WAIT_SIDECAR=true \
        HITCH_BENCHMARK_SIDECAR_CMD="$sidecar" \
            bash benchmarks/run.sh "$out_dir"
        ;;

    backup-restore-rto)
        [[ $# -eq 2 ]] || usage
        out_dir=$1
        regime=$2
        python3 benchmarks/tier3_rto.py backup-restore-rto --regime "$regime" --out-dir "$out_dir"
        ;;

    *)
        usage
        ;;
esac
