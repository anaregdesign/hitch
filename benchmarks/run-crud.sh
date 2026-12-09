#!/usr/bin/env bash
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
cd "$root"

if [[ $# != 1 ]]; then
    echo 'usage: benchmarks/run-crud.sh NEW_OR_EMPTY_RESULTS_DIRECTORY' >&2
    exit 2
fi

export HITCH_WORKLOAD_SUITE=${HITCH_WORKLOAD_SUITE:-crud}
case "$HITCH_WORKLOAD_SUITE" in
    crud|crud-mixed|crud-openloop) ;;
    *)
        echo 'HITCH_WORKLOAD_SUITE for run-crud.sh must be crud, crud-mixed, or crud-openloop' >&2
        exit 2
        ;;
esac
export HITCH_WORKLOAD_DURATION=${HITCH_WORKLOAD_DURATION:-5s}
export HITCH_WORKLOAD_REPEATS=${HITCH_WORKLOAD_REPEATS:-2}
export HITCH_WORKLOAD_PAUSE=${HITCH_WORKLOAD_PAUSE:-3s}
mode=${HITCH_WORKLOAD_PATH:-gateway}

case "$mode" in
    gateway|direct)
        exec "$root/benchmarks/run.sh" "$1"
        ;;
    both)
        mkdir -p "$1"
        results=$(cd "$1" && pwd)
        if [[ -n "$(find "$results" -mindepth 1 -maxdepth 1 -print)" ]]; then
            echo 'choose a new or empty results directory' >&2
            exit 2
        fi
        HITCH_WORKLOAD_PATH=gateway "$root/benchmarks/run.sh" "$results/gateway"
        HITCH_WORKLOAD_PATH=direct "$root/benchmarks/run.sh" "$results/direct"
        python3 "$root/benchmarks/analyze.py" crud-compare \
            --gateway "$results/gateway" \
            --direct "$results/direct" \
            --output-json "$results/crud-comparison.json" \
            --output-md "$results/crud-comparison.md"
        printf '%s\n' "$results"
        ;;
    *)
        echo 'HITCH_WORKLOAD_PATH must be gateway, direct, or both' >&2
        exit 2
        ;;
esac
