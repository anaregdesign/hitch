#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
scratch=$(mktemp -d "${TMPDIR:-/tmp}/hitch-conformance.XXXXXXXX")
fixture=$(TMPDIR="$scratch" go run deploy/compose/pki.go)
project=$(sed -n 's/^COMPOSE_PROJECT_NAME=//p' "$fixture")
pki=$(dirname "$fixture")
compose() { sh deploy/compose/hitch-compose.sh "$fixture" "$@"; }
cleanup() {
    if [[ $? != 0 ]]; then
        compose --profile '*' logs --no-color --tail 60 >&2 || true
    fi
    compose down --volumes
    rm -rf -- "$scratch"
}
trap cleanup EXIT
compose --profile gateway up -d --build store-1 store-2 store-3 gateway-1 gateway-2
HITCH_COMPOSE_FIXTURE_ENV="$fixture" go -C sdk test -count=1 -v ./integration -run '^Test(GatewayCompose|FlashlightCompose)$'
HITCH_COMPOSE_RELEASE_ENV="$fixture" go -C sdk test -count=1 -v ./integration -run '^Test(GatewayPreparedRecovery|ReleaseReconcilesLostApplyReceipts|ReleaseFaultHistories)$'

# The client container receives only test client and operator credentials.
CGO_ENABLED=0 GOOS=linux GOARCH="$(docker version --format '{{.Server.Arch}}')" \
    go -C sdk test -c -o "$pki/runner" ./integration
mounts=()
for name in ca.pem coordinator other-coordinator client other-client operator runner; do
    mounts+=(--mount "type=bind,src=$pki/$name,dst=/fixture/$name,readonly")
done
docker run --rm --network "${project}_default" --read-only --cap-drop ALL \
    --security-opt no-new-privileges "${mounts[@]}" \
    -e HITCH_BACKEND_PKI=/fixture -e HITCH_COMPOSE_DIRECT_PKI_DIR=/fixture \
    --entrypoint /fixture/runner "hitch-store-dev:$project" \
    -test.run '^Test(PrivateHealthConformance|BackendConformance|SubscribeManyConformance|FlashlightDirect)$' -test.v -test.timeout=4m
