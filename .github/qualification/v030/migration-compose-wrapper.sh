#!/bin/sh
set -eu
here=$(dirname "$0")
fixture=$1
shift
if [ "$fixture" != "$HITCH_COMPOSE_BACKUP_SOURCE_ENV" ]; then
    if [ -z "${HITCH_MIGRATION_DEST_STORE_IMAGE:-}" ]; then
        exec sh "$here/hitch-compose-base.sh" "$fixture" "$@"
    fi
    evidence=$HITCH_MIGRATION_EVIDENCE
    export HITCH_RELEASE_STORE_IMAGE="$HITCH_MIGRATION_DEST_STORE_IMAGE"
    export HITCH_RELEASE_GATEWAY_IMAGE="$HITCH_MIGRATION_DEST_GATEWAY_IMAGE"
    destination_compose() {
        sh "$here/hitch-compose-base.sh" "$fixture" -f "$here/release.yaml" "$@"
    }
    record_images() (
        compose=$1
        shift
        for service in "$@"; do
            image=$HITCH_RELEASE_STORE_IMAGE
            if [ "$service" = gateway-1 ]; then image=$HITCH_RELEASE_GATEWAY_IMAGE; fi
            id=$("$compose" ps -q "$service")
            if [ -z "$id" ]; then
                printf 'No running %s found for image verification\n' "$service" >&2
                exit 1
            fi
            if [ "$(docker inspect -f '{{.Config.Image}}' "$id")" != "$image" ] ||
                [ "$(docker inspect -f '{{.Image}}' "$id")" != "$(docker image inspect -f '{{.Id}}' "$image")" ]; then
                printf '%s is not running the expected digest: %s\n' "$service" "$image" >&2
                exit 1
            fi
            docker inspect -f '{{.Name}} {{.Config.Image}} {{.Image}}' "$id"
        done
    )
    if [ "$1" = -f ]; then
        test "$2" = ../../deploy/compose/restore.yaml
        shift 2
        isolated_compose() {
            destination_compose -f "$here/restore.yaml" -f "$evidence/published-verifier.yaml" "$@"
        }
        if [ "$1" = run ]; then
            if [ ! -s "$evidence/isolated-running-image-ids.txt" ]; then
                record_images isolated_compose store-1 store-2 store-3 >"$evidence/isolated-running-image-ids.txt"
            fi
            isolated_compose --profile restore-verify config --format json |
                jq -e --arg store "$HITCH_RELEASE_STORE_IMAGE" \
                    '.services["restore-verify"] |
                     select(.image == $store and .entrypoint == ["/usr/local/bin/hitch-verify-restore"])' \
                >"$evidence/destination-verifier-image.json"
            shift
            isolated_compose run --pull never "$@"
        else
            isolated_compose "$@"
        fi
    else
        destination_compose "$@"
        if [ "$1" = up ]; then
            record_images destination_compose store-1 store-2 store-3 gateway-1 >"$evidence/destination-running-image-ids.txt"
        fi
    fi
    exit
fi

released=$HITCH_MIGRATION_RELEASED_COMPOSE
evidence=$HITCH_MIGRATION_EVIDENCE
project=$(sed -n 's/^COMPOSE_PROJECT_NAME=//p' "$fixture")
printf '%s\n' "$project" | grep -Eq '^hitch-store-[a-f0-9]{16}$'
source_compose() {
    sh "$released/hitch-compose.sh" "$fixture" -f "$released/release.yaml" "$@"
}
hash_source() {
    for id in 1 2 3; do
        volume="${project}_store-$id-data"
        test "$(docker volume inspect -f '{{index .Labels "com.docker.compose.project"}}' "$volume")" = "$project"
        printf '[store-%s]\n' "$id"
        docker run --rm --pull=never --network none --read-only --cap-drop ALL --cap-add DAC_OVERRIDE \
            --security-opt no-new-privileges --mount "type=volume,source=$volume,target=/original,readonly" \
            alpine:3.24 sh -ec 'cd /original; find . -type f | LC_ALL=C sort | while IFS= read -r file; do sha256sum "$file"; done'
    done
}

case "$1" in
    migration-hash)
        test "$2" = after
        hash_source >"$evidence/source-after.sha256"
        ;;
    -f)
        test "$2" = ../../deploy/compose/backup.yaml
        shift 2
        case "$1" in
            stop)
                source_compose -f "$released/backup.yaml" "$@"
                running=$(source_compose ps --status running -q store-1 store-2 store-3 gateway-1)
                test -z "$running"
                source_compose ps -a --format json >"$evidence/source-stopped.ndjson"
                source_compose logs --no-color --timestamps >"$evidence/source-stores.log" 2>&1
                hash_source >"$evidence/source-before.sha256"
                for id in 1 2 3; do
                    original="${project}_store-$id-data"
                    copy="${project}_cut-copy-$id"
                    test -z "$(docker volume ls --format '{{.Name}}' --filter "name=$copy")"
                    docker volume create --label "com.docker.compose.project=$project" "$copy" >/dev/null
                    docker run --rm --pull=never --network none --read-only --cap-drop ALL \
                        --cap-add DAC_OVERRIDE --cap-add FOWNER --cap-add CHOWN --security-opt no-new-privileges \
                        --mount "type=volume,source=$original,target=/original,readonly" \
                        --mount "type=volume,source=$copy,target=/copy" alpine:3.24 \
                        sh -ec 'cp -a /original/. /copy; chown -R 65532:65532 /copy'
                done
                ;;
            run)
                source_compose -f "$released/backup.yaml" -f "$evidence/source-copies.yaml" --profile backup config --format json \
                    | jq -e --arg store "$HITCH_RELEASE_STORE_IMAGE" \
                        '.services["cluster-backup"] | select(.image == $store and .entrypoint == ["/usr/local/bin/hitch-cluster-backup"])' \
                    >"$evidence/backup-image-and-mounts.json"
                source_compose -f "$released/backup.yaml" -f "$evidence/source-copies.yaml" "$@"
                ;;
            *)
                source_compose -f "$released/backup.yaml" "$@"
                ;;
        esac
        ;;
    up)
        source_compose "$@"
        for service in store-1 store-2 store-3 gateway-1; do
            image=$HITCH_RELEASE_STORE_IMAGE
            if [ "$service" = gateway-1 ]; then image=$HITCH_RELEASE_GATEWAY_IMAGE; fi
            id=$(source_compose ps -q "$service")
            test -n "$id"
            test "$(docker inspect -f '{{.Image}}' "$id")" = "$(docker image inspect -f '{{.Id}}' "$image")"
            docker inspect -f '{{.Name}} {{.Config.Image}} {{.Image}}' "$id"
        done >"$evidence/source-running-image-ids.txt"
        ;;
    down)
        source_compose --profile '*' "$@"
        ;;
    *)
        source_compose "$@"
        ;;
esac
