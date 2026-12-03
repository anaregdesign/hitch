#!/bin/sh
set -eu

fixtures=$(cd "$(dirname "$0")" && pwd)
fixture=$1
shift
if [ "$fixture" = "$HITCH_COMPOSE_BACKUP_SOURCE_ENV" ]; then
    layout=$HITCH_MIGRATION_SOURCE_COMPOSE
    export HITCH_RELEASE_STORE_IMAGE="$HITCH_MIGRATION_SOURCE_STORE_IMAGE"
    export HITCH_RELEASE_GATEWAY_IMAGE="$HITCH_MIGRATION_SOURCE_GATEWAY_IMAGE"
elif [ "$fixture" = "$HITCH_COMPOSE_BACKUP_RESTORE_ENV" ]; then
    layout="$(cd "$fixtures/../.." && pwd)/deploy/compose"
else
    echo 'Unrecognized migration fixture' >&2
    exit 2
fi

compose() {
    sh "$layout/hitch-compose.sh" "$fixture" -f "$layout/release.yaml" "$@"
}
isolated() {
    compose -f "$layout/restore.yaml" -f "$fixtures/migration-verifier.yaml" "$@"
}
record_images() {
    mode=$1
    shift
    for service in "$@"; do
        image=$HITCH_RELEASE_STORE_IMAGE
        if [ "$service" = gateway-1 ]; then image=$HITCH_RELEASE_GATEWAY_IMAGE; fi
        container=$("$mode" ps -q "$service")
        if [ -z "$container" ]; then
            printf 'No running %s found for image verification\n' "$service" >&2
            exit 1
        fi
        actual=$(docker inspect -f '{{.Config.Image}} {{.Image}}' "$container")
        expected_id=$(docker image inspect -f '{{.Id}}' "$image")
        if [ "$actual" != "$image $expected_id" ]; then
            printf 'Fixture %s is not running its pinned image %s\n' "$service" "$image" >&2
            exit 1
        fi
        docker inspect -f '{{.Name}} {{.Config.Image}} {{.Image}}' "$container"
    done
}

if [ "$fixture" = "$HITCH_COMPOSE_BACKUP_RESTORE_ENV" ]; then
    if [ "$1" = -f ] && [ "$2" = ../../deploy/compose/restore.yaml ]; then
        shift 2
        if [ "$1" = run ]; then
            if [ ! -s "$HITCH_MIGRATION_EVIDENCE/isolated-images.txt" ]; then
                record_images isolated store-1 store-2 store-3 >"$HITCH_MIGRATION_EVIDENCE/isolated-images.txt"
                isolated --profile restore-verify config --format json |
                    jq -e --arg image "$HITCH_RELEASE_STORE_IMAGE" \
                        '.services["restore-verify"] |
                         select(.image == $image and .entrypoint == ["/usr/local/bin/hitch-verify-restore"])' \
                    >"$HITCH_MIGRATION_EVIDENCE/verifier.json"
            fi
            shift
            isolated run --pull never --no-deps "$@"
        else
            isolated "$@"
        fi
    else
        compose "$@"
        if [ "$1" = up ]; then
            record_images compose store-1 store-2 store-3 gateway-1 >"$HITCH_MIGRATION_EVIDENCE/destination-images.txt"
        fi
    fi
    exit
fi

project=$(sed -n 's/^COMPOSE_PROJECT_NAME=//p' "$fixture")
if ! printf '%s\n' "$project" | grep -Eq '^hitch-store-[a-f0-9]{16}$'; then
    echo 'Invalid source fixture project' >&2
    exit 2
fi

source_volumes() {
    action=$1
    for id in 1 2 3; do
        original="${project}_store-$id-data"
        test "$(docker volume inspect -f '{{index .Labels "com.docker.compose.project"}}' "$original")" = "$project"
        if [ "$action" = hash ]; then
            printf '[store-%s]\n' "$id"
            docker run --rm --pull=never --network none --read-only --cap-drop ALL --cap-add DAC_OVERRIDE \
                --security-opt no-new-privileges --volume "$original:/original:ro" "$HITCH_MIGRATION_HELPER_IMAGE" \
                sh -e -o pipefail -c 'cd /original; find . -type f | LC_ALL=C sort | while IFS= read -r file; do sha256sum "$file" || exit 1; done'
        else
            copy="${project}_cut-copy-$id"
            docker volume create --label "com.docker.compose.project=$project" "$copy" >/dev/null
            docker run --rm --pull=never --network none --read-only --cap-drop ALL \
                --cap-add DAC_OVERRIDE --cap-add FOWNER --cap-add CHOWN --security-opt no-new-privileges \
                --volume "$original:/original:ro" --volume "$copy:/copy" "$HITCH_MIGRATION_HELPER_IMAGE" \
                sh -ec 'cp -a /original/. /copy; chown -R 65532:65532 /copy'
        fi
    done
}

case "$1" in
    hash-stopped-source)
        source_volumes hash
        ;;
    -f)
        test "$2" = ../../deploy/compose/backup.yaml
        shift 2
        case "$1" in
            stop)
                compose -f "$layout/backup.yaml" "$@"
                running=$(compose ps --status running -q store-1 store-2 store-3 gateway-1)
                if [ -n "$running" ]; then
                    echo 'Source Stores and Gateway must be stopped before copying volumes' >&2
                    exit 1
                fi
                compose --profile '*' logs --no-color >"$HITCH_MIGRATION_EVIDENCE/source-stopped.log" 2>&1
                source_volumes hash >"$HITCH_MIGRATION_EVIDENCE/source-before.sha256"
                source_volumes copy
                ;;
            run)
                shift
                backup() { compose -f "$layout/backup.yaml" -f "$fixtures/migration-source-copies.yaml" "$@"; }
                if [ ! -s "$HITCH_MIGRATION_EVIDENCE/backup-image.json" ]; then
                    backup --profile backup config --format json |
                        jq -e --arg image "$HITCH_RELEASE_STORE_IMAGE" \
                            '.services["cluster-backup"] | select(.image == $image and
                             .entrypoint == ["/usr/local/bin/hitch-cluster-backup"] and
                             .network_mode == "none" and
                             [.volumes[].source] == ["source-copy-1","source-copy-2","source-copy-3","backup-data"])' \
                        >"$HITCH_MIGRATION_EVIDENCE/backup-image.json"
                fi
                backup run --pull never --no-deps "$@"
                ;;
            *)
                compose -f "$layout/backup.yaml" "$@"
                ;;
        esac
        ;;
    up)
        compose "$@"
        record_images compose store-1 store-2 store-3 gateway-1 >"$HITCH_MIGRATION_EVIDENCE/source-images.txt"
        ;;
    *)
        compose "$@"
        ;;
esac
