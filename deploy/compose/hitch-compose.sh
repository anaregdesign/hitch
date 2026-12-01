#!/bin/sh
set -eu

if [ "$#" -lt 2 ]; then
    echo "usage: sh deploy/compose/hitch-compose.sh FIXTURE_ENV COMPOSE_COMMAND [ARGUMENT ...]" >&2
    exit 2
fi

fixture_env=$1
shift
unset COMPOSE_PROJECT_NAME HITCH_COMPOSE_PKI_DIR HITCH_CLUSTER_INCARNATION
if [ "$1" = down ]; then
    exec docker compose --profile '*' --env-file "$fixture_env" -f "$(dirname "$0")/compose.yaml" "$@"
fi
exec docker compose --env-file "$fixture_env" -f "$(dirname "$0")/compose.yaml" "$@"
