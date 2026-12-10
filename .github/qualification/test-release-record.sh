#!/usr/bin/env bash
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
v030="$here/releases/v0.3.0.json"
v040="$here/releases/v0.4.0.json"
resolve() { bash "$here/resolve-release.sh" "$@"; }
reject() {
    if resolve /dev/stdin >/dev/null 2>&1; then
        printf 'Accepted %s\n' "$1" >&2
        exit 1
    fi
}

resolve "$v030" | cmp - <(jq -S . "$v030")
resolved040=$(resolve "$v040")
jq -S .migration <<<"$resolved040" | cmp - <(jq -S '{tag, revision, images}' "$v030")

# Exercise selection only, not provenance for an unpublished target.
later=$(jq '.tag = "v0.5.0" | .migration = {tag: "v0.4.0"}' "$v040")
resolved=$(resolve /dev/stdin <<<"$later")
jq -S .migration <<<"$resolved" | cmp - <(jq -S '{tag, revision, images}' "$v040")

jq '.migration.tag = "v0.2.0"' <<<"$later" | reject 'the v0.2.0 source for a >= v0.5.0 target'
jq '.migration.tag = "v0.3.0"' <<<"$later" | reject 'the v0.3.0 source for a >= v0.5.0 target'
jq '.migration.tag = "v9.9.9"' <<<"$later" | reject 'an unsupported source'
jq '.tag = "v0.4.0"' <<<"$later" | reject 'a self-migration'
jq '.tag = "v0.3.9"' <<<"$later" | reject 'a downgrade'
jq --slurpfile pins "$v040" '.migration += ($pins[0] | {revision, images})' <<<"$later" |
    reject 'inline revision/index/platform overrides'
jq '.migration.revision = .revision' "$v030" | reject 'a changed v0.3.0 historical source revision'
jq '.revision = "0000000000000000000000000000000000000000"' "$v040" | reject 'a changed v0.4.0 historical revision'
jq 'del(.images.store["linux/arm64"])' <<<"$later" | reject 'a missing platform pin'
jq 'del(.modules.pb.go_mod_sum)' <<<"$later" | reject 'a missing module checksum'
printf 'Release record selection and rejection checks passed.\n'
