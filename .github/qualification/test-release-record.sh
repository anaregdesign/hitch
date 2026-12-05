#!/usr/bin/env bash
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
baseline="$here/releases/v0.3.0.json"
resolve() { bash "$here/resolve-release.sh" "$@"; }
reject() {
    if resolve /dev/stdin >/dev/null 2>&1; then
        printf 'Accepted %s\n' "$1" >&2
        exit 1
    fi
}

resolve "$baseline" | cmp - <(jq -S . "$baseline")

# Exercise selection only, not provenance for an unpublished target.
later=$(jq '.tag = "v0.4.0" | .migration = {tag: "v0.3.0"}' "$baseline")
resolved=$(resolve /dev/stdin <<<"$later")
jq -S .migration <<<"$resolved" | cmp - <(jq -S '{tag, revision, images}' "$baseline")

jq '.migration.tag = "v0.2.0"' <<<"$later" | reject 'the legacy source for a later target'
jq '.migration.tag = "v9.9.9"' <<<"$later" | reject 'an unsupported source'
jq '.tag = "v0.3.0"' <<<"$later" | reject 'a self-migration'
jq '.tag = "v0.2.9"' <<<"$later" | reject 'a downgrade'
jq --slurpfile pins "$baseline" '.migration += ($pins[0].migration | {revision, images})' <<<"$later" |
    reject 'inline revision/index/platform overrides'
jq '.migration.revision = .revision' "$baseline" | reject 'a changed historical source revision'
jq 'del(.images.store["linux/arm64"])' <<<"$later" | reject 'a missing platform pin'
jq 'del(.modules.pb.go_mod_sum)' <<<"$later" | reject 'a missing module checksum'
printf 'Release record selection and rejection checks passed.\n'
