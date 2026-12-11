#!/usr/bin/env bash
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
resolve() { bash "$here/resolve-release.sh" "$@"; }
reject() {
    if resolve /dev/stdin >/dev/null 2>&1; then
        printf 'Accepted %s\n' "$1" >&2
        exit 1
    fi
}

valid='{
  "tag": "v0.6.0",
  "revision": "0f3248f2f0449b2b00ffd5e7802236d9356461c7",
  "modules": {
    "sdk": {
      "version": "v0.5.0",
      "revision": "0f3248f2f0449b2b00ffd5e7802236d9356461c7",
      "sum": "h1:IAy5noCQOC5SIBBg2Yalmqdehx1slT+O5xwMuAVccUY=",
      "go_mod_sum": "h1:o2fUgD+J/Vp13ip4Fbhn9yUoA+SjMps1LGhVr+yd10E="
    },
    "pb": {
      "version": "v0.7.0",
      "revision": "0f3248f2f0449b2b00ffd5e7802236d9356461c7",
      "sum": "h1:zWBzv/+M8kxj6RwX/KbGBo96eSqgYKvTGfMMhics5U4=",
      "go_mod_sum": "h1:jWRoTGclqRVhKSSPHyC8U7AGAilw/7ywOIfnaIjT+Rc="
    }
  },
  "images": {
    "store": {
      "index": "sha256:1111111111111111111111111111111111111111111111111111111111111111",
      "linux/amd64": "sha256:2222222222222222222222222222222222222222222222222222222222222222",
      "linux/arm64": "sha256:3333333333333333333333333333333333333333333333333333333333333333"
    },
    "gateway": {
      "index": "sha256:4444444444444444444444444444444444444444444444444444444444444444",
      "linux/amd64": "sha256:5555555555555555555555555555555555555555555555555555555555555555",
      "linux/arm64": "sha256:6666666666666666666666666666666666666666666666666666666666666666"
    }
  }
}'

resolve /dev/stdin <<<"$valid" | cmp - <(jq -S . <<<"$valid")
v100=$(jq '.tag = "v1.0.0"' <<<"$valid")
resolve /dev/stdin <<<"$v100" | cmp - <(jq -S . <<<"$v100")

for checked_in in "$here"/releases/*.json; do
    [[ -e "$checked_in" ]] || continue
    resolve "$checked_in" | cmp - <(jq -S . "$checked_in")
done

jq '.tag = "v0.5.0"' <<<"$valid" | reject 'a pre-v0.6.0 service tag'
jq '.tag = "v0.4.0"' <<<"$valid" | reject 'a v0.4.0 service tag'
jq '. + {migration: {tag: "v0.5.0"}}' <<<"$valid" | reject 'a legacy migration field'
jq '. + {extra: true}' <<<"$valid" | reject 'an unknown top-level field'
jq 'del(.images.store["linux/arm64"])' <<<"$valid" | reject 'a missing platform pin'
jq 'del(.modules.pb.go_mod_sum)' <<<"$valid" | reject 'a missing module checksum'
jq '.revision = "0f3248f"' <<<"$valid" | reject 'an abbreviated revision'
jq '.images.gateway.index = "sha256:bad"' <<<"$valid" | reject 'a malformed image digest'
printf '%s\n%s\n' "$valid" "$valid" | reject 'multiple qualification records'
printf 'Release record selection and rejection checks passed.\n'
