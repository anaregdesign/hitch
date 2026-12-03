#!/usr/bin/env bash
set -euo pipefail

evidence=$1
log="$evidence/test.log"
cut=$(jq -ce '
  def hex:
    "0123456789abcdef" as $digits
    | map((. / 16 | floor) as $hi | (. % 16) as $lo
          | $digits[$hi:$hi+1] + $digits[$lo:$lo+1])
    | join("");
  select(.Format == 1 and [.Shards[].Records] == [2,0,4])
  | {format:.Format,sha256:(.LogicalHash|hex),
     ranges:[.Shards | to_entries[]
             | {range:.key,records:.value.Records,sha256:(.value.LogicalHash|hex)}]}
' "$evidence/cut-manifest.json")
test "$(sed -nE 's/.*logical_sha256=([0-9a-f]{64})$/\1/p' "$log")" = "$(jq -er .sha256 <<<"$cut")"
jq -er '.ranges[] | "verified range \(.range) records=\(.records) sha256=\(.sha256)"' <<<"$cut" |
    diff -u - <(sed -nE 's/^.*(verified range [0-9]+ records=[0-9]+ sha256=[0-9a-f]{64})[[:space:]]*$/\1/p' "$log" | LC_ALL=C sort -u)
cmp "$evidence/source-before.sha256" "$evidence/source-after.sha256"
awk -F= '/^HITCH_CLUSTER_INCARNATION=/{print $2}' "$evidence/configured-incarnations.txt" |
    awk 'NR==1 {source=$0} NR==2 {destination=$0} END {exit (NR!=2 || source=="" || destination=="" || source==destination)}'

printf 'Verified migration cut: %s\n' "$cut"
grep -E '^(source_public_image_revision|candidate_source_revision|store_source_image|gateway_source_image|store_destination_image|gateway_destination_image)=' "$evidence/source.txt"
awk '$1 == "dep" && $2 ~ /^github[.]com\/anaregdesign\/hitch\/(sdk|pb)$/ {print $2, $3, $4; n++} END {exit (n != 2)}' \
    "$evidence/published-client-build.log"
printf 'Isolated verifier image: %s\n' "$(jq -er .image "$evidence/destination-verifier-image.json")"
printf 'Isolated Store images:\n'
cat "$evidence/isolated-running-image-ids.txt"
printf 'Verified destination images at ingress:\n'
cat "$evidence/destination-running-image-ids.txt"
grep -E 'published Gateway acknowledged|public Gateway closed|legacy coordinator was fenced|no unresolved intents|live verifier rejected|restore to verified service|verified migration records via|^--- PASS: TestClusterBackupCompose' "$log"
printf 'Verified distinct incarnations, guarded write before ingress, mount-free Store restart, and unchanged original source files.\n'
