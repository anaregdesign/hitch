#!/usr/bin/env bash
set -euo pipefail

if [[ $# != 1 ]]; then
    echo 'usage: resolve-release.sh RELEASE_RECORD' >&2
    exit 2
fi
here=$(cd "$(dirname "$0")" && pwd)

jq -eSs --slurpfile baseline "$here/releases/v0.3.0.json" '
  def version: test("\\Av(0|[1-9][0-9]*)\\.(0|[1-9][0-9]*)\\.(0|[1-9][0-9]*)\\z");
  def revision: test("\\A[0-9a-f]{40}\\z");
  def digest: test("\\Asha256:[0-9a-f]{64}\\z");
  def checksum: test("\\Ah1:[A-Za-z0-9+/]{43}=\\z");
  def module_record: (.version | version) and (.revision | revision)
    and (.sum | checksum) and (.go_mod_sum | checksum);
  def image: [.index, .["linux/amd64"], .["linux/arm64"]] | all(digest);
  def images: (.store | image) and (.gateway | image);
  def later_than_v030: ltrimstr("v") | split(".") | map(tonumber) > [0, 3, 0];

  if length == 1 then .[0] else error("Expected one qualification record") end
  | if (.tag | version) and (.revision | revision) and
       (.modules.sdk | module_record) and (.modules.pb | module_record) and (.images | images)
    then . else error("Malformed release, module or image pin") end
  | $baseline[0] as $v030
  | if .tag == "v0.3.0" and . == $v030 and
       .migration.tag == "v0.2.0" and (.migration.revision | revision) and (.migration.images | images)
    then .
    elif (.tag | later_than_v030) and .migration == {tag: "v0.3.0"} and
         $v030.tag == "v0.3.0" and ($v030.revision | revision) and ($v030.images | images)
    then .migration = ($v030 | {tag, revision, images})
    else error("Expected the pinned v0.2.0 -> v0.3.0 record or an explicit v0.3.0 source for a later release")
    end
' -- "$1"
