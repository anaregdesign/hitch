#!/usr/bin/env bash
set -euo pipefail

if [[ $# != 1 ]]; then
    echo 'usage: resolve-release.sh RELEASE_RECORD' >&2
    exit 2
fi

jq -eSs '
  def version: type == "string" and test("\\Av(0|[1-9][0-9]*)\\.(0|[1-9][0-9]*)\\.(0|[1-9][0-9]*)\\z");
  def revision: type == "string" and test("\\A[0-9a-f]{40}\\z");
  def digest: type == "string" and test("\\Asha256:[0-9a-f]{64}\\z");
  def checksum: type == "string" and test("\\Ah1:[A-Za-z0-9+/]{43}=\\z");
  def at_least_v060: version and ((ltrimstr("v") | split(".") | map(tonumber)) >= [0, 6, 0]);
  def module_record: type == "object" and (keys == ["go_mod_sum", "revision", "sum", "version"])
    and (.version | version) and (.revision | revision)
    and (.sum | checksum) and (.go_mod_sum | checksum);
  def image: type == "object" and (keys == ["index", "linux/amd64", "linux/arm64"])
    and ([.index, .["linux/amd64"], .["linux/arm64"]] | all(digest));
  def images: type == "object" and (keys == ["gateway", "store"])
    and (.store | image) and (.gateway | image);
  def modules: type == "object" and (keys == ["pb", "sdk"])
    and (.sdk | module_record) and (.pb | module_record);

  if length == 1 then .[0] else error("Expected one qualification record") end
  | if type == "object" and (keys == ["images", "modules", "revision", "tag"])
       and (.tag | at_least_v060) and (.revision | revision)
       and (.modules | modules) and (.images | images)
    then .
    else error("Expected a canonical v0.6.0+ qualification record without legacy migration pins")
    end
' -- "$1"
