#!/usr/bin/env bash
set -euo pipefail

fail() { printf '%s\n' "$*" >&2; exit 1; }
[[ $# == 2 ]] || fail 'usage: verify-published.sh RELEASE_RECORD NEW_WORK_DIR'
record=$1
root=$(cd "$(dirname "$0")/../.." && pwd)

jq -e '
  def version: test("^v[0-9]+\\.[0-9]+\\.[0-9]+$");
  def revision: test("^[0-9a-f]{40}$");
  def digest: test("^sha256:[0-9a-f]{64}$");
  def checksum: test("^h1:[A-Za-z0-9+/]{43}=$");
  def module_record: (.version | version) and (.revision | revision)
    and (.sum | checksum) and (.go_mod_sum | checksum);
  def image: [.index, .["linux/amd64"], .["linux/arm64"]] | all(digest);
  (.tag | version) and (.revision | revision) and
  (.modules.sdk | module_record) and (.modules.pb | module_record) and
  (.images.store | image) and (.images.gateway | image) and
  (.migration.tag == "v0.2.0") and (.migration.revision | revision) and
  (.migration.images.store | image) and (.migration.images.gateway | image)
' "$record" >/dev/null || fail "Invalid qualification record: $record"

mkdir -m 700 -- "$2"
work=$(cd "$2" && pwd)

verify_tag() {
    local ref="refs/tags/$1" expected=$2 refs actual
    refs=$(GIT_TERMINAL_PROMPT=0 git -c credential.helper= ls-remote --exit-code --tags \
        https://github.com/anaregdesign/hitch.git "$ref" "$ref^{}") ||
        fail "Cannot resolve public $ref"
    actual=$(awk -v ref="$ref" '
      $2 == ref {tag=$1}
      $2 == ref "^{}" {commit=$1}
      END {print (commit == "" ? tag : commit)}
    ' <<<"$refs")
    [[ "$actual" == "$expected" ]] || fail "$ref resolves to $actual, expected $expected"
    printf '%s %s\n' "$ref" "$actual"
}

# Request only public pull access. Hash the raw registry responses, not re-encoded JSON.
registry() {
    curl -q --fail --silent --show-error --location --retry 3 --proto '=https' --proto-redir '=https' "$@"
}
verify_digest() {
    local actual
    actual=$(openssl dgst -sha256 -r "$2" | awk '{print $1}')
    [[ "sha256:$actual" == "$1" ]] || fail "SHA-256 mismatch for $3 (expected $1, got sha256:$actual)"
}
verify_images() {
    local scope=$1 image_repo token service tag index amd arm arch digest config revision
    revision=$(jq -er "$scope.revision" "$record")
    tag=$(jq -er "$scope.tag" "$record")
    for service in store gateway; do
        image_repo="anaregdesign/hitch-$service"
        index=$(jq -er "$scope.images.$service.index" "$record")
        amd=$(jq -er "$scope.images.${service}[\"linux/amd64\"]" "$record")
        arm=$(jq -er "$scope.images.${service}[\"linux/arm64\"]" "$record")
        printf 'Verifying ghcr.io/%s@%s\n' "$image_repo" "$index"
        token=$(registry --get --data-urlencode 'service=ghcr.io' \
            --data-urlencode "scope=repository:$image_repo:pull" https://ghcr.io/token | jq -er .token)
        registry -H "Authorization: Bearer $token" -H 'Accept: application/vnd.oci.image.index.v1+json' \
            "https://ghcr.io/v2/$image_repo/manifests/$tag" -o "$work/tag-index.json"
        verify_digest "$index" "$work/tag-index.json" "$image_repo:$tag index"
        registry -H "Authorization: Bearer $token" -H 'Accept: application/vnd.oci.image.index.v1+json' \
            "https://ghcr.io/v2/$image_repo/manifests/$index" -o "$work/index.json"
        verify_digest "$index" "$work/index.json" "$image_repo index"
        jq -e --arg amd "$amd" --arg arm "$arm" '
          .mediaType == "application/vnd.oci.image.index.v1+json" and
          ([.manifests[] | select(.platform.os == "linux") | [.platform.architecture, .digest]] | sort)
            == [["amd64", $amd], ["arm64", $arm]]
        ' "$work/index.json" >/dev/null || fail "$image_repo linux platform digests differ from the record"
        for arch in amd64 arm64; do
            digest=$(jq -er "$scope.images.${service}[\"linux/$arch\"]" "$record")
            registry -H "Authorization: Bearer $token" -H 'Accept: application/vnd.oci.image.manifest.v1+json' \
                "https://ghcr.io/v2/$image_repo/manifests/$digest" -o "$work/manifest.json"
            verify_digest "$digest" "$work/manifest.json" "$image_repo linux/$arch manifest"
            config=$(jq -er '.config.digest | select(test("^sha256:[0-9a-f]{64}$"))' "$work/manifest.json")
            registry -H "Authorization: Bearer $token" \
                "https://ghcr.io/v2/$image_repo/blobs/$config" -o "$work/config.json"
            verify_digest "$config" "$work/config.json" "$image_repo linux/$arch image config"
            jq -e --arg arch "$arch" --arg revision "$revision" '
              .os == "linux" and .architecture == $arch and
              .config.Labels["org.opencontainers.image.revision"] == $revision
            ' "$work/config.json" >/dev/null || fail "$image_repo linux/$arch config does not match $revision"
            printf '  linux/%s %s revision=%s\n' "$arch" "$digest" "$revision"
        done
    done
}

verify_tag "$(jq -er .tag "$record")" "$(jq -er .revision "$record")"
verify_tag "$(jq -er .migration.tag "$record")" "$(jq -er .migration.revision "$record")"
for module in sdk pb; do
    verify_tag "$module/$(jq -er ".modules.$module.version" "$record")" \
        "$(jq -er ".modules.$module.revision" "$record")"
done
verify_images ''
verify_images '.migration'

sdk_version=$(jq -er .modules.sdk.version "$record")
pb_version=$(jq -er .modules.pb.version "$record")
sdk_path=github.com/anaregdesign/hitch/sdk
pb_path=github.com/anaregdesign/hitch/pb
mkdir "$work/client"
cp "$root/deploy/smoke.go" "$work/client/smoke.go"

export GOWORK=off GOENV=off GOTOOLCHAIN=local
export GOPROXY=https://proxy.golang.org GOSUMDB=sum.golang.org GOPRIVATE='' GONOSUMDB='' GONOPROXY=''
export GOMODCACHE="$work/modcache" GOCACHE="$work/buildcache" GOFLAGS=-modcacherw
export CGO_ENABLED=0
go version
go -C "$work/client" mod init example.com/hitch-qualification
go -C "$work/client" get "$sdk_path@$sdk_version"
verify_module() {
    local module=$1 path=$2 version=$3 selected downloaded sum mod_sum
    selected=$(go -C "$work/client" list -m -json "$path")
    jq -e --arg version "$version" '.Version == $version and .Replace == null' <<<"$selected" >/dev/null ||
        fail "The client did not select published $path@$version"
    if ! downloaded=$(go -C "$work/client" mod download -json "$path@$version"); then
        printf '%s\n' "$downloaded" >&2
        fail "Could not download published $path@$version"
    fi
    sum=$(jq -er ".modules.$module.sum" "$record")
    mod_sum=$(jq -er ".modules.$module.go_mod_sum" "$record")
    jq -e --arg sum "$sum" --arg mod_sum "$mod_sum" '.Sum == $sum and .GoModSum == $mod_sum' \
        <<<"$downloaded" >/dev/null || fail "Published $path@$version checksum mismatch"
    printf '%s@%s %s go.mod %s\n' "$path" "$version" "$sum" "$mod_sum"
}
verify_module sdk "$sdk_path" "$sdk_version"
verify_module pb "$pb_path" "$pb_version"
go -C "$work/client" mod verify
GOOS="$(go env GOHOSTOS)" GOARCH="$(go env GOHOSTARCH)" \
    go -C "$work/client" build -trimpath -o "$work/hitch-smoke" smoke.go
chmod 0755 "$work/hitch-smoke"
go version -m "$work/hitch-smoke"
