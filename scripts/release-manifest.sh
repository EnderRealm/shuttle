#!/bin/sh
# Writes release/generated/manifest.json, the manifest a release publishes: the
# tracked one with min_client_build set to the commit count of the weft
# checkout given, which is how weft numbers its builds. Prints the count, which
# the release build stamps into the binary (docs/releasing.md).
set -eu
weft=$1
repo=$(cd "$(dirname "$0")/.." && pwd)
generated=$repo/release/generated/manifest.json
# First, so a run that fails leaves nothing for GoReleaser to publish.
rm -f "$generated"
if [ "$(git -C "$weft" rev-parse --is-shallow-repository)" != false ]; then
  echo "$weft is not a full clone, so its commit count is not weft's build number" >&2
  exit 1
fi
count=$(git -C "$weft" rev-list --count HEAD)
mkdir -p "$(dirname "$generated")"
# The shell creates jq's output before jq runs, so it is moved into place only
# once jq has succeeded.
jq --argjson count "$count" '.min_client_build = $count' "$repo/release/manifest.json" > "$generated.tmp"
mv "$generated.tmp" "$generated"
echo "$count"
