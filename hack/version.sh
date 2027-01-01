#!/usr/bin/env bash
# The version of kib, written where it stands. The pipelines call it (.github/workflows/cd.yml).
#
#   hack/version.sh             prints it
#   hack/version.sh next        prints the one after it (0.5.70 -> 0.5.71)
#   hack/version.sh 0.5.70      writes a release's, in the code and in the docs that name the release
#   hack/version.sh 0.5.70-rc.3 writes a pre-release's, in the code only
#   hack/version.sh notes       prints the next release's notes (NEXT.md without its comment);
#                               fails when there are none
set -euo pipefail
cd "$(dirname "$0")/.."
now=$(sed -n 's/^version = "\([^"]*\)".*/\1/p' Cargo.toml | head -1)
case "${1:-}" in
  "") echo "$now" ;;
  next)
    IFS=. read -r major minor patch <<< "${now%%-*}"
    echo "$major.$minor.$((patch + 1))"
    ;;
  notes)
    text=$(sed '/^<!--/,/-->$/d' NEXT.md)
    [ -n "${text//[[:space:]]/}" ] || { echo "NEXT.md says nothing of this release" >&2; exit 1; }
    sed '/./,$!d' <<< "$text"
    ;;
  *)
    new=$1
    [[ $new =~ ^[0-9]+\.[0-9]+\.[0-9]+(-rc\.[0-9]+)?$ ]] || { echo "not a version: $new" >&2; exit 2; }
    awk -v v="$new" '!done && /^version = "/ { sub(/^version = "[^"]*"/, "version = \"" v "\""); done = 1 } { print }' Cargo.toml > Cargo.toml.tmp && mv Cargo.toml.tmp Cargo.toml
    awk -v v="$new" 'seen { sub(/^version = "[^"]*"/, "version = \"" v "\""); seen = 0 } /^name = "kib"/ { seen = 1 } { print }' Cargo.lock > Cargo.lock.tmp && mv Cargo.lock.tmp Cargo.lock
    [[ $new == *-rc.* ]] && exit 0
    for pair in \
      "README.md:s/^VERSION=[0-9.]*\$/VERSION=$new/" \
      "deploy/cloud-init/lib.sh:s/the kib release ([0-9.]*)/the kib release ($new)/" \
      "docs/install.md:s/a release, \`[0-9.]*\` or \`v[0-9.]*\`/a release, \`$new\` or \`v$new\`/"; do
      file=${pair%%:*}
      expr=${pair#*:}
      sed "$expr" "$file" > "$file.tmp" && mv "$file.tmp" "$file"
    done
    ;;
esac
