#!/usr/bin/env bash
# pin rewrites the Dockerfile's base image digest and runner version and
# checksum to the newest ones, so that the change shows in a diff.
#
#     dev/runner/pin.sh
#
# The checksum is the one GitHub publishes in the runner's release notes, not
# one computed here from whatever was downloaded.
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
dockerfile="$here/Dockerfile"

version="$(gh api repos/actions/runner/releases/latest --jq .tag_name)"
version="${version#v}"
sha="$(gh api "repos/actions/runner/releases/tags/v$version" --jq .body |
  sed -n 's/.*BEGIN SHA linux-x64 -->\([0-9a-f]\{64\}\)<!-- END SHA linux-x64.*/\1/p' | head -n 1)"
if [ -z "$sha" ]; then
  echo "pin: no linux-x64 checksum in the notes of runner v$version" >&2
  exit 1
fi
digest="$(docker buildx imagetools inspect ubuntu:24.04 | sed -n 's/^Digest: *\(sha256:[0-9a-f]\{64\}\)$/\1/p' | head -n 1)"
if [ -z "$digest" ]; then
  echo "pin: could not read the digest of ubuntu:24.04" >&2
  exit 1
fi

sed -i \
  -e "s|^FROM ubuntu:24.04@sha256:[0-9a-f]*|FROM ubuntu:24.04@$digest|" \
  -e "s|^ARG RUNNER_VERSION=.*|ARG RUNNER_VERSION=$version|" \
  -e "s|^ARG RUNNER_SHA256=.*|ARG RUNNER_SHA256=$sha|" \
  "$dockerfile"
echo "pin: ubuntu:24.04@$digest, runner v$version"
