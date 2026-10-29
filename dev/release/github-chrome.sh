#!/usr/bin/env bash
# Applies the repository's GitHub settings: description, topics, discussions
# and labels.
#
# THIS SCRIPT IS NOT RUN AUTOMATICALLY. It changes settings on a real
# repository, so a person runs it deliberately:
#
#     dev/release/github-chrome.sh iqhive/iqkvs
#
# It is idempotent: running it twice does nothing the second time.
set -euo pipefail

repo="${1:?usage: github-chrome.sh <owner/repo>}"

echo "==> description and topics"
gh repo edit "$repo" \
  --description "High-performance, capability-aware key-value storage for Go. Memory, Redis/Valkey, memcached, etcd, embedded and cloud drivers. Benchmarked every release." \
  --homepage "https://iqhive.github.io/iqkvs" \
  --enable-discussions \
  --enable-issues \
  --enable-wiki=false \
  --add-topic go --add-topic golang --add-topic key-value-store --add-topic cache \
  --add-topic redis --add-topic valkey --add-topic memcached --add-topic etcd \
  --add-topic bigtable --add-topic concurrency --add-topic performance --add-topic benchmark

echo "==> labels"
label() {
  gh label create "$1" --repo "$repo" --color "$2" --description "$3" --force >/dev/null
  echo "    $1"
}
label kind/bug          d73a4a "Behaviour differs from the documented contract"
label kind/feature      a2eeef "New capability, option or improvement"
label kind/api          5319e7 "Changes the public API of a module"
label kind/driver       0e8a16 "A backend driver"
label kind/docs         0075ca "Documentation"
label perf              fbca04 "Performance, with measurements"
label fuzz-crash        b60205 "Found by fuzzing; needs a corpus entry and a regression test"
label integration       c5def5 "Run the container-backed integration tests on this pull request"
label ci:full           c5def5 "Run everything main runs on this pull request: every OS, both Go versions, coverage"
label good\ first\ issue 7057ff "A good place to start"
label area/core         bfd4f2 "Core interfaces and semantics"
label area/memory       bfd4f2 "In-memory engines"
label area/kvtest       bfd4f2 "Conformance, model and fuzzing toolkit"
label area/bench        bfd4f2 "Benchmark programme"
label area/docs         bfd4f2 "Documentation and generated tables"

cat <<'NOTE'

==> not automated

The following need a decision or a file, not a command:

  - Branch protection and required checks on main.
  - A rule that only maintainers may create v* and */v* tags, if only they
    should cut releases. The tag ruleset "release tags are immutable" already
    refuses an update or a deletion of one, and release immutability (Settings,
    General, Releases) is already on, so a published release's files and the
    tag it names cannot be changed afterwards.
  - A secret on every webhook, which Scorecard's Webhooks check reads and
    only an administrator can see.
  - The OpenSSF best-practices (CII) badge, which is an application.
  - GitHub Pages, once the documentation site is published.
  - The social preview image (docs/assets/social-preview.png), uploaded by hand.
  - Making the repository public, which enables CodeQL, dependency review,
    secret scanning and Scorecard, with the settings that have to change
    before and after it.
NOTE
