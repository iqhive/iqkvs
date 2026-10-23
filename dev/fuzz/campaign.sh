#!/usr/bin/env bash
# Runs a campaign like the fuzz-campaign workflow's locally and records it in
# the ledger.
#
#     dev/fuzz/campaign.sh <hours> [target-regexp]
#     dev/fuzz/campaign.sh -each <minutes> [target-regexp]
#
# The minutes in dev/fuzz/targets.txt are shares rather than absolutes: they say
# how a campaign's time is divided between the targets, and the hours asked for
# here say how much time there is. The workflow asks for an hour and a
# developer asks for twenty minutes, and both divide it the same way, so
# the short run explores in the same proportions as the long one.
#
# -each gives every target the regexp selects the same whole number of minutes
# instead, whatever its share: the uninterrupted hour per critical target a
# release candidate asks for is -each 60 and a regexp naming them. It is what
# the fuzz-campaign workflow's minutes input runs. A target the regexp does not
# select is recorded as skipped, in either form.
#
# The cumulative total matters: the pre-v1 exit criterion is an amount of
# fuzzing, so it is recorded as it accrues rather than estimated afterwards.
#
# Environment: FUZZ_WORKERS, FUZZ_NOTE, FUZZ_MACHINE and FUZZ_LEDGER as in
# dev/fuzz/smoke.sh, and:
#   FUZZ_WORKER_OUTPUT
#                  as in dev/fuzz/smoke.sh: where what each fuzz worker writes
#                  to its standard error is kept.
#   FUZZ_SAVE      a directory to save the run in rather than recording it in
#                  the ledger, for a runner that cannot commit what it writes.
#                  dev/fuzz/cmd/fuzzledger's documentation says how the saved
#                  run is recorded afterwards, which the fuzz-campaign workflow
#                  also prints.
# There is no FUZZ_BUDGET here: the hours argument is the budget, and a campaign
# always records or saves, because a campaign nobody wrote down did not happen.
set -euo pipefail

usage="usage: campaign.sh <hours> [target-regexp] | campaign.sh -each <minutes> [target-regexp]"
each=""
hours=""
if [ "${1:-}" = "-each" ]; then
  each="${2:?$usage}"
  if ! [[ "$each" =~ ^[0-9]+$ ]] || [ "$((10#$each))" -lt 1 ]; then
    echo "campaign.sh: -each takes a whole number of minutes above zero, not \"$each\"" >&2
    exit 2
  fi
  each=$((10#$each))
  select="${3:-}"
else
  hours="${1:?$usage}"
  select="${2:-}"
fi
workers="${FUZZ_WORKERS:-8}"
note="${FUZZ_NOTE:-}"
machine="${FUZZ_MACHINE:-}"
ledger="${FUZZ_LEDGER:-}"
case "$ledger" in ''|/*) ;; *) ledger="$PWD/$ledger" ;; esac
save="${FUZZ_SAVE:-}"
case "$save" in ''|/*) ;; *) save="$PWD/$save" ;; esac
case "${FUZZ_WORKER_OUTPUT:-}" in ''|/*) ;; *) FUZZ_WORKER_OUTPUT="$PWD/$FUZZ_WORKER_OUTPUT" ;; esac

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$root"

# This run, and every fuzz worker it starts, keeps to IQKVS_MAXPROCS
# processors, 16 unless explicitly configured otherwise.
bash dev/tools/cpucap/cpucap.sh --pid $$ > /dev/null
[ -n "$ledger" ] || ledger="dev/fuzz/ledger.json"

# A list with no target in it is a list that was emptied or could not be read,
# and a campaign of nothing is not a clean campaign.
targets="dev/fuzz/targets.txt"
if ! grep -qvE '^\s*(#|$)' "$targets"; then
  echo "campaign.sh: $targets lists no fuzz target, so there is nothing to run" >&2
  exit 1
fi

# shellcheck source=/dev/null
. "$root/dev/fuzz/lib.sh"

# The share each target gets. A target whose share rounds below five seconds is
# given five, so that a small share has some chance of getting past the
# warm-up. It is only a chance: the share is a -test.fuzztime, which Go counts
# from before the seed corpus and the cache are replayed, and a target whose
# cache takes longer than its share to replay never mutates an input. fuzz_one
# records such a target as unfuzzed, charges nothing for it and does not count
# it as clean, whatever its share.
share=$(awk -v hours="${hours:-0}" '
  /^[[:space:]]*(#|$)/ { next }
  { total += $3 }
  END {
    if (total == 0) { print 0; exit }
    printf "%.6f", (hours * 3600) / (total * 60)
  }' "$targets")
if [ -z "$each" ] && [ "$share" = "0" ]; then
  echo "the target list gives every target zero minutes; nothing to run"
  exit 1
fi

results="$(mktemp)"
trap 'rm -f "$results"' EXIT
fuzz_worker_output

count=0
status=0
started=$(date +%s)

while read -r pkg target minutes flags; do
  case "$pkg" in ''|\#*) continue ;; esac
  count=$((count + 1))

  # The module the package belongs to and its path within it. The package is
  # built from them, and the import path it is recorded under is read from
  # them, whether it runs or is skipped.
  IFS=$'\t' read -r moddir pkgpath <<< "$(fuzz_module "$pkg")"

  if [ -n "$select" ] && ! printf '%s' "$target" | grep -Eq "$select"; then
    fuzz_skip "$moddir" "$pkgpath" "$target" "the target regexp did not select it" "$results"
    continue
  fi

  if [ -n "$each" ]; then
    seconds=$((each * 60))
  else
    seconds=$(awk -v m="$minutes" -v s="$share" 'BEGIN { v = m * 60 * s; if (v < 5) v = 5; printf "%d", v }')
  fi

  # The race detector is reserved for the concurrent targets, where a data race
  # is the defect being hunted rather than an incidental one. It is much slower,
  # so the share buys fewer executions and that is the trade the list is making.
  raceflag="$(fuzz_race "$flags")"

  echo "==> $pkgpath $target (${seconds}s, $workers processors${raceflag:+, race})"
  if fuzz_one "$moddir" "$pkgpath" "$target" "${seconds}s" "$workers" "$raceflag" "$results"; then
    :
  else
    status=1
  fi
done < "$targets"

elapsed=$(( $(date +%s) - started ))
fuzz_summary "$results" "$elapsed"
fuzz_worker_output_kept

# A run that is saved is checked as one that is recorded is, and is refused
# for the same reasons.
if [ -n "$save" ]; then
  destination=(-save "$save")
else
  destination=(-ledger "$ledger")
fi
go run ./dev/fuzz/cmd/fuzzledger \
  "${destination[@]}" \
  -results "$results" \
  -kind campaign \
  -machine "$machine" \
  -note "$note" \
  -wall-seconds "$elapsed" \
  -targets-total "$count"
if [ -n "$save" ]; then
  echo "saved in $save; record it with: go run ./dev/fuzz/cmd/fuzzledger -from <that directory>"
else
  echo "recorded in $ledger"
fi

exit "$status"
