#!/usr/bin/env bash
# Runs every fuzz target briefly. Used on pull requests, where the point is to
# catch a target that no longer builds or that fails on its own seed corpus,
# not to find new defects.
#
#     dev/fuzz/smoke.sh [duration] [target-regexp]
#
# The duration is the most any one target gets. The regexp, when given, selects
# targets by name, so that a change to one package can be smoked without running
# the rest.
#
# The total is capped as well as the share, because the number of targets grows
# and the pull request check it runs in does not: the seam's differential
# targets took the repository to fifty-two, and twenty seconds each of those is
# longer than the whole twenty-minute job is allowed to take. So the duration
# asked for is a ceiling and the budget is divided between whatever targets are
# found, which keeps a smoke a smoke however many there are.
#
# Environment:
#   FUZZ_BUDGET    total seconds of fuzzing for the whole run (default 600, and
#                  0 means no cap). The check this runs in allows twenty
#                  minutes, and the rest of that is checkout and build.
#   FUZZ_WORKERS   the most processors a target fuzzes on at once (default
#                  8), which is how many worker processes it runs: one a
#                  processor, or fewer, on fewer processors, for a target
#                  dev/fuzz/targets.txt gives more than one processor a worker. This machine is shared,
#                  and a fuzzer left at GOMAXPROCS takes every core on it. The
#                  workers and their processors are recorded per target rather
#                  than assumed, because the ledger charges each worker for
#                  each of its processors.
#   FUZZ_RECORD    set to 1 to append the run to the ledger.
#   FUZZ_LEDGER    the ledger to record in (default dev/fuzz/ledger.json), so
#                  that a trial of the runner can be recorded in a copy.
#   FUZZ_NOTE      what to write in the ledger's note for this run.
#   FUZZ_MACHINE   the machine name to record.
#   FUZZ_WORKER_OUTPUT
#                  a directory to keep what each fuzz worker writes to its
#                  standard error in, as <import path>/<target>/worker-<pid>.stderr,
#                  which Go's fuzzing coordinator throws away: a worker that
#                  dies of a panic in a goroutine leaves its last words there
#                  and nowhere else. Only what is not empty is kept, and it is
#                  printed as well. Without it, a temporary directory that is
#                  removed if nothing was said.
set -euo pipefail

duration="${1:-20s}"
select="${2:-}"
workers="${FUZZ_WORKERS:-8}"
budget="${FUZZ_BUDGET:-600}"
record="${FUZZ_RECORD:-0}"
note="${FUZZ_NOTE:-}"
machine="${FUZZ_MACHINE:-}"
ledger="${FUZZ_LEDGER:-}"
case "$ledger" in ''|/*) ;; *) ledger="$PWD/$ledger" ;; esac
case "${FUZZ_WORKER_OUTPUT:-}" in ''|/*) ;; *) FUZZ_WORKER_OUTPUT="$PWD/$FUZZ_WORKER_OUTPUT" ;; esac

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$root"

# This run, and every fuzz worker it starts, keeps to IQKVS_MAXPROCS
# processors, 16 unless explicitly configured otherwise.
bash dev/tools/cpucap/cpucap.sh --pid $$ > /dev/null
[ -n "$ledger" ] || ledger="dev/fuzz/ledger.json"

# shellcheck source=/dev/null
. "$root/dev/fuzz/lib.sh"

results="$(mktemp)"
targets="$(mktemp)"
errors="$(mktemp)"
trap 'rm -f "$results" "$targets" "$errors"' EXIT

# Found first and run second, because the share each target gets cannot be
# worked out until it is known how many there are.
#
# Every go command here that fails has its errors shown, and a listing that
# failed fails the run before anything is fuzzed: the targets it found are then
# not the targets there are, and a smoke of some of them passing says nothing
# about the rest. So does finding no target at all, and so does a target
# regexp that selects none of those found. This step once threw go's errors
# away and passed on finding nothing. On a pull request that raised the
# development module's go directive above the one go.work declares, every go
# command in the workspace refused to start, the listing found no package in
# any module, and the run printed "no fuzz targets matched" and passed a
# quarter of a second in, having fuzzed nothing, while every other check on the
# same pull request failed. A package whose tests did not compile was skipped
# the same way, which is the one failure this run exists to catch.
#
# The modules are found as the Makefile finds them, with sed rather than find's
# -printf, which is GNU's alone: under the BSD find on macOS the list came out
# empty and this reported no targets.
echo "==> finding the fuzz targets"
found_total=0
unlisted=0
while read -r moddir; do
  case "$moddir" in ./dev/consumer/*) continue ;; esac
  if ! pkgs="$(cd "$moddir" && go list ./... 2> "$errors")"; then
    echo "==> $moddir: go list ./... failed, so the fuzz targets in this module cannot be found:" >&2
    cat "$errors" >&2
    unlisted=$((unlisted + 1))
    continue
  fi
  while read -r pkg; do
    [ -z "$pkg" ] && continue
    # go test prints a package that did not build, or whose test binary
    # failed, on its standard output as well as its error, so both are shown.
    if ! listing="$(cd "$moddir" && go test -list 'Fuzz.*' "$pkg" 2> "$errors" < /dev/null)"; then
      echo "==> $pkg: go test -list failed, so its fuzz targets cannot be found:" >&2
      cat "$errors" >&2
      printf '%s\n' "$listing" >&2
      unlisted=$((unlisted + 1))
      continue
    fi
    found="$(printf '%s\n' "$listing" | grep '^Fuzz' || true)"
    [ -z "$found" ] && continue
    while read -r target; do
      [ -z "$target" ] && continue
      found_total=$((found_total + 1))
      if [ -n "$select" ] && ! printf '%s' "$target" | grep -Eq "$select"; then
        continue
      fi
      printf '%s\t%s\t%s\n' "$moddir" "$pkg" "$target" >> "$targets"
    done <<< "$found"
  done <<< "$pkgs"
done < <(find . -name go.mod -not -path './.git/*' | sed 's|/go.mod$||' | sort)

if [ "$unlisted" -gt 0 ]; then
  echo "fuzz: $unlisted listing(s) above failed, so the targets found are not all the targets there are; nothing was fuzzed" >&2
  exit 1
fi
count=$(wc -l < "$targets")
if [ "$count" -eq 0 ]; then
  if [ "$found_total" -eq 0 ]; then
    echo "fuzz: no fuzz target was found in any module, so there is nothing to smoke; a repository with fifty targets that finds none is a runner that cannot see them" >&2
  else
    echo "fuzz: $found_total fuzz targets were found and the regexp \"$select\" selects none of them" >&2
  fi
  exit 1
fi

each=$(fuzz_share "$duration" "$budget" "$count")
echo "==> $count of the $found_total targets found, ${each}s each, $workers processors"

fuzz_worker_output

status=0
started=$(date +%s)
while IFS=$'\t' read -r moddir pkg target; do
  echo "==> $pkg $target (${each}s)"
  if ! fuzz_one "$moddir" "$pkg" "$target" "${each}s" "$workers" "" "$results"; then
    status=1
  fi
done < "$targets"
elapsed=$(( $(date +%s) - started ))

fuzz_summary "$results" "$elapsed"
fuzz_worker_output_kept

if [ "$record" = "1" ]; then
  go run ./dev/fuzz/cmd/fuzzledger \
    -ledger "$ledger" \
    -results "$results" \
    -kind smoke \
    -machine "$machine" \
    -note "$note" \
    -wall-seconds "$elapsed" \
    -targets-total "$count"
  echo "recorded in $ledger"
fi

exit "$status"
