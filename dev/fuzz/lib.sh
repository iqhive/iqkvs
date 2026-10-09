# Shared by dev/fuzz/smoke.sh and dev/fuzz/campaign.sh.
#
# It is a separate file because the two runners have to agree exactly on how a
# target is run and on what is written down about it: a smoke run and a campaign
# that recorded their results differently would give a ledger whose totals could
# not be added together.

# The directory this file is in, which is where the target list is. fuzz_plan
# reads a target's processors from the list whichever runner sourced this.
fuzz_libdir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"

# fuzz_one runs one target and appends one line to the results file.
#
# The line is written whatever the outcome, because a target that failed is a
# target that ran. The crasher count is taken by counting the corpus directory
# before and after rather than by parsing the output, so that an entry a run
# produced is traced back to the run that produced it by name.
#
# The seconds recorded are the seconds the fuzzing coordinator's own clock
# shows the target mutating inputs: see fuzz_mutating. The ledger charges them
# once for every processor of every worker, because each worker is a process
# running for that long on the processors it was given: eight workers of one
# processor mutating for an hour are eight CPU-hours. Building the binary,
# replaying the seed corpus and the cache, and stopping are not charged, and
# neither is starting the workers, except that a worker still starting when
# the coordinator's clock shows the mutation begun is charged from there: the
# coordinator does not say when each worker started. Timing `go test -fuzz` as
# a whole once counted the compile as fuzzing, once per worker, and timing the
# binary counted the warm-up: a target whose share ran out while it was still
# replaying its cache was charged in full and listed as clean although it
# never mutated an input.
#
# The processors argument is how many processors the target may take between
# its workers, and fuzz_plan divides them.
#
#     fuzz_one <moddir> <package> <target> <duration> <processors> <extra-flags> <results>
fuzz_one() {
  local moddir="$1" pkg="$2" target="$3" duration="$4" budget="$5" extra="$6" results="$7"
  local info importpath dir bindir status plan workers procs

  # One listing gives the directory the binary runs in and the import path the
  # fuzzing cache is kept under. A package that cannot be listed cannot be
  # built either, and is recorded as failed under the import path its module
  # gives it: see fuzz_importpath.
  info="$(fuzz_package "$moddir" "$pkg")" || info=""
  importpath="${info%%$'\t'*}"
  dir="${info#*$'\t'}"
  if [ -z "$info" ] || [ -z "$importpath" ] || [ -z "$dir" ] || [ "$dir" = "$info" ]; then
    importpath="$(fuzz_importpath "$moddir" "$pkg")"
    echo "==> $importpath $target: the package could not be listed, so it was not run"
    printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$target" "$importpath" 0 0 failed 0 0 >> "$results"
    return 1
  fi

  plan="$(fuzz_plan "$dir" "$target" "$budget")"
  workers="${plan% *}"
  procs="${plan#* }"
  if [ "$procs" -gt 1 ]; then
    echo "    $target takes $procs processors a worker, so it runs $workers workers on $(( workers * procs )) of the $budget processors"
  fi
  bindir="$(mktemp -d)"

  # shellcheck disable=SC2086 # extra is a flag list and is meant to split.
  # -fuzz at build time is what instruments the binary for coverage guidance;
  # built without it, the target fuzzes blind and says so.
  if ! (cd "$moddir" && go test -c -o "$bindir/fuzz.test" -fuzz "^${target}\$" $extra "$pkg" < /dev/null); then
    rm -rf "$bindir"
    printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$target" "$importpath" 0 "$workers" failed 0 "$procs" >> "$results"
    return 1
  fi

  status=0
  fuzz_run "$bindir/fuzz.test" "$dir" "$importpath" "$target" "$duration" "$workers" "$procs" "$results" || status=1
  rm -rf "$bindir"
  return "$status"
}

# fuzz_run runs a built fuzz binary for one target and appends the target's
# line to the results file. It is the part of fuzz_one after the build, kept
# apart so that what a run records can be tested against a stand-in binary.
#
# The package is recorded by import path, as it is on every line this file
# writes: see fuzz_importpath.
#
#     fuzz_run <binary> <package-dir> <import-path> <target> <duration> <workers> <processors> <results>
fuzz_run() {
  local bin="$1" dir="$2" importpath="$3" target="$4" duration="$5" workers="$6" procs="$7" results="$8"
  local crashdir cachedir before after crashers log rc began mutating missing status
  local said ownsaid=0 workerdir wrapper

  crashdir="$dir/testdata/fuzz/$target"
  if ! cachedir="$(fuzz_cachedir "$importpath")"; then
    echo "==> $importpath $target: the go command named no build cache, so there is no fuzzing cache to run with"
    printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$target" "$importpath" 0 "$workers" failed 0 "$procs" >> "$results"
    return 1
  fi

  # What the workers say. Go's fuzzing coordinator starts every worker as
  # os.Args[0] -test.fuzzworker with no standard error (internal/fuzz: the
  # binPath in fuzz.go and the exec.Command in worker.go), so a worker that
  # panics in a goroutine of its own, dies of a fatal error, or has a race
  # report printed dies without a word: the coordinator says only "fuzzing
  # process hung or terminated unexpectedly: exit status 2", and the input it
  # writes may not reproduce what killed the worker. Two of FuzzEnvelope's
  # workers died so on 2026-09-16 and nothing said why. So the binary is
  # started under the name of a wrapper, which the coordinator then starts its
  # workers through, and the wrapper starts the binary with the worker's
  # standard error appended to a file of its own under FUZZ_WORKER_OUTPUT. The
  # coordinator is the binary itself and writes to the log as before. See
  # fuzz_wrapper and fuzz_workers_said.
  said="${FUZZ_WORKER_OUTPUT:-}"
  if [ -z "$said" ]; then
    said="$(mktemp -d)"
    ownsaid=1
  fi
  workerdir="$said/$importpath/$target"
  mkdir -p "$workerdir"
  wrapper="$(fuzz_wrapper "$bin" "$workerdir")"

  before=$(find "$crashdir" -maxdepth 1 -type f 2>/dev/null | wc -l)

  # The binary runs in the package's directory, as go test runs it, so that the
  # seed corpus is read from testdata and a crasher is written there, and with
  # the fuzzing cache go test itself uses, so that what one night learned the
  # next night starts from, and a developer's `go test -fuzz` starts from it
  # too.
  #
  # The output is shown as it arrives and kept, because the seconds charged are
  # read from it.
  #
  # GOMAXPROCS is the processors each worker is given, because the workers are
  # processes of their own and each inherits it: set to the worker count,
  # sixteen workers could each spread over sixteen threads, took well over
  # sixteen processors between them and were charged as sixteen. It is one for
  # every target but the few fuzz_plan gives more, and the ledger charges each
  # worker for each processor it was given. The coordinator inherits it too; it
  # only hands out inputs and is not charged.
  log="$(mktemp)"
  rc=0
  {
    (cd "$dir" && export GOMAXPROCS="$procs" && exec -a "$wrapper" "$bin" \
        -test.run "^${target}\$" -test.fuzz "^${target}\$" \
        -test.fuzztime "$duration" -test.parallel "$workers" \
        -test.fuzzcachedir "$cachedir" < /dev/null) 2>&1 | tee "$log"
    rc="${PIPESTATUS[0]}"
  } || true
  rm -f "$wrapper"
  fuzz_workers_said "$said" "$workerdir" "$importpath" "$target"
  if [ "$ownsaid" = 1 ]; then
    rmdir "$said" 2>/dev/null || true
  fi
  read -r began mutating <<< "$(fuzz_mutating "$log" "$(fuzz_seconds "$duration")")"
  began="${began:-0}"
  mutating="${mutating:-0}"
  missing=0
  grep -q '^testing: warning: no fuzz tests to fuzz' "$log" && missing=1
  rm -f "$log"

  # A run that failed is recorded as failed, with whatever mutating it did
  # before it failed. One that passed without a whole second of mutation is
  # unfuzzed rather than clean, which is what a share shorter than the warm-up
  # gives: -test.fuzztime counts from before the seed corpus and the cache are
  # replayed, so a large cache can use all of it. A target with nothing to
  # replay gets there too if its share ends before its workers count an
  # execution.
  #
  # A binary asked to fuzz a name it does not have says so and exits cleanly,
  # which is a line in targets.txt that a rename left behind. That is a failure
  # of the list, and is recorded as one rather than as a target that ran.
  if [ "$rc" -ne 0 ]; then
    status=failed
  elif [ "$missing" -eq 1 ]; then
    status=failed
    echo "==> $importpath has no fuzz target called $target, so there was nothing to fuzz"
  elif [ "$began" -eq 0 ]; then
    status=unfuzzed
    echo "==> $target never started fuzzing by the coordinator's clock: its $duration ran out during the warm-up or before its workers counted an execution, so nothing is charged and it is not counted as clean"
  elif [ "$mutating" -eq 0 ]; then
    status=unfuzzed
    echo "==> $target fuzzed for less than a second of its $duration by the coordinator's clock, so nothing is charged and it is not counted as clean"
  else
    status=ok
  fi

  after=$(find "$crashdir" -maxdepth 1 -type f 2>/dev/null | wc -l)
  crashers=$(( after - before ))
  [ "$crashers" -lt 0 ] && crashers=0

  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\n' \
    "$target" "$importpath" "$mutating" "$workers" "$status" "$crashers" "$procs" >> "$results"

  [ "$status" != failed ]
}

# fuzz_wrapper writes the script a fuzz binary is started under the name of,
# next to the binary, and prints its path. Started as a worker, which is with
# -test.fuzzworker first, it runs the binary with the worker's standard error
# appended to worker-<pid>.stderr in the directory given, the pid being the
# worker's own, since the script execs the binary; started any other way it
# runs the binary as it is.
#
#     fuzz_wrapper <binary> <directory>
fuzz_wrapper() {
  local bin="$1" workerdir="$2" wrapper
  case "$bin" in /*) ;; *) bin="$PWD/$bin" ;; esac
  wrapper="$bin.worker"
  {
    echo '#!/usr/bin/env bash'
    echo '# Starts a fuzz worker with its standard error kept; see fuzz_run in dev/fuzz/lib.sh.'
    printf 'if [ "${1:-}" = -test.fuzzworker ]; then\n'
    printf '  exec %q "$@" 2>> %q/worker-$$.stderr\n' "$bin" "$workerdir"
    printf 'fi\n'
    printf 'exec %q "$@"\n' "$bin"
  } > "$wrapper"
  chmod 700 "$wrapper"
  printf '%s\n' "$wrapper"
}

# fuzz_workers_said prints what a target's workers wrote to their standard
# error and keeps it, and removes what they did not write: the empty file a
# worker that said nothing leaves, and the directories that are then empty,
# up to the one FUZZ_WORKER_OUTPUT names. A worker that says anything is
# shown whether or not the target failed, because nothing else will show it.
#
#     fuzz_workers_said <output-root> <target-directory> <import-path> <target>
fuzz_workers_said() {
  local root="$1" workerdir="$2" importpath="$3" target="$4" f n d
  for f in "$workerdir"/worker-*.stderr; do
    [ -f "$f" ] || continue
    if [ ! -s "$f" ]; then
      rm -f "$f"
      continue
    fi
    n=$(wc -l < "$f")
    echo "==> $importpath $target: a fuzz worker wrote this to its standard error, which Go's fuzzing coordinator throws away; it is kept in $f"
    head -n 200 "$f" | sed 's/^/    /'
    if [ "$n" -gt 200 ]; then
      echo "    ... and $((n - 200)) more lines in $f"
    fi
  done
  d="$workerdir"
  while [ "$d" != "$root" ] && [ "${d#"$root"/}" != "$d" ] && rmdir "$d" 2>/dev/null; do
    d="$(dirname "$d")"
  done
}

# fuzz_worker_output makes FUZZ_WORKER_OUTPUT name a directory and exports
# it: the one the runner was given, taken from the directory the runner was
# started in when it is relative, or a new temporary one. The runners call it
# before they change directory, and fuzz_worker_output_kept when they finish.
fuzz_worker_output() {
  fuzz_worker_output_temporary=0
  case "${FUZZ_WORKER_OUTPUT:-}" in
    '') FUZZ_WORKER_OUTPUT="$(mktemp -d)"; fuzz_worker_output_temporary=1 ;;
    /*) ;;
    *) FUZZ_WORKER_OUTPUT="$PWD/$FUZZ_WORKER_OUTPUT" ;;
  esac
  mkdir -p "$FUZZ_WORKER_OUTPUT"
  export FUZZ_WORKER_OUTPUT
}

# fuzz_worker_output_kept says where what the workers said was kept, or
# removes the temporary directory fuzz_worker_output made when they said
# nothing.
fuzz_worker_output_kept() {
  if [ -n "$(find "$FUZZ_WORKER_OUTPUT" -type f 2>/dev/null | head -n 1)" ]; then
    echo "what fuzz workers wrote to their standard error is kept in $FUZZ_WORKER_OUTPUT"
  elif [ "${fuzz_worker_output_temporary:-0}" = 1 ]; then
    rm -rf "$FUZZ_WORKER_OUTPUT"
  fi
}

# fuzz_mutating reads what a fuzz binary printed and prints whether it began
# mutating inputs and for how many whole seconds, as "<began> <seconds>".
#
# The seconds are the fuzzing coordinator's own. It prints its elapsed time
# when it starts, every three seconds, and once more when it stops. When it
# has a corpus to replay it says "now fuzzing" on the line that ends the
# warm-up, and the mutation begins there. A target with no seeds and nothing
# cached has no warm-up and no such line: the coordinator's first line already
# counts executions, and is printed while its workers are still starting. The
# mutation is taken to begin at the first line that counts one, because
# nothing says how much of the time before it went on starting the workers,
# and that charges up to three seconds less rather than the start of the first
# worker to execute.
#
# Either way every worker is charged from where the mutation begins, and a
# worker still starting there is charged from there too. The coordinator hands
# the warm-up to whichever workers are running, so the warm-up can end, and the
# first execution be counted, while another worker is still starting, and
# nothing it prints says when each worker started.
#
# The mutation runs to the last line, or to the deadline if the last came
# after it, because stopping the workers is not fuzzing. It stops early when
# the coordinator starts minimizing a failure: that is one worker shrinking one
# input while the rest are handed nothing, so the mutation is taken to end at
# the last line before it, which charges up to three seconds less rather than
# any idle time. A failure found in the first seconds of mutation is therefore
# charged nothing. The coordinator counts in whole seconds, and so does this.
#
#     fuzz_mutating <log> <duration-in-seconds>
fuzz_mutating() {
  awk -v limit="$2" '
    # A Go duration, as the coordinator prints it: 7s, 1m3s, 2h0m1s.
    function seconds(d,   i, c, num, total) {
      total = 0
      num = ""
      for (i = 1; i <= length(d); i++) {
        c = substr(d, i, 1)
        if (c ~ /[0-9.]/) num = num c
        else if (c == "h") { total += num * 3600; num = "" }
        else if (c == "m") { total += num * 60; num = "" }
        else if (c == "s") { total += num; num = "" }
      }
      return total
    }
    /^fuzz: minimizing / { stopped = 1 }
    /^fuzz: elapsed: / && !stopped {
      at = seconds($3)
      if (!began && index($0, "now fuzzing") > 0) { began = 1; from = at }
      # Only a line after the warm-up counts executions, so with no warm-up
      # the first that counts more than none is where the mutation shows.
      if (!began && $4 == "execs:" && $5 + 0 > 0) { began = 1; from = at }
      last = at
    }
    END {
      if (!began) { print "0 0"; exit }
      to = last
      if (limit > 0 && to > limit) to = limit
      n = to - from
      if (n < 0) n = 0
      printf "1 %d\n", n
    }' "$1"
}

# fuzz_plan prints how a target's processors are divided: how many workers it
# runs and how many processors each is given, as "<workers> <processors>".
#
# A worker is given one processor unless the target's line in targets.txt says
# procs=N, which a target asks for when its program runs goroutines against
# each other: at one processor FuzzEngineBatchMeetsSweep's batch, sweep and
# reader ran one after another, which kept that target from the interleaving it
# exists to reach. Such a target runs fewer workers, so that between them they
# take no more processors than the runner was allowed, and it is never given
# more processors a worker than that either.
#
#     fuzz_plan <package-dir> <target> <processors>
fuzz_plan() {
  local dir="$1" target="$2" budget="$3" procs
  [ "$budget" -ge 1 ] 2>/dev/null || budget=1
  procs="$(fuzz_procs "$dir" "$target")"
  [ "$procs" -gt "$budget" ] && procs="$budget"
  echo "$(( budget / procs )) $procs"
}

# fuzz_race prints -race when the flags of a targets.txt line include race,
# and nothing otherwise. The flags are taken word by word, as awk in fuzz_procs
# and the tests in targets_test.go split them, so a tab between two flags
# separates them as a space does; and a word is never taken as a file pattern.
#
#     fuzz_race <flags>
fuzz_race() {
  local words flag
  read -ra words <<< "$1"
  for flag in ${words[@]+"${words[@]}"}; do
    if [ "$flag" = race ]; then
      echo "-race"
      return 0
    fi
  done
}

# fuzz_procs prints the processors targets.txt gives each of a target's
# workers, which is one unless its line says otherwise. The target is found by
# its package's directory and its name, because a name alone is not a target:
# three packages have a FuzzTableMatchesAMap.
#
#     fuzz_procs <package-dir> <target>
fuzz_procs() {
  local dir="$1" target="$2" root rel
  root="$(cd "$fuzz_libdir/../.." && pwd -P)"
  rel="$(cd "$dir" 2>/dev/null && pwd -P)" || rel=""
  case "$rel" in
    "$root") rel="." ;;
    "$root"/*) rel="${rel#"$root"/}" ;;
    *) echo 1; return ;;
  esac
  awk -v pkg="$rel" -v target="$target" '
    /^[[:space:]]*(#|$)/ { next }
    {
      p = $1
      sub(/^\.\//, "", p)
      if (p != pkg || $2 != target) next
      for (i = 4; i <= NF; i++)
        if ($i ~ /^procs=[0-9]+$/) n = substr($i, 7) + 0
    }
    END { print (n >= 1 ? n : 1) }' "$fuzz_libdir/targets.txt"
}

# fuzz_package prints a package's import path and its directory, separated by a
# tab, as the go command sees them from the package's module. When the go
# command cannot list the package, what it said goes to the standard error, so
# that the line saying the package was not run follows the reason.
#
#     fuzz_package <moddir> <package>
fuzz_package() {
  (cd "$1" && go list -f '{{.ImportPath}}{{"\t"}}{{.Dir}}' "$2")
}

# fuzz_module prints the module a package named in targets.txt belongs to and
# the package's path within that module, separated by a tab: the module's
# directory, then "." or "./<dir>". It is run from the repository's root, as
# the campaign is.
#
# The module is found by walking up to the nearest go.mod rather than by a
# rule per module. The repository has more than thirty modules and gains them
# occasionally, and a list of special cases here is a list somebody has to
# remember to add to on the day they add a target in a new one, which is the
# day they will not.
#
#     fuzz_module <package>
fuzz_module() {
  local pkg="$1" moddir="." pkgpath="$1" rel d sub
  rel="${pkg#./}"
  [ "$rel" = "." ] && rel=""
  d="$rel"
  while [ -n "$d" ] && [ "$d" != "." ]; do
    if [ -f "$d/go.mod" ]; then
      moddir="./$d"
      sub="${rel#"$d"}"
      sub="${sub#/}"
      if [ -z "$sub" ]; then pkgpath="."; else pkgpath="./$sub"; fi
      break
    fi
    d="$(dirname "$d")"
  done
  printf '%s\t%s\n' "$moddir" "$pkgpath"
}

# fuzz_importpath prints the import path the go command gives a package, from
# the package's module and its path within the module, "." or "./<dir>", as
# the campaign names it: the module's path, read from its go.mod, followed by
# the directory. It reads go.mod rather than asking the go command, so that it
# names a package the go command cannot list, one whose directory is gone
# included. A name that is not a path within the module is taken to be an
# import path already, as the smoke run's names are, and is printed as it is.
# So is a path within a module whose go.mod cannot be read or names no module,
# which the go command could not use either.
#
# Every line this file writes names its package by import path, whichever
# runner called: the one the go command lists, for a package it can list, and
# this one for a package it cannot and for a target that was skipped. The
# campaign names a package relative to its module, so both Redis drivers'
# packages are ".", and the ledger counted their two FuzzDSN targets, named
# so, as one, and their two FuzzConfigRendering targets as one.
#
#     fuzz_importpath <moddir> <package>
fuzz_importpath() {
  local moddir="$1" pkg="$2" mod
  case "$pkg" in
    .|./*) ;;
    *) printf '%s\n' "$pkg"; return ;;
  esac
  mod="$(awk '$1 == "module" { p = $2; gsub(/["`\r]/, "", p); print p; exit }' "$moddir/go.mod" 2>/dev/null)" || mod=""
  if [ -z "$mod" ]; then
    printf '%s\n' "$pkg"
    return
  fi
  pkg="${pkg#.}"
  printf '%s%s\n' "$mod" "$pkg"
}

# fuzz_cachedir prints the fuzzing cache for a package's targets, which is the
# one `go test -fuzz` uses.
#
# The go command hands the test binary GOCACHE/fuzz/<import path>, and the
# testing package adds the target's name to whatever it is given. Handing the
# binary GOCACHE/fuzz, as this once did, gave every target GOCACHE/fuzz/<name>.
# That is a cache go test never reads, so a run started from nothing a
# developer's go test -fuzz had learned, only from what earlier runs of these
# two runners had kept there, and taught go test nothing. It is also one
# directory shared by every target of that name. Where their arguments agree
# the targets read each other's inputs: the delta and swiss tables'
# FuzzTableMatchesAMap, the two Redis drivers' FuzzDSN and FuzzConfigRendering,
# and kvtest's and the goredis driver's FuzzErrorMapping. The clht table's
# FuzzTableMatchesAMap, and the driver skeleton's FuzzConfig, which the smoke
# run shared with driverutil's, take other arguments, and the fuzzing engine
# skips an input that does not fit.
#
#     fuzz_cachedir <import-path>
fuzz_cachedir() {
  local cache
  cache="$(go env GOCACHE 2>/dev/null)" || return 1
  [ -n "$cache" ] && [ -n "$1" ] || return 1
  printf '%s/fuzz/%s\n' "$cache" "$1"
}

# fuzz_skip records a target the runner chose not to run.
#
# It is recorded rather than left out, because the ledger's promise is that a
# target it does not show as clean was not proved clean, and a target silently
# omitted looks exactly like a target that was never in the list. The package
# is recorded by import path, as it would have been had the target run.
#
#     fuzz_skip <moddir> <package> <target> <reason> <results>
fuzz_skip() {
  local moddir="$1" pkg="$2" target="$3" reason="$4" results="$5" importpath
  importpath="$(fuzz_importpath "$moddir" "$pkg")"
  echo "==> $importpath $target skipped: $reason"
  printf '%s\t%s\t0\t0\tskipped\t0\t0\n' "$target" "$importpath" >> "$results"
}

# fuzz_summary prints what ran, what failed and what it cost.
fuzz_summary() {
  local results="$1" elapsed="$2"
  local ok failed skipped unfuzzed crashers cpuhours
  ok=$(awk -F'\t' '$5=="ok"' "$results" | wc -l)
  failed=$(awk -F'\t' '$5=="failed"' "$results" | wc -l)
  skipped=$(awk -F'\t' '$5=="skipped"' "$results" | wc -l)
  unfuzzed=$(awk -F'\t' '$5=="unfuzzed"' "$results" | wc -l)
  crashers=$(awk -F'\t' '{n+=$6} END{print n+0}' "$results")
  cpuhours=$(awk -F'\t' '{n+=$3*$4*$7} END{printf "%.4f", n/3600}' "$results")

  echo
  echo "fuzz: $ok clean, $failed failed, $skipped skipped, $unfuzzed never fuzzed, in ${elapsed}s wall (${cpuhours} CPU-hours of mutation)"
  if [ "$failed" -gt 0 ]; then
    echo "failed:"
    awk -F'\t' '$5=="failed" {printf "  %s  %s\n", $1, $2}' "$results"
  fi
  if [ "$unfuzzed" -gt 0 ]; then
    echo "never fuzzed, because the share ran out before a whole second of mutation:"
    awk -F'\t' '$5=="unfuzzed" {printf "  %s  %s\n", $1, $2}' "$results"
  fi
  if [ "$crashers" -gt 0 ]; then
    echo "$crashers new corpus entries were written; each one reproduces what it found"
  fi
}

# fuzz_share works out how long one target gets, in seconds.
#
# The duration asked for is a ceiling rather than the answer, so that a run does
# not get longer every time somebody adds a target. A share is never below one
# second, because the fuzz binary refuses a -test.fuzztime of zero as an
# invalid duration and exits before fuzzing anything, and the target would be
# recorded as failed.
fuzz_share() {
  local duration="$1" budget="$2" count="$3" want each
  want=$(fuzz_seconds "$duration")
  if [ "$budget" -le 0 ]; then
    echo "$want"
    return
  fi
  each=$(( budget / count ))
  [ "$each" -gt "$want" ] && each="$want"
  [ "$each" -lt 1 ] && each=1
  echo "$each"
}

# fuzz_seconds turns 20s, 5m or a bare number into seconds.
fuzz_seconds() {
  case "$1" in
    *m) echo $(( ${1%m} * 60 )) ;;
    *s) echo "${1%s}" ;;
    *)  echo "$1" ;;
  esac
}
