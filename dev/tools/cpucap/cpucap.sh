#!/usr/bin/env bash
# cpucap keeps a command, or a process already running, to at most
# IQKVS_MAXPROCS processors: 16 unless it is set, and no limit when it is 0.
#
#     dev/tools/cpucap/cpucap.sh <command> [args...]
#     dev/tools/cpucap/cpucap.sh --pid <pid>
#
# The machines this repository is built and measured on are shared, and a Go
# test binary, a compiler or a fuzz worker takes every processor it can see: a
# race pass of eight binaries at once on a sixty-four processor machine took
# all of it and stalled everything else there. The Makefile confines itself
# with --pid when it starts, so that everything make runs shares the cap, and
# the fuzz scripts confine their own shell the same way.
#
# A CPU quota would be the better tool, since it caps the time used and lets
# the scheduler spread it over every processor, but setting one needs a cgroup
# the caller can write, which a container or a CI runner seldom gives. So on
# Linux the process is given an affinity instead: the IQKVS_MAXPROCS
# processors, of the ones it may already use, that were least busy over a
# quarter of a second, so that it lands where the machine has room rather than
# on whichever processors come first. The choice is made once; a process that
# runs for an hour keeps it. Go reads the affinity when a program starts, so
# GOMAXPROCS, runtime.NumCPU and go test's default -p all follow it in every
# program started afterwards. A process already confined to no more processors
# than the cap is left as it is.
#
# Where there is no taskset or no /proc/stat, as on macOS, nothing can be
# pinned: a command is run with GOMAXPROCS at most the cap, which bounds each
# Go program but not several together, and --pid prints "unpinned" so that its
# caller can do the same.
#
# --pid reports whether affinity was pinned, already within the cap,
# unlimited, or unavailable on this platform.
set -euo pipefail

usage() {
  echo "usage: cpucap.sh <command> [args...] | cpucap.sh --pid <pid>" >&2
  exit 2
}

cap="${IQKVS_MAXPROCS:-16}"
case "$cap" in
  '' | *[!0-9]*)
    echo "cpucap: IQKVS_MAXPROCS is \"$cap\"; want a whole number of processors, or 0 for no limit" >&2
    exit 2
    ;;
esac
cap=$((10#$cap))

pid=""
if [ "${1:-}" = "--pid" ]; then
  [ $# -eq 2 ] || usage
  pid="$2"
  case "$pid" in '' | *[!0-9]*) usage ;; esac
else
  [ $# -gt 0 ] || usage
fi

# finish runs the command, or reports on the process, when nothing is to be
# pinned.
finish() {
  if [ -n "$pid" ]; then
    echo "$1"
    exit 0
  fi
  exec "${@:2}"
}

# limit_gomaxprocs sets GOMAXPROCS to $1 unless the caller set it to a
# positive whole number no larger.
limit_gomaxprocs() {
  if ! [[ "${GOMAXPROCS:-}" =~ ^[0-9]+$ ]] || [ "$((10#${GOMAXPROCS}))" -eq 0 ] || [ "$((10#${GOMAXPROCS}))" -gt "$1" ]; then
    export GOMAXPROCS="$1"
  fi
}

if [ "$cap" -eq 0 ]; then
  finish unlimited "$@"
fi

# allowed prints, one to a line, the processors the target may use now.
allowed() {
  local list range lo hi c
  list="$(taskset -cp "${pid:-$$}" 2>/dev/null)" || return 1
  list="${list##*: }"
  IFS=, read -ra ranges <<< "$list"
  for range in "${ranges[@]}"; do
    lo="${range%-*}"
    hi="${range#*-}"
    for ((c = lo; c <= hi; c++)); do echo "$c"; done
  done
}

if ! command -v taskset > /dev/null 2>&1 || [ ! -r /proc/stat ] || ! cpus="$(allowed)"; then
  if [ -n "$pid" ]; then
    echo unpinned
    exit 0
  fi
  limit_gomaxprocs "$cap"
  exec "$@"
fi

have="$(wc -l <<< "$cpus")"
if [ "$have" -le "$cap" ]; then
  finish "within $have" "$@"
fi

before="$(grep '^cpu[0-9]' /proc/stat)"
sleep 0.25
after="$(grep '^cpu[0-9]' /proc/stat)"
chosen="$(
  awk -v allowed="$(tr '\n' ' ' <<< "$cpus")" '
    BEGIN { n = split(allowed, a, " "); for (i = 1; i <= n; i++) ok[a[i]] = 1 }
    # The first input is the sample before and the second the sample after; a
    # line is "cpuN user nice system idle iowait irq softirq steal ...".
    {
      c = substr($1, 4) + 0
      total = 0
      for (i = 2; i <= NF; i++) total += $i
      idle = $5 + $6
      if (FNR == NR) { t0[c] = total; i0[c] = idle; next }
      if (!(c in ok)) next
      dt = total - t0[c]
      busy[c] = dt > 0 ? 1 - (idle - i0[c]) / dt : 0
    }
    END { for (c in busy) printf "%.6f %d\n", busy[c], c }
  ' <(echo "$before") <(echo "$after") |
    sort -k1,1n -k2,2n | head -n "$cap" | awk '{ print $2 }' | sort -n | paste -sd, -
)"

if [ -n "$pid" ]; then
  taskset -a -p -c "$chosen" "$pid" > /dev/null
  echo "pinned $chosen"
  exit 0
fi
exec taskset -c "$chosen" "$@"
