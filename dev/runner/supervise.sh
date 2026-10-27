#!/usr/bin/env bash
# supervise keeps one ephemeral benchmark runner registered for a machine.
#
#     dev/runner/supervise.sh <machine> [owner/repo]
#
# <machine> must have a profile in dev/bench/machines, and it becomes the
# runner's name and its label beside self-hosted, Linux and X64, which is what
# the bench-release workflow's measuring job asks for. The repository defaults
# to iqhive/iqkvs.
#
# Each pass asks GitHub for a registration token, which needs the GitHub CLI
# logged in as someone who administers the repository, and starts one
# container of the iqkvs-runner image with the token on its standard input.
# The container registers, takes one job, and is removed; the loop then starts
# the next. The CLI's own credential stays on this host: the container is
# given only the registration token, which expires within the hour.
#
# The container gets no host directory, no docker socket, no capabilities and
# no way to gain privileges. It gets a CPU quota rather than a set of pinned
# processors, so that its work is spread over every processor the host has
# and whatever else runs there is never shut out of any of them. The quota is
# RUNNER_CPUS, which defaults to the processors Docker can schedule less RUNNER_LEAVE (20),
# and never fewer than the 16 a benchmark suite runs on: the owner of
# refbox-amd64 allows benchmarks whenever its load is under 20, so on its 64
# visible processors a suite may take 44. Go reads the quota, so a Go program
# in the container sees that many processors, and the workflow sizes the suite
# from it. RUNNER_MEMORY bounds memory (default 64g).
#
# RUNNER_ORG registers the runner with an organisation instead, in the
# runner group RUNNER_GROUP, which is how a runner is limited to chosen
# repositories and workflows; the repository must then be one the group allows.
#
# Run it under whatever keeps a process alive on the host: a systemd unit, a
# tmux window, or nohup. Stop it with Ctrl-C or SIGTERM; the container it
# started is stopped with it and its registration is removed by GitHub once
# the ephemeral runner exits.
set -euo pipefail

machine="${1:-}"
repo="${2:-iqhive/iqkvs}"
case "$machine" in
  '' | *[!A-Za-z0-9._-]*)
    echo "usage: supervise.sh <machine> [owner/repo]" >&2
    exit 2
    ;;
esac

here="$(cd "$(dirname "$0")" && pwd)"
root="$(cd "$here/../.." && pwd)"
if [ ! -f "$root/dev/bench/machines/$machine.json" ]; then
  echo "supervise: no profile dev/bench/machines/$machine.json; create the profile with iqkvs-bench env first" >&2
  exit 2
fi

image="${RUNNER_IMAGE:-iqkvs-runner}"
leave="${RUNNER_LEAVE:-20}"
# The processors Docker can schedule a container on, which is what --cpus is
# held to. Inside an LXC container getconf counts the whole host's (96 on
# refbox-amd64's host) while Docker may use fewer (64 there), and a quota above
# Docker's count is refused. nproc would count only the processors this shell
# may use, which a processor cap on the calling session narrows.
online="$(docker info --format '{{.NCPU}}' 2>/dev/null || true)"
case "$online" in
  '' | *[!0-9]*) online="$(getconf _NPROCESSORS_ONLN)" ;;
esac
cpus="${RUNNER_CPUS:-$((online - leave))}"
if [ "$cpus" -lt 16 ]; then cpus=16; fi
if [ "$cpus" -gt "$online" ]; then cpus="$online"; fi
memory="${RUNNER_MEMORY:-64g}"
name="iqkvs-runner-$machine"
if [ -n "${RUNNER_ORG:-}" ]; then
  token_path="orgs/$RUNNER_ORG/actions/runners/registration-token"
  url="https://github.com/$RUNNER_ORG"
else
  token_path="repos/$repo/actions/runners/registration-token"
  url="https://github.com/$repo"
fi

command -v gh >/dev/null || { echo "supervise: the GitHub CLI (gh) is needed for registration tokens" >&2; exit 2; }
command -v docker >/dev/null || { echo "supervise: docker is needed" >&2; exit 2; }
docker image inspect "$image" >/dev/null 2>&1 || {
  echo "supervise: no image $image; docker build -t $image $here" >&2
  exit 2
}

stop() {
  docker stop --time 30 "$name" >/dev/null 2>&1 || true
  exit 0
}
trap stop INT TERM

echo "supervise: $machine for $url, $cpus of $online processors, memory $memory"
while :; do
  token="$(gh api -X POST "$token_path" --jq .token)" || {
    echo "supervise: could not get a registration token; trying again in a minute" >&2
    sleep 60
    continue
  }
  # Removed if a previous pass was killed before docker could remove it.
  docker rm -f "$name" >/dev/null 2>&1 || true
  printf '%s\n' "$token" | docker run --rm -i --name "$name" \
    --cpus "$cpus" --memory "$memory" --pids-limit 8192 \
    --cap-drop ALL --security-opt no-new-privileges \
    -e RUNNER_URL="$url" \
    -e RUNNER_GROUP="${RUNNER_GROUP:-}" \
    -e RUNNER_NAME="$machine" \
    -e RUNNER_LABELS="$machine" \
    "$image" &
  token=""
  started=$SECONDS
  status=0
  wait $! || status=$?
  if [ "$status" -eq 125 ]; then
    # Docker refused to start the container, which a configuration it will
    # keep refusing (a quota above its processors, an unknown option) causes;
    # trying again would only fetch a registration token every few seconds.
    echo "supervise: docker refused to start the runner (status 125); fix the configuration above and start supervise.sh again" >&2
    exit 1
  fi
  if [ "$status" -ne 0 ]; then
    echo "supervise: the runner exited with status $status" >&2
    # A runner that fails within a minute failed to register or to start,
    # which does not clear in seconds either.
    if [ $((SECONDS - started)) -lt 60 ]; then sleep 60; fi
  fi
  sleep 5
done
