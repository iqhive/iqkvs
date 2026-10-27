#!/usr/bin/env bash
# Registers one ephemeral runner, runs one job, and exits.
#
# The registration token arrives on standard input rather than in the
# environment: a job inherits the runner's environment, and a registration
# token can register further runners for as long as it is valid, so a token in
# the environment would let a job add a runner of its own to the repository.
# It is read, used once by config.sh, and dropped before run.sh starts.
set -euo pipefail

: "${RUNNER_URL:?RUNNER_URL is the repository URL, for example https://github.com/iqhive/iqkvs}"
: "${RUNNER_NAME:?RUNNER_NAME names this runner}"
: "${RUNNER_LABELS:?RUNNER_LABELS lists the labels beside self-hosted, for example refbox-amd64}"

token=""
IFS= read -r token || true
if [ -z "$token" ]; then
  echo "iqkvs-runner: no registration token on standard input" >&2
  exit 2
fi

group=()
if [ -n "${RUNNER_GROUP:-}" ]; then group=(--runnergroup "$RUNNER_GROUP"); fi

./config.sh --unattended --ephemeral --disableupdate --replace \
  --url "$RUNNER_URL" --name "$RUNNER_NAME" --labels "$RUNNER_LABELS" \
  "${group[@]}" --work _work --token "$token"
token=""
unset token

exec ./run.sh
