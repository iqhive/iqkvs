# The benchmark runner

`bench-release.yml` measures on a named machine through a self-hosted runner
carrying that machine's name as a label. This directory is that runner, in a
form any Linux host with Docker can run and that lends the repository
processors and nothing else.

| File | What it is |
|---|---|
| `Dockerfile` | Ubuntu 24.04 and the GitHub Actions runner, both pinned, run as an unprivileged user. |
| `entrypoint.sh` | Registers one ephemeral runner from a token on standard input, runs one job, exits. |
| `supervise.sh` | Runs on the host: fetches a registration token, starts one container, repeats. |
| `pin.sh` | Moves the Dockerfile to the newest runner release and base image digest. |

## Running it

On the host, with Docker, and with the GitHub CLI logged in as someone who
administers the repository:

```sh
go run ./dev/bench/cmd/iqkvs-bench env -name "$machine" -role "$role" -out "dev/bench/machines/$machine.json"   # once, committed
docker build -t iqkvs-runner dev/runner
dev/runner/supervise.sh <machine>
```

Keep `supervise.sh` running under whatever keeps a process alive there: a
systemd unit, a tmux window or `nohup`. Then dispatch the release suite:

```sh
gh workflow run bench-release.yml -f version=vX.Y.Z -f machine=<machine> \
  -f allow_provisional=true    # only for a machine marked provisional
```

| Variable | Default | Meaning |
|---|---|---|
| `RUNNER_CPUS` | the processors Docker can schedule less `RUNNER_LEAVE`, at least 16 | The container's CPU quota. |
| `RUNNER_LEAVE` | 20 | Processors left to other work when `RUNNER_CPUS` is not set. |
| `RUNNER_MEMORY` | `64g` | The container's memory limit. |
| `RUNNER_IMAGE` | `iqkvs-runner` | The image to start. |

## What it is protected from, and what it is not

A runner installed on a host runs every job as the account that installed it.
On a public repository a pull request can add a workflow of its own that asks
for any self-hosted label, so whatever that account can reach, a stranger's
job can reach too. This runner is built so that the answer is "very little":

- The job runs as `runner` (uid 10001) with no sudo, every capability
  dropped and `no-new-privileges` set.
- The container has no host directory, no docker socket and no credential of
  the host's. The GitHub CLI's token stays with `supervise.sh`; the container
  receives only a registration token, on standard input and not in the
  environment a job inherits, and config.sh uses it before any job starts.
- Each container is registered with `--ephemeral`, takes one job and is
  removed, so nothing a job leaves behind is there for the next one.
- The CPU quota and the memory and process limits bound what a job can take
  from the host. The quota is spread over every processor rather than pinned
  to some, so other work there is never shut out of any of them.

It still has the network, so a job can reach whatever the host's network can.
And a quota does not stop someone else's job from using the machine. Two
repository settings close the rest, and belong to whoever administers the
repository once it is public:

- **Require approval for fork pull request workflows** (Settings, Actions,
  General), for all outside collaborators, so that no workflow from a fork runs
  before a maintainer has read it.
- Register the runner at the organisation level in a **runner group limited to
  this repository and to `bench-release.yml` on `main`**, which a
  repository-level runner cannot be.

`bench-release.yml` is the only workflow that asks for this runner, and it
runs only on `workflow_dispatch`. Every other job runs on the organisation's
self-hosted CI runners (the label set in `IQKVS_RUNS_ON`, or `self-hosted`,
`Linux`, `X64` and `private`), and none of them runs there for a pull request
from a fork: a fork's pull request runs a few of them on GitHub-hosted runners
and skips the rest. The settings above are the rest of what changes when the
repository is public.
