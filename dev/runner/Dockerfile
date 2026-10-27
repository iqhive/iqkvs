# A self-hosted GitHub Actions runner for the benchmark workflow, in a
# container, so that a machine lends the repository processors and nothing
# else.
#
# A runner installed on a host runs every job as the account that installed
# it, with that account's sudo, docker socket, SSH keys and GitHub token. On a
# public repository anyone who opens a pull request can try to put a job on it.
# This image runs the runner as an unprivileged user with no sudo, the
# supervisor beside it (supervise.sh) gives it no host directory, no docker
# socket and no credential but a one-hour registration token, and each
# container takes one job (--ephemeral) and is removed, so a job cannot leave
# anything for the next.
#
# Everything it downloads is pinned: the base image by digest and the runner
# by version and checksum. Refresh both with dev/runner/pin.sh. GitHub stops
# sending jobs to a runner that has --disableupdate set and is more than a
# month behind the newest release, so refresh the runner when one appears.
#
#     docker build -t iqkvs-runner dev/runner
#     dev/runner/supervise.sh refbox-amd64
FROM ubuntu:24.04@sha256:008173c23f95b170204355c12626cb5a965d779a7e1283b09e9cffbb1bf33ca3

ARG RUNNER_VERSION=2.337.0
ARG RUNNER_SHA256=70920811a4f8ad4328818682bca5c6469c1c942fab52448868071d0063816613

# What the benchmark workflow's steps call: git and tar for checkout and
# setup-go, lscpu (util-linux) and systemd-detect-virt for the machine probe,
# and ca-certificates and curl for downloads. Nothing here needs a compiler
# beyond the Go toolchain setup-go installs, because nothing uses cgo.
RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      ca-certificates curl git jq tar gzip xz-utils util-linux systemd procps \
 && rm -rf /var/lib/apt/lists/*

RUN useradd --create-home --uid 10001 --shell /bin/bash runner
WORKDIR /home/runner

RUN curl -fsSL -o runner.tar.gz \
      "https://github.com/actions/runner/releases/download/v${RUNNER_VERSION}/actions-runner-linux-x64-${RUNNER_VERSION}.tar.gz" \
 && echo "${RUNNER_SHA256}  runner.tar.gz" | sha256sum -c - \
 && tar -xzf runner.tar.gz \
 && rm runner.tar.gz \
 && ./bin/installdependencies.sh \
 && rm -rf /var/lib/apt/lists/* \
 && chown -R runner:runner /home/runner

COPY --chown=root:root --chmod=0755 entrypoint.sh /usr/local/bin/iqkvs-runner-entrypoint

USER runner
ENTRYPOINT ["/usr/local/bin/iqkvs-runner-entrypoint"]
