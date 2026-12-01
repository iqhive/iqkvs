#!/usr/bin/env bash
# reclaim-runner gives a self-hosted Linux runner back the ports and the disk
# that earlier jobs did not give back, before this job uses it. The setup-go
# action runs it first, in every job on such a runner.
#
#     bash .github/actions/setup-go/reclaim-runner.sh
#
# Each runner is a virtual machine with a docker daemon of its own and runs one
# job at a time (dev/integration/README.md), so a job starts its backends under
# a compose project of its own, iqkvs-<run id>-<attempt>-<job>, and its last
# step takes them down. Cancellation or a runner failure can bypass that
# cleanup. Since each runner executes one job at a time, other project
# names identify abandoned stacks. Containers started without compose
# use the org.iqhive.iqkvs.job label for the same ownership check.
#
# The runner also keeps its disk from one job to the next: the account's Go
# build and module caches, which setup-go restores and saves only on a hosted
# runner, and docker's images and build cache. When the fullest filesystem a
# job writes to has less than MIN_FREE_GIB free (20 unless set), space is
# freed a step at a time, the cheapest to rebuild first, until there is
# enough: docker's dangling images, build cache and unused anonymous volumes;
# the Go build cache; the Go module cache; and last every image no container
# uses, which the next stack pulls again from registries that limit pulls.
#
# Nothing here fails the job. A step that fails is reported as a warning, and
# the job finds out for itself whether what is left is enough.
set -uo pipefail

min_free_gib=${MIN_FREE_GIB:-20}
own="iqkvs-${GITHUB_RUN_ID:?}-${GITHUB_RUN_ATTEMPT:?}-${GITHUB_JOB:?}"
runner=${RUNNER_NAME:-this runner}

warn() { echo "::warning title=reclaim-runner::$runner: $*"; }

# The benchmark runner (dev/runner) is a container with no docker socket.
docker_root=
if command -v docker >/dev/null 2>&1 && docker info >/dev/null 2>&1; then
	docker_root=$(docker info --format '{{.DockerRootDir}}' 2>/dev/null)
	[ -n "$docker_root" ] || docker_root=/
fi

if [ -n "$docker_root" ]; then
	stale=$(
		{
			docker ps -a --format '{{.Label "com.docker.compose.project"}}'
			docker ps -a --format '{{.Label "org.iqhive.iqkvs.job"}}'
			docker volume ls --format '{{.Label "com.docker.compose.project"}}'
			docker network ls --format '{{.Label "com.docker.compose.project"}}'
		} | grep -E '^iqkvs-[0-9]+-[0-9]+-.' | sort -u
	)
	for project in $stale; do
		case $project in
		"$own" | "$own"-*) continue ;;
		esac
		echo "$runner: removing $project, which a job that ended without stopping it left behind"
		filter="label=com.docker.compose.project=$project"
		mapfile -t ids < <(
			{
				docker ps -aq --filter "$filter"
				docker ps -aq --filter "label=org.iqhive.iqkvs.job=$project"
			} | sort -u
		)
		if [ "${#ids[@]}" -gt 0 ]; then
			docker rm -f -v "${ids[@]}" >/dev/null || warn "could not remove the containers of $project"
		fi
		mapfile -t ids < <(docker volume ls -q --filter "$filter")
		if [ "${#ids[@]}" -gt 0 ]; then
			docker volume rm "${ids[@]}" >/dev/null || warn "could not remove the volumes of $project"
		fi
		mapfile -t ids < <(docker network ls -q --filter "$filter")
		if [ "${#ids[@]}" -gt 0 ]; then
			docker network rm "${ids[@]}" >/dev/null || warn "could not remove the networks of $project"
		fi
	done
fi

gocache=${GOCACHE:-${XDG_CACHE_HOME:-$HOME/.cache}/go-build}
gopath=${GOPATH:-$HOME/go}
gomodcache=${GOMODCACHE:-${gopath%%:*}/pkg/mod}

# The space free, in whole GiB, on the fullest of the filesystems a job writes
# to: the account's home, which holds the Go caches, the work and temporary
# directories, and docker's. -1 when df answers for none of them.
free_gib() {
	local paths=("$HOME" "${RUNNER_WORKSPACE:-$HOME}" "${RUNNER_TEMP:-/tmp}")
	[ -z "$docker_root" ] || paths+=("$docker_root")
	{ df -Pk "${paths[@]}" 2>/dev/null || true; } |
		awk 'NR > 1 && (min == "" || $4 + 0 < min + 0) { min = $4 }
			END { if (min == "") print -1; else print int(min / 1048576) }'
}

# remove_dir removes a cache directory, which may hold read-only files (the
# module cache is written read-only), refusing a path that is not one.
remove_dir() {
	case $1 in
	"" | / | "$HOME" | "$HOME"/) warn "refusing to remove '$1'"; return 1 ;;
	esac
	[ -e "$1" ] || return 0
	chmod -R u+w -- "$1" 2>/dev/null
	rm -rf -- "$1"
}

docker_leftovers() {
	docker image prune -f >/dev/null &&
		docker builder prune -f >/dev/null &&
		docker volume prune -f >/dev/null
}

docker_images() { docker image prune -af >/dev/null; }

free=$(free_gib)
if [ "$free" -lt 0 ]; then
	warn "df reported no free space for $HOME or the work directories; nothing reclaimed"
	exit 0
fi
echo "$runner: $free GiB free on the fullest filesystem a job writes to (reclaiming below $min_free_gib)"
[ "$free" -lt "$min_free_gib" ] || exit 0

echo "$runner: what holds the space:"
du -sh "$gocache" "$gomodcache" 2>/dev/null
[ -z "$docker_root" ] || docker system df

# reclaim <what> <command...> runs the command if space is still short.
reclaim() {
	free=$(free_gib)
	[ "$free" -lt "$min_free_gib" ] || return 0
	echo "$runner: $free GiB free; removing $1"
	shift
	"$@" || warn "removing it failed"
}

[ -z "$docker_root" ] || reclaim "docker's dangling images, build cache and unused anonymous volumes" docker_leftovers
reclaim "the Go build cache, $gocache" remove_dir "$gocache"
reclaim "the Go module cache, $gomodcache" remove_dir "$gomodcache"
[ -z "$docker_root" ] || reclaim "every docker image no container uses" docker_images

free=$(free_gib)
if [ "$free" -lt "$min_free_gib" ]; then
	warn "only $free GiB free after reclaiming everything this script may remove"
else
	echo "$runner: $free GiB free"
fi
