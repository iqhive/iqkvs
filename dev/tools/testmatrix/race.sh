#!/usr/bin/env bash
# Each concurrent compiler/test process gets a share of the bounded run.
set -euo pipefail
budget=${IQKVS_MAXPROCS:-16}
if [[ $budget == 0 ]]; then budget=$(getconf _NPROCESSORS_ONLN); fi
[[ $budget =~ ^[1-9][0-9]*$ ]]
workers=$((budget / 2))
((workers >= 1)) || workers=1
((workers <= 6)) || workers=6
width=$((budget / workers))
runner=${GO:-go}
failed=0
pids=()
finish_batch() {
  local pid
  for pid in "${pids[@]}"; do
    if wait "$pid"; then :; else failed=1; fi
  done
  pids=()
}
# Pass the module directories as positional arguments.
root_workers=$workers
root_width=$width
for module in "$@"; do
  # Generator tests deliberately edit the same tracked fixture and must be serial.
  if [[ $module == dev ]]; then workers=1; width=$budget; else workers=$root_workers; width=$root_width; fi
  for tags in '' iqkvs_safe iqkvs_unsafe iqkvs_testhooks iqkvs_safe,iqkvs_testhooks iqkvs_unsafe,iqkvs_testhooks; do
    (
      cd "$module"
      printf 'race: module=%s tags=%s width=%s\n' "$module" "$tags" "$width"
      packages=(./...)
      if [[ $module == . && -d memory/internal/seqlock ]]; then
        # The spin readers can occupy every P while their writer is preempted.
        # Run this package separately with the whole bounded job below.
        package_text=$(GOMAXPROCS=$width "$runner" list -tags "$tags" ./...)
        packages=()
        while IFS= read -r package; do
          [[ $package == */memory || $package == */memory/internal/seqlock ]] || packages+=("$package")
        done <<< "$package_text"
      fi
      GOMAXPROCS=$width "$runner" test -p 1 -parallel "$width" -timeout 20m -race -shuffle=on -count=1 -tags "$tags" "${packages[@]}"
    ) &
    pids+=("$!")
    if ((${#pids[@]} >= workers)); then finish_batch; fi
  done
  finish_batch
  if [[ $module == . && -d memory/internal/seqlock ]]; then
    # Whole-store writer races and spin readers require the full bounded job.
    # Keep their workloads and all tags intact instead of oversubscribing them.
    for package in ./memory ./memory/internal/seqlock; do
      for tags in '' iqkvs_safe iqkvs_unsafe iqkvs_testhooks iqkvs_safe,iqkvs_testhooks iqkvs_unsafe,iqkvs_testhooks; do
        printf 'race: module=%s tags=%s width=%s package=%s\n' "$module" "$tags" "$budget" "$package"
        if GOMAXPROCS=$budget "$runner" test -p 1 -parallel "$budget" -timeout 20m -race -shuffle=on -count=1 -tags "$tags" "$package"; then :; else failed=1; fi
      done
    done
  fi
done
finish_batch
exit "$failed"
