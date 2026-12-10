#!/usr/bin/env bash
set -Eeuo pipefail

# A bounded read-only companion, not an acceptance gate. This intentionally
# lives outside an active run's immutable harness and never restarts services.
[[ $# == 2 ]] || { echo 'Usage: bash performance/observe-minio-errors.sh RUN_DIR NEW_OUTPUT_DIR' >&2; exit 2; }
script_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
run_dir=$(realpath -e -- "$1")
output_dir=$(realpath -m -- "$2")
case "$output_dir/" in
  "$run_dir/"*) echo 'Diagnostics must be outside the active run directory' >&2; exit 2 ;;
esac
container=go-storage-acceptance-minio-1
duration=${S3_ERROR_OBSERVER_MAX_SECONDS:-100800}
[[ $duration =~ ^[0-9]+$ ]] && (( duration >= 1 && duration <= 100800 )) || exit 2
pipeline_pid=$(jq -er '.pid | select(type == "number" and . > 1 and floor == .)' "$run_dir/state.json")
[[ $(jq -r .status "$run_dir/state.json") == RUNNING ]] || { echo 'Run is not RUNNING' >&2; exit 1; }
tr '\0' '\n' <"/proc/$pipeline_pid/cmdline" | grep -Fx -- "$run_dir/harness/performance/run.sh" >/dev/null || {
  echo 'Pipeline PID does not match the frozen harness' >&2; exit 1;
}
pipeline_start=$(awk '{print $22}' "/proc/$pipeline_pid/stat")
container_id=$(timeout 10s docker inspect "$container" | jq -er '
  .[0] | select(.Config.Labels["com.docker.compose.project"] == "go-storage-acceptance" and
    .Config.Labels["com.docker.compose.service"] == "minio" and .State.Running == true) | .Id')
umask 077
mkdir -- "$output_dir" # Refuse to overwrite any previous evidence.
output_dir=$(realpath -e -- "$output_dir")
filter=$output_dir/filter.jq
cp -- "$script_dir/minio-error-trace.jq" "$filter"
chmod 400 "$filter"
jq -n --arg run "$run_dir" --arg containerID "$container_id" \
  --argjson pipelinePID "$pipeline_pid" --argjson observerPID "$$" \
  --arg startedAt "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
  --arg filterSHA256 "$(sha256sum "$filter" | awk '{print $1}')" \
  --arg observerSHA256 "$(sha256sum "${BASH_SOURCE[0]}" | awk '{print $1}')" \
  --argjson maxSeconds "$duration" '
  {schemaVersion:1,role:"supplemental-diagnostics-not-an-acceptance-gate",run:$run,
   containerID:$containerID,pipelinePID:$pipelinePID,observerPID:$observerPID,
   startedAt:$startedAt,maxSeconds:$maxSeconds,filterSHA256:$filterSHA256,
   observerSHA256:$observerSHA256,statusFilter:403,outputStopThresholdBytes:16777216,
   maxRecordsPerSubscription:256,
   note:"Trace subscriptions reconnect every 55 seconds; gaps are not proof of no errors."}' \
  >"$output_dir/observer.json"
events=$output_dir/events.jsonl
event() {
  jq -cn --arg event "$1" --argjson exitCode "${2:-0}" \
    '{schemaVersion:1,event:$event,observedAt:(now | todateiso8601),exitCode:$exitCode}' >>"$events"
}
stop=false
trap 'stop=true' INT TERM HUP
started=$SECONDS
event observerStarted
reason=durationLimit
while (( SECONDS - started < duration )); do
  if [[ $stop == true ]]; then reason=signal; break; fi
  if [[ ! -r /proc/$pipeline_pid/stat ]] ||
     [[ $(awk '{print $22}' "/proc/$pipeline_pid/stat" 2>/dev/null) != "$pipeline_start" ]] ||
     [[ $(awk '{print $3}' "/proc/$pipeline_pid/stat" 2>/dev/null) == Z ]] ||
     [[ $(jq -r .status "$run_dir/state.json") != RUNNING ]]; then
    reason=pipelineStopped; break
  fi
  if (( $(stat -c %s "$events") >= 16777216 )); then reason=outputLimit; break; fi
  remaining=$((duration - (SECONDS - started)))
  chunk=55
  (( remaining >= chunk )) || chunk=$remaining
  event subscriptionAttempt
  # The inner timeout is essential: killing only a docker-exec CLI leaves its
  # mc process running inside MinIO. No raw stderr is persisted (it may contain
  # credentials); exit codes and sanitized client-error events expose failures.
  set +e
  timeout --signal=TERM --kill-after=2s "$((chunk + 5))s" \
    docker exec "$container_id" timeout --signal=TERM --kill-after=2s "${chunk}s" \
    mc --json admin trace --status-code 403 --verbose local 2>/dev/null |
    jq --unbuffered -nc 'limit(256; inputs)' 2>/dev/null |
    jq --unbuffered -c -f "$filter" 2>/dev/null >>"$events"
  codes=("${PIPESTATUS[@]}")
  set -e
  event subscriptionEnded "${codes[0]}"
  if (( codes[1] != 0 || codes[2] != 0 )); then event filterFailure 1; reason=filterFailure; break; fi
  # Avoid a tight retry loop when MinIO is deliberately paused or unavailable.
  if (( codes[0] != 0 && codes[0] != 124 )); then sleep 2; fi
done
event "$reason"
event observerStopped
