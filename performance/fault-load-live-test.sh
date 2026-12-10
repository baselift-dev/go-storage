#!/usr/bin/env bash
set -Eeuo pipefail

# Explicit three-minute diagnostic, not a substitute for the formal soak.
# Mutates only uniquely named acceptance objects and pauses only the fixed
# acceptance project's PostgreSQL/MinIO through the existing guarded probe.
repo_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
terminal_run=${1:?usage: fault-load-live-test.sh TERMINAL_RUN_DIR}
[[ "$terminal_run" == /* ]] || terminal_run=$repo_dir/$terminal_run
jq -e '.status == "FAILED" or .status == "PASS" or .status == "STOPPED"' \
  "$terminal_run/state.json" >/dev/null
exec 9>/tmp/go-storage-acceptance.lock
flock -n 9 || { printf 'acceptance stack is locked\n' >&2; exit 1; }
export ACCEPTANCE_LOCK_OWNER_PID=$$
output=$(mktemp -d "$repo_dir/artifacts/production-acceptance/fault-load-live.XXXXXX")
printf 'artifactDir=%s\n' "$output"
load_group= sampler_group= fault_group=
terminate_group() {
  local group=${1:-} attempts=${2:-100}
  [[ "$group" =~ ^[0-9]+$ ]] && ((group > 1)) || return 0
  kill -TERM -- "-$group" 2>/dev/null || true
  for ((i=0; i<attempts; i++)); do
    kill -0 -- "-$group" 2>/dev/null || break
    sleep 0.1
  done
  kill -KILL -- "-$group" 2>/dev/null || true
  wait "$group" 2>/dev/null || true
}
cleanup() {
  local rc=$?
  trap - EXIT INT TERM
  terminate_group "$fault_group" 700
  terminate_group "$load_group" 700
  terminate_group "$sampler_group" 100
  exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
(
  cd "$repo_dir"
  GOMAXPROCS=2 GOTOOLCHAIN=auto go build -o "$output/storage-load" ./cmd/storage-load
)
sha256sum "$output/storage-load" >"$output/binary.sha256"
tenants=$repo_dir/artifacts/production-acceptance/state/tenants.json
mapfile -t container_ids < <(docker compose -p go-storage-acceptance \
  -f "$repo_dir/performance/compose.yaml" ps -q postgres minio iceberg-rest api-a api-b single worker)
[[ ${#container_ids[@]} == 7 ]]
docker inspect "${container_ids[@]}" | jq '
  {baseline:(map({key:.Config.Labels["com.docker.compose.service"],value:{
    containerID:.Id,imageID:.Image,restartCount:.RestartCount,status:.State.Status,
    running:.State.Running,paused:.State.Paused,dead:.State.Dead,
    oomKilled:.State.OOMKilled,health:(.State.Health.Status // null)}})|from_entries)}
' >"$output/container-baseline.json"
jq -e '(.baseline|length)==7 and all(.baseline[];.running and
  (.paused|not) and (.dead|not) and (.oomKilled|not) and (.health==null or .health=="healthy"))' \
  "$output/container-baseline.json" >/dev/null
setsid --wait timeout --foreground --signal=TERM --kill-after=70s 300s \
  bash -c 'printf "%s\n" "$$" >"$1"; shift; exec "$@"' _ "$output/load.pid" \
  "$output/storage-load" \
  --endpoints http://127.0.0.1:15100,http://127.0.0.1:15102 --tenants "$tenants" \
  --duration 180s --rps 24 --hot-tenant-fraction 0.70 --hot-key-fraction 0 \
  --payload-sizes 4096,65536,1048576 --report-interval 15s --seed 20261013 \
  --allow-errors --max-error-rate 0.20 --max-drop-rate 0 \
  --output "$output/summary.json" --events "$output/events.jsonl" \
  >"$output/load.log" 2>&1 9>&- &
load_group=$!
for _ in {1..100}; do
  [[ ! -s "$output/load.pid" ]] || break
  sleep 0.05
done
read -r load_pid <"$output/load.pid"
kill -0 "$load_pid"
setsid --wait timeout --foreground --signal=TERM --kill-after=10s 330s \
  env ACCEPTANCE_COMPOSE_FILE="$repo_dir/performance/compose.yaml" \
  ACCEPTANCE_WATCH_PID="$load_pid" ACCEPTANCE_OUTPUT="$output/resources.jsonl" \
  ACCEPTANCE_FAULT_MARKER="$output/fault.json" ACCEPTANCE_TENANTS_FILE="$tenants" \
  ACCEPTANCE_CONTAINER_BASELINE="$output/container-baseline.json" \
  ACCEPTANCE_SAMPLE_INTERVAL=10 ACCEPTANCE_COLLECTION_TIMEOUT_SECONDS=10 \
  bash "$repo_dir/performance/sample-resources.sh" >"$output/sampler.log" 2>&1 9>&- &
sampler_group=$!
sleep 20
kill -0 "$load_pid"
setsid --wait timeout --foreground --signal=TERM --kill-after=70s 200s \
  env ACCEPTANCE_OUTPUT="$output/fault-results.json" ACCEPTANCE_FAULT_SECONDS=8 \
  ACCEPTANCE_FAULT_MARKER="$output/fault.json" \
  bash "$repo_dir/performance/fault-postgres-s3.sh" >"$output/fault.log" 2>&1 9>&- &
fault_group=$!
fault_rc=0 load_rc=0 sampler_rc=0
wait "$fault_group" || fault_rc=$?
fault_group=
wait "$load_group" || load_rc=$?
load_group=
wait "$sampler_group" || sampler_rc=$?
sampler_group=
docker inspect "${container_ids[@]}" | jq '
  map({service:.Config.Labels["com.docker.compose.service"],containerID:.Id,
    imageID:.Image,restartCount:.RestartCount,status:.State.Status,running:.State.Running,
    paused:.State.Paused,dead:.State.Dead,oomKilled:.State.OOMKilled,
    health:(.State.Health.Status // null)})
' >"$output/final-containers.json"
jq -L "$repo_dir/performance" -n --slurpfile load "$output/summary.json" --slurpfile resources "$output/resources.jsonl" \
  --slurpfile faults "$output/fault-results.json" --slurpfile events "$output/events.jsonl" \
  --slurpfile observations "$output/resources-fault-observations.jsonl" \
  --slurpfile baseline "$output/container-baseline.json" --slurpfile final "$output/final-containers.json" \
  --argjson loadRC "$load_rc" --argjson samplerRC "$sampler_rc" --argjson faultRC "$fault_rc" \
  'include "acceptance-evidence";
  [$events[]|select(.type=="interval" and .elapsedSeconds>=135)] as $tail |
  [$faults[0].events[]|{owner:"fault-postgres-s3",dependency,
    windowStart:.startedAt,windowEnd:.endedAt}] as $windows |
  (all($resources[];valid_sample_fault_evidence and valid_sample_container_states and
    valid_minio_usage_sample and valid_sample_collection_completeness) and
    all($observations[];valid_fault_observation and .observationKind=="observer") and
    all($windows[];. as $window|any($observations[];
      fault_observation_matches_window(.;$window))) and
    all($observations[];. as $observation|
      ([$windows[]|select(fault_observation_matches_window($observation;.))]|length)==1) and
    ($resources|probe_faults_correlate($observations;$windows))) as $resourceEvidence |
  (($final[0]|length)==7 and
    ([$final[0][].service]|sort)==["api-a","api-b","iceberg-rest","minio","postgres","single","worker"] and
    all($final[0][];. as $container|
      .containerID==$baseline[0].baseline[$container.service].containerID and
      .imageID==$baseline[0].baseline[$container.service].imageID and
      .restartCount==$baseline[0].baseline[$container.service].restartCount and
      .status=="running" and .running and (.paused|not) and (.dead|not) and
      (.oomKilled|not) and (.health==null or .health=="healthy"))) as $finalContainers |
  {scope:"three-minute concurrent dependency-fault diagnostic, not formal soak acceptance",
    loadRC:$loadRC,samplerRC:$samplerRC,faultRC:$faultRC,loadStatus:$load[0].status,
    issued:$load[0].issued,succeeded:$load[0].succeeded,failed:$load[0].failed,
    checksumMismatches:$load[0].checksumMismatches,cleanupFailures:$load[0].cleanupFailures,
    cleanupAttempts:$load[0].cleanupAttempts,cleanupRetries:$load[0].cleanupRetries,
    cleanupRecoveries:$load[0].cleanupRecoveries,diagnosticsDropped:$load[0].diagnosticsDropped,
    resourceSamples:($resources|length),faults:$faults[0],healthyTailSamples:($tail|length),
    resourceEvidenceValid:$resourceEvidence,finalContainersValid:$finalContainers,
    pass:($loadRC==0 and $samplerRC==0 and $faultRC==0 and
      ([$load[0].status]|all(.=="PASS" or .=="PASS_WITH_ERRORS")) and $load[0].interrupted==false and
      $load[0].completed==4320 and $load[0].dropped==0 and
      $load[0].checksumMismatches==0 and $load[0].cleanupFailures==0 and
      ($load[0]|valid_cleanup_counters(false)) and
      $faults[0].status=="PASS" and ($faults[0].events|length)==2 and
      ([$faults[0].events[].dependency]|sort)==["minio","postgres"] and
      all($faults[0].events[];.preFaultObjectChecksumVerified and .postRecoveryWriteVerified) and
      ($tail|length)>=3 and all($tail[];.failed==$load[0].failed and .cleanupFailures==0) and
      ($resources|length)>=6 and $resourceEvidence and $finalContainers)}' \
  >"$output/validation.json"
jq . "$output/validation.json"
jq -e '.pass == true' "$output/validation.json" >/dev/null
