#!/usr/bin/env bash
set -uo pipefail

evidence_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
source "$evidence_dir/acceptance-lock.sh" || exit $?

usage() {
  echo "Usage: performance/validate-run.sh RUN_DIR" >&2
}

if (($# != 1)); then
  usage
  exit 2
fi

run_dir=$1
if [[ ! -d "$run_dir" ]]; then
  echo "validate-run: RUN_DIR is not a directory: $run_dir" >&2
  exit 2
fi
run_dir=$(realpath -e -- "$run_dir")
output=$run_dir/final-evidence.json
output_tmp=$run_dir/.final-evidence.json.$$.tmp
trap 'rm -f -- "$output_tmp"' EXIT INT TERM

failures='[]'
validated_files=0
capacity_summaries=0
capacity_queue_snapshots=0
pre_soak_scenarios=0
pre_soak_scenario_validations=0
periodic_runs=0
fault_runs=0
resource_samples=0
resource_fault_samples=0
resource_first=null
resource_last=null
resource_coverage=0
resource_max_gap=0
resource_max_allowed_gap=130
resource_window_alignment=null
resource_fault_observations=0
resource_fault_distinct_markers=0
resource_fault_coverage=null
resource_leak_stats=null
pre_soak_evidence=null
manifest_ok=false
manifest_hash=null
manifest_file_count=0
offline_result_ok=false

fail() {
  local message=$1
  printf 'validate-run: FAIL: %s\n' "$message" >&2
  failures=$(jq -cn --argjson failures "$failures" --arg message "$message" \
    '$failures + [$message]')
}

# Ordinary artifacts must contain exactly one JSON document. Parse the file
# once and pipe that document to the unchanged jq predicate; pipefail preserves
# malformed/multiple-document failures even if the downstream jq succeeds.
# JSONL aggregators deliberately continue to use jq directly.
jq_single_artifact() {
  (($# >= 2)) || return 2
  local file=${!#}
  local arguments=("${@:1:$#-1}")
  jq -cs 'if length == 1 then .[0] else error("expected exactly one JSON document") end' "$file" |
    jq "${arguments[@]}"
}

require_json() {
  local label=$1 file=$2 filter=$3
  shift 3
  if [[ ! -s "$file" ]]; then
    fail "$label: missing or empty file: $file"
    return 1
  fi
  if ! jq_single_artifact -L "$evidence_dir" -e "$@" "$filter" "$file" >/dev/null 2>&1; then
    fail "$label: invalid or failed assertions: $file"
    return 1
  fi
  validated_files=$((validated_files + 1))
  return 0
}

# Parse the Go duration strings persisted in load summaries/configuration.  The
# full-run contract historically used 72h, but the run configuration is now
# the source of truth so shorter, explicitly recorded soak windows (for
# example 24h) can be authenticated without weakening the default contract.
duration_seconds() {
  local value=$1 hours=0 minutes=0 seconds=0
  [[ -n "$value" && "$value" =~ ^([0-9]+h)?([0-9]+m)?([0-9]+([.][0-9]+)?s)?$ ]] || return 1
  if [[ -n "${BASH_REMATCH[1]}" ]]; then hours=${BASH_REMATCH[1]%h}; fi
  if [[ -n "${BASH_REMATCH[2]}" ]]; then minutes=${BASH_REMATCH[2]%m}; fi
  if [[ -n "${BASH_REMATCH[3]}" ]]; then seconds=${BASH_REMATCH[3]%s}; fi
  awk -v hours="$hours" -v minutes="$minutes" -v seconds="$seconds" \
    'BEGIN {total=hours*3600 + minutes*60 + seconds; if (total <= 0) exit 1; printf "%.9f", total}'
}

config_file=$run_dir/config.json
runtime_file=$run_dir/runtime.json
state_file=$run_dir/state.json
soak_file=$run_dir/soak-summary.json

# A missing field is treated as the historical 72h contract for compatibility
# with old run artifacts.  A present field must be a positive whole-second
# duration so timestamp and event-offset checks remain exact.
default_soak_duration=72h
configured_soak_duration=$default_soak_duration
if [[ -s "$config_file" ]]; then
  configured_soak_duration=$(jq_single_artifact -er '
    if has("soakDuration") then
      (.soakDuration | select(type == "string" and length > 0))
    else "72h" end
  ' "$config_file" 2>/dev/null) || configured_soak_duration=''
fi
soak_duration=$configured_soak_duration
soak_duration_whole_seconds=0
soak_duration_valid=false
if [[ -n "$soak_duration" ]] && parsed_soak_duration=$(duration_seconds "$soak_duration"); then
  if soak_duration_whole_seconds=$(awk -v value="$parsed_soak_duration" \
      'BEGIN {if (value != int(value)) exit 1; printf "%.0f", value}'); then
    soak_duration_valid=true
  fi
fi
if [[ "$soak_duration_valid" != true ]]; then
  fail "config: soakDuration must be a positive whole-second duration (got '$soak_duration')"
elif (( soak_duration_whole_seconds < 86400 )); then
  fail "config: soakDuration must be at least 24h (got '$soak_duration')"
fi

# Protocol regressions occur every six hours beginning at hour six.  Fault
# rounds occur at hour 6 and then every 24 hours.  Deriving these counts from
# the persisted duration keeps the schedule and runtime contracts aligned for
# both the default 72h run (11/3) and a 24h run (3/1).
expected_periodic_count=0
expected_fault_count=0
if [[ "$soak_duration_valid" == true ]] && ((soak_duration_whole_seconds >= 21600)); then
  expected_periodic_count=$(((soak_duration_whole_seconds - 21600) / 21600))
  expected_fault_count=$(((soak_duration_whole_seconds - 21600) / 86400 + 1))
fi
expected_fault_markers=$((expected_fault_count * 3))

config_ok=false
if [[ "$soak_duration_valid" == true ]] && require_json config "$config_file" '
  def epoch: fromdateiso8601;
  type == "object" and
  ((.soakDuration // "72h") == $expectedSoakDuration) and
  .tenantCount == 8 and
  .capacityPercentages == [25,50,75,100,125] and
  .capacity == {warmup:"5m",measure:"15m",recovery:"5m"} and
  (.peakRPS | type == "number" and . >= 4 and . <= 32 and floor == . and (. % 4) == 0) and
  (.startedAt | type == "string" and (try epoch catch null) != null) and
  (.soakStartedAt | type == "string" and (try epoch catch null) != null) and
  (.expectedNoEarlierThan | type == "string" and (try epoch catch null) != null) and
  ((.soakStartedAt | epoch) as $start |
   (.expectedNoEarlierThan | epoch) as $expected |
   $expected - $start == $soakDurationSeconds) and
  (.sourceSHA256 | type == "string" and test("^[0-9a-f]{64}$")) and
  (.imageID | type == "string" and length > 0) and
  (.budgets | type == "object") and
  (.budgets.overload.maxErrorRate | type == "number" and . >= 0 and . <= 0.01) and
  (.budgets.overload.maxDropRate | type == "number" and . >= 0 and . <= 0.01) and
  (.budgets.soak.maxErrorRate | type == "number" and . >= 0 and . <= 0.001) and
  (.budgets.soak.maxDropRate | type == "number" and . >= 0 and . <= 0.001) and
  .resourceLimits == {
    maxContainerMemoryGrowthBytes:268435456,
    maxContainerPIDsGrowth:64,
    maxPostgresConnections:120,
    maxDatabaseGrowthBytes:5368709120,
    maxMinioGrowthBytes:2147483648,
    maxFilesystemConsumptionBytes:10737418240
  } and
  (.sampling | type == "object") and
  .sampling.intervalSeconds == 60 and
  .sampling.collectionTimeoutSeconds == 10 and
  (.sampling.minimumSamples | type == "number" and . >= 1 and floor == . and
    . >= (($soakDurationSeconds * 4000 / 259200) | floor)) and
  (.sampling.minimumCoverageSeconds | type == "number" and
    . > 0 and . <= $soakDurationSeconds and . >= ($soakDurationSeconds - 1200)) and
  .queueMaintenance == {
    archiveCompletedAfterSeconds:60,
    deleteAfterHours:1,
    batchSize:4096,
    claimIntervalSeconds:60
  } and
  .queueLimits.maxCreatedRetry == 4096 and
  .queueLimits.maxActive == 512 and
  .queueLimits.maxCompleted == (.peakRPS * 120 + 8192) and
  .queueLimits.maxArchiveCompleted == (.peakRPS * 4500 + 16384) and
  .queueLimits.maxFailedCancelledDeadLetter == 0 and
  ((.schedule // {}) | {
    periodicIntervalSeconds:(.periodicIntervalSeconds // 21600),
    periodicCount:(.periodicCount // $expectedPeriodicCount),
    faultIntervalSeconds:(.faultIntervalSeconds // 86400),
    faultCount:(.faultCount // $expectedFaultCount)
  }) == {
    periodicIntervalSeconds:21600,periodicCount:$expectedPeriodicCount,
    faultIntervalSeconds:86400,faultCount:$expectedFaultCount
  }
' --arg expectedSoakDuration "$soak_duration" \
  --argjson soakDurationSeconds "$soak_duration_whole_seconds" \
  --argjson expectedPeriodicCount "$expected_periodic_count" \
  --argjson expectedFaultCount "$expected_fault_count"; then
  config_ok=true
fi

runtime_ok=false
if [[ "$soak_duration_valid" == true ]] && require_json runtime "$runtime_file" '
  def epoch: fromdateiso8601;
  type == "object" and .schemaVersion == 1 and
  (.soakStartedAt | type == "string") and
  (.soakExpectedEndAt | type == "string") and
  (.soakFinishedAt | type == "string") and
  ((.soakStartedAt | epoch) as $start |
   (.soakExpectedEndAt | epoch) as $expected |
   (.soakFinishedAt | epoch) as $finished |
   $expected - $start == $soakDurationSeconds and $finished >= $expected) and
  (.soakElapsedSeconds | type == "number" and . >= $soakDurationSeconds) and
  .loadExitCode == 0 and .samplerExitCode == 0 and
  .runtimeCounts == {periodic:$expectedPeriodicCount,faults:$expectedFaultCount,
    capacityStages:15,preSoakScenarios:7}
' --argjson soakDurationSeconds "$soak_duration_whole_seconds" \
  --argjson expectedPeriodicCount "$expected_periodic_count" \
  --argjson expectedFaultCount "$expected_fault_count"; then
  runtime_ok=true
fi

if [[ "$config_ok" == true && "$runtime_ok" == true ]]; then
  if ! jq_single_artifact -e --slurpfile runtime "$runtime_file" \
      --argjson soakDurationSeconds "$soak_duration_whole_seconds" '
      def epoch: fromdateiso8601;
      (.soakStartedAt | epoch) as $configStart |
      (.expectedNoEarlierThan | epoch) as $configExpected |
      ($runtime[0].soakStartedAt | epoch) as $runtimeStart |
      ($runtime[0].soakExpectedEndAt | epoch) as $runtimeExpected |
      ($runtime[0].soakFinishedAt | epoch) as $runtimeFinished |
      $runtimeStart >= $configStart and
      $runtimeExpected >= $configExpected and
      $runtimeFinished >= $configExpected
    ' "$config_file" >/dev/null 2>&1; then
    fail "config/runtime: soak timestamps do not enforce config.expectedNoEarlierThan"
  fi
fi

state_mode=invalid
if [[ ! -s "$state_file" ]]; then
  fail "state: missing or empty file: $state_file"
elif ! jq_single_artifact -e --arg runDir "$run_dir" '
    def iso: fromdateiso8601;
    type == "object" and .runDir == $runDir and
    (.startedAt | type == "string" and (try iso catch null) != null) and
    (.updatedAt | type == "string" and (try iso catch null) != null) and
    (.heartbeatAt | type == "string" and (try iso catch null) != null) and
    (.pid | type == "number" and . > 1 and floor == .) and
    (.pgid | type == "number" and . > 1 and floor == .) and
    ((.exitCode // 0) == 0) and
    ((.status == "RUNNING" and .stage == "final-evidence") or
     (.status == "PASS" and .stage == "complete"))
  ' "$state_file" >/dev/null 2>&1; then
  fail "state: only RUNNING/final-evidence or PASS/complete with matching runDir and valid identity/timestamps is accepted"
else
  state_status=$(jq_single_artifact -r '.status' "$state_file")
  if [[ "$state_status" == RUNNING ]]; then
    now_epoch=$(date -u +%s)
    if ! jq_single_artifact -e --argjson now "$now_epoch" '
        (.updatedAt | fromdateiso8601) as $updated |
        (.heartbeatAt | fromdateiso8601) as $heartbeat |
        $updated >= ($now-300) and $updated <= ($now+5) and
        $heartbeat >= ($now-300) and $heartbeat <= ($now+5)
      ' "$state_file" >/dev/null 2>&1; then
      fail "state: RUNNING/final-evidence heartbeat is stale or in the future"
    else
      state_pid=$(jq_single_artifact -r '.pid' "$state_file")
      state_pgid=$(jq_single_artifact -r '.pgid' "$state_file")
      actual_pgid=$(ps -o pgid= -p "$state_pid" 2>/dev/null | tr -d '[:space:]' || true)
      if [[ "$state_pid" != "$state_pgid" || "$actual_pgid" != "$state_pgid" || \
            ! -r "/proc/$state_pid/cmdline" ]] ||
         ! tr '\0' ' ' <"/proc/$state_pid/cmdline" | grep -F -- "_pipeline $run_dir" >/dev/null; then
        fail "state: RUNNING/final-evidence pid/pgid does not identify this run's pipeline"
      else
        state_mode=running
      fi
    fi
  else
    state_mode=offline
  fi
  validated_files=$((validated_files + 1))
fi

soak_error_budget=0
soak_drop_budget=0
overload_error_budget=0
overload_drop_budget=0
peak_rps=0
if [[ "$config_ok" == true ]]; then
  soak_error_budget=$(jq_single_artifact -r '.budgets.soak.maxErrorRate' "$config_file")
  soak_drop_budget=$(jq_single_artifact -r '.budgets.soak.maxDropRate' "$config_file")
  overload_error_budget=$(jq_single_artifact -r '.budgets.overload.maxErrorRate' "$config_file")
  overload_drop_budget=$(jq_single_artifact -r '.budgets.overload.maxDropRate' "$config_file")
  peak_rps=$(jq_single_artifact -r '.peakRPS' "$config_file")
fi

manifest_file=$run_dir/harness-manifest.json
required_harness_files='[
  "harness/bin/storage-load",
  "harness/bin/storage-vector-recall",
  "harness/environment/image.json",
  "harness/performance/acceptance-lock.sh",
  "harness/performance/acceptance-evidence.jq",
  "harness/performance/assertions.sh",
  "harness/performance/compose.yaml",
  "harness/performance/fault-postgres-s3.sh",
  "harness/performance/iceberg-delete-reconcile.sh",
  "harness/performance/iceberg-ownership.jq",
  "harness/performance/init.sql",
  "harness/performance/minio-usage.sh",
  "harness/performance/pre-soak-watchdog.sh",
  "harness/performance/queue-snapshot.sh",
  "harness/performance/run.sh",
  "harness/performance/s3-multipart.sh",
  "harness/performance/sample-resources.sh",
  "harness/performance/slow-consumer.sh",
  "harness/performance/slow-consumer-resources.sh",
  "harness/performance/slow-consumer-evidence.jq",
  "harness/performance/tus-cross-pod.sh",
  "harness/performance/tenant-isolation.sh",
  "harness/performance/validate-capacity.sh",
  "harness/performance/validate-pre-soak-watchdog.sh",
  "harness/performance/validate-run.sh",
  "harness/performance/validate-scenarios.sh"
]'
if [[ ! -s "$manifest_file" ]]; then
  fail "harness-manifest: missing or empty file: $manifest_file"
elif ! jq_single_artifact -e --arg runDir "$run_dir" --argjson required "$required_harness_files" '
    type == "object" and .schemaVersion == 1 and .runDir == $runDir and
    (.capturedAt | type == "string" and (try fromdateiso8601 catch null) != null) and
    (.sourceSHA256 | type == "string" and test("^[0-9a-f]{64}$")) and
    (.imageID | type == "string" and length > 0) and
    (.files | type == "array" and length >= ($required|length)) and
    ([.files[].path] | length) == ([.files[].path] | unique | length) and
    ($required - [.files[].path] | length) == 0 and
    all(.files[];
      (.path | type == "string" and test("^harness/[A-Za-z0-9._/-]+$") and
        (split("/") | all(.[]; length > 0 and . != "." and . != ".."))) and
      (.sha256 | type == "string" and test("^[0-9a-f]{64}$")) and
      (.bytes | type == "number" and . >= 0 and floor == .) and
      (.executable | type == "boolean"))
  ' "$manifest_file" >/dev/null 2>&1; then
  fail "harness-manifest: schema, path safety, uniqueness, or required file set is invalid"
else
  manifest_ok=true
  manifest_file_count=$(jq_single_artifact '.files | length' "$manifest_file")
  declared_paths=$(jq_single_artifact -r '.files[].path' "$manifest_file" | sort)
  actual_paths=$(find "$run_dir/harness" -type f -printf '%P\n' | sed 's#^#harness/#' | sort)
  if [[ "$declared_paths" != "$actual_paths" ]]; then
    fail "harness-manifest: declared and actual harness file sets differ"
    manifest_ok=false
  fi
  if [[ -n $(find "$run_dir/harness" -type l -print -quit) ]]; then
    fail "harness-manifest: harness snapshot contains a symbolic link"
    manifest_ok=false
  fi
  if [[ -n $(find "$run_dir/harness" -perm /222 -print -quit) ]]; then
    fail "harness-manifest: immutable harness contains a writable file or directory"
    manifest_ok=false
  fi
  manifest_mode=$(stat -c '%a' "$manifest_file")
  if (((8#$manifest_mode & 0222) != 0)); then
    fail "harness-manifest: manifest itself is writable"
    manifest_ok=false
  fi
  while IFS=$'\t' read -r relative_path expected_hash expected_bytes expected_executable; do
    candidate=$run_dir/$relative_path
    if [[ ! -f "$candidate" || -L "$candidate" ]]; then
      fail "harness-manifest: file is missing, not regular, or a symlink: $relative_path"
      manifest_ok=false
      continue
    fi
    resolved_candidate=$(realpath -e -- "$candidate" 2>/dev/null || true)
    case "$resolved_candidate" in
      "$run_dir"/harness/*) ;;
      *)
        fail "harness-manifest: file resolves outside the harness snapshot: $relative_path"
        manifest_ok=false
        continue
        ;;
    esac
    actual_hash=$(sha256sum "$candidate" | awk '{print $1}')
    actual_bytes=$(stat -c '%s' "$candidate")
    actual_executable=false
    [[ -x "$candidate" ]] && actual_executable=true
    if [[ "$actual_hash" != "$expected_hash" || "$actual_bytes" != "$expected_bytes" ||
          "$actual_executable" != "$expected_executable" ]]; then
      fail "harness-manifest: hash, size, or executable bit mismatch: $relative_path"
      manifest_ok=false
    fi
  done < <(jq_single_artifact -r '.files[] | [.path,.sha256,(.bytes|tostring),(.executable|tostring)] | @tsv' "$manifest_file")

  if [[ "$config_ok" != true ]] || ! jq_single_artifact -e --slurpfile config "$config_file" '
      .sourceSHA256 == $config[0].sourceSHA256 and .imageID == $config[0].imageID
    ' "$manifest_file" >/dev/null 2>&1; then
    fail "harness-manifest: sourceSHA256/imageID is inconsistent with config"
    manifest_ok=false
  fi
  if [[ "$manifest_ok" == true ]]; then
    manifest_hash=$(sha256sum "$manifest_file" | awk '{print $1}')
    validated_files=$((validated_files + 1))
  fi
fi

if [[ "$config_ok" == true ]]; then
  require_json image-provenance "$run_dir/harness/environment/image.json" '
    type == "object" and
    (.imageID | type == "string" and length > 0) and
    (.sourceSHA256 | type == "string" and test("^[0-9a-f]{64}$"))
  ' || true
  if ! jq_single_artifact -e --slurpfile config "$config_file" '
      .imageID == $config[0].imageID and .sourceSHA256 == $config[0].sourceSHA256
    ' "$run_dir/harness/environment/image.json" >/dev/null 2>&1; then
    fail "image-provenance: image ID/source label differs from config"
  fi
else
  fail "image-provenance: cannot validate because config is invalid"
fi

result_file=$run_dir/result.json
if [[ "$state_mode" == running ]]; then
  if [[ -e "$result_file" ]]; then
    fail "result: must not exist before the RUNNING/final-evidence validation commits"
  fi
elif [[ "$state_mode" == offline ]]; then
  if [[ ! -s "$result_file" ]]; then
    fail "result: offline PASS/complete validation requires result.json"
  elif [[ ! -s "$output" ]]; then
    fail "result: offline validation requires the committed final-evidence.json"
  else
    current_evidence_hash=$(sha256sum "$output" | awk '{print $1}')
    current_manifest_hash=$(sha256sum "$manifest_file" 2>/dev/null | awk '{print $1}')
    current_config_hash=$(sha256sum "$config_file" 2>/dev/null | awk '{print $1}')
    current_runtime_hash=$(sha256sum "$runtime_file" 2>/dev/null | awk '{print $1}')
    if jq_single_artifact -e --arg runDir "$run_dir" --arg evidence "$current_evidence_hash" \
        --arg manifest "$current_manifest_hash" --arg config "$current_config_hash" \
        --arg runtime "$current_runtime_hash" '
        type == "object" and .schemaVersion == 1 and .status == "PASS" and .runDir == $runDir and
        (.completedAt | type == "string" and (try fromdateiso8601 catch null) != null) and
        .finalEvidenceSHA256 == $evidence and .harnessManifestSHA256 == $manifest and
        .configSHA256 == $config and .runtimeSHA256 == $runtime
      ' "$result_file" >/dev/null 2>&1; then
      offline_result_ok=true
    else
      fail "result: offline immutable artifact hashes or metadata are inconsistent"
    fi
  fi
fi

validate_load_summary() {
  local label=$1 file=$2 strict=$3 max_error=$4 max_drop=$5 expected_rps=$6 expected_duration=${7:-}
  if [[ ! -s "$file" ]]; then
    fail "$label: missing or empty file: $file"
    return 1
  fi
  if ! jq_single_artifact -L "$evidence_dir" -e \
    --argjson strict "$strict" \
    --argjson maxError "$max_error" \
    --argjson maxDrop "$max_drop" \
    --argjson expectedRPS "$expected_rps" \
    --arg expectedDuration "$expected_duration" '
    include "acceptance-evidence";
    def close($a;$b): (($a-$b)|fabs) <= (0.000000001 + (($b|fabs)*0.000000001));
    type == "object" and
    (.status == "PASS" or ($strict == false and .status == "PASS_WITH_ERRORS")) and
    .interrupted == false and
    (.elapsedSeconds | type == "number" and . > 0) and
    (.configuration | type == "object") and
    (.configuration.duration | type == "string" and length > 0) and
    ($expectedDuration == "" or (.configuration.duration | length) > 0) and
    (.configuration.rps | type == "number" and close(.;$expectedRPS)) and
    .configuration.hotTenantFraction == 0.7 and
    .configuration.hotKeyFraction == 0 and
    (.configuration.tenants as $tenants |
      $tenants == ["acceptance-00","acceptance-01","acceptance-02","acceptance-03",
        "acceptance-04","acceptance-05","acceptance-06","acceptance-07"]) and
    .configuration.endpoints == ["http://127.0.0.1:15100","http://127.0.0.1:15102"] and
    (.configuration.maxErrorRate | type == "number" and close(.;$maxError)) and
    (.configuration.maxDropRate | type == "number" and close(.;$maxDrop)) and
    (.issued | type == "number" and . > 0 and floor == .) and
    (.completed | type == "number" and floor == .) and
    (.dropped | type == "number" and . >= 0 and floor == .) and
    (.succeeded | type == "number" and . >= 0 and floor == .) and
    (.failed | type == "number" and . >= 0 and floor == .) and
    (.errors | type == "number" and . >= 0 and floor == .) and
    (.scheduledTransactions | type == "number" and . > 0 and floor == .) and
    (.targetTransactions | type == "number" and . > 0) and
    (.achievedTPS | type == "number" and . >= 0) and
    (if $strict then .achievedTPS >= ($expectedRPS * 0.95)
     else .achievedTPS >= ($expectedRPS * 0.80) end) and
    (.scheduleRatio | type == "number" and . >= 0.99 and . <= 1.01) and
    .completed == .issued and .inFlight == 0 and
    .scheduledTransactions == (.issued + .dropped) and
    close(.scheduleRatio; (.scheduledTransactions / .targetTransactions)) and
    close(.achievedTPS; (.completed / .elapsedSeconds)) and
    .succeeded + .failed == .completed and
    .checksumMismatches == 0 and .cleanupFailures == 0 and
    valid_cleanup_counters($strict) and
    (.errorRate | type == "number" and . >= 0 and . <= $maxError) and
    (.dropRate | type == "number" and . >= 0 and . <= $maxDrop) and
    close(.errorRate; (if .completed == 0 then 0 else .failed / .completed end)) and
    close(.dropRate; (if (.issued + .dropped) == 0 then 0 else .dropped / (.issued + .dropped) end)) and
    (.latencyMs.count == .completed) and
    (if $strict then
       .status == "PASS" and .configuration.allowErrors == false and
       .failed == 0 and .errors == 0 and .dropped == 0 and
       .errorRate == 0 and .dropRate == 0
     else
       .configuration.allowErrors == true and
       (if .status == "PASS" then .errors == 0 and .dropped == 0
        else (.errors > 0 or .dropped > 0) end)
     end)
  ' "$file" >/dev/null 2>&1; then
    fail "$label: invalid load summary or budget violation: $file"
    return 1
  fi
  if [[ -n "$expected_duration" ]]; then
    local expected_seconds actual_duration actual_seconds elapsed_seconds
    if ! expected_seconds=$(duration_seconds "$expected_duration"); then
      fail "$label: expected duration is not a supported s/m/h duration: $expected_duration"
      return 1
    fi
    actual_duration=$(jq_single_artifact -er '.configuration.duration' "$file" 2>/dev/null) || {
      fail "$label: configuration.duration is missing"
      return 1
    }
    if ! actual_seconds=$(duration_seconds "$actual_duration"); then
      fail "$label: summary duration is not a supported Go s/m/h duration: $actual_duration"
      return 1
    fi
    if ! awk -v actual="$actual_seconds" -v expected="$expected_seconds" \
        'BEGIN {difference=actual-expected; if (difference<0) difference=-difference; exit !(difference <= 0.000000001)}'; then
      fail "$label: summary duration $actual_duration is not equivalent to configured $expected_duration"
      return 1
    fi
    elapsed_seconds=$(jq_single_artifact -er '.elapsedSeconds' "$file" 2>/dev/null) || {
      fail "$label: elapsedSeconds is missing"
      return 1
    }
    if ! awk -v elapsed="$elapsed_seconds" -v expected="$expected_seconds" \
        'BEGIN {exit !(elapsed >= expected)}'; then
      fail "$label: elapsedSeconds $elapsed_seconds is shorter than configured duration $expected_duration"
      return 1
    fi
  fi
  validated_files=$((validated_files + 1))
  return 0
}

validate_capacity_tenant_distribution() {
  local label=$1 file=$2
  # Use a sample-size-aware four-sigma band around p=0.70, with an 8%
  # steady-state floor and a 20% small-sample cap. Even the widest band starts
  # at 50%, so a uniform eight-tenant selector (12.5%) cannot masquerade as hot.
  if ! jq_single_artifact -e '
      .issued as $total |
      (.tenants | type == "object") and
      (.tenants | keys) == (.configuration.tenants | sort) and
      ([.tenants[].issued] | add) == $total and
      (.tenants["acceptance-00"].issued | type == "number" and . > 0 and floor == .) and
      ([.tenants | to_entries[] | select(.key != "acceptance-00") | .value.issued] as $cold |
        ($cold | length) == 7 and all($cold[]; type == "number" and . > 0 and floor == .) and
        ($cold | add) == ($total - .tenants["acceptance-00"].issued)) and
      ([0.08, (4 * ((0.21 / $total) | sqrt))] | max |
        if . > 0.20 then 0.20 else . end) as $margin |
      (.tenants["acceptance-00"].issued / $total) as $hotRatio |
      $hotRatio >= (0.70 - $margin) and $hotRatio <= (0.70 + $margin)
    ' "$file" >/dev/null 2>&1; then
    fail "$label: tenant traffic does not prove a 70% hot selector with seven active cold tenants"
    return 1
  fi
  return 0
}

soak_rps=0
if [[ "$config_ok" == true ]]; then
  soak_rps=$(awk -v peak="$peak_rps" 'BEGIN {printf "%.9g", peak * 0.60}')
fi
soak_ok=false
if [[ "$config_ok" == true ]] && validate_load_summary soak "$soak_file" false \
    "$soak_error_budget" "$soak_drop_budget" "$soak_rps" "$soak_duration"; then
  if jq_single_artifact -e --argjson peak "$peak_rps" --argjson soakDurationSeconds "$soak_duration_whole_seconds" '
      .elapsedSeconds >= $soakDurationSeconds and
      .configuration.burstEvery == "1h0m0s" and
      .configuration.burstDuration == "5m0s" and
      .configuration.burstRps == $peak and
      (.tenants | type == "object") and
      (.tenants | keys) == (.configuration.tenants | sort) and
      all(.tenants[];
        .issued > 0 and .completed == .issued and .inFlight == 0 and
        .checksumMismatches == 0 and .cleanupFailures == 0) and
      ([.tenants[].issued] | add) == .issued and
      ([.tenants[].completed] | add) == .completed and
      ([.tenants[].checksumMismatches] | add) == 0 and
      ([.tenants[].cleanupFailures] | add) == 0 and
      (.tenants["acceptance-00"].issued / .issued) >= 0.68 and
      (.tenants["acceptance-00"].issued / .issued) <= 0.72 and
      ([.tenants | to_entries[] | select(.key != "acceptance-00") | .value.issued] as $cold |
        ($cold | length) == 7 and all($cold[]; . > 0) and
        ($cold | add) == (.issued - .tenants["acceptance-00"].issued) and
        ($cold | add) as $coldTotal |
        all($cold[]; (. / $coldTotal) >= 0.12 and (. / $coldTotal) <= 0.17))
    ' "$soak_file" >/dev/null 2>&1; then
    soak_ok=true
  else
    fail "soak: elapsed/burst or hot-and-cold tenant distribution evidence is invalid"
  fi
elif [[ "$config_ok" != true ]]; then
  fail "soak: cannot validate budgets because config is invalid"
fi

if [[ "$runtime_ok" == true && "$soak_ok" == true ]]; then
  if ! jq_single_artifact -e --slurpfile soak "$soak_file" \
      --argjson soakDurationSeconds "$soak_duration_whole_seconds" '
      (($soak[0].elapsedSeconds - .soakElapsedSeconds) | fabs) <= 300 and
      ((.soakFinishedAt | fromdateiso8601) - (.soakStartedAt | fromdateiso8601)) >= $soakDurationSeconds
    ' "$runtime_file" >/dev/null 2>&1; then
    fail "runtime: runtime and load-summary elapsed times are inconsistent"
  fi
fi

schedule_file=$run_dir/schedule-events.jsonl
if [[ ! -s "$schedule_file" ]]; then
  fail "schedule: missing periodic/fault monotonic-offset evidence"
elif ! jq -se \
    --argjson expectedPeriodicCount "$expected_periodic_count" \
    --argjson expectedFaultCount "$expected_fault_count" '
    def validBase:
      .schemaVersion == 1 and (.ordinal | type == "number" and floor == .) and
      (.elapsedSeconds | type == "number" and floor == .) and
      (.observedAt | type == "string" and (try fromdateiso8601 catch null) != null);
    length == ($expectedPeriodicCount + $expectedFaultCount) and all(.[]; validBase) and
    ([.[] | select(.type == "periodic")] as $periodic |
      ($periodic|length) == $expectedPeriodicCount and
      ([range(0;$expectedPeriodicCount) as $index |
        $periodic[$index].ordinal == ($index+1) and
        $periodic[$index].elapsedSeconds >= (($index+1)*21600) and
        $periodic[$index].elapsedSeconds <= (($index+1)*21600+1800)] | all)) and
    ([.[] | select(.type == "fault")] as $faults |
      ($faults|length) == $expectedFaultCount and
      ([range(0;$expectedFaultCount) as $index |
        $faults[$index].ordinal == ($index+1) and
        $faults[$index].elapsedSeconds >= (21600+$index*86400) and
        $faults[$index].elapsedSeconds <= (21600+$index*86400+1800)] | all))
  ' "$schedule_file" >/dev/null 2>&1; then
  fail "schedule: periodic/fault counts or monotonic offsets are outside the 30-minute tolerance"
else
  validated_files=$((validated_files + 1))
fi

resource_baseline_file=$run_dir/resource-baseline.json
resource_baseline_ok=false
if require_json resource-baseline "$resource_baseline_file" '
  include "acceptance-evidence";
  type == "object" and .schemaVersion == 1 and
  (.capturedAt | type == "string" and (try fromdateiso8601 catch null) != null) and
  (.databaseBytes | type == "number" and . > 0) and
  (.minioBytes | type == "number" and . >= 0) and
  valid_minio_usage_sample and .minioCollection.status == "PASS" and
  (.filesystem | type == "object") and
  (.filesystem.path | type == "string" and length > 0) and
  (.filesystem.device | type == "string" and length > 0) and
  (.filesystem.totalBytes | type == "number" and . > 0) and
  (.filesystem.usedBytes | type == "number" and . >= 0) and
  (.filesystem.availableBytes | type == "number" and . >= 5368709120) and
  (.filesystem.availableInodes | type == "number" and . > 0) and
  (.filesystem.dockerRootPath | type == "string" and length > 0) and
  (.filesystem.dockerFilesystemPath | type == "string" and length > 0) and
  .filesystem.dockerDataOnSameDevice == true and
  .filesystem.dockerFilesystemDevice == .filesystem.device
'; then
  resource_baseline_ok=true
fi

watchdog_file=$run_dir/pre-soak-watchdog.jsonl
watchdog_validation_file=$run_dir/pre-soak-watchdog-validation.json
watchdog_recomputed=$run_dir/.pre-soak-watchdog-validation.$$.json
trap 'rm -f -- "$output_tmp" "$watchdog_recomputed"' EXIT INT TERM
if [[ ! -s "$watchdog_file" || ! -s "$watchdog_validation_file" ]]; then
  fail "pre-soak-watchdog: evidence or committed validation is missing"
elif ! "$run_dir/harness/performance/validate-pre-soak-watchdog.sh" \
    "$watchdog_file" "$watchdog_recomputed" >/dev/null 2>&1; then
  fail "pre-soak-watchdog: raw evidence failed immutable validator replay"
elif ! cmp -s "$watchdog_recomputed" "$watchdog_validation_file"; then
  fail "pre-soak-watchdog: committed validation differs from immutable replay"
else
  validated_files=$((validated_files + 2))
  if [[ "$resource_baseline_ok" != true ]] || ! jq_single_artifact -e --slurpfile baseline "$resource_baseline_file" \
      --slurpfile config "$config_file" '
      ($baseline[0].capturedAt | fromdateiso8601) <= (.firstTimestamp | fromdateiso8601) and
      .queueLimits == $config[0].queueLimits
    ' "$watchdog_validation_file" >/dev/null 2>&1; then
    fail "pre-soak-watchdog: baseline ordering or immutable queue limits are invalid"
  fi
fi

resources_file=$run_dir/resources.jsonl
minimum_resource_samples=4000
minimum_resource_coverage=258000
if [[ "$config_ok" == true ]]; then
  minimum_resource_samples=$(jq_single_artifact -r '.sampling.minimumSamples' "$config_file")
  minimum_resource_coverage=$(jq_single_artifact -r '.sampling.minimumCoverageSeconds' "$config_file")
fi
if [[ -n "${ACCEPTANCE_MIN_RESOURCE_SAMPLES:-}" ]]; then
  if [[ ! "$ACCEPTANCE_MIN_RESOURCE_SAMPLES" =~ ^[1-9][0-9]*$ ]]; then
    fail "resources: ACCEPTANCE_MIN_RESOURCE_SAMPLES must be a positive integer when set"
  elif ((ACCEPTANCE_MIN_RESOURCE_SAMPLES < minimum_resource_samples)); then
    fail "resources: environment cannot lower minimum samples below config ($minimum_resource_samples)"
  else
    minimum_resource_samples=$ACCEPTANCE_MIN_RESOURCE_SAMPLES
  fi
fi
if [[ ! -s "$resources_file" ]]; then
  fail "resources: missing or empty file: $resources_file"
else
  physical_lines=$(awk 'END {print NR+0}' "$resources_file")
  blank_lines=$(awk 'NF == 0 {count++} END {print count+0}' "$resources_file")
  if ((blank_lines != 0)); then
    fail "resources: contains $blank_lines blank line(s)"
  fi
  if resource_stats=$(jq -L "$evidence_dir" -sce '
      include "acceptance-evidence";
      def epoch: fromdateiso8601;
      def sample_shape:
        . as $sample |
        type == "object" and
        (.timestamp | type == "string") and
        valid_sample_fault_evidence and valid_sample_container_states and
        valid_sample_collection_completeness and
        (.collectionErrors | type == "array" and all(.[]; type == "string")) and
        (.baseline | type == "object") and
        (.containerStates | type == "array") and
        (.containerStats | type == "array") and
        valid_minio_usage_sample and
        (.filesystem == null or (.filesystem | type == "object")) and
        ($sample.postgres == null or
          ($sample.postgres as $postgres |
           ($postgres | type == "object") and
           ($postgres.queueDatabases | type == "array" and length == 10) and
           ([$postgres.queueDatabases[].database] | sort) ==
             (["control","acceptance_tenant_00","acceptance_tenant_01",
               "acceptance_tenant_02","acceptance_tenant_03","acceptance_tenant_04",
               "acceptance_tenant_05","acceptance_tenant_06","acceptance_tenant_07",
               "storage_single"] | sort) and
           all($postgres.queueDatabases[];
             (.live | type == "object" and all(.[]; type == "number" and . >= 0)) and
             (.archive | type == "object" and all(.[]; type == "number" and . >= 0)) and
             (.deadLetter | type == "number" and . >= 0)) and
           ($postgres.queueTotals | type == "object") and
           ($postgres.queueTotals | keys | sort) ==
             (["created","retry","active","completed","failed","cancelled",
               "archiveCompleted","archiveFailed","archiveCancelled","deadLetter"] | sort) and
           ($postgres.queueDatabases | reduce .[] as $database
             ({created:0,retry:0,active:0,completed:0,failed:0,cancelled:0,
               archiveCompleted:0,archiveFailed:0,archiveCancelled:0,deadLetter:0};
              .created += ($database.live.created // 0) |
              .retry += ($database.live.retry // 0) |
              .active += ($database.live.active // 0) |
              .completed += ($database.live.completed // 0) |
              .failed += ($database.live.failed // 0) |
              .cancelled += ($database.live.cancelled // 0) |
              .archiveCompleted += ($database.archive.completed // 0) |
              .archiveFailed += ($database.archive.failed // 0) |
              .archiveCancelled += ($database.archive.cancelled // 0) |
              .deadLetter += $database.deadLetter)) == $postgres.queueTotals));
      . as $samples |
      ($samples | map(.timestamp | epoch)) as $times |
      {
        count: ($samples|length),
        firstTimestamp: $samples[0].timestamp,
        lastTimestamp: $samples[-1].timestamp,
        coverageSeconds: ($times[-1]-$times[0]),
        maxGapSeconds: (reduce range(1;($times|length)) as $index
          (0; ([.,($times[$index]-$times[$index-1])] | max))),
        faultSamples: ([$samples[] | select(.faultWindow == true)] | length),
        shapeOK: all($samples[]; sample_shape),
        strictlyIncreasing: (reduce $times[] as $time ({ok:true,previous:null};
          .ok = (.ok and (.previous == null or $time > .previous)) | .previous=$time) | .ok),
        nonFaultOK: all($samples[] | select(.faultWindow == false);
          (.activeDependencies|length) == 0 and (.collectionErrors|length) == 0),
        faultOK: all($samples[] | select(.faultWindow == true);
          (.activeDependencies|length) >= 1 and (.activeDependencies|length) <= 3 and
          all(.activeDependencies[]; . == "postgres" or . == "minio" or . == "iceberg-rest"))
      }
    ' "$resources_file" 2>/dev/null); then
    resource_samples=$(jq -r '.count' <<<"$resource_stats")
    resource_fault_samples=$(jq -r '.faultSamples' <<<"$resource_stats")
    resource_first=$(jq -c '.firstTimestamp' <<<"$resource_stats")
    resource_last=$(jq -c '.lastTimestamp' <<<"$resource_stats")
    resource_coverage=$(jq -r '.coverageSeconds' <<<"$resource_stats")
    resource_max_gap=$(jq -r '.maxGapSeconds' <<<"$resource_stats")
    ((resource_samples == physical_lines)) || fail \
      "resources: physical line count $physical_lines differs from JSON sample count $resource_samples"
    ((resource_samples >= minimum_resource_samples)) || fail \
      "resources: sample count $resource_samples is below required $minimum_resource_samples"
    awk -v value="$resource_coverage" -v minimum="$minimum_resource_coverage" \
      'BEGIN {exit !(value >= minimum)}' || fail \
      "resources: first/last coverage ${resource_coverage}s is below ${minimum_resource_coverage}s"
    [[ $(jq -r '.shapeOK' <<<"$resource_stats") == true ]] || fail "resources: one or more samples have an invalid schema"
    [[ $(jq -r '.strictlyIncreasing' <<<"$resource_stats") == true ]] || fail \
      "resources: timestamps are not strictly increasing"
    awk -v value="$resource_max_gap" -v maximum="$resource_max_allowed_gap" \
      'BEGIN {exit !(value <= maximum)}' || fail \
      "resources: maximum adjacent sample gap ${resource_max_gap}s exceeds ${resource_max_allowed_gap}s"
    [[ $(jq -r '.nonFaultOK' <<<"$resource_stats") == true ]] || fail \
      "resources: a non-fault sample has collection errors or active dependencies"
    [[ $(jq -r '.faultOK' <<<"$resource_stats") == true ]] || fail \
      "resources: a fault sample lacks bounded per-probe dependency evidence"

    if [[ "$runtime_ok" == true ]]; then
      if resource_window_alignment=$(jq -cn --argjson stats "$resource_stats" \
          --slurpfile runtime "$runtime_file" --argjson tolerance "$resource_max_allowed_gap" '
          def epoch: fromdateiso8601;
          ($stats.firstTimestamp | epoch) as $first |
          ($stats.lastTimestamp | epoch) as $last |
          ($runtime[0].soakStartedAt | epoch) as $start |
          ($runtime[0].soakFinishedAt | epoch) as $finish |
          {soakStartedAt:$runtime[0].soakStartedAt,soakFinishedAt:$runtime[0].soakFinishedAt,
           firstTimestamp:$stats.firstTimestamp,lastTimestamp:$stats.lastTimestamp,
           firstOffsetSeconds:($first-$start),lastOffsetSeconds:($last-$finish),
           toleranceSeconds:$tolerance,
           coversStart:(($first >= ($start-$tolerance)) and ($first <= ($start+$tolerance))),
           coversFinish:(($last >= ($finish-$tolerance)) and ($last <= ($finish+$tolerance)))}
        '); then
        [[ $(jq -r '.coversStart and .coversFinish' <<<"$resource_window_alignment") == true ]] || fail \
          "resources: first/last samples do not cover the actual soak window within ${resource_max_allowed_gap}s"
      else
        resource_window_alignment=null
        fail "resources: unable to compare first/last samples with the actual soak window"
      fi
    else
      fail "resources: cannot validate actual soak-window boundaries because runtime is invalid"
    fi

    if [[ "$config_ok" == true ]]; then
      if resource_leak_stats=$(jq -sce --slurpfile config "$config_file" \
          --slurpfile baseline "$resource_baseline_file" '
          def median:
            sort as $values | ($values|length) as $count |
            if $count == 0 then null
            elif ($count % 2) == 1 then $values[($count / 2 | floor)]
            else (($values[$count/2-1] + $values[$count/2]) / 2)
            end;
          def bytes:
            capture("^\\s*(?<value>[0-9]+(?:\\.[0-9]+)?)\\s*(?<unit>[A-Za-z]+)") as $parsed |
            ({B:1,kB:1000,KB:1000,KiB:1024,MB:1000000,MiB:1048576,
              GB:1000000000,GiB:1073741824,TB:1000000000000,TiB:1099511627776}[$parsed.unit]) as $factor |
            if $factor == null then error("unknown byte unit: \($parsed.unit)")
            else ($parsed.value|tonumber) * $factor end;
          def container_metrics:
            . as $sample |
            [$sample.containerStates[] | select(.containerID != null) as $state |
              ($state.containerID[0:12]) as $short |
              [$sample.containerStats[] |
                select((.ID // "") == $short or (.Container // "") == $short or
                  ((.ID // "") | startswith($short)) or ((.Container // "") | startswith($short)) or
                  (.Name // "") == ("go-storage-acceptance-" + $state.service + "-1"))] as $matches |
              if ($matches|length) != 1 then
                error("container stats match count for \($state.service): \($matches|length)")
              else $matches[0] as $stat |
                {service:$state.service,
                 memoryBytes:(($stat.MemUsage | split("/")[0]) | bytes),
                 pids:($stat.PIDs | tonumber)}
              end];
          . as $samples |
          ($samples[0:10]) as $first |
          ($samples[-10:]) as $last |
          ($samples[-370:-310]) as $queueTrendEarlier |
          ($samples[-60:]) as $queueTrendFinal |
          ["postgres","minio","iceberg-rest","api-a","api-b","single","worker"] as $services |
          ($config[0].resourceLimits) as $limits |
          ($config[0].queueLimits) as $queueLimits |
          [$services[] as $service |
            {service:$service,
             firstMemorySamples:([$first[] | container_metrics[] |
               select(.service == $service) | .memoryBytes] | length),
             lastMemorySamples:([$last[] | container_metrics[] |
               select(.service == $service) | .memoryBytes] | length),
             firstMemoryMedianBytes:([$first[] | container_metrics[] |
               select(.service == $service) | .memoryBytes] | median),
             lastMemoryMedianBytes:([$last[] | container_metrics[] |
               select(.service == $service) | .memoryBytes] | median),
             firstPIDSSamples:([$first[] | container_metrics[] |
               select(.service == $service) | .pids] | length),
             lastPIDSSamples:([$last[] | container_metrics[] |
               select(.service == $service) | .pids] | length),
             firstPIDsMedian:([$first[] | container_metrics[] |
               select(.service == $service) | .pids] | median),
             lastPIDsMedian:([$last[] | container_metrics[] |
               select(.service == $service) | .pids] | median)} |
            . + {memoryGrowthBytes:(.lastMemoryMedianBytes-.firstMemoryMedianBytes),
                 pidsGrowth:(.lastPIDsMedian-.firstPIDsMedian)}] as $containers |
          ([$samples[].postgres.connections | select(type == "number")] | max) as $connectionPeak |
          ($baseline[0].databaseBytes) as $firstDatabase |
          ([$last[].postgres.databaseBytes | select(type == "number")] | median) as $lastDatabase |
          ($baseline[0].minioBytes) as $firstMinio |
          ([$last[].minioBytes | select(type == "number")] | median) as $lastMinio |
          ($baseline[0].filesystem.usedBytes) as $firstFilesystem |
          ([$last[].filesystem.usedBytes | select(type == "number")] | median) as $lastFilesystem |
          ([$samples[].postgres.queueTotals | select(type == "object")]) as $queueSamples |
          ([$last[].postgres.queueTotals | select(type == "object")]) as $lastQueueSamples |
          ([$queueTrendEarlier[].postgres.queueTotals | select(type == "object")]) as $earlierTrendQueue |
          ([$queueTrendFinal[].postgres.queueTotals | select(type == "object")]) as $finalTrendQueue |
          {
            windowSamples:10,
            containers:$containers,
            postgresConnectionSamples:([$samples[].postgres.connections | select(type == "number")] | length),
            postgresConnectionsPeak:$connectionPeak,
            preCapacityBaselineCapturedAt:$baseline[0].capturedAt,
            database:{firstSamples:1,
              lastSamples:([$last[].postgres.databaseBytes | select(type == "number")] | length),
              firstMedianBytes:$firstDatabase,lastMedianBytes:$lastDatabase,
              growthBytes:($lastDatabase-$firstDatabase)},
            minio:{firstSamples:1,
              lastSamples:([$last[].minioBytes | select(type == "number")] | length),
              firstMedianBytes:$firstMinio,lastMedianBytes:$lastMinio,
              growthBytes:($lastMinio-$firstMinio)},
            filesystem:{firstSamples:1,
              lastSamples:([$last[].filesystem.usedBytes | select(type == "number")] | length),
              firstMedianUsedBytes:$firstFilesystem,lastMedianUsedBytes:$lastFilesystem,
              consumptionBytes:($lastFilesystem-$firstFilesystem)},
            queue:{samples:($queueSamples|length),lastSamples:($lastQueueSamples|length),
              trendEarlierSamples:($earlierTrendQueue|length),
              trendFinalSamples:($finalTrendQueue|length),
              maxCreatedRetry:([$queueSamples[] | (.created+.retry)] | max),
              maxActive:([$queueSamples[].active] | max),
              maxCompleted:([$queueSamples[].completed] | max),
              maxArchiveCompleted:([$queueSamples[].archiveCompleted] | max),
              finalMaxCompleted:([$lastQueueSamples[].completed] | max),
              finalMaxArchiveCompleted:([$lastQueueSamples[].archiveCompleted] | max),
              earlierArchiveCompletedMedian:([$earlierTrendQueue[].archiveCompleted] | median),
              finalArchiveCompletedMedian:([$finalTrendQueue[].archiveCompleted] | median),
              archiveCompletedTrendGrowth:
                (([$finalTrendQueue[].archiveCompleted] | median) -
                 ([$earlierTrendQueue[].archiveCompleted] | median)),
              badTerminalTotal:([$queueSamples[] |
                (.failed+.cancelled+.archiveFailed+.archiveCancelled+.deadLetter)] | add)},
            limits:$limits
          } |
          . + {validWindows:
            (all(.containers[];
              .firstMemorySamples == 10 and .lastMemorySamples == 10 and
              .firstPIDSSamples == 10 and .lastPIDSSamples == 10) and
             .postgresConnectionSamples > 0 and
             .database.firstSamples == 1 and .database.lastSamples == 10 and
             .minio.firstSamples == 1 and .minio.lastSamples == 10 and
             .filesystem.firstSamples == 1 and .filesystem.lastSamples == 10 and
             .queue.samples >= (($samples|length)-3) and .queue.lastSamples == 10 and
             .queue.trendEarlierSamples == 60 and .queue.trendFinalSamples == 60)} |
          . + {withinLimits:
            (.validWindows and all(.containers[];
              .memoryGrowthBytes <= $limits.maxContainerMemoryGrowthBytes and
              .pidsGrowth <= $limits.maxContainerPIDsGrowth) and
             .postgresConnectionsPeak <= $limits.maxPostgresConnections and
             .database.growthBytes <= $limits.maxDatabaseGrowthBytes and
             .minio.growthBytes <= $limits.maxMinioGrowthBytes and
             .filesystem.consumptionBytes <= $limits.maxFilesystemConsumptionBytes and
             .queue.maxCreatedRetry <= $queueLimits.maxCreatedRetry and
             .queue.maxActive <= $queueLimits.maxActive and
             .queue.maxCompleted <= $queueLimits.maxCompleted and
             .queue.maxArchiveCompleted <= $queueLimits.maxArchiveCompleted and
             .queue.finalMaxCompleted <= $queueLimits.maxCompleted and
             .queue.finalMaxArchiveCompleted <= $queueLimits.maxArchiveCompleted and
             .queue.archiveCompletedTrendGrowth <= ($config[0].peakRPS * 900 + 8192) and
             .queue.badTerminalTotal == $queueLimits.maxFailedCancelledDeadLetter)}
        ' "$resources_file" 2>/dev/null); then
        if [[ $(jq -r '.withinLimits' <<<"$resource_leak_stats") != true ]]; then
          fail "resources: memory, PID, PostgreSQL, database, MinIO, or filesystem growth limit exceeded"
        fi
      else
        resource_leak_stats=null
        fail "resources: unable to calculate first/last 10-sample leak gates"
      fi
    else
      fail "resources: cannot validate leak limits because config is invalid"
    fi
    validated_files=$((validated_files + 1))
  else
    fail "resources: JSONL is malformed or has invalid timestamps"
  fi
fi

validate_capacity_queue_snapshot() {
  local label=$1 file=$2
  if [[ ! -s "$file" ]] || ! jq_single_artifact -e --slurpfile config "$config_file" '
      type == "object" and .schemaVersion == 1 and .scenario == "queue-snapshot" and
      .status == "PASS" and
      (.capturedAt | type == "string" and (try fromdateiso8601 catch null) != null) and
      .limits == $config[0].queueLimits and
      (.databases | type == "array" and length == 10) and
      ([.databases[].database] | sort) ==
        (["control","acceptance_tenant_00","acceptance_tenant_01","acceptance_tenant_02",
          "acceptance_tenant_03","acceptance_tenant_04","acceptance_tenant_05",
          "acceptance_tenant_06","acceptance_tenant_07","storage_single"] | sort) and
      all(.databases[];
        (.live | type == "object" and all(.[]; type == "number" and . >= 0)) and
        (.archive | type == "object" and all(.[]; type == "number" and . >= 0)) and
        (.deadLetter | type == "number" and . >= 0)) and
      (.databases | reduce .[] as $database
        ({created:0,retry:0,active:0,completed:0,failed:0,cancelled:0,
          archiveCompleted:0,archiveFailed:0,archiveCancelled:0,deadLetter:0};
         .created += ($database.live.created // 0) |
         .retry += ($database.live.retry // 0) |
         .active += ($database.live.active // 0) |
         .completed += ($database.live.completed // 0) |
         .failed += ($database.live.failed // 0) |
         .cancelled += ($database.live.cancelled // 0) |
         .archiveCompleted += ($database.archive.completed // 0) |
         .archiveFailed += ($database.archive.failed // 0) |
         .archiveCancelled += ($database.archive.cancelled // 0) |
         .deadLetter += $database.deadLetter)) == .totals and
      (.totals.created + .totals.retry) <= .limits.maxCreatedRetry and
      .totals.active <= .limits.maxActive and .totals.completed <= .limits.maxCompleted and
      .totals.archiveCompleted <= .limits.maxArchiveCompleted and
      (.totals.failed + .totals.cancelled + .totals.archiveFailed +
        .totals.archiveCancelled + .totals.deadLetter) == .limits.maxFailedCancelledDeadLetter
    ' "$file" >/dev/null 2>&1; then
    fail "$label: missing, malformed, aggregate mismatch, or queue limit exceeded"
    return 1
  fi
  validated_files=$((validated_files + 1))
  capacity_queue_snapshots=$((capacity_queue_snapshots + 1))
}

capacity_dir=$run_dir/capacity
if [[ ! -d "$capacity_dir" ]]; then
  fail "capacity: directory is missing"
else
  capacity_config_ok=false
  if [[ "$config_ok" == true ]]; then
    require_json capacity-pre-soak-validation "$capacity_dir/validation.json" '
      type == "object" and .schemaVersion == 1 and .status == "PASS" and
      .fullMode == true and .validatedSummaries == 15 and .validatedQueueSnapshots == 15 and
      .strictMinimumAchievedTPSRatio == 0.95 and
      .overloadMinimumAchievedTPSRatio == 0.80 and
      .scheduleRatioRange == [0.99,1.01]
    ' || true
    jq_single_artifact -e --argjson peak "$peak_rps" '.peakRPS == $peak' \
      "$capacity_dir/validation.json" >/dev/null 2>&1 || \
      fail "capacity: immediate validation peakRPS differs from run config"
  else
    fail "capacity: cannot authenticate the immediate validation because run config is invalid"
  fi
  expected_capacity_dirs='["100","100-recovery","100-warmup","125","125-recovery","125-warmup","25","25-recovery","25-warmup","50","50-recovery","50-warmup","75","75-recovery","75-warmup"]'
  actual_capacity_dirs=$(find "$capacity_dir" -mindepth 1 -maxdepth 1 -type d -printf '%f\n' | sort | jq -Rsc 'split("\n") | map(select(length > 0))')
  [[ "$actual_capacity_dirs" == "$expected_capacity_dirs" ]] || fail \
    "capacity: stage directories are not exactly the required 15 stages"
  if require_json capacity-config "$capacity_dir/config.json" '
    type == "object" and .percentages == [25,50,75,100,125] and
    (.peakRPS | type == "number" and . > 0 and floor == .) and
    (.warmup | type == "string" and length > 0) and
    (.measure | type == "string" and length > 0) and
    (.recovery | type == "string" and length > 0)
  '; then
    capacity_warmup=$(jq_single_artifact -r '.warmup' "$capacity_dir/config.json")
    capacity_measure=$(jq_single_artifact -r '.measure' "$capacity_dir/config.json")
    capacity_recovery=$(jq_single_artifact -r '.recovery' "$capacity_dir/config.json")
    if duration_seconds "$capacity_warmup" >/dev/null &&
       duration_seconds "$capacity_measure" >/dev/null &&
       duration_seconds "$capacity_recovery" >/dev/null; then
      capacity_config_ok=true
    else
      fail "capacity: warmup/measure/recovery must be supported s/m/h durations"
    fi
  fi
  if [[ "$config_ok" == true ]] && ! jq_single_artifact -e --argjson peak "$peak_rps" '.peakRPS == $peak' \
      "$capacity_dir/config.json" >/dev/null 2>&1; then
    fail "capacity: peakRPS differs from the run config"
  fi
  if [[ "$config_ok" == true ]] && ! jq_single_artifact -e --slurpfile run "$config_file" '
      .warmup == $run[0].capacity.warmup and
      .measure == $run[0].capacity.measure and
      .recovery == $run[0].capacity.recovery
    ' "$capacity_dir/config.json" >/dev/null 2>&1; then
    fail "capacity: durations differ from the run config"
  fi
  if [[ "$config_ok" == true && "$capacity_config_ok" == true ]]; then
    for percentage in 25 50 75 100 125; do
      stage_rps=$((peak_rps * percentage / 100)); ((stage_rps > 0)) || stage_rps=1
      for suffix in warmup measure recovery; do
        if [[ "$suffix" == measure ]]; then stage_name=$percentage; else stage_name=$percentage-$suffix; fi
        strict=true
        max_error=0
        max_drop=0
        expected_rps=$stage_rps
        if [[ "$percentage" == 125 && "$suffix" != recovery ]]; then
          strict=false
          max_error=$overload_error_budget
          max_drop=$overload_drop_budget
        fi
        if [[ "$suffix" == recovery ]]; then
          recovery_percentage=25
          [[ "$percentage" == 125 ]] && recovery_percentage=50
          expected_rps=$((peak_rps * recovery_percentage / 100)); ((expected_rps > 0)) || expected_rps=1
        fi
        case "$suffix" in
          warmup) expected_duration=$capacity_warmup ;;
          measure) expected_duration=$capacity_measure ;;
          recovery) expected_duration=$capacity_recovery ;;
        esac
        if validate_load_summary "capacity-$stage_name" "$capacity_dir/$stage_name/summary.json" \
            "$strict" "$max_error" "$max_drop" "$expected_rps" "$expected_duration"; then
          validate_capacity_tenant_distribution "capacity-$stage_name" \
            "$capacity_dir/$stage_name/summary.json" || true
        fi
        validate_capacity_queue_snapshot "capacity-$stage_name-queue" \
          "$capacity_dir/$stage_name/queue.json" || true
        capacity_summaries=$((capacity_summaries + 1))
      done
    done
  else
    fail "capacity: cannot validate summaries because run or capacity config is invalid"
  fi
fi

validate_tus() {
  require_json "$1" "$2" '
    type == "object" and .scenario == "tus-cross-pod" and .status == "PASS" and
    (.bytes | type == "number" and . > 0) and
    (.sha256 | type == "string" and test("^[0-9a-f]{64}$")) and
    (.route.create == "api-a" and .route.firstPatch == "api-b" and
     .route.finalPatch == "api-a" and .route.download == "api-b") and
    ([.sameOffsetRace.apiAStatus,.sameOffsetRace.apiBStatus] | sort) == [204,409]
  '
}

validate_tenant_isolation() {
  require_json "$1" "$2" '
    type == "object" and .scenario == "tenant-isolation" and .status == "PASS" and
    .tenantA == "acceptance-00" and .tenantB == "acceptance-01" and
    .ownerReadHTTP == 200 and
    (.crossTenantReadHTTP as $cross | ([400,401,403,404] | index($cross)) != null) and
    (.sha256 | type == "string" and test("^[0-9a-f]{64}$"))
  '
}

validate_multipart() {
  require_json "$1" "$2" '
    type == "object" and .schemaVersion == 2 and
    .scenario == "s3-multipart" and .status == "PASS" and
    .endpoint == "http://127.0.0.1:15104/s3" and
    .binding == {
      endpoint:"http://127.0.0.1:15104/s3",publishedAddress:"127.0.0.1:15104",
      publishedPort:15104,service:"single",containerPort:5000,
      containerID:.singleContainer.id
    } and
    (.singleContainer.id | type == "string" and test("^[0-9a-f]{64}$")) and
    (.singleContainer.name | type == "string" and length > 0) and
    (.singleContainer.imageID | type == "string" and startswith("sha256:")) and
    .singleContainer.project == "go-storage-acceptance" and
    .singleContainer.service == "single" and .singleContainer.status == "running" and
    .singleContainer.running == true and .singleContainer.paused == false and
    .singleContainer.dead == false and .singleContainer.oomKilled == false and
    (.singleContainer.health == null or .singleContainer.health == "healthy") and
    (.singleContainer.restartCount | type == "number" and floor == . and . >= 0) and
    .parts == 3 and .bytes == 15728640 and .abortedUploadResidual == 0 and
    (.sha256 | type == "string" and test("^[0-9a-f]{64}$"))
  '
}

validate_vector() {
  require_json "$1" "$2" '
    type == "object" and .schema_version == 1 and .passed == true and
    .base_url == "http://127.0.0.1:15104" and
    .seed == 20261009 and .n == 5000 and .dimension == 128 and
    .queries == 200 and .top_k == 10 and .threshold == 0.95 and
    .per_query_recall_p5_threshold == 0.8 and
    .hnsw_plan_verified == true and (.hnsw_index | type == "string" and length > 0) and
    (.hnsw_index_scans_before | type == "number" and . >= 0 and floor == .) and
    (.hnsw_index_scans_after | type) == "number" and
    .hnsw_index_scans_after >= .hnsw_index_scans_before and
    (.hnsw_index_scans_after | floor) == .hnsw_index_scans_after and
    (.hnsw_index_scan_delta == (.hnsw_index_scans_after - .hnsw_index_scans_before)) and
    .hnsw_index_scan_delta >= .queries and
    .distances_checked == (.queries * .top_k) and
    .distance_order_verified == true and
    (.max_distance_abs_error | type == "number" and . >= 0 and . <= 0.005) and
    (.recall_at_10 | type == "number") and .recall_at_10 >= .threshold and .recall_at_10 <= 1 and
    .completeness == 1 and
    (.per_query_recall_p5 | type == "number") and
    .per_query_recall_p5 >= .per_query_recall_p5_threshold and .per_query_recall_p5 <= 1 and
    .cleanup.delete_index == "deleted" and .cleanup.delete_bucket == "deleted" and
    ((.cleanup.errors // []) | length == 0) and ((.error // "") == "")
  '
}

validate_pg_s3_faults() {
  require_json "$1" "$2" '
    type == "object" and .scenario == "postgres-s3-faults" and .status == "PASS" and
    (.events | type == "array" and length == 2) and
    ([.events[].dependency] | sort) == ["minio","postgres"] and
    all(.events[];
      .checksumVerified == true and
      .preFaultObjectChecksumVerified == true and
      .postRecoveryWriteVerified == true and
      (.recoveryMs | type == "number" and . >= 0) and
      (.startedAt | type == "string" and length > 0) and
      (.endedAt | type == "string" and length > 0) and
      ((.faultRequestHTTP | tostring | test("^2")) | not))
  '
}

validate_iceberg() {
  require_json "$1" "$2" '
    include "iceberg-ownership";
    def one_document:
      (.resourceDocument | map_values(length)) == {tables:1,namespaces:1,reservations:1,usedSlots:1};
    def one_owned:
      .tables == 1 and .usedSlots == 1 and .namespaces == 1 and .catalogRows == 1 and
      .reservations == 1 and .catalogActive == 0 and .catalogTombstones == 1 and one_document;
    def empty_resources:
      .tables == 0 and .usedSlots == 0 and .namespaces == 0 and .catalogRows == 0 and
      .reservations == 0 and .catalogActive == 0 and .catalogTombstones == 0 and
      .resourceDocument == {tables:[],namespaces:[],reservations:[],usedSlots:[]};
    type == "object" and .schemaVersion == 2 and
    .scenario == "iceberg-delete-reconcile" and .status == "PASS" and
    valid_iceberg_lifecycle and
    .ownershipComparison == {version:1,
      ignoredOperationalFields:["reservations.id","reservations.created_at",
        "reservations.lease_expires_at","tables.updated_at"],
      fullResourceDocumentsRetained:true} and
    .assertions.deleteDuringCatalogOutage.httpStatus == 200 and
    (.assertions.baseline.tables == 1 and .assertions.baseline.usedSlots == 1 and
     .assertions.baseline.namespaces == 1 and .assertions.baseline.catalogRows == 1 and
     .assertions.baseline.reservations == 1 and .assertions.baseline.catalogActive == 1 and
     .assertions.baseline.catalogTombstones == 0 and (.assertions.baseline | one_document)) and
    .identity.namespace.uuid == .assertions.baseline.resourceDocument.namespaces[0].id and
    .identity.namespace.name == .assertions.baseline.resourceDocument.namespaces[0].name and
    .identity.table.uuid == .assertions.baseline.resourceDocument.tables[0].id and
    .identity.table.name == .assertions.baseline.resourceDocument.tables[0].name and
    .identity.table.remoteUuid == .assertions.baseline.resourceDocument.tables[0].remote_table_id and
    .identity.table.location == .assertions.baseline.resourceDocument.tables[0].location and
    .identity.resourceId == .assertions.baseline.resourceDocument.reservations[0].resource_id and
    (.assertions.tombstoned | one_owned) and
    (.assertions.retryResources | one_owned) and
    same_iceberg_ownership(.assertions.baseline.resourceDocument;
      .assertions.tombstoned.resourceDocument;.identity.catalog.uuid;.identity.catalog.name;.identity.tenantId) and
    same_iceberg_ownership(.assertions.baseline.resourceDocument;
      .assertions.retryResources.resourceDocument;.identity.catalog.uuid;.identity.catalog.name;.identity.tenantId) and
    .assertions.retryObserved.state == "retry" and
    .assertions.retryObserved.source == "live" and
    .assertions.retryObserved.outputPresent == true and
    (.assertions.recovered | empty_resources) and
    .assertions.completedJob.state == "completed" and
    .assertions.completedJob.source == "archive" and
    .assertions.completedJob.completedOn != null and
    (.assertions.completedJob.retryCount | type == "number" and . >= 1) and
    .assertions.remoteCatalog.tableHTTPStatus == 404 and
    .assertions.remoteCatalog.namespaceHTTPStatus == 404 and
    .assertions.warehouse.remainingFiles == 0
  '
}

validate_slow_consumer() {
  require_json "$1" "$2" '
    include "slow-consumer-evidence";
    valid_slow_consumer(30)
  '
}

pre_dir=$run_dir/pre-soak-scenarios
if [[ ! -d "$pre_dir" ]]; then
  fail "pre-soak: directory is missing"
else
  validate_tus pre-soak-tus "$pre_dir/tus-cross-pod.json" && pre_soak_scenarios=$((pre_soak_scenarios + 1))
  validate_tenant_isolation pre-soak-tenant-isolation "$pre_dir/tenant-isolation.json" && pre_soak_scenarios=$((pre_soak_scenarios + 1))
  validate_multipart pre-soak-multipart "$pre_dir/s3-multipart.json" && pre_soak_scenarios=$((pre_soak_scenarios + 1))
  validate_vector pre-soak-vector "$pre_dir/vector-recall.json" && pre_soak_scenarios=$((pre_soak_scenarios + 1))
  if validate_slow_consumer pre-soak-slow-consumer "$pre_dir/slow-consumer.json"; then
    pre_soak_scenarios=$((pre_soak_scenarios + 1))
  fi
  validate_pg_s3_faults pre-soak-postgres-s3 "$pre_dir/postgres-s3-faults.json" && pre_soak_scenarios=$((pre_soak_scenarios + 1))
  validate_iceberg pre-soak-iceberg "$pre_dir/iceberg-delete-reconcile.json" && pre_soak_scenarios=$((pre_soak_scenarios + 1))
fi

pre_scenario_validation_file=$run_dir/pre-soak-scenarios-validation.json
if [[ ! -s "$pre_scenario_validation_file" ]]; then
  fail "pre-soak-scenario-validation: immediate validation evidence is missing"
elif ! jq_single_artifact -e --arg scenarioDir "$pre_dir" --slurpfile config "$config_file" '
    type == "object" and .schemaVersion == 1 and .status == "PASS" and .mode == "full" and
    .scenarioDir == $scenarioDir and .validatedScenarios == 7 and
    (.validatedAt | type == "string" and (try fromdateiso8601 catch null) != null) and
    (.validatedAt | fromdateiso8601) >= ($config[0].startedAt | fromdateiso8601) and
    (.validatedAt | fromdateiso8601) <= ($config[0].soakStartedAt | fromdateiso8601)
  ' "$pre_scenario_validation_file" >/dev/null 2>&1; then
  fail "pre-soak-scenario-validation: committed immediate validation evidence is invalid"
elif ! "$run_dir/harness/performance/validate-scenarios.sh" "$pre_dir" full >/dev/null 2>&1; then
  fail "pre-soak-scenario-validation: immutable validator replay failed"
else
  pre_soak_scenario_validations=1
  validated_files=$((validated_files + 1))
fi

periodic_dir=$run_dir/periodic
if [[ ! -d "$periodic_dir" ]]; then
  fail "periodic: directory is missing"
else
  actual_periodic_dirs=$(find "$periodic_dir" -mindepth 1 -maxdepth 1 -type d -printf '%f\n' | sort -n | jq -Rsc 'split("\n") | map(select(length > 0))')
  expected_periodic_dirs=$(seq 1 "$expected_periodic_count" | jq -Rsc 'split("\n") | map(select(length > 0))')
  [[ "$actual_periodic_dirs" == "$expected_periodic_dirs" ]] || fail \
    "periodic: directories are not exactly 1 through $expected_periodic_count"
  for index in $(seq 1 "$expected_periodic_count"); do
    current=$periodic_dir/$index
    valid=true
    validate_tus "periodic-$index-tus" "$current/tus.json" || valid=false
    validate_multipart "periodic-$index-multipart" "$current/multipart.json" || valid=false
    validate_vector "periodic-$index-vector" "$current/vector.json" || valid=false
    if [[ "$valid" == true ]]; then periodic_runs=$((periodic_runs + 1)); fi
  done
fi

faults_dir=$run_dir/faults
fault_expectations='[]'
if [[ ! -d "$faults_dir" ]]; then
  fail "faults: directory is missing"
else
  actual_fault_dirs=$(find "$faults_dir" -mindepth 1 -maxdepth 1 -type d -printf '%f\n' | sort -n | jq -Rsc 'split("\n") | map(select(length > 0))')
  expected_fault_dirs=$(seq 1 "$expected_fault_count" | jq -Rsc 'split("\n") | map(select(length > 0))')
  [[ "$actual_fault_dirs" == "$expected_fault_dirs" ]] || fail "faults: directories are not exactly 1 through $expected_fault_count"
  for index in $(seq 1 "$expected_fault_count"); do
    current=$faults_dir/$index
    valid=true
    validate_pg_s3_faults "fault-$index-postgres-s3" "$current/postgres-s3.json" || valid=false
    validate_iceberg "fault-$index-catalog" "$current/catalog.json" || valid=false
    for dependency in postgres minio; do
      if expectation=$(jq_single_artifact -ce --argjson round "$index" --arg dependency "$dependency" '
          [.events[] | select(.dependency == $dependency)]
          | select(length == 1) | .[0]
          | {round:$round,dependency:$dependency,owner:"fault-postgres-s3",
             windowStart:.startedAt,windowEnd:.endedAt}
        ' "$current/postgres-s3.json" 2>/dev/null); then
        fault_expectations=$(jq -c --argjson expectation "$expectation" '. + [$expectation]' \
          <<<"$fault_expectations")
      else
        fail "fault-$index-$dependency: cannot build marker-observation expectation"
        valid=false
      fi
    done
    # Marker/observer timestamps have whole-second precision. Expand only this
    # derived observation window outwards; lifecycle keeps the exact 90s gate.
    if expectation=$(jq_single_artifact -L "$evidence_dir" -ce --argjson round "$index" '
        include "iceberg-ownership";
        .timeline
        | if (.startedAt | iceberg_ownership_timestamp) and
             (.completedAt | iceberg_ownership_timestamp) and
             ((.startedAt | iceberg_ownership_epoch) <= (.completedAt | iceberg_ownership_epoch))
          then {round:$round,dependency:"iceberg-rest",owner:"iceberg-delete-reconcile",
            windowStart:(.startedAt | iceberg_ownership_epoch | floor | todateiso8601),
            windowEnd:(.completedAt | iceberg_ownership_epoch | ceil | todateiso8601)}
          else error("invalid Catalog observation timeline") end
      ' "$current/catalog.json" 2>/dev/null); then
      fault_expectations=$(jq -c --argjson expectation "$expectation" '. + [$expectation]' \
        <<<"$fault_expectations")
    else
      fail "fault-$index-iceberg-rest: cannot build marker-observation expectation"
      valid=false
    fi
    if [[ "$valid" == true ]]; then fault_runs=$((fault_runs + 1)); fi
  done
fi

fault_observations_file=$run_dir/resources-fault-observations.jsonl
if [[ ! -s "$fault_observations_file" ]]; then
  fail "resource-fault-observations: missing or empty file: $fault_observations_file"
else
  fault_observation_lines=$(awk 'END {print NR+0}' "$fault_observations_file")
  fault_observation_blank_lines=$(awk 'NF == 0 {count++} END {print count+0}' "$fault_observations_file")
  ((fault_observation_blank_lines == 0)) || fail \
    "resource-fault-observations: contains $fault_observation_blank_lines blank line(s)"
  if resource_fault_coverage=$(jq -L "$evidence_dir" -sce --argjson expected "$fault_expectations" \
      --argjson expectedFaultMarkers "$expected_fault_markers" \
      --argjson tolerance "$resource_max_allowed_gap" --slurpfile samples "$resources_file" '
      include "acceptance-evidence";
      def epoch: fromdateiso8601;
      def marker_signature:
        [.marker.owner,.marker.activeDependencies[0],.marker.startedAt,(.marker.pid|tostring)] | join("|");
      def matches($observation;$expectation):
        $observation.marker.owner == $expectation.owner and
        $observation.marker.activeDependencies == [$expectation.dependency] and
        ($observation.marker.startedAt|epoch) >= ($expectation.windowStart|epoch) and
        ($observation.marker.startedAt|epoch) <= ($expectation.windowEnd|epoch) and
        ($observation.observedAt|epoch) >= ($expectation.windowStart|epoch) and
        ($observation.observedAt|epoch) <= ($expectation.windowEnd|epoch);
      . as $observations |
      [$samples[].timestamp | epoch] as $sampleTimes |
      {count:($observations|length),expectedCount:($expected|length),
       distinctMarkers:([$observations[] | marker_signature] | unique | length),
       shapeOK:all($observations[];
         valid_fault_observation and .observationKind == "observer" and
         (.observedAt | type == "string" and (try epoch catch null) != null) and
         (.samplerPID | type == "number" and floor == . and . > 1) and
         (.marker | type == "object") and
         (.marker.activeDependencies | type == "array" and length == 1) and
         (.marker.activeDependencies[0] == "postgres" or
          .marker.activeDependencies[0] == "minio" or
          .marker.activeDependencies[0] == "iceberg-rest") and
         (.marker.owner == "fault-postgres-s3" or
          .marker.owner == "iceberg-delete-reconcile") and
         ((.marker.owner == "fault-postgres-s3" and
            (.marker.activeDependencies[0] == "postgres" or .marker.activeDependencies[0] == "minio")) or
          (.marker.owner == "iceberg-delete-reconcile" and
            .marker.activeDependencies[0] == "iceberg-rest")) and
         (.marker.startedAt | type == "string" and (try epoch catch null) != null) and
         (.marker.pid | type == "number" and floor == . and . > 1) and
         (.observedAt|epoch) >= (.marker.startedAt|epoch)),
       expectedCoverage:[$expected[] as $expectation |
         [$observations[] | select(matches(.;$expectation))] as $matches |
         {round:$expectation.round,dependency:$expectation.dependency,
          matches:($matches|length),distinctMarkers:([$matches[] | marker_signature]|unique|length)}],
       noUnexpectedObservations:all($observations[];
         . as $observation |
         ([$expected[] as $expectation |
           select(matches($observation;$expectation))] | length) == 1),
       probeObservationsCorrelated:($samples | probe_faults_correlate($observations;$expected)),
       eachObservationNearResourceSample:all($observations[];
         (.observedAt|epoch) as $observed |
         ([$sampleTimes[] | (. - $observed | fabs)] | min) <= $tolerance)}
      | . + {allExpectedCovered:
          (.expectedCount == $expectedFaultMarkers and (.expectedCoverage|length) == $expectedFaultMarkers and
           all(.expectedCoverage[]; .matches >= 1 and .distinctMarkers == 1))}
    ' "$fault_observations_file" 2>/dev/null); then
    resource_fault_observations=$(jq -r '.count' <<<"$resource_fault_coverage")
    resource_fault_distinct_markers=$(jq -r '.distinctMarkers' <<<"$resource_fault_coverage")
    ((resource_fault_observations == fault_observation_lines)) || fail \
      "resource-fault-observations: physical line count differs from parsed observations"
    [[ $(jq -r '.shapeOK' <<<"$resource_fault_coverage") == true ]] || fail \
      "resource-fault-observations: one or more marker observations have an invalid schema"
    ((resource_fault_distinct_markers == expected_fault_markers)) || fail \
      "resource-fault-observations: expected $expected_fault_markers distinct fault markers, found $resource_fault_distinct_markers"
    [[ $(jq -r '.allExpectedCovered' <<<"$resource_fault_coverage") == true ]] || fail \
      "resource-fault-observations: not every PostgreSQL/MinIO/Catalog window in all three rounds was observed"
    [[ $(jq -r '.noUnexpectedObservations' <<<"$resource_fault_coverage") == true ]] || fail \
      "resource-fault-observations: an observation does not map uniquely to one declared fault window"
    [[ $(jq -r '.probeObservationsCorrelated' <<<"$resource_fault_coverage") == true ]] || fail \
      "resource-fault-observations: a probe observation lacks observer/scenario-window correlation"
    [[ $(jq -r '.eachObservationNearResourceSample' <<<"$resource_fault_coverage") == true ]] || fail \
      "resource-fault-observations: an observed fault is farther than ${resource_max_allowed_gap}s from a full resource sample"
    validated_files=$((validated_files + 1))
  else
    resource_fault_coverage=null
    fail "resource-fault-observations: malformed JSONL, timestamp, expectation, or sample correlation"
  fi
fi

if ! require_json final-container-gate "$run_dir/final-container-gate.json" '
    type == "object" and .status == "PASS" and (.failures | type == "array" and length == 0) and
    (.containerStates | type == "array" and length == 7) and
    ([.containerStates[].service] | sort) == ["api-a","api-b","iceberg-rest","minio","postgres","single","worker"] and
    all(.containerStates[];
      .containerCount == 1 and .status == "running" and .running == true and
      .paused == false and .dead == false and .oomKilled == false and
      (.health == null or .health == "healthy") and
      (.containerID | type == "string" and length > 0) and
      (.restartCount | type == "number" and . >= 0))
  '; then
  :
fi

if [[ ! -s "$run_dir/container-baseline.json" ]]; then
  fail "container-baseline: missing or empty file"
elif ! jq_single_artifact -e --slurpfile final "$run_dir/final-container-gate.json" --slurpfile config "$config_file" '
    def healthy:
      .status == "running" and .running == true and .paused == false and .dead == false and
      .oomKilled == false and (.health == null or .health == "healthy") and
      (.containerID | type == "string" and length > 0) and
      (.restartCount | type == "number" and . >= 0);
    type == "object" and
    (.capturedAt | type == "string" and (try fromdateiso8601 catch null) != null) and
    (.baseline | keys | sort) == ["api-a","api-b","iceberg-rest","minio","postgres","single","worker"] and
    all(.baseline[]; healthy and (.imageID | type == "string" and length > 0)) and
    . as $document |
    all(["api-a","api-b","single","worker"][];
      $document.baseline[.].imageID == $config[0].imageID) and
    ($final | length) == 1 and $final[0].status == "PASS" and
    all($final[0].containerStates[];
      $document.baseline[.service].containerID == .containerID and
      $document.baseline[.service].restartCount == .restartCount)
  ' "$run_dir/container-baseline.json" >/dev/null 2>&1; then
  fail "container-baseline: invalid, unhealthy, or inconsistent with final-container-gate"
else
  validated_files=$((validated_files + 1))
fi

residuals_file=$run_dir/residuals.json
pre_soak_residuals_file=$run_dir/pre-soak-final-residuals.json
if [[ "$soak_ok" == true ]]; then
  for checked_residuals in "$pre_soak_residuals_file" "$residuals_file"; do
    if ! jq_single_artifact -e --slurpfile soak "$soak_file" --slurpfile config "$config_file" '
      def zero_database:
        [.activeTus,.tusChunks,.multipartUploads,.multipartParts,.multipartLeases,
         .vectorDeletionIntents,.vectorRecallBuckets,.vectorRecallIndexes,.vectorPhysicalRelations,
         .loadObjects,.probeBuckets,.icebergActiveCatalogs,.icebergTombstones,
         .icebergNamespaces,.icebergTables,.icebergReservations,.icebergUsedSlots]
        | all(.[]; type == "number" and . == 0);
      def queue_clean:
        [(.created // 0),(.active // 0),(.failed // 0),(.retry // 0),(.cancelled // 0),
         (.archive_failed // 0),(.archive_cancelled // 0),(.dead_letter // 0)]
        | all(.[]; type == "number" and . == 0);
      ($soak[0].configuration.tenants |
        map(select(type == "string" and test("^acceptance-[0-9]{2,}$"))) |
        map(sub("^acceptance-";"acceptance_tenant_")) + ["storage_single"] | sort) as $expectedDBs |
      type == "object" and .scenario == "final-residual-assertions" and .status == "PASS" and
      ($expectedDBs | length) == ($soak[0].configuration.tenants | length) + 1 and
      ([.databases[].database] | sort) == $expectedDBs and
      all(.databases[]; zero_database) and
      .vectorPhysical.database == "storage_vectors" and
      .vectorPhysical.relations == 0 and .vectorPhysical.relationNames == [] and
      .provider.objectFiles == 0 and .provider.warehouseFiles == 0 and
      (.hotQueues | keys | sort) == (["control"] + $expectedDBs | sort) and
      all(.hotQueues[]; queue_clean) and
      .queueLimits == {maxCompleted:$config[0].queueLimits.maxCompleted,
        maxArchiveCompleted:$config[0].queueLimits.maxArchiveCompleted} and
      .queueTotals.bad == 0 and
      .queueTotals.completed == 0 and
      .queueTotals.archiveCompleted <= $config[0].queueLimits.maxArchiveCompleted and
      .queueTotals.completed == ([.hotQueues[] | (.completed // 0)] | add) and
      .queueTotals.archiveCompleted == ([.hotQueues[] | (.archive_completed // 0)] | add)
    ' "$checked_residuals" >/dev/null 2>&1; then
      fail "residuals: missing, invalid, unexpected database set, provider residue, vector relation, or bad queue state: $checked_residuals"
    else
      validated_files=$((validated_files + 1))
    fi
  done
else
  fail "residuals: cannot derive the expected database set because soak summary is invalid"
fi

if [[ "$runtime_ok" == true ]]; then
  if ! jq_single_artifact -e --argjson capacity "$capacity_summaries" --argjson pre "$pre_soak_scenarios" \
      --argjson periodic "$periodic_runs" --argjson faults "$fault_runs" '
      .runtimeCounts.capacityStages == $capacity and
      .runtimeCounts.preSoakScenarios == $pre and
      .runtimeCounts.periodic == $periodic and
      .runtimeCounts.faults == $faults
    ' "$runtime_file" >/dev/null 2>&1; then
    fail "runtime: declared counts do not match validated artifact counts"
  fi
fi

recomputed_harness=$(jq -cn --arg manifestSHA256 "$manifest_hash" \
  --argjson manifestFiles "$manifest_file_count" '
  {manifestSHA256:(if $manifestSHA256 == "null" then null else $manifestSHA256 end),
   files:$manifestFiles}
')
artifact_hash_or_null() {
  local artifact=$1
  if [[ -f "$artifact" && ! -L "$artifact" ]]; then
    sha256sum "$artifact" | awk '{print $1}'
  else
    printf 'null\n'
  fi
}
resource_baseline_hash=$(artifact_hash_or_null "$resource_baseline_file")
container_baseline_hash=$(artifact_hash_or_null "$run_dir/container-baseline.json")
watchdog_hash=$(artifact_hash_or_null "$watchdog_file")
watchdog_validation_hash=$(artifact_hash_or_null "$watchdog_validation_file")
scenario_validation_hash=$(artifact_hash_or_null "$pre_scenario_validation_file")
pre_soak_evidence=$(jq -cn --arg resourceBaselineSHA256 "$resource_baseline_hash" \
  --arg containerBaselineSHA256 "$container_baseline_hash" \
  --arg watchdogSHA256 "$watchdog_hash" \
  --arg watchdogValidationSHA256 "$watchdog_validation_hash" \
  --arg scenarioValidationSHA256 "$scenario_validation_hash" '
  def hash($value): if $value == "null" then null else $value end;
  {resourceBaselineSHA256:hash($resourceBaselineSHA256),
   containerBaselineSHA256:hash($containerBaselineSHA256),
   watchdogSHA256:hash($watchdogSHA256),
   watchdogValidationSHA256:hash($watchdogValidationSHA256),
   scenarioValidationSHA256:hash($scenarioValidationSHA256)}
')
if ! jq -e 'all(.[]; type == "string" and test("^[0-9a-f]{64}$"))' \
    <<<"$pre_soak_evidence" >/dev/null 2>&1; then
  fail "pre-soak-integrity: required baseline/watchdog/scenario evidence is missing, unsafe, or unhashed"
fi
recomputed_counts=$(jq -cn --argjson validatedFiles "$validated_files" \
  --argjson capacitySummaries "$capacity_summaries" \
  --argjson capacityQueueSnapshots "$capacity_queue_snapshots" \
  --argjson preSoakScenarios "$pre_soak_scenarios" \
  --argjson preSoakScenarioValidations "$pre_soak_scenario_validations" \
  --argjson periodicRuns "$periodic_runs" --argjson faultRuns "$fault_runs" '
  {validatedFiles:$validatedFiles,capacitySummaries:$capacitySummaries,
   capacityQueueSnapshots:$capacityQueueSnapshots,
   preSoakScenarios:$preSoakScenarios,preSoakScenarioValidations:$preSoakScenarioValidations,
   periodicRuns:$periodicRuns,faultRuns:$faultRuns}
')
recomputed_resources=$(jq -cn \
  --argjson resourceSamples "$resource_samples" \
  --argjson resourceFaultSamples "$resource_fault_samples" \
  --argjson resourceFirst "$resource_first" --argjson resourceLast "$resource_last" \
  --argjson resourceCoverage "$resource_coverage" --argjson resourceMaxGap "$resource_max_gap" \
  --argjson resourceMaxAllowedGap "$resource_max_allowed_gap" \
  --argjson resourceWindowAlignment "$resource_window_alignment" \
  --argjson resourceFaultObservations "$resource_fault_observations" \
  --argjson resourceFaultDistinctMarkers "$resource_fault_distinct_markers" \
  --argjson resourceFaultCoverage "$resource_fault_coverage" \
  --argjson resourceLeakStats "$resource_leak_stats" \
  --argjson minimumResourceSamples "$minimum_resource_samples" \
  --argjson minimumResourceCoverage "$minimum_resource_coverage" '
  {samples:$resourceSamples,minimumSamples:$minimumResourceSamples,
   minimumCoverageSeconds:$minimumResourceCoverage,
   faultSamples:$resourceFaultSamples,firstTimestamp:$resourceFirst,lastTimestamp:$resourceLast,
   coverageSeconds:$resourceCoverage,maxGapSeconds:$resourceMaxGap,
   maximumAllowedGapSeconds:$resourceMaxAllowedGap,windowAlignment:$resourceWindowAlignment,
   faultObservations:$resourceFaultObservations,distinctFaultMarkers:$resourceFaultDistinctMarkers,
   faultCoverage:$resourceFaultCoverage,leakGates:$resourceLeakStats}
')

# Offline validation authenticates both the result hash and the semantic
# contents of the committed evidence against this invocation's recomputation.
# It is deliberately read-only: even a failed or maliciously updated offline
# result must not change final-evidence.json's bytes, inode, or timestamps.
if [[ "$state_mode" == offline ]]; then
  if [[ "$offline_result_ok" != true ]]; then
    fail "final-evidence: cannot authenticate canonical evidence without a valid immutable result"
  elif ! jq_single_artifact -e --arg runDir "$run_dir" \
      --argjson expectedPeriodicCount "$expected_periodic_count" \
      --argjson expectedFaultCount "$expected_fault_count" \
      --argjson expectedFaultMarkers "$expected_fault_markers" \
      --argjson harness "$recomputed_harness" \
      --argjson preSoakEvidence "$pre_soak_evidence" \
      --argjson counts "$recomputed_counts" --argjson resources "$recomputed_resources" '
      type == "object" and
      (keys | sort) == (["schemaVersion","status","validatedAt","runDir","stateMode",
        "harness","preSoakEvidence","counts","resources","failures"] | sort) and
      .schemaVersion == 1 and .status == "PASS" and .runDir == $runDir and
      .stateMode == "running" and
      (.validatedAt | type == "string" and (try fromdateiso8601 catch null) != null) and
      .failures == [] and .harness == $harness and .preSoakEvidence == $preSoakEvidence and
      .counts == $counts and .resources == $resources and
      .harness.files > 0 and
      (.harness.manifestSHA256 | type == "string" and test("^[0-9a-f]{64}$")) and
      all(.preSoakEvidence[]; type == "string" and test("^[0-9a-f]{64}$")) and
      .counts.capacitySummaries == 15 and .counts.preSoakScenarios == 7 and
      .counts.capacityQueueSnapshots == 15 and
      .counts.preSoakScenarioValidations == 1 and
      .counts.periodicRuns == $expectedPeriodicCount and .counts.faultRuns == $expectedFaultCount and
      .resources.samples >= .resources.minimumSamples and
      .resources.coverageSeconds >= .resources.minimumCoverageSeconds and
      .resources.maxGapSeconds <= .resources.maximumAllowedGapSeconds and
      .resources.maximumAllowedGapSeconds == 130 and
      .resources.windowAlignment.coversStart == true and
      .resources.windowAlignment.coversFinish == true and
      .resources.faultObservations >= $expectedFaultMarkers and
      .resources.distinctFaultMarkers == $expectedFaultMarkers and
      .resources.faultCoverage.allExpectedCovered == true and
      .resources.faultCoverage.noUnexpectedObservations == true and
      .resources.faultCoverage.eachObservationNearResourceSample == true and
      .resources.leakGates.validWindows == true and .resources.leakGates.withinLimits == true
    ' "$output" >/dev/null 2>&1; then
    fail "final-evidence: canonical contents do not match strict recomputed evidence"
  fi
fi

status=PASS
failure_count=$(jq 'length' <<<"$failures")
((failure_count == 0)) || status=FAIL
validated_at=$(date -u +%Y-%m-%dT%H:%M:%SZ)
if ! jq -n --arg status "$status" --arg validatedAt "$validated_at" \
    --arg runDir "$run_dir" --arg stateMode "$state_mode" \
    --argjson harness "$recomputed_harness" --argjson counts "$recomputed_counts" \
    --argjson preSoakEvidence "$pre_soak_evidence" \
    --argjson resources "$recomputed_resources" --argjson failures "$failures" '
    {schemaVersion:1,status:$status,validatedAt:$validatedAt,runDir:$runDir,stateMode:$stateMode,
     harness:$harness,preSoakEvidence:$preSoakEvidence,counts:$counts,
     resources:$resources,failures:$failures}
  ' >"$output_tmp"; then
  printf 'validate-run: FAIL: cannot render validation evidence\n' >&2
  exit 1
fi

display_file=$output_tmp
if [[ "$state_mode" == running ]]; then
  mv -- "$output_tmp" "$output"
  display_file=$output
elif [[ "$state_mode" == offline && "$status" == PASS ]]; then
  display_file=$output
fi

display_rc=0
jq_single_artifact '{status,runDir,counts,resources,failureCount:(.failures|length)}' "$display_file" || display_rc=$?
rm -f -- "$output_tmp"
trap - EXIT INT TERM

if [[ "$status" == PASS && "$display_rc" == 0 ]]; then
  exit 0
fi
exit 1
