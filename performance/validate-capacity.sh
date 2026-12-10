#!/usr/bin/env bash
set -Eeuo pipefail
evidence_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)

usage() {
  echo "Usage: performance/validate-capacity.sh CAPACITY_DIR [RUN_CONFIG]" >&2
}

if (($# < 1 || $# > 2)); then
  usage
  exit 2
fi

capacity_dir=$(realpath -e -- "$1")
run_config=${2:-}
full_mode=false
output=$capacity_dir/validation.json
tmp=$output.$$.tmp
trap 'rm -f -- "$tmp"' EXIT INT TERM

fail() {
  local message=$1
  jq -n --arg status FAIL --arg message "$message" --arg validatedAt "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
    '{schemaVersion:1,status:$status,validatedAt:$validatedAt,validatedSummaries:0,failure:$message}' >"$tmp"
  mv -- "$tmp" "$output"
  trap - EXIT INT TERM
  echo "validate-capacity: FAIL: $message" >&2
  exit 1
}

duration_seconds() {
  local value=$1 hours=0 minutes=0 seconds=0
  [[ -n "$value" && "$value" =~ ^([0-9]+h)?([0-9]+m)?([0-9]+([.][0-9]+)?s)?$ ]] || return 1
  [[ -z ${BASH_REMATCH[1]} ]] || hours=${BASH_REMATCH[1]%h}
  [[ -z ${BASH_REMATCH[2]} ]] || minutes=${BASH_REMATCH[2]%m}
  [[ -z ${BASH_REMATCH[3]} ]] || seconds=${BASH_REMATCH[3]%s}
  awk -v hours="$hours" -v minutes="$minutes" -v seconds="$seconds" \
    'BEGIN {total=hours*3600 + minutes*60 + seconds; if (total <= 0) exit 1; printf "%.9f", total}'
}

config=$capacity_dir/config.json
[[ -s "$config" ]] || fail "missing capacity config"
jq -e '
  type == "object" and .percentages == [25,50,75,100,125] and
  (.peakRPS | type == "number" and . >= 4 and floor == . and (. % 4) == 0) and
  (.warmup | type == "string" and length > 0) and
  (.measure | type == "string" and length > 0) and
  (.recovery | type == "string" and length > 0)
' "$config" >/dev/null || fail "invalid capacity config"

peak_rps=$(jq -r '.peakRPS' "$config")
warmup=$(jq -r '.warmup' "$config")
measure=$(jq -r '.measure' "$config")
recovery=$(jq -r '.recovery' "$config")
duration_seconds "$warmup" >/dev/null || fail "invalid warmup duration"
duration_seconds "$measure" >/dev/null || fail "invalid measurement duration"
duration_seconds "$recovery" >/dev/null || fail "invalid recovery duration"

overload_error=${ACCEPTANCE_OVERLOAD_MAX_ERROR_RATE:-0.01}
overload_drop=${ACCEPTANCE_OVERLOAD_MAX_DROP_RATE:-0.01}
queue_max_completed=$((peak_rps * 120 + 8192))
queue_max_archive_completed=$((peak_rps * 4500 + 16384))
if [[ -n "$run_config" ]]; then
  full_mode=true
  run_config=$(realpath -e -- "$run_config")
  jq -e --argjson peak "$peak_rps" '
    type == "object" and .peakRPS == $peak and ($peak % 4) == 0 and
    .capacity == {warmup:"5m",measure:"15m",recovery:"5m"} and
    (.budgets.overload.maxErrorRate | type == "number" and . >= 0 and . <= 0.01) and
    (.budgets.overload.maxDropRate | type == "number" and . >= 0 and . <= 0.01)
  ' "$run_config" >/dev/null || fail "run config peak or overload budgets are invalid"
  overload_error=$(jq -r '.budgets.overload.maxErrorRate' "$run_config")
  overload_drop=$(jq -r '.budgets.overload.maxDropRate' "$run_config")
  jq -e --argjson maxCompleted "$queue_max_completed" \
    --argjson maxArchiveCompleted "$queue_max_archive_completed" '
    .queueLimits == {maxCreatedRetry:4096,maxActive:512,maxCompleted:$maxCompleted,
      maxArchiveCompleted:$maxArchiveCompleted,maxFailedCancelledDeadLetter:0}
  ' "$run_config" >/dev/null || fail "run config queue limits are invalid"
  jq -e --slurpfile run "$run_config" '
    .warmup == $run[0].capacity.warmup and
    .measure == $run[0].capacity.measure and
    .recovery == $run[0].capacity.recovery
  ' "$config" >/dev/null || fail "capacity durations differ from the full run config"
fi
jq -en --arg error "$overload_error" --arg drop "$overload_drop" '
  ($error|tonumber) >= 0 and ($error|tonumber) <= 0.01 and
  ($drop|tonumber) >= 0 and ($drop|tonumber) <= 0.01
' >/dev/null || fail "overload budgets must be numeric values between 0 and 0.01"

expected_dirs='["100","100-recovery","100-warmup","125","125-recovery","125-warmup","25","25-recovery","25-warmup","50","50-recovery","50-warmup","75","75-recovery","75-warmup"]'
actual_dirs=$(find "$capacity_dir" -mindepth 1 -maxdepth 1 -type d -printf '%f\n' | sort | jq -Rsc 'split("\n") | map(select(length > 0))')
[[ "$actual_dirs" == "$expected_dirs" ]] || fail "stage directories are not exactly the required 15 stages"

validate_queue_snapshot() {
  local stage=$1 file=$2
  [[ -s "$file" ]] || fail "$stage queue snapshot is missing"
  jq -e --argjson maxCompleted "$queue_max_completed" \
    --argjson maxArchiveCompleted "$queue_max_archive_completed" '
    type == "object" and .schemaVersion == 1 and .scenario == "queue-snapshot" and
    .status == "PASS" and
    (.capturedAt | type == "string" and (try fromdateiso8601 catch null) != null) and
    .limits == {maxCreatedRetry:4096,maxActive:512,maxCompleted:$maxCompleted,
      maxArchiveCompleted:$maxArchiveCompleted,maxFailedCancelledDeadLetter:0} and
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
      .totals.archiveCancelled + .totals.deadLetter) == 0
  ' "$file" >/dev/null || fail "$stage queue snapshot violates all-database backlog limits"
}

validated=0
validated_queue_snapshots=0
for percentage in 25 50 75 100 125; do
  stage_rps=$((peak_rps * percentage / 100)); ((stage_rps > 0)) || stage_rps=1
  for suffix in warmup measure recovery; do
    if [[ "$suffix" == measure ]]; then stage=$percentage; else stage=$percentage-$suffix; fi
    strict=true
    max_error=0
    max_drop=0
    expected_rps=$stage_rps
    if [[ "$percentage" == 125 && "$suffix" != recovery ]]; then
      strict=false
      max_error=$overload_error
      max_drop=$overload_drop
    fi
    if [[ "$suffix" == recovery ]]; then
      recovery_percentage=25
      [[ "$percentage" == 125 ]] && recovery_percentage=50
      expected_rps=$((peak_rps * recovery_percentage / 100)); ((expected_rps > 0)) || expected_rps=1
    fi
    case "$suffix" in
      warmup) expected_duration=$warmup ;;
      measure) expected_duration=$measure ;;
      recovery) expected_duration=$recovery ;;
    esac
    summary=$capacity_dir/$stage/summary.json
    [[ -s "$summary" ]] || fail "$stage summary is missing"
    actual_duration=$(jq -er '.configuration.duration | select(type == "string")' "$summary" 2>/dev/null) || \
      fail "$stage summary duration is missing"
    expected_seconds=$(duration_seconds "$expected_duration") || fail "$stage expected duration is invalid"
    actual_seconds=$(duration_seconds "$actual_duration") || fail "$stage actual duration is invalid"
    awk -v actual="$actual_seconds" -v expected="$expected_seconds" \
      'BEGIN {difference=actual-expected; if (difference<0) difference=-difference; exit !(difference <= 0.000000001)}' || \
      fail "$stage duration differs from capacity config"

    jq -L "$evidence_dir" -e --argjson strict "$strict" --argjson fullMode "$full_mode" \
      --argjson expectedRPS "$expected_rps" \
      --argjson expectedSeconds "$expected_seconds" --argjson maxError "$max_error" \
      --argjson maxDrop "$max_drop" '
      include "acceptance-evidence";
      def close($a;$b): (($a-$b)|fabs) <= (0.000000001 + (($b|fabs)*0.000000001));
      type == "object" and
      (.status == "PASS" or ($strict == false and .status == "PASS_WITH_ERRORS")) and
      .interrupted == false and
      (.elapsedSeconds | type == "number" and . >= $expectedSeconds) and
      (.configuration.rps | type == "number" and close(.;$expectedRPS)) and
      .configuration.hotTenantFraction == 0.7 and .configuration.hotKeyFraction == 0 and
      .configuration.payloadSizes == [4096,65536,1048576] and
      .configuration.tenants == ["acceptance-00","acceptance-01","acceptance-02","acceptance-03",
        "acceptance-04","acceptance-05","acceptance-06","acceptance-07"] and
      .configuration.endpoints == ["http://127.0.0.1:15100","http://127.0.0.1:15102"] and
      (.configuration.maxErrorRate | type == "number" and close(.;$maxError)) and
      (.configuration.maxDropRate | type == "number" and close(.;$maxDrop)) and
      (.issued | type == "number" and . > 0 and floor == .) and
      (.completed | type == "number" and floor == .) and
      (.dropped | type == "number" and . >= 0 and floor == .) and
      (.scheduledTransactions | type == "number" and . > 0 and floor == .) and
      (.targetTransactions | type == "number" and close(.;($expectedRPS*$expectedSeconds))) and
      (.scheduleRatio | type == "number" and . >= 0.99 and . <= 1.01) and
      (.achievedTPS | type == "number" and . >= 0 and
        (if $strict then . >= ($expectedRPS*0.95) else . >= ($expectedRPS*0.80) end)) and
      .completed == .issued and .inFlight == 0 and
      .scheduledTransactions == (.issued + .dropped) and
      close(.scheduleRatio;(.scheduledTransactions/.targetTransactions)) and
      close(.achievedTPS;(.completed/.elapsedSeconds)) and
      .succeeded + .failed == .completed and
      .checksumMismatches == 0 and .cleanupFailures == 0 and
      valid_cleanup_counters($strict) and
      (.errorRate | type == "number" and . >= 0 and . <= $maxError) and
      (.dropRate | type == "number" and . >= 0 and . <= $maxDrop) and
      close(.errorRate;(if .completed == 0 then 0 else .failed/.completed end)) and
      close(.dropRate;(if (.issued+.dropped) == 0 then 0 else .dropped/(.issued+.dropped) end)) and
      .latencyMs.count == .completed and
      (if $strict then
        .status == "PASS" and .configuration.allowErrors == false and
        .failed == 0 and .errors == 0 and .dropped == 0 and .errorRate == 0 and .dropRate == 0
       else
        .configuration.allowErrors == true and
        (if .status == "PASS" then .errors == 0 and .dropped == 0
         else (.errors > 0 or .dropped > 0) end)
       end) and
      (.tenants | type) == "object" and (.tenants|keys) == (.configuration.tenants|sort) and
      ([.tenants[].issued] | add) == .issued and
      ([.tenants | to_entries[] | select(.key != "acceptance-00") | .value.issued] as $cold |
        ($cold|length) == 7 and all($cold[]; type == "number" and . >= 0 and floor == .) and
        ($cold|add) == (.issued-.tenants["acceptance-00"].issued) and
        (if $fullMode then all($cold[]; . > 0)
         else (($cold|map(select(. > 0))|length) >= 1) end)) and
      ([0.08,(4*((0.21/.issued)|sqrt))] | max | if . > 0.20 then 0.20 else . end) as $margin |
      (.tenants["acceptance-00"].issued/.issued) as $hotRatio |
      # Include exact decimal boundary values despite binary floating-point
      # representation (for example 18/20 == 0.90).
      ($hotRatio + 0.000000001) >= (0.70-$margin) and
      ($hotRatio - 0.000000001) <= (0.70+$margin)
    ' "$summary" >/dev/null || fail "$stage summary violates throughput, integrity, budget, or tenant-distribution gates"
    validate_queue_snapshot "$stage" "$capacity_dir/$stage/queue.json"
    validated=$((validated + 1))
    validated_queue_snapshots=$((validated_queue_snapshots + 1))
  done
done

jq -n --arg status PASS --arg validatedAt "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
  --argjson peakRPS "$peak_rps" --argjson validatedSummaries "$validated" \
  --argjson validatedQueueSnapshots "$validated_queue_snapshots" \
  --argjson fullMode "$full_mode" \
  '{schemaVersion:1,status:$status,validatedAt:$validatedAt,peakRPS:$peakRPS,
    fullMode:$fullMode,validatedSummaries:$validatedSummaries,
    validatedQueueSnapshots:$validatedQueueSnapshots,strictMinimumAchievedTPSRatio:0.95,
    overloadMinimumAchievedTPSRatio:0.80,scheduleRatioRange:[0.99,1.01]}' >"$tmp"
mv -- "$tmp" "$output"
trap - EXIT INT TERM
jq . "$output"
