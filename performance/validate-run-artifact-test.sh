#!/usr/bin/env bash
set -Eeuo pipefail

# Pure source-level fixtures only. Do not source validator startup (which takes
# the acceptance lock), invoke the whole validator, or inspect any active run.
mode=${1:-test}
[[ $# -le 1 && ( "$mode" == test || "$mode" == --reproduce ) ]] || {
  echo 'Usage: bash performance/validate-run-artifact-test.sh [--reproduce]' >&2
  exit 2
}
script_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
validator=$script_dir/validate-run.sh
evidence_dir=$script_dir
fixture_dir=$(mktemp -d /tmp/go-storage-validator-artifact-test.XXXXXX)
cleanup_fixture() {
  [[ "$fixture_dir" == /tmp/go-storage-validator-artifact-test.* && -d "$fixture_dir" ]] || return
  rm -rf -- "$fixture_dir"
}
trap cleanup_fixture EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
fixture_fail() { printf 'FAIL: %s\n' "$*" >&2; exit 1; }
extract_function() {
  local name=$1 definition
  definition=$(sed -n "/^${name}() {/,/^}/p" "$validator")
  [[ "$definition" == "${name}() {"* && "$definition" == *'}' ]] ||
    fixture_fail "missing actual function: $name"
  eval "$definition"
}
extract_function fail
extract_function require_json
if [[ "$mode" != --reproduce ]]; then extract_function jq_single_artifact; fi
failures='[]'
validated_files=0
case_count=0
pass_case() { case_count=$((case_count + 1)); printf 'PASS: %s\n' "$1"; }

# Extract the complete production config predicate, not a duplicate lower-bound
# expression. The schema fixture below satisfies all other unchanged gates.
config_filter=$(awk '
  /^if .*require_json config / {capture=1; next}
  capture && /^\047 --arg expectedSoakDuration / {exit}
  capture {print}
' "$validator")
[[ "$config_filter" == *'.sampling.minimumSamples'* && "$config_filter" == *'.resourceLimits'* ]] ||
  fixture_fail 'actual config predicate not found'
write_config() {
  local seconds=$1 samples=$2
  jq -n --argjson seconds "$seconds" --argjson samples "$samples" '
    "2026-10-13T00:00:00Z" as $start |
    {schemaVersion:1,peakRPS:32,tenantCount:8,startedAt:$start,soakStartedAt:$start,
     expectedNoEarlierThan:(($start | fromdateiso8601) + $seconds | todateiso8601),
     soakDuration:((($seconds / 3600) | tostring) + "h"),
     sourceSHA256:("a" * 64),imageID:"sha256:fixture",
     capacityPercentages:[25,50,75,100,125],
     capacity:{warmup:"5m",measure:"15m",recovery:"5m"},
     sampling:{intervalSeconds:60,collectionTimeoutSeconds:10,
       minimumSamples:$samples,minimumCoverageSeconds:($seconds-1200)},
     schedule:{periodicIntervalSeconds:21600,periodicCount:(($seconds-21600)/21600|floor),
       faultIntervalSeconds:86400,faultCount:((($seconds-21600)/86400|floor)+1)},
     queueMaintenance:{archiveCompletedAfterSeconds:60,deleteAfterHours:1,batchSize:4096,claimIntervalSeconds:60},
     queueLimits:{maxCreatedRetry:4096,maxActive:512,maxCompleted:12032,
       maxArchiveCompleted:160384,maxFailedCancelledDeadLetter:0},
     resourceLimits:{maxContainerMemoryGrowthBytes:268435456,maxContainerPIDsGrowth:64,
       maxPostgresConnections:120,maxDatabaseGrowthBytes:5368709120,
       maxMinioGrowthBytes:2147483648,maxFilesystemConsumptionBytes:10737418240},
     harnessManifest:"harness-manifest.json",
     budgets:{overload:{maxErrorRate:0.01,maxDropRate:0.01},soak:{maxErrorRate:0.001,maxDropRate:0.001}}}
  ' >"$fixture_dir/config.json"
}
check_config() {
  local seconds=$1 samples=$2 expected_rc=$3 label=$4 actual_rc=0
  write_config "$seconds" "$samples"
  jq -e --arg expectedSoakDuration "$((seconds / 3600))h" \
    --argjson soakDurationSeconds "$seconds" \
    --argjson expectedPeriodicCount "$(((seconds - 21600) / 21600))" \
    --argjson expectedFaultCount "$(((seconds - 21600) / 86400 + 1))" \
    "$config_filter" "$fixture_dir/config.json" >/dev/null 2>&1 || actual_rc=$?
  [[ "$actual_rc" == "$expected_rc" ]] ||
    fixture_fail "$label: exit=$actual_rc, expected $expected_rc"
  pass_case "$label"
}

printf '%s\n' '{"status":"FAIL"}' '{"status":"PASS"}' >"$fixture_dir/fail-pass.json"
if [[ "$mode" == --reproduce ]]; then
  require_json reproduced "$fixture_dir/fail-pass.json" '.status == "PASS"' ||
    fixture_fail 'source no longer reproduces multi-document acceptance'
  [[ "$validated_files" == 1 && "$failures" == '[]' ]] ||
    fixture_fail 'unexpected original require_json counters'
  pass_case 'REPRODUCED: actual require_json accepts FAIL followed by PASS'
  check_config 86400 1 0 'REPRODUCED: actual 24h config predicate accepts minimumSamples=1'
  printf 'reproduction: PASS (%s cases; existing defects confirmed)\n' "$case_count"
  exit 0
fi

check_artifact() {
  local label=$1 expected_rc=$2 file=$3 actual_rc=0 before_validated=$validated_files before_failures
  before_failures=$(jq 'length' <<<"$failures")
  require_json "$label" "$file" '.status == "PASS"' >/dev/null 2>&1 || actual_rc=$?
  [[ "$actual_rc" == "$expected_rc" ]] ||
    fixture_fail "$label: exit=$actual_rc, expected $expected_rc"
  if [[ "$expected_rc" == 0 ]]; then
    [[ "$validated_files" == "$((before_validated + 1))" && $(jq 'length' <<<"$failures") == "$before_failures" ]] ||
      fixture_fail "$label: successful validation counters changed"
  else
    [[ "$validated_files" == "$before_validated" && $(jq 'length' <<<"$failures") == "$((before_failures + 1))" ]] ||
      fixture_fail "$label: failure was not retained exactly once"
  fi
  pass_case "$label"
}
printf '%s\n' '{"status":"PASS"}' >"$fixture_dir/pass.json"
printf '%s\n' '{"status":"FAIL"}' >"$fixture_dir/fail.json"
printf '%s\n' '{"status":"PASS"}' '{"status":"FAIL"}' >"$fixture_dir/pass-fail.json"
printf '%s\n' '{"status":"PASS"}' '{"status":"PASS"}' >"$fixture_dir/pass-pass.json"
: >"$fixture_dir/empty.json"
printf '%s\n' '{"status":' >"$fixture_dir/malformed.json"
printf '%s\n' '{"status":"PASS"}' '{"status":' >"$fixture_dir/pass-malformed.json"
printf '%s\n' '{"status":' '{"status":"PASS"}' >"$fixture_dir/malformed-pass.json"
printf ' \n {\n "status": "PASS"\n } \n\n' >"$fixture_dir/whitespace.json"
check_artifact single-pass 0 "$fixture_dir/pass.json"
check_artifact single-fail 1 "$fixture_dir/fail.json"
check_artifact fail-pass 1 "$fixture_dir/fail-pass.json"
check_artifact pass-fail 1 "$fixture_dir/pass-fail.json"
check_artifact two-pass 1 "$fixture_dir/pass-pass.json"
check_artifact empty 1 "$fixture_dir/empty.json"
check_artifact missing 1 "$fixture_dir/missing.json"
check_artifact malformed 1 "$fixture_dir/malformed.json"
check_artifact pass-malformed 1 "$fixture_dir/pass-malformed.json"
check_artifact malformed-pass 1 "$fixture_dir/malformed-pass.json"
check_artifact single-pretty-whitespace 0 "$fixture_dir/whitespace.json"

jq_single_artifact -L "$evidence_dir" -e --arg expected PASS '
  include "acceptance-evidence"; .status == $expected
' "$fixture_dir/pass.json" >/dev/null || fixture_fail 'include/argument predicate changed'
pass_case include-and-arguments-preserved
[[ $(jq_single_artifact -cr '.status' "$fixture_dir/pass.json") == PASS ]] ||
  fixture_fail 'projection output changed'
pass_case projection-output-preserved
if jq_single_artifact -n 'true' "$fixture_dir/pass-pass.json" >/dev/null 2>&1; then
  fixture_fail 'downstream successful jq masked the failed single-document stage'
fi
pass_case upstream-parse-failure-retained-by-pipefail

# Extract the actual JSONL schedule predicate. Multiple records remain valid;
# ordinary JSON protection must not be applied to JSONL aggregators.
schedule_filter=$(awk '
  /^elif ! jq -se/ {capture=1; next}
  capture && /^  . "\$schedule_file"/ {exit}
  capture && /^    --argjson/ {next}
  capture {print}
' "$validator")
[[ "$schedule_filter" == *'def validBase:'* && "$schedule_filter" == *'$faults'* ]] ||
  fixture_fail 'actual JSONL schedule predicate not found'
jq -cn '[range(1;4) | {schemaVersion:1,type:"periodic",ordinal:.,elapsedSeconds:(.*21600),observedAt:"2026-10-13T00:00:00Z"}] + [{schemaVersion:1,type:"fault",ordinal:1,elapsedSeconds:21600,observedAt:"2026-10-13T00:00:00Z"}] | .[]' >"$fixture_dir/schedule.jsonl"
jq -se --argjson expectedPeriodicCount 3 --argjson expectedFaultCount 1 \
  "$schedule_filter" "$fixture_dir/schedule.jsonl" >/dev/null || fixture_fail 'multi-record JSONL rejected'
pass_case actual-schedule-jsonl-four-records-accepted

check_config 86400 1 1 '24h-one-sample-rejected'
check_config 86400 1332 1 '24h-1332-rejected'
check_config 86400 1333 0 '24h-1333-accepted'
check_config 86400 1334 0 '24h-stricter-sample-count-accepted'
check_config 259200 3999 1 '72h-3999-rejected'
check_config 259200 4000 0 '72h-4000-accepted'

# Exercise the real residual predicate and its ordinary-JSON read path with
# real auxiliary files. The latter have independent strict entries, as they
# do in the validator before its cross-artifact --slurpfile comparisons.
residual_filter=$(awk '
  /^    if ! jq_single_artifact -e --slurpfile soak / {capture=1; next}
  capture && /^    . "\$checked_residuals"/ {exit}
  capture {print}
' "$validator")
[[ "$residual_filter" == *'def zero_database:'* && "$residual_filter" == *'.queueTotals.archiveCompleted'* ]] ||
  fixture_fail 'actual strict residual predicate not found'
write_config 86400 1333
jq -n '{configuration:{tenants:[range(0;8) | "acceptance-0" + tostring]}}' >"$fixture_dir/soak.json"
require_json config-auxiliary "$fixture_dir/config.json" 'type == "object"' >/dev/null
require_json soak-auxiliary "$fixture_dir/soak.json" 'type == "object"' >/dev/null
jq -n --slurpfile config "$fixture_dir/config.json" --slurpfile soak "$fixture_dir/soak.json" '
  ($soak[0].configuration.tenants | map(sub("^acceptance-";"acceptance_tenant_")) + ["storage_single"]) as $databases |
  {scenario:"final-residual-assertions",status:"PASS",
   databases:[$databases[] | {database:.,activeTus:0,tusChunks:0,multipartUploads:0,
     multipartParts:0,multipartLeases:0,vectorDeletionIntents:0,vectorRecallBuckets:0,
     vectorRecallIndexes:0,vectorPhysicalRelations:0,loadObjects:0,probeBuckets:0,
     icebergActiveCatalogs:0,icebergTombstones:0,icebergNamespaces:0,icebergTables:0,
     icebergReservations:0,icebergUsedSlots:0}],
   vectorPhysical:{database:"storage_vectors",relations:0,relationNames:[]},
   provider:{objectFiles:0,warehouseFiles:0},
   hotQueues:([$databases[],"control"] | map({key:.,value:{}}) | from_entries),
   queueLimits:($config[0].queueLimits | {maxCompleted,maxArchiveCompleted}),
   queueTotals:{bad:0,completed:0,archiveCompleted:0}}
' >"$fixture_dir/residual-pass.json"
jq '.databases[0].loadObjects=1' "$fixture_dir/residual-pass.json" >"$fixture_dir/residual-fail.json"
jq -cn --slurpfile bad "$fixture_dir/residual-fail.json" --slurpfile good "$fixture_dir/residual-pass.json" \
  '$bad[0],$good[0]' >"$fixture_dir/residual-fail-pass.json"
check_residual() {
  local label=$1 file=$2 expected_rc=$3 actual_rc=0
  jq_single_artifact -e --slurpfile soak "$fixture_dir/soak.json" --slurpfile config "$fixture_dir/config.json" \
    "$residual_filter" "$file" >/dev/null 2>&1 || actual_rc=$?
  if [[ "$expected_rc" == 0 ]]; then
    [[ "$actual_rc" == 0 ]] || fixture_fail "$label: valid residual rejected ($actual_rc)"
  else
    [[ "$actual_rc" != 0 ]] || fixture_fail "$label: invalid residual accepted"
  fi
  pass_case "$label"
}
check_residual actual-residual-clean-accepted "$fixture_dir/residual-pass.json" 0
check_residual actual-residual-load-object-rejected "$fixture_dir/residual-fail.json" 1
check_residual actual-residual-fail-then-clean-rejected "$fixture_dir/residual-fail-pass.json" 1

printf 'validate-run-artifact-test: PASS (%s cases)\n' "$case_count"
