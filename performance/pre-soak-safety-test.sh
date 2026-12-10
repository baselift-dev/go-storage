#!/usr/bin/env bash

# This script doubles as a deliberately failing Docker CLI for the watchdog
# regression below. Gating it on both the environment and symlink basename
# prevents the test double from being selected by a normal invocation.
if [[ ${PRE_SOAK_SAFETY_MOCK_DOCKER:-} == 1 && $(basename -- "$0") == docker ]]; then
  set -euo pipefail
  if [[ ${1:-} == info ]]; then
    printf '/\n'
    exit 0
  fi
  if [[ ${1:-} == inspect ]]; then
    jq -cn '
      ["postgres","minio","iceberg-rest","api-a","api-b","single","worker"] as $services |
      [$services | to_entries[] |
        {Id:(("0000000000000000000000000000000000000000000000000000000000000000" +
          ((.key + 1) | tostring))[-64:]),RestartCount:0,
         Config:{Labels:{"com.docker.compose.project":"go-storage-acceptance",
           "com.docker.compose.service":.value}},
         State:{Status:"running",Running:true,Paused:false,Dead:false,
           Health:{Status:"healthy"},OOMKilled:false}}]
    '
    exit 0
  fi
  if [[ ${1:-} == exec ]]; then
    case ${PRE_SOAK_SAFETY_MOCK_MODE:-database-failure} in
      database-failure)
        printf '%s\n' \
          'WATCHDOG_DATABASE_FAILURE database=acceptance_tenant_03 exitCode=42 queue collector failed token=super-secret Bearer abcdefghijklmnop.qrstuvwxyzABCDEF.0123456789abcdef' >&2
        exit 42
        ;;
      timeout)
        exit 124
        ;;
      invalid-output)
        printf '%s\n' '{"database":"control","created":0}'
        exit 0
        ;;
      hang)
        if [[ -n ${PRE_SOAK_SAFETY_READY_FILE:-} ]]; then
          ready_tmp=$PRE_SOAK_SAFETY_READY_FILE.$$.tmp
          ps -o pgid= -p "$$" | tr -d '[:space:]' >"$ready_tmp"
          mv -- "$ready_tmp" "$PRE_SOAK_SAFETY_READY_FILE"
        fi
        sleep 30
        exit 0
        ;;
      remote-143-fault)
        marker=${ACCEPTANCE_FAULT_MARKER:?fault marker is required for remote 143 regression}
        marker_tmp=$marker.$$.tmp
        jq -n --arg startedAt "$(date -u +%Y-%m-%dT%H:%M:%SZ)" --argjson pid "$$" \
          '{owner:"fault-postgres-s3",activeDependencies:["postgres"],startedAt:$startedAt,pid:$pid}' \
          >"$marker_tmp"
        mv -- "$marker_tmp" "$marker"
        exit 143
        ;;
      forbid-exec)
        printf 'queue collector unexpectedly ran during PostgreSQL fault\n' >&2
        exit 97
        ;;
      transient-container-list|always-empty-container-list)
        jq -cn '
          ["control","acceptance_tenant_00","acceptance_tenant_01",
           "acceptance_tenant_02","acceptance_tenant_03","acceptance_tenant_04",
           "acceptance_tenant_05","acceptance_tenant_06","acceptance_tenant_07",
           "storage_single"] |
          .[] | {database:.,created:0,retry:0,active:0,completed:0,failed:0,
            cancelled:0,archiveCompleted:0,archiveFailed:0,
            archiveCancelled:0,deadLetter:0}
        '
        exit 0
        ;;
      *)
        printf 'unknown mock mode\n' >&2
        exit 64
        ;;
    esac
  fi
  if [[ ${1:-} == compose ]]; then
    for ((argument = 1; argument <= $#; argument++)); do
      if [[ ${!argument} == ps ]]; then
        if [[ ${PRE_SOAK_SAFETY_MOCK_MODE:-} == always-empty-container-list ]]; then
          # A persistently empty project must still fail after the bounded
          # retries; this guards against turning the transient workaround into
          # an availability blind spot.
          exit 0
        fi
        if [[ ${PRE_SOAK_SAFETY_MOCK_MODE:-} == transient-container-list ]]; then
          state_file=${PRE_SOAK_SAFETY_CONTAINER_LIST_STATE:?container-list state file is required}
          if [[ ! -s "$state_file" ]]; then
            printf 'empty\n' >"$state_file"
            # Reproduce a transient Docker/Compose empty result. The
            # watchdog must retry and observe the project on its next probe.
            exit 0
          fi
        fi
        jq -nr 'range(1;8) |
          ("0000000000000000000000000000000000000000000000000000000000000000" +
           tostring)[-64:]'
        exit 0
      fi
    done
  fi
  printf 'unexpected mock docker invocation\n' >&2
  exit 64
fi

set -Eeuo pipefail

script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
tmpdir=$(mktemp -d)
signal_pid=
nested_signal_pgid=
signal_watch_pid=
safety_cleanup() {
  local pgid
  set +e
  for pgid in "$nested_signal_pgid" "$signal_pid"; do
    if [[ "$pgid" =~ ^[0-9]+$ ]] && ((pgid > 1)); then
      kill -TERM -- "-$pgid" >/dev/null 2>&1 || true
    fi
  done
  [[ "$signal_watch_pid" =~ ^[0-9]+$ ]] && kill "$signal_watch_pid" >/dev/null 2>&1 || true
  sleep 0.1
  for pgid in "$nested_signal_pgid" "$signal_pid"; do
    if [[ "$pgid" =~ ^[0-9]+$ ]] && ((pgid > 1)); then
      kill -KILL -- "-$pgid" >/dev/null 2>&1 || true
    fi
  done
  rm -rf -- "$tmpdir"
}
trap safety_cleanup EXIT INT TERM

validator=$script_dir/validate-pre-soak-watchdog.sh
valid=$tmpdir/valid.jsonl
short=$tmpdir/short.jsonl
low_disk=$tmpdir/low-disk.jsonl
invalid_marker=$tmpdir/invalid-marker.jsonl
valid_fault=$tmpdir/valid-fault.jsonl
restart_drift=$tmpdir/restart-drift.jsonl
forged_queue_totals=$tmpdir/forged-queue-totals.jsonl

jq -cn '
  ["postgres","minio","iceberg-rest","api-a","api-b","single","worker"] as $services |
  ["control","acceptance_tenant_00","acceptance_tenant_01","acceptance_tenant_02",
   "acceptance_tenant_03","acceptance_tenant_04","acceptance_tenant_05",
   "acceptance_tenant_06","acceptance_tenant_07","storage_single"] as $databases |
  range(0;1400) as $sample |
  {schemaVersion:2,timestamp:((1798761600 + ($sample * 6)) | todateiso8601),status:"PASS",
   minFreeBytes:5368709120,faultMarker:null,
   filesystems:[{label:"workspace",path:"/acceptance",device:"/dev/test",
     totalBytes:322122547200,usedBytes:107374182400,availableBytes:214748364800,
     usedPercent:34,availableInodes:1000000}],
   containerStates:[$services | to_entries[] |
     {service:.value,containerID:(("0000000000000000000000000000000000000000000000000000000000000000" +
       ((.key + 1) | tostring))[-64:]),restartCount:0,status:"running",running:true,
      paused:false,dead:false,health:"healthy",oomKilled:false}],
   queueLimits:{maxCreatedRetry:4096,maxActive:512,maxCompleted:12032,
     maxArchiveCompleted:160384,maxFailedCancelledDeadLetter:0},
   queueCollection:{status:"PASS",errorClass:null,
     startedAt:((1798761600 + ($sample * 6)) | todateiso8601),
     endedAt:((1798761600 + ($sample * 6)) | todateiso8601),durationMs:300,
     timeoutSeconds:10,statementTimeoutMs:5000,lockTimeoutMs:1000,parallelism:4,
     exitCode:0,validationExitCode:0,expectedRows:10,observedRows:10,
     expectedDatabases:($databases|sort),observedDatabases:($databases|sort),
     failedDatabases:[],stderrTail:""},
   queueDatabases:[$databases[] | {database:.,created:0,retry:0,active:0,completed:0,
     failed:0,cancelled:0,archiveCompleted:0,archiveFailed:0,archiveCancelled:0,deadLetter:0}],
   queueTotals:{created:0,retry:0,active:0,completed:0,failed:0,cancelled:0,
     archiveCompleted:0,archiveFailed:0,archiveCancelled:0,deadLetter:0},errors:[]}
' >"$valid"

head -n 2 "$valid" >"$short"
jq -c 'if input_line_number == 700 then .filesystems[0].availableBytes=1 else . end' \
  "$valid" >"$low_disk"
jq -c 'if input_line_number == 700 then
    .faultMarker={activeDependencies:["postgres"]} |
    (.containerStates[] | select(.service == "postgres")) +=
      {status:"exited",running:false,health:"unhealthy"}
  else . end' "$valid" >"$invalid_marker"
jq -c 'if input_line_number == 700 then
    .faultMarker={activeDependencies:["postgres"],owner:"fault-postgres-s3",
      startedAt:.timestamp,pid:4242} |
    (.containerStates[] | select(.service == "postgres")) +=
      {status:"exited",running:false,health:"unhealthy"}
  else . end' "$valid" >"$valid_fault"
jq -c 'if input_line_number == 700 then
    (.containerStates[] | select(.service == "api-a")).restartCount=1
  else . end' "$valid" >"$restart_drift"
jq -c 'if input_line_number == 700 then .queueDatabases[0].completed=999999999 else . end' \
  "$valid" >"$forged_queue_totals"

ACCEPTANCE_WATCHDOG_MIN_SAMPLES=1 ACCEPTANCE_WATCHDOG_MIN_COVERAGE_SECONDS=1 \
  ACCEPTANCE_WATCHDOG_MAX_GAP_SECONDS=999 \
  "$validator" "$valid" "$tmpdir/valid-result.json"
jq -e '
  .status == "PASS" and .samples == 1400 and .minimumSamples == 1400 and
  .minimumCoverageSeconds == 7400 and .maximumGapSeconds == 15
' "$tmpdir/valid-result.json" >/dev/null
"$validator" "$valid_fault" "$tmpdir/valid-fault-result.json"

expect_rejected() {
  local label=$1 input=$2
  if ACCEPTANCE_WATCHDOG_MIN_SAMPLES=1 ACCEPTANCE_WATCHDOG_MIN_COVERAGE_SECONDS=1 \
      ACCEPTANCE_WATCHDOG_MAX_GAP_SECONDS=999 \
      "$validator" "$input" "$tmpdir/$label-result.json" >/dev/null 2>&1; then
    printf 'pre-soak-safety-test: validator accepted %s\n' "$label" >&2
    return 1
  fi
}

expect_rejected short "$short"
expect_rejected low-disk "$low_disk"
expect_rejected invalid-marker "$invalid_marker"
expect_rejected restart-drift "$restart_drift"
expect_rejected forged-queue-totals "$forged_queue_totals"

# Reproduce the original failure mode: the bounded queue command exits
# non-zero and emits no stdout. The watchdog must append one parseable failed
# sample with literal null metrics and sanitized diagnostics before exiting.
mock_bin=$tmpdir/mock-bin
mkdir -p -- "$mock_bin"
ln -s -- "$script_dir/pre-soak-safety-test.sh" "$mock_bin/docker"
watchdog_baseline=$tmpdir/watchdog-baseline.json
watchdog_tenants=$tmpdir/watchdog-tenants.json
watchdog_output=
watchdog_stderr=
watchdog_rc=
watchdog_collector_pgid_file=
jq -cn '
  ["postgres","minio","iceberg-rest","api-a","api-b","single","worker"] as $services |
  {baseline:($services | to_entries | map({key:.value,value:{
    containerID:(("0000000000000000000000000000000000000000000000000000000000000000" +
      ((.key + 1) | tostring))[-64:]),restartCount:0}}) | from_entries)}
' >"$watchdog_baseline"
jq -cn '[range(0;8) | {database:("acceptance_tenant_0" + tostring)}]' >"$watchdog_tenants"
run_mock_watchdog() {
  local mode=$1 label=$2 marker=${3:-$tmpdir/no-fault-marker.json} watch_seconds=${4:-30}
  local collector_watch_pid
  local container_list_state=$tmpdir/watchdog-$label.container-list.state
  watchdog_output=$tmpdir/watchdog-$label.jsonl
  watchdog_stderr=$tmpdir/watchdog-$label.stderr
  watchdog_collector_pgid_file=$tmpdir/watchdog-$label.collector-pgid
  sleep "$watch_seconds" &
  collector_watch_pid=$!
  set +e
  PATH="$mock_bin:$PATH" PRE_SOAK_SAFETY_MOCK_DOCKER=1 PRE_SOAK_SAFETY_MOCK_MODE="$mode" \
    PRE_SOAK_SAFETY_READY_FILE="$watchdog_collector_pgid_file" \
    PRE_SOAK_SAFETY_CONTAINER_LIST_STATE="$container_list_state" \
    ACCEPTANCE_COMPOSE_FILE="$tmpdir/compose.yaml" \
    ACCEPTANCE_OUTPUT="$watchdog_output" ACCEPTANCE_WATCH_PID="$collector_watch_pid" \
    ACCEPTANCE_CONTAINER_BASELINE="$watchdog_baseline" ACCEPTANCE_FAULT_MARKER="$marker" \
    ACCEPTANCE_TENANTS_FILE="$watchdog_tenants" ACCEPTANCE_MIN_FREE_BYTES=1 \
    ACCEPTANCE_QUEUE_MAX_COMPLETED=12032 ACCEPTANCE_QUEUE_MAX_ARCHIVE_COMPLETED=160384 \
    "$script_dir/pre-soak-watchdog.sh" >"$tmpdir/watchdog-$label.stdout" 2>"$watchdog_stderr"
  watchdog_rc=$?
  set -e
  kill "$collector_watch_pid" >/dev/null 2>&1 || true
  wait "$collector_watch_pid" 2>/dev/null || true
}

# A single empty Compose response must be retried without creating a failed
# watchdog sample or terminating the soak supervisor.
run_mock_watchdog transient-container-list transient-container-list "$tmpdir/no-transient-fault-marker.json" 2
[[ "$watchdog_rc" == 0 && $(awk 'END {print NR+0}' "$watchdog_output") -ge 1 ]]
jq -se 'all(.[]; .status == "PASS" and .errors == [] and
  (.containerStates | length) == 7)' "$watchdog_output" >/dev/null

run_mock_watchdog always-empty-container-list persistent-empty "$tmpdir/no-persistent-empty-fault-marker.json" 2
[[ "$watchdog_rc" == 1 && $(awk 'END {print NR+0}' "$watchdog_output") == 1 ]]
jq -e '.status == "FAIL" and (.errors | index("container-list-empty")) != null' \
  "$watchdog_output" >/dev/null

run_mock_watchdog database-failure failure
[[ "$watchdog_rc" == 1 ]]
[[ $(awk 'END {print NR+0}' "$watchdog_output") == 1 ]]
jq -e '
  .status == "FAIL" and .queueDatabases == null and .queueTotals == null and
  .schemaVersion == 2 and .queueCollection.status == "EXEC_ERROR" and
  .queueCollection.errorClass == "command" and .queueCollection.exitCode == 42 and
  .queueCollection.validationExitCode == null and
  .queueCollection.timeoutSeconds == 10 and .queueCollection.statementTimeoutMs == 5000 and
  .queueCollection.lockTimeoutMs == 1000 and .queueCollection.parallelism == 4 and
  .queueCollection.failedDatabases == [{database:"acceptance_tenant_03",exitCode:42}] and
  (.queueCollection.stderrTail | contains("token=[REDACTED] Bearer [REDACTED]")) and
  (.errors | index("queue-metrics")) != null and
  (.errors | index("queue-metrics-class:command")) != null and
  (.errors | index("queue-metrics-exit:42")) != null and
  (.errors | index("queue-metrics-validation-exit:null")) != null
' "$watchdog_output" >/dev/null
! rg -q 'super-secret|abcdefghijklmnop|qrstuvwxyzABCDEF|0123456789abcdef' \
  "$watchdog_output" "$watchdog_stderr"

run_mock_watchdog timeout timeout
[[ "$watchdog_rc" == 1 && $(awk 'END {print NR+0}' "$watchdog_output") == 1 ]]
jq -e '
  .status == "FAIL" and .queueDatabases == null and .queueTotals == null and
  .queueCollection.status == "EXEC_ERROR" and .queueCollection.errorClass == "timeout" and
  .queueCollection.exitCode == 124 and
  (.errors | index("queue-metrics-class:timeout")) != null
' "$watchdog_output" >/dev/null

run_mock_watchdog hang natural-timeout
[[ "$watchdog_rc" == 1 && $(awk 'END {print NR+0}' "$watchdog_output") == 1 ]]
jq -e '
  .status == "FAIL" and .queueCollection.status == "EXEC_ERROR" and
  .queueCollection.errorClass == "timeout" and .queueCollection.exitCode == 124 and
  .queueCollection.durationMs >= 9900 and .queueCollection.durationMs <= 12000
' "$watchdog_output" >/dev/null
natural_timeout_pgid=$(cat "$watchdog_collector_pgid_file")
[[ "$natural_timeout_pgid" =~ ^[0-9]+$ && "$natural_timeout_pgid" -gt 1 ]]
! ps -eo pgid=,stat= | awk -v target="$natural_timeout_pgid" '
  $1 == target && $2 !~ /^Z/ {found=1} END {exit(found ? 0 : 1)}
'

run_mock_watchdog invalid-output invalid-output
[[ "$watchdog_rc" == 1 && $(awk 'END {print NR+0}' "$watchdog_output") == 1 ]]
jq -e '
  .status == "FAIL" and .queueDatabases == null and .queueTotals == null and
  .queueCollection.status == "INVALID_OUTPUT" and
  .queueCollection.errorClass == "invalid-output" and .queueCollection.exitCode == 0 and
  .queueCollection.observedRows == 1 and
  (.errors | index("queue-metrics-class:invalid-output")) != null
' "$watchdog_output" >/dev/null

postgres_fault_marker=$tmpdir/postgres-fault.json
jq -n --arg startedAt "$(date -u +%Y-%m-%dT%H:%M:%SZ)" --argjson pid "$$" \
  '{owner:"fault-postgres-s3",activeDependencies:["postgres"],startedAt:$startedAt,pid:$pid}' \
  >"$postgres_fault_marker"
run_mock_watchdog forbid-exec postgres-fault "$postgres_fault_marker" 2
[[ "$watchdog_rc" == 0 && $(awk 'END {print NR+0}' "$watchdog_output") -ge 1 ]]
jq -se '
  all(.[]; .status == "PASS" and .errors == [] and .queueDatabases == null and
    .queueTotals == null and .queueCollection.status == "SKIPPED_POSTGRES_FAULT" and
    .queueCollection.exitCode == null and .queueCollection.observedRows == 0)
' "$watchdog_output" >/dev/null

# A docker exec that independently returns 143 while a declared PostgreSQL
# fault begins is not an orchestrator TERM. It must be converted to a legal
# skipped sample and the watchdog must remain healthy.
race_fault_marker=$tmpdir/postgres-fault-race.json
run_mock_watchdog remote-143-fault remote-143-fault "$race_fault_marker" 2
[[ "$watchdog_rc" == 0 && $(awk 'END {print NR+0}' "$watchdog_output") -ge 1 ]]
jq -se '
  all(.[]; .status == "PASS" and .errors == [] and .queueDatabases == null and
    .queueTotals == null and .queueCollection.status == "SKIPPED_POSTGRES_FAULT" and
    .queueCollection.exitCode == null)
' "$watchdog_output" >/dev/null

# An orderly TERM during queue collection must propagate as 143, leave no
# partial JSON record, and reap the collector process group.
signal_output=$tmpdir/watchdog-signal.jsonl
signal_stderr=$tmpdir/watchdog-signal.stderr
signal_ready=$tmpdir/watchdog-signal.ready
sleep 30 &
signal_watch_pid=$!
set +e
PATH="$mock_bin:$PATH" PRE_SOAK_SAFETY_MOCK_DOCKER=1 PRE_SOAK_SAFETY_MOCK_MODE=hang \
  PRE_SOAK_SAFETY_READY_FILE="$signal_ready" \
  ACCEPTANCE_COMPOSE_FILE="$tmpdir/compose.yaml" ACCEPTANCE_OUTPUT="$signal_output" \
  ACCEPTANCE_WATCH_PID="$signal_watch_pid" ACCEPTANCE_CONTAINER_BASELINE="$watchdog_baseline" \
  ACCEPTANCE_FAULT_MARKER="$tmpdir/no-fault-marker.json" ACCEPTANCE_TENANTS_FILE="$watchdog_tenants" \
  ACCEPTANCE_MIN_FREE_BYTES=1 ACCEPTANCE_QUEUE_MAX_COMPLETED=12032 \
  ACCEPTANCE_QUEUE_MAX_ARCHIVE_COMPLETED=160384 \
  setsid timeout --foreground --signal=TERM --kill-after=2s 1m env \
    "$script_dir/pre-soak-watchdog.sh" >"$tmpdir/watchdog-signal.stdout" 2>"$signal_stderr" &
signal_pid=$!
set -e
for _ in $(seq 1 100); do
  if [[ -s "$signal_ready" ]]; then
    nested_signal_pgid=$(cat "$signal_ready")
    if [[ "$nested_signal_pgid" =~ ^[0-9]+$ ]] && ((nested_signal_pgid > 1)); then
      break
    fi
    nested_signal_pgid=
  fi
  kill -0 "$signal_pid" >/dev/null 2>&1 || break
  sleep 0.05
done
[[ "$nested_signal_pgid" =~ ^[0-9]+$ ]] && ((nested_signal_pgid > 1))
kill -TERM -- "-$signal_pid"
set +e
wait "$signal_pid"
signal_rc=$?
set -e
kill "$signal_watch_pid" >/dev/null 2>&1 || true
wait "$signal_watch_pid" 2>/dev/null || true
[[ "$signal_rc" == 143 ]]
if [[ -s "$signal_output" ]]; then
  jq -se 'all(.[]; type == "object")' "$signal_output" >/dev/null
fi
! ps -eo pgid=,stat= | awk -v target="$signal_pid" '
  $1 == target && $2 !~ /^Z/ {found=1} END {exit(found ? 0 : 1)}
'
! ps -eo pgid=,stat= | awk -v target="$nested_signal_pgid" '
  $1 == target && $2 !~ /^Z/ {found=1} END {exit(found ? 0 : 1)}
'
! pgrep -f -- "$mock_bin/docker exec" >/dev/null
signal_pid=
nested_signal_pgid=
signal_watch_pid=

# Loading run.sh as a library is side-effect free. Exercise the same run_managed
# watchdog branch used by capacity and every pre-soak scenario.
# shellcheck source=run.sh
source "$script_dir/run.sh"
failure_code=0
failed_managed_pgid=
managed_pgid=
pipeline_failure() {
  failure_code=$1
  failed_managed_pgid=$managed_pgid
}

bash -c 'sleep 0.2; exit 37' &
watchdog_pid=$!
export watchdog_pid
export supervise_watchdog=true
export supervise_heartbeat=false
export supervise_sampler=false
set +e
ACCEPTANCE_MANAGED_POLL_SECONDS=0.05 run_managed watchdog-supervision-negative 10s sleep 30
managed_rc=$?
set -e
[[ "$managed_rc" == 37 && "$failure_code" == 37 && "$failed_managed_pgid" =~ ^[0-9]+$ ]]
! process_group_is_alive "$failed_managed_pgid"

printf 'pre-soak-safety-test: PASS\n'
