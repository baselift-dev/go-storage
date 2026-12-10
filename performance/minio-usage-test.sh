#!/usr/bin/env bash
set -Eeuo pipefail

# Local-only Compose double. No Docker command or live acceptance lock is used.
if [[ ${1:-} == --mock-compose ]]; then
  shift
  [[ $# == 10 && $1 == exec && $2 == -T && $3 == minio && $4 == timeout &&
     $5 == --signal=TERM && $6 == --kill-after=0.1s && $8 == sh && $9 == -c &&
     ${10} == 'LC_ALL=C du -sb /data' ]] || {
    printf 'unexpected Compose/inner-timeout arguments\n' >&2; exit 64;
  }
  attempt=0
  [[ ! -s "$MINIO_USAGE_TEST_STATE" ]] || read -r attempt <"$MINIO_USAGE_TEST_STATE"
  attempt=$((attempt+1))
  printf '%s\n' "$attempt" >"$MINIO_USAGE_TEST_STATE"
  case $MINIO_USAGE_TEST_MODE in
    complete) printf '12345\t/data\n' ;;
    transient)
      if ((attempt <= 3)); then
        printf '999\t/data\n'
        printf "du: cannot access '/data/.minio.sys/tmp/deleted': No such file or directory\n" >&2
        exit 1
      fi
      printf '12345\t/data\n'
      ;;
    persistent-partial)
      printf '999\t/data\n'
      printf "du: cannot access '/data/deleted': No such file or directory\n" >&2
      exit 1
      ;;
    permission)
      printf '999\t/data\n'
      printf 'du: /data: Permission denied token=fixture-secret Bearer fixture-token\n' >&2
      exit 1
      ;;
    permission-long)
      printf '999\t/data\n'
      printf 'du: Permission denied %06000d token=fixture-secret Bearer fixture-token\n' 0 >&2
      exit 1
      ;;
    io)
      printf '999\t/data\n'
      printf 'du: /data: Input/output error\n' >&2
      exit 1
      ;;
    malformed) printf '12345\t/data\n67890\t/data\n' ;;
    wrong-path) printf '12345\t/data/partial\n' ;;
    empty) : ;;
    truncated) printf '12345\t/data' ;;
    overflow) printf '9007199254740992\t/data\n' ;;
    negative) printf '%s\n' '-1 /data' ;;
    stderr-success)
      printf '12345\t/data\n'
      printf 'du: unexplained warning\n' >&2
      ;;
    timeout)
      # Exercise the actual inner timeout, not merely a mocked exit code.
      exec timeout "$5" "$6" "$7" sh -c 'sleep 30'
      ;;
    *) printf 'unknown fixture mode\n' >&2; exit 64 ;;
  esac
  exit 0
fi

script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
test_tmpdir=$(mktemp -d)
trap 'rm -rf -- "$test_tmpdir"' EXIT
helper=$script_dir/minio-usage.sh
passed=0

run_case() {
  local mode=$1 expected_status=$2 expected_class=$3 budget=${4:-1}
  local rc=0 stdout started ended
  started=$(date +%s%3N)
  stdout=$(MINIO_USAGE_TEST_STATE="$test_tmpdir/$mode.state" MINIO_USAGE_TEST_MODE="$mode" \
    "$helper" --timeout-seconds "$budget" --diagnostics-file "$test_tmpdir/$mode.json" \
    -- bash "$script_dir/minio-usage-test.sh" --mock-compose) || rc=$?
  ended=$(date +%s%3N)
  jq -e --arg status "$expected_status" --arg errorClass "$expected_class" --argjson budget "$budget" '
    .schemaVersion == 1 and .status == $status and
    .source == "du -sb /data" and .metric == "apparent-tree-bytes" and
    .timeoutSeconds == $budget and .maxAttempts == 32 and
    (.durationMs >= 0 and .durationMs <= ($budget*1000+150)) and
    (.attempts | length >= 1 and length <= 32) and
    all(.attempts[]; .durationMs >= 0 and
      (.exitCode | type == "number") and (.stderrTail | type == "string" and length <= 4096)) and
    (if $status == "PASS" then .bytes == 12345 and .exitCode == 0 and .errorClass == null
      else .bytes == null and .errorClass == $errorClass end)
  ' "$test_tmpdir/$mode.json" >/dev/null || {
    printf 'minio-usage-test: invalid envelope for %s\n' "$mode" >&2
    jq . "$test_tmpdir/$mode.json" >&2
    return 1
  }
  jq -L "$script_dir" -e 'include "acceptance-evidence"; valid_minio_collection' \
    "$test_tmpdir/$mode.json" >/dev/null || {
    printf 'minio-usage-test: shared validator rejected %s envelope\n' "$mode" >&2
    return 1
  }
  if [[ "$expected_status" == PASS ]]; then
    [[ $rc == 0 && "$stdout" == 12345 ]]
  else
    [[ $rc == 1 && -z "$stdout" ]]
  fi
  ((ended-started <= budget*1000+300)) || {
    printf 'minio-usage-test: %s exceeded deadline: %d ms\n' "$mode" "$((ended-started))" >&2
    return 1
  }
  passed=$((passed+1))
}

run_case complete PASS ''
run_case transient PASS '' 2
jq -e '.attempts | length == 4 and
  (.[0:3] | all(.exitCode == 1 and .stdoutShapeValid == true and .errorClass == "vanished-path")) and
  .[3].exitCode == 0' "$test_tmpdir/transient.json" >/dev/null
run_case persistent-partial FAIL vanished-path
jq -e '.attempts | length > 3 and all(.exitCode == 1 and .stdoutShapeValid == true)' \
  "$test_tmpdir/persistent-partial.json" >/dev/null
run_case permission FAIL permission
! rg -q 'fixture-secret|fixture-token' "$test_tmpdir/permission.json"
jq -e '.attempts | length == 1' "$test_tmpdir/permission.json" >/dev/null
run_case permission-long FAIL permission
! rg -q 'fixture-secret|fixture-token' "$test_tmpdir/permission-long.json"
run_case io FAIL io
for mode in malformed wrong-path empty truncated overflow negative stderr-success; do
  run_case "$mode" FAIL invalid-output
done
run_case timeout FAIL timeout
jq -e '.attempts | all(.exitCode == 124 or .exitCode == 137 or .exitCode == 143)' \
  "$test_tmpdir/timeout.json" >/dev/null
run_case persistent-partial FAIL vanished-path 10
jq -e '(.attempts | length) == 32 and .durationMs < 10000' \
  "$test_tmpdir/persistent-partial.json" >/dev/null

printf 'minio-usage-test: PASS (%d cases; no live Docker or services)\n' "$passed"

# Reject forged PASS evidence even when its numeric aggregate looks plausible.
envelope_rejections=0
for mutation in \
  'del(.schemaVersion)' 'del(.startedAt)' 'del(.timeoutSeconds)' 'del(.durationMs)' \
  'del(.maxAttempts)' 'del(.bytes)' 'del(.errorClass)' 'del(.attempts[0].stderrTail)' \
  'del(.attempts[0].durationMs)' 'del(.attempts[0].ordinal)' \
  '.attempts=[]' '.exitCode=1' '.attempts[0].exitCode=1' \
  '.attempts[0].stdoutShapeValid=false' '.attempts[0].stderrTail="warning"' \
  '.attempts[0].ordinal=2' '.durationMs=(.timeoutSeconds*1000+1)' \
  '.attempts[0].durationMs=(.durationMs+1)' '.bytes=1.5' \
  '.status="FAIL"' \
  '.attempts[0].ordinal=2 | .attempts=[{ordinal:1,exitCode:1,durationMs:0,
    stdoutShapeValid:true,errorClass:"permission",stderrTail:"Permission denied"}]+.attempts'; do
  jq "$mutation" "$test_tmpdir/complete.json" >"$test_tmpdir/forged.json"
  if jq -L "$script_dir" -e 'include "acceptance-evidence"; valid_minio_collection' \
      "$test_tmpdir/forged.json" >/dev/null 2>&1; then
    printf 'minio-usage-test: accepted forged envelope: %s\n' "$mutation" >&2
    exit 1
  fi
  envelope_rejections=$((envelope_rejections+1))
done
jq '{minioBytes:.bytes,minioCollection:.,faultWindow:false,activeDependencies:[],collectionErrors:[]}' \
  "$test_tmpdir/complete.json" >"$test_tmpdir/sample.json"
jq -L "$script_dir" -e 'include "acceptance-evidence"; valid_minio_usage_sample' \
  "$test_tmpdir/sample.json" >/dev/null
for mutation in 'del(.minioCollection)' 'del(.minioBytes)' '.minioBytes+=1' \
  '.minioCollection.status="FAIL" | .minioBytes=null'; do
  jq "$mutation" "$test_tmpdir/sample.json" >"$test_tmpdir/forged-sample.json"
  if jq -L "$script_dir" -e 'include "acceptance-evidence"; valid_minio_usage_sample' \
      "$test_tmpdir/forged-sample.json" >/dev/null 2>&1; then
    printf 'minio-usage-test: accepted inconsistent sample: %s\n' "$mutation" >&2
    exit 1
  fi
  envelope_rejections=$((envelope_rejections+1))
done
printf 'minio-usage-test: PASS (%d forged/missing-field evidence cases rejected)\n' "$envelope_rejections"
