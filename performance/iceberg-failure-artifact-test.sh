#!/usr/bin/env bash

# The real serializer is extracted below; no acceptance startup, lock, Docker,
# HTTP or database is used. This executable also supplies a private jq double.
if [[ ${ICEBERG_FAILURE_FIXTURE:-} == 1 && ${0##*/} == jq ]]; then
  case ${ICEBERG_FAILURE_MODE:-pass} in
    fail) exit 42 ;;
    timeout)
      printf '%s\n' "$$" >"${ICEBERG_FAILURE_FIXTURE_DIR:?}/jq.pid"
      exec sleep 30
      ;;
  esac
  exec "${ICEBERG_FAILURE_REAL_JQ:?}" "$@"
fi

set -Eeuo pipefail
[[ $# == 0 ]] || { echo 'Usage: bash performance/iceberg-failure-artifact-test.sh' >&2; exit 2; }
script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
fixture_dir=$(mktemp -d /tmp/go-storage-iceberg-failure-test.XXXXXX)
cleanup_fixture() {
  [[ "$fixture_dir" == /tmp/go-storage-iceberg-failure-test.* && -d "$fixture_dir" ]] || return
  rm -rf -- "$fixture_dir"
}
trap cleanup_fixture EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
fail() { printf 'FAIL: %s\n' "$*" >&2; exit 1; }
case_count=0
pass() { case_count=$((case_count + 1)); printf 'PASS: %s\n' "$1"; }
real_jq=$(command -v jq)
mkdir "$fixture_dir/bin"
ln -s "$(realpath -e -- "${BASH_SOURCE[0]}")" "$fixture_dir/bin/jq"
export ICEBERG_FAILURE_FIXTURE=1 ICEBERG_FAILURE_FIXTURE_DIR="$fixture_dir"
export ICEBERG_FAILURE_REAL_JQ="$real_jq" ICEBERG_FAILURE_MODE=pass
export PATH="$fixture_dir/bin:$PATH"
for function_name in write_failure_artifact cleanup; do
  definition=$(sed -n "/^${function_name}() {/,/^}/p" "$script_dir/iceberg-delete-reconcile.sh")
  [[ "$definition" == "${function_name}() {"* && "$definition" == *'}' ]] || fail "missing $function_name"
  eval "$definition"
done

output=$fixture_dir/failure.json
failure_phase=tombstoned
probe_started_at=2026-10-13T05:36:00Z
failed_at=2026-10-13T05:36:30Z
baseline_sampled_at=2026-10-13T05:36:20.600Z
tombstoned_sampled_at=2026-10-13T05:36:23.100Z
retry_resources_sampled_at=2026-10-13T05:36:24.200Z
current_resources_sampled_at=$retry_resources_sampled_at
recovered_sampled_at=2026-10-13T05:36:29.800Z
catalog_name=go-storage-acceptance-delete-fixture
catalog_uuid=aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa
baseline='{"catalogActive":1,"resourceFingerprint":"unchanged-old-contract","resourceDocument":{"namespaces":[{"id":"ns"}],"tables":[{"id":"table","updated_at":"before"}],"reservations":[{"id":"reservation-1","lease_expires_at":"before"}],"usedSlots":[{"slot_no":1}]}}'
tombstoned=${baseline//before/after}
retry_resources=$tombstoned
current_resources=$retry_resources
final_resources='{"catalogRows":0,"resourceDocument":{"namespaces":[],"tables":[],"reservations":[],"usedSlots":[]}}'
service_token=SECRET_TOKEN_MUST_NOT_APPEAR
export ICEBERG_DIAGNOSTIC_SECRET=SECRET_ENV_MUST_NOT_APPEAR
write_failure_artifact 23 "$failed_at"
"$real_jq" -e --argjson baseline "$baseline" --argjson tombstoned "$tombstoned" \
  --argjson recovered "$final_resources" '
  .status == "FAILED" and .exitCode == 23 and .failurePhase == "tombstoned" and
  .timeline.startedAt == "2026-10-13T05:36:00Z" and .timeline.failedAt == "2026-10-13T05:36:30Z" and
  .timeline.baselineSampledAt == "2026-10-13T05:36:20.600Z" and
  .timeline.tombstonedSampledAt == "2026-10-13T05:36:23.100Z" and
  .timeline.retryResourcesSampledAt == "2026-10-13T05:36:24.200Z" and
  .timeline.currentResourcesSampledAt == "2026-10-13T05:36:24.200Z" and
  .timeline.recoveredSampledAt == "2026-10-13T05:36:29.800Z" and
  .snapshots.baseline == $baseline and .snapshots.tombstoned == $tombstoned and
  .snapshots.retryResources == $tombstoned and .snapshots.current == $tombstoned and
  .snapshots.recovered == $recovered and .collectionErrors == []
' "$output" >/dev/null || fail 'complete snapshots/phase/exit/timeline changed'
pass 'complete resource documents and original fingerprints retained'
if rg -q 'SECRET_TOKEN_MUST_NOT_APPEAR|SECRET_ENV_MUST_NOT_APPEAR' "$output"; then fail 'secret leaked'; fi
pass 'token and environment are not serialized'
old_inode=$(stat -c %i "$output")
write_failure_artifact 24 "$failed_at"
[[ $(stat -c %i "$output") != "$old_inode" ]] || fail 'output was not replaced atomically'
"$real_jq" -e '.exitCode == 24' "$output" >/dev/null
pass 'same-directory rename replaces complete artifact'

unset baseline tombstoned retry_resources current_resources final_resources
failure_phase=preflight
write_failure_artifact 2 "$failed_at"
"$real_jq" -e '.snapshots|all(. == null)' "$output" >/dev/null
pass 'early failure has explicit null unavailable snapshots'
baseline='{"broken":'
tombstoned='{"first":true} {"second":true}'
retry_resources='[]'
current_resources='{"valid":true}'
write_failure_artifact 1 "$failed_at"
"$real_jq" -e '
  .snapshots.baseline == null and .snapshots.tombstoned == null and
  .snapshots.retryResources == null and .snapshots.current == {valid:true} and
  (.collectionErrors|sort) == ["invalid snapshot: baseline","invalid snapshot: retryResources","invalid snapshot: tombstoned"]
' "$output" >/dev/null
pass 'malformed, multi-document and non-object snapshots fail closed without breaking serialization'

old_hash=$(sha256sum "$output")
ICEBERG_FAILURE_MODE=fail
if write_failure_artifact 1 "$failed_at"; then fail 'jq failure accepted'; fi
[[ $(sha256sum "$output") == "$old_hash" ]] || fail 'jq failure replaced existing artifact'
[[ -z $(find "$fixture_dir" -maxdepth 1 -name '*.failed.*' -print) ]] || fail 'jq failure left temporary artifact'
pass 'jq failure preserves previous output and removes temporary file'
ICEBERG_FAILURE_MODE=timeout
if write_failure_artifact 1 "$failed_at"; then fail 'jq timeout accepted'; fi
jq_pid=$(<"$fixture_dir/jq.pid")
! kill -0 "$jq_pid" 2>/dev/null || fail 'timed-out serializer left child running'
[[ $(sha256sum "$output") == "$old_hash" ]] || fail 'timeout replaced previous output'
[[ -z $(find "$fixture_dir" -maxdepth 1 -name '*.failed.*' -print) ]] || fail 'timeout left temporary artifact'
pass "real serializer timeout leaves no child (PID $jq_pid) or partial artifact"
ICEBERG_FAILURE_MODE=pass
mv() { return 43; }
if write_failure_artifact 1 "$failed_at"; then fail 'rename failure accepted'; fi
unset -f mv
[[ $(sha256sum "$output") == "$old_hash" ]] || fail 'rename failure damaged output'
[[ -z $(find "$fixture_dir" -maxdepth 1 -name '*.failed.*' -print) ]] || fail 'rename failure left temporary artifact'
pass 'rename failure preserves previous artifact and removes temporary file'

saved_output=$output
output=/dev/stdout
write_failure_artifact 130 "$failed_at" >"$fixture_dir/stdout.json"
"$real_jq" -e '.status == "FAILED" and .exitCode == 130' "$fixture_dir/stdout.json" >/dev/null
output=$saved_output
pass 'stream output publishes valid complete JSON'

run_cleanup_fixture() {
  local mode=$1 expected=$2 clear_error=$3 child_status
  export ICEBERG_FAILURE_MODE=$mode
  : >"$fixture_dir/cleanup-events"
  set +e
  (
    set -Eeuo pipefail
    catalog_stopped_by_us=true
    catalog_service=fixture-catalog
    catalog_prefix=go-storage-acceptance-delete-
    single_url=http://127.0.0.1:1
    auth_header_file=$fixture_dir/nonexistent-header
    http_body_file=$fixture_dir/nonexistent-body
    log() { :; }
    restore_catalog_best_effort() {
      if [[ "$mode" == pass ]]; then
        "$real_jq" -e --argjson expected "$expected" '.status == "FAILED" and .exitCode == $expected' "$output" >/dev/null || return 1
      fi
      printf 'restore\n' >>"$fixture_dir/cleanup-events"
    }
    clear_fault_marker() {
      printf 'clear\n' >>"$fixture_dir/cleanup-events"
      return "$clear_error"
    }
    curl() { printf 'exact-cleanup\n' >>"$fixture_dir/cleanup-events"; }
    trap cleanup EXIT
    exit "$expected"
  )
  child_status=$?
  set -e
  [[ "$child_status" == "$expected" ]] || fail "cleanup changed original exit $expected to $child_status"
  [[ $(<"$fixture_dir/cleanup-events") == $'restore\nclear\nexact-cleanup' ]] || fail 'cleanup sequence was interrupted'
}
run_cleanup_fixture pass 17 0
pass 'actual EXIT trap publishes evidence before restoration and preserves failure exit'
run_cleanup_fixture fail 19 1
pass 'serializer and marker-clear failures cannot prevent restoration or guarded cleanup'
export ICEBERG_FAILURE_MODE=pass
run_cleanup_fixture pass 143 0
pass 'signal-derived failure exit remains 143 after cleanup'

run_success_cleanup_fixture() {
  local restore_error=$1 clear_error=$2 expected_phase=$3 child_status expected_status=0
  [[ -z "$expected_phase" ]] || expected_status=1
  printf '{"status":"PASS"}\n' >"$output"
  : >"$fixture_dir/cleanup-events"
  set +e
  (
    set -Eeuo pipefail
    catalog_stopped_by_us=true
    catalog_service=fixture-catalog
    catalog_prefix=go-storage-acceptance-delete-
    single_url=http://127.0.0.1:1
    auth_header_file=$fixture_dir/nonexistent-header
    http_body_file=$fixture_dir/nonexistent-body
    log() { :; }
    restore_catalog_best_effort() {
      printf 'restore\n' >>"$fixture_dir/cleanup-events"
      return "$restore_error"
    }
    clear_fault_marker() {
      printf 'clear\n' >>"$fixture_dir/cleanup-events"
      return "$clear_error"
    }
    curl() { printf 'exact-cleanup\n' >>"$fixture_dir/cleanup-events"; }
    trap cleanup EXIT
    exit 0
  )
  child_status=$?
  set -e
  [[ "$child_status" == "$expected_status" ]] || fail 'cleanup-only failure did not set terminal exit'
  if [[ -n "$expected_phase" ]]; then
    "$real_jq" -e --arg phase "$expected_phase" '
      .status == "FAILED" and .exitCode == 1 and .failurePhase == $phase
    ' "$output" >/dev/null || fail 'cleanup failure left a PASS artifact'
    [[ $(<"$fixture_dir/cleanup-events") == $'restore\nclear\nexact-cleanup' ]] || fail 'cleanup-only failure skipped remaining cleanup'
  else
    "$real_jq" -e '.status == "PASS"' "$output" >/dev/null || fail 'successful cleanup changed PASS artifact'
    [[ $(<"$fixture_dir/cleanup-events") == $'restore\nclear' ]] || fail 'success unexpectedly triggered failure cleanup'
  fi
}
run_success_cleanup_fixture 1 0 cleanup-catalog-restore
pass 'Catalog restoration failure changes success to FAILED artifact and exit 1'
run_success_cleanup_fixture 0 1 cleanup-fault-marker
pass 'fault-marker clear failure changes success to FAILED artifact and exit 1'
run_success_cleanup_fixture 0 0 ''
pass 'successful cleanup preserves original PASS artifact and exit 0'
printf 'PASS: %s fixture cases; no acceptance lock, Docker, HTTP or database calls\n' "$case_count"
