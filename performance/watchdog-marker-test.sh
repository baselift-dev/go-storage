#!/usr/bin/env bash

# The only test double is jq reading this test's private marker or projecting
# its validated dependency. Never source startup, take a lock, or call Docker/HTTP.
if [[ ${WATCHDOG_MARKER_FIXTURE:-} == 1 && $(basename -- "$0") == jq ]]; then
  set -Eeuo pipefail
  fixture_marker=${WATCHDOG_MARKER_FILE:?fixture marker is required}
  fixture_root=${WATCHDOG_MARKER_FIXTURE_ROOT:?fixture root is required}
  [[ "$fixture_root" == /tmp/go-storage-watchdog-marker-test.* && "$fixture_marker" == "$fixture_root/marker.json" ]]
  if [[ "${!#}" == "$fixture_marker" ]]; then
    count_file=$fixture_root/read-count
    count=$(<"$count_file")
    count=$((count + 1))
    printf '%s\n' "$count" >"$count_file"
    case ${WATCHDOG_MARKER_MODE:-pass} in
      unlink)
        # The reader has passed -e; remove the actual isolated fixture before
        # the real jq process opens it. No path in an active run is involved.
        rm -f -- "$fixture_marker"
        ;;
      permission)
        # Deterministic EACCES injection also works when tests run as root,
        # where chmod 000 alone would not cause an open failure.
        printf 'jq: error: fixture marker: Permission denied\n' >&2
        exit 2
        ;;
      timeout)
        # Exercise the reader's real GNU timeout, not an invented exit 124.
        printf '%s\n' "$$" >>"$fixture_root/timeout-pids"
        exec sleep 30
        ;;
      transient)
        ((count != 1)) || exit 2
        ;;
      pass|projection-error|projection-timeout) ;;
      *) exit 97 ;;
    esac
  fi
  if [[ "${!#}" == '.activeDependencies[0]' ]]; then
    projection_count_file=$fixture_root/projection-count
    projection_count=$(<"$projection_count_file")
    printf '%s\n' "$((projection_count + 1))" >"$projection_count_file"
    case ${WATCHDOG_MARKER_MODE:-pass} in
      projection-error)
        printf 'jq: error: fixture projection failure\n' >&2
        exit 42
        ;;
      projection-timeout)
        printf '%s\n' "$$" >>"$fixture_root/timeout-pids"
        exec sleep 30
        ;;
    esac
  fi
  exec "${WATCHDOG_MARKER_REAL_JQ:?real jq path is required}" "$@"
fi

set -Eeuo pipefail
[[ $# == 0 ]] || { echo 'Usage: bash performance/watchdog-marker-test.sh' >&2; exit 2; }
script_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
repo_dir=$(cd "$script_dir/.." && pwd)
test_script=$(realpath -e -- "${BASH_SOURCE[0]}")
real_jq=$(command -v jq)
[[ "$real_jq" == /* ]]
fixture_dir=$(mktemp -d /tmp/go-storage-watchdog-marker-test.XXXXXX)
cleanup_fixture() {
  [[ "$fixture_dir" == /tmp/go-storage-watchdog-marker-test.* && -d "$fixture_dir" ]] || return
  rm -rf -- "$fixture_dir"
}
trap cleanup_fixture EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
fail() { printf 'FAIL: %s\n' "$*" >&2; exit 1; }

mkdir "$fixture_dir/bin"
ln -s "$test_script" "$fixture_dir/bin/jq"
export WATCHDOG_MARKER_FIXTURE=1 WATCHDOG_MARKER_REAL_JQ="$real_jq"
export WATCHDOG_MARKER_FIXTURE_ROOT="$fixture_dir" WATCHDOG_MARKER_FILE="$fixture_dir/marker.json"
export PATH="$fixture_dir/bin:$PATH"
fault_marker=$WATCHDOG_MARKER_FILE
function_source=$(sed -n '/^read_fault_marker() {/,/^}/p' "$script_dir/pre-soak-watchdog.sh")
[[ "$function_source" == 'read_fault_marker() {'* && "$function_source" == *'}' ]] || fail 'reader definition not found'
eval "$function_source"
valid_fixture=$("$real_jq" -cn --argjson pid "$$" '
  {activeDependencies:["postgres"],owner:"fault-postgres-s3",startedAt:"2026-10-13T03:00:00Z",pid:$pid}')

prepare() {
  export WATCHDOG_MARKER_MODE=$1
  printf '0\n' >"$fixture_dir/read-count"
  printf '0\n' >"$fixture_dir/projection-count"
  : >"$fixture_dir/timeout-pids"
  printf '%s\n' "$valid_fixture" >"$fault_marker"
  valid_marker='"stale-value"'
  allowed_dependency=stale-dependency
}
expect() {
  local label=$1 expected_rc=$2 expected_reads=$3 expected_dependency=$4 reader_rc=0 actual_reads
  local expected_projections=${5:-0} actual_projections
  [[ -z "$expected_dependency" ]] || expected_projections=1
  read_fault_marker || reader_rc=$?
  actual_reads=$(<"$fixture_dir/read-count")
  actual_projections=$(<"$fixture_dir/projection-count")
  [[ "$reader_rc" == "$expected_rc" ]] || fail "$label: exit=$reader_rc, want $expected_rc"
  [[ "$actual_reads" == "$expected_reads" ]] || fail "$label: reads=$actual_reads, want $expected_reads"
  [[ "$actual_projections" == "$expected_projections" ]] || fail "$label: projections=$actual_projections, want $expected_projections"
  [[ "$allowed_dependency" == "$expected_dependency" ]] || fail "$label: unexpected dependency"
  if [[ -z "$expected_dependency" ]]; then
    [[ "$valid_marker" == null ]] || fail "$label: invalid/absent marker retained stale data"
  else
    "$real_jq" -e --argjson want "$valid_fixture" '. == $want' <<<"$valid_marker" >/dev/null ||
      fail "$label: marker projection changed"
  fi
  printf 'PASS: %s (rc=%s, reads=%s, projections=%s)\n' "$label" "$reader_rc" "$actual_reads" "$actual_projections"
}

expect_timeout_cleanup() {
  local expected_count=$1 child_pid timeout_count=0
  while IFS= read -r child_pid; do
    timeout_count=$((timeout_count + 1))
    [[ "$child_pid" =~ ^[0-9]+$ ]] || fail 'invalid timeout fixture pid'
    ! kill -0 "$child_pid" 2>/dev/null || fail "timeout left child $child_pid alive"
  done <"$fixture_dir/timeout-pids"
  ((timeout_count == expected_count)) || fail "expected $expected_count actual timeouts, got $timeout_count"
}

prepare pass
rm -f -- "$fault_marker"
expect absent 0 0 ''
prepare pass
expect valid 0 1 postgres
prepare unlink
expect unlink-between-check-and-open 0 1 ''
[[ ! -e "$fault_marker" ]] || fail 'unlink fixture did not actually remove its marker'
prepare transient
expect transient-read-error-then-valid 0 2 postgres

prepare pass
printf '%s\n{}\n' "$valid_fixture" >"$fault_marker"
expect valid-then-invalid-document 1 2 ''
prepare pass
printf '{}\n%s\n' "$valid_fixture" >"$fault_marker"
expect invalid-then-valid-document 1 2 ''
prepare pass
printf '%s\n%s\n' "$valid_fixture" "$valid_fixture" >"$fault_marker"
expect two-valid-documents 1 2 ''
prepare pass
printf '{}\n' >"$fault_marker"
expect persistent-invalid-shape 1 2 ''
prepare pass
printf '{"owner":\n' >"$fault_marker"
expect persistent-malformed-json 1 2 ''
prepare pass
: >"$fault_marker"
expect persistent-empty-file 1 2 ''
prepare permission
expect persistent-permission-error 1 2 ''
[[ -e "$fault_marker" ]] || fail 'permission fixture disappeared'

prepare timeout
started_ms=$(date +%s%3N)
expect persistent-read-timeout 1 2 ''
elapsed_ms=$(( $(date +%s%3N) - started_ms ))
((elapsed_ms >= 1800 && elapsed_ms < 5000)) || fail "timeout was not bounded: ${elapsed_ms}ms"
expect_timeout_cleanup 2
printf 'PASS: bounded real timeout (%s ms), no child residue\n' "$elapsed_ms"

prepare projection-error
expect projection-error-after-valid-read 1 1 '' 1
prepare projection-timeout
started_ms=$(date +%s%3N)
expect projection-timeout-after-valid-read 1 1 '' 1
elapsed_ms=$(( $(date +%s%3N) - started_ms ))
((elapsed_ms >= 900 && elapsed_ms < 3500)) || fail "projection timeout was not bounded: ${elapsed_ms}ms"
expect_timeout_cleanup 1
printf 'PASS: bounded real projection timeout (%s ms), no child residue\n' "$elapsed_ms"
printf 'PASS: watchdog marker pure-function regressions; no Docker, HTTP, global locks, or run mutation\n'
