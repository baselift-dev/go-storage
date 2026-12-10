#!/usr/bin/env bash
set -Eeuo pipefail

if [[ ${1:-} == _blocked-query ]]; then
  printf '%s\n' "$$" >"${ICEBERG_DEADLINE_CHILD_PID_FILE:?}"
  exec sleep 30
fi
[[ $# == 0 ]] || { echo 'Usage: bash performance/iceberg-deadline-test.sh' >&2; exit 2; }
script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
fixture_dir=$(mktemp -d /tmp/go-storage-iceberg-deadline-test.XXXXXX)
trap 'rm -rf -- "$fixture_dir"' EXIT
fail() { printf 'FAIL: %s\n' "$*" >&2; exit 1; }
die() { printf '%s\n' "$*" >&2; exit 1; }
cases=0
pass() { cases=$((cases + 1)); printf 'PASS: %s\n' "$1"; }
for name in db_query assert_recovery_budget; do
  definition=$(sed -n "/^${name}() {/,/^}/p" "$script_dir/iceberg-delete-reconcile.sh")
  [[ "$definition" == "$name() {"* && "$definition" == *'}' ]] || fail "missing $name"
  eval "$definition"
done
recovery_loop=$(sed -n '/^while ((SECONDS < recovery_deadline)); do/,/^done$/p' "$script_dir/iceberg-delete-reconcile.sh")
[[ "$recovery_loop" == *'assert_recovery_budget'* ]] || fail 'missing in-loop budget assertion'
after_loop=$(sed -n '/^done$/,/^assert_snapshot_shape "\$final_resources" recovered/p' "$script_dir/iceberg-delete-reconcile.sh")
[[ "$after_loop" == *$'done\n\nassert_recovery_budget\nassert_snapshot_shape "$final_resources" recovered'* ]] || fail 'missing final budget assertion'
compose=(never-executed-compose --fixture)
postgres_service=fixture-postgres
postgres_user=fixture-user
postgres_database=fixture-db
recovery_timeout_seconds=90

# Inspect the actual db_query wrapper without ever executing Compose or SQL.
timeout() {
  printf '%s\n' "$@" >"$fixture_dir/arguments"
  return "${timeout_status:-0}"
}
failure_phase=baseline
db_query --set catalog_id=fixture
mapfile -t args <"$fixture_dir/arguments"
[[ ${args[0]} == --signal=TERM && ${args[1]} == --kill-after=1s && ${args[2]} == 10s ]] || fail 'default client budget'
rg -Fx -- 'PGCONNECT_TIMEOUT=10' "$fixture_dir/arguments" >/dev/null || fail 'connect timeout missing'
rg -Fx -- 'PGOPTIONS=-c statement_timeout=10000 -c lock_timeout=10000' "$fixture_dir/arguments" >/dev/null || fail 'server timeouts missing'
rg -Fx -- 'catalog_id=fixture' "$fixture_dir/arguments" >/dev/null || fail 'caller argument missing'
pass 'ordinary SQL has client/connect/server bounds and preserves arguments'

failure_phase=recovery-convergence
recovery_deadline=$((SECONDS + 3))
db_query
mapfile -t args <"$fixture_dir/arguments"
remaining=${args[2]%s}
[[ "$remaining" =~ ^[1-3]$ ]] || fail 'recovery query exceeds remaining budget'
rg -Fx -- "PGCONNECT_TIMEOUT=$remaining" "$fixture_dir/arguments" >/dev/null || fail 'connect budget not shrunk'
rg -Fx -- "PGOPTIONS=-c statement_timeout=${remaining}000 -c lock_timeout=${remaining}000" "$fixture_dir/arguments" >/dev/null || fail 'server budget not shrunk'
pass 'recovery client and server budgets shrink to remaining seconds'

for deadline_case in exhausted missing invalid; do
  : >"$fixture_dir/arguments"
  set +e
  (
    set -e
    case "$deadline_case" in
      exhausted) recovery_deadline=$SECONDS ;;
      missing) unset recovery_deadline ;;
      invalid) recovery_deadline=invalid ;;
    esac
    db_query
  ) >"$fixture_dir/deadline.log" 2>&1
  rc=$?
  set -e
  [[ "$rc" == 1 && ! -s "$fixture_dir/arguments" ]] || fail "$deadline_case deadline issued query"
  pass "$deadline_case deadline fails before starting SQL"
done

failure_phase=baseline
for expected_rc in 2 124; do
  timeout_status=$expected_rc
  set +e
  ( set -e; db_query ) >"$fixture_dir/status.log" 2>&1
  rc=$?
  set -e
  [[ "$rc" == "$expected_rc" ]] || fail 'query error was swallowed'
  pass "query failure preserves exit $expected_rc"
done
unset -f timeout

resource_snapshot() {
  [[ "$blocking_stage" != resource ]] || sleep 2
  printf '%s\n' '{"catalogRows":0,"catalogActive":0,"catalogTombstones":0,"namespaces":0,"tables":0,"reservations":0,"usedSlots":0}'
}
job_snapshot() {
  [[ "$blocking_stage" != job ]] || sleep 2
  printf '%s\n' '{"source":"archive","state":"completed","completedOn":"2026-10-13T05:00:00Z"}'
}
for blocking_stage in none resource job; do
  set +e
  (
    set -e
    recovery_deadline=$((SECONDS + 1))
    [[ "$blocking_stage" != none ]] || recovery_deadline=$((SECONDS + 5))
    source <(printf '%s\n' "$recovery_loop")
    assert_recovery_budget
  ) >"$fixture_dir/loop.log" 2>&1
  rc=$?
  set -e
  expected_rc=1
  [[ "$blocking_stage" != none ]] || expected_rc=0
  [[ "$rc" == "$expected_rc" ]] || fail "$blocking_stage loop returned $rc, expected $expected_rc"
  pass "actual loop $blocking_stage query cannot accept late successful state"
done

export ICEBERG_DEADLINE_CHILD_PID_FILE=$fixture_dir/child.pid
compose=(bash "$script_dir/iceberg-deadline-test.sh" _blocked-query)
failure_phase=recovery-convergence
recovery_deadline=$((SECONDS + 1))
set +e
( set -e; db_query ) >"$fixture_dir/real-timeout.log" 2>&1
rc=$?
set -e
[[ "$rc" == 124 && -s "$ICEBERG_DEADLINE_CHILD_PID_FILE" ]] || fail 'real child timeout not observed'
read -r child_pid <"$ICEBERG_DEADLINE_CHILD_PID_FILE"
[[ "$child_pid" =~ ^[0-9]+$ ]] || fail 'invalid child PID'
if kill -0 "$child_pid" 2>/dev/null; then fail 'timeout left child running'; fi
pass 'real bounded client timeout reaps blocked child'
printf 'iceberg-deadline-test: PASS (%s cases; no Docker, HTTP, SQL or acceptance lock)\n' "$cases"
