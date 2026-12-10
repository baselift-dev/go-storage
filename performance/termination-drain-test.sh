#!/usr/bin/env bash
set -Eeuo pipefail

script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
test_script=$script_dir/termination-drain-test.sh

# An isolated stand-in for storage-load: cancellation starts detached cleanup,
# and only completed cleanup atomically publishes its summary. No HTTP, Docker,
# database, acceptance lock, or authoritative run is used by this regression.
if [[ ${1:-} == --fixture ]]; then
  fixture_dir=$2
  fixture_drain=$3
  fixture_cleanup() {
    trap '' TERM INT HUP
    sleep "$fixture_drain"
    printf '{"interrupted":true,"cleanupComplete":true}\n' >"$fixture_dir/summary.json.tmp"
    mv -- "$fixture_dir/summary.json.tmp" "$fixture_dir/summary.json"
    exit 143
  }
  if [[ "$fixture_drain" == ignore ]]; then
    trap '' TERM INT HUP
  else
    trap fixture_cleanup TERM INT HUP
  fi
  ps -o pgid= -p "$$" | tr -d '[:space:]' >"$fixture_dir/pgid"
  printf 'ready\n' >"$fixture_dir/ready"
  while :; do sleep 0.05; done
fi

# shellcheck source=run.sh
source "$script_dir/run.sh"

if [[ ${1:-} == --managed-driver ]]; then
  driver_label=$2
  driver_mode=$3
  driver_dir=$4
  driver_drain=$5
  driver_limit=${6:-0.3s}
  pipeline_state_file=$driver_dir/state.json
  supervise_heartbeat=false
  supervise_sampler=false
  supervise_watchdog=false
  failure_code=0
  pipeline_failure() { failure_code=$1; }
  install_foreground_signal_traps
  if [[ "$driver_mode" == watchdog ]]; then
    bash -c 'sleep 0.3; exit 37' &
    watchdog_pid=$!
    supervise_watchdog=true
  fi
  set +e
  run_managed "$driver_label" "$driver_limit" \
    bash "$test_script" --fixture "$driver_dir" "$driver_drain"
  driver_rc=$?
  set -e
  driver_summary=false
  [[ ! -f "$driver_dir/summary.json" ]] || driver_summary=true
  printf '{"exitCode":%s,"failureCode":%s,"summaryReadyOnReturn":%s}\n' \
    "$driver_rc" "$failure_code" "$driver_summary" >"$driver_dir/driver.json"
  exit "$driver_rc"
fi

test_tmp=$(mktemp -d /tmp/go-storage-termination-drain.XXXXXX)
test_groups=()
test_pids=()
test_cleanup() {
  local pgid pid
  set +e
  for pgid in "${test_groups[@]:-}"; do
    [[ "$pgid" =~ ^[0-9]+$ ]] && ((pgid > 1)) || continue
    kill -KILL -- "-$pgid" 2>/dev/null || true
  done
  for pid in "${test_pids[@]:-}"; do wait "$pid" 2>/dev/null || true; done
  [[ "$test_tmp" == /tmp/go-storage-termination-drain.* ]] && rm -rf -- "$test_tmp"
}
trap test_cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

fail() { printf 'termination-drain-test: %s\n' "$*" >&2; exit 1; }

# Load policy is deliberately fixed: ambient debugging knobs cannot shrink
# either the supervisor's group wait or timeout's independent KILL timer.
for label in storage-load:/tmp/measurement 'storage-load:/tmp/measurement descendants' \
    soak-load soak-load-descendants 'soak-load descendants' \
    slow-consumer 'slow-consumer descendants' \
    /tmp/fixture/storage-load 'bounded:/tmp/fixture/storage-load descendants'; do
  [[ $(ACCEPTANCE_COMMAND_KILL_AFTER=0.01s command_kill_after "$label") == 75s ]] || fail "short timeout grace for $label"
  [[ $(ACCEPTANCE_TERM_GRACE_TENTHS=1 command_term_grace_tenths "$label") == 750 ]] || fail "short group grace for $label"
done
for label in build-storage-load docker-build resource-sampler pre-soak-watchdog heartbeat final-evidence; do
  [[ $(ACCEPTANCE_COMMAND_KILL_AFTER=0.2s command_kill_after "$label") == 0.2s ]] || fail "changed timeout override for $label"
  [[ $(ACCEPTANCE_TERM_GRACE_TENTHS=2 command_term_grace_tenths "$label") == 2 ]] || fail "changed group override for $label"
  [[ $(unset ACCEPTANCE_COMMAND_KILL_AFTER; command_kill_after "$label") == 15s ]] || fail "changed timeout default for $label"
  [[ $(unset ACCEPTANCE_TERM_GRACE_TENTHS; command_term_grace_tenths "$label") == 100 ]] || fail "changed group default for $label"
done

export ACCEPTANCE_COMMAND_KILL_AFTER=0.1s
export ACCEPTANCE_TERM_GRACE_TENTHS=1
export ACCEPTANCE_MANAGED_POLL_SECONDS=0.05

wait_fixture() {
  local dir=$1 driver=$2 pgid
  for _ in $(seq 1 100); do
    if [[ -s "$dir/ready" && -s "$dir/pgid" ]]; then
      pgid=$(<"$dir/pgid")
      [[ "$pgid" =~ ^[0-9]+$ ]] && ((pgid > 1)) || fail "invalid fixture group"
      test_groups+=("$pgid")
      return 0
    fi
    kill -0 "$driver" 2>/dev/null || break
    sleep 0.05
  done
  fail "fixture did not start: $dir"
}

run_driver() {
  local name=$1 label=$2 mode=$3 drain=$4 limit=${5:-0.3s}
  case_dir=$test_tmp/$name
  mkdir -p -- "$case_dir"
  printf '{}\n' >"$case_dir/state.json"
  setsid bash "$test_script" --managed-driver "$label" "$mode" "$case_dir" "$drain" "$limit" \
    >"$case_dir/stdout" 2>"$case_dir/stderr" &
  case_pid=$!
  test_pids+=("$case_pid")
  test_groups+=("$case_pid")
  wait_fixture "$case_dir" "$case_pid"
}

finish_driver() {
  local expected=$1
  case_rc=0
  wait "$case_pid" || case_rc=$?
  [[ "$case_rc" == "$expected" ]] || fail "unexpected driver exit $case_rc (expected $expected)"
  ! process_group_is_alive "$(<"$case_dir/pgid")" || fail "fixture descendants remain"
  ! process_group_is_alive "$case_pid" || fail "driver descendants remain"
}

# This real 16-second drain exceeds both previous production defaults (10s
# group grace and 15s timeout grace), while still finishing within one minute.
run_driver natural-timeout storage-load:/tmp/measurement timeout 16
finish_driver 124
jq -e '.summaryReadyOnReturn and .exitCode == 124' "$case_dir/driver.json" >/dev/null
jq -e '.interrupted and .cleanupComplete' "$case_dir/summary.json" >/dev/null

for label in storage-load:/tmp/measurement soak-load slow-consumer; do
  run_driver "signal-${label%%:*}" "$label" signal 0.4 1h
  kill -TERM "$case_pid"
  finish_driver 143
  jq -e '.interrupted and .cleanupComplete' "$case_dir/summary.json" >/dev/null
done

# Supervisory failure stays failure, but return/diagnostic collection happens
# after the loader publishes its summary. Nothing here converts FAIL to PASS.
run_driver watchdog storage-load:/tmp/measurement watchdog 0.4 1h
finish_driver 37
jq -e '.summaryReadyOnReturn and .exitCode == 37 and .failureCode == 37' "$case_dir/driver.json" >/dev/null

# Also exercise the outer timeout path with the labels used by the directly
# launched soak and by the scenario containing a nested healthy loader.
for label in soak-load slow-consumer; do
  run_driver "timeout-$label" "$label" timeout 0.4
  finish_driver 124
  jq -e '.summaryReadyOnReturn and .exitCode == 124' "$case_dir/driver.json" >/dev/null
done

# Non-load processes retain the old bounded escalation, even if they ignore
# TERM. Do not accidentally extend every stalled Docker/sampler command to 75s.
nonload_started=$SECONDS
run_driver nonload-timeout resource-sampler timeout ignore
finish_driver 124
[[ ! -e "$case_dir/summary.json" && $((SECONDS - nonload_started)) -lt 5 ]] || fail "non-load timeout was extended"
nonload_started=$SECONDS
run_driver nonload-signal resource-sampler signal ignore 1h
kill -TERM "$case_pid"
finish_driver 143
[[ ! -e "$case_dir/summary.json" && $((SECONDS - nonload_started)) -lt 5 ]] || fail "non-load TERM grace was extended"

printf 'termination-drain-test: PASS\n'
