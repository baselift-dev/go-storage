#!/usr/bin/env bash
set -Eeuo pipefail
script_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# Loading function definitions takes no acceptance lock and starts no observer.
source "$script_dir/observe-host-pressure.sh"
fixture_dir=$(mktemp -d /tmp/go-storage-host-pressure-test.XXXXXX)
child_pid=
cleanup_fixture() {
  if [[ -n "$child_pid" ]]; then kill "$child_pid" 2>/dev/null || true; wait "$child_pid" 2>/dev/null || true; fi
  [[ "$fixture_dir" == /tmp/go-storage-host-pressure-test.* && -d "$fixture_dir" ]] && rm -rf -- "$fixture_dir"
}
trap cleanup_fixture EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
fail_fixture() { printf 'FAIL: %s\n' "$*" >&2; exit 1; }
passed=0
pass_case() { passed=$((passed + 1)); printf 'PASS: %s\n' "$1"; }

cpu_a=$(host_parse_cpu <<< 'cpu 100 10 20 500 5 2 3 10 70 2')
cpu_b=$(host_parse_cpu <<< 'cpu 110 10 30 560 5 2 3 30 80 2')
delta=$(host_cpu_interval "$cpu_b" "$cpu_a" 5000)
jq -e '.seconds == 5 and .totalTicks == 100 and .stealTicks == 20 and .stealPercent == 20 and .error == null' <<<"$delta" >/dev/null ||
  fail_fixture 'CPU delta or guest double-counting'
pass_case cpu-delta-excludes-double-counted-guest
jq -e '.stealPercent == null and .seconds == null and .error == null' \
  <<<"$(host_cpu_interval "$cpu_a" null 5000)" >/dev/null || fail_fixture 'first sample used boot average'
pass_case first-cpu-sample-has-no-delta
for name in regression no-progress clock-regression; do
  case "$name" in
    regression) delta=$(host_cpu_interval "$cpu_a" "$cpu_b" 5000); expected=cpu-counter-regression ;;
    no-progress) delta=$(host_cpu_interval "$cpu_a" "$cpu_a" 5000); expected=cpu-counter-no-progress ;;
    clock-regression) delta=$(host_cpu_interval "$cpu_b" "$cpu_a" 0); expected=cpu-interval-clock-regression ;;
  esac
  jq -e --arg expected "$expected" '.stealPercent == null and .error == $expected' <<<"$delta" >/dev/null || fail_fixture "$name"
  pass_case "$name"
done
for input in 'cpu 1 2 3' 'cpu 1 2 3 4 5 6 7 secret' 'cpu 1 2 3 4 5 6 7 -1'; do
  if host_parse_cpu <<<"$input" >/dev/null 2>&1; then fail_fixture 'invalid CPU accepted'; fi
done
pass_case cpu-invalid-values-rejected
psi=$'some avg10=1.20 avg60=2.30 avg300=3.40 total=12345\nfull avg10=0.10 avg60=0.20 avg300=0.30 total=42'
parsed=$(host_parse_psi <<<"$psi")
jq -e '.some.avg10 == 1.2 and .some.totalMicros == 12345 and .full.totalMicros == 42' <<<"$parsed" >/dev/null || fail_fixture 'PSI values'
pass_case psi-some-and-full
jq -e '.some.totalMicros == 12345 and .full == null' \
  <<<"$(host_parse_psi <<<"${psi%%$'\n'*}")" >/dev/null || fail_fixture 'optional CPU full line'
pass_case psi-some-only
for input in "$psi"$'\nsecret=credential' "$psi"$'\nsome avg10=1 avg60=1 avg300=1 total=1' 'some avg10=101 avg60=0 avg300=0 total=1'; do
  if host_parse_psi <<<"$input" >/dev/null 2>&1; then fail_fixture 'invalid PSI accepted'; fi
done
pass_case psi-extra-duplicate-or-out-of-range-rejected
[[ $(host_parse_mem_available <<< $'MemTotal: 10000 kB\nMemAvailable: 1234 kB') == 1263616 ]] || fail_fixture 'MemAvailable units'
if host_parse_mem_available <<< 'MemAvailable: secret kB' >/dev/null 2>&1; then fail_fixture 'invalid memory accepted'; fi
pass_case memory-units-and-validation

mkdir -p "$fixture_dir/run" "$fixture_dir/proc/4242" "$fixture_dir/proc/pressure"
write_identity() {
  local process_state=$1 start_ticks=$2
  # A comm field containing spaces and a right parenthesis must not shift the
  # starttime field. Fields 4..21 are unused placeholders (18 values).
  printf '4242 (fixture ) name) %s' "$process_state" >"$fixture_dir/proc/4242/stat"
  for _ in {1..18}; do printf ' 0' >>"$fixture_dir/proc/4242/stat"; done
  printf ' %s 0\n' "$start_ticks" >>"$fixture_dir/proc/4242/stat"
}
prepare() {
  local kind
  jq -n '{status:"RUNNING",pid:4242}' >"$fixture_dir/run/state.json"
  write_identity S 1234
  printf 'cpu 100 10 20 500 5 2 3 10 70 2\n' >"$fixture_dir/proc/stat"
  for kind in cpu io memory; do printf '%s\n' "$psi" >"$fixture_dir/proc/pressure/$kind"; done
  printf 'MemAvailable: 1234 kB\n' >"$fixture_dir/proc/meminfo"
}
prepare
[[ $(host_read_identity "$fixture_dir/proc/4242/stat") == $'S\t1234' ]] || fail_fixture 'proc stat identity parsing'
pass_case proc-comm-parentheses-safe
run_private() {
  (observe_host_pressure "$fixture_dir/run" 1 "$1" "$fixture_dir/proc")
}
run_private 1 >"$fixture_dir/max-duration.jsonl"
jq -se 'length == 1 and .[0].pipeline == {pid:4242,startTimeTicks:"1234"} and
  .[0].cpu.interval.stealPercent == null and .[0].collectionErrors == [] and
  .[0].memAvailableBytes == 1263616 and
  (.[0]|keys|sort) == ["collectionErrors","cpu","memAvailableBytes","observedAt","pipeline","psi","schemaVersion"]' \
  "$fixture_dir/max-duration.jsonl" >/dev/null || fail_fixture 'maximum duration/first output schema'
pass_case bounded-duration-and-fixed-output-schema

prepare
printf 'some avg10=token avg60=0 avg300=0 total=1\n' >"$fixture_dir/proc/pressure/io"
run_private 1 >"$fixture_dir/errors.jsonl"
jq -se 'length == 1 and .[0].psi.io == null and .[0].collectionErrors == ["psi-io-read-or-parse"] and
  ((.[0]|tostring|contains("token"))|not)' "$fixture_dir/errors.jsonl" >/dev/null || fail_fixture 'parse-error redaction'
pass_case failed-collection-recorded-without-raw-input

await_samples() {
  local expected=$1
  for _ in {1..100}; do
    if [[ $(wc -l <"$fixture_dir/lifecycle.jsonl") -ge "$expected" ]]; then return 0; fi
    kill -0 "$child_pid" 2>/dev/null || fail_fixture 'fixture observer exited before first sample'
    sleep 0.02
  done
  fail_fixture 'fixture observer failed to produce bounded next sample'
}
for transition in terminal pid-changed starttime-changed process-missing zombie; do
  prepare
  : >"$fixture_dir/lifecycle.jsonl"
  (observe_host_pressure "$fixture_dir/run" 1 3 "$fixture_dir/proc") >"$fixture_dir/lifecycle.jsonl" & child_pid=$!
  await_samples 1
  case "$transition" in
    terminal) jq -n '{status:"PASS",pid:4242}' >"$fixture_dir/run/state.json" ;;
    pid-changed) jq -n '{status:"RUNNING",pid:4243}' >"$fixture_dir/run/state.json" ;;
    starttime-changed) write_identity S 5678 ;;
    process-missing) rm -- "$fixture_dir/proc/4242/stat" ;;
    zombie) write_identity Z 1234 ;;
  esac
  wait "$child_pid" || fail_fixture "lifecycle $transition"
  child_pid=
  [[ $(wc -l <"$fixture_dir/lifecycle.jsonl") == 1 ]] || fail_fixture "continued after $transition"
  pass_case "$transition-stops-without-another-sample"
done

prepare
printf '%s\n' '{"status":"RUNNING","pid":4242}' '{"status":"RUNNING","pid":4242}' >"$fixture_dir/run/state.json"
if run_private 1 >"$fixture_dir/invalid-state.jsonl" 2>/dev/null; then fail_fixture 'multiple state documents accepted'; fi
[[ ! -s "$fixture_dir/invalid-state.jsonl" ]] || fail_fixture 'sample emitted with invalid state'
pass_case invalid-state-fails-without-sampling

prepare
printf 'malformed stat\n' >"$fixture_dir/proc/4242/stat"
if run_private 1 >"$fixture_dir/invalid-identity.jsonl" 2>"$fixture_dir/invalid-identity.log"; then
  fail_fixture 'present malformed identity treated as normal termination'
fi
[[ ! -s "$fixture_dir/invalid-identity.jsonl" && $(<"$fixture_dir/invalid-identity.log") == \
  'host-pressure: process identity is unreadable or invalid' ]] || fail_fixture 'invalid identity diagnosis'
pass_case malformed-existing-process-identity-fails
prepare
jq -n '{status:"PASS",pid:null}' >"$fixture_dir/run/state.json"
run_private 1 >"$fixture_dir/terminal.jsonl"
[[ ! -s "$fixture_dir/terminal.jsonl" ]] || fail_fixture 'terminal state sampled'
pass_case terminal-state-does-not-require-live-pid

for kind in io memory; do
  prepare
  printf '%s\n' "${psi%%$'\n'*}" >"$fixture_dir/proc/pressure/$kind"
  run_private 1 >"$fixture_dir/partial-psi.jsonl"
  jq -se --arg kind "$kind" 'length == 1 and .[0].psi[$kind] == null and
    .[0].collectionErrors == [("psi-"+$kind+"-read-or-parse")]' \
    "$fixture_dir/partial-psi.jsonl" >/dev/null || fail_fixture "partial $kind PSI accepted"
  pass_case "$kind-psi-requires-full-line"
done

# This background subshell is the actual observer Bash, not a wrapper waiting
# on another observer. A local sleep seam records its sole child PID, then execs
# the real sleep; the production cleanup/traps remain unchanged.
real_sleep=$(command -v sleep)
for signal in TERM INT; do
  prepare
  : >"$fixture_dir/lifecycle.jsonl"
  : >"$fixture_dir/sleep-pid"
  # Noninteractive Bash backgrounds normally inherit SIGINT ignored. Reset
  # that disposition before exec so this tests the observer's actual INT trap,
  # not the calling shell's asynchronous-job signal policy. env execs Bash in
  # place: child_pid is the observer Bash receiving the signal.
  env --default-signal=INT --default-signal=TERM bash -c '
    source "$1"
    fixture_dir=$2
    real_sleep=$3
    sleep() { printf "%s\n" "$BASHPID" >"$fixture_dir/sleep-pid"; exec "$real_sleep" "$@"; }
    observe_host_pressure "$fixture_dir/run" 5 10 "$fixture_dir/proc"
  ' _ "$script_dir/observe-host-pressure.sh" "$fixture_dir" "$real_sleep" \
    >"$fixture_dir/lifecycle.jsonl" & child_pid=$!
  await_samples 1
  for _ in {1..100}; do [[ ! -s "$fixture_dir/sleep-pid" ]] || break; sleep 0.01; done
  [[ -s "$fixture_dir/sleep-pid" ]] || fail_fixture 'sleep child was not started'
  sleep_pid=$(<"$fixture_dir/sleep-pid")
  [[ "$sleep_pid" != "$child_pid" ]] || fail_fixture 'signal fixture targeted sleep instead of Bash'
  child_children=$(<"/proc/$child_pid/task/$child_pid/children")
  [[ "$child_children" == "$sleep_pid " ]] || fail_fixture 'observer did not own exactly one sleep child'
  kill -s "$signal" "$child_pid"
  for _ in {1..100}; do kill -0 "$child_pid" 2>/dev/null || break; sleep 0.01; done
  if kill -0 "$child_pid" 2>/dev/null; then fail_fixture "$signal did not stop observer promptly"; fi
  wait "$child_pid" || fail_fixture "$signal returned failure"
  observer_pid=$child_pid
  child_pid=
  if kill -0 "$sleep_pid" 2>/dev/null; then fail_fixture "$signal leaked sleep child"; fi
  [[ $(wc -l <"$fixture_dir/lifecycle.jsonl") == 1 ]] || fail_fixture "$signal emitted another sample"
  printf 'SIGNAL_CLEANUP signal=%s observerPID=%s sleepPID=%s remainingDescendants=0\n' "$signal" "$observer_pid" "$sleep_pid"
  pass_case "$signal-stops-observer-and-reaps-sole-sleep-child"
done

prepare
printf 'cpu malformed\n' >"$fixture_dir/proc/stat"
: >"$fixture_dir/lifecycle.jsonl"
(observe_host_pressure "$fixture_dir/run" 1 5 "$fixture_dir/proc") >"$fixture_dir/lifecycle.jsonl" & child_pid=$!
await_samples 1
printf 'cpu 100 10 20 500 5 2 3 10 70 2\n' >"$fixture_dir/proc/stat"
await_samples 2
printf 'cpu 110 10 30 560 5 2 3 30 80 2\n' >"$fixture_dir/proc/stat"
await_samples 3
kill -TERM "$child_pid"
wait "$child_pid"
child_pid=
jq -se 'length == 3 and .[0].cpu.cumulative == null and
  .[0].collectionErrors == ["cpu-read-or-parse"] and
  .[1].cpu.cumulative != null and .[1].cpu.interval.stealPercent == null and .[1].collectionErrors == [] and
  .[2].cpu.interval.stealPercent == 20 and .[2].cpu.interval.totalTicks == 100 and .[2].collectionErrors == []' \
  "$fixture_dir/lifecycle.jsonl" >/dev/null || fail_fixture 'CPU recovery reused invalid/old baseline'
pass_case cpu-failure-recovery-baseline-then-normal-delta

printf 'host-pressure-test: PASS (%d cases; only isolated fixture files, no Docker/DB/network/lock)\n' "$passed"
