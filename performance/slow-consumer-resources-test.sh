#!/usr/bin/env bash

# Private jq double used only by this fixture. No Docker, acceptance lock,
# application, network or saved acceptance run is consulted by this test.
if [[ ${SLOW_RESOURCE_FIXTURE:-} == 1 && ${0##*/} == jq ]]; then
  case ${SLOW_RESOURCE_JQ_MODE:-pass} in
    fail) exit 42 ;;
    timeout)
      printf '%s\n' "$$" >"${SLOW_RESOURCE_FIXTURE_DIR:?}/jq.pid"
      exec sleep 30
      ;;
  esac
  exec "${SLOW_RESOURCE_REAL_JQ:?}" "$@"
fi

set -Eeuo pipefail
[[ $# == 0 ]] || { echo 'Usage: bash performance/slow-consumer-resources-test.sh' >&2; exit 2; }
script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
fixture_dir=$(mktemp -d /tmp/go-storage-slow-resource-test.XXXXXX)
cleanup_fixture() {
  [[ "$fixture_dir" == /tmp/go-storage-slow-resource-test.* && -d "$fixture_dir" ]] || return
  rm -rf -- "$fixture_dir"
}
trap cleanup_fixture EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
cases=0
failures=0
check() {
  local label=$1 expected=$2 actual=FAIL
  shift 2
  if "$@" >"$fixture_dir/check.stdout" 2>"$fixture_dir/check.stderr"; then actual=PASS; fi
  cases=$((cases + 1))
  if [[ "$actual" == "$expected" ]]; then
    printf 'PASS: %s\n' "$label"
  else
    printf 'FAIL: %s expected=%s actual=%s\n' "$label" "$expected" "$actual" >&2
    sed -n '1,3p' "$fixture_dir/check.stderr" >&2
    failures=$((failures + 1))
  fi
}
real_jq=$(command -v jq)
mkdir "$fixture_dir/bin" "$fixture_dir/work"
ln -s "$(realpath -e -- "${BASH_SOURCE[0]}")" "$fixture_dir/bin/jq"
export SLOW_RESOURCE_FIXTURE=1 SLOW_RESOURCE_FIXTURE_DIR="$fixture_dir"
export SLOW_RESOURCE_REAL_JQ="$real_jq" SLOW_RESOURCE_JQ_MODE=pass
export PATH="$fixture_dir/bin:$PATH"

# The source-only runtime implementation is the subject under test. Replacing
# its boundary function prevents even an accidental real Docker invocation.
source "$script_dir/slow-consumer-resources.sh"
acceptance_docker_bin=fixture-docker-never-executed
api_container=go-storage-acceptance-api-a-1
api_a_compose_id=$(printf '%064d' 1)
tmpdir=$fixture_dir/work
raw_fixture=$'PID\t123456\nMEM\t1048576\nFD\t0\tfile\t-\nFD\t1\tpipe\t101\nFD\t2\tanonymous\t-\nFD\t3\tsocket\t200\nFD\t4\tsocket\t201\nFD\t5\tsocket\t202\nTCP\t4\t0500CE0A:1388\t0100007F:ABCD\t01\t200\nTCP\t6\t00000000000000000000000000000000:1389\t00000000000000000000000000000000:0000\t0A\t201\nTCP\t4\t0500CE0A:ABCD\t0400CE0A:1538\t01\t999\n'
pristine_raw=$raw_fixture
fixture_rc=0
clock_started=1000
clock_finished=1100
reset_clock() { printf '0\n' >"$fixture_dir/clock-count"; }
slow_monotonic_ms() {
  local calls
  read -r calls <"$fixture_dir/clock-count"
  printf '%s\n' "$((calls + 1))" >"$fixture_dir/clock-count"
  if ((calls == 0)); then printf '%s\n' "$clock_started"
  elif ((calls == 1)); then printf '%s\n' "$clock_finished"
  else printf '%s\n' "${clock_parsed:-$clock_finished}"; fi
}
acceptance_run_timeout() {
  printf '%s\n' "$@" >"$fixture_dir/timeout-arguments"
  printf '%s' "$raw_fixture"
  return "$fixture_rc"
}
snapshot() { reset_clock; slow_resource_snapshot baseline "${1:-3000}"; }
valid_snapshot() {
  snapshot | "$real_jq" -e --arg containerID "$api_a_compose_id" '
    .stage == "baseline" and .containerID == $containerID and .pidStartTicks == "123456" and
    .memoryBytes == 1048576 and .fdCount == 6 and (.descriptors|length) == 6 and
    .startedMonotonicMs == 1000 and .finishedMonotonicMs == 1100 and
    (.sockets|length) == 2 and ([.sockets[].inode]|sort) == ["200","201"] and
    ([.sockets[].family]|sort) == [4,6]
  ' >/dev/null
}
check 'parser retains IPv4/IPv6 owned TCP, excludes unrelated sockets, permits non-TCP socket FD' PASS valid_snapshot

for bad_budget in 0 -1 1.5 nope; do
  check "actual parser rejects budget $bad_budget" FAIL snapshot "$bad_budget"
done
budget_cap() {
  snapshot 9000 >/dev/null || return
  [[ $(sed -n '1p' "$fixture_dir/timeout-arguments") == 3.000s &&
     $(sed -n '2p' "$fixture_dir/timeout-arguments") == 1s &&
     $(sed -n '3p' "$fixture_dir/timeout-arguments") == fixture-docker-never-executed ]]
}
check 'caller budget capped at 3000ms and timeout grace remains bounded' PASS budget_cap
clock_finished=1001
check 'Docker exhausting deadline leaves no parser budget and fails closed' FAIL snapshot 1
clock_finished=1000
check 'snapshot with remaining parser budget succeeds' PASS snapshot 100
clock_finished=1002
check 'one millisecond deadline overrun rejected even with successful Docker exit' FAIL snapshot 1
clock_finished=999
check 'monotonic clock reversal rejected' FAIL snapshot
clock_finished=1100
clock_parsed=1300
parser_exact_deadline() {
  snapshot 300 | "$real_jq" -e '.finishedMonotonicMs == 1300' >/dev/null
}
check 'parser work is included in published final monotonic time at exact budget' PASS parser_exact_deadline
clock_parsed=1301
check 'parser finishing one millisecond beyond total budget fails' FAIL snapshot 300
clock_parsed=1099
check 'clock reversal during parsing fails' FAIL snapshot
unset clock_parsed
fixture_rc=124
check 'upstream timeout rejected despite valid complete stdout' FAIL snapshot
fixture_rc=23
check 'nonzero Docker exit rejected despite valid complete stdout' FAIL snapshot
fixture_rc=0

parser_case() {
  local label=$1 expected=$2 raw=$3
  raw_fixture=$raw
  check "$label" "$expected" snapshot
  raw_fixture=$pristine_raw
}
parser_case 'empty stdout rejected' FAIL ''
parser_case 'missing PID rejected' FAIL "${pristine_raw#*$'\n'}"
parser_case 'duplicate PID rejected' FAIL "$pristine_raw"$'PID\t123456\n'
parser_case 'nonnumeric PID rejected' FAIL "${pristine_raw/PID$'\t'123456/PID$'\t'abc}"
parser_case 'zero PID start ticks rejected' FAIL "${pristine_raw/PID$'\t'123456/PID$'\t'0}"
parser_case 'missing memory rejected' FAIL "${pristine_raw/MEM$'\t'1048576$'\n'/}"
parser_case 'duplicate memory row rejected' FAIL "$pristine_raw"$'MEM\t1048576\n'
parser_case 'negative memory rejected' FAIL "${pristine_raw/MEM$'\t'1048576/MEM$'\t'-1}"
parser_case 'fractional memory rejected' FAIL "${pristine_raw/MEM$'\t'1048576/MEM$'\t'1.5}"
parser_case 'nonnumeric memory rejected' FAIL "${pristine_raw/MEM$'\t'1048576/MEM$'\t'nope}"
parser_case 'duplicate FD number rejected' FAIL "$pristine_raw"$'FD\t3\tsocket\t200\n'
parser_case 'negative FD rejected' FAIL "${pristine_raw/FD$'\t'0$'\t'/FD$'\t'-1$'\t'}"
parser_case 'fractional FD rejected' FAIL "${pristine_raw/FD$'\t'0$'\t'/FD$'\t'0.5$'\t'}"
parser_case 'unknown FD kind rejected' FAIL "${pristine_raw/FD$'\t'0$'\t'file/FD$'\t'0$'\t'mystery}"
parser_case 'missing FD identity rejected' FAIL "${pristine_raw/FD$'\t'3$'\t'socket$'\t'200/FD$'\t'3$'\t'socket}"
parser_case 'nonnumeric socket inode rejected' FAIL "${pristine_raw/FD$'\t'3$'\t'socket$'\t'200/FD$'\t'3$'\t'socket$'\t'nope}"
parser_case 'nonnumeric pipe inode rejected' FAIL "${pristine_raw/FD$'\t'1$'\t'pipe$'\t'101/FD$'\t'1$'\t'pipe$'\t'nope}"
parser_case 'file descriptor with invented inode rejected' FAIL "${pristine_raw/FD$'\t'0$'\t'file$'\t'-/FD$'\t'0$'\t'file$'\t'123}"
parser_case 'unknown TCP family rejected' FAIL "${pristine_raw/TCP$'\t'4/TCP$'\t'5}"
parser_case 'malformed owned TCP address rejected' FAIL "${pristine_raw/0500CE0A:1388/not-an-address}"
parser_case 'malformed TCP state rejected' FAIL "${pristine_raw/$'\t'01$'\t'200/$'\t'ZZ$'\t'200}"
parser_case 'negative TCP inode rejected' FAIL "${pristine_raw/$'\t'01$'\t'200/$'\t'01$'\t'-200}"
parser_case 'unknown row rejected' FAIL "$pristine_raw"$'UNKNOWN\tgarbage\n'
parser_case 'truncated TCP row rejected' FAIL "$pristine_raw"$'TCP\t4\n'

capture_initial() {
  reset_clock
  slow_capture_resources baseline || return
  [[ "$slow_api_start_ticks" == 123456 && "$current_memory" == 1048576 && "$current_fd" == 6 ]] || return 1
  "$real_jq" -se 'length == 1 and .[0].stage == "baseline"' "$tmpdir/resource-snapshots.jsonl" >/dev/null
}
check 'capture establishes PID identity and appends the full snapshot' PASS capture_initial
before_capture=$(sha256sum "$tmpdir/resource-snapshots.jsonl")
raw_fixture=${pristine_raw/PID$'\t'123456/PID$'\t'123457}
reset_clock
check 'container process restart rejected' FAIL slow_capture_resources convergence
check 'rejected PID snapshot does not append partial evidence' PASS test "$(sha256sum "$tmpdir/resource-snapshots.jsonl")" = "$before_capture"
raw_fixture=$pristine_raw
append_failure() {
  mv "$tmpdir/resource-snapshots.jsonl" "$tmpdir/resource-snapshots.saved"
  mkdir "$tmpdir/resource-snapshots.jsonl"
  reset_clock
  local status=0
  slow_capture_resources convergence || status=$?
  rmdir "$tmpdir/resource-snapshots.jsonl"
  mv "$tmpdir/resource-snapshots.saved" "$tmpdir/resource-snapshots.jsonl"
  ((status != 0))
}
check 'snapshot append failure cannot return success' PASS append_failure

output=$fixture_dir/failure.json
failure_phase=fd-convergence
failure_reason='baseline failed to converge'
baseline_fd=26
fd_limit=28
final_fd=29
token=SECRET_TOKEN_MUST_NOT_APPEAR
export SLOW_RESOURCE_SECRET=SECRET_ENV_MUST_NOT_APPEAR
printf '{"status":"PASS","issued":300,"completed":300}\n' >"$tmpdir/healthy-summary.json"
serialize_valid() {
  write_slow_failure_artifact 23 2026-10-14T12:30:00.000Z || return
  "$real_jq" -e '
    .schemaVersion == 3 and .scenario == "slow-consumer" and .status == "FAILED" and
    .exitCode == 23 and .failurePhase == "fd-convergence" and
    .failedAt == "2026-10-14T12:30:00.000Z" and
    .fileDescriptors == {baseline:26,limit:28,final:29} and
    (.resourceSnapshots|length) == 1 and .resourceSnapshots[0].fdCount == 6 and
    .healthyLoad == {status:"PASS",issued:300,completed:300}
  ' "$output" >/dev/null
}
check 'failure serializer retains phase/exit/FD/full resource/healthy evidence' PASS serialize_valid
check 'failure artifact private permissions are 0600' PASS test "$(stat -c %a "$output")" = 600
check 'serializer does not emit ambient token or environment' FAIL rg -q 'SECRET_TOKEN_MUST_NOT_APPEAR|SECRET_ENV_MUST_NOT_APPEAR' "$output"
old_inode=$(stat -c %i "$output")
write_slow_failure_artifact 24 2026-10-14T12:30:01.000Z
check 'failure serializer replaces artifact atomically' FAIL test "$(stat -c %i "$output")" = "$old_inode"
old_hash=$(sha256sum "$output")
SLOW_RESOURCE_JQ_MODE=fail
check 'jq failure reported' FAIL write_slow_failure_artifact 1 2026-10-14T12:30:02.000Z
check 'jq failure preserves previous complete output' PASS test "$(sha256sum "$output")" = "$old_hash"
check 'jq failure removes temporary artifact' PASS test -z "$(find "$fixture_dir" -maxdepth 1 -name '*.failed.*' -print)"
SLOW_RESOURCE_JQ_MODE=timeout
check 'real jq timeout reported' FAIL write_slow_failure_artifact 1 2026-10-14T12:30:03.000Z
jq_pid=$(<"$fixture_dir/jq.pid")
check 'timed-out serializer child is reaped' FAIL kill -0 "$jq_pid"
check 'timeout preserves prior output' PASS test "$(sha256sum "$output")" = "$old_hash"
SLOW_RESOURCE_JQ_MODE=pass
mv() { return 43; }
check 'rename failure reported' FAIL write_slow_failure_artifact 1 2026-10-14T12:30:04.000Z
unset -f mv
check 'rename failure preserves prior output and removes temporary artifact' PASS test "$(sha256sum "$output")" = "$old_hash"
check 'rename failure leaves no temporary artifact' PASS test -z "$(find "$fixture_dir" -maxdepth 1 -name '*.failed.*' -print)"

stdout_case() {
  local output=/dev/stdout
  write_slow_failure_artifact 143 2026-10-14T12:30:05.000Z |
    "$real_jq" -e '.status == "FAILED" and .exitCode == 143' >/dev/null
}
check 'stdout serializer returns one complete failure document' PASS stdout_case
printf '{malformed' >"$tmpdir/healthy-summary.json"
malformed_healthy() {
  write_slow_failure_artifact 1 2026-10-14T12:30:06.000Z || return
  "$real_jq" -e '.healthyLoad == null and .status == "FAILED" and
    .collectionErrors == ["invalid healthy summary"]' "$output" >/dev/null
}
check 'malformed healthy summary does not prevent bounded failure evidence' PASS malformed_healthy

printf 'null\n' >"$tmpdir/healthy-summary.json"
printf '{malformed' >"$tmpdir/warmup-summary.json"
malformed_warmup() {
  write_slow_failure_artifact 1 2026-10-14T12:30:06.500Z || return
  "$real_jq" -e '.preconditioning.warmup == null and .collectionErrors == ["invalid warmup summary"]' "$output" >/dev/null
}
check 'malformed warmup gets explicit collection error without losing failure evidence' PASS malformed_warmup
printf 'null\n' >"$tmpdir/warmup-summary.json"
printf '{malformed\n[]\n{"first":true} {"second":true}\n{"retained":true}\n' >>"$tmpdir/resource-snapshots.jsonl"
malformed_snapshots() {
  write_slow_failure_artifact 1 2026-10-14T12:30:07.000Z || return
  "$real_jq" -e '
    .status == "FAILED" and (.resourceSnapshots|length) == 5 and
    .resourceSnapshots[0].fdCount == 6 and .resourceSnapshots[1:4] == [null,null,null] and
    .resourceSnapshots[4] == {retained:true} and
    .collectionErrors == ["invalid resource snapshot: 1","invalid resource snapshot: 2",
      "invalid resource snapshot: 3"]
  ' "$output" >/dev/null
}
check 'malformed/nonobject/multidocument snapshot lines preserve valid neighbors and explicit errors' PASS malformed_snapshots

empty_case() (
  tmpdir=$(mktemp -d "$fixture_dir/early.XXXXXX")
  unset failure_phase failure_reason baseline_fd fd_limit final_fd
  write_slow_failure_artifact 2 2026-10-14T12:30:08.000Z || exit
  "$real_jq" -e '
    .status == "FAILED" and .exitCode == 2 and .failurePhase == "preflight" and
    .resourceSnapshots == [] and .healthyLoad == null and .collectionErrors == [] and
    .fileDescriptors == {baseline:null,limit:null,final:null}
  ' "$output" >/dev/null
)
check 'early failure without resource/healthy files emits explicit unavailable values' PASS empty_case
long_reason_case() (
  printf -v failure_reason '%04096d' 0
  write_slow_failure_artifact 1 2026-10-14T12:30:09.000Z || exit
  "$real_jq" -e '(.failureReason|length) == 2048' "$output" >/dev/null
)
check 'failure reason is bounded to 2048 characters' PASS long_reason_case

# Exercise the real probe EXIT function without sourcing its top-level lock,
# HTTP or workload code. All cleanup targets are private fixtures and curl is
# a shell double; checking the output from that double proves write-before-clean.
cleanup_definition=$(sed -n '/^cleanup() {/,/^}/p' "$script_dir/slow-consumer.sh")
cleanup_source_definition=$(sed -n '/^cleanup_slow_source() {/,/^}/p' "$script_dir/slow-consumer.sh")
[[ "$cleanup_definition" == 'cleanup() {'* && "$cleanup_source_definition" == 'cleanup_slow_source() {'* ]] || {
  printf 'slow-consumer-resources-test: real cleanup extraction failed\n' >&2
  exit 1
}
cleanup_case() {
  local mode=$1 original=$2 http=${3:-200} uploaded=${4:-true} expected=$2
  local child_status=0 cleanup_path cleanup_output cleanup_marker
  if [[ "$original" == 0 && "$http" != 200 && "$http" != 204 && "$http" != 404 && "$uploaded" == true ]]; then
    expected=1
  fi
  cleanup_path=$(mktemp -d "$fixture_dir/cleanup.XXXXXX")
  cleanup_output=$cleanup_path.json
  cleanup_marker=$cleanup_path.marker
  (
    tmpdir=$cleanup_path
    output=$cleanup_output
    tenant_headers=$tmpdir/headers
    printf 'PRIVATE_HEADER\n' >"$tenant_headers"
    bucket=fixture-bucket
    source_key=fixture-owned-source.bin
    api=http://127.0.0.1:1
    slow_pids=()
    load_pid=
    source_uploaded=$uploaded
    printf '{"status":"PASS"}\n' >"$output"
    export SLOW_RESOURCE_JQ_MODE=$mode
    curl() {
      if [[ "$mode" == pass && "$original" != 0 ]]; then
        "$real_jq" -e --argjson expected "$original" '
          .status == "FAILED" and .exitCode == $expected
        ' "$output" >/dev/null || return 51
      fi
      printf 'cleanup-after-evidence\n' >"$cleanup_marker"
      printf '%s' "$http"
    }
    eval "$cleanup_source_definition"
    eval "$cleanup_definition"
    trap cleanup EXIT
    exit "$original"
  ) || child_status=$?
  [[ "$child_status" == "$expected" && ! -d "$cleanup_path" ]] || return 1
  if [[ "$uploaded" == true ]]; then [[ -s "$cleanup_marker" ]] || return 1
  else [[ ! -e "$cleanup_marker" ]] || return 1; fi
  if [[ "$original" == 0 && "$expected" == 1 ]]; then
    "$real_jq" -e '.status == "FAILED" and .exitCode == 1 and .failurePhase == "cleanup"' "$cleanup_output" >/dev/null
  fi
}
check 'real EXIT cleanup serializes before deletion and retains original failure exit' PASS cleanup_case pass 17
check 'real EXIT cleanup still executes if failure serialization itself fails' PASS cleanup_case fail 19
check 'real EXIT cleanup retains signal-derived exit 143' PASS cleanup_case pass 143
check 'cleanup HTTP 500 converts prior success to FAILED and exit 1' PASS cleanup_case pass 0 500
check 'cleanup HTTP 500 cannot replace original failure 17' PASS cleanup_case pass 17 500
check 'cleanup HTTP 204 is accepted' PASS cleanup_case pass 0 204
check 'cleanup HTTP 404 is accepted' PASS cleanup_case pass 0 404
check 'cleanup never deletes source that this probe did not upload' PASS cleanup_case pass 17 200 false

printf 'slow-consumer-resources-test: cases=%s failures=%s\n' "$cases" "$failures"
((failures == 0))
