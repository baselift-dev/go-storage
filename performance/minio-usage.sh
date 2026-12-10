#!/usr/bin/env bash
set -Eeuo pipefail

# Read-only, bounded apparent-tree usage collection. This intentionally keeps
# du -sb semantics: filesystem-wide statfs/df usage is not an equivalent metric.
# A deletion during traversal may invalidate an attempt; only a later complete,
# successful traversal is accepted, never the partial numeric result.
timeout_seconds=10
diagnostics_file=
while (($#)); do
  case $1 in
    --timeout-seconds) timeout_seconds=${2:?missing timeout}; shift 2 ;;
    --diagnostics-file) diagnostics_file=${2:?missing diagnostics path}; shift 2 ;;
    --) shift; break ;;
    *) printf 'minio-usage: unknown option %s\n' "$1" >&2; exit 2 ;;
  esac
done
[[ "$timeout_seconds" =~ ^[1-9][0-9]*$ ]] && ((timeout_seconds <= 10)) || {
  printf 'minio-usage: timeout must be between 1 and 10 seconds\n' >&2; exit 2;
}
[[ -n "$diagnostics_file" && $# -gt 0 ]] || {
  printf 'minio-usage: diagnostics file and Compose command are required\n' >&2; exit 2;
}
compose=("$@")
usage_tmpdir=$(mktemp -d)
trap 'rm -rf -- "$usage_tmpdir"' EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

monotonic_ms() {
  local uptime rest
  read -r uptime rest </proc/uptime
  awk -v value="$uptime" 'BEGIN {printf "%.0f", value * 1000}'
}

sanitize_stderr() {
  LC_ALL=C tail -c 4096 "$1" |
    LC_ALL=C tr '\000-\037\177' ' ' |
    LC_ALL=C sed -E \
      -e 's#(postgres(ql)?://[^:/[:space:]]+:)[^@/[:space:]]+@#\1[REDACTED]@#gI' \
      -e 's/(Bearer[[:space:]]+)[^[:space:]]+/\1[REDACTED]/gI' \
      -e 's/((password|token|secret|authorization)[=:][[:space:]]*)[^[:space:]]+/\1[REDACTED]/gI' \
      -e 's/[A-Za-z0-9_-]{16,}\.[A-Za-z0-9_-]{16,}\.[A-Za-z0-9_-]{16,}/[REDACTED_JWT]/g' |
    LC_ALL=C cut -c1-4096
}

started_at=$(date -u +%Y-%m-%dT%H:%M:%SZ)
started_ms=$(monotonic_ms)
deadline_ms=$((started_ms + timeout_seconds * 1000))
attempts='[]'
status=FAIL
value=null
last_rc=1
last_error=deadline
for ((attempt = 1; attempt <= 32; attempt++)); do
  attempt_started_ms=$(monotonic_ms)
  remaining_ms=$((deadline_ms - attempt_started_ms))
  # Reserve time for the outer kill grace and result serialization. The remote
  # timeout has a shorter limit, so a killed Docker CLI cannot leave unbounded
  # remote du work behind (even when transport startup itself was delayed).
  ((remaining_ms > 300)) || break
  attempt_ms=$((remaining_ms - 200))
  ((attempt_ms <= 3000)) || attempt_ms=3000
  inner_ms=$((attempt_ms - 150))
  attempt_seconds=$(awk -v ms="$attempt_ms" 'BEGIN {printf "%.3f", ms/1000}')
  inner_seconds=$(awk -v ms="$inner_ms" 'BEGIN {printf "%.3f", ms/1000}')
  last_rc=0
  timeout --signal=TERM --kill-after=0.1s "${attempt_seconds}s" \
    "${compose[@]}" exec -T minio timeout --signal=TERM --kill-after=0.1s "${inner_seconds}s" \
    sh -c 'LC_ALL=C du -sb /data' \
    >"$usage_tmpdir/stdout" 2>"$usage_tmpdir/stderr" || last_rc=$?
  attempt_ended_ms=$(monotonic_ms)
  shape_ok=false
  parsed=null
  # jq bounds the value to exact JSON integers. A missing final newline is a
  # truncated command output, even if the remaining bytes resemble a record.
  if [[ $(tail -c 1 "$usage_tmpdir/stdout" | od -An -tu1 | tr -d '[:space:]') == 10 ]] && \
      parsed=$(awk '
        NR == 1 && NF == 2 && $1 ~ /^(0|[1-9][0-9]*)$/ && $2 == "/data" {value=$1; valid=1}
        END {if (NR == 1 && valid == 1) print value; else exit 1}
      ' "$usage_tmpdir/stdout") && \
      jq -en --arg value "$parsed" \
        '$value | tonumber | . >= 0 and . <= 9007199254740991 and floor == .' >/dev/null; then
    shape_ok=true
  fi
  diagnostic=$(sanitize_stderr "$usage_tmpdir/stderr")
  if ((last_rc == 0)) && [[ "$shape_ok" == true && ! -s "$usage_tmpdir/stderr" ]]; then
    last_error=
  elif ((last_rc == 124 || last_rc == 137 || last_rc == 143)); then
    last_error=timeout
  elif LC_ALL=C grep -Eq 'Permission denied|Operation not permitted' "$usage_tmpdir/stderr"; then
    last_error=permission
  elif LC_ALL=C grep -Eq 'Input/output error|I/O error' "$usage_tmpdir/stderr"; then
    last_error=io
  elif LC_ALL=C grep -Fq 'No such file or directory' "$usage_tmpdir/stderr"; then
    last_error=vanished-path
  elif ((last_rc != 0)); then
    last_error=command-failed
  else
    last_error=invalid-output
  fi
  attempts=$(jq -cn --argjson previous "$attempts" --argjson ordinal "$attempt" \
    --argjson exitCode "$last_rc" --argjson stdoutShapeValid "$shape_ok" \
    --argjson durationMs "$((attempt_ended_ms-attempt_started_ms))" \
    --arg errorClass "$last_error" --arg stderrTail "$diagnostic" \
    '$previous + [{ordinal:$ordinal,exitCode:$exitCode,durationMs:$durationMs,
      stdoutShapeValid:$stdoutShapeValid,errorClass:(if $errorClass == "" then null else $errorClass end),
      stderrTail:$stderrTail}]')
  if [[ -z "$last_error" ]]; then
    status=PASS
    value=$parsed
    break
  fi
  # Permission, I/O, and malformed success are not deletion races. Never mask
  # them with a later successful result. Other command failures remain bounded.
  [[ "$last_error" != permission && "$last_error" != io && "$last_error" != invalid-output ]] || break
  remaining_ms=$((deadline_ms - $(monotonic_ms)))
  ((remaining_ms > 450)) || break
  # Small bounded jitter avoids repeatedly hitting the same deletion cadence.
  delay_ms=$((50 + RANDOM % 51))
  sleep "$(awk -v ms="$delay_ms" 'BEGIN {printf "%.3f", ms/1000}')"
done
ended_ms=$(monotonic_ms)
jq -n --arg status "$status" --arg startedAt "$started_at" \
  --argjson durationMs "$((ended_ms-started_ms))" --argjson timeoutSeconds "$timeout_seconds" \
  --argjson bytes "$value" --argjson attempts "$attempts" --argjson exitCode "$last_rc" \
  --arg errorClass "$last_error" \
  '{schemaVersion:1,status:$status,source:"du -sb /data",metric:"apparent-tree-bytes",
    startedAt:$startedAt,durationMs:$durationMs,timeoutSeconds:$timeoutSeconds,maxAttempts:32,
    bytes:$bytes,exitCode:$exitCode,
    errorClass:(if $errorClass == "" then null else $errorClass end),attempts:$attempts}' \
  >"$diagnostics_file.$$.tmp"
mv -- "$diagnostics_file.$$.tmp" "$diagnostics_file"
if [[ "$status" == PASS ]]; then
  printf '%s\n' "$value"
else
  exit 1
fi
