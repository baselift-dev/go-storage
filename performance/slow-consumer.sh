#!/usr/bin/env bash
set -Eeuo pipefail

source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/acceptance-lock.sh"
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/slow-consumer-resources.sh"

repo_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
api=${ACCEPTANCE_API_A_URL:-http://127.0.0.1:15100}
api_b=${ACCEPTANCE_API_B_URL:-http://127.0.0.1:15102}
compose_file=${ACCEPTANCE_COMPOSE_FILE:-$repo_dir/performance/compose.yaml}
compose_project=${ACCEPTANCE_PROJECT:-go-storage-acceptance}
tenants_file=${ACCEPTANCE_TENANTS_FILE:?ACCEPTANCE_TENANTS_FILE is required}
load_binary=${ACCEPTANCE_LOAD_BINARY:-$repo_dir/artifacts/production-acceptance/bin/storage-load}
output=${ACCEPTANCE_OUTPUT:-/dev/stdout}
duration=${ACCEPTANCE_SLOW_DURATION:-30s}
duration_seconds=${ACCEPTANCE_SLOW_DURATION_SECONDS:-30}
consumers=${ACCEPTANCE_SLOW_CONSUMERS:-4}
rate=${ACCEPTANCE_SLOW_RATE:-64k}
object_mib=${ACCEPTANCE_SLOW_OBJECT_MIB:-32}
minimum_progress_increases=${ACCEPTANCE_SLOW_MIN_PROGRESS_INCREASES:-3}
memory_limit=${ACCEPTANCE_SLOW_MEMORY_DELTA_LIMIT:-268435456}
api_container=${ACCEPTANCE_API_CONTAINER:-go-storage-acceptance-api-a-1}
slow_pids=()
warm_pids=()

die() {
  failure_reason=$*
  printf 'slow-consumer: ERROR: %s\n' "$*" >&2
  exit 1
}

for url in "$api" "$api_b"; do
  [[ "$url" =~ ^http://(127[.]0[.]0[.]1|localhost|\[::1\]):[0-9]+/?$ ]] ||
    die "refusing non-loopback acceptance endpoint: $url"
done
[[ "$duration_seconds" =~ ^[1-9][0-9]*$ ]] || die "ACCEPTANCE_SLOW_DURATION_SECONDS must be a positive integer"
[[ "$consumers" =~ ^[1-9][0-9]*$ ]] || die "ACCEPTANCE_SLOW_CONSUMERS must be a positive integer"
[[ "$object_mib" =~ ^[1-9][0-9]*$ ]] || die "ACCEPTANCE_SLOW_OBJECT_MIB must be a positive integer"
[[ "$minimum_progress_increases" =~ ^[1-9][0-9]*$ ]] || die \
  "ACCEPTANCE_SLOW_MIN_PROGRESS_INCREASES must be a positive integer"
[[ "$memory_limit" =~ ^[1-9][0-9]*$ ]] || die "ACCEPTANCE_SLOW_MEMORY_DELTA_LIMIT must be a positive integer"
[[ -x "$load_binary" ]] || die "load binary is unavailable or not executable: $load_binary"
[[ "$compose_project" == go-storage-acceptance ]] || die \
  "refusing Docker Compose project outside go-storage-acceptance: $compose_project"
[[ -f "$compose_file" ]] || die "acceptance Compose file is missing: $compose_file"
[[ "$rate" =~ ^([1-9][0-9]*)([kKmMgG]?)$ ]] || die "ACCEPTANCE_SLOW_RATE must be an integer with optional k/m/g suffix"
rate_value=${BASH_REMATCH[1]}
case ${BASH_REMATCH[2],,} in
  '') rate_multiplier=1 ;;
  k) rate_multiplier=1024 ;;
  m) rate_multiplier=1048576 ;;
  g) rate_multiplier=1073741824 ;;
esac
rate_bytes_per_second=$((rate_value * rate_multiplier))

# Bind the slow URL and the measured cgroup/FD target to the same Compose
# service before reading credentials, allocating the source body, or issuing
# any HTTP request. A loopback URL alone is not sufficient isolation.
compose=(docker compose -p "$compose_project" -f "$compose_file")
mapfile -t api_a_published < <("${compose[@]}" port api-a 5000 | sed '/^[[:space:]]*$/d')
((${#api_a_published[@]} == 1)) || die "api-a must publish exactly one address for container port 5000"
api_a_published_address=${api_a_published[0]}
api_a_published_port=${api_a_published_address##*:}
api_url_without_slash=${api%/}
api_url_port=${api_url_without_slash##*:}
[[ "$api_url_port" == "$api_a_published_port" ]] || die \
  "slow-consumer API port $api_url_port does not target api-a published port $api_a_published_port"
mapfile -t api_a_compose_ids < <("${compose[@]}" ps -q api-a | sed '/^[[:space:]]*$/d')
((${#api_a_compose_ids[@]} == 1)) || die "api-a must resolve to exactly one Compose container"

api_container_identity=$(docker inspect "$api_container" | jq -ce --arg requestedName "$api_container" '
  .[0]
  | {requestedName:$requestedName,id:.Id,name:(.Name|ltrimstr("/")),imageID:.Image,
     project:.Config.Labels["com.docker.compose.project"],
     service:.Config.Labels["com.docker.compose.service"],running:.State.Running}
  | select(.name == $requestedName and .project == "go-storage-acceptance" and
      .service == "api-a" and .running == true and
      (.id | type == "string" and test("^[0-9a-f]{64}$")) and
      (.imageID | type == "string" and startswith("sha256:")))
') || die "API container identity is absent, stopped, or outside the acceptance api-a service"
[[ "$(jq -r '.id' <<<"$api_container_identity")" == "${api_a_compose_ids[0]}" ]] || die \
  "measured API container does not match the api-a Compose container serving the slow URL"
api_a_compose_id=${api_a_compose_ids[0]}
api_binding=$(jq -cn --arg url "$api_url_without_slash" --argjson port "$api_url_port" \
  --arg publishedAddress "$api_a_published_address" --argjson publishedPort "$api_a_published_port" \
  --arg containerID "${api_a_compose_ids[0]}" \
  '{url:$url,port:$port,publishedAddress:$publishedAddress,publishedPort:$publishedPort,
    service:"api-a",containerPort:5000,containerID:$containerID}')

tmpdir=$(mktemp -d)
tenant_headers=$tmpdir/tenant.headers
source_key="slow-source-$(date -u +%Y%m%d%H%M%S)-$$-$RANDOM.bin"

cleanup_slow_source() {
  [[ ${source_uploaded:-false} == true ]] || return 0
  [[ -n ${bucket:-} && -f "$tenant_headers" ]] || return 1
  cleanup_http=$(curl --max-time 10 --silent --output /dev/null -w '%{http_code}' -X DELETE \
    --header @"$tenant_headers" "$api/object/$bucket/$source_key") || cleanup_http=000
  if [[ "$cleanup_http" != 200 && "$cleanup_http" != 204 && "$cleanup_http" != 404 ]]; then
    printf 'slow-consumer: source cleanup failed (HTTP %s)\n' "$cleanup_http" >&2
    return 1
  fi
  source_uploaded=false
}

cleanup() {
  local status=$? original_status
  original_status=$status
  trap - EXIT INT TERM
  if ((status != 0)); then
    write_slow_failure_artifact "$status" "$(date -u +%Y-%m-%dT%H:%M:%S.%3NZ)" || \
      printf 'slow-consumer: unable to persist failure diagnostics\n' >&2
  fi
  local pid
  for pid in "${slow_pids[@]:-}"; do
    [[ -n "$pid" ]] && kill "$pid" >/dev/null 2>&1 || true
  done
  for pid in "${warm_pids[@]:-}"; do
    [[ -n "$pid" ]] && kill "$pid" >/dev/null 2>&1 || true
  done
  for pid in "${warm_pids[@]:-}"; do
    [[ -n "$pid" ]] && wait "$pid" 2>/dev/null || true
  done
  for pid in "${slow_pids[@]:-}"; do
    [[ -n "$pid" ]] && wait "$pid" 2>/dev/null || true
  done
  if [[ -n "${load_pid:-}" ]]; then
    kill "$load_pid" >/dev/null 2>&1 || true
    wait "$load_pid" 2>/dev/null || true
  fi
  if ! cleanup_slow_source; then
    ((status != 0)) || status=1
  fi
  if ((original_status == 0 && status != 0)); then
    failure_phase=cleanup
    failure_reason='source cleanup did not succeed'
    write_slow_failure_artifact "$status" "$(date -u +%Y-%m-%dT%H:%M:%S.%3NZ)" || \
      printf 'slow-consumer: unable to persist cleanup failure diagnostics\n' >&2
  fi
  if [[ -n ${tmpdir:-} && -d "$tmpdir" ]]; then
    rm -rf -- "$tmpdir" || { ((status != 0)) || status=1; }
  fi
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

tenant=$(jq -er '.[0]' "$tenants_file")
token=$(jq -er '.token' <<<"$tenant")
host=$(jq -er '.host' <<<"$tenant")
bucket=$(jq -er '.bucket' <<<"$tenant")
printf 'Authorization: Bearer %s\nX-Forwarded-Host: %s\n' "$token" "$host" >"$tenant_headers"
chmod 600 "$tenant_headers"
dd if=/dev/zero of="$tmpdir/source" bs=1M count="$object_mib" status=none
printf 'go-storage-slow-consumer' | dd of="$tmpdir/source" conv=notrunc status=none
source_bytes=$(stat -c '%s' "$tmpdir/source")
source_sha=$(sha256sum "$tmpdir/source" | awk '{print $1}')
minimum_source_bytes=$((rate_bytes_per_second * (duration_seconds + 5)))
((source_bytes > minimum_source_bytes)) || die \
  "source must remain in flight for the observation window: bytes=$source_bytes required>$minimum_source_bytes"

# Register cleanup before POST: a committed upload can lose its response. The
# unique probe-owned key makes that uncertain-outcome cleanup safe.
source_uploaded=true
upload_status=$(curl --max-time 60 --silent --show-error -o "$tmpdir/upload.body" -w '%{http_code}' \
  -X POST --header @"$tenant_headers" \
  -H 'content-type: application/octet-stream' --data-binary "@$tmpdir/source" \
  "$api/object/$bucket/$source_key")
[[ "$upload_status" == 200 ]] || die "source upload returned HTTP $upload_status"

consumer_running() {
  local pid=$1 state
  kill -0 "$pid" >/dev/null 2>&1 || return 1
  state=$(ps -o stat= -p "$pid" 2>/dev/null | awk '{print $1}')
  [[ -n "$state" && "$state" != Z* ]]
}
response_status() {
  awk '/^HTTP\// {code=$2} END {gsub("\\r", "", code); print code}' "$1"
}

failure_phase=pre-warmup
slow_capture_resources pre-warmup || die "unable to capture pre-warmup resources"
baseline_memory=$current_memory
peak_memory=$baseline_memory

# Warm exactly the same healthy profile once. Cold tenant-pool creation is not
# a canceled-stream leak. This precondition is fixed and must itself pass; it
# never learns a larger baseline from the observed/canceled slow consumers.
load_seed=20261014
assert_healthy_summary() {
  jq -L "$repo_dir/performance" -se --argjson duration "$duration_seconds" \
    'include "slow-consumer-evidence";
     length == 1 and (.[0] | valid_slow_healthy_load($duration))' "$1" >/dev/null || \
    die "healthy workload does not satisfy the fixed zero-error contract"
}
failure_phase=warmup
warmup_started_ms=$(slow_monotonic_ms)
"$load_binary" --endpoints "$api,$api_b" --tenants "$tenants_file" \
  --duration "$duration" --rps 20 --seed "$load_seed" \
  --hot-tenant-fraction 0.7 --payload-sizes 4096,65536 \
  --output "$tmpdir/warmup-summary.json" --events "$tmpdir/warmup-events.jsonl" &
load_pid=$!
warmup_deadline=$((warmup_started_ms + (duration_seconds + 60) * 1000))
while consumer_running "$load_pid"; do
  (($(slow_monotonic_ms) < warmup_deadline)) || die "fixed warmup did not finish within its drain budget"
  slow_capture_resources warmup || die "unable to capture warmup resources"
  ((current_memory > peak_memory)) && peak_memory=$current_memory
  sleep 1
done
if wait "$load_pid"; then warmup_rc=0; else warmup_rc=$?; fi
load_pid=
((warmup_rc == 0)) || die "fixed warmup exited $warmup_rc"
assert_healthy_summary "$tmpdir/warmup-summary.json"
warmup_finished_ms=$(slow_monotonic_ms)
((warmup_finished_ms <= warmup_deadline)) || die "fixed warmup completed after its drain budget"

# The arrival of four simultaneous downloads creates a different pool demand
# than the open-loop healthy profile. Exercise that exact concurrency once,
# draining and verifying complete responses, before fixing the FD baseline.
failure_phase=connection-warmup
burst_started_ms=$(slow_monotonic_ms)
burst_deadline=$((burst_started_ms + 15000))
for index in $(seq 1 "$consumers"); do
  bash -c '
    set -eu
    started=$(awk "{printf \"%.0f\\n\", \$1 * 1000}" /proc/uptime)
    curl --max-time 15 --silent --show-error --header @"$1" \
      --output "$2.body" --write-out "%{http_code}" "$3" >"$2.status" 2>"$2.stderr" &
    client_pid=$!
    trap '\''kill -TERM "$client_pid" 2>/dev/null || true; wait "$client_pid" 2>/dev/null || true; exit 143'\'' TERM INT
    if wait "$client_pid"; then rc=0; else rc=$?; fi
    trap - TERM INT
    finished=$(awk "{printf \"%.0f\\n\", \$1 * 1000}" /proc/uptime)
    printf "%s\t%s\t%s\n" "$started" "$finished" "$rc" >"$2.timing"
    exit "$rc"
  ' -- "$tenant_headers" "$tmpdir/warm-$index" "$api/object/authenticated/$bucket/$source_key" &
  warm_pids[$index]=$!
done
while :; do
  remaining_ms=$((burst_deadline - $(slow_monotonic_ms)))
  ((remaining_ms > 0)) || die "connection warmup exceeded 15 seconds"
  slow_capture_resources connection-warmup "$remaining_ms" || die "cannot capture connection warmup resources"
  ((current_memory > peak_memory)) && peak_memory=$current_memory
  burst_running=0
  for index in $(seq 1 "$consumers"); do
    consumer_running "${warm_pids[$index]}" && burst_running=$((burst_running + 1))
  done
  ((burst_running > 0)) || break
  sleep 0.2
done
burst_results='[]'
for index in $(seq 1 "$consumers"); do
  if wait "${warm_pids[$index]}"; then burst_rc=0; else burst_rc=$?; fi
  ((burst_rc == 0)) || die "connection warmup $index exited $burst_rc"
  [[ $(<"$tmpdir/warm-$index.status") == 200 ]] || die "connection warmup $index did not receive HTTP 200"
  burst_bytes=$(stat -c '%s' "$tmpdir/warm-$index.body")
  [[ "$burst_bytes" == "$source_bytes" ]] || die "connection warmup $index received incomplete data"
  burst_sha=$(sha256sum "$tmpdir/warm-$index.body" | awk '{print $1}')
  [[ "$burst_sha" == "$source_sha" ]] || die "connection warmup $index checksum mismatch"
  read -r burst_launch burst_finish burst_curl_rc <"$tmpdir/warm-$index.timing"
  [[ "$burst_launch" =~ ^[0-9]+$ && "$burst_finish" =~ ^[0-9]+$ && "$burst_curl_rc" == 0 ]] || \
    die "connection warmup $index has invalid timing"
  burst_results=$(jq -c --argjson index "$index" --argjson bytes "$burst_bytes" --arg sha "$burst_sha" \
    --argjson launched "$burst_launch" --argjson finished "$burst_finish" \
    '. + [{index:$index,httpStatus:200,curlExitCode:0,bytes:$bytes,sha256:$sha,
      launchedMonotonicMs:$launched,finishedMonotonicMs:$finished}]' <<<"$burst_results")
done
warm_pids=()
burst_finished_ms=$(slow_monotonic_ms)
((burst_finished_ms <= burst_deadline)) || die "connection warmup verification exceeded 15 seconds"
jq -e '([.[].finishedMonotonicMs]|min) > ([.[].launchedMonotonicMs]|max)' \
  <<<"$burst_results" >/dev/null || die "connection warmup requests did not overlap"
connection_burst=$(jq -cn --argjson started "$burst_started_ms" --argjson finished "$burst_finished_ms" \
  --argjson results "$burst_results" \
  '{startedMonotonicMs:$started,finishedMonotonicMs:$finished,deadlineMs:15000,concurrency:4,attempts:1,results:$results}')

failure_phase=baseline-settle
settle_started_ms=$(slow_monotonic_ms)
settle_deadline=$((settle_started_ms + 10000))
stable_fd_samples=0
previous_settle_fd=-1
while ((stable_fd_samples < 3)); do
  remaining_ms=$((settle_deadline - $(slow_monotonic_ms)))
  ((remaining_ms > 0)) || die "FD baseline did not stabilize in 10 seconds"
  slow_capture_resources baseline-settle "$remaining_ms" || die "unable to capture stable FD baseline"
  (($(slow_monotonic_ms) <= settle_deadline)) || die "FD baseline sample completed after its deadline"
  ((current_memory > peak_memory)) && peak_memory=$current_memory
  if ((current_fd == previous_settle_fd)); then
    stable_fd_samples=$((stable_fd_samples + 1))
  else
    stable_fd_samples=1
  fi
  previous_settle_fd=$current_fd
  ((stable_fd_samples >= 3)) || sleep 1
done
settle_finished_ms=$(slow_monotonic_ms)
baseline_fd=$current_fd
baseline_resource_snapshot=$current_resource_snapshot

declare -a first_byte_at previous_bytes progress_samples progress_increases bytes_at_observation_end
failure_phase=readiness
readiness_started_at=$(date -u +%Y-%m-%dT%H:%M:%SZ)
readiness_started_ms=$(slow_monotonic_ms)
readiness_deadline=$((readiness_started_ms + 10000))
for index in $(seq 1 "$consumers"); do
  first_byte_at[$index]=
  previous_bytes[$index]=0
  progress_samples[$index]=0
  progress_increases[$index]=0
  bytes_at_observation_end[$index]=0
  curl --max-time 900 --fail --silent --show-error --limit-rate "$rate" \
    --dump-header "$tmpdir/slow-$index.headers" \
    --output "$tmpdir/slow-$index.body" \
    --write-out '%{http_code}\t%{size_download}\t%{time_starttransfer}\t%{time_total}\t%{speed_download}\n' \
    --header @"$tenant_headers" \
    "$api/object/authenticated/$bucket/$source_key" \
    >"$tmpdir/slow-$index.stdout" 2>"$tmpdir/slow-$index.stderr" &
  slow_pids[$index]=$!
done

# Identify all four long-lived incoming sockets before starting healthy HTTP
# traffic. Intersect two snapshots and subtract the fixed baseline; never pick
# an arbitrary subset of a larger set, nor confuse netns sockets with PID 1 FDs.
while :; do
  ready_count=0
  for index in $(seq 1 "$consumers"); do
    consumer_running "${slow_pids[$index]}" || die "slow consumer $index exited during readiness"
    if [[ -s "$tmpdir/slow-$index.body" && "$(response_status "$tmpdir/slow-$index.headers")" == 200 ]]; then
      [[ -n "${first_byte_at[$index]}" ]] || first_byte_at[$index]=$(date -u +%Y-%m-%dT%H:%M:%SZ)
      ready_count=$((ready_count + 1))
    fi
  done
  ((ready_count == consumers)) && break
  (($(slow_monotonic_ms) < readiness_deadline)) || die "slow consumers did not become ready within 10 seconds"
  sleep 0.1
done
remaining_ms=$((readiness_deadline - $(slow_monotonic_ms)))
((remaining_ms > 0)) || die "slow readiness budget expired"
slow_capture_resources readiness-first "$remaining_ms" || die "cannot capture first slow socket identities"
((current_memory > peak_memory)) && peak_memory=$current_memory
readiness_first_snapshot=$current_resource_snapshot
sleep 1
remaining_ms=$((readiness_deadline - $(slow_monotonic_ms)))
((remaining_ms > 0)) || die "slow readiness budget expired"
slow_capture_resources readiness-second "$remaining_ms" || die "cannot capture second slow socket identities"
((current_memory > peak_memory)) && peak_memory=$current_memory
readiness_finished_ms=$(slow_monotonic_ms)
((readiness_finished_ms <= readiness_deadline)) || die "slow readiness completed after its deadline"
readiness_finished_at=$(date -u +%Y-%m-%dT%H:%M:%SZ)
tracked_socket_inodes=$(jq -cn --argjson baseline "$baseline_resource_snapshot" \
  --argjson first "$readiness_first_snapshot" --argjson second "$current_resource_snapshot" '
  def incoming: [.sockets[] | select(.state == "01" and (.local|endswith(":1388"))) | .inode];
  ($first|incoming) as $firstInodes | ($second|incoming) as $secondInodes |
  [$baseline.descriptors[] | select(.kind == "socket") | .identity] as $baselineInodes |
  ($firstInodes | map(select(. as $inode | $secondInodes | index($inode)))) - $baselineInodes | sort')
[[ $(jq 'length' <<<"$tracked_socket_inodes") == "$consumers" ]] || die \
  "readiness did not identify exactly $consumers new persistent incoming sockets"
tracked_upstream_inodes=$(jq -cn --argjson first "$readiness_first_snapshot" \
  --argjson second "$current_resource_snapshot" '
  def upstream: [.sockets[] | select(.state == "01" and (.remote|endswith(":2328"))) | .inode];
  ($first|upstream) as $a | ($second|upstream) as $b |
  [$a[] | select(. as $inode | $b | index($inode))] | sort')
[[ $(jq 'length' <<<"$tracked_upstream_inodes") == "$consumers" ]] || die \
  "readiness did not identify exactly $consumers persistent upstream read sockets"
tracked_all_inodes=$(jq -cn --argjson incoming "$tracked_socket_inodes" --argjson upstream "$tracked_upstream_inodes" \
  '$incoming + $upstream | sort')
[[ $(jq 'unique|length' <<<"$tracked_all_inodes") == "$((consumers * 2))" ]] || die "tracked socket identities overlap"
for index in $(seq 1 "$consumers"); do
  previous_bytes[$index]=$(stat -c '%s' "$tmpdir/slow-$index.body")
done

observation_started_at=$(date -u +%Y-%m-%dT%H:%M:%SZ)
failure_phase=observation
"$load_binary" \
  --endpoints "$api,$api_b" \
  --tenants "$tenants_file" --duration "$duration" --rps 20 --seed "$load_seed" \
  --hot-tenant-fraction 0.7 --payload-sizes 4096,65536 \
  --output "$tmpdir/healthy-summary.json" --events "$tmpdir/healthy-events.jsonl" &
load_pid=$!

for _ in $(seq 1 "$duration_seconds"); do
  for index in $(seq 1 "$consumers"); do
    pid=${slow_pids[$index]}
    consumer_running "$pid" || die "slow consumer $index exited before the active observation window ended"
    current_bytes=0
    [[ -f "$tmpdir/slow-$index.body" ]] && current_bytes=$(stat -c '%s' "$tmpdir/slow-$index.body")
    [[ "$current_bytes" =~ ^[0-9]+$ ]] || die "slow consumer $index has a non-numeric progress size"
    if ((current_bytes > 0)); then
      progress_samples[$index]=$((progress_samples[$index] + 1))
      [[ -n "${first_byte_at[$index]}" ]] || first_byte_at[$index]=$(date -u +%Y-%m-%dT%H:%M:%SZ)
    fi
    if ((current_bytes > previous_bytes[$index])); then
      progress_increases[$index]=$((progress_increases[$index] + 1))
    fi
    previous_bytes[$index]=$current_bytes
  done
  slow_capture_resources observation || die "unable to capture observation resources"
  [[ "$current_memory" =~ ^[0-9]+$ ]] || die "unable to read numeric cgroup memory during observation"
  ((current_memory > peak_memory)) && peak_memory=$current_memory
  sleep 1
done
observation_ended_at=$(date -u +%Y-%m-%dT%H:%M:%SZ)

for index in $(seq 1 "$consumers"); do
  bytes_at_observation_end[$index]=${previous_bytes[$index]}
  [[ "$(response_status "$tmpdir/slow-$index.headers")" == 200 ]] || die \
    "slow consumer $index did not receive HTTP 200 during the observation window"
  [[ -n "${first_byte_at[$index]}" ]] || die "slow consumer $index did not receive a response body byte"
  ((progress_samples[$index] >= minimum_progress_increases)) || die \
    "slow consumer $index has only ${progress_samples[$index]} positive-byte observations"
  ((progress_increases[$index] >= minimum_progress_increases)) || die \
    "slow consumer $index transfer did not make sustained progress"
  ((bytes_at_observation_end[$index] > 0 && bytes_at_observation_end[$index] < source_bytes)) || die \
    "slow consumer $index was not demonstrably backpressured at the observation boundary"
done

# Keep sampling through the healthy workload's drain instead of blocking in an
# unobserved wait interval where a server-side memory spike could be missed.
load_drain_deadline=$((SECONDS + 60))
failure_phase=healthy-drain
while consumer_running "$load_pid"; do
  slow_capture_resources healthy-drain || die "unable to capture healthy-drain resources"
  [[ "$current_memory" =~ ^[0-9]+$ ]] || die "unable to read numeric cgroup memory while healthy load drains"
  ((current_memory > peak_memory)) && peak_memory=$current_memory
  ((SECONDS < load_drain_deadline)) || die "healthy load did not drain within 60 seconds"
  sleep 1
done
set +e
wait "$load_pid"
load_rc=$?
set -e
load_pid=
((load_rc == 0)) || die "healthy load exited $load_rc"
assert_healthy_summary "$tmpdir/healthy-summary.json"

# A 32 MiB response at 64 KiB/s intentionally remains in flight far beyond the
# observation window. Cancel only after proving HTTP 200, first-byte delivery,
# sustained progress, an incomplete body at the boundary, bounded memory, and
# an unaffected healthy workload. Requiring SIGTERM's exact exit status plus FD
# convergence turns cancellation/reclamation into evidence instead of treating
# a merely-live PID as PASS.
consumer_evidence='[]'
failure_phase=cancellation
slow_capture_resources before-cancellation || die "unable to capture pre-cancellation resources"
((current_memory > peak_memory)) && peak_memory=$current_memory
jq -e --argjson tracked "$tracked_socket_inodes" '
  [.sockets[]|select(.state == "01" and (.local|endswith(":1388")))|.inode] as $incoming |
  all($tracked[]; . as $inode | $incoming | index($inode) != null)
  ' <<<"$current_resource_snapshot" >/dev/null || die "a tracked slow socket disappeared before cancellation"
jq -e --argjson tracked "$tracked_upstream_inodes" '
  [.sockets[]|select(.state == "01" and (.remote|endswith(":2328")))|.inode] as $upstream |
  all($tracked[]; . as $inode | $upstream | index($inode) != null)
  ' <<<"$current_resource_snapshot" >/dev/null || die "a tracked upstream read socket disappeared before cancellation"
# The fixed recovery budget starts BEFORE the first TERM, and includes waits,
# prefix verification, serialization and all subsequent resource sampling.
fd_convergence_started_ms=$(slow_monotonic_ms)
fd_convergence_deadline=$((fd_convergence_started_ms + 30000))
for index in $(seq 1 "$consumers"); do
  consumer_running "${slow_pids[$index]}" || die "slow consumer $index exited before cancellation"
  kill -TERM "${slow_pids[$index]}" || die "cannot cancel slow consumer $index"
done
for index in $(seq 1 "$consumers"); do
  set +e
  wait "${slow_pids[$index]}"
  curl_rc=$?
  set -e
  ((curl_rc == 143)) || die \
    "slow consumer $index cancellation returned $curl_rc instead of 143: $(<"$tmpdir/slow-$index.stderr")"
  [[ "$(response_status "$tmpdir/slow-$index.headers")" == 200 ]] || die \
    "slow consumer $index lost its verified HTTP 200 response"
  downloaded_integer=$(stat -c '%s' "$tmpdir/slow-$index.body")
  [[ "$downloaded_integer" =~ ^[0-9]+$ ]] || die "slow consumer $index has invalid partial byte count"
  ((downloaded_integer >= bytes_at_observation_end[$index] && downloaded_integer < source_bytes)) || die \
    "slow consumer $index cancellation did not preserve a bounded partial stream"
  cmp -n "$downloaded_integer" "$tmpdir/source" "$tmpdir/slow-$index.body" || die \
    "slow consumer $index partial response does not match the source prefix"
  downloaded_sha=$(sha256sum "$tmpdir/slow-$index.body" | awk '{print $1}')
  consumer_evidence=$(jq -c \
    --argjson index "$index" --argjson httpStatus 200 \
    --arg firstByteAt "${first_byte_at[$index]}" \
    --argjson bytesAtObservationEnd "${bytes_at_observation_end[$index]}" \
    --argjson progressSamples "${progress_samples[$index]}" \
    --argjson progressIncreases "${progress_increases[$index]}" \
    --argjson downloadedBytes "$downloaded_integer" --arg partialSHA256 "$downloaded_sha" \
    '. + [{index:$index,httpStatus:$httpStatus,responseHeadersReceived:true,firstByteAt:$firstByteAt,
      bytesAtObservationEnd:$bytesAtObservationEnd,progressSamples:$progressSamples,
      progressIncreases:$progressIncreases,completedNaturally:false,clientCancelled:true,
      cancellationSignal:"TERM",curlExitCode:143,downloadedBytes:$downloadedBytes,
      partialSHA256:$partialSHA256,partialChecksumVerified:true}]' <<<"$consumer_evidence")
done
slow_pids=()

# Canceled streams must release their server-side descriptors. Keep only a
# small fixed jitter allowance for unrelated health/queue activity; adding the
# consumer count here would permit every tested socket to leak.
fd_limit=$((baseline_fd + 2))
fd_convergence_samples='[]'
fd_consecutive=0
fd_required_consecutive=5
failure_phase=fd-convergence
while (($(slow_monotonic_ms) < fd_convergence_deadline)); do
  sleep 1
  remaining_ms=$((fd_convergence_deadline - $(slow_monotonic_ms)))
  ((remaining_ms > 0)) || break
  slow_capture_resources fd-convergence "$remaining_ms" || die "FD convergence sampling failed or exceeded its remaining budget"
  (($(slow_monotonic_ms) <= fd_convergence_deadline)) || die "FD convergence sample completed after the 30-second deadline"
  final_memory=$current_memory
  final_fd=$current_fd
  [[ "$final_memory" =~ ^[0-9]+$ && "$final_fd" =~ ^[0-9]+$ ]] || die \
    "unable to read numeric final cgroup/FD metrics"
  ((final_memory > peak_memory)) && peak_memory=$final_memory
  fd_convergence_samples=$(jq -c --argjson value "$final_fd" '. + [$value]' <<<"$fd_convergence_samples")
  if ((final_fd <= fd_limit)) && jq -e --argjson tracked "$tracked_all_inodes" '
    [.descriptors[] | select(.kind == "socket") | .identity] as $open |
    all($tracked[]; . as $inode | $open | index($inode) == null)
    ' <<<"$current_resource_snapshot" >/dev/null; then
    fd_consecutive=$((fd_consecutive + 1))
  else
    fd_consecutive=0
  fi
  ((fd_consecutive >= fd_required_consecutive)) && break
done
fd_convergence_finished_ms=$(slow_monotonic_ms)
((fd_convergence_finished_ms <= fd_convergence_deadline)) || die "FD convergence completed after the 30-second deadline"
((fd_consecutive >= fd_required_consecutive)) || die \
  "file descriptors did not converge for $fd_required_consecutive samples: baseline=$baseline_fd final=$final_fd limit=$fd_limit"
memory_delta=$((peak_memory - baseline_memory))
((memory_delta <= memory_limit)) || die \
  "slow consumer memory delta $memory_delta exceeds limit $memory_limit"
failure_phase=serialization

jq -n --arg status PASS --arg sourceSHA256 "$source_sha" --arg rate "$rate" \
  --arg observationStartedAt "$observation_started_at" --arg observationEndedAt "$observation_ended_at" \
  --argjson sourceBytes "$source_bytes" --argjson rateBytesPerSecond "$rate_bytes_per_second" \
  --argjson apiContainer "$api_container_identity" \
  --argjson apiBinding "$api_binding" \
  --argjson observationSeconds "$duration_seconds" --argjson consumers "$consumers" \
  --argjson consumerEvidence "$consumer_evidence" \
  --argjson memoryLimit "$memory_limit" --argjson memoryDelta "$memory_delta" \
  --argjson baselineMemory "$baseline_memory" --argjson peakMemory "$peak_memory" \
  --argjson finalMemory "$final_memory" --argjson baselineFD "$baseline_fd" \
  --argjson finalFD "$final_fd" --argjson fdLimit "$fd_limit" \
  --argjson fdConvergenceSamples "$fd_convergence_samples" \
  --argjson fdRequiredConsecutive "$fd_required_consecutive" \
  --argjson warmupStarted "$warmup_started_ms" --argjson warmupFinished "$warmup_finished_ms" \
  --argjson settleStarted "$settle_started_ms" --argjson settleFinished "$settle_finished_ms" \
  --arg readinessStartedAt "$readiness_started_at" --arg readinessFinishedAt "$readiness_finished_at" \
  --argjson readinessStarted "$readiness_started_ms" --argjson readinessFinished "$readiness_finished_ms" \
  --argjson tracked "$tracked_socket_inodes" \
  --argjson trackedUpstream "$tracked_upstream_inodes" \
  --argjson convergenceStarted "$fd_convergence_started_ms" --argjson convergenceFinished "$fd_convergence_finished_ms" \
  --argjson connectionBurst "$connection_burst" \
  --slurpfile warmup "$tmpdir/warmup-summary.json" \
  --slurpfile resourceSnapshots "$tmpdir/resource-snapshots.jsonl" \
  --slurpfile healthy "$tmpdir/healthy-summary.json" '
  {schemaVersion:3,scenario:"slow-consumer",status:$status,
    source:{bytes:$sourceBytes,sha256:$sourceSHA256},apiContainer:$apiContainer,
    apiBinding:$apiBinding,consumers:$consumers,
    perConsumerRate:$rate,rateLimitBytesPerSecond:$rateBytesPerSecond,
    observation:{startedAt:$observationStartedAt,endedAt:$observationEndedAt,
      durationSeconds:$observationSeconds},consumerEvidence:$consumerEvidence,
    boundedBehavior:{policy:"streaming-transport-backpressure",allResponsesHTTP200:true,
      allFirstBytesObserved:true,sustainedTransferObserved:true,
      activeAtObservationBoundary:$consumers,naturallyCompleted:0,
      clientCancelled:$consumers,serverInitiatedCloses:0,
      memoryWithinLimit:true,fileDescriptorsConverged:true},
    memoryBytes:{baseline:$baselineMemory,peak:$peakMemory,final:$finalMemory,
      peakDelta:$memoryDelta,limit:$memoryLimit},
    fileDescriptors:{baseline:$baselineFD,final:$finalFD,limit:$fdLimit,
      convergenceSamples:$fdConvergenceSamples,requiredConsecutive:$fdRequiredConsecutive,
      achievedConsecutive:$fdRequiredConsecutive,
      convergenceStartedMonotonicMs:$convergenceStarted,
      convergenceFinishedMonotonicMs:$convergenceFinished,deadlineMs:30000},
    preconditioning:{policy:"fixed-profile-warmup",seed:20261014,warmup:$warmup[0],connectionBurst:$connectionBurst,
      warmupStartedMonotonicMs:$warmupStarted,warmupFinishedMonotonicMs:$warmupFinished,
      baselineStableSamples:3,settleStartedMonotonicMs:$settleStarted,
      settleFinishedMonotonicMs:$settleFinished,settleDeadlineMs:10000},
    readiness:{startedAt:$readinessStartedAt,finishedAt:$readinessFinishedAt,
      startedMonotonicMs:$readinessStarted,finishedMonotonicMs:$readinessFinished,
      deadlineMs:10000,trackedSocketInodes:$tracked,trackedUpstreamSocketInodes:$trackedUpstream},
    resourceSnapshots:$resourceSnapshots,
    prematureConsumerExits:0,healthyLoad:$healthy[0]}' >"$tmpdir/success.json"
jq -L "$repo_dir/performance" -se --argjson duration "$duration_seconds" \
  'include "slow-consumer-evidence"; length == 1 and (.[0]|valid_slow_consumer($duration))' \
  "$tmpdir/success.json" >/dev/null || die "generated evidence does not satisfy the slow-consumer contract"
failure_phase=cleanup
cleanup_slow_source || die "source cleanup did not succeed"
success_json=$(<"$tmpdir/success.json")
rm -rf -- "$tmpdir" || die "temporary evidence cleanup did not succeed"
tmpdir=
tee "$output" <<<"$success_json"
