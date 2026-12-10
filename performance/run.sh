#!/usr/bin/env bash
set -Eeuo pipefail

repo_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
compose_file=${ACCEPTANCE_COMPOSE_FILE:-$repo_dir/performance/compose.yaml}
project=${ACCEPTANCE_PROJECT:-go-storage-acceptance}
state_root=${ACCEPTANCE_STATE_ROOT:-$repo_dir/artifacts/production-acceptance}
state_dir=$state_root/state
runs_dir=$state_root/runs
bin_dir=${ACCEPTANCE_BIN_DIR:-$state_root/bin}
tenants_file=${ACCEPTANCE_TENANTS_FILE:-$state_dir/tenants.json}
single_state=$state_dir/single.json
single_token_file=${ACCEPTANCE_SINGLE_TOKEN_FILE:-$state_dir/single.token}
# The Compose project is fixed globally, so its mutation lock must not move
# with an overridable artifact root.
mutation_lock=/tmp/go-storage-acceptance.lock
mutation_lock_fd=9
compose=(docker compose -p "$project" -f "$compose_file")
api_a=${ACCEPTANCE_API_A_URL:-http://127.0.0.1:15100}
api_b=${ACCEPTANCE_API_B_URL:-http://127.0.0.1:15102}
admin_a=${ACCEPTANCE_ADMIN_A_URL:-http://127.0.0.1:15101}
admin_b=${ACCEPTANCE_ADMIN_B_URL:-http://127.0.0.1:15103}
single_url=${ACCEPTANCE_SINGLE_URL:-http://127.0.0.1:15104}

log() { printf '%s %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*"; }
die() { echo "ERROR: $*" >&2; exit 1; }
require() { command -v "$1" >/dev/null || die "$1 is required"; }

application_source_hash() {
  (
    cd "$repo_dir"
    {
      find cmd internal -type f -name '*.go' -print0
      printf '%s\0' Dockerfile go.mod go.sum .dockerignore
    } | sort -z | xargs -0 sha256sum | sha256sum | awk '{print $1}'
  )
}

# storage-load's detached DELETE recovery has a hard 60s budget. Give it
# another 15s to serialize its summary and let wrappers finish/reap children.
# General-purpose timeout overrides must never shorten this safety boundary.
# slow-consumer contains a storage-load child; build-storage-load does not.
command_has_load_drain() {
  local label=${1#bounded:}
  case "$label" in
    storage-load:*|soak-load|soak-load-*|soak-load\ *|slow-consumer|slow-consumer\ *) return 0 ;;
  esac
  case "${label##*/}" in
    storage-load|storage-load\ descendants) return 0 ;;
  esac
  return 1
}

command_kill_after() {
  if command_has_load_drain "$1"; then
    printf '75s\n'
  else
    printf '%s\n' "${ACCEPTANCE_COMMAND_KILL_AFTER:-15s}"
  fi
}

command_term_grace_tenths() {
  if command_has_load_drain "$1"; then
    printf '750\n'
  else
    printf '%s\n' "${ACCEPTANCE_TERM_GRACE_TENTHS:-100}"
  fi
}

bounded_pid=
bounded_pgid=
bounded_label=
bounded_timeout() {
  local limit=$1
  shift
  [[ $# -gt 0 ]] || die "bounded_timeout requires a command"
  local saved_int saved_term saved_hup bounded_signal=0
  saved_int=$(trap -p INT || true)
  saved_term=$(trap -p TERM || true)
  saved_hup=$(trap -p HUP || true)
  bounded_label=$1
  trap 'bounded_signal=130; [[ -z ${bounded_pgid:-} ]] || terminate_process_group "$bounded_pgid" "bounded:${bounded_label:-command}" >&2 || true' INT
  trap 'bounded_signal=143; [[ -z ${bounded_pgid:-} ]] || terminate_process_group "$bounded_pgid" "bounded:${bounded_label:-command}" >&2 || true' TERM
  trap 'bounded_signal=129; [[ -z ${bounded_pgid:-} ]] || terminate_process_group "$bounded_pgid" "bounded:${bounded_label:-command}" >&2 || true' HUP
  # A new session plus --foreground keeps the complete command tree in one
  # process group without letting a background Docker CLI touch the caller's
  # controlling TTY. stdin is deliberately detached: every bounded command in
  # this harness is non-interactive.
  setsid --wait timeout --foreground --signal=TERM \
    --kill-after="$(command_kill_after "$bounded_label")" "$limit" "$@" </dev/null 9>&- &
  bounded_pid=$!
  bounded_pgid=$bounded_pid
  if ! verify_process_group_leader "$bounded_pid" "bounded:$bounded_label"; then
    terminate_process_group "$bounded_pgid" "bounded:$bounded_label" >&2 || true
    wait "$bounded_pid" 2>/dev/null || true
    bounded_pid=
    bounded_pgid=
    bounded_label=
    trap - INT TERM HUP
    [[ -z "$saved_int" ]] || eval "$saved_int"
    [[ -z "$saved_term" ]] || eval "$saved_term"
    [[ -z "$saved_hup" ]] || eval "$saved_hup"
    return 1
  fi
  local exit_code=0 completed_pgid=$bounded_pgid completed_label=$bounded_label
  if wait "$bounded_pid"; then
    exit_code=0
  else
    exit_code=$?
  fi
  terminate_process_group "$completed_pgid" "bounded:$completed_label descendants" >&2 || exit_code=1
  wait "$bounded_pid" 2>/dev/null || true
  ((bounded_signal == 0)) || exit_code=$bounded_signal
  bounded_pid=
  bounded_pgid=
  bounded_label=
  trap - INT TERM HUP
  [[ -z "$saved_int" ]] || eval "$saved_int"
  [[ -z "$saved_term" ]] || eval "$saved_term"
  [[ -z "$saved_hup" ]] || eval "$saved_hup"
  return "$exit_code"
}

# Long-running commands are always session leaders so a timeout or supervising
# shell can terminate the complete command tree, rather than only its direct
# child. These globals are intentionally visible to signal handlers.
managed_pid=
managed_pgid=
managed_label=

process_group_is_alive() {
  local pgid=${1:-}
  [[ "$pgid" =~ ^[0-9]+$ ]] && ((pgid > 1)) || return 1
  ps -eo pgid=,stat= | awk -v target="$pgid" '
    $1 == target && $2 !~ /^Z/ { found=1 }
    END { exit(found ? 0 : 1) }
  '
}

verify_process_group_leader() {
  local pid=$1 label=$2 actual
  for _ in $(seq 1 40); do
    actual=$(ps -o pgid= -p "$pid" 2>/dev/null | tr -d '[:space:]' || true)
    [[ -z "$actual" || "$actual" == "$pid" ]] && return 0
    sleep 0.05
  done
  log "$label is not a process-group leader (pid=$pid pgid=$actual)"
  return 1
}

terminate_process_group() {
  local pgid=${1:-} label=${2:-process-group}
  [[ "$pgid" =~ ^[0-9]+$ ]] && ((pgid > 1)) || return 0
  local own_pgid
  own_pgid=$(ps -o pgid= -p $$ | tr -d '[:space:]')
  if [[ "$pgid" == "$own_pgid" ]]; then
    log "refusing to terminate own process group $pgid ($label)"
    return 1
  fi
  process_group_is_alive "$pgid" || return 0
  kill -TERM -- "-$pgid" >/dev/null 2>&1 || true
  local attempts
  attempts=$(command_term_grace_tenths "$label")
  for _ in $(seq 1 "$attempts"); do
    process_group_is_alive "$pgid" || return 0
    sleep 0.1
  done
  kill -KILL -- "-$pgid" >/dev/null 2>&1 || true
  for _ in $(seq 1 50); do
    process_group_is_alive "$pgid" || return 0
    sleep 0.1
  done
  log "process group $pgid is still alive after TERM/KILL ($label)"
  return 1
}

state_set_runtime_group() {
  local file=$1 key=$2 pgid=$3 label=${4:-}
  [[ -f "$file" ]] || return 0
  (
    flock 8
    local tmp="$file.$BASHPID.group.tmp"
    jq --arg key "$key" --argjson pgid "$pgid" --arg label "$label" \
      '.[$key]=$pgid | if $label == "" then . else .managedLabel=$label end' "$file" >"$tmp"
    mv "$tmp" "$file"
  ) 8>"$file.lock"
}

state_clear_runtime_group() {
  local file=$1 key=$2
  [[ -f "$file" ]] || return 0
  (
    flock 8
    local tmp="$file.$BASHPID.group.tmp"
    jq --arg key "$key" 'del(.[$key]) | if $key == "managedPGID" then del(.managedLabel) else . end' \
      "$file" >"$tmp"
    mv "$tmp" "$file"
  ) 8>"$file.lock"
}

run_managed() {
  local label=$1 limit=$2
  shift 2
  [[ $# -gt 0 ]] || die "run_managed requires a command"
  managed_label=$label
  # Close FD 9 in workload children. The pipeline itself remains the sole
  # owner of the inherited acceptance lock, so an escaped child cannot pin it.
  setsid timeout --foreground --signal=TERM --kill-after="$(command_kill_after "$label")" \
    "$limit" "$@" 9>&- &
  managed_pid=$!
  managed_pgid=$managed_pid
  local state_file=${pipeline_state_file:-}
  [[ -z "$state_file" ]] || state_set_runtime_group "$state_file" managedPGID "$managed_pgid" "$label"

  if ! verify_process_group_leader "$managed_pid" "$label"; then
    kill -TERM "$managed_pid" >/dev/null 2>&1 || true
    wait "$managed_pid" 2>/dev/null || true
    [[ -z "$state_file" ]] || state_clear_runtime_group "$state_file" managedPGID
    managed_pid=
    managed_pgid=
    managed_label=
    return 1
  fi

  while kill -0 "$managed_pid" >/dev/null 2>&1; do
    if [[ ${supervise_heartbeat:-false} == true ]] && \
      declare -F pipeline_heartbeat_guard >/dev/null; then
      pipeline_heartbeat_guard "managed command: $label"
    fi
    if [[ ${supervise_watchdog:-false} == true && -n ${watchdog_pid:-} ]] && \
      ! kill -0 "$watchdog_pid" >/dev/null 2>&1; then
      local watchdog_exit=0
      wait "$watchdog_pid" 2>/dev/null || watchdog_exit=$?
      ((watchdog_exit != 0)) || watchdog_exit=1
      log "pre-soak watchdog exited while $label was running (exit=$watchdog_exit)"
      if declare -F pipeline_failure >/dev/null; then
        pipeline_failure "$watchdog_exit"
      fi
      terminate_process_group "$managed_pgid" "$label" || true
      return "$watchdog_exit"
    fi
    if [[ ${supervise_sampler:-false} == true && -n ${sampler_pid:-} ]] && \
      ! kill -0 "$sampler_pid" >/dev/null 2>&1; then
      # If the authoritative soak load has just ended, sampler shutdown is
      # expected; otherwise it is fatal and must interrupt the active scenario.
      if [[ -n ${load_pid:-} ]] && ! kill -0 "$load_pid" >/dev/null 2>&1; then
        sleep "${ACCEPTANCE_MANAGED_POLL_SECONDS:-1}"
        continue
      fi
      local sampler_exit=0
      wait "$sampler_pid" 2>/dev/null || sampler_exit=$?
      ((sampler_exit != 0)) || sampler_exit=1
      log "resource sampler exited while $label was running (exit=$sampler_exit)"
      if declare -F pipeline_failure >/dev/null; then
        pipeline_failure "$sampler_exit"
      fi
      terminate_process_group "$managed_pgid" "$label" || true
      return "$sampler_exit"
    fi
    sleep "${ACCEPTANCE_MANAGED_POLL_SECONDS:-1}"
  done

  local exit_code=0 completed_pgid=$managed_pgid
  wait "$managed_pid" || exit_code=$?
  # A command that daemonized descendants must not leave them behind, even if
  # its session leader exited successfully.
  terminate_process_group "$completed_pgid" "$label descendants" || exit_code=1
  [[ -z "$state_file" ]] || state_clear_runtime_group "$state_file" managedPGID
  managed_pid=
  managed_pgid=
  managed_label=
  if ((exit_code == 124)); then
    log "$label exceeded its $limit timeout"
  elif ((exit_code != 0)); then
    log "$label failed with exit code $exit_code"
  fi
  return "$exit_code"
}

foreground_signal_failure() {
  local exit_code=$1
  trap - INT TERM
  if [[ -n ${bounded_pgid:-} ]]; then
    terminate_process_group "$bounded_pgid" "bounded:${bounded_label:-foreground command}" || true
  fi
  if [[ -n ${managed_pgid:-} ]]; then
    terminate_process_group "$managed_pgid" "${managed_label:-foreground command}" || true
  fi
  exit "$exit_code"
}

install_foreground_signal_traps() {
  trap 'foreground_signal_failure 130' INT
  trap 'foreground_signal_failure 143' TERM
}

# Every command that can change the shared acceptance stack holds this lock for
# its complete lifetime.  start-soak deliberately passes the already-locked FD
# to the detached pipeline so there is no unlock/re-lock race between parent
# acknowledgement and the 72-hour child.
acquire_mutation_lock() {
  mkdir -p "$state_dir" "$runs_dir" "$bin_dir"
  exec 9>"$mutation_lock"
  flock -n 9 || die "acceptance environment is locked by another mutating command"
  export ACCEPTANCE_LOCK_OWNER_PID=$$
  export ACCEPTANCE_LOCK_FILE=$mutation_lock
}

assert_canonical_state_root() {
  local expected actual
  expected=$(realpath -m -- "$repo_dir/artifacts/production-acceptance")
  actual=$(realpath -m -- "$state_root")
  [[ "$actual" == "$expected" ]] || die \
    "ACCEPTANCE_STATE_ROOT cannot redirect the authoritative acceptance state: $actual"
}

verify_inherited_mutation_lock() {
  [[ ${ACCEPTANCE_LOCK_INHERITED:-} == 1 ]] || die "internal pipeline requires an inherited acceptance lock"
  [[ -e "/proc/$$/fd/$mutation_lock_fd" ]] || die "internal pipeline acceptance lock FD is closed"
  local actual expected
  actual=$(readlink -f "/proc/$$/fd/$mutation_lock_fd")
  expected=$(readlink -f "$mutation_lock")
  [[ "$actual" == "$expected" ]] || die "internal pipeline inherited the wrong acceptance lock"
  flock -n "$mutation_lock_fd" || die "internal pipeline does not hold the acceptance lock"
  export ACCEPTANCE_LOCK_OWNER_PID=$$
  export ACCEPTANCE_LOCK_FILE=$mutation_lock
}

service_token() {
  local secret=$1
  printf '%s' "$secret" | python3 -c '
import base64, hashlib, hmac, json, sys
secret = sys.stdin.buffer.read()
def enc(value):
    raw = json.dumps(value, separators=(",", ":")).encode()
    return base64.urlsafe_b64encode(raw).rstrip(b"=")
header = enc({"alg":"HS256","typ":"JWT"})
payload = enc({"role":"service_role","sub":"00000000-0000-0000-0000-000000000001"})
message = header + b"." + payload
signature = base64.urlsafe_b64encode(hmac.new(secret, message, hashlib.sha256).digest()).rstrip(b"=")
sys.stdout.buffer.write(message + b"." + signature)
'
}

preflight() {
  [[ "$project" == go-storage-acceptance ]] || die "project must be go-storage-acceptance"
  [[ "$api_a" == http://127.0.0.1:15100 && "$admin_a" == http://127.0.0.1:15101 &&
     "$api_b" == http://127.0.0.1:15102 && "$admin_b" == http://127.0.0.1:15103 &&
     "$single_url" == http://127.0.0.1:15104 ]] || \
    die "acceptance endpoints are fixed to the isolated Compose service bindings"
  [[ ${ACCEPTANCE_S3_URL:-http://127.0.0.1:15104/s3} == http://127.0.0.1:15104/s3 ]] || \
    die "ACCEPTANCE_S3_URL is fixed to the isolated single service binding"
  [[ ${ACCEPTANCE_API_A_PORT:-15100} == 15100 && ${ACCEPTANCE_ADMIN_A_PORT:-15101} == 15101 &&
     ${ACCEPTANCE_API_B_PORT:-15102} == 15102 && ${ACCEPTANCE_ADMIN_B_PORT:-15103} == 15103 &&
     ${ACCEPTANCE_SINGLE_PORT:-15104} == 15104 && ${ACCEPTANCE_SINGLE_ADMIN_PORT:-15105} == 15105 &&
     ${ACCEPTANCE_POSTGRES_PORT:-15132} == 15132 ]] || \
    die "acceptance published ports cannot be overridden"
  for command in docker curl jq openssl python3 go awk sha256sum flock aws dd cmp base64 date timeout setsid ps \
    realpath stat cp chmod find sort xargs uname; do require "$command"; done
  bounded_timeout 20s docker info >/dev/null
  local available_kb
  available_kb=$(df -Pk "$repo_dir" | awk 'NR==2 {print $4}')
  (( available_kb >= 20 * 1024 * 1024 )) || die "at least 20 GiB free disk is required"
  local docker_root docker_df_path workspace_device docker_device
  docker_root=$(bounded_timeout 20s docker info --format '{{.DockerRootDir}}')
  docker_df_path=$docker_root
  while [[ ! -x "$docker_df_path" && "$docker_df_path" != / ]]; do
    docker_df_path=$(dirname -- "$docker_df_path")
  done
  workspace_device=$(df -Pk "$repo_dir" | awk 'NR==2 {print $1}')
  docker_device=$(df -Pk "$docker_df_path" | awk 'NR==2 {print $1}')
  [[ -n "$workspace_device" && "$workspace_device" == "$docker_device" ]] || die \
    "acceptance artifacts and Docker data must share one monitored filesystem"
}

build_tools() {
  log "building acceptance tools"
  run_managed build-storage-load "${ACCEPTANCE_GO_BUILD_TIMEOUT:-10m}" \
    env GOTOOLCHAIN=auto go build -o "$bin_dir/storage-load" ./cmd/storage-load
  run_managed build-storage-vector-recall "${ACCEPTANCE_GO_BUILD_TIMEOUT:-10m}" \
    env GOTOOLCHAIN=auto go build -o "$bin_dir/storage-vector-recall" ./cmd/storage-vector-recall
}

wait_http() {
  local url=$1
  for _ in $(seq 1 90); do
    curl --max-time 2 --fail --silent "$url" >/dev/null 2>&1 && return 0
    sleep 1
  done
  return 1
}

service_is_ready() {
  local service=$1
  local -a containers=()
  mapfile -t containers < <(bounded_timeout 20s "${compose[@]}" ps -aq "$service" | sed '/^[[:space:]]*$/d')
  ((${#containers[@]} == 1)) || return 1
  bounded_timeout 20s docker inspect "${containers[0]}" 2>/dev/null | jq -e '
    .[0].State.Status == "running"
    and .[0].State.Running == true
    and .[0].State.Paused == false
    and .[0].State.Dead == false
    and .[0].State.OOMKilled == false
    and ((.[0].State.Health // null) == null or .[0].State.Health.Status == "healthy")
  ' >/dev/null
}

wait_services_ready() {
  local timeout_seconds=$1
  shift
  local deadline=$((SECONDS + timeout_seconds)) service ready
  while ((SECONDS < deadline)); do
    if [[ ${supervise_heartbeat:-false} == true ]] && \
      declare -F pipeline_heartbeat_guard >/dev/null; then
      pipeline_heartbeat_guard "waiting for service recovery"
    fi
    ready=true
    for service in "$@"; do
      if ! service_is_ready "$service"; then
        ready=false
        break
      fi
    done
    [[ "$ready" == true ]] && return 0
    sleep 1
  done
  for service in "$@"; do
    service_is_ready "$service" || log "service did not recover before fault marker removal: $service"
  done
  return 1
}

final_container_gate() {
  local baseline_file=$1 output_file=$2 baseline
  local services=(postgres minio iceberg-rest api-a api-b single worker)
  local states='[]' failures='[]' service baseline_id baseline_restart state
  local -a containers=()

  add_final_failure() {
    failures=$(jq -c --arg message "$1" '. + [$message]' <<<"$failures")
  }

  if [[ ! -s "$baseline_file" ]] || \
    ! baseline=$(jq -ce '.baseline | select(type == "object")' "$baseline_file"); then
    jq -n --arg status FAIL --arg checkedAt "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
      --arg error "container baseline is missing or unreadable" \
      '{status:$status,checkedAt:$checkedAt,failures:[$error],containerStates:[]}' >"$output_file"
    return 1
  fi

  for service in "${services[@]}"; do
    if ! baseline_id=$(jq -er --arg service "$service" '.[$service].containerID' <<<"$baseline") || \
      ! baseline_restart=$(jq -er --arg service "$service" '.[$service].restartCount' <<<"$baseline"); then
      add_final_failure "baseline-missing:$service"
      continue
    fi
    mapfile -t containers < <(bounded_timeout 20s "${compose[@]}" ps -aq "$service" | sed '/^[[:space:]]*$/d')
    if ((${#containers[@]} != 1)); then
      add_final_failure "container-count:$service:${#containers[@]}"
      states=$(jq -c --arg service "$service" --argjson count "${#containers[@]}" \
        '. + [{service:$service,containerID:null,containerCount:$count,status:null,running:null,
          paused:null,dead:null,health:null,oomKilled:null,restartCount:null}]' <<<"$states")
      continue
    fi
    if ! state=$(bounded_timeout 20s docker inspect "${containers[0]}" | jq -ce --arg service "$service" '
        .[0] as $container | {service:$service,containerID:$container.Id,containerCount:1,
          status:$container.State.Status,running:$container.State.Running,paused:$container.State.Paused,
          dead:$container.State.Dead,health:($container.State.Health.Status // null),
          oomKilled:$container.State.OOMKilled,restartCount:$container.RestartCount}
      '); then
      add_final_failure "container-inspect:$service"
      continue
    fi
    states=$(jq -c --argjson state "$state" '. + [$state]' <<<"$states")
    [[ $(jq -r '.containerID' <<<"$state") == "$baseline_id" ]] || add_final_failure "container-replaced:$service"
    [[ $(jq -r '.restartCount' <<<"$state") == "$baseline_restart" ]] || add_final_failure "container-restarted:$service"
    jq -e '.status == "running" and .running == true and .paused == false and .dead == false and
      .oomKilled == false and (.health == null or .health == "healthy")' \
      <<<"$state" >/dev/null || add_final_failure "container-unhealthy:$service"
  done

  local status=PASS
  [[ $(jq 'length' <<<"$failures") == 0 ]] || status=FAIL
  jq -n --arg status "$status" --arg checkedAt "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
    --argjson failures "$failures" --argjson containerStates "$states" \
    '{status:$status,checkedAt:$checkedAt,failures:$failures,containerStates:$containerStates}' >"$output_file"
  [[ "$status" == PASS ]]
}

capture_container_baseline() {
  local output_file=$1 baseline='{}' service state
  local services=(postgres minio iceberg-rest api-a api-b single worker)
  local -a containers=()
  for service in "${services[@]}"; do
    mapfile -t containers < <(bounded_timeout 20s "${compose[@]}" ps -aq "$service" | sed '/^[[:space:]]*$/d')
    ((${#containers[@]} == 1)) || die "baseline requires exactly one $service container; found ${#containers[@]}"
    state=$(bounded_timeout 20s docker inspect "${containers[0]}" | jq -ce '
      .[0] | {containerID:.Id,restartCount:.RestartCount,status:.State.Status,running:.State.Running,
        paused:.State.Paused,dead:.State.Dead,health:(.State.Health.Status // null),
        oomKilled:.State.OOMKilled,imageID:.Image}
    ')
    jq -e '.status == "running" and .running == true and .paused == false and .dead == false and
      .oomKilled == false and (.health == null or .health == "healthy")' \
      <<<"$state" >/dev/null || die "baseline container is not healthy: $service"
    baseline=$(jq -c --arg service "$service" --argjson state "$state" '.[$service]=$state' <<<"$baseline")
  done
  local tmp="$output_file.$BASHPID.tmp"
  jq -n --arg capturedAt "$(date -u +%Y-%m-%dT%H:%M:%SZ)" --argjson baseline "$baseline" \
    '{capturedAt:$capturedAt,baseline:$baseline}' >"$tmp"
  mv "$tmp" "$output_file"
}

capture_resource_baseline() {
  local output_file=$1 database_bytes minio_bytes filesystem_row minio_diagnostics
  local filesystem_device total_kb used_kb available_kb used_percent available_inodes tmp
  local docker_root docker_df_path docker_device
  database_bytes=$(bounded_timeout 30s "${compose[@]}" exec -T postgres \
    psql -X -v ON_ERROR_STOP=1 -U postgres -d control -Atqc \
    "select sum(pg_database_size(datname)) from pg_database where datallowconn")
  [[ "$database_bytes" =~ ^[0-9]+$ ]] || die "resource baseline PostgreSQL size is invalid"
  minio_diagnostics=$output_file.minio-collection.json
  minio_bytes=$(bash "$repo_dir/performance/minio-usage.sh" \
    --timeout-seconds 10 --diagnostics-file "$minio_diagnostics" -- "${compose[@]}") || \
    die "resource baseline MinIO collection failed; see $minio_diagnostics"
  [[ "$minio_bytes" =~ ^[0-9]+$ ]] || die "resource baseline MinIO size is invalid"
  filesystem_row=$(df -Pk "$repo_dir" | awk 'NR == 2 {print $1, $2, $3, $4, $5}')
  read -r filesystem_device total_kb used_kb available_kb used_percent <<<"$filesystem_row"
  available_inodes=$(df -Pi "$repo_dir" | awk 'NR == 2 {print $4}')
  docker_root=$(bounded_timeout 20s docker info --format '{{.DockerRootDir}}')
  docker_df_path=$docker_root
  while [[ ! -x "$docker_df_path" && "$docker_df_path" != / ]]; do
    docker_df_path=$(dirname -- "$docker_df_path")
  done
  docker_device=$(df -Pk "$docker_df_path" | awk 'NR == 2 {print $1}')
  [[ -n "$filesystem_device" && "$filesystem_device" == "$docker_device" &&
     "$total_kb" =~ ^[0-9]+$ && "$used_kb" =~ ^[0-9]+$ && "$available_kb" =~ ^[0-9]+$ &&
     "$used_percent" =~ ^[0-9]+%$ && "$available_inodes" =~ ^[0-9]+$ ]] || \
    die "resource baseline requires acceptance artifacts and Docker data on one valid filesystem"
  tmp=$output_file.$BASHPID.tmp
  jq -n --arg capturedAt "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
    --argjson databaseBytes "$database_bytes" --argjson minioBytes "$minio_bytes" \
    --slurpfile minioCollection "$minio_diagnostics" \
    --argjson filesystemTotalBytes "$((total_kb * 1024))" \
    --argjson filesystemUsedBytes "$((used_kb * 1024))" \
    --argjson filesystemAvailableBytes "$((available_kb * 1024))" \
    --argjson filesystemAvailableInodes "$available_inodes" \
    --arg filesystemPath "$repo_dir" --arg filesystemDevice "$filesystem_device" \
    --arg dockerRootPath "$docker_root" --arg dockerFilesystemPath "$docker_df_path" \
    --arg dockerFilesystemDevice "$docker_device" \
    '{schemaVersion:1,capturedAt:$capturedAt,databaseBytes:$databaseBytes,minioBytes:$minioBytes,
      minioCollection:$minioCollection[0],
      filesystem:{path:$filesystemPath,device:$filesystemDevice,totalBytes:$filesystemTotalBytes,
        usedBytes:$filesystemUsedBytes,availableBytes:$filesystemAvailableBytes,
        availableInodes:$filesystemAvailableInodes,dockerRootPath:$dockerRootPath,
        dockerFilesystemPath:$dockerFilesystemPath,dockerFilesystemDevice:$dockerFilesystemDevice,
        dockerDataOnSameDevice:($filesystemDevice == $dockerFilesystemDevice)}}' >"$tmp"
  mv "$tmp" "$output_file"
}

provision_tenants() {
  local count=${ACCEPTANCE_TENANTS:-8} entries='[]' tenant_max_connections=4
  for index in $(seq 0 $((count - 1))); do
    local ordinal id database secret token host bucket exists response code body expected_database_url raw_tenant_config
    printf -v ordinal '%02d' "$index"
    id="acceptance-$ordinal"
    database="acceptance_tenant_$ordinal"
    secret="acceptance-tenant-$ordinal-secret"
    token=$(service_token "$secret")
    host="$id.storage.local"
    bucket="load-$id"
    body=$(TOKEN="$token" JWT_SECRET="$secret" TENANT_DATABASE="$database" jq -cn \
      --argjson tenantMaxConnections "$tenant_max_connections" \
      '{anonKey:env.TOKEN,serviceKey:env.TOKEN,jwtSecret:env.JWT_SECRET,
        databaseUrl:("postgresql://postgres:postgres@postgres:5432/"+env.TENANT_DATABASE+"?sslmode=disable"),
        maxConnections:$tenantMaxConnections,
        features:{
          s3Protocol:{enabled:true},
          vectorBuckets:{enabled:true,maxBuckets:20,maxIndexes:40},
          icebergCatalog:{enabled:false,maxNamespaces:10,maxTables:10,maxCatalogs:2}
        }}')
    exists=$(bounded_timeout 30s "${compose[@]}" exec -T postgres psql -U postgres -d control -Atqc \
      "select exists(select 1 from pg_database where datname='$database')")
    if [[ "$exists" != t ]]; then
      bounded_timeout 30s "${compose[@]}" exec -T postgres createdb -U postgres "$database"
    fi
    response=$(curl --max-time 10 --silent --show-error --write-out $'\n%{http_code}' \
      -H 'apikey: acceptance-admin-key' "$admin_a/tenants/$id")
    code=${response##*$'\n'}
    response=${response%$'\n'*}
    if [[ "$code" == 404 ]]; then
      response=$(curl --max-time 60 --silent --show-error --write-out $'\n%{http_code}' \
        -X POST -H 'apikey: acceptance-admin-key' -H 'content-type: application/json' \
        --data-binary @- "$admin_a/tenants/$id" <<<"$body")
      code=${response##*$'\n'}
      response=${response%$'\n'*}
      if [[ "$code" != 201 ]]; then
        printf '%s\n' "$response" >&2
        die "create tenant $id returned HTTP $code"
      fi
    elif [[ "$code" == 200 ]]; then
      response=$(curl --max-time 60 --silent --show-error --write-out $'\n%{http_code}' \
        -X PUT -H 'apikey: acceptance-admin-key' -H 'content-type: application/json' \
        --data-binary @- "$admin_a/tenants/$id" <<<"$body")
      code=${response##*$'\n'}
      response=${response%$'\n'*}
      if [[ "$code" != 204 ]]; then
        printf '%s\n' "$response" >&2
        die "normalize tenant $id returned HTTP $code"
      fi
    else
      die "inspect tenant $id returned HTTP $code"
    fi
    response=$(curl --max-time 10 --silent --show-error --write-out $'\n%{http_code}' \
      -H 'apikey: acceptance-admin-key' "$admin_a/tenants/$id")
    code=${response##*$'\n'}
    response=${response%$'\n'*}
    [[ "$code" == 200 ]] || die "read-after-write for tenant $id returned HTTP $code"
    expected_database_url="postgresql://postgres:postgres@postgres:5432/$database?sslmode=disable"
    DATABASE_URL="$expected_database_url" TOKEN="$token" JWT_SECRET="$secret" jq -e \
      --argjson tenantMaxConnections "$tenant_max_connections" '
      .databaseUrl == env.DATABASE_URL and .databasePoolUrl == null and
      .anonKey == env.TOKEN and .serviceKey == env.TOKEN and .jwtSecret == env.JWT_SECRET and
      .maxConnections == $tenantMaxConnections and
      .features.s3Protocol.enabled == true and
      .features.vectorBuckets.enabled == true and
      .features.vectorBuckets.maxBuckets == 20 and .features.vectorBuckets.maxIndexes == 40 and
      .features.icebergCatalog.maxNamespaces == 10 and
      .features.icebergCatalog.maxTables == 10 and .features.icebergCatalog.maxCatalogs == 2
    ' <<<"$response" >/dev/null || die "tenant $id does not match the isolated acceptance identity/configuration"
    raw_tenant_config=$(bounded_timeout 30s "${compose[@]}" exec -T postgres psql -U postgres -d control -Atqc \
      "select concat_ws('|',max_connections,feature_s3_protocol,feature_iceberg_catalog,feature_iceberg_catalog_max_namespaces,feature_iceberg_catalog_max_tables,feature_iceberg_catalog_max_catalogs,feature_vector_buckets,feature_vector_buckets_max_buckets,feature_vector_buckets_max_indexes) from public.tenants where id='$id'")
    [[ "$raw_tenant_config" == "$tenant_max_connections|t|f|10|10|2|t|20|40" ]] || \
      die "tenant $id raw feature topology drifted: $raw_tenant_config"
    local ready=false
    for _ in $(seq 1 90); do
      if curl --max-time 10 --silent -H 'apikey: acceptance-admin-key' "$admin_a/tenants/$id/migrations" | jq -e '.isLatest == true' >/dev/null 2>&1; then
        ready=true
        break
      fi
      sleep 1
    done
    [[ "$ready" == true ]] || die "tenant $id migration did not become current"
    response=$(printf 'header = "Authorization: Bearer %s"\nheader = "X-Forwarded-Host: %s"\n' "$token" "$host" | \
      curl --config - --max-time 20 --silent --show-error --write-out $'\n%{http_code}' \
        -X POST -H 'content-type: application/json' \
        --data "{\"id\":\"$bucket\",\"name\":\"$bucket\",\"public\":false}" "$api_a/bucket")
    code=${response##*$'\n'}
    body=${response%$'\n'*}
    if [[ "$code" != 200 ]]; then
      [[ "$code" == 400 ]] && jq -e '
        ((.statusCode | tostring) == "409") and .code == "BucketAlreadyExists"
      ' <<<"$body" >/dev/null || die "create load bucket for $id returned HTTP $code: $body"
    fi
    response=$(printf 'header = "Authorization: Bearer %s"\nheader = "X-Forwarded-Host: %s"\n' "$token" "$host" | \
      curl --config - --max-time 20 --silent --show-error --write-out $'\n%{http_code}' \
        "$api_a/bucket/$bucket")
    code=${response##*$'\n'}
    body=${response%$'\n'*}
    [[ "$code" == 200 ]] || die "read back load bucket for $id returned HTTP $code: $body"
    jq -e --arg bucket "$bucket" '
      .id == $bucket and .name == $bucket and .public == false
    ' <<<"$body" >/dev/null || die "load bucket for $id does not match the acceptance fixture"
    entries=$(TENANT_ID="$id" TOKEN="$token" TENANT_HOST="$host" TENANT_BUCKET="$bucket" \
      TENANT_DATABASE="$database" jq -c \
      '. + [{id:env.TENANT_ID,token:env.TOKEN,host:env.TENANT_HOST,
        bucket:env.TENANT_BUCKET,database:env.TENANT_DATABASE}]' <<<"$entries")
  done
  printf '%s\n' "$entries" | jq . >"$tenants_file"
  chmod 600 "$tenants_file"
  local single_token
  single_token=$(service_token acceptance-single-jwt-secret)
  printf '%s\n' "$single_token" >"$single_token_file"
  chmod 600 "$single_token_file"
  jq -n --arg tokenFile "$single_token_file" \
    '{tokenFile:$tokenFile,bucket:"acceptance-single"}' >"$single_state"
  chmod 600 "$single_state"
}

up() {
  preflight
  local source_hash_before source_hash_after image_source_hash
  source_hash_before=$(application_source_hash)
  log "building isolated acceptance image"
  run_managed docker-build "${ACCEPTANCE_DOCKER_BUILD_TIMEOUT:-30m}" \
    docker build --build-arg "ACCEPTANCE_SOURCE_SHA256=$source_hash_before" \
      -t go-storage-acceptance:local "$repo_dir"
  source_hash_after=$(application_source_hash)
  [[ "$source_hash_after" == "$source_hash_before" ]] || \
    die "application build inputs changed while the acceptance image was building"
  image_source_hash=$(bounded_timeout 20s docker image inspect go-storage-acceptance:local \
    --format '{{index .Config.Labels "io.go-storage.acceptance.source-sha256"}}')
  [[ "$image_source_hash" == "$source_hash_before" ]] || \
    die "acceptance image source label does not match the build inputs"
  log "starting isolated acceptance stack"
  run_managed compose-up "${ACCEPTANCE_COMPOSE_UP_TIMEOUT:-15m}" \
    "${compose[@]}" up -d --wait
  local binding service target_port expected_binding actual_binding
  local expected_image container_id actual_image
  for binding in \
    'api-a 5000 127.0.0.1:15100' 'api-a 5001 127.0.0.1:15101' \
    'api-b 5000 127.0.0.1:15102' 'api-b 5001 127.0.0.1:15103' \
    'single 5000 127.0.0.1:15104' 'single 5001 127.0.0.1:15105' \
    'postgres 5432 127.0.0.1:15132'; do
    read -r service target_port expected_binding <<<"$binding"
    actual_binding=$(bounded_timeout 20s "${compose[@]}" port "$service" "$target_port")
    [[ "$actual_binding" == "$expected_binding" ]] || \
      die "$service:$target_port is published at $actual_binding, want $expected_binding"
  done
  expected_image=$(bounded_timeout 20s docker image inspect go-storage-acceptance:local --format '{{.Id}}')
  for service in api-a api-b single worker; do
    container_id=$(bounded_timeout 20s "${compose[@]}" ps -q "$service")
    [[ -n "$container_id" ]] || die "$service container is missing after compose up"
    actual_image=$(bounded_timeout 20s docker inspect "$container_id" --format '{{.Image}}')
    [[ "$actual_image" == "$expected_image" ]] || \
      die "$service is not running the freshly built acceptance image"
  done
  wait_http "$admin_a/status" || die "api-a admin endpoint did not become ready"
  wait_http "$admin_b/status" || die "api-b admin endpoint did not become ready"
  wait_http "$single_url/status" || die "single API did not become ready"
  provision_tenants
  build_tools
  bounded_timeout 30s "${compose[@]}" ps
}

new_run_dir() {
  local prefix=$1 run_id
  run_id="$prefix-$(date -u +%Y%m%dT%H%M%SZ)-$RANDOM"
  run_dir="$runs_dir/$run_id"
  mkdir -p "$run_dir"
  printf '%s' "$run_dir"
}

create_harness_snapshot() {
  local run_dir=$1 source_hash=$2 image_id=$3
  local harness_dir=$run_dir/harness manifest=$run_dir/harness-manifest.json
  mkdir -p "$harness_dir/performance" "$harness_dir/bin" "$harness_dir/source" "$harness_dir/environment"
  cp -a "$repo_dir/performance/." "$harness_dir/performance/"
  cp -a "$bin_dir/storage-load" "$bin_dir/storage-vector-recall" "$harness_dir/bin/"
  cp -a "$repo_dir/Dockerfile" "$repo_dir/go.mod" "$repo_dir/go.sum" "$harness_dir/source/"

  local docker_client docker_server compose_version kernel_version go_version
  docker_client=$(bounded_timeout 20s docker version --format '{{.Client.Version}}')
  docker_server=$(bounded_timeout 20s docker version --format '{{.Server.Version}}')
  compose_version=$(bounded_timeout 20s docker compose version --short)
  kernel_version=$(uname -srmo)
  go_version=$(go version)
  jq -n --arg dockerClient "$docker_client" --arg dockerServer "$docker_server" \
    --arg dockerCompose "$compose_version" --arg kernel "$kernel_version" --arg go "$go_version" \
    '{docker:{client:$dockerClient,server:$dockerServer,compose:$dockerCompose},kernel:$kernel,go:$go}' \
    >"$harness_dir/environment/runtime.json"
  bounded_timeout 30s "${compose[@]}" config --format json >"$harness_dir/environment/compose-rendered.json"
  bounded_timeout 20s docker image inspect go-storage-acceptance:local | jq -e '
    .[0] | {imageID:.Id,
      sourceSHA256:.Config.Labels["io.go-storage.acceptance.source-sha256"]}
  ' >"$harness_dir/environment/image.json"

  local files='[]' file relative digest bytes executable
  while IFS= read -r -d '' file; do
    relative=${file#"$run_dir/"}
    digest=$(sha256sum "$file" | awk '{print $1}')
    bytes=$(stat -c '%s' "$file")
    executable=false
    [[ -x "$file" ]] && executable=true
    files=$(jq -c --arg path "$relative" --arg sha256 "$digest" --argjson bytes "$bytes" \
      --argjson executable "$executable" \
      '. + [{path:$path,sha256:$sha256,bytes:$bytes,executable:$executable}]' <<<"$files")
  done < <(find "$harness_dir" -type f -print0 | sort -z)

  jq -n --arg capturedAt "$(date -u +%Y-%m-%dT%H:%M:%SZ)" --arg runDir "$run_dir" \
    --arg sourceSHA256 "$source_hash" --arg imageID "$image_id" --argjson files "$files" \
    '{schemaVersion:1,capturedAt:$capturedAt,runDir:$runDir,sourceSHA256:$sourceSHA256,
      imageID:$imageID,files:$files}' >"$manifest"
  chmod -R a-w "$harness_dir"
  chmod 0444 "$manifest"
  verify_harness_manifest "$run_dir"
}

verify_harness_manifest() {
  local run_dir=$1
  local manifest=$run_dir/harness-manifest.json harness_dir=$run_dir/harness
  [[ -f "$manifest" && -d "$harness_dir" ]] || die "immutable harness or manifest is missing"
  jq -e --arg runDir "$run_dir" '
    type == "object" and .schemaVersion == 1 and .runDir == $runDir and
    (.capturedAt | type == "string" and fromdateiso8601 > 0) and
    (.sourceSHA256 | type == "string" and test("^[0-9a-f]{64}$")) and
    (.imageID | type == "string" and length > 0) and
    (.files | type == "array" and length > 0) and
    ([.files[].path] | length == (unique | length)) and
    all(.files[];
      (.path | type == "string" and startswith("harness/") and
        (contains("/../") or startswith("../") or endswith("/..") or startswith("/")) == false) and
      (.sha256 | type == "string" and test("^[0-9a-f]{64}$")) and
      (.bytes | type == "number" and floor == . and . >= 0) and
      (.executable | type == "boolean"))
  ' "$manifest" >/dev/null || die "immutable harness manifest is malformed"

  local expected_paths actual_paths
  expected_paths=$(jq -r '.files[].path' "$manifest" | sort)
  actual_paths=$(find "$harness_dir" -type f -printf '%P\n' | sed 's#^#harness/#' | sort)
  [[ "$actual_paths" == "$expected_paths" ]] || die "immutable harness file set changed"

  local path digest bytes executable absolute canonical actual_digest actual_bytes actual_executable
  while IFS=$'\t' read -r path digest bytes executable; do
    absolute=$run_dir/$path
    canonical=$(realpath -e -- "$absolute") || die "immutable harness file is missing: $path"
    [[ "$canonical" == "$harness_dir/"* ]] || die "immutable harness path escaped its root: $path"
    actual_digest=$(sha256sum "$canonical" | awk '{print $1}')
    actual_bytes=$(stat -c '%s' "$canonical")
    actual_executable=false
    [[ -x "$canonical" ]] && actual_executable=true
    [[ "$actual_digest" == "$digest" && "$actual_bytes" == "$bytes" && \
      "$actual_executable" == "$executable" ]] || die "immutable harness file changed: $path"
  done < <(jq -r '.files[] | [.path,.sha256,(.bytes|tostring),(.executable|tostring)] | @tsv' "$manifest")

  for path in \
    harness/bin/storage-load harness/bin/storage-vector-recall \
    harness/environment/image.json \
    harness/performance/run.sh harness/performance/acceptance-lock.sh harness/performance/sample-resources.sh \
    harness/performance/minio-usage.sh \
    harness/performance/pre-soak-watchdog.sh harness/performance/validate-pre-soak-watchdog.sh \
    harness/performance/acceptance-evidence.jq \
    harness/performance/assertions.sh harness/performance/queue-snapshot.sh \
    harness/performance/validate-capacity.sh \
    harness/performance/validate-run.sh harness/performance/validate-scenarios.sh \
    harness/performance/tus-cross-pod.sh harness/performance/tenant-isolation.sh \
    harness/performance/s3-multipart.sh \
    harness/performance/slow-consumer.sh harness/performance/slow-consumer-resources.sh \
    harness/performance/slow-consumer-evidence.jq \
    harness/performance/fault-postgres-s3.sh \
    harness/performance/iceberg-delete-reconcile.sh harness/performance/iceberg-ownership.jq \
    harness/performance/compose.yaml \
    harness/performance/init.sql; do
    jq -e --arg path "$path" 'any(.files[]; .path == $path)' "$manifest" >/dev/null || \
      die "immutable harness manifest is missing $path"
  done
}

duration_seconds() {
  local duration=$1 value unit
  if [[ "$duration" =~ ^([1-9][0-9]*)(s|m|h)$ ]]; then
    value=${BASH_REMATCH[1]}
    unit=${BASH_REMATCH[2]}
    case "$unit" in
      s) printf '%s\n' "$value" ;;
      m) printf '%s\n' "$((value * 60))" ;;
      h) printf '%s\n' "$((value * 3600))" ;;
    esac
    return
  fi
  die "unsupported duration '$duration'; use an integer followed by s, m, or h"
}

run_load() {
  local output_dir=$1 duration=$2 rps=$3 allow_errors=${4:-false}
  mkdir -p "$output_dir"
  local args=(
    --endpoints "$api_a,$api_b" --tenants "$tenants_file"
    --duration "$duration" --rps "$rps" --hot-tenant-fraction 0.70
    --hot-key-fraction 0 --payload-sizes "4096,65536,1048576"
    --report-interval 60s --output "$output_dir/summary.json" --events "$output_dir/events.jsonl"
  )
  if [[ -n ${ACCEPTANCE_LOAD_SEED:-} ]]; then
    [[ "$ACCEPTANCE_LOAD_SEED" =~ ^-?[0-9]+$ ]] || die "ACCEPTANCE_LOAD_SEED must be an integer"
    args+=(--seed "$ACCEPTANCE_LOAD_SEED")
  fi
  [[ "$allow_errors" == true ]] && args+=(
    --allow-errors
    --max-error-rate "${ACCEPTANCE_OVERLOAD_MAX_ERROR_RATE:-0.01}"
    --max-drop-rate "${ACCEPTANCE_OVERLOAD_MAX_DROP_RATE:-0.01}"
  )
  local duration_s timeout_s
  duration_s=$(duration_seconds "$duration")
  timeout_s=$((duration_s + ${ACCEPTANCE_LOAD_TIMEOUT_GRACE_SECONDS:-120}))
  run_managed "storage-load:$output_dir" "${timeout_s}s" "$bin_dir/storage-load" "${args[@]}"
  local peak_rps=${ACCEPTANCE_PEAK_RPS:?ACCEPTANCE_PEAK_RPS is required}
  local max_completed=${ACCEPTANCE_QUEUE_MAX_COMPLETED:-$((peak_rps * 120 + 8192))}
  local max_archive_completed=${ACCEPTANCE_QUEUE_MAX_ARCHIVE_COMPLETED:-$((peak_rps * 4500 + 16384))}
  run_managed "queue-snapshot:$output_dir" "${ACCEPTANCE_QUEUE_SNAPSHOT_TIMEOUT:-3m}" env \
    ACCEPTANCE_TENANTS_FILE="$tenants_file" ACCEPTANCE_OUTPUT="$output_dir/queue.json" \
    ACCEPTANCE_QUEUE_MAX_CREATED_RETRY=4096 ACCEPTANCE_QUEUE_MAX_ACTIVE=512 \
    ACCEPTANCE_QUEUE_MAX_COMPLETED="$max_completed" \
    ACCEPTANCE_QUEUE_MAX_ARCHIVE_COMPLETED="$max_archive_completed" \
    "$repo_dir/performance/queue-snapshot.sh"
}

capacity() {
  local peak_rps=${ACCEPTANCE_PEAK_RPS:?ACCEPTANCE_PEAK_RPS must define the 100% transaction rate}
  [[ "$peak_rps" =~ ^[1-9][0-9]*$ ]] && ((peak_rps >= 4 && peak_rps % 4 == 0)) || \
    die "ACCEPTANCE_PEAK_RPS must be a positive multiple of 4 so every percentage stage is exact"
  local warmup=${ACCEPTANCE_CAPACITY_WARMUP:-5m}
  local measure=${ACCEPTANCE_CAPACITY_MEASURE:-15m}
  local recovery=${ACCEPTANCE_CAPACITY_RECOVERY:-5m}
  local target_dir=${1:-$(new_run_dir capacity)}
  mkdir -p "$target_dir/capacity"
  jq -n --argjson peakRPS "$peak_rps" --arg warmup "$warmup" --arg measure "$measure" --arg recovery "$recovery" \
    '{peakRPS:$peakRPS,warmup:$warmup,measure:$measure,recovery:$recovery,percentages:[25,50,75,100,125]}' \
    >"$target_dir/capacity/config.json"
  for percentage in 25 50 75 100 125; do
    local rps=$((peak_rps * percentage / 100))
    (( rps > 0 )) || rps=1
    log "capacity ${percentage}% warmup at ${rps} tx/s"
    run_load "$target_dir/capacity/${percentage}-warmup" "$warmup" "$rps" "$([[ $percentage == 125 ]] && echo true || echo false)"
    log "capacity ${percentage}% measurement at ${rps} tx/s"
    run_load "$target_dir/capacity/${percentage}" "$measure" "$rps" "$([[ $percentage == 125 ]] && echo true || echo false)"
    local recovery_percentage=25
    [[ "$percentage" == 125 ]] && recovery_percentage=50
    local low_rps=$((peak_rps * recovery_percentage / 100)); (( low_rps > 0 )) || low_rps=1
    run_load "$target_dir/capacity/${percentage}-recovery" "$recovery" "$low_rps"
  done
  local run_config=${2:-}
  local validation_args=("$target_dir/capacity")
  [[ -z "$run_config" ]] || validation_args+=("$run_config")
  "$repo_dir/performance/validate-capacity.sh" "${validation_args[@]}"
  log "capacity evidence: $target_dir/capacity"
}

vector_recall() {
  local target=$1
  [[ -f "$single_token_file" ]] || die "single-tenant token file is missing: $single_token_file"
  run_managed vector-recall "${ACCEPTANCE_VECTOR_TIMEOUT:-20m}" \
    "$bin_dir/storage-vector-recall" --base-url "$single_url" --token-file "$single_token_file" \
    --n "${ACCEPTANCE_VECTOR_N:-5000}" --d "${ACCEPTANCE_VECTOR_DIMENSION:-128}" \
    --q "${ACCEPTANCE_VECTOR_QUERIES:-200}" \
    --threshold "${ACCEPTANCE_VECTOR_RECALL_THRESHOLD:-0.95}" \
    --p5-threshold "${ACCEPTANCE_VECTOR_P5_THRESHOLD:-0.80}" \
    --database-url "postgresql://postgres:postgres@127.0.0.1:${ACCEPTANCE_POSTGRES_PORT:-15132}/storage_vectors?sslmode=disable" \
    --tenant-id acceptance-single --output "$target"
}

scenario_matrix() {
  local dir=$1 slow_duration slow_seconds slow_timeout
  local -a fault_marker_env=()
  [[ -z ${fault_marker:-} ]] || fault_marker_env=("ACCEPTANCE_FAULT_MARKER=$fault_marker")
  mkdir -p "$dir"
  run_managed tus-cross-pod "${ACCEPTANCE_TUS_TIMEOUT:-10m}" env \
    ACCEPTANCE_TENANTS_FILE="$tenants_file" ACCEPTANCE_OUTPUT="$dir/tus-cross-pod.json" \
    "$repo_dir/performance/tus-cross-pod.sh"
  run_managed tenant-isolation "${ACCEPTANCE_TENANT_ISOLATION_TIMEOUT:-5m}" env \
    ACCEPTANCE_TENANTS_FILE="$tenants_file" ACCEPTANCE_OUTPUT="$dir/tenant-isolation.json" \
    "$repo_dir/performance/tenant-isolation.sh"
  run_managed s3-multipart "${ACCEPTANCE_MULTIPART_TIMEOUT:-10m}" env \
    ACCEPTANCE_OUTPUT="$dir/s3-multipart.json" "$repo_dir/performance/s3-multipart.sh"
  vector_recall "$dir/vector-recall.json"
  slow_duration=${ACCEPTANCE_SLOW_DURATION:-30s}
  slow_seconds=${ACCEPTANCE_SLOW_DURATION_SECONDS:-30}
  [[ "$slow_seconds" =~ ^[1-9][0-9]*$ ]] || die "ACCEPTANCE_SLOW_DURATION_SECONDS must be a positive integer"
  slow_timeout=$((slow_seconds + ${ACCEPTANCE_SCENARIO_TIMEOUT_GRACE_SECONDS:-180}))
  run_managed slow-consumer "${slow_timeout}s" env \
    ACCEPTANCE_TENANTS_FILE="$tenants_file" ACCEPTANCE_LOAD_BINARY="$bin_dir/storage-load" \
    ACCEPTANCE_OUTPUT="$dir/slow-consumer.json" \
    ACCEPTANCE_SLOW_DURATION="$slow_duration" \
    ACCEPTANCE_SLOW_DURATION_SECONDS="$slow_seconds" \
    "$repo_dir/performance/slow-consumer.sh"
  run_managed postgres-s3-faults "${ACCEPTANCE_POSTGRES_S3_FAULT_TIMEOUT:-15m}" env \
    "${fault_marker_env[@]}" \
    ACCEPTANCE_OUTPUT="$dir/postgres-s3-faults.json" "$repo_dir/performance/fault-postgres-s3.sh"
  [[ -z ${fault_marker:-} || ! -e "$fault_marker" ]] || die "postgres/minio scenario left its fault marker active"
  run_managed iceberg-delete-reconcile "${ACCEPTANCE_ICEBERG_TIMEOUT:-15m}" env \
    "${fault_marker_env[@]}" \
    ACCEPTANCE_OUTPUT="$dir/iceberg-delete-reconcile.json" \
    "$repo_dir/performance/iceberg-delete-reconcile.sh"
  [[ -z ${fault_marker:-} || ! -e "$fault_marker" ]] || die "Catalog scenario left its fault marker active"
}

validate_scenario_matrix() {
  local dir=$1 mode=$2 output=$3 tmp
  tmp=$output.$BASHPID.tmp
  rm -f -- "$tmp"
  if ! run_managed "$mode-scenario-contract-validation" \
      "${ACCEPTANCE_SCENARIO_VALIDATION_TIMEOUT:-5m}" \
      "$repo_dir/performance/validate-scenarios.sh" "$dir" "$mode" >"$tmp"; then
    rm -f -- "$tmp"
    return 1
  fi
  jq -e --arg mode "$mode" --arg scenarioDir "$(realpath -e -- "$dir")" '
    type == "object" and .schemaVersion == 1 and .status == "PASS" and
    .mode == $mode and .scenarioDir == $scenarioDir and .validatedScenarios == 7 and
    (.validatedAt | type == "string" and (try fromdateiso8601 catch null) != null)
  ' "$tmp" >/dev/null || {
    rm -f -- "$tmp"
    die "$mode scenario validator returned malformed success evidence"
  }
  mv -- "$tmp" "$output"
}

assert_until_converged() {
  local target=$1 timeout=${ACCEPTANCE_ASSERT_TIMEOUT_SECONDS:-300} interval=5
  local deadline=$((SECONDS + timeout))
  while ((SECONDS < deadline)); do
    if run_managed residual-assertions-attempt "${ACCEPTANCE_ASSERT_ATTEMPT_TIMEOUT:-2m}" env \
      ACCEPTANCE_TENANTS_FILE="$tenants_file" ACCEPTANCE_OUTPUT="$target.tmp" \
      "$repo_dir/performance/assertions.sh" >/dev/null 2>&1; then
      mv "$target.tmp" "$target"
      return 0
    fi
    sleep "$interval"
  done
  run_managed residual-assertions-final "${ACCEPTANCE_ASSERT_ATTEMPT_TIMEOUT:-2m}" env \
    ACCEPTANCE_TENANTS_FILE="$tenants_file" ACCEPTANCE_OUTPUT="$target" \
    "$repo_dir/performance/assertions.sh"
}

smoke() {
  up
  local dir
  dir=$(new_run_dir smoke)
  log "running short acceptance smoke in $dir"
  capture_container_baseline "$dir/container-baseline.json"
  # Match the highest supported full-run workpoint. Keep smoke windows long
  # enough that the final in-flight drain does not dominate achieved TPS; the
  # formal 5-minute/15-minute/5-minute stages remain fixed below the smoke
  # override and are still validated by the strict full-run gate.
  ACCEPTANCE_PEAK_RPS=${ACCEPTANCE_SMOKE_PEAK_RPS:-32} \
    ACCEPTANCE_LOAD_SEED=${ACCEPTANCE_SMOKE_LOAD_SEED:-20261009} \
    ACCEPTANCE_CAPACITY_WARMUP=${ACCEPTANCE_SMOKE_WARMUP:-10s} \
    ACCEPTANCE_CAPACITY_MEASURE=${ACCEPTANCE_SMOKE_MEASURE:-30s} \
    ACCEPTANCE_CAPACITY_RECOVERY=${ACCEPTANCE_SMOKE_RECOVERY:-10s} capacity "$dir"
  ACCEPTANCE_VECTOR_N=${ACCEPTANCE_SMOKE_VECTOR_N:-2000} \
    ACCEPTANCE_VECTOR_DIMENSION=${ACCEPTANCE_SMOKE_VECTOR_DIMENSION:-32} \
    ACCEPTANCE_VECTOR_QUERIES=${ACCEPTANCE_SMOKE_VECTOR_QUERIES:-50} \
    ACCEPTANCE_VECTOR_RECALL_THRESHOLD=0.95 \
    ACCEPTANCE_VECTOR_P5_THRESHOLD=0.80 \
    ACCEPTANCE_SLOW_DURATION=${ACCEPTANCE_SMOKE_SLOW_DURATION:-15s} \
  ACCEPTANCE_SLOW_DURATION_SECONDS=${ACCEPTANCE_SMOKE_SLOW_SECONDS:-15} \
  scenario_matrix "$dir/scenarios"
  validate_scenario_matrix "$dir/scenarios" smoke "$dir/scenarios-validation.json"
  assert_until_converged "$dir/residuals.json"
  run_managed final-container-gate "${ACCEPTANCE_FINAL_GATE_TIMEOUT:-5m}" \
    "$0" _final-container-gate "$dir/container-baseline.json" "$dir/final-container-gate.json"
  jq -n --arg status PASS --arg runDir "$dir" --arg completedAt "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
    '{status:$status,runDir:$runDir,completedAt:$completedAt}' >"$dir/result.json"
  log "smoke PASS: $dir"
}

write_state() {
  local file=$1 stage=$2 status=$3
  (
    flock 8
    local tmp="$file.$BASHPID.state.tmp" now
    now=$(date -u +%Y-%m-%dT%H:%M:%SZ)
    jq --arg stage "$stage" --arg status "$status" --arg updatedAt "$now" \
      '.stage=$stage | .status=$status | .updatedAt=$updatedAt | .heartbeatAt=$updatedAt' \
      "$file" >"$tmp"
    mv "$tmp" "$file"
  ) 8>"$file.lock"
}

mark_failed_state() {
  local file=$1 exit_code=$2
  [[ -f "$file" ]] || return 1
  (
    flock 8
    local tmp="$file.$BASHPID.failed.tmp" now
    now=$(date -u +%Y-%m-%dT%H:%M:%SZ)
    jq --arg status FAILED --arg updatedAt "$now" --argjson exitCode "$exit_code" \
      '.failedStage=(.failedStage // .stage // "unknown") | .failedAt=(.failedAt // $updatedAt) |
       .status=$status | .updatedAt=$updatedAt | .heartbeatAt=$updatedAt |
       .exitCode=(.exitCode // $exitCode)' "$file" >"$tmp"
    mv "$tmp" "$file"
  ) 8>"$file.lock"
}

heartbeat_state() {
  local file=$1
  [[ -f "$file" ]] || return 1
  (
    flock 8
    local tmp="$file.$BASHPID.heartbeat.tmp" now
    now=$(date -u +%Y-%m-%dT%H:%M:%SZ)
    jq --arg now "$now" '.heartbeatAt=$now | .updatedAt=$now' "$file" >"$tmp"
    mv "$tmp" "$file"
  ) 8>"$file.lock"
}

heartbeat_loop() {
  local file=$1 parent_pid=$2 run_dir=$3 interval=${ACCEPTANCE_HEARTBEAT_INTERVAL_SECONDS:-60}
  [[ "$interval" =~ ^[1-9][0-9]*$ ]] || die "ACCEPTANCE_HEARTBEAT_INTERVAL_SECONDS must be a positive integer"
  while [[ -r "/proc/$parent_pid/cmdline" ]] && \
    tr '\0' ' ' <"/proc/$parent_pid/cmdline" | grep -F -- "_pipeline $run_dir" >/dev/null; do
    heartbeat_state "$file"
    sleep "$interval"
  done
}

record_soak_start() {
  local run_dir=$1 state_file=$2
  local started_epoch started_at expected_at tmp soak_duration soak_seconds
  soak_duration=$(jq -er '.soakDuration' "$run_dir/config.json")
  soak_seconds=$(duration_seconds "$soak_duration")
  started_epoch=$(date +%s)
  started_at=$(date -u -d "@$started_epoch" +%Y-%m-%dT%H:%M:%SZ)
  expected_at=$(date -u -d "@$((started_epoch + soak_seconds))" +%Y-%m-%dT%H:%M:%SZ)

  tmp=$run_dir/config.json.$BASHPID.soak-start.tmp
  jq --arg soakStartedAt "$started_at" --arg expectedNoEarlierThan "$expected_at" \
    '.soakStartedAt=$soakStartedAt | .expectedNoEarlierThan=$expectedNoEarlierThan' \
    "$run_dir/config.json" >"$tmp"
  mv "$tmp" "$run_dir/config.json"

  tmp=$run_dir/runtime.json.$BASHPID.start.tmp
  jq -n --arg soakStartedAt "$started_at" --arg soakExpectedEndAt "$expected_at" '
    {schemaVersion:1,soakStartedAt:$soakStartedAt,soakExpectedEndAt:$soakExpectedEndAt,
      soakFinishedAt:null,soakElapsedSeconds:null,loadExitCode:null,samplerExitCode:null,
      runtimeCounts:{periodic:0,faults:0,capacityStages:15,preSoakScenarios:7}}
  ' >"$tmp"
  mv "$tmp" "$run_dir/runtime.json"

  (
    flock 8
    tmp=$state_file.$BASHPID.soak-start.tmp
    jq --arg soakStartedAt "$started_at" --arg soakExpectedEndAt "$expected_at" \
      '.soakStartedAt=$soakStartedAt | .soakExpectedEndAt=$soakExpectedEndAt' "$state_file" >"$tmp"
    mv "$tmp" "$state_file"
  ) 8>"$state_file.lock"
}

finalize_runtime() {
  local run_dir=$1 load_exit=$2 sampler_exit=$3 periodic_count=$4 fault_count=$5
  local summary=$run_dir/soak-summary.json started_at finished_at elapsed started_epoch expected_at tmp
  local soak_duration soak_seconds
  soak_duration=$(jq -er '.soakDuration' "$run_dir/config.json")
  soak_seconds=$(duration_seconds "$soak_duration")
  started_at=$(date -u -d "$(jq -er '.startedAt' "$summary")" +%Y-%m-%dT%H:%M:%SZ)
  finished_at=$(date -u -d "$(jq -er '.finishedAt' "$summary")" +%Y-%m-%dT%H:%M:%SZ)
  elapsed=$(jq -er --argjson minimum "$soak_seconds" \
    '.elapsedSeconds | select(type == "number" and . >= $minimum)' "$summary")
  started_epoch=$(date -u -d "$started_at" +%s)
  expected_at=$(date -u -d "@$((started_epoch + soak_seconds))" +%Y-%m-%dT%H:%M:%SZ)
  tmp=$run_dir/runtime.json.$BASHPID.final.tmp
  jq -n --arg soakStartedAt "$started_at" --arg soakExpectedEndAt "$expected_at" \
    --arg soakFinishedAt "$finished_at" --argjson soakElapsedSeconds "$elapsed" \
    --argjson loadExitCode "$load_exit" --argjson samplerExitCode "$sampler_exit" \
    --argjson periodic "$periodic_count" --argjson faults "$fault_count" '
    {schemaVersion:1,soakStartedAt:$soakStartedAt,soakExpectedEndAt:$soakExpectedEndAt,
      soakFinishedAt:$soakFinishedAt,soakElapsedSeconds:$soakElapsedSeconds,
      loadExitCode:$loadExitCode,samplerExitCode:$samplerExitCode,
      runtimeCounts:{periodic:$periodic,faults:$faults,capacityStages:15,preSoakScenarios:7}}
  ' >"$tmp"
  mv "$tmp" "$run_dir/runtime.json"
}

write_final_result() {
  local run_dir=$1
  local tmp=$run_dir/result.json.$BASHPID.tmp
  local final_hash manifest_hash config_hash runtime_hash
  final_hash=$(sha256sum "$run_dir/final-evidence.json" | awk '{print $1}')
  manifest_hash=$(sha256sum "$run_dir/harness-manifest.json" | awk '{print $1}')
  config_hash=$(sha256sum "$run_dir/config.json" | awk '{print $1}')
  runtime_hash=$(sha256sum "$run_dir/runtime.json" | awk '{print $1}')
  jq -n --arg status PASS --arg runDir "$run_dir" --arg completedAt "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
    --arg finalEvidenceSHA256 "$final_hash" --arg harnessManifestSHA256 "$manifest_hash" \
    --arg configSHA256 "$config_hash" --arg runtimeSHA256 "$runtime_hash" '
    {schemaVersion:1,status:$status,runDir:$runDir,completedAt:$completedAt,
      finalEvidenceSHA256:$finalEvidenceSHA256,harnessManifestSHA256:$harnessManifestSHA256,
      configSHA256:$configSHA256,runtimeSHA256:$runtimeSHA256}
  ' >"$tmp"
  mv "$tmp" "$run_dir/result.json"
}

pipeline() {
  local run_dir=$1
  local state_file=$run_dir/state.json
  local pipeline_state_file=$state_file
  local load_pid='' load_pgid='' sampler_pid='' sampler_pgid='' heartbeat_pid='' heartbeat_pgid=''
  local watchdog_pid='' watchdog_pgid=''
  local supervise_sampler=false supervise_heartbeat=false supervise_watchdog=false
  local pipeline_failing=false cleanup_complete=false
  local fault_marker=$run_dir/fault-window.active
  local fault_marker_tmp=$fault_marker.tmp
  local schedule_events=$run_dir/schedule-events.jsonl
  pipeline_cleanup_children() {
    rm -f -- "$fault_marker" "$fault_marker_tmp"
    terminate_process_group "$managed_pgid" "${managed_label:-managed command}" || true
    terminate_process_group "$load_pgid" soak-load || true
    terminate_process_group "$sampler_pgid" resource-sampler || true
    terminate_process_group "$watchdog_pgid" pre-soak-watchdog || true
    terminate_process_group "$heartbeat_pgid" heartbeat || true
    for child_pid in "$managed_pid" "$load_pid" "$sampler_pid" "$watchdog_pid" "$heartbeat_pid"; do
      [[ "$child_pid" =~ ^[0-9]+$ ]] || continue
      wait "$child_pid" 2>/dev/null || true
    done
    cleanup_complete=true
  }
  pipeline_exit_cleanup() {
    local exit_code=$?
    trap - EXIT ERR
    trap '' INT TERM HUP QUIT
    set +e
    if [[ "$pipeline_failing" != true ]]; then
      pipeline_failing=true
      ((exit_code != 0)) || exit_code=1
      # Catch explicit `exit` paths (including die()) that bypass ERR.
      mark_failed_state "$state_file" "$exit_code"
    fi
    [[ "$cleanup_complete" == true ]] || pipeline_cleanup_children
    exit "$exit_code"
  }
  trap pipeline_exit_cleanup EXIT
  pipeline_failure() {
    local exit_code=$1
    if [[ "$pipeline_failing" == true ]]; then
      return
    fi
    pipeline_failing=true
    trap - ERR
    trap '' INT TERM HUP QUIT
    set +e
    (( exit_code != 0 )) || exit_code=1
    # FAILED is the first externally visible transition. Preserve stage for
    # diagnosis and copy it to failedStage before any potentially slow cleanup.
    mark_failed_state "$state_file" "$exit_code"
    pipeline_cleanup_children
    exit "$exit_code"
  }
  pipeline_heartbeat_guard() {
    local context=${1:-pipeline}
    [[ "$supervise_heartbeat" == true ]] || return 0
    if [[ "$heartbeat_pid" =~ ^[0-9]+$ ]] && kill -0 "$heartbeat_pid" >/dev/null 2>&1 && \
      process_group_is_alive "$heartbeat_pgid"; then
      return 0
    fi
    local heartbeat_rc=0
    wait "$heartbeat_pid" 2>/dev/null || heartbeat_rc=$?
    ((heartbeat_rc != 0)) || heartbeat_rc=1
    log "heartbeat exited unexpectedly during $context (exit=$heartbeat_rc)"
    pipeline_failure "$heartbeat_rc"
  }
  pipeline_watchdog_guard() {
    local context=${1:-pipeline}
    [[ "$supervise_watchdog" == true ]] || return 0
    if [[ "$watchdog_pid" =~ ^[0-9]+$ ]] && kill -0 "$watchdog_pid" >/dev/null 2>&1 &&
      process_group_is_alive "$watchdog_pgid"; then
      return 0
    fi
    local watchdog_rc=0
    wait "$watchdog_pid" 2>/dev/null || watchdog_rc=$?
    ((watchdog_rc != 0)) || watchdog_rc=1
    log "pre-soak watchdog exited unexpectedly during $context (exit=$watchdog_rc)"
    pipeline_failure "$watchdog_rc"
  }
  pipeline_stop_watchdog() {
    pipeline_watchdog_guard "watchdog shutdown precheck"
    supervise_watchdog=false
    terminate_process_group "$watchdog_pgid" pre-soak-watchdog || pipeline_failure 1
    local watchdog_rc=0
    wait "$watchdog_pid" || watchdog_rc=$?
    if ((watchdog_rc != 143)); then
      log "pre-soak watchdog returned unexpected exit code during active TERM shutdown: $watchdog_rc"
      ((watchdog_rc != 0)) || watchdog_rc=1
      pipeline_failure "$watchdog_rc"
    fi
    state_clear_runtime_group "$state_file" watchdogPGID
    watchdog_pid=
    watchdog_pgid=
  }
  pipeline_stop_heartbeat() {
    pipeline_heartbeat_guard "final heartbeat shutdown precheck"
    supervise_heartbeat=false
    terminate_process_group "$heartbeat_pgid" heartbeat || pipeline_failure 1
    local heartbeat_rc=0
    wait "$heartbeat_pid" || heartbeat_rc=$?
    if ((heartbeat_rc != 143)); then
      log "heartbeat returned unexpected exit code during active TERM shutdown: $heartbeat_rc"
      ((heartbeat_rc != 0)) || heartbeat_rc=1
      pipeline_failure "$heartbeat_rc"
    fi
    state_clear_runtime_group "$state_file" heartbeatPGID
    heartbeat_pid=
    heartbeat_pgid=
  }
  trap 'pipeline_failure $?' ERR
  trap 'pipeline_failure 130' INT
  trap 'pipeline_failure 143' TERM
  local pid_ready=false current_pgid
  current_pgid=$(ps -o pgid= -p $$ | tr -d '[:space:]')
  for _ in $(seq 1 100); do
    if [[ $(jq -r '.pid' "$state_file") == "$$" ]] && \
      [[ $(jq -r '.pgid // 0' "$state_file") == "$current_pgid" ]] && [[ "$current_pgid" == "$$" ]]; then
      pid_ready=true
      break
    fi
    sleep 0.1
  done
  if [[ "$pid_ready" != true ]]; then
    log "parent did not publish pipeline pid"
    pipeline_failure 1
  fi
  # Full acceptance parameters are fixed here so ambient debug overrides cannot
  # silently weaken the production gate. Smoke size/duration remains tunable,
  # while its aggregate and p5 recall quality thresholds are also fixed.
  export ACCEPTANCE_CAPACITY_WARMUP=5m
  export ACCEPTANCE_CAPACITY_MEASURE=15m
  export ACCEPTANCE_CAPACITY_RECOVERY=5m
  export ACCEPTANCE_VECTOR_N=5000
  export ACCEPTANCE_VECTOR_DIMENSION=128
  export ACCEPTANCE_VECTOR_QUERIES=200
  export ACCEPTANCE_VECTOR_RECALL_THRESHOLD=0.95
  export ACCEPTANCE_VECTOR_P5_THRESHOLD=0.80
  export ACCEPTANCE_SLOW_DURATION=30s
  export ACCEPTANCE_SLOW_DURATION_SECONDS=30
  export ACCEPTANCE_SLOW_CONSUMERS=4
  export ACCEPTANCE_SLOW_RATE=64k
  export ACCEPTANCE_SLOW_OBJECT_MIB=32
  export ACCEPTANCE_SLOW_MIN_PROGRESS_INCREASES=3
  export ACCEPTANCE_SLOW_MEMORY_DELTA_LIMIT=268435456
  export ACCEPTANCE_API_CONTAINER=go-storage-acceptance-api-a-1
  export ACCEPTANCE_API_A_URL=http://127.0.0.1:15100
  export ACCEPTANCE_API_B_URL=http://127.0.0.1:15102
  export ACCEPTANCE_S3_URL=http://127.0.0.1:15104/s3
  export ACCEPTANCE_FAULT_SECONDS=8
  ACCEPTANCE_QUEUE_MAX_COMPLETED=$(jq -er '.queueLimits.maxCompleted' "$run_dir/config.json")
  ACCEPTANCE_QUEUE_MAX_ARCHIVE_COMPLETED=$(jq -er '.queueLimits.maxArchiveCompleted' "$run_dir/config.json")
  export ACCEPTANCE_QUEUE_MAX_COMPLETED ACCEPTANCE_QUEUE_MAX_ARCHIVE_COMPLETED
  verify_harness_manifest "$run_dir"
  setsid "$0" _heartbeat "$state_file" "$$" "$run_dir" \
    >"$run_dir/heartbeat.log" 2>&1 9>&- &
  heartbeat_pid=$!
  heartbeat_pgid=$heartbeat_pid
  verify_process_group_leader "$heartbeat_pid" heartbeat || pipeline_failure 1
  state_set_runtime_group "$state_file" heartbeatPGID "$heartbeat_pgid"
  supervise_heartbeat=true
  pipeline_heartbeat_guard "heartbeat startup"
  write_state "$state_file" preflight-residuals RUNNING
  assert_until_converged "$run_dir/preflight-residuals.json"
  pipeline_heartbeat_guard "preflight residuals"
  write_state "$state_file" container-baseline RUNNING
  capture_container_baseline "$run_dir/container-baseline.json"
  capture_resource_baseline "$run_dir/resource-baseline.json"
  setsid timeout --foreground --signal=TERM --kill-after="${ACCEPTANCE_COMMAND_KILL_AFTER:-15s}" \
    "${ACCEPTANCE_PRE_SOAK_WATCHDOG_TIMEOUT:-4h}" env \
    ACCEPTANCE_WATCH_PID="$$" ACCEPTANCE_OUTPUT="$run_dir/pre-soak-watchdog.jsonl" \
    ACCEPTANCE_CONTAINER_BASELINE="$run_dir/container-baseline.json" \
    ACCEPTANCE_FAULT_MARKER="$fault_marker" ACCEPTANCE_TENANTS_FILE="$tenants_file" \
    ACCEPTANCE_WATCHDOG_INTERVAL_SECONDS=5 \
    ACCEPTANCE_MIN_FREE_BYTES=5368709120 \
    ACCEPTANCE_QUEUE_MAX_COMPLETED="$ACCEPTANCE_QUEUE_MAX_COMPLETED" \
    ACCEPTANCE_QUEUE_MAX_ARCHIVE_COMPLETED="$ACCEPTANCE_QUEUE_MAX_ARCHIVE_COMPLETED" \
    "$repo_dir/performance/pre-soak-watchdog.sh" 9>&- &
  watchdog_pid=$!
  watchdog_pgid=$watchdog_pid
  verify_process_group_leader "$watchdog_pid" pre-soak-watchdog || pipeline_failure 1
  state_set_runtime_group "$state_file" watchdogPGID "$watchdog_pgid"
  supervise_watchdog=true
  pipeline_watchdog_guard "watchdog startup"
  local watchdog_ready=false
  for _ in $(seq 1 300); do
    pipeline_watchdog_guard "watchdog first sample"
    if [[ -s "$run_dir/pre-soak-watchdog.jsonl" ]] &&
       head -n 1 "$run_dir/pre-soak-watchdog.jsonl" | jq -e '
         .schemaVersion == 2 and .status == "PASS" and .minFreeBytes == 5368709120 and
         .errors == [] and (.filesystems | length == 1) and
         .filesystems[0].label == "workspace" and
         .filesystems[0].availableBytes >= 5368709120 and
         (.containerStates | length == 7) and (.queueDatabases | length == 10) and
         (.queueTotals | type == "object") and
         .queueCollection.status == "PASS" and .queueCollection.timeoutSeconds == 10 and
         .queueCollection.statementTimeoutMs == 5000 and
         .queueCollection.lockTimeoutMs == 1000 and .queueCollection.parallelism == 4
       ' >/dev/null 2>&1; then
      watchdog_ready=true
      break
    fi
    sleep 0.1
  done
  [[ "$watchdog_ready" == true ]] || {
    log "pre-soak watchdog did not publish its first PASS sample within 30 seconds"
    pipeline_failure 1
  }
  pipeline_heartbeat_guard "container baseline"
  write_state "$state_file" capacity RUNNING
  capacity "$run_dir" "$run_dir/config.json"
  pipeline_watchdog_guard "capacity"
  pipeline_heartbeat_guard "capacity"
  write_state "$state_file" pre-soak-scenarios RUNNING
  scenario_matrix "$run_dir/pre-soak-scenarios"
  validate_scenario_matrix "$run_dir/pre-soak-scenarios" full \
    "$run_dir/pre-soak-scenarios-validation.json"
  pipeline_watchdog_guard "pre-soak scenarios"
  pipeline_heartbeat_guard "pre-soak scenarios"

  write_state "$state_file" pre-soak-convergence RUNNING
  assert_until_converged "$run_dir/pre-soak-final-residuals.json"
  pipeline_watchdog_guard "pre-soak convergence"
  pipeline_stop_watchdog
  run_managed pre-soak-watchdog-validation "${ACCEPTANCE_WATCHDOG_VALIDATION_TIMEOUT:-5m}" \
    "$repo_dir/performance/validate-pre-soak-watchdog.sh" \
    "$run_dir/pre-soak-watchdog.jsonl" "$run_dir/pre-soak-watchdog-validation.json"
  pipeline_heartbeat_guard "pre-soak watchdog validation"

  write_state "$state_file" soak RUNNING
  local peak_rps base_rps soak_duration soak_seconds soak_timeout sampler_timeout
  peak_rps=$(jq -er '.peakRPS' "$run_dir/config.json")
  soak_duration=$(jq -er '.soakDuration' "$run_dir/config.json")
  soak_seconds=$(duration_seconds "$soak_duration")
  base_rps=$(awk -v peak="$peak_rps" 'BEGIN {printf "%.9g", peak * 0.60}')
  rm -f -- "$fault_marker" "$fault_marker_tmp"
  record_soak_start "$run_dir" "$state_file"
  : >"$schedule_events"
  pipeline_heartbeat_guard "soak startup"
  if [[ -n ${ACCEPTANCE_SOAK_PROCESS_TIMEOUT:-} ]]; then
    soak_timeout=$ACCEPTANCE_SOAK_PROCESS_TIMEOUT
  else
    soak_timeout="$((soak_seconds + 3600))s"
  fi
  if [[ -n ${ACCEPTANCE_SAMPLER_PROCESS_TIMEOUT:-} ]]; then
    sampler_timeout=$ACCEPTANCE_SAMPLER_PROCESS_TIMEOUT
  else
    sampler_timeout="$((soak_seconds + 7200))s"
  fi
  setsid timeout --foreground --signal=TERM --kill-after="$(command_kill_after soak-load)" \
    "$soak_timeout" \
    "$bin_dir/storage-load" --endpoints "$api_a,$api_b" --tenants "$tenants_file" \
    --duration "$soak_duration" --rps "$base_rps" --hot-tenant-fraction 0.70 --hot-key-fraction 0 \
    --payload-sizes 4096,65536,1048576 --report-interval 60s \
    --burst-every 1h --burst-duration 5m --burst-rps "$peak_rps" \
    --allow-errors \
    --max-error-rate "${ACCEPTANCE_SOAK_MAX_ERROR_RATE:-0.001}" \
    --max-drop-rate "${ACCEPTANCE_SOAK_MAX_DROP_RATE:-0.001}" \
    --output "$run_dir/soak-summary.json" --events "$run_dir/soak-events.jsonl" 9>&- &
  load_pid=$!
  load_pgid=$load_pid
  verify_process_group_leader "$load_pid" soak-load || pipeline_failure 1
  state_set_runtime_group "$state_file" loadPGID "$load_pgid"
  setsid timeout --foreground --signal=TERM --kill-after="${ACCEPTANCE_COMMAND_KILL_AFTER:-15s}" \
    "$sampler_timeout" env \
    ACCEPTANCE_WATCH_PID="$load_pid" ACCEPTANCE_OUTPUT="$run_dir/resources.jsonl" \
    ACCEPTANCE_FAULT_MARKER="$fault_marker" \
    ACCEPTANCE_TENANTS_FILE="$tenants_file" \
    ACCEPTANCE_CONTAINER_BASELINE="$run_dir/container-baseline.json" \
    ACCEPTANCE_SAMPLE_INTERVAL=60 ACCEPTANCE_COLLECTION_TIMEOUT_SECONDS=10 \
    ACCEPTANCE_MIN_FREE_BYTES=5368709120 \
    "$repo_dir/performance/sample-resources.sh" 9>&- &
  sampler_pid=$!
  sampler_pgid=$sampler_pid
  verify_process_group_leader "$sampler_pid" resource-sampler || pipeline_failure 1
  state_set_runtime_group "$state_file" samplerPGID "$sampler_pgid"
  supervise_sampler=true

  # Protocol regressions run every six hours. Dependency faults run first at
  # six hours and then every 24 hours, stopping before the soak boundary so
  # the final load drain cannot create a spurious extra round.
  local periodic_interval=21600 fault_interval=86400
  local periodic_expected=0 fault_expected=0
  (( soak_seconds > 0 )) && periodic_expected=$(((soak_seconds - 1) / periodic_interval))
  if (( soak_seconds >= periodic_interval )); then
    fault_expected=$(((soak_seconds - periodic_interval) / fault_interval + 1))
  fi
  local started elapsed next_regression=$periodic_interval next_fault=$periodic_interval
  local fault_count=0 regression_count=0
  started=$SECONDS
  while kill -0 "$load_pid" >/dev/null 2>&1; do
    sleep "${ACCEPTANCE_SOAK_POLL_SECONDS:-5}"
    pipeline_heartbeat_guard "soak loop"
    # The load and sampler can both finish during the same sleep interval.
    # Re-check the authoritative load first so a normal end is not reported as
    # a sampler failure.  Explicitly invoke the cleanup handler here because an
    # `exit` inside an OR-list does not reliably trigger Bash's ERR trap.
    kill -0 "$load_pid" >/dev/null 2>&1 || break
    if ! kill -0 "$sampler_pid" >/dev/null 2>&1; then
      local sampler_rc=0
      wait "$sampler_pid" || sampler_rc=$?
      (( sampler_rc != 0 )) || sampler_rc=1
      pipeline_failure "$sampler_rc"
    fi
    elapsed=$((SECONDS - started))
    if (( elapsed >= next_regression && regression_count < periodic_expected )); then
      regression_count=$((regression_count + 1))
      elapsed=$((SECONDS - started))
      jq -cn --arg type periodic --argjson ordinal "$regression_count" \
        --argjson elapsedSeconds "$elapsed" --arg observedAt "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
        '{schemaVersion:1,type:$type,ordinal:$ordinal,elapsedSeconds:$elapsedSeconds,observedAt:$observedAt}' \
        >>"$schedule_events"
      local scenario_dir="$run_dir/periodic/$regression_count"
      mkdir -p "$scenario_dir"
      run_managed periodic-tus "${ACCEPTANCE_TUS_TIMEOUT:-10m}" env \
        ACCEPTANCE_TENANTS_FILE="$tenants_file" ACCEPTANCE_OUTPUT="$scenario_dir/tus.json" \
        "$repo_dir/performance/tus-cross-pod.sh"
      run_managed periodic-multipart "${ACCEPTANCE_MULTIPART_TIMEOUT:-10m}" env \
        ACCEPTANCE_OUTPUT="$scenario_dir/multipart.json" "$repo_dir/performance/s3-multipart.sh"
      vector_recall "$scenario_dir/vector.json"
      next_regression=$((next_regression + periodic_interval))
    fi
    if (( elapsed >= next_fault && fault_count < fault_expected )); then
      fault_count=$((fault_count + 1))
      # Periodic regressions run first at shared boundaries and may take
      # minutes. Re-read the monotonic clock immediately before recording and
      # starting the fault cycle; never reuse the pre-regression offset.
      elapsed=$((SECONDS - started))
      jq -cn --arg type fault --argjson ordinal "$fault_count" \
        --argjson elapsedSeconds "$elapsed" --arg observedAt "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
        '{schemaVersion:1,type:$type,ordinal:$ordinal,elapsedSeconds:$elapsedSeconds,observedAt:$observedAt}' \
        >>"$schedule_events"
      local fault_dir="$run_dir/faults/$fault_count"
      mkdir -p "$fault_dir"
      run_managed periodic-postgres-s3-fault "${ACCEPTANCE_POSTGRES_S3_FAULT_TIMEOUT:-15m}" env \
        ACCEPTANCE_FAULT_MARKER="$fault_marker" ACCEPTANCE_OUTPUT="$fault_dir/postgres-s3.json" \
        "$repo_dir/performance/fault-postgres-s3.sh"
      [[ ! -e "$fault_marker" ]] || { log "postgres/minio fault script left its marker active"; return 1; }
      wait_services_ready "${ACCEPTANCE_FAULT_RECOVERY_TIMEOUT_SECONDS:-180}" postgres minio
      run_managed periodic-catalog-fault "${ACCEPTANCE_ICEBERG_TIMEOUT:-15m}" env \
        ACCEPTANCE_FAULT_MARKER="$fault_marker" ACCEPTANCE_OUTPUT="$fault_dir/catalog.json" \
        "$repo_dir/performance/iceberg-delete-reconcile.sh"
      [[ ! -e "$fault_marker" ]] || { log "Catalog fault script left its marker active"; return 1; }
      wait_services_ready "${ACCEPTANCE_FAULT_RECOVERY_TIMEOUT_SECONDS:-180}" iceberg-rest
      next_fault=$((next_fault + fault_interval))
    fi
  done
  pipeline_heartbeat_guard "soak load completion"
  local load_rc=0
  wait "$load_pid" || load_rc=$?
  terminate_process_group "$load_pgid" soak-load-descendants || load_rc=1
  state_clear_runtime_group "$state_file" loadPGID
  ((load_rc == 0)) || pipeline_failure "$load_rc"
  supervise_sampler=false
  local sampler_stopped=false
  for _ in $(seq 1 "${ACCEPTANCE_SAMPLER_STOP_GRACE_SECONDS:-180}"); do
    pipeline_heartbeat_guard "sampler shutdown"
    if ! kill -0 "$sampler_pid" >/dev/null 2>&1; then
      sampler_stopped=true
      break
    fi
    sleep 1
  done
  if [[ "$sampler_stopped" != true ]]; then
    log "resource sampler did not stop after the soak load completed"
    pipeline_failure 1
  fi
  local sampler_rc=0
  wait "$sampler_pid" || sampler_rc=$?
  terminate_process_group "$sampler_pgid" resource-sampler-descendants || sampler_rc=1
  state_clear_runtime_group "$state_file" samplerPGID
  sampler_pid=
  sampler_pgid=
  (( sampler_rc == 0 )) || pipeline_failure "$sampler_rc"
  finalize_runtime "$run_dir" "$load_rc" "$sampler_rc" "$regression_count" "$fault_count"
  pipeline_heartbeat_guard "runtime finalization"

  write_state "$state_file" final-assertions RUNNING
  assert_until_converged "$run_dir/residuals.json"
  run_managed final-container-gate "${ACCEPTANCE_FINAL_GATE_TIMEOUT:-5m}" \
    "$0" _final-container-gate "$run_dir/container-baseline.json" "$run_dir/final-container-gate.json"
  write_state "$state_file" final-evidence RUNNING
  verify_harness_manifest "$run_dir"
  run_managed final-evidence "${ACCEPTANCE_FINAL_EVIDENCE_TIMEOUT:-30m}" \
    "$run_dir/harness/performance/validate-run.sh" "$run_dir"
  pipeline_heartbeat_guard "final evidence"
  pipeline_stop_heartbeat
  write_final_result "$run_dir"
  write_state "$state_file" complete PASS
  rm -f -- "$fault_marker" "$fault_marker_tmp"
  cleanup_complete=true
  trap - INT TERM ERR EXIT
}

start_soak() {
  local peak_rps=${ACCEPTANCE_PEAK_RPS:?ACCEPTANCE_PEAK_RPS must explicitly define the local or production 100% transaction rate}
  [[ "$peak_rps" =~ ^[1-9][0-9]*$ ]] && ((peak_rps >= 4 && peak_rps <= 32 && peak_rps % 4 == 0)) || \
    die "full acceptance requires ACCEPTANCE_PEAK_RPS to be a multiple of 4 from 4 through the supported 32 tx/s ceiling"
  local soak_duration=${ACCEPTANCE_SOAK_DURATION:-72h} soak_seconds
  [[ "$soak_duration" =~ ^[1-9][0-9]*h$ ]] || \
    die "ACCEPTANCE_SOAK_DURATION must be an integer number of hours (for example 24h or 72h)"
  soak_seconds=$(duration_seconds "$soak_duration")
  (( soak_seconds >= 86400 )) || die "full acceptance soak duration must be at least 24h"
  if [[ -f "$state_dir/active-run" ]]; then
    local previous
    previous=$(cat "$state_dir/active-run")
    if [[ -f "$previous/state.json" ]] && [[ $(jq -r '.status' "$previous/state.json") == RUNNING ]]; then
      local old_pid
      old_pid=$(jq -r '.pid' "$previous/state.json")
      if [[ "$old_pid" =~ ^[0-9]+$ ]] && (( old_pid > 1 )) && kill -0 "$old_pid" >/dev/null 2>&1 && \
        tr '\0' ' ' <"/proc/$old_pid/cmdline" | grep -F -- "_pipeline $previous" >/dev/null; then
        die "acceptance run already active: $previous (pid $old_pid)"
      fi
    fi
  fi
  # The full gate requires one hot tenant plus seven low-traffic tenants; do
  # not allow an ambient ACCEPTANCE_TENANTS override to weaken that topology.
  ACCEPTANCE_TENANTS=8 up
  jq -e '
    length == 8 and
    ([.[].id] == ["acceptance-00","acceptance-01","acceptance-02","acceptance-03",
      "acceptance-04","acceptance-05","acceptance-06","acceptance-07"])
  ' "$tenants_file" >/dev/null || die "full acceptance requires exactly tenants acceptance-00 through acceptance-07"
  local actual_databases expected_databases
  actual_databases=$(bounded_timeout 30s "${compose[@]}" exec -T postgres psql -X -v ON_ERROR_STOP=1 \
    -U postgres -d control -Atqc \
    "select datname from pg_database where datname='storage_single' or datname like 'acceptance_tenant_%' order by datname" | \
    jq -Rsc 'split("\n") | map(select(length > 0)) | sort')
  expected_databases='["acceptance_tenant_00","acceptance_tenant_01","acceptance_tenant_02","acceptance_tenant_03","acceptance_tenant_04","acceptance_tenant_05","acceptance_tenant_06","acceptance_tenant_07","storage_single"]'
  [[ "$actual_databases" == "$expected_databases" ]] || die \
    "full acceptance database set is not isolated; expected=$expected_databases actual=$actual_databases"
  local run_dir started source_hash image_source_hash image_id pipeline_script
  local queue_max_completed queue_max_archive_completed
  local minimum_samples minimum_coverage periodic_expected fault_expected
  local overload_error=${ACCEPTANCE_OVERLOAD_MAX_ERROR_RATE:-0.01}
  local overload_drop=${ACCEPTANCE_OVERLOAD_MAX_DROP_RATE:-0.01}
  local soak_error=${ACCEPTANCE_SOAK_MAX_ERROR_RATE:-0.001}
  local soak_drop=${ACCEPTANCE_SOAK_MAX_DROP_RATE:-0.001}
  queue_max_completed=$((peak_rps * 120 + 8192))
  queue_max_archive_completed=$((peak_rps * 4500 + 16384))
  minimum_samples=$((soak_seconds * 4000 / 259200))
  (( minimum_samples > 0 )) || minimum_samples=1
  minimum_coverage=$((soak_seconds - 1200))
  (( minimum_coverage > 0 )) || minimum_coverage=$soak_seconds
  periodic_expected=$(( (soak_seconds - 1) / 21600 ))
  fault_expected=0
  if (( soak_seconds >= 21600 )); then
    fault_expected=$(( (soak_seconds - 21600) / 86400 + 1 ))
  fi
  jq -en --arg oe "$overload_error" --arg od "$overload_drop" --arg se "$soak_error" --arg sd "$soak_drop" '
    [$oe,$od,$se,$sd] | map(tonumber) as $values |
    all($values[]; . >= 0) and ($values[0] <= 0.01) and ($values[1] <= 0.01) and
    ($values[2] <= 0.001) and ($values[3] <= 0.001)
  ' >/dev/null || die "error/drop budgets may be stricter but not exceed overload=0.01 and soak=0.001"
  run_dir=$(new_run_dir soak)
  started=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  source_hash=$(application_source_hash)
  image_id=$(bounded_timeout 20s docker image inspect go-storage-acceptance:local --format '{{.Id}}')
  image_source_hash=$(bounded_timeout 20s docker image inspect go-storage-acceptance:local \
    --format '{{index .Config.Labels "io.go-storage.acceptance.source-sha256"}}')
  [[ "$image_source_hash" == "$source_hash" ]] || \
    die "acceptance image was not built from the current application source inputs"
  create_harness_snapshot "$run_dir" "$source_hash" "$image_id"
  pipeline_script=$run_dir/harness/performance/run.sh
  jq -n --argjson peakRPS "$peak_rps" --arg startedAt "$started" \
    --arg soakDuration "$soak_duration" \
    --arg sourceSHA256 "$source_hash" --arg imageID "$image_id" \
    --argjson overloadMaxErrorRate "$overload_error" \
    --argjson overloadMaxDropRate "$overload_drop" \
    --argjson soakMaxErrorRate "$soak_error" \
    --argjson soakMaxDropRate "$soak_drop" \
    --argjson queueMaxCompleted "$queue_max_completed" \
    --argjson queueMaxArchiveCompleted "$queue_max_archive_completed" \
    --argjson minimumSamples "$minimum_samples" --argjson minimumCoverage "$minimum_coverage" \
    --argjson periodicExpected "$periodic_expected" --argjson faultExpected "$fault_expected" \
    '{schemaVersion:1,peakRPS:$peakRPS,tenantCount:8,startedAt:$startedAt,
      soakStartedAt:null,expectedNoEarlierThan:null,
      sourceSHA256:$sourceSHA256,imageID:$imageID,soakDuration:$soakDuration,capacityPercentages:[25,50,75,100,125],
      capacity:{warmup:"5m",measure:"15m",recovery:"5m"},
      sampling:{intervalSeconds:60,collectionTimeoutSeconds:10,minimumSamples:$minimumSamples,minimumCoverageSeconds:$minimumCoverage},
      schedule:{periodicIntervalSeconds:21600,periodicCount:$periodicExpected,
        faultIntervalSeconds:86400,faultCount:$faultExpected},
      queueMaintenance:{archiveCompletedAfterSeconds:60,deleteAfterHours:1,batchSize:4096,
        claimIntervalSeconds:60},
      queueLimits:{maxCreatedRetry:4096,maxActive:512,maxCompleted:$queueMaxCompleted,
        maxArchiveCompleted:$queueMaxArchiveCompleted,maxFailedCancelledDeadLetter:0},
      resourceLimits:{maxContainerMemoryGrowthBytes:268435456,maxContainerPIDsGrowth:64,
        maxPostgresConnections:120,maxDatabaseGrowthBytes:5368709120,
        maxMinioGrowthBytes:2147483648,maxFilesystemConsumptionBytes:10737418240},
      harnessManifest:"harness-manifest.json",
      budgets:{overload:{maxErrorRate:$overloadMaxErrorRate,maxDropRate:$overloadMaxDropRate},
        soak:{maxErrorRate:$soakMaxErrorRate,maxDropRate:$soakMaxDropRate}}}' >"$run_dir/config.json"
  jq -n --arg status RUNNING --arg stage launching --arg startedAt "$started" --arg runDir "$run_dir" \
    '{status:$status,stage:$stage,startedAt:$startedAt,runDir:$runDir,pid:0}' >"$run_dir/state.json"
  local pid='' pipeline_pgid='' launch_failing=false
  launch_failure() {
    local exit_code=$1
    if [[ "$launch_failing" == true ]]; then
      return
    fi
    launch_failing=true
    trap - ERR
    trap '' INT TERM HUP QUIT
    set +e
    (( exit_code != 0 )) || exit_code=1
    # Publish failure before cleanup. The child's current stage remains intact.
    mark_failed_state "$run_dir/state.json" "$exit_code" || true
    local key child_pgid child_label
    for key in managedPGID loadPGID samplerPGID watchdogPGID heartbeatPGID; do
      child_pgid=$(jq -r --arg key "$key" '.[$key] // empty' "$run_dir/state.json" 2>/dev/null || true)
      # Preserve the workload identity here too: launch failure may race a
      # capacity/soak start, and a generic label would cut its drain to 10s.
      case "$key" in
        managedPGID) child_label=$(jq -r '.managedLabel // "managed command"' "$run_dir/state.json" 2>/dev/null || true) ;;
        loadPGID) child_label=soak-load ;;
        *) child_label="launch cleanup $key" ;;
      esac
      terminate_process_group "$child_pgid" "$child_label" || true
    done
    terminate_process_group "$pipeline_pgid" detached-pipeline || true
    if [[ "$pid" =~ ^[0-9]+$ ]] && ((pid > 1)); then
      kill -TERM "$pid" >/dev/null 2>&1 || true
      wait "$pid" 2>/dev/null || true
    fi
    exit "$exit_code"
  }
  trap 'launch_failure $?' ERR
  trap 'launch_failure 130' INT
  trap 'launch_failure 143' TERM
  ACCEPTANCE_STATE_ROOT="$state_root" ACCEPTANCE_BIN_DIR="$run_dir/harness/bin" \
    ACCEPTANCE_TENANTS_FILE="$tenants_file" ACCEPTANCE_SINGLE_TOKEN_FILE="$single_token_file" \
    ACCEPTANCE_COMPOSE_FILE="$run_dir/harness/performance/compose.yaml" \
    ACCEPTANCE_LOCK_INHERITED=1 nohup setsid "$pipeline_script" _pipeline "$run_dir" \
    </dev/null >"$run_dir/pipeline.log" 2>&1 &
  pid=$!
  pipeline_pgid=$pid
  verify_process_group_leader "$pid" detached-pipeline || launch_failure 1
  local state_tmp="$run_dir/state.json.$pid.parent.tmp"
  (
    flock 8
    jq --argjson pid "$pid" --argjson pgid "$pipeline_pgid" '.pid=$pid | .pgid=$pgid' \
      "$run_dir/state.json" >"$state_tmp"
    mv "$state_tmp" "$run_dir/state.json"
  ) 8>"$run_dir/state.json.lock"
  local active_tmp="$state_dir/active-run.$pid.tmp"
  printf '%s\n' "$run_dir" >"$active_tmp"
  mv "$active_tmp" "$state_dir/active-run"
  local acknowledged=false child_status child_stage child_exit
  for _ in $(seq 1 100); do
    IFS=$'\t' read -r child_status child_stage child_exit < <(
      jq -r '[.status // "", .stage // "", (.exitCode // "")] | @tsv' "$run_dir/state.json"
    )
    if [[ "$child_status" == RUNNING && "$child_stage" != launching ]]; then
      acknowledged=true
      break
    fi
    if [[ "$child_status" == FAILED ]]; then
      if [[ ! "$child_exit" =~ ^[1-9][0-9]*$ ]] || (( child_exit > 255 )); then
        child_exit=1
      fi
      launch_failure "$child_exit"
    fi
    kill -0 "$pid" >/dev/null 2>&1 || break
    sleep 0.1
  done
  [[ "$acknowledged" == true ]] || launch_failure 1
  trap - ERR INT TERM
  log "acceptance pipeline started: pid=$pid run=$run_dir"
  log "$soak_duration soak starts after the capacity and pre-soak gates; earliest final result is recorded in config.json"
}

status() {
  [[ -f "$state_dir/active-run" ]] || die "no acceptance run has been started"
  local run_dir active_run canonical_runs pid pgid run_status actual_pgid='' process_valid=false
  IFS= read -r active_run <"$state_dir/active-run" || die "cannot read active acceptance run"
  run_dir=$(realpath -e -- "$active_run") || die "active acceptance run does not exist"
  canonical_runs=$(realpath -m -- "$runs_dir")
  case "$run_dir" in
    "$canonical_runs"/*) ;;
    *) die "active acceptance run is outside the canonical runs directory" ;;
  esac
  jq . "$run_dir/state.json"
  pid=$(jq -r '.pid' "$run_dir/state.json")
  pgid=$(jq -r '.pgid // 0' "$run_dir/state.json")
  run_status=$(jq -r '.status // "UNKNOWN"' "$run_dir/state.json")
  if [[ "$pid" =~ ^[0-9]+$ ]] && (( pid > 1 )) && kill -0 "$pid" >/dev/null 2>&1 && \
    [[ -r "/proc/$pid/cmdline" ]]; then
    actual_pgid=$(ps -o pgid= -p "$pid" 2>/dev/null | tr -d '[:space:]' || true)
    if [[ "$pgid" == "$pid" && "$actual_pgid" == "$pgid" ]] && \
      tr '\0' ' ' <"/proc/$pid/cmdline" | grep -F -- "_pipeline $run_dir" >/dev/null; then
      process_valid=true
    fi
  fi
  tail -n 30 "$run_dir/pipeline.log" 2>/dev/null || true
  case "$run_status" in
    PASS)
      # PASS is only authoritative after the immutable result/hash chain has
      # been revalidated. A writable state.json alone can never produce a
      # successful status result.
      local result_file=$run_dir/result.json manifest=$run_dir/harness-manifest.json
      local evidence=$run_dir/final-evidence.json config=$run_dir/config.json runtime=$run_dir/runtime.json
      local expected_evidence expected_manifest expected_config expected_runtime actual_hash
      local validator=$run_dir/harness/performance/validate-run.sh validator_resolved
      local declared_validator_hash declared_validator_bytes declared_validator_executable
      for artifact in "$result_file" "$manifest" "$evidence" "$config" "$runtime" "$validator"; do
        if [[ ! -f "$artifact" || -L "$artifact" ]]; then
          echo "process: INVALID PASS (required artifact is missing, non-regular, or a symlink: $artifact)"
          return 5
        fi
      done
      if ! jq -e --arg runDir "$run_dir" '
          type == "object" and .schemaVersion == 1 and .status == "PASS" and .runDir == $runDir and
          (.completedAt | type == "string" and (try fromdateiso8601 catch null) != null) and
          all([.finalEvidenceSHA256,.harnessManifestSHA256,.configSHA256,.runtimeSHA256][];
            type == "string" and test("^[0-9a-f]{64}$"))
        ' "$result_file" >/dev/null 2>&1; then
        echo "process: INVALID PASS (result metadata is invalid)"
        return 5
      fi
      IFS=$'\t' read -r expected_evidence expected_manifest expected_config expected_runtime < <(
        jq -r '[.finalEvidenceSHA256,.harnessManifestSHA256,.configSHA256,.runtimeSHA256] | @tsv' "$result_file"
      )
      for artifact_spec in \
        "$evidence $expected_evidence" "$manifest $expected_manifest" \
        "$config $expected_config" "$runtime $expected_runtime"; do
        read -r artifact expected_hash <<<"$artifact_spec"
        actual_hash=$(sha256sum "$artifact" | awk '{print $1}')
        if [[ "$actual_hash" != "$expected_hash" ]]; then
          echo "process: INVALID PASS (committed artifact hash mismatch: $artifact)"
          return 5
        fi
      done
      if ! jq -e '
          type == "object" and .schemaVersion == 1 and
          ([.files[] | select(.path == "harness/performance/validate-run.sh")] | length) == 1 and
          ([.files[] | select(.path == "harness/performance/validate-run.sh")][0] |
            (.sha256 | type == "string" and test("^[0-9a-f]{64}$")) and
            (.bytes | type == "number" and . >= 0 and floor == .) and .executable == true)
        ' "$manifest" >/dev/null 2>&1; then
        echo "process: INVALID PASS (snapshot validator manifest entry is invalid)"
        return 5
      fi
      IFS=$'\t' read -r declared_validator_hash declared_validator_bytes declared_validator_executable < <(
        jq -r '[.files[] | select(.path == "harness/performance/validate-run.sh")][0] |
          [.sha256,(.bytes|tostring),(.executable|tostring)] | @tsv' "$manifest"
      )
      validator_resolved=$(realpath -e -- "$validator" 2>/dev/null || true)
      actual_hash=$(sha256sum "$validator" | awk '{print $1}')
      if [[ "$validator_resolved" != "$validator" || ! -x "$validator" ||
            "$actual_hash" != "$declared_validator_hash" ||
            $(stat -c '%s' "$validator") != "$declared_validator_bytes" ||
            "$declared_validator_executable" != true ]]; then
        echo "process: INVALID PASS (snapshot validator is missing or unsafe)"
        return 5
      fi
      if [[ "$process_valid" == true ]]; then
        for _ in $(seq 1 50); do
          kill -0 "$pid" >/dev/null 2>&1 || break
          sleep 0.1
        done
      fi
      if ! "$validator" "$run_dir"; then
        echo "process: INVALID PASS (evidence/hash validation failed)"
        return 5
      fi
      echo "process: COMPLETE (PASS; evidence/hash chain verified)"
      return 0
      ;;
    FAILED)
      echo "process: FAILED"
      return 1
      ;;
    RUNNING)
      if [[ "$process_valid" == true ]]; then
        echo "process: RUNNING (pid=$pid pgid=$pgid)"
        # Only a completed PASS is a successful status command.
        return 2
      fi
      echo "process: STALE (state says RUNNING, but pid/pgid/cmdline validation failed)"
      return 3
      ;;
    *)
      echo "process: STALE (unexpected state: $run_status)"
      return 4
      ;;
  esac
}

usage() {
  cat <<'EOF'
Usage: performance/run.sh COMMAND

  up          Build and start the isolated two-Pod acceptance environment.
  smoke       Run the short end-to-end validation of every acceptance scenario.
  capacity    Run 25/50/75/100/125% stages; requires ACCEPTANCE_PEAK_RPS.
  start-soak  Launch capacity gates, fault/scenario gates and a detached soak;
              requires ACCEPTANCE_PEAK_RPS; set ACCEPTANCE_SOAK_DURATION (default 72h).
  status      Show the authoritative state and recent pipeline log; exits zero
              only after PASS (RUNNING, STALE and FAILED are non-zero).

The suite never removes volumes automatically. It refuses fault injection unless
the Docker Compose project name is exactly go-storage-acceptance.
EOF
}

command=${1:-}
if [[ ${BASH_SOURCE[0]} != "$0" ]]; then
  return 0
fi
case "$command" in
  up) assert_canonical_state_root; acquire_mutation_lock; install_foreground_signal_traps; up ;;
  smoke) assert_canonical_state_root; acquire_mutation_lock; install_foreground_signal_traps; smoke ;;
  capacity) assert_canonical_state_root; acquire_mutation_lock; install_foreground_signal_traps; preflight; build_tools; [[ -f "$tenants_file" ]] || die "run up first"; capacity ;;
  start-soak) assert_canonical_state_root; acquire_mutation_lock; install_foreground_signal_traps; start_soak ;;
  status) assert_canonical_state_root; status ;;
  _pipeline) [[ $# == 2 ]] || die "internal pipeline requires run directory"; verify_inherited_mutation_lock; pipeline "$2" ;;
  _heartbeat) [[ $# == 4 ]] || die "internal heartbeat requires state, parent pid and run directory"; heartbeat_loop "$2" "$3" "$4" ;;
  _final-container-gate) [[ $# == 3 ]] || die "internal final gate requires baseline and output paths"; final_container_gate "$2" "$3" ;;
  *) usage; [[ -n "$command" ]] && exit 2 ;;
esac
