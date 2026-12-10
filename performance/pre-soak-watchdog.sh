#!/usr/bin/env bash
set -Eeuo pipefail

source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/acceptance-lock.sh"

repo_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
compose_file=${ACCEPTANCE_COMPOSE_FILE:-$repo_dir/performance/compose.yaml}
project=${ACCEPTANCE_PROJECT:-go-storage-acceptance}
output=${ACCEPTANCE_OUTPUT:?ACCEPTANCE_OUTPUT is required}
watch_pid=${ACCEPTANCE_WATCH_PID:?ACCEPTANCE_WATCH_PID is required}
baseline_file=${ACCEPTANCE_CONTAINER_BASELINE:?ACCEPTANCE_CONTAINER_BASELINE is required}
fault_marker=${ACCEPTANCE_FAULT_MARKER:?ACCEPTANCE_FAULT_MARKER is required}
tenants_file=${ACCEPTANCE_TENANTS_FILE:?ACCEPTANCE_TENANTS_FILE is required}
interval=${ACCEPTANCE_WATCHDOG_INTERVAL_SECONDS:-5}
min_free_bytes=${ACCEPTANCE_MIN_FREE_BYTES:-5368709120}
queue_max_completed=${ACCEPTANCE_QUEUE_MAX_COMPLETED:?ACCEPTANCE_QUEUE_MAX_COMPLETED is required}
queue_max_archive_completed=${ACCEPTANCE_QUEUE_MAX_ARCHIVE_COMPLETED:?ACCEPTANCE_QUEUE_MAX_ARCHIVE_COMPLETED is required}
queue_timeout_seconds=10
queue_statement_timeout_ms=5000
queue_lock_timeout_ms=1000
queue_parallelism=4
services=(postgres minio iceberg-rest api-a api-b single worker)
# Compose occasionally returns an empty `ps -aq` response while the Docker
# daemon is refreshing its object cache. Treat a single empty response as a
# transient read failure and re-probe a bounded number of times. A genuinely
# empty project (or a repeatedly unavailable daemon) still fails the watchdog
# below; this is deliberately not an availability relaxation.
container_list_attempts=3
container_list_retry_delay_seconds=0.2

die() {
  printf 'pre-soak-watchdog: ERROR: %s\n' "$*" >&2
  exit 1
}

[[ "$project" == go-storage-acceptance ]] || die "project must be go-storage-acceptance"
[[ "$watch_pid" =~ ^[0-9]+$ ]] && ((watch_pid > 1)) || die "watch pid must be greater than 1"
[[ "$interval" =~ ^[1-9][0-9]*$ ]] || die "watchdog interval must be a positive integer"
[[ "$min_free_bytes" =~ ^[1-9][0-9]*$ ]] || die "minimum free bytes must be a positive integer"
[[ -s "$baseline_file" ]] || die "container baseline is missing"
[[ "$queue_max_completed" =~ ^[0-9]+$ && "$queue_max_archive_completed" =~ ^[0-9]+$ ]] ||
  die "queue terminal limits must be non-negative integers"
[[ -s "$tenants_file" ]] || die "tenant manifest is missing"
mapfile -t queue_databases < <(jq -er '
  select(length == 8) |
  ["control"] + ([.[].database] | sort) + ["storage_single"] | .[]
' "$tenants_file")
((${#queue_databases[@]} == 10)) || die "expected control, eight tenant databases, and storage_single"
acceptance_docker_bin=${acceptance_docker_bin:-}
[[ -n "$acceptance_docker_bin" ]] || die "docker binary is unavailable"

# The disk reserve is checked before Docker state on every iteration. Keep the
# Docker half of an iteration tightly bounded so a wedged daemon cannot leave a
# live-but-blind sentinel for acceptance-lock.sh's general 120-second timeout.
watchdog_docker() {
  acceptance_run_timeout 3s 1s "$acceptance_docker_bin" "$@"
}
compose=(watchdog_docker compose -p "$project" -f "$compose_file")
queue_limits=$(jq -cn --argjson maxCompleted "$queue_max_completed" \
  --argjson maxArchiveCompleted "$queue_max_archive_completed" '
  {maxCreatedRetry:4096,maxActive:512,maxCompleted:$maxCompleted,
   maxArchiveCompleted:$maxArchiveCompleted,maxFailedCancelledDeadLetter:0}
')
queue_expected_databases=$(printf '%s\n' "${queue_databases[@]}" | jq -Rsc 'split("\n")[:-1] | sort')
queue_sql="select json_build_object(
  'database',current_database(),
  'created',count(*) filter(where not archived and state='created'),
  'retry',count(*) filter(where not archived and state='retry'),
  'active',count(*) filter(where not archived and state='active'),
  'completed',count(*) filter(where not archived and state='completed'),
  'failed',count(*) filter(where not archived and state='failed'),
  'cancelled',count(*) filter(where not archived and state='cancelled'),
  'archiveCompleted',count(*) filter(where archived and state='completed'),
  'archiveFailed',count(*) filter(where archived and state='failed'),
  'archiveCancelled',count(*) filter(where archived and state='cancelled'),
  'deadLetter',count(*) filter(where name like '%-dead-letter'))
from (
  select state::text as state,name,false as archived from pgboss_v10.job
  union all
  select state::text as state,name,true as archived from pgboss_v10.archive
) queue_rows"

# Populate the caller's `container_ids` array from Compose. Keep the command
# itself bounded by watchdog_docker/acceptance_run_timeout, and retry both an
# empty response and a transient CLI failure. The final status remains an
# error after all attempts, so a missing project cannot be hidden indefinitely.
list_container_ids() {
  local attempt rendered
  container_ids=()
  container_list_status=empty
  for ((attempt = 1; attempt <= container_list_attempts; attempt++)); do
    rendered=''
    if rendered=$("${compose[@]}" ps -aq); then
      mapfile -t container_ids < <(printf '%s\n' "$rendered" | sed '/^[[:space:]]*$/d')
      if ((${#container_ids[@]} > 0)); then
        container_list_status=pass
        return 0
      fi
      container_list_status=empty
    else
      container_list_status='command'
      # A non-zero Compose call is retried once or twice because Docker CLI
      # transport failures can be just as transient as an empty response.
      # Preserve the final command failure as a distinct watchdog assertion.
    fi
    if ((attempt < container_list_attempts)); then
      sleep "$container_list_retry_delay_seconds"
    fi
  done
  return 1
}

baseline=$(jq -ce '
  .baseline as $baseline |
  select(($baseline | keys | sort) ==
    (["postgres","minio","iceberg-rest","api-a","api-b","single","worker"] | sort)) |
  $baseline
' "$baseline_file") || die "container baseline is malformed"
postgres_container_id=$(jq -er '.postgres.containerID | select(test("^[0-9a-f]{64}$"))' \
  <<<"$baseline") || die "PostgreSQL baseline container ID is malformed"

mkdir -p -- "$(dirname -- "$output")"
: >"$output"
watchdog_tmpdir=$(mktemp -d "${TMPDIR:-/tmp}/go-storage-pre-soak-watchdog.XXXXXX")
watchdog_cleanup() {
  rm -rf -- "$watchdog_tmpdir"
}
watchdog_signal_exit() {
  local exit_code=$1
  trap - EXIT INT TERM HUP
  watchdog_cleanup
  exit "$exit_code"
}
trap watchdog_cleanup EXIT
trap 'watchdog_signal_exit 130' INT
trap 'watchdog_signal_exit 143' TERM
trap 'watchdog_signal_exit 129' HUP

# Docker named volumes can live on a different filesystem from the repository.
# Walk up to the first host-readable parent of DockerRootDir and guard both
# devices. Duplicate devices are collapsed in each sample.
docker_root=
for _ in 1 2 3; do
  if docker_root=$(watchdog_docker info --format '{{.DockerRootDir}}') && [[ -n "$docker_root" ]]; then
    break
  fi
  docker_root=
  sleep 0.2
done
[[ -n "$docker_root" ]] || die "Docker root collection failed after three bounded attempts"
docker_df_path=$docker_root
while [[ ! -x "$docker_df_path" && "$docker_df_path" != / ]]; do
  docker_df_path=$(dirname -- "$docker_df_path")
done

read_filesystem() {
  local label=$1 path=$2 row device total_kb used_kb available_kb used_percent available_inodes
  row=$(df -Pk "$path" | awk 'NR == 2 {print $1, $2, $3, $4, $5}') || return 1
  read -r device total_kb used_kb available_kb used_percent <<<"$row"
  available_inodes=$(df -Pi "$path" | awk 'NR == 2 {print $4}') || return 1
  [[ -n "$device" && "$total_kb" =~ ^[0-9]+$ && "$used_kb" =~ ^[0-9]+$ &&
     "$available_kb" =~ ^[0-9]+$ && "$used_percent" =~ ^[0-9]+%$ &&
     "$available_inodes" =~ ^[0-9]+$ ]] || return 1
  jq -cn --arg label "$label" --arg path "$path" --arg device "$device" \
    --argjson totalBytes "$((total_kb * 1024))" --argjson usedBytes "$((used_kb * 1024))" \
    --argjson availableBytes "$((available_kb * 1024))" \
    --argjson usedPercent "${used_percent%%%}" --argjson availableInodes "$available_inodes" \
    '{label:$label,path:$path,device:$device,totalBytes:$totalBytes,usedBytes:$usedBytes,
      availableBytes:$availableBytes,usedPercent:$usedPercent,availableInodes:$availableInodes}'
}

valid_marker=null
allowed_dependency=
read_fault_marker() {
  local attempt marker_json marker_dependency
  valid_marker=null
  allowed_dependency=
  # Owners publish one complete document by rename and clear it by unlink.
  # Disappearance between the existence check and open is a normal boundary;
  # persistent read errors or malformed/multiple documents must still fail.
  for attempt in 1 2; do
    [[ -e "$fault_marker" ]] || return 0
    if marker_json=$(timeout --kill-after=0.1s 1s jq -L "$repo_dir/performance" -sce '
        include "acceptance-evidence";
        select(length == 1 and (.[0] | valid_fault_marker)) | .[0]
      ' "$fault_marker" 2>/dev/null); then
      # Do not publish a partial snapshot if the projection process fails or
      # stalls after successful validation. Callers rely on both fields being
      # reset whenever this function returns failure.
      if ! marker_dependency=$(timeout --kill-after=0.1s 1s jq -er \
          '.activeDependencies[0]' <<<"$marker_json" 2>/dev/null); then
        return 1
      fi
      valid_marker=$marker_json
      allowed_dependency=$marker_dependency
      return 0
    fi
    [[ -e "$fault_marker" ]] || return 0
  done
  return 1
}

sanitize_diagnostic() {
  local diagnostic_file=$1
  LC_ALL=C tail -c 4096 "$diagnostic_file" |
    LC_ALL=C tr '\000-\037\177' ' ' |
    LC_ALL=C sed -E \
      -e 's#(postgres(ql)?://[^:/[:space:]]+:)[^@/[:space:]]+@#\1[REDACTED]@#gI' \
      -e 's/(Bearer[[:space:]]+)[^[:space:]]+/\1[REDACTED]/gI' \
      -e 's/((password|token|secret|authorization)[=:][[:space:]]*)[^[:space:]]+/\1[REDACTED]/gI' \
      -e 's/[A-Za-z0-9_-]{16,}\.[A-Za-z0-9_-]{16,}\.[A-Za-z0-9_-]{16,}/[REDACTED_JWT]/g' |
    LC_ALL=C awk 'BEGIN {ORS=" "} {$1=$1; if (length) print}' |
    LC_ALL=C sed -E 's/[[:space:]]+$//' |
    LC_ALL=C cut -c1-4096
}

# The queue snapshot has a separate budget from the 3-second Docker health
# probes. It uses the immutable PostgreSQL container ID, at most four database
# connections, and server-side timeouts shorter than the outer 10-second
# deadline. Always emit one JSON envelope: command failure or empty stdout must
# never replace the caller's literal JSON nulls and break final serialization.
read_queue_metrics() {
  local rendered command_rc=0 command_signal=0 validation_rc=0 databases diagnostic error_class status
  local started_at ended_at started_ms ended_ms duration_ms observed_rows=0
  local observed_databases='[]' failed_databases='[]' database failure_line database_rc
  local command_stderr=$watchdog_tmpdir/queue-command.stderr
  local command_stdout=$watchdog_tmpdir/queue-command.stdout
  local validation_stderr=$watchdog_tmpdir/queue-validation.stderr
  : >"$command_stderr"
  : >"$command_stdout"
  : >"$validation_stderr"
  started_at=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  started_ms=$(date +%s%3N)
  set +e
  acceptance_run_timeout "${queue_timeout_seconds}s" 1s \
    "$acceptance_docker_bin" exec "$postgres_container_id" sh -ec '
      sql=$1
      parallelism=$2
      statement_timeout_ms=$3
      lock_timeout_ms=$4
      shift 4
      work=$(mktemp -d /tmp/go-storage-watchdog.XXXXXX)
      trap '\''rm -rf -- "$work"'\'' EXIT HUP INT TERM
      index=0
      active=0
      for database do
        (
          set +e
          PGOPTIONS="-c statement_timeout=$statement_timeout_ms -c lock_timeout=$lock_timeout_ms -c application_name=go-storage-watchdog/$database" \
            psql -X -v ON_ERROR_STOP=1 -U postgres -d "$database" -Atqc "$sql" \
              >"$work/$index.stdout" 2>"$work/$index.stderr"
          printf '\''%s\n'\'' "$?" >"$work/$index.rc"
          exit 0
        ) &
        index=$((index + 1))
        active=$((active + 1))
        if [ "$active" -eq "$parallelism" ]; then
          wait
          active=0
        fi
      done
      wait
      index=0
      failed=0
      for database do
        rc=$(cat "$work/$index.rc")
        if [ "$rc" -ne 0 ]; then
          failed=1
          printf '\''WATCHDOG_DATABASE_FAILURE database=%s exitCode=%s '\'' "$database" "$rc" >&2
          tail -c 2048 "$work/$index.stderr" >&2 || true
          printf '\''\n'\'' >&2
        fi
        index=$((index + 1))
      done
      [ "$failed" -eq 0 ] || exit 1
      index=0
      for database do
        cat "$work/$index.stdout"
        index=$((index + 1))
      done
    ' sh "$queue_sql" "$queue_parallelism" "$queue_statement_timeout_ms" \
      "$queue_lock_timeout_ms" "${queue_databases[@]}" \
      >"$command_stdout" 2>"$command_stderr"
  command_rc=$?
  command_signal=${acceptance_last_timeout_signal:-0}
  set -e
  rendered=$(<"$command_stdout")
  ended_ms=$(date +%s%3N)
  ended_at=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  duration_ms=$((ended_ms - started_ms))
  # acceptance_run_timeout translates orchestrator signals to shell-standard
  # statuses. Do not misclassify an orderly watchdog shutdown as a queue error.
  if ((command_signal == 129 || command_signal == 130 || command_signal == 143)); then
    return "$command_rc"
  fi

  if parsed=$(jq -sc '[.[] | select(type == "object" and (.database | type == "string"))]' \
      <<<"$rendered" 2>/dev/null); then
    observed_rows=$(jq -r 'length' <<<"$parsed")
    observed_databases=$(jq -c '[.[].database] | sort' <<<"$parsed")
  fi
  for database in "${queue_databases[@]}"; do
    failure_line=$(LC_ALL=C grep -F -m1 \
      "WATCHDOG_DATABASE_FAILURE database=$database exitCode=" "$command_stderr" || true)
    [[ -n "$failure_line" ]] || continue
    database_rc=${failure_line#* exitCode=}
    database_rc=${database_rc%% *}
    if [[ "$database_rc" =~ ^[0-9]+$ ]] && ((database_rc <= 255)); then
      failed_databases=$(jq -c --arg database "$database" --argjson exitCode "$database_rc" \
        '. + [{database:$database,exitCode:$exitCode}]' <<<"$failed_databases")
    fi
  done

  if ((command_rc != 0)); then
    diagnostic=$(sanitize_diagnostic "$command_stderr")
    [[ -n "$diagnostic" ]] || diagnostic=command-failed-without-stderr
    status='EXEC_ERROR'
    error_class='command'
    ((command_rc != 124)) || error_class='timeout'
    jq -cn --arg status "$status" --arg errorClass "$error_class" \
      --arg startedAt "$started_at" --arg endedAt "$ended_at" \
      --argjson durationMs "$duration_ms" --argjson timeoutSeconds "$queue_timeout_seconds" \
      --argjson statementTimeoutMs "$queue_statement_timeout_ms" \
      --argjson lockTimeoutMs "$queue_lock_timeout_ms" --argjson parallelism "$queue_parallelism" \
      --argjson exitCode "$command_rc" --argjson expectedRows "${#queue_databases[@]}" \
      --argjson observedRows "$observed_rows" --argjson expectedDatabases "$queue_expected_databases" \
      --argjson observedDatabases "$observed_databases" --argjson failedDatabases "$failed_databases" \
      --arg stderrTail "$diagnostic" '
      {status:$status,errorClass:$errorClass,startedAt:$startedAt,endedAt:$endedAt,
       durationMs:$durationMs,timeoutSeconds:$timeoutSeconds,
       statementTimeoutMs:$statementTimeoutMs,lockTimeoutMs:$lockTimeoutMs,
       parallelism:$parallelism,exitCode:$exitCode,validationExitCode:null,expectedRows:$expectedRows,
       observedRows:$observedRows,expectedDatabases:$expectedDatabases,
       observedDatabases:$observedDatabases,failedDatabases:$failedDatabases,
       stderrTail:$stderrTail,databases:null}
    '
    return 0
  fi

  set +e
  databases=$(jq -sce '
    select(length == 10) |
    select(([.[].database] | sort) ==
      (["control","acceptance_tenant_00","acceptance_tenant_01","acceptance_tenant_02",
        "acceptance_tenant_03","acceptance_tenant_04","acceptance_tenant_05",
        "acceptance_tenant_06","acceptance_tenant_07","storage_single"] | sort)) |
    select(all(.[];
      (keys | sort) == (["database","created","retry","active","completed","failed",
        "cancelled","archiveCompleted","archiveFailed","archiveCancelled","deadLetter"] | sort) and
      all(.[] | select(type != "string"); type == "number" and . >= 0)))
  ' <<<"$rendered" 2>"$validation_stderr")
  validation_rc=$?
  set -e
  if ((validation_rc != 0)) || [[ -z "$databases" ]]; then
    diagnostic=$(sanitize_diagnostic "$validation_stderr")
    [[ -n "$diagnostic" ]] || diagnostic=collector-output-invalid
    jq -cn --arg startedAt "$started_at" --arg endedAt "$ended_at" \
      --argjson durationMs "$duration_ms" --argjson timeoutSeconds "$queue_timeout_seconds" \
      --argjson statementTimeoutMs "$queue_statement_timeout_ms" \
      --argjson lockTimeoutMs "$queue_lock_timeout_ms" --argjson parallelism "$queue_parallelism" \
      --argjson validationExitCode "$validation_rc" --argjson expectedRows "${#queue_databases[@]}" \
      --argjson observedRows "$observed_rows" --argjson expectedDatabases "$queue_expected_databases" \
      --argjson observedDatabases "$observed_databases" --arg stderrTail "$diagnostic" '
      {status:"INVALID_OUTPUT",errorClass:"invalid-output",startedAt:$startedAt,endedAt:$endedAt,
       durationMs:$durationMs,timeoutSeconds:$timeoutSeconds,
       statementTimeoutMs:$statementTimeoutMs,lockTimeoutMs:$lockTimeoutMs,
       parallelism:$parallelism,exitCode:0,validationExitCode:$validationExitCode,
       expectedRows:$expectedRows,observedRows:$observedRows,
       expectedDatabases:$expectedDatabases,observedDatabases:$observedDatabases,
       failedDatabases:[],stderrTail:$stderrTail,databases:null}
    '
    return 0
  fi

  observed_databases=$(jq -c '[.[].database] | sort' <<<"$databases")
  jq -cn --arg startedAt "$started_at" --arg endedAt "$ended_at" \
    --argjson durationMs "$duration_ms" --argjson timeoutSeconds "$queue_timeout_seconds" \
    --argjson statementTimeoutMs "$queue_statement_timeout_ms" \
    --argjson lockTimeoutMs "$queue_lock_timeout_ms" --argjson parallelism "$queue_parallelism" \
    --argjson expectedRows "${#queue_databases[@]}" \
    --argjson expectedDatabases "$queue_expected_databases" \
    --argjson observedDatabases "$observed_databases" --argjson databases "$databases" '
    {status:"PASS",errorClass:null,startedAt:$startedAt,endedAt:$endedAt,
     durationMs:$durationMs,timeoutSeconds:$timeoutSeconds,
     statementTimeoutMs:$statementTimeoutMs,lockTimeoutMs:$lockTimeoutMs,
     parallelism:$parallelism,exitCode:0,validationExitCode:0,
     expectedRows:$expectedRows,observedRows:($databases|length),
     expectedDatabases:$expectedDatabases,observedDatabases:$observedDatabases,
     failedDatabases:[],stderrTail:"",databases:($databases|sort_by(.database))}
  '
}

next_deadline_ms=$(date +%s%3N)
while kill -0 "$watch_pid" >/dev/null 2>&1; do
  errors='[]'
  filesystems='[]'

  add_error() {
    errors=$(jq -c --arg error "$1" '. + [$error]' <<<"$errors")
  }

  if ! read_fault_marker; then
    valid_marker=null
    allowed_dependency=
    add_error fault-marker-invalid
  fi

  workspace_fs=$(read_filesystem workspace "$repo_dir") || workspace_fs=
  docker_fs=$(read_filesystem docker-root "$docker_df_path") || docker_fs=
  [[ -n "$workspace_fs" ]] || add_error filesystem-workspace
  [[ -n "$docker_fs" ]] || add_error filesystem-docker-root
  if [[ -n "$workspace_fs" ]]; then
    filesystems=$(jq -c --argjson fs "$workspace_fs" '. + [$fs]' <<<"$filesystems")
  fi
  if [[ -n "$docker_fs" ]]; then
    docker_device=$(jq -r '.device' <<<"$docker_fs")
    if ! jq -e --arg device "$docker_device" 'any(.[]; .device == $device)' <<<"$filesystems" >/dev/null; then
      filesystems=$(jq -c --argjson fs "$docker_fs" '. + [$fs]' <<<"$filesystems")
    fi
  fi
  while IFS=$'\t' read -r label available; do
    ((available >= min_free_bytes)) || add_error "filesystem-low-space:$label:$available<$min_free_bytes"
  done < <(jq -r '.[] | [.label,(.availableBytes|tostring)] | @tsv' <<<"$filesystems")

  container_states='[]'
  queue_database_states=null
  queue_totals=null
  queue_collection_timestamp=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  queue_collection=$(jq -cn --arg timestamp "$queue_collection_timestamp" \
    --argjson timeoutSeconds "$queue_timeout_seconds" \
    --argjson statementTimeoutMs "$queue_statement_timeout_ms" \
    --argjson lockTimeoutMs "$queue_lock_timeout_ms" --argjson parallelism "$queue_parallelism" \
    --argjson expectedDatabases "$queue_expected_databases" '
    {status:"SKIPPED_POSTGRES_FAULT",errorClass:null,startedAt:$timestamp,endedAt:$timestamp,
     durationMs:0,timeoutSeconds:$timeoutSeconds,statementTimeoutMs:$statementTimeoutMs,
     lockTimeoutMs:$lockTimeoutMs,parallelism:$parallelism,exitCode:null,
     validationExitCode:null,expectedRows:($expectedDatabases|length),observedRows:0,
     expectedDatabases:$expectedDatabases,observedDatabases:[],failedDatabases:[],stderrTail:""}
  ')
  if ! list_container_ids; then
    if [[ "$container_list_status" == command ]]; then
      add_error container-list-command
    else
      add_error container-list-empty
    fi
  elif ! inspected=$(watchdog_docker inspect "${container_ids[@]}"); then
    add_error container-inspect
  else
    for service in "${services[@]}"; do
      state=$(jq -ce --arg service "$service" '
        [.[] | select(.Config.Labels["com.docker.compose.project"] == "go-storage-acceptance" and
          .Config.Labels["com.docker.compose.service"] == $service)] as $matches |
        select(($matches|length) == 1) | $matches[0] |
        {service:$service,containerID:.Id,restartCount:.RestartCount,status:.State.Status,
         running:.State.Running,paused:.State.Paused,dead:.State.Dead,
         health:(.State.Health.Status // null),oomKilled:.State.OOMKilled}
      ' <<<"$inspected") || {
        add_error "container-count:$service"
        continue
      }
      container_states=$(jq -c --argjson state "$state" '. + [$state]' <<<"$container_states")
      expected_id=$(jq -r --arg service "$service" '.[$service].containerID' <<<"$baseline")
      expected_restart=$(jq -r --arg service "$service" '.[$service].restartCount' <<<"$baseline")
      actual_id=$(jq -r '.containerID' <<<"$state")
      actual_restart=$(jq -r '.restartCount' <<<"$state")
      [[ "$actual_id" == "$expected_id" ]] || add_error "container-replaced:$service"
      [[ "$actual_restart" == "$expected_restart" ]] || add_error "container-restarted:$service"
      healthy=$(jq -r '
        .status == "running" and .running == true and .paused == false and .dead == false and
        .oomKilled == false and (.health == null or .health == "healthy")
      ' <<<"$state")
      # A fault marker is published atomically before the dependency is
      # stopped. It can appear while Compose/inspect is in flight, so refresh
      # it before rejecting an unhealthy dependency observed in that window.
      if [[ "$healthy" != true && "$allowed_dependency" != "$service" ]]; then
        if ! read_fault_marker; then
          valid_marker=null
          allowed_dependency=
          add_error fault-marker-invalid
        fi
      fi
      if [[ "$healthy" != true && "$allowed_dependency" != "$service" ]]; then
        add_error "container-unhealthy:$service"
      fi
      [[ $(jq -r '.oomKilled' <<<"$state") == false ]] || add_error "container-oom:$service"
    done
  fi

  if [[ "$allowed_dependency" == postgres ]]; then
    :
  else
    queue_collection_result=$(read_queue_metrics)
    queue_collection=$(jq -ce --argjson expectedDatabases "$queue_expected_databases" '
      select(type == "object" and
        (.status == "PASS" or .status == "EXEC_ERROR" or .status == "INVALID_OUTPUT") and
        (.errorClass == null or .errorClass == "timeout" or .errorClass == "command" or
          .errorClass == "invalid-output") and
        (.startedAt | type == "string" and (try fromdateiso8601 catch null) != null) and
        (.endedAt | type == "string" and (try fromdateiso8601 catch null) != null) and
        (.durationMs | type == "number" and floor == . and . >= 0 and . <= 12000) and
        .timeoutSeconds == 10 and .statementTimeoutMs == 5000 and .lockTimeoutMs == 1000 and
        .parallelism == 4 and
        (.exitCode == null or (.exitCode | type == "number" and floor == . and . >= 0 and . <= 255)) and
        (.validationExitCode == null or
          (.validationExitCode | type == "number" and floor == . and . >= 0 and . <= 255)) and
        .expectedRows == 10 and
        (.observedRows | type == "number" and floor == . and . >= 0) and
        .expectedDatabases == $expectedDatabases and
        (.observedDatabases | type == "array" and all(.[]; type == "string")) and
        (.failedDatabases | type == "array" and all(.[];
          (keys | sort) == (["database","exitCode"] | sort) and
          (.database | type == "string") and
          (.exitCode | type == "number" and floor == . and . >= 0 and . <= 255))) and
        (.stderrTail | type == "string" and length <= 4096) and
        (.databases == null or (.databases | type == "array"))) |
      del(.databases)
    ' <<<"$queue_collection_result") || {
      envelope_timestamp=$(date -u +%Y-%m-%dT%H:%M:%SZ)
      queue_collection=$(jq -cn --arg timestamp "$envelope_timestamp" \
        --argjson expectedDatabases "$queue_expected_databases" '
        {status:"INVALID_OUTPUT",errorClass:"invalid-output",startedAt:$timestamp,endedAt:$timestamp,
         durationMs:0,timeoutSeconds:10,statementTimeoutMs:5000,lockTimeoutMs:1000,
         parallelism:4,exitCode:255,validationExitCode:null,expectedRows:10,observedRows:0,
         expectedDatabases:$expectedDatabases,observedDatabases:[],failedDatabases:[],
         stderrTail:"collector-envelope-invalid"}
      ')
      queue_collection_result='{"databases":null}'
    }
  fi

  if [[ $(jq -r '.status' <<<"$queue_collection") == PASS ]]; then
    queue_database_states=$(jq -c '.databases' <<<"$queue_collection_result")
    queue_totals=$(jq -c '
      reduce .[] as $database
        ({created:0,retry:0,active:0,completed:0,failed:0,cancelled:0,
          archiveCompleted:0,archiveFailed:0,archiveCancelled:0,deadLetter:0};
         .created += $database.created | .retry += $database.retry |
         .active += $database.active | .completed += $database.completed |
         .failed += $database.failed | .cancelled += $database.cancelled |
         .archiveCompleted += $database.archiveCompleted |
         .archiveFailed += $database.archiveFailed |
         .archiveCancelled += $database.archiveCancelled |
         .deadLetter += $database.deadLetter)
    ' <<<"$queue_database_states")
    if ! jq -e --argjson limits "$queue_limits" '
        (.created + .retry) <= $limits.maxCreatedRetry and
        .active <= $limits.maxActive and .completed <= $limits.maxCompleted and
        .archiveCompleted <= $limits.maxArchiveCompleted and
        (.failed + .cancelled + .archiveFailed + .archiveCancelled + .deadLetter) ==
          $limits.maxFailedCancelledDeadLetter
      ' <<<"$queue_totals" >/dev/null; then
      add_error queue-limit-exceeded
    fi
  elif [[ "$allowed_dependency" != postgres ]]; then
    # The marker may have appeared while the bounded PostgreSQL snapshot was
    # running. Refresh before deciding whether the failure is expected.
    if ! read_fault_marker; then
      valid_marker=null
      allowed_dependency=
      add_error fault-marker-invalid
    fi
    if [[ "$allowed_dependency" != postgres ]]; then
      queue_command_rc=$(jq -r '.exitCode // "null"' <<<"$queue_collection")
      queue_validation_rc=$(jq -r '.validationExitCode // "null"' <<<"$queue_collection")
      queue_error_class=$(jq -r '.errorClass // "unknown"' <<<"$queue_collection")
      add_error queue-metrics
      add_error "queue-metrics-class:$queue_error_class"
      add_error "queue-metrics-exit:$queue_command_rc"
      add_error "queue-metrics-validation-exit:$queue_validation_rc"
    else
      queue_collection=$(jq -c '
        .status="SKIPPED_POSTGRES_FAULT" | .errorClass=null | .exitCode=null |
        .validationExitCode=null | .observedRows=0 | .observedDatabases=[] |
        .failedDatabases=[] | .stderrTail=""
      ' <<<"$queue_collection")
    fi
  fi

  status=PASS
  [[ "$errors" == '[]' ]] || status=FAIL
  timestamp=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  sample=$(jq -cn --arg timestamp "$timestamp" --arg status "$status" --argjson minFreeBytes "$min_free_bytes" \
    --argjson faultMarker "$valid_marker" --argjson filesystems "$filesystems" \
    --argjson containerStates "$container_states" --argjson queueLimits "$queue_limits" \
    --argjson queueCollection "$queue_collection" \
    --argjson queueDatabases "$queue_database_states" --argjson queueTotals "$queue_totals" \
    --argjson errors "$errors" \
    '{schemaVersion:2,timestamp:$timestamp,status:$status,minFreeBytes:$minFreeBytes,
      faultMarker:$faultMarker,filesystems:$filesystems,containerStates:$containerStates,
      queueLimits:$queueLimits,queueCollection:$queueCollection,queueDatabases:$queueDatabases,
      queueTotals:$queueTotals,errors:$errors}')
  printf '%s\n' "$sample" >>"$output"
  [[ "$status" == PASS ]] || die "watchdog assertion failed: $(jq -c . <<<"$errors")"

  next_deadline_ms=$((next_deadline_ms + interval * 1000))
  now_ms=$(date +%s%3N)
  remaining_ms=$((next_deadline_ms - now_ms))
  if ((remaining_ms <= 0)); then
    # Do not run a catch-up iteration in the same wall-clock second. Rebase
    # after an overrun so immutable evidence retains strictly increasing times.
    remaining_ms=$((interval * 1000))
    next_deadline_ms=$((now_ms + remaining_ms))
  fi
  sleep_seconds=$(awk -v ms="$remaining_ms" 'BEGIN {printf "%.3f", ms/1000}')
  sleep "$sleep_seconds" &
  wait $!
done
