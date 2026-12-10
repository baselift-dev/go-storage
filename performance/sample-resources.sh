#!/usr/bin/env bash
set -Eeuo pipefail

source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/acceptance-lock.sh"

repo_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
compose_file=${ACCEPTANCE_COMPOSE_FILE:-$repo_dir/performance/compose.yaml}
project=${ACCEPTANCE_PROJECT:-go-storage-acceptance}
interval=${ACCEPTANCE_SAMPLE_INTERVAL:-60}
collection_timeout=${ACCEPTANCE_COLLECTION_TIMEOUT_SECONDS:-10}
min_free_bytes=${ACCEPTANCE_MIN_FREE_BYTES:-5368709120}
output=${ACCEPTANCE_OUTPUT:?ACCEPTANCE_OUTPUT is required}
watch_pid=${ACCEPTANCE_WATCH_PID:?ACCEPTANCE_WATCH_PID is required}
fault_marker=${ACCEPTANCE_FAULT_MARKER:?ACCEPTANCE_FAULT_MARKER is required}
if [[ "$output" == *.jsonl ]]; then
  default_fault_observations_output=${output%.jsonl}-fault-observations.jsonl
else
  default_fault_observations_output=$output.fault-observations.jsonl
fi
fault_observations_output=${ACCEPTANCE_FAULT_OBSERVATIONS_OUTPUT:-$default_fault_observations_output}
fault_poll_interval=${ACCEPTANCE_FAULT_POLL_INTERVAL_SECONDS:-1}
container_baseline_file=${ACCEPTANCE_CONTAINER_BASELINE:-}
tenants_file=${ACCEPTANCE_TENANTS_FILE:?ACCEPTANCE_TENANTS_FILE is required}
container_list_attempts=3
container_list_retry_delay_seconds=0.2
compose=(docker compose -p "$project" -f "$compose_file")
services=(postgres minio iceberg-rest api-a api-b single worker)
dependency_services=(postgres minio iceberg-rest)
tmpdir=$(mktemp -d)
fault_observer_pid=

declare -A baseline_container_ids=()
declare -A baseline_restart_counts=()

cleanup() {
  local status=$?
  trap - EXIT INT TERM
  if [[ "$fault_observer_pid" =~ ^[0-9]+$ ]]; then
    kill "$fault_observer_pid" >/dev/null 2>&1 || true
    wait "$fault_observer_pid" 2>/dev/null || true
  fi
  rm -rf -- "$tmpdir"
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

die() {
  printf 'sample-resources: ERROR: %s\n' "$*" >&2
  exit 1
}

bounded_timeout() {
  local limit=$1
  shift
  acceptance_run_timeout "$limit" "${ACCEPTANCE_COLLECTION_KILL_AFTER:-5s}" "$@"
}

[[ "$project" == go-storage-acceptance ]] || die "project must be go-storage-acceptance"
[[ "$interval" =~ ^[1-9][0-9]*([.][0-9]+)?$ ]] || die "ACCEPTANCE_SAMPLE_INTERVAL must be positive seconds"
[[ "$fault_poll_interval" =~ ^[1-9][0-9]*([.][0-9]+)?$ ]] || die \
  "ACCEPTANCE_FAULT_POLL_INTERVAL_SECONDS must be positive seconds"
[[ "$collection_timeout" =~ ^[1-9][0-9]*$ ]] || die "ACCEPTANCE_COLLECTION_TIMEOUT_SECONDS must be a positive integer"
[[ "$min_free_bytes" =~ ^[1-9][0-9]*$ ]] || die "ACCEPTANCE_MIN_FREE_BYTES must be a positive integer"
[[ "$watch_pid" =~ ^[0-9]+$ ]] && ((watch_pid > 1)) || die "ACCEPTANCE_WATCH_PID must be a process id greater than 1"
[[ -s "$tenants_file" ]] || die "acceptance tenant manifest is missing: $tenants_file"
mapfile -t queue_databases < <(jq -er '
  select(length == 8) |
  ["control"] + ([.[].database] | sort) + ["storage_single"] | .[]
' "$tenants_file")
((${#queue_databases[@]} == 10)) || die "expected control, eight tenant queue databases, and storage_single"
mkdir -p -- "$(dirname -- "$output")"
touch -- "$output"
mkdir -p -- "$(dirname -- "$fault_observations_output")"
: >"$fault_observations_output"

is_dependency_service() {
  local wanted=$1 service
  for service in "${dependency_services[@]}"; do
    [[ "$wanted" == "$service" ]] && return 0
  done
  return 1
}

# Per-probe fault attribution: a marker observed after one probe has ended
# cannot retroactively authorize that probe's failure. Boundary snapshots also
# survive marker removal/switching while a bounded command is in flight.
read_fault_marker_snapshot() {
  local attempt marker_json
  # Fault owners publish by rename and clear by unlink. A failed open after a
  # successful -e check is a normal end boundary, not a malformed marker. Two
  # bounded reads distinguish that race from a persistently corrupt file.
  for attempt in 1 2; do
    [[ -e "$fault_marker" ]] || return 1
    if marker_json=$(timeout --kill-after=0.1s 1s jq -L "$repo_dir/performance" -sce '
        include "acceptance-evidence";
        select(length == 1 and (.[0] | valid_fault_marker)) | .[0]
      ' "$fault_marker" 2>/dev/null); then
      printf '%s\n' "$marker_json"
      return 0
    fi
    [[ -e "$fault_marker" ]] || return 1
  done
  return 2
}

append_fault_observation() {
  # Reader/writer locking makes every JSONL read a complete-line snapshot.
  # Do not recover a truncated/invalid line by silently discarding it.
  (
    flock --exclusive --wait 1 7 || exit 1
    printf '%s\n' "$1" >>"$fault_observations_output"
  ) 7>"$fault_observations_output.lock"
}

capture_probe_fault_boundary() {
  local marker_json observed_at observed_ms marker_rc=0
  marker_json=$(read_fault_marker_snapshot) || marker_rc=$?
  if ((marker_rc != 0)); then
    ((marker_rc == 1)) || add_collection_error "fault-marker-invalid"
    return 0
  fi
  observed_ms=$(date +%s%3N)
  observed_at=$(date -u -d "@$((observed_ms/1000))" +%Y-%m-%dT%H:%M:%SZ)
  if ! jq -e --argjson observed "$observed_ms" \
      '(.startedAt|fromdateiso8601)*1000 <= $observed' <<<"$marker_json" >/dev/null ||
      ! kill -0 "$(jq -r '.pid' <<<"$marker_json")" 2>/dev/null; then
    # The fault process can exit immediately after clearing its last marker.
    [[ ! -e "$fault_marker" ]] || add_collection_error "fault-marker-invalid"
    return 0
  fi
  probe_boundaries=$(jq -cn --argjson previous "$probe_boundaries" \
    --arg observedAt "$observed_at" --argjson observedAtUnixMs "$observed_ms" \
    --argjson samplerPID "$sampler_process_id" --argjson marker "$marker_json" '
    $previous + [{schemaVersion:1,valid:true,observationKind:"boundary",
      observedAt:$observedAt,observedAtUnixMs:$observedAtUnixMs,
      samplerPID:$samplerPID,marker:$marker}]')
}

begin_dependency_probe() {
  probe_key=$1
  probe_service=$2
  probe_started_ms=$(date +%s%3N)
  probe_boundaries='[]'
  current_probe=null
  capture_probe_fault_boundary
}

end_dependency_probe() {
  local ended_ms observations
  capture_probe_fault_boundary
  ended_ms=$(date +%s%3N)
  if ! observations=$(timeout --kill-after=0.1s 2s \
      flock --shared --wait 1 "$fault_observations_output.lock" \
      jq -L "$repo_dir/performance" -sc --argjson start "$probe_started_ms" --argjson end "$ended_ms" '
      include "acceptance-evidence";
      if all(.[]; valid_fault_observation and .observationKind == "observer") then
        [.[] | select(.observedAtUnixMs >= $start and .observedAtUnixMs <= $end)]
      else error("invalid fault observer record") end
    ' "$fault_observations_output" 2>/dev/null); then
    observations='[]'
    add_collection_error "fault-observer-invalid"
  fi
  if ! jq -L "$repo_dir/performance" -e '
      include "acceptance-evidence"; all(.[]; valid_fault_observation)
    ' <<<"$observations" >/dev/null; then
    add_collection_error "fault-observer-invalid"
    observations='[]'
  fi
  current_probe=$(jq -cn --arg key "$probe_key" --arg service "$probe_service" \
    --argjson start "$probe_started_ms" --argjson end "$ended_ms" \
    --argjson boundaries "$probe_boundaries" --argjson observations "$observations" '
    {key:$key,service:$service,startedAtUnixMs:$start,endedAtUnixMs:$end,
      faultObservations:($boundaries+$observations|sort_by(.observedAtUnixMs))}')
  dependency_probes=$(jq -cn --argjson previous "$dependency_probes" --argjson probe "$current_probe" \
    '$previous + [$probe]')
}

allow_dependency_outage() {
  local service=$1
  is_dependency_service "$service" || return 1
  jq -L "$repo_dir/performance" -e --arg service "$service" '
    include "acceptance-evidence";
    .service == $service and probe_allows_dependency
  ' <<<"$current_probe" >/dev/null
}

service_container_ids() {
  local service=$1 rendered attempt
  # Docker can briefly return an empty Compose listing while refreshing its
  # object cache. Retry that bounded read (and transient CLI failures) before
  # turning it into a fatal sampler collection error. Repeatedly empty output
  # still fails, preserving real outage detection.
  for ((attempt = 1; attempt <= container_list_attempts; attempt++)); do
    rendered=''
    if rendered=$(bounded_timeout "${collection_timeout}s" "${compose[@]}" ps -aq "$service"); then
      rendered=$(printf '%s\n' "$rendered" | sed '/^[[:space:]]*$/d')
      if [[ -n "$rendered" ]]; then
        printf '%s\n' "$rendered"
        return 0
      fi
    fi
    if ((attempt < container_list_attempts)); then
      sleep "$container_list_retry_delay_seconds"
    fi
  done
  return 1
}

inspect_container_state() {
  local service=$1 container_id=$2
  bounded_timeout "${collection_timeout}s" docker inspect "$container_id" | jq -ce --arg service "$service" '
    .[0] as $container
    | {
        service: $service,
        containerID: $container.Id,
        status: $container.State.Status,
        running: $container.State.Running,
        paused: $container.State.Paused,
        dead: $container.State.Dead,
        health: ($container.State.Health.Status // null),
        oomKilled: $container.State.OOMKilled,
        restartCount: $container.RestartCount
      }
  '
}

# Use the immutable baseline captured before the capacity stages when one is
# supplied. This prevents a restart during capacity/pre-soak from being absorbed
# as the sampler's new normal at the beginning of the 72-hour window. Direct
# sampler invocations may omit it and establish a local baseline instead.
baseline='{}'
if [[ -n "$container_baseline_file" ]]; then
  [[ -f "$container_baseline_file" ]] || die "container baseline is not a regular file: $container_baseline_file"
  baseline=$(jq -ce '
    .baseline as $b
    | select(
        ($b | type == "object") and
        (($b | keys | sort) == (["postgres","minio","iceberg-rest","api-a","api-b","single","worker"] | sort)) and
        all($b[];
          (.containerID | type == "string" and length > 0) and
          (.restartCount | type == "number" and floor == . and . >= 0) and
          .status == "running" and .running == true and .paused == false and .dead == false and
          .oomKilled == false and ((.health // null) == null or .health == "healthy") and
          (.imageID | type == "string" and length > 0)
        )
      )
    | $b
  ' "$container_baseline_file") || die "container baseline is malformed or unhealthy: $container_baseline_file"
  for service in "${services[@]}"; do
    baseline_container_ids[$service]=$(jq -er --arg service "$service" '.[$service].containerID' <<<"$baseline")
    baseline_restart_counts[$service]=$(jq -er --arg service "$service" '.[$service].restartCount' <<<"$baseline")
  done
else
  for service in "${services[@]}"; do
    if ! ids_rendered=$(service_container_ids "$service"); then
      die "cannot list baseline service $service within ${collection_timeout}s"
    fi
    if [[ -n "$ids_rendered" ]]; then
      mapfile -t ids <<<"$ids_rendered"
    else
      ids=()
    fi
    ((${#ids[@]} == 1)) || die "baseline service $service must have exactly one container; found ${#ids[@]}"
    state=$(inspect_container_state "$service" "${ids[0]}") || die "cannot inspect baseline service $service"
    jq -e '.status == "running" and .running == true and .paused == false and .dead == false and
      .oomKilled == false and (.health == null or .health == "healthy")' \
      <<<"$state" >/dev/null || die "baseline service $service is not healthy: $state"
    baseline_container_ids[$service]=$(jq -r '.containerID' <<<"$state")
    baseline_restart_counts[$service]=$(jq -r '.restartCount' <<<"$state")
    baseline=$(jq -c --arg service "$service" --argjson state "$state" \
      '. + {($service): $state}' <<<"$baseline")
  done
fi

# The full resource collection deliberately remains on a 60-second cadence.
# Fault windows are much shorter (normally eight seconds), so a lightweight
# observer records every atomically-published marker while the authoritative
# soak process is alive. The final validator correlates these observations to
# the scenario timelines and also requires a full resource sample within the
# maximum 130-second sampling gap. This avoids lengthening fault injection just
# to make it line up with a periodic sampler.
observe_fault_markers() {
  local last_signature='' marker_json='' signature='' observation='' observed_at='' observed_ms='' marker_rc
  local sampler_pid=$1
  while kill -0 "$watch_pid" >/dev/null 2>&1; do
    marker_rc=0
    marker_json=$(read_fault_marker_snapshot) || marker_rc=$?
    if ((marker_rc != 1)); then
      if ((marker_rc == 0)); then
        signature=$(jq -r '[.owner,.activeDependencies[0],.startedAt,(.pid|tostring)] | @tsv' \
          <<<"$marker_json")
        if [[ "$signature" != "$last_signature" ]]; then
          observed_ms=$(date +%s%3N)
          observed_at=$(date -u -d "@$((observed_ms/1000))" +%Y-%m-%dT%H:%M:%SZ)
          observation=$(jq -cn --arg observedAt "$observed_at" --argjson samplerPID "$sampler_pid" \
            --argjson observedAtUnixMs "$observed_ms" --argjson marker "$marker_json" \
            '{schemaVersion:1,valid:true,observationKind:"observer",observedAt:$observedAt,
              observedAtUnixMs:$observedAtUnixMs,samplerPID:$samplerPID,marker:$marker}')
          append_fault_observation "$observation"
          last_signature=$signature
        fi
      elif [[ "$last_signature" != invalid ]]; then
        observed_ms=$(date +%s%3N)
        observed_at=$(date -u -d "@$((observed_ms/1000))" +%Y-%m-%dT%H:%M:%SZ)
        observation=$(jq -cn --arg observedAt "$observed_at" \
          --argjson observedAtUnixMs "$observed_ms" \
          --argjson samplerPID "$sampler_pid" \
          '{schemaVersion:1,valid:false,observationKind:"observer",observedAt:$observedAt,
            observedAtUnixMs:$observedAtUnixMs,samplerPID:$samplerPID,marker:null}')
        append_fault_observation "$observation"
        last_signature=invalid
      fi
    else
      last_signature=
    fi
    sleep "$fault_poll_interval"
  done
}

sampler_process_id=$BASHPID
observe_fault_markers "$sampler_process_id" &
fault_observer_pid=$!
next_sample_deadline_ms=$(date +%s%3N)

while kill -0 "$watch_pid" >/dev/null 2>&1; do
  kill -0 "$fault_observer_pid" >/dev/null 2>&1 || die "fault marker observer exited before the soak process"
  sample_started_ms=$(date +%s%3N)
  timestamp=$(date -u -d "@$((sample_started_ms/1000))" +%Y-%m-%dT%H:%M:%SZ)
  fault_window=false
  active_dependencies='[]'
  fault_marker_evidence=null
  collection_errors='[]'
  collection_error_evidence='[]'
  dependency_probes='[]'
  current_probe=null
  fatal=false
  container_states='[]'
  running_ids=()

  add_collection_error() {
    local message=$1 is_fatal=${2:-true}
    collection_errors=$(jq -c --arg message "$message" '. + [$message]' <<<"$collection_errors")
    collection_error_evidence=$(jq -cn --argjson previous "$collection_error_evidence" \
      --arg message "$message" --argjson fatal "$is_fatal" --argjson probe "$current_probe" '
      $previous + [{message:$message,allowedByFaultWindow:($fatal|not),
        probeKey:(if $fatal then null else $probe.key end)}]')
    if [[ "$is_fatal" == true ]]; then
      fatal=true
    fi
    return 0
  }

  for service in "${services[@]}"; do
    begin_dependency_probe "container:$service" "$service"
    container_list_failed=false
    if ! ids_rendered=$(service_container_ids "$service"); then
      ids_rendered=
      container_list_failed=true
    fi
    if [[ -n "${ids_rendered:-}" ]]; then
      mapfile -t ids <<<"$ids_rendered"
    else
      ids=()
    fi

    if ((${#ids[@]} != 1)); then
      end_dependency_probe
      allowed=false
      # A declared outage can explain no visible container, never an extra one.
      if ((${#ids[@]} == 0)) && allow_dependency_outage "$service"; then allowed=true; fi
      if [[ "$container_list_failed" == true ]]; then
        add_collection_error "container-list:$service" "$([[ "$allowed" == true ]] && echo false || echo true)"
      fi
      container_states=$(jq -c --arg service "$service" --argjson count "${#ids[@]}" --argjson allowed "$allowed" \
        '. + [{service:$service,containerID:null,status:null,running:null,paused:null,dead:null,
          health:null,oomKilled:null,restartCount:null,
          containerCount:$count,allowedByFaultWindow:$allowed}]' <<<"$container_states")
      add_collection_error "container-count:$service:${#ids[@]}" "$([[ "$allowed" == true ]] && echo false || echo true)"
      continue
    fi

    container_id=${ids[0]}
    if ! state=$(inspect_container_state "$service" "$container_id"); then
      end_dependency_probe
      allowed=false
      if allow_dependency_outage "$service"; then allowed=true; fi
      container_states=$(jq -c --arg service "$service" --arg containerID "$container_id" --argjson allowed "$allowed" \
        '. + [{service:$service,containerID:$containerID,status:null,running:null,paused:null,dead:null,
          health:null,oomKilled:null,restartCount:null,
          containerCount:1,allowedByFaultWindow:$allowed}]' <<<"$container_states")
      add_collection_error "container-inspect:$service" "$([[ "$allowed" == true ]] && echo false || echo true)"
      continue
    fi
    end_dependency_probe

    state=$(jq -c '. + {containerCount:1,allowedByFaultWindow:false}' <<<"$state")
    actual_id=$(jq -r '.containerID' <<<"$state")
    container_status=$(jq -r '.status' <<<"$state")
    running=$(jq -r '.running' <<<"$state")
    paused=$(jq -r '.paused' <<<"$state")
    dead=$(jq -r '.dead' <<<"$state")
    health=$(jq -r '.health // "null"' <<<"$state")
    oom_killed=$(jq -r '.oomKilled' <<<"$state")
    restart_count=$(jq -r '.restartCount' <<<"$state")

    if [[ "$actual_id" != "${baseline_container_ids[$service]}" ]]; then
      add_collection_error "container-replaced:$service"
    fi
    if [[ "$restart_count" != "${baseline_restart_counts[$service]}" ]]; then
      add_collection_error "container-restarted:$service:${baseline_restart_counts[$service]}->$restart_count"
    fi
    if [[ "$oom_killed" != false ]]; then
      add_collection_error "container-oom:$service"
    fi

    if [[ "$container_status" != running || "$running" != true || "$paused" != false || "$dead" != false ||
      ( "$health" != null && "$health" != healthy ) ]]; then
      if allow_dependency_outage "$service"; then
        state=$(jq -c '.allowedByFaultWindow=true' <<<"$state")
        add_collection_error \
          "dependency-unavailable:$service:status=$container_status:running=$running:paused=$paused:dead=$dead:health=$health" false
      else
        add_collection_error \
          "container-unhealthy:$service:status=$container_status:running=$running:paused=$paused:dead=$dead:health=$health"
      fi
    fi
    if [[ "$running" == true ]]; then
      running_ids+=("$actual_id")
    fi
    container_states=$(jq -c --argjson state "$state" '. + [$state]' <<<"$container_states")
  done

  stats='[]'
  if ((${#running_ids[@]} > 0)); then
    stats_file="$tmpdir/stats.$$.jsonl"
    if bounded_timeout "${collection_timeout}s" docker stats --no-stream --format '{{json .}}' "${running_ids[@]}" \
      >"$stats_file" 2>"$tmpdir/stats.stderr" && \
      stats=$(jq -sce '.' "$stats_file"); then
      :
    else
      stats='[]'
      add_collection_error "docker-stats"
    fi
  else
    add_collection_error "docker-stats:no-running-containers"
  fi

  pg=null
  begin_dependency_probe postgres-metrics postgres
  if pg_value=$(bounded_timeout "${collection_timeout}s" "${compose[@]}" exec -T postgres psql -X -v ON_ERROR_STOP=1 \
    -U postgres -d control -Atqc \
    "select json_build_object(
      'connections',(select count(*) from pg_stat_activity),
      'active',(select count(*) from pg_stat_activity where state='active'),
      'xactCommit',(select sum(xact_commit) from pg_stat_database),
      'xactRollback',(select sum(xact_rollback) from pg_stat_database),
      'deadTuples',(select coalesce(sum(n_dead_tup),0) from pg_stat_user_tables),
      'databaseBytes',(select sum(pg_database_size(datname)) from pg_database where datallowconn),
      'walBytes',(select coalesce(sum(size),0) from pg_ls_waldir()),
      'replicationSlots',(select count(*) from pg_replication_slots),
      'maxSlotLagBytes',(select coalesce(max(pg_wal_lsn_diff(pg_current_wal_lsn(),restart_lsn)),0)
        from pg_replication_slots where restart_lsn is not null),
      'queue',coalesce((select json_object_agg(state,count) from (select state::text,count(*) from pgboss_v10.job group by state) q),'{}'::json)
    )" 2>"$tmpdir/postgres.stderr") && jq -e 'type == "object"' <<<"$pg_value" >/dev/null; then
    pg=$(jq -c . <<<"$pg_value")
    queue_database_stats='[]'
    queue_metrics_ok=true
    for queue_database in "${queue_databases[@]}"; do
      if queue_value=$(bounded_timeout "${collection_timeout}s" "${compose[@]}" exec -T postgres \
          psql -X -v ON_ERROR_STOP=1 -U postgres -d "$queue_database" -Atqc \
          "select json_build_object(
            'database',current_database(),
            'live',coalesce((select json_object_agg(state,count) from
              (select state::text,count(*) from pgboss_v10.job group by state) live),'{}'::json),
            'archive',coalesce((select json_object_agg(state,count) from
              (select state::text,count(*) from pgboss_v10.archive group by state) archived),'{}'::json),
            'deadLetter',(select count(*) from pgboss_v10.job where name like '%-dead-letter')+
              (select count(*) from pgboss_v10.archive where name like '%-dead-letter')
          )" 2>"$tmpdir/postgres-queue.stderr") &&
        jq -e --arg database "$queue_database" '
          type == "object" and .database == $database and
          (.live | type == "object") and (.archive | type == "object") and
          (.deadLetter | type == "number" and . >= 0)
        ' <<<"$queue_value" >/dev/null; then
        queue_database_stats=$(jq -c --argjson value "$queue_value" '. + [$value]' \
          <<<"$queue_database_stats")
      else
        queue_metrics_ok=false
        break
      fi
    done
    if [[ "$queue_metrics_ok" == true ]]; then
      queue_totals=$(jq -c '
        reduce .[] as $database
          ({created:0,retry:0,active:0,completed:0,failed:0,cancelled:0,
            archiveCompleted:0,archiveFailed:0,archiveCancelled:0,deadLetter:0};
           .created += ($database.live.created // 0) |
           .retry += ($database.live.retry // 0) |
           .active += ($database.live.active // 0) |
           .completed += ($database.live.completed // 0) |
           .failed += ($database.live.failed // 0) |
           .cancelled += ($database.live.cancelled // 0) |
           .archiveCompleted += ($database.archive.completed // 0) |
           .archiveFailed += ($database.archive.failed // 0) |
           .archiveCancelled += ($database.archive.cancelled // 0) |
           .deadLetter += $database.deadLetter)
      ' <<<"$queue_database_stats")
      pg=$(jq -c --argjson databases "$queue_database_stats" --argjson totals "$queue_totals" \
        '. + {queueDatabases:$databases,queueTotals:$totals}' <<<"$pg")
    else
      pg=null
      postgres_collection_error=postgres-queue-metrics
    fi
  else
    postgres_collection_error=postgres-metrics
  fi
  end_dependency_probe
  if [[ "$pg" == null ]]; then
    if allow_dependency_outage postgres; then
      add_collection_error "$postgres_collection_error" false
    else
      add_collection_error "$postgres_collection_error"
    fi
  fi

  minio_bytes=null
  begin_dependency_probe minio-metrics minio
  minio_rc=1
  minio_shape_ok=false
  minio_collection=null
  # Preserve apparent-tree bytes and require a complete rc=0 traversal. Fast
  # deletion races can exhaust three attempts long before the existing ten-
  # second budget; the shared helper retries within that one total deadline
  # and retains bounded diagnostics without accepting partial du aggregates.
  minio_rc=0
  : >"$tmpdir/minio-collection.json"
  minio_value=$("$repo_dir/performance/minio-usage.sh" \
    --timeout-seconds "$collection_timeout" --diagnostics-file "$tmpdir/minio-collection.json" \
    -- "${compose[@]}" 2>"$tmpdir/minio-helper.stderr") || minio_rc=$?
  if minio_collection=$(jq -L "$repo_dir/performance" -ce '
      include "acceptance-evidence";
      select(valid_minio_collection)
    ' "$tmpdir/minio-collection.json" 2>/dev/null); then
    if ((minio_rc == 0)) && [[ "$minio_value" =~ ^(0|[1-9][0-9]*)$ ]] && \
        jq -e --arg value "$minio_value" \
          '.status == "PASS" and .bytes == ($value|tonumber) and .exitCode == 0' \
          <<<"$minio_collection" >/dev/null; then
      minio_bytes=$minio_value
      minio_shape_ok=true
    fi
  else
    minio_collection='{"status":"FAIL","errorClass":"collector-envelope-invalid"}'
  fi
  end_dependency_probe
  if [[ "$minio_shape_ok" != true ]]; then
    if jq -L "$repo_dir/performance" -e '
        include "acceptance-evidence"; minio_failure_is_fault_compatible
      ' <<<"$minio_collection" >/dev/null && allow_dependency_outage minio; then
      add_collection_error "minio-metrics:rc=$minio_rc:invalid-or-partial-output" false
    else
      add_collection_error "minio-metrics:rc=$minio_rc:invalid-or-partial-output"
    fi
  fi

  filesystem=null
  if filesystem_blocks=$(bounded_timeout "${collection_timeout}s" df -Pk "$repo_dir" | awk 'NR == 2 {print $2, $3, $4, $5}') && \
    filesystem_inodes=$(bounded_timeout "${collection_timeout}s" df -Pi "$repo_dir" | awk 'NR == 2 {print $4}') && \
    read -r total_kb used_kb available_kb used_percent_text <<<"$filesystem_blocks" && \
    [[ "$total_kb" =~ ^[0-9]+$ && "$used_kb" =~ ^[0-9]+$ && "$available_kb" =~ ^[0-9]+$ && \
       "$used_percent_text" =~ ^[0-9]+%$ && "$filesystem_inodes" =~ ^[0-9]+$ ]]; then
    available_bytes=$((available_kb * 1024))
    total_bytes=$((total_kb * 1024))
    used_bytes=$((used_kb * 1024))
    used_percent=${used_percent_text%%%}
    filesystem=$(jq -cn --arg path "$repo_dir" --argjson totalBytes "$total_bytes" \
      --argjson usedBytes "$used_bytes" --argjson availableBytes "$available_bytes" \
      --argjson usedPercent "$used_percent" --argjson availableInodes "$filesystem_inodes" \
      --argjson minFreeBytes "$min_free_bytes" \
      '{path:$path,totalBytes:$totalBytes,usedBytes:$usedBytes,availableBytes:$availableBytes,
        usedPercent:$usedPercent,availableInodes:$availableInodes,minFreeBytes:$minFreeBytes}')
    if ((available_bytes < min_free_bytes)); then
      add_collection_error "filesystem-low-space:$available_bytes<$min_free_bytes"
    fi
  else
    add_collection_error "filesystem-metrics"
  fi

  fault_markers=$(jq -c '[.[].faultObservations[].marker] | unique_by([.owner,.activeDependencies,.startedAt,.pid])' \
    <<<"$dependency_probes")
  active_dependencies=$(jq -c '[.[].activeDependencies[]] | unique' <<<"$fault_markers")
  fault_window=$(jq -r 'length > 0' <<<"$fault_markers")
  fault_marker_evidence=$(jq -c '.[0] // null' <<<"$fault_markers")
  sample=$(jq -cn --arg timestamp "$timestamp" --argjson faultWindow "$fault_window" \
    --argjson sampleStartedAtUnixMs "$sample_started_ms" --argjson sampleEndedAtUnixMs "$(date +%s%3N)" \
    --argjson samplerPID "$sampler_process_id" --argjson faultMarkers "$fault_markers" \
    --argjson dependencyProbes "$dependency_probes" --argjson collectionErrorEvidence "$collection_error_evidence" \
    --argjson activeDependencies "$active_dependencies" \
    --argjson faultMarker "$fault_marker_evidence" \
    --argjson collectionErrors "$collection_errors" --argjson baseline "$baseline" \
    --argjson containerStates "$container_states" --argjson containerStats "$stats" \
    --argjson postgres "$pg" --argjson minioBytes "$minio_bytes" \
    --argjson minioCollection "$minio_collection" --argjson filesystem "$filesystem" \
    '{schemaVersion:2,timestamp:$timestamp,samplerPID:$samplerPID,
      sampleStartedAtUnixMs:$sampleStartedAtUnixMs,sampleEndedAtUnixMs:$sampleEndedAtUnixMs,
      dependencyProbes:$dependencyProbes,collectionErrorEvidence:$collectionErrorEvidence,
      faultMarkers:$faultMarkers,faultWindow:$faultWindow,activeDependencies:$activeDependencies,
      faultMarker:$faultMarker,
      collectionErrors:$collectionErrors,
      baseline:$baseline,containerStates:$containerStates,containerStats:$containerStats,
      postgres:$postgres,minioBytes:$minioBytes,minioCollection:$minioCollection,filesystem:$filesystem}')
  printf '%s\n' "$sample" >>"$output"

  if [[ "$fatal" == true ]]; then
    printf 'sample-resources: fatal collection/state errors at %s: %s\n' \
      "$timestamp" "$(jq -c . <<<"$collection_errors")" >&2
    exit 1
  fi

  # Maintain a fixed-rate cadence. Sleeping a full interval after collection
  # would turn an intended 60-second period into 60s + collection latency and
  # can make the 4,000-sample/72-hour gate mathematically unreachable.
  next_sample_deadline_ms=$(awk -v deadline="$next_sample_deadline_ms" -v seconds="$interval" \
    'BEGIN {printf "%.0f", deadline + (seconds * 1000)}')
  now_ms=$(date +%s%3N)
  remaining_seconds=$(awk -v deadline="$next_sample_deadline_ms" -v now="$now_ms" \
    'BEGIN {remaining=(deadline-now)/1000; if (remaining < 0) remaining=0; printf "%.3f", remaining}')
  if awk -v remaining="$remaining_seconds" 'BEGIN {exit !(remaining > 0)}'; then
    sleep "$remaining_seconds" &
    wait $!
  fi
done
