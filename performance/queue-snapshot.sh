#!/usr/bin/env bash
set -Eeuo pipefail

source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/acceptance-lock.sh"

repo_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
compose_file=${ACCEPTANCE_COMPOSE_FILE:-$repo_dir/performance/compose.yaml}
project=${ACCEPTANCE_PROJECT:-go-storage-acceptance}
tenants_file=${ACCEPTANCE_TENANTS_FILE:?ACCEPTANCE_TENANTS_FILE is required}
output=${ACCEPTANCE_OUTPUT:?ACCEPTANCE_OUTPUT is required}
max_created_retry=${ACCEPTANCE_QUEUE_MAX_CREATED_RETRY:-4096}
max_active=${ACCEPTANCE_QUEUE_MAX_ACTIVE:-512}
max_completed=${ACCEPTANCE_QUEUE_MAX_COMPLETED:?ACCEPTANCE_QUEUE_MAX_COMPLETED is required}
max_archive_completed=${ACCEPTANCE_QUEUE_MAX_ARCHIVE_COMPLETED:?ACCEPTANCE_QUEUE_MAX_ARCHIVE_COMPLETED is required}
compose=(docker compose -p "$project" -f "$compose_file")

die() {
  printf 'queue-snapshot: ERROR: %s\n' "$*" >&2
  exit 1
}

[[ "$project" == go-storage-acceptance ]] || die "project must be go-storage-acceptance"
for limit in "$max_created_retry" "$max_active" "$max_completed" "$max_archive_completed"; do
  [[ "$limit" =~ ^[0-9]+$ ]] || die "queue limits must be non-negative integers"
done
[[ -s "$tenants_file" ]] || die "tenant manifest is missing"
mapfile -t databases < <(jq -er '
  select(length == 8) |
  ["control"] + ([.[].database] | sort) + ["storage_single"] | .[]
' "$tenants_file")
((${#databases[@]} == 10)) || die "expected control, eight tenant databases, and storage_single"

database_stats='[]'
for database in "${databases[@]}"; do
  row=$("${compose[@]}" exec -T postgres psql -X -v ON_ERROR_STOP=1 -U postgres -d "$database" -Atqc \
    "select json_build_object(
      'database',current_database(),
      'live',coalesce((select json_object_agg(state,count) from
        (select state::text,count(*) from pgboss_v10.job group by state) live),'{}'::json),
      'archive',coalesce((select json_object_agg(state,count) from
        (select state::text,count(*) from pgboss_v10.archive group by state) archived),'{}'::json),
      'deadLetter',(select count(*) from pgboss_v10.job where name like '%-dead-letter')+
        (select count(*) from pgboss_v10.archive where name like '%-dead-letter'))")
  jq -e --arg database "$database" '
    type == "object" and .database == $database and
    (.live | type == "object" and all(.[]; type == "number" and . >= 0)) and
    (.archive | type == "object" and all(.[]; type == "number" and . >= 0)) and
    (.deadLetter | type == "number" and . >= 0)
  ' <<<"$row" >/dev/null || die "invalid queue metrics for $database"
  database_stats=$(jq -c --argjson row "$row" '. + [$row]' <<<"$database_stats")
done

totals=$(jq -c '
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
' <<<"$database_stats")
limits=$(jq -cn --argjson maxCreatedRetry "$max_created_retry" --argjson maxActive "$max_active" \
  --argjson maxCompleted "$max_completed" --argjson maxArchiveCompleted "$max_archive_completed" \
  '{maxCreatedRetry:$maxCreatedRetry,maxActive:$maxActive,maxCompleted:$maxCompleted,
    maxArchiveCompleted:$maxArchiveCompleted,maxFailedCancelledDeadLetter:0}')
status=$(jq -r --argjson limits "$limits" '
  if ((.created + .retry) <= $limits.maxCreatedRetry and
      .active <= $limits.maxActive and .completed <= $limits.maxCompleted and
      .archiveCompleted <= $limits.maxArchiveCompleted and
      (.failed + .cancelled + .archiveFailed + .archiveCancelled + .deadLetter) == 0)
  then "PASS" else "FAIL" end
' <<<"$totals")

tmp=$output.$BASHPID.tmp
mkdir -p -- "$(dirname -- "$output")"
jq -n --arg status "$status" --arg capturedAt "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
  --argjson databases "$database_stats" --argjson totals "$totals" --argjson limits "$limits" \
  '{schemaVersion:1,scenario:"queue-snapshot",status:$status,capturedAt:$capturedAt,
    databases:$databases,totals:$totals,limits:$limits}' >"$tmp"
mv -- "$tmp" "$output"
jq . "$output"
[[ "$status" == PASS ]]
