#!/usr/bin/env bash
set -euo pipefail

source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/acceptance-lock.sh"

repo_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
compose_file=${ACCEPTANCE_COMPOSE_FILE:-$repo_dir/performance/compose.yaml}
project=${ACCEPTANCE_PROJECT:-go-storage-acceptance}
output=${ACCEPTANCE_OUTPUT:-/dev/stdout}
tenants_file=${ACCEPTANCE_TENANTS_FILE:-$repo_dir/artifacts/production-acceptance/state/tenants.json}
queue_max_completed=${ACCEPTANCE_QUEUE_MAX_COMPLETED:-200000}
queue_max_archive_completed=${ACCEPTANCE_QUEUE_MAX_ARCHIVE_COMPLETED:-200000}
compose=(docker compose -p "$project" -f "$compose_file")

if [[ "$project" != go-storage-acceptance ]]; then
  echo "refusing acceptance assertions for project '$project'" >&2
  exit 2
fi

[[ -f "$tenants_file" ]] || {
  echo "acceptance tenant manifest is missing: $tenants_file" >&2
  exit 1
}
[[ "$queue_max_completed" =~ ^[0-9]+$ && "$queue_max_archive_completed" =~ ^[0-9]+$ ]] || {
  echo "queue terminal limits must be non-negative integers" >&2
  exit 2
}
jq -e 'length > 0 and all(.[];
  (.database | type == "string" and test("^acceptance_tenant_[0-9]{2,}$")))' \
  "$tenants_file" >/dev/null
expected_databases=$(jq -c '[.[].database] + ["storage_single"] | sort' "$tenants_file")
[[ $(jq 'length' <<<"$expected_databases") == $(jq 'unique | length' <<<"$expected_databases") ]] || {
  echo "acceptance tenant manifest contains duplicate database names" >&2
  exit 1
}
database_output=$("${compose[@]}" exec -T postgres psql -U postgres -d control -Atqc \
  "select datname from pg_database where datname='storage_single' or datname like 'acceptance_tenant_%' order by datname")
mapfile -t databases <<<"$database_output"
actual_databases=$(printf '%s\n' "${databases[@]}" | jq -Rsc 'split("\n") | map(select(length > 0)) | sort')
[[ "$actual_databases" == "$expected_databases" ]] || {
  echo "acceptance database set mismatch: expected=$expected_databases actual=$actual_databases" >&2
  exit 1
}
details='[]'
failed=0
for database in "${databases[@]}"; do
  [[ -n "$database" ]] || continue
  row=$("${compose[@]}" exec -T postgres psql -U postgres -d "$database" -Atqc \
    "select json_build_object(
      'database',current_database(),
      'activeTus',(select count(*) from storage.tus_uploads where completed_at is null and terminating_at is null),
      'tusChunks',(select count(*) from storage.tus_upload_chunks),
      'multipartUploads',(select count(*) from storage.s3_multipart_uploads),
      'multipartParts',(select count(*) from storage.s3_multipart_uploads_parts),
      'multipartLeases',(select count(*) from storage.s3_multipart_upload_leases),
      'vectorDeletionIntents',(select count(*) from storage.vector_index_deletions),
      'vectorRecallBuckets',(select count(*) from storage.buckets_vectors where id like 'recall-%'),
      'vectorRecallIndexes',(select count(*) from storage.vector_indexes where bucket_id like 'recall-%'),
      'vectorPhysicalRelations',(select count(*) from pg_class c join pg_namespace n on n.oid=c.relnamespace
        where n.nspname='storage_vectors' and c.relname like 'vector_%'),
      'loadObjects',(select count(*) from storage.objects where bucket_id like 'load-acceptance-%'),
      'probeBuckets',(select count(*) from storage.buckets where id like 'fault-%' or id like 'mp-%'),
      'icebergActiveCatalogs',(select count(*) from storage.buckets_analytics where deleted_at is null),
      'icebergTombstones',(select count(*) from storage.buckets_analytics where deleted_at is not null),
      'icebergNamespaces',(select count(*) from storage.iceberg_namespaces),
      'icebergTables',(select count(*) from storage.iceberg_tables),
      'icebergReservations',(select count(*) from public.shard_reservation where kind='iceberg-table'),
      'icebergUsedSlots',(select count(*) from public.shard_slots where resource_id like 'iceberg-table::%')
    )")
  details=$(jq -c --argjson row "$row" '. + [$row]' <<<"$details")
  residual=$(jq '[.activeTus,.tusChunks,.multipartUploads,.multipartParts,.multipartLeases,
    .vectorDeletionIntents,.vectorRecallBuckets,.vectorRecallIndexes,.vectorPhysicalRelations,
    .loadObjects,.probeBuckets,.icebergActiveCatalogs,.icebergTombstones,
    .icebergNamespaces,.icebergTables,.icebergReservations,.icebergUsedSlots] | add' <<<"$row")
  (( residual == 0 )) || failed=1
done

vector_physical=$("${compose[@]}" exec -T postgres psql -U postgres -d storage_vectors -Atqc \
  "select json_build_object(
    'database',current_database(),
    'relations',(select count(*) from pg_class c join pg_namespace n on n.oid=c.relnamespace
      where n.nspname='storage_vectors' and c.relname like 'vector_%'),
    'relationNames',coalesce((select json_agg(c.relname order by c.relname)
      from pg_class c join pg_namespace n on n.oid=c.relnamespace
      where n.nspname='storage_vectors' and c.relname like 'vector_%'),'[]'::json)
  )")
(( $(jq '.relations' <<<"$vector_physical") == 0 )) || failed=1

queues='{}'
queue_databases=(control "${databases[@]}")
for queue_database in "${queue_databases[@]}"; do
  queue=$("${compose[@]}" exec -T postgres psql -U postgres -d "$queue_database" -Atqc \
    "select coalesce((select jsonb_object_agg(state,count) from
        (select state::text,count(*) from pgboss_v10.job group by state) live),'{}'::jsonb)
      || jsonb_build_object(
        'archive_completed',(select count(*) from pgboss_v10.archive where state='completed'),
        'archive_failed',(select count(*) from pgboss_v10.archive where state='failed'),
        'archive_cancelled',(select count(*) from pgboss_v10.archive where state='cancelled'),
        'dead_letter',(select count(*) from pgboss_v10.job where name like '%-dead-letter')+
          (select count(*) from pgboss_v10.archive where name like '%-dead-letter'))")
  queues=$(jq -c --arg database "$queue_database" --argjson queue "$queue" '. + {($database):$queue}' <<<"$queues")
done
queue_bad=$(jq 'reduce (.[] | [.created // 0,.active // 0,.failed // 0,.retry // 0,
  .cancelled // 0,.archive_failed // 0,.archive_cancelled // 0,.dead_letter // 0][]) as $n (0; . + $n)' <<<"$queues")
(( queue_bad == 0 )) || failed=1
queue_completed=$(jq '[.[] | (.completed // 0)] | add // 0' <<<"$queues")
queue_archive_completed=$(jq '[.[] | (.archive_completed // 0)] | add // 0' <<<"$queues")
# This script is called only at idle convergence boundaries. Live completed
# rows are eligible for archive after 60 seconds, so zero proves maintenance
# actually caught up instead of merely remaining below a generous hot limit.
(( queue_completed == 0 )) || failed=1
(( queue_archive_completed <= queue_max_archive_completed )) || failed=1
queue_limits=$(jq -cn --argjson maxCompleted "$queue_max_completed" \
  --argjson maxArchiveCompleted "$queue_max_archive_completed" \
  '{maxCompleted:$maxCompleted,maxArchiveCompleted:$maxArchiveCompleted}')
queue_totals=$(jq -cn --argjson completed "$queue_completed" \
  --argjson archiveCompleted "$queue_archive_completed" --argjson bad "$queue_bad" \
  '{completed:$completed,archiveCompleted:$archiveCompleted,bad:$bad}')

minio_container=$("${compose[@]}" ps -q minio)
[[ -n "$minio_container" ]]
provider=$(docker exec "$minio_container" sh -ec '
  mc alias set acceptance http://127.0.0.1:9000 acceptance-minio acceptance-minio-secret >/dev/null
  objects_file=$(mktemp)
  warehouse_file=$(mktemp)
  trap '\''rm -f "$objects_file" "$warehouse_file"'\'' EXIT
  mc find acceptance/acceptance-objects >"$objects_file"
  mc find acceptance/warehouse--table-s3 >"$warehouse_file"
  set -- $(wc -l <"$objects_file"); objects=$1
  set -- $(wc -l <"$warehouse_file"); warehouse=$1
  printf "{\"objectFiles\":%s,\"warehouseFiles\":%s}\n" "$objects" "$warehouse"
')
provider_bad=$(jq '[.objectFiles,.warehouseFiles] | add' <<<"$provider")
(( provider_bad == 0 )) || failed=1

status=PASS
(( failed == 0 )) || status=FAIL
jq -n --arg status "$status" --argjson databases "$details" --argjson queues "$queues" \
  --argjson provider "$provider" --argjson vectorPhysical "$vector_physical" \
  --argjson queueLimits "$queue_limits" --argjson queueTotals "$queue_totals" \
  '{scenario:"final-residual-assertions",status:$status,databases:$databases,
    vectorPhysical:$vectorPhysical,hotQueues:$queues,queueLimits:$queueLimits,
    queueTotals:$queueTotals,provider:$provider}' | tee "$output"
(( failed == 0 ))
