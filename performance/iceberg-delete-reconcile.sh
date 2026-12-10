#!/usr/bin/env bash
set -Eeuo pipefail

script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
source "$script_dir/acceptance-lock.sh"
compose_file=${ACCEPTANCE_COMPOSE_FILE:-$script_dir/compose.yaml}
compose_project=${ACCEPTANCE_COMPOSE_PROJECT:-go-storage-acceptance}
single_url=${ACCEPTANCE_SINGLE_URL:-http://127.0.0.1:15104}
single_service=${ACCEPTANCE_SINGLE_SERVICE:-single}
catalog_service=${ACCEPTANCE_CATALOG_SERVICE:-iceberg-rest}
postgres_service=${ACCEPTANCE_POSTGRES_SERVICE:-postgres}
minio_service=${ACCEPTANCE_MINIO_SERVICE:-minio}
postgres_user=${ACCEPTANCE_POSTGRES_USER:-postgres}
postgres_database=${ACCEPTANCE_POSTGRES_DATABASE:-storage_single}
jwt_secret=${ACCEPTANCE_JWT_SECRET:-acceptance-single-jwt-secret}
catalog_prefix=${ACCEPTANCE_ICEBERG_CATALOG_PREFIX:-go-storage-acceptance-delete-}
output=${ACCEPTANCE_OUTPUT:-/dev/stdout}
fault_marker=${ACCEPTANCE_FAULT_MARKER:-}
fault_marker_tmp=${fault_marker:+$fault_marker.$$.$RANDOM.tmp}
failure_phase=preflight
probe_started_at=$(date -u +%Y-%m-%dT%H:%M:%SZ)

readonly required_project=go-storage-acceptance
readonly queue_name=delete-iceberg-resources
readonly retry_poll_attempts=20
readonly retry_poll_interval=0.25
readonly recovery_timeout_seconds=90

log() { printf '[iceberg-delete-reconcile] %s\n' "$*" >&2; }
die() { log "ERROR: $*"; exit 1; }

# Serialize only explicitly selected probe state, never shell/environment state
# or HTTP headers. Invalid/partial SQL output is recorded as unavailable rather
# than allowed to prevent a valid failure artifact or dependency restoration.
write_failure_artifact() {
  local exit_code=$1 failed_at=$2 temporary destination=${output:-/dev/stdout}
  if [[ "$destination" == /dev/stdout || "$destination" == /dev/stderr ]]; then
    temporary=$(mktemp) || return 1
  else
    [[ ! -d "$destination" ]] || return 1
    temporary=$(mktemp "${destination}.failed.XXXXXX") || return 1
  fi
  if ! timeout --kill-after=1s 5s jq -n \
    --arg phase "${failure_phase:-unknown}" --argjson exitCode "$exit_code" \
    --arg startedAt "${started_at:-${probe_started_at:-}}" --arg failedAt "$failed_at" \
    --arg baselineSampledAt "${baseline_sampled_at:-}" --arg tombstonedSampledAt "${tombstoned_sampled_at:-}" \
    --arg retryResourcesSampledAt "${retry_resources_sampled_at:-}" \
    --arg currentResourcesSampledAt "${current_resources_sampled_at:-}" --arg recoveredSampledAt "${recovered_sampled_at:-}" \
    --arg catalogName "${catalog_name:-}" --arg catalogUuid "${catalog_uuid:-}" \
    --arg baseline "${baseline:-}" --arg tombstoned "${tombstoned:-}" \
    --arg retryResources "${retry_resources:-}" --arg current "${current_resources:-}" \
    --arg recovered "${final_resources:-}" '
      def snapshot:
        if . == "" then {value:null,error:false}
        else try (fromjson | if type == "object" then {value:.,error:false}
                   else error("snapshot is not an object") end)
             catch {value:null,error:true}
        end;
      {baseline:($baseline|snapshot),tombstoned:($tombstoned|snapshot),
       retryResources:($retryResources|snapshot),current:($current|snapshot),
       recovered:($recovered|snapshot)} as $snapshots |
      {schemaVersion:1,scenario:"iceberg-delete-reconcile",status:"FAILED",
       failurePhase:$phase,exitCode:$exitCode,
       timeline:{startedAt:$startedAt,failedAt:$failedAt,
         baselineSampledAt:$baselineSampledAt,tombstonedSampledAt:$tombstonedSampledAt,
         retryResourcesSampledAt:$retryResourcesSampledAt,
         currentResourcesSampledAt:$currentResourcesSampledAt,recoveredSampledAt:$recoveredSampledAt},
       identity:{catalog:{name:$catalogName,uuid:$catalogUuid}},
       snapshots:($snapshots|with_entries(.value=.value.value)),
       collectionErrors:[$snapshots|to_entries[]|select(.value.error)|
                         "invalid snapshot: " + .key]}
    ' >"$temporary" 2>/dev/null; then
    rm -f -- "$temporary"
    return 1
  fi
  if [[ "$destination" == /dev/stdout || "$destination" == /dev/stderr ]]; then
    # Streams cannot be renamed; publish only after the complete JSON exists.
    local result=0
    timeout --kill-after=1s 5s cat -- "$temporary" >"$destination" || result=$?
    rm -f -- "$temporary"
    return "$result"
  fi
  if ! mv -f -- "$temporary" "$destination"; then
    rm -f -- "$temporary"
    return 1
  fi
}

cleanup() {
  local status=$? failed_at original_status
  original_status=$status
  trap - EXIT INT TERM
  if ((status != 0)); then
    failed_at=$(date -u +%Y-%m-%dT%H:%M:%SZ) || failed_at=${probe_started_at:-}
    write_failure_artifact "$status" "$failed_at" || \
      log "ERROR: could not serialize failure artifact; continuing dependency restoration"
  fi
  if [[ "${catalog_stopped_by_us:-false}" == true ]]; then
    log "restoring Catalog service from EXIT trap"
    if restore_catalog_best_effort; then
      catalog_stopped_by_us=false
    else
      log "ERROR: failed to restore Catalog service '$catalog_service'"
      if ((status == 0)); then status=1; failure_phase=cleanup-catalog-restore; fi
    fi
  fi
  if ! clear_fault_marker; then
    log "ERROR: could not clear probe fault marker"
    if ((status == 0)); then status=1; failure_phase=cleanup-fault-marker; fi
  fi
  if ((status != 0)) && [[ -n "${catalog_name:-}" && "$catalog_name" == "$catalog_prefix"* && -n "${service_token:-}" ]]; then
    log "best-effort cleanup of guarded catalog $catalog_name after failure"
    curl --connect-timeout 3 --max-time 10 --silent --output /dev/null \
      --request DELETE --header @"$auth_header_file" \
      "$single_url/iceberg/bucket/$catalog_name" || true
  fi
  local temporary
  for temporary in "${http_body_file:-}" "${auth_header_file:-}"; do
    if [[ -n "$temporary" ]] && ! rm -f -- "$temporary"; then
      log "ERROR: could not remove probe temporary file"
      if ((status == 0)); then status=1; failure_phase=cleanup-temporary-files; fi
    fi
  done
  # A successful scenario can still fail during recovery/cleanup. Replace any
  # earlier PASS output instead of publishing a successful terminal artifact.
  if ((original_status == 0 && status != 0)); then
    failed_at=$(date -u +%Y-%m-%dT%H:%M:%SZ) || failed_at=${probe_started_at:-}
    write_failure_artifact "$status" "$failed_at" || log "ERROR: could not serialize cleanup failure artifact"
  fi
  exit "$status"
}

clear_fault_marker() {
  [[ -n "$fault_marker" ]] || return 0
  rm -f -- "$fault_marker" "$fault_marker_tmp"
}

write_fault_marker() {
  [[ -n "$fault_marker" ]] || return 0
  jq -n --arg service "$catalog_service" --arg owner iceberg-delete-reconcile \
    --arg startedAt "$(date -u +%Y-%m-%dT%H:%M:%SZ)" --argjson pid "$$" \
    '{activeDependencies:[$service],owner:$owner,startedAt:$startedAt,pid:$pid}' >"$fault_marker_tmp"
  mv "$fault_marker_tmp" "$fault_marker"
}

trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

for command in curl docker jq openssl python3 timeout; do
  command -v "$command" >/dev/null 2>&1 || die "required command is unavailable: $command"
done
docker compose version >/dev/null 2>&1 || die "docker compose v2 is required"

[[ -f "$compose_file" ]] || die "compose file does not exist: $compose_file"
[[ "$compose_project" == "$required_project" ]] || die \
  "refusing compose project '$compose_project'; this destructive probe only permits '$required_project'"
[[ "$catalog_prefix" =~ ^go-storage-acceptance-[a-z0-9-]+$ ]] || die \
  "catalog prefix must match ^go-storage-acceptance-[a-z0-9-]+$: $catalog_prefix"
(( ${#catalog_prefix} <= 70 )) || die "catalog prefix is too long"
[[ "$single_url" =~ ^http://(127[.]0[.]0[.]1|localhost|\[::1\]):[0-9]+/?$ ]] || die \
  "ACCEPTANCE_SINGLE_URL must be a loopback HTTP URL with an explicit port"
single_url=${single_url%/}
for service in "$single_service" "$catalog_service" "$postgres_service" "$minio_service"; do
  [[ "$service" =~ ^[A-Za-z0-9][A-Za-z0-9_.-]*$ ]] || die "invalid compose service name: $service"
done

compose=(docker compose -f "$compose_file" -p "$compose_project")
config_json=$("${compose[@]}" config --format json) || die "cannot render acceptance compose configuration"
jq -e --arg project "$required_project" '.name == $project' <<<"$config_json" >/dev/null || die \
  "rendered compose project is not '$required_project'"
for service in "$single_service" "$catalog_service" "$postgres_service" "$minio_service"; do
  jq -e --arg service "$service" '.services[$service] != null' <<<"$config_json" >/dev/null || die \
    "compose service is absent: $service"
done
jq -e --arg service "$single_service" \
  '(.services[$service].environment.PG_QUEUE_WORKERS_ENABLE | tostring | ascii_downcase) == "true"' \
  <<<"$config_json" >/dev/null || die \
  "service '$single_service' must keep its embedded pg-boss worker enabled"

service_container_id() {
  local service=$1
  local -a containers=()
  mapfile -t containers < <("${compose[@]}" ps -q "$service" | sed '/^[[:space:]]*$/d')
  ((${#containers[@]} == 1)) || return 1
  printf '%s' "${containers[0]}"
}

assert_acceptance_container() {
  local container_id=$1 service=$2
  local actual_project actual_service
  actual_project=$(docker inspect --format '{{ index .Config.Labels "com.docker.compose.project" }}' "$container_id")
  actual_service=$(docker inspect --format '{{ index .Config.Labels "com.docker.compose.service" }}' "$container_id")
  [[ "$actual_project" == "$required_project" ]] || die \
    "container $container_id belongs to project '$actual_project', not '$required_project'"
  [[ "$actual_service" == "$service" ]] || die \
    "container $container_id belongs to service '$actual_service', not '$service'"
  [[ "$(docker inspect --format '{{.State.Running}}' "$container_id")" == true ]] || die \
    "compose service is not running: $service"
}

single_container=$(service_container_id "$single_service") || die \
  "service '$single_service' must have exactly one running container"
catalog_container=$(service_container_id "$catalog_service") || die \
  "service '$catalog_service' must have exactly one running container"
postgres_container=$(service_container_id "$postgres_service") || die \
  "service '$postgres_service' must have exactly one running container"
minio_container=$(service_container_id "$minio_service") || die \
  "service '$minio_service' must have exactly one running container"
assert_acceptance_container "$single_container" "$single_service"
assert_acceptance_container "$catalog_container" "$catalog_service"
assert_acceptance_container "$postgres_container" "$postgres_service"
assert_acceptance_container "$minio_container" "$minio_service"
single_restart_count_before=$(docker inspect --format '{{.RestartCount}}' "$single_container")

single_url_port=${single_url##*:}
published_single_address=$("${compose[@]}" port "$single_service" 5000) || die \
  "cannot resolve the published API port for service '$single_service'"
[[ "$published_single_address" != *$'\n'* ]] || die \
  "service '$single_service' publishes more than one API address"
published_single_port=${published_single_address##*:}
[[ "$published_single_port" == "$single_url_port" ]] || die \
  "single URL port $single_url_port does not target compose service '$single_service' port $published_single_port"

docker inspect --format '{{range .Config.Env}}{{println .}}{{end}}' "$single_container" | \
  grep -Fx 'PG_QUEUE_WORKERS_ENABLE=true' >/dev/null || die \
  "running service '$single_service' does not have its embedded worker enabled"
tenant_id=$(docker inspect "$single_container" | jq -r '
  [.[0].Config.Env[] | select(startswith("PROJECT_REF=")) | sub("^PROJECT_REF="; "")][0] // ""
')
[[ -n "$tenant_id" ]] || tenant_id=storage-single-tenant

container_ready() {
  local container_id=$1
  docker inspect "$container_id" 2>/dev/null | jq -e \
    '.[0].State.Running == true and ((.[0].State.Health // null) == null or .[0].State.Health.Status == "healthy")' \
    >/dev/null
}

wait_catalog_ready_until() {
  local deadline=$1
  while ((SECONDS < deadline)); do
    if container_ready "$catalog_container"; then
      return 0
    fi
    sleep 1
  done
  return 1
}

container_ready "$catalog_container" || die "catalog service is not healthy before the probe"
curl --max-time 10 --silent --show-error --fail "$single_url/status" >/dev/null || die \
  "single API is not healthy: $single_url/status"

http_body_file=$(mktemp)
auth_header_file=$(mktemp)
catalog_stopped_by_us=false

restore_catalog_best_effort() {
  "${compose[@]}" start "$catalog_service" >/dev/null 2>&1 || return 1
  wait_catalog_ready_until $((SECONDS + 60))
}

now_epoch=$(date +%s)
service_token=$(printf '%s' "$jwt_secret" | JWT_EXPIRY="$((now_epoch + 3600))" python3 -c '
import base64, hashlib, hmac, json, os, sys
secret = sys.stdin.buffer.read()
def enc(value):
    return base64.urlsafe_b64encode(json.dumps(value, separators=(",", ":")).encode()).rstrip(b"=")
header = enc({"alg":"HS256","typ":"JWT"})
payload = enc({"role":"service_role","exp":int(os.environ["JWT_EXPIRY"])})
message = header + b"." + payload
signature = base64.urlsafe_b64encode(hmac.new(secret, message, hashlib.sha256).digest()).rstrip(b"=")
sys.stdout.buffer.write(message + b"." + signature)
')
printf 'Authorization: Bearer %s\n' "$service_token" >"$auth_header_file"
chmod 600 "$auth_header_file"

HTTP_STATUS=
HTTP_BODY=
http_request() {
  local method=$1 path=$2 expected=$3
  local -a arguments=(
    --connect-timeout 5 --max-time 30 --silent --show-error
    --output "$http_body_file" --write-out '%{http_code}'
    --request "$method" --header @"$auth_header_file"
  )
  if (($# >= 4)); then
    arguments+=(--header 'Content-Type: application/json' --data "$4")
  fi
  if ! HTTP_STATUS=$(curl "${arguments[@]}" "$single_url$path"); then
    die "$method $path failed at the transport layer"
  fi
  HTTP_BODY=$(<"$http_body_file")
  [[ "$HTTP_STATUS" == "$expected" ]] || die \
    "$method $path returned HTTP $HTTP_STATUS, expected $expected; body=$HTTP_BODY"
}

db_query() {
  local query_seconds=10 remaining
  if [[ "${failure_phase:-}" == recovery-convergence ]]; then
    assert_recovery_budget
    remaining=$((recovery_deadline - SECONDS))
    ((remaining >= query_seconds)) || query_seconds=$remaining
    ((query_seconds > 0)) || die "Iceberg cleanup recovery deadline exhausted before SQL query"
  fi
  # Bound both the client and the server query. Killing a docker exec client
  # alone need not terminate the psql process inside the container.
  timeout --signal=TERM --kill-after=1s "${query_seconds}s" \
    "${compose[@]}" exec -T -e "PGCONNECT_TIMEOUT=$query_seconds" \
    -e "PGOPTIONS=-c statement_timeout=${query_seconds}000 -c lock_timeout=${query_seconds}000" \
    "$postgres_service" \
    psql -X --set ON_ERROR_STOP=1 --username "$postgres_user" --dbname "$postgres_database" \
    --no-align --tuples-only --quiet "$@"
}

assert_recovery_budget() {
  [[ "${recovery_deadline:-}" =~ ^[0-9]+$ ]] && ((SECONDS < recovery_deadline)) || \
    die "Iceberg cleanup did not converge inside the ${recovery_timeout_seconds}s recovery window"
}

resource_snapshot() {
  db_query --set "catalog_id=$catalog_uuid" <<'SQL'
with resource_document as (
  select jsonb_build_object(
    'namespaces', coalesce((
      select jsonb_agg(to_jsonb(n) order by n.id)
      from storage.iceberg_namespaces n where n.catalog_id=:'catalog_id'::uuid
    ), '[]'::jsonb),
    'tables', coalesce((
      select jsonb_agg(to_jsonb(t) order by t.id)
      from storage.iceberg_tables t where t.catalog_id=:'catalog_id'::uuid
    ), '[]'::jsonb),
    'reservations', coalesce((
      select jsonb_agg(to_jsonb(r) order by r.id)
      from public.shard_reservation r
      where r.kind='iceberg-table'
        and r.resource_id like 'iceberg-table::' || :'catalog_id' || '::%'
    ), '[]'::jsonb),
    'usedSlots', coalesce((
      select jsonb_agg(to_jsonb(s) order by s.shard_id,s.slot_no)
      from public.shard_slots s
      where s.resource_id like 'iceberg-table::' || :'catalog_id' || '::%'
    ), '[]'::jsonb)
  ) as value
)
select jsonb_build_object(
  'catalogRows', (select count(*) from storage.buckets_analytics where id=:'catalog_id'::uuid),
  'catalogActive', (select count(*) from storage.buckets_analytics where id=:'catalog_id'::uuid and deleted_at is null),
  'catalogTombstones', (select count(*) from storage.buckets_analytics where id=:'catalog_id'::uuid and deleted_at is not null),
  'namespaces', (select count(*) from storage.iceberg_namespaces where catalog_id=:'catalog_id'::uuid),
  'tables', (select count(*) from storage.iceberg_tables where catalog_id=:'catalog_id'::uuid),
  'reservations', (
    select count(*) from public.shard_reservation
    where kind='iceberg-table'
      and resource_id like 'iceberg-table::' || :'catalog_id' || '::%'
  ),
  'usedSlots', (
    select count(*) from public.shard_slots
    where resource_id like 'iceberg-table::' || :'catalog_id' || '::%'
  ),
  'resourceFingerprint', (select md5(value::text) from resource_document),
  'resourceDocument', (select value from resource_document)
);
SQL
}

job_snapshot() {
  db_query --set "catalog_id=$catalog_uuid" --set "queue_name=$queue_name" <<'SQL'
with jobs as (
  select id,name,state::text,retry_limit,retry_count,retry_delay,retry_backoff,
         singleton_key,policy,created_on,start_after,started_on,completed_on,
         output is not null as output_present,'live'::text as source
  from pgboss_v10.job
  where name=:'queue_name' and singleton_key=:'catalog_id'
  union all
  select id,name,state::text,retry_limit,retry_count,retry_delay,retry_backoff,
         singleton_key,policy,created_on,start_after,started_on,completed_on,
         output is not null as output_present,'archive'::text as source
  from pgboss_v10.archive
  where name=:'queue_name' and singleton_key=:'catalog_id'
)
select coalesce((
  select jsonb_build_object(
    'id',id::text,'state',state,'source',source,
    'retryLimit',retry_limit,'retryCount',retry_count,
    'retryDelaySeconds',retry_delay,'retryBackoff',retry_backoff,
    'singletonKey',singleton_key,'policy',policy,
    'createdOn',created_on,'startAfter',start_after,
    'startedOn',started_on,'completedOn',completed_on,
    'outputPresent',output_present
  )
  from jobs order by created_on desc, id desc limit 1
), 'null'::jsonb);
SQL
}

assert_snapshot_shape() {
  local snapshot=$1 phase=$2
  jq -e . <<<"$snapshot" >/dev/null || die "$phase SQL snapshot is not JSON: $snapshot"
}

suffix=$(openssl rand -hex 6)
catalog_name="${catalog_prefix}${suffix}"
namespace_name="ns_${suffix}"
table_name="tbl_${suffix}"
[[ "$catalog_name" == "$catalog_prefix"* ]] || die "generated catalog escaped the guarded prefix"
(( ${#catalog_name} < 101 )) || die "generated catalog name is too long"

started_at=$(date -u +%Y-%m-%dT%H:%M:%S.%3NZ)
failure_phase=create-catalog
log "creating guarded catalog $catalog_name"
catalog_request=$(jq -cn --arg name "$catalog_name" '{name:$name}')
http_request POST /iceberg/bucket 200 "$catalog_request"
jq -e --arg name "$catalog_name" '.id == $name and .name == $name' <<<"$HTTP_BODY" >/dev/null || die \
  "catalog create response did not preserve the guarded name: $HTTP_BODY"

namespace_request=$(jq -cn --arg namespace "$namespace_name" \
  '{namespace:$namespace,properties:{acceptance:"iceberg-delete-reconcile"}}')
failure_phase=create-namespace
http_request POST "/iceberg/v1/$catalog_name/namespaces" 200 "$namespace_request"

table_request=$(jq -cn --arg name "$table_name" '{
  name:$name,
  properties:{acceptance:"iceberg-delete-reconcile"},
  schema:{type:"struct","schema-id":0,"identifier-field-ids":[],fields:[
    {id:1,name:"id",required:false,type:"long"}
  ]},
  spec:{"spec-id":0,fields:[]},
  "write-order":{"order-id":0,fields:[]},
  "stage-create":false
}')
failure_phase=create-table
http_request POST "/iceberg/v1/$catalog_name/namespaces/$namespace_name/tables" 200 "$table_request"
table_create_response=$HTTP_BODY
remote_table_uuid=$(jq -er '.metadata["table-uuid"] | select(type == "string" and length > 0)' \
  <<<"$table_create_response") || die "table create response has no metadata.table-uuid"
table_location=$(jq -er '.metadata.location | select(type == "string" and startswith("s3://"))' \
  <<<"$table_create_response") || die "table create response has no S3 metadata.location"

failure_phase=resolve-identity
identity=$(db_query --set "catalog_name=$catalog_name" --set "namespace_name=$namespace_name" \
  --set "tenant_id=$tenant_id" \
  --set "table_name=$table_name" <<'SQL'
select jsonb_build_object(
  'catalogUuid',c.id::text,
  'namespaceUuid',n.id::text,
  'remoteNamespace',coalesce(nullif(n.remote_name,''), :'tenant_id' || '_' || replace(n.id::text,'-','_')),
  'tableUuid',t.id::text,
  'remoteTableUuid',coalesce(t.remote_table_id,''),
  'tableLocation',t.location,
  'resourceId','iceberg-table::' || c.id::text || '::' || n.id::text || '/' || t.name
)
from storage.buckets_analytics c
join storage.iceberg_namespaces n on n.catalog_id=c.id
join storage.iceberg_tables t on t.catalog_id=c.id and t.namespace_id=n.id
where c.name=:'catalog_name' and c.deleted_at is null
  and n.name=:'namespace_name' and t.name=:'table_name';
SQL
)
jq -e . <<<"$identity" >/dev/null || die "cannot resolve created Iceberg UUIDs from SQL"
catalog_uuid=$(jq -er '.catalogUuid' <<<"$identity")
namespace_uuid=$(jq -er '.namespaceUuid' <<<"$identity")
table_uuid=$(jq -er '.tableUuid' <<<"$identity")
remote_namespace=$(jq -er '.remoteNamespace | select(length > 0)' <<<"$identity") || die \
  "SQL projection has no remote namespace"
resource_id=$(jq -er '.resourceId' <<<"$identity")
[[ "$(jq -r '.remoteTableUuid' <<<"$identity")" == "$remote_table_uuid" ]] || die \
  "SQL/API remote table UUID mismatch"
[[ "$(jq -r '.tableLocation' <<<"$identity")" == "$table_location" ]] || die \
  "SQL/API table location mismatch"

failure_phase=baseline
baseline=$(resource_snapshot)
current_resources=$baseline
baseline_sampled_at=$(date -u +%Y-%m-%dT%H:%M:%S.%3NZ)
current_resources_sampled_at=$baseline_sampled_at
assert_snapshot_shape "$baseline" baseline
jq -e -L "$script_dir" --arg catalogId "$catalog_uuid" --arg catalogName "$catalog_name" \
  --arg tenantId "$tenant_id" '
  include "iceberg-ownership";
  .catalogRows == 1 and .catalogActive == 1 and .catalogTombstones == 0 and
  .namespaces == 1 and .tables == 1 and .reservations == 1 and .usedSlots == 1 and
  (.resourceFingerprint | type == "string" and length == 32) and
  (.resourceDocument | valid_iceberg_ownership($catalogId;$catalogName;$tenantId))
' <<<"$baseline" >/dev/null || die "unexpected baseline resource shape: $baseline"
baseline_fingerprint=$(jq -er '.resourceFingerprint' <<<"$baseline")

log "stopping only Catalog service; embedded worker remains live"
failure_phase=stop-catalog
catalog_stopped_by_us=true
write_fault_marker
"${compose[@]}" stop "$catalog_service" >/dev/null
[[ "$(docker inspect --format '{{.State.Running}}' "$catalog_container")" == false ]] || die \
  "Catalog container is still running after compose stop"
[[ "$(service_container_id "$single_service")" == "$single_container" ]] || die \
  "single API/worker container changed during Catalog fault injection"
[[ "$(docker inspect --format '{{.State.Running}}' "$single_container")" == true ]] || die \
  "embedded worker stopped during Catalog fault injection"
[[ "$(docker inspect --format '{{.RestartCount}}' "$single_container")" == "$single_restart_count_before" ]] || die \
  "single API/worker restarted during Catalog fault injection"
catalog_stopped_at=$(date -u +%Y-%m-%dT%H:%M:%S.%3NZ)

log "issuing API DELETE while Catalog is unavailable"
failure_phase=delete-catalog
http_request DELETE "/iceberg/bucket/$catalog_name" 200
delete_status=$HTTP_STATUS
delete_body=$HTTP_BODY
jq -e '.message == "Successfully deleted"' <<<"$delete_body" >/dev/null || die \
  "unexpected catalog DELETE response: $delete_body"
delete_accepted_at=$(date -u +%Y-%m-%dT%H:%M:%S.%3NZ)

failure_phase=tombstoned
tombstoned=$(resource_snapshot)
current_resources=$tombstoned
tombstoned_sampled_at=$(date -u +%Y-%m-%dT%H:%M:%S.%3NZ)
current_resources_sampled_at=$tombstoned_sampled_at
assert_snapshot_shape "$tombstoned" tombstoned
jq -e -L "$script_dir" --argjson baseline "$baseline" --arg catalogId "$catalog_uuid" \
  --arg catalogName "$catalog_name" --arg tenantId "$tenant_id" '
  include "iceberg-ownership";
  .catalogRows == 1 and .catalogActive == 0 and .catalogTombstones == 1 and
  .namespaces == 1 and .tables == 1 and .reservations == 1 and .usedSlots == 1 and
  same_iceberg_ownership($baseline.resourceDocument;.resourceDocument;$catalogId;$catalogName;$tenantId)
' <<<"$tombstoned" >/dev/null || die \
  "DELETE did not atomically preserve local resources behind one tombstone: $tombstoned"

failure_phase=initial-job
initial_job=$(job_snapshot)
jq -e --arg catalog "$catalog_uuid" '
  . != null and .source == "live" and .singletonKey == $catalog and
  .retryLimit == 3 and .retryDelaySeconds == 5 and .retryBackoff == false and
  .policy == "exactly_once" and
  (.state == "created" or .state == "active" or .state == "retry")
' <<<"$initial_job" >/dev/null || die "unexpected durable delete job: $initial_job"

retry_observed=
last_job=$initial_job
failure_phase=wait-retry
for ((attempt=1; attempt<=retry_poll_attempts; attempt++)); do
  last_job=$(job_snapshot)
  if jq -e '.source == "live" and .state == "retry" and .outputPresent == true' \
    <<<"$last_job" >/dev/null; then
    retry_observed=$last_job
    break
  fi
  sleep "$retry_poll_interval"
done
[[ -n "$retry_observed" ]] || die \
  "did not observe Catalog-outage retry in ${retry_poll_attempts}x${retry_poll_interval}s; last job=$last_job"

failure_phase=retry-resources
retry_resources=$(resource_snapshot)
current_resources=$retry_resources
retry_resources_sampled_at=$(date -u +%Y-%m-%dT%H:%M:%S.%3NZ)
current_resources_sampled_at=$retry_resources_sampled_at
assert_snapshot_shape "$retry_resources" retry
jq -e -L "$script_dir" --argjson baseline "$baseline" --arg catalogId "$catalog_uuid" \
  --arg catalogName "$catalog_name" --arg tenantId "$tenant_id" '
  include "iceberg-ownership";
  .catalogRows == 1 and .catalogActive == 0 and .catalogTombstones == 1 and
  .namespaces == 1 and .tables == 1 and .reservations == 1 and .usedSlots == 1 and
  same_iceberg_ownership($baseline.resourceDocument;.resourceDocument;$catalogId;$catalogName;$tenantId)
' <<<"$retry_resources" >/dev/null || die \
  "retry released or mutated local ownership before remote cleanup: $retry_resources"
[[ "$(docker inspect --format '{{.RestartCount}}' "$single_container")" == "$single_restart_count_before" ]] || die \
  "single API/worker restarted before retry evidence was captured"

log "restarting Catalog and waiting at most ${recovery_timeout_seconds}s for durable cleanup"
failure_phase=recovery
recovery_started_at=$(date -u +%Y-%m-%dT%H:%M:%S.%3NZ)
recovery_deadline=$((SECONDS + recovery_timeout_seconds))
"${compose[@]}" start "$catalog_service" >/dev/null
wait_catalog_ready_until "$recovery_deadline" || die \
  "Catalog did not become healthy inside the ${recovery_timeout_seconds}s recovery window"
clear_fault_marker

final_resources=
final_job=
failure_phase=recovery-convergence
while ((SECONDS < recovery_deadline)); do
  final_resources=$(resource_snapshot)
  current_resources=$final_resources
  final_job=$(job_snapshot)
  recovered_sampled_at=$(date -u +%Y-%m-%dT%H:%M:%S.%3NZ)
  current_resources_sampled_at=$recovered_sampled_at
  assert_recovery_budget
  if jq -e '
      .catalogRows == 0 and .catalogActive == 0 and .catalogTombstones == 0 and
      .namespaces == 0 and .tables == 0 and .reservations == 0 and .usedSlots == 0
    ' <<<"$final_resources" >/dev/null && \
    jq -e '.source == "archive" and .state == "completed" and .completedOn != null' \
      <<<"$final_job" >/dev/null; then
    break
  fi
  sleep 1
done

assert_recovery_budget
assert_snapshot_shape "$final_resources" recovered
jq -e '
  .catalogRows == 0 and .catalogActive == 0 and .catalogTombstones == 0 and
  .namespaces == 0 and .tables == 0 and .reservations == 0 and .usedSlots == 0
' <<<"$final_resources" >/dev/null || die \
  "local Iceberg metadata/ownership did not reach zero inside 90s: $final_resources"
jq -e '.source == "archive" and .state == "completed" and .completedOn != null' \
  <<<"$final_job" >/dev/null || die \
  "delete job did not complete and archive inside 90s: $final_job"
[[ "$(service_container_id "$single_service")" == "$single_container" ]] || die \
  "single API/worker container changed during recovery"
[[ "$(docker inspect --format '{{.RestartCount}}' "$single_container")" == "$single_restart_count_before" ]] || die \
  "single API/worker restarted during recovery"
container_ready "$catalog_container" || die "Catalog is not healthy after cleanup recovery"

urlencode() { jq -nr --arg value "$1" '$value|@uri'; }
failure_phase=remote-catalog
remote_namespace_encoded=$(urlencode "$remote_namespace")
table_name_encoded=$(urlencode "$table_name")
remote_table_status=$(docker exec "$catalog_container" curl --max-time 10 --silent --output /dev/null \
  --write-out '%{http_code}' "http://127.0.0.1:8181/v1/namespaces/$remote_namespace_encoded/tables/$table_name_encoded")
remote_namespace_status=$(docker exec "$catalog_container" curl --max-time 10 --silent --output /dev/null \
  --write-out '%{http_code}' "http://127.0.0.1:8181/v1/namespaces/$remote_namespace_encoded")
[[ "$remote_table_status" == 404 ]] || die \
  "remote Catalog table still exists after completed cleanup (HTTP $remote_table_status)"
[[ "$remote_namespace_status" == 404 ]] || die \
  "remote Catalog namespace still exists after completed cleanup (HTTP $remote_namespace_status)"

failure_phase=warehouse
warehouse_path=${table_location#s3://}
warehouse_bucket=${warehouse_path%%/*}
warehouse_prefix=${warehouse_path#*/}
[[ "$warehouse_bucket" =~ ^[A-Za-z0-9.-]+$ && "$warehouse_prefix" =~ ^[A-Za-z0-9._/-]+$ ]] || die \
  "unsafe warehouse location returned by Catalog: $table_location"
warehouse_files=$(docker exec -e ACCEPTANCE_BUCKET="$warehouse_bucket" -e ACCEPTANCE_PREFIX="$warehouse_prefix" \
  "$minio_container" sh -ec '
    mc alias set acceptance http://127.0.0.1:9000 acceptance-minio acceptance-minio-secret >/dev/null
    find_output=$(mktemp)
    trap '\''rm -f "$find_output"'\'' EXIT
    # The table prefix is expected to be absent after purge, and mc find exits
    # non-zero when its target prefix does not exist. Enumerate the known
    # warehouse bucket instead and count only exact prefix members so absence
    # is represented as a successful zero rather than a CLI error.
    mc find "acceptance/$ACCEPTANCE_BUCKET" >"$find_output"
    count=0
    while IFS= read -r object; do
      case "$object" in
        "acceptance/$ACCEPTANCE_BUCKET/$ACCEPTANCE_PREFIX"|"acceptance/$ACCEPTANCE_BUCKET/$ACCEPTANCE_PREFIX/"*)
          count=$((count + 1))
          ;;
      esac
    done <"$find_output"
    printf "%s\n" "$count"
  ')
[[ "$warehouse_files" == 0 ]] || die \
  "Catalog purge left $warehouse_files object(s) under $table_location"
catalog_stopped_by_us=false

completed_at=$(date -u +%Y-%m-%dT%H:%M:%S.%3NZ)
failure_phase=final-report
jq -n \
  --arg status PASS \
  --arg scenario iceberg-delete-reconcile \
  --arg project "$compose_project" \
  --arg composeFile "$compose_file" \
  --arg singleURL "$single_url" \
  --arg singleService "$single_service" \
  --arg catalogService "$catalog_service" \
  --arg postgresService "$postgres_service" \
  --arg minioService "$minio_service" \
  --arg catalogName "$catalog_name" \
  --arg catalogUuid "$catalog_uuid" \
  --arg namespaceName "$namespace_name" \
  --arg namespaceUuid "$namespace_uuid" \
  --arg remoteNamespace "$remote_namespace" \
  --arg tableName "$table_name" \
  --arg tableUuid "$table_uuid" \
  --arg remoteTableUuid "$remote_table_uuid" \
  --arg tableLocation "$table_location" \
  --arg resourceId "$resource_id" \
  --arg tenantId "$tenant_id" \
  --arg sqlFingerprint "$baseline_fingerprint" \
  --arg startedAt "$started_at" \
  --arg catalogStoppedAt "$catalog_stopped_at" \
  --arg deleteAcceptedAt "$delete_accepted_at" \
  --arg recoveryStartedAt "$recovery_started_at" \
  --arg completedAt "$completed_at" \
  --arg baselineSampledAt "$baseline_sampled_at" --arg tombstonedSampledAt "$tombstoned_sampled_at" \
  --arg retryResourcesSampledAt "$retry_resources_sampled_at" \
  --arg currentResourcesSampledAt "$current_resources_sampled_at" --arg recoveredSampledAt "$recovered_sampled_at" \
  --argjson deleteHTTPStatus "$delete_status" \
  --argjson deleteResponse "$delete_body" \
  --argjson baseline "$baseline" \
  --argjson tombstoned "$tombstoned" \
  --argjson retryObserved "$retry_observed" \
  --argjson retryResources "$retry_resources" \
  --argjson recovered "$final_resources" \
  --argjson completedJob "$final_job" \
  --argjson singleRestartCount "$single_restart_count_before" \
  --argjson recoveryDeadlineSeconds "$recovery_timeout_seconds" \
  --argjson remoteTableHTTPStatus "$remote_table_status" \
  --argjson remoteNamespaceHTTPStatus "$remote_namespace_status" \
  --argjson warehouseFiles "$warehouse_files" \
  '{
    schemaVersion:2,scenario:$scenario,status:$status,
    safety:{project:$project,composeFile:$composeFile,singleURL:$singleURL,
      services:{single:$singleService,catalog:$catalogService,postgres:$postgresService,minio:$minioService},
      fault:"compose stop/start catalog service only",volumesRemoved:false,
      embeddedWorkerRestartCount:$singleRestartCount},
    identity:{tenantId:$tenantId,catalog:{name:$catalogName,uuid:$catalogUuid},
      namespace:{name:$namespaceName,uuid:$namespaceUuid,remoteName:$remoteNamespace},
      table:{name:$tableName,uuid:$tableUuid,remoteUuid:$remoteTableUuid,location:$tableLocation},
      resourceId:$resourceId,sqlFingerprint:$sqlFingerprint},
    ownershipComparison:{version:1,
      ignoredOperationalFields:["reservations.id","reservations.created_at",
        "reservations.lease_expires_at","tables.updated_at"],
      fullResourceDocumentsRetained:true},
    timeline:{startedAt:$startedAt,catalogStoppedAt:$catalogStoppedAt,
      deleteAcceptedAt:$deleteAcceptedAt,recoveryStartedAt:$recoveryStartedAt,completedAt:$completedAt,
      baselineSampledAt:$baselineSampledAt,tombstonedSampledAt:$tombstonedSampledAt,
      retryResourcesSampledAt:$retryResourcesSampledAt,
      currentResourcesSampledAt:$currentResourcesSampledAt,recoveredSampledAt:$recoveredSampledAt},
    assertions:{deleteDuringCatalogOutage:{httpStatus:$deleteHTTPStatus,response:$deleteResponse},
      baseline:$baseline,tombstoned:$tombstoned,retryObserved:$retryObserved,
      retryResources:$retryResources,recovered:$recovered,completedJob:$completedJob,
      remoteCatalog:{tableHTTPStatus:$remoteTableHTTPStatus,namespaceHTTPStatus:$remoteNamespaceHTTPStatus},
      warehouse:{remainingFiles:$warehouseFiles},
      recoveryDeadlineSeconds:$recoveryDeadlineSeconds}
  }' | jq -e -L "$script_dir" '
    include "iceberg-ownership";
    if valid_iceberg_lifecycle then .
    else error("invalid Iceberg lifecycle identity/timing evidence") end
  ' | tee "$output"
