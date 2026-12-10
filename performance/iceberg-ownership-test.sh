#!/usr/bin/env bash
set -Eeuo pipefail
[[ $# == 0 ]] || { echo 'Usage: bash performance/iceberg-ownership-test.sh' >&2; exit 2; }
script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)

# Exact resourceDocument from iceberg-reconcile-overlap.Fm0trh/result.json,
# baseline sampled 2026-10-13T05:45:39.787Z. Kept inline so a clean checkout
# can run these pure fixtures without private/generated artifacts or services.
read -r -d '' baseline <<'JSON' || true
{
  "tables":[{
    "id":"6c76c32f-de57-4709-96b4-e50db93961a0",
    "name":"tbl_8e0f8440f83d",
    "location":"s3://warehouse--table-s3/acceptance-single_44233a2d_4745_4622_8ef0_0599cdfbe70f/tbl_8e0f8440f83d",
    "shard_id":".","shard_key":".","catalog_id":"bd66043a-7686-4037-8a77-c04d3f6e4f5c",
    "created_at":"2026-10-13T05:45:39.190809+00:00","updated_at":"2026-10-13T05:45:39.190809+00:00",
    "bucket_name":"go-storage-acceptance-delete-8e0f8440f83d","namespace_id":"44233a2d-4745-4622-8ef0-0599cdfbe70f",
    "metadata_cache":{
      "refs":{},"schemas":[{"type":"struct","fields":[{"id":1,"name":"id","type":"long","required":false}],"schema-id":0}],
      "location":"s3://warehouse--table-s3/acceptance-single_44233a2d_4745_4622_8ef0_0599cdfbe70f/tbl_8e0f8440f83d",
      "snapshots":[],"properties":{"acceptance":"iceberg-delete-reconcile","write.parquet.compression-codec":"zstd"},
      "statistics":[],"table-uuid":"e143a73a-5a26-44fe-879a-d561361fe3f7","sort-orders":[{"fields":[],"order-id":0}],
      "metadata-log":[],"snapshot-log":[],"format-version":2,"last-column-id":1,"default-spec-id":0,
      "last-updated-ms":1791870339079,"partition-specs":[{"fields":[],"spec-id":0}],"current-schema-id":0,
      "last-partition-id":999,"current-snapshot-id":-1,"last-sequence-number":0,"partition-statistics":[],"default-sort-order-id":0
    },
    "remote_table_id":"e143a73a-5a26-44fe-879a-d561361fe3f7",
    "metadata_location":"s3://warehouse--table-s3/acceptance-single_44233a2d_4745_4622_8ef0_0599cdfbe70f/tbl_8e0f8440f83d/metadata/00000-a5726ee6-fcab-4441-a88e-4f36140873fe.metadata.json",
    "coordination_shard_id":1
  }],
  "usedSlots":[{"slot_no":0,"shard_id":1,"tenant_id":"acceptance-single","resource_id":"iceberg-table::bd66043a-7686-4037-8a77-c04d3f6e4f5c::44233a2d-4745-4622-8ef0-0599cdfbe70f/tbl_8e0f8440f83d"}],
  "namespaces":[{
    "id":"44233a2d-4745-4622-8ef0-0599cdfbe70f","name":"ns_8e0f8440f83d","metadata":{"acceptance":"iceberg-delete-reconcile"},
    "catalog_id":"bd66043a-7686-4037-8a77-c04d3f6e4f5c","created_at":"2026-10-13T05:45:38.945429+00:00",
    "updated_at":"2026-10-13T05:45:38.945429+00:00","bucket_name":"go-storage-acceptance-delete-8e0f8440f83d","remote_name":null
  }],
  "reservations":[{
    "id":"aaa7efe3-6289-41d5-9561-1b00dc6294f8","kind":"iceberg-table","status":"confirmed","slot_no":0,"shard_id":1,
    "tenant_id":"acceptance-single","created_at":"2026-10-13T05:45:38.965773+00:00",
    "resource_id":"iceberg-table::bd66043a-7686-4037-8a77-c04d3f6e4f5c::44233a2d-4745-4622-8ef0-0599cdfbe70f/tbl_8e0f8440f83d",
    "lease_expires_at":"2026-10-13T05:50:38.965773+00:00"
  }]
}
JSON
catalog_id=bd66043a-7686-4037-8a77-c04d3f6e4f5c
catalog_name=go-storage-acceptance-delete-8e0f8440f83d
tenant_id=acceptance-single
case_count=0
negative_count=0
pass() { case_count=$((case_count + 1)); printf 'PASS: %s\n' "$1"; }
fail() { printf 'FAIL: %s\n' "$1" >&2; exit 1; }
jq_module() {
  jq -L "$script_dir" -n --arg catalogId "$catalog_id" --arg catalogName "$catalog_name" \
    --arg tenantId "$tenant_id" --argjson baseline "$baseline" "$@"
}
jq_module -e 'include "iceberg-ownership";
  ($baseline|valid_iceberg_ownership($catalogId;$catalogName;$tenantId)) == true and
  same_iceberg_ownership($baseline;$baseline;$catalogId;$catalogName;$tenantId) == true
' >/dev/null || fail 'real baseline rejected'
pass 'real resource snapshot validates and compares to itself'

# Exact four changed values in the corresponding real tombstoned snapshot.
after=$(jq -c '
  .reservations[0].id="ec7264cc-fdf4-4030-8fb4-2df756a28296" |
  .reservations[0].created_at="2026-10-13T05:46:21.27419+00:00" |
  .reservations[0].lease_expires_at="2026-10-13T05:51:21.27419+00:00" |
  .tables[0].updated_at="2026-10-13T05:46:21.27419+00:00"
' <<<"$baseline")
jq_module -e --argjson after "$after" 'include "iceberg-ownership";
  $baseline != $after and same_iceberg_ownership($baseline;$after;$catalogId;$catalogName;$tenantId) == true and
  ($baseline|normalized_iceberg_ownership($catalogId;$catalogName;$tenantId)) ==
    ($baseline|.tables|=map(del(.updated_at))|.reservations|=map(del(.id,.created_at,.lease_expires_at)))
' >/dev/null || fail 'real overlap failed normalization or discarded additional fields'
pass 'real four-field reconciliation change accepted; no additional fields discarded'

for mutation in \
  '.reservations[0].id="ec7264cc-fdf4-4030-8fb4-2df756a28296"' \
  '.reservations[0].created_at="2026-10-13T05:46:21.27419+00:00"' \
  '.reservations[0].lease_expires_at="2026-10-13T05:51:21.27419+00:00"' \
  '.tables[0].updated_at="2026-10-13T05:46:21.27419+00:00"'; do
  candidate=$(jq -c "$mutation" <<<"$baseline")
  jq_module -e --argjson current "$candidate" 'include "iceberg-ownership";
    same_iceberg_ownership($baseline;$current;$catalogId;$catalogName;$tenantId) == true
  ' >/dev/null || fail 'individual allowed operational field change was rejected'
done
pass 'each of the four allowed operational field changes independently validates'

check_rejected() {
  local label=$1 mutation=$2 expected_valid=${3:-false} candidate
  candidate=$(jq -c "$mutation" <<<"$baseline") || fail "$label fixture mutation failed"
  jq_module -e --argjson current "$candidate" --argjson expectedValid "$expected_valid" '
    include "iceberg-ownership";
    [($current|valid_iceberg_ownership($catalogId;$catalogName;$tenantId)),
     same_iceberg_ownership($baseline;$current;$catalogId;$catalogName;$tenantId),
     same_iceberg_ownership($current;$baseline;$catalogId;$catalogName;$tenantId)] == [$expectedValid,false,false] and
    (if $expectedValid then true else
       (try ($current|normalized_iceberg_ownership($catalogId;$catalogName;$tenantId)) catch null) == null
     end)
  ' >/dev/null || fail "$label unexpectedly accepted or non-boolean result"
  negative_count=$((negative_count + 1))
  pass "$label"
}

check_rejected null-document 'null'
check_rejected missing-document '{}'
check_rejected empty-arrays '.[]=[]'
check_rejected missing-array 'del(.reservations)'
check_rejected wrong-array-type '.tables={}'
check_rejected empty-namespaces '.namespaces=[]'
check_rejected empty-tables '.tables=[]'
check_rejected empty-reservations '.reservations=[]'
check_rejected empty-slots '.usedSlots=[]'
check_rejected unknown-document-field '.unexpected=true'
check_rejected unknown-namespace-field '.namespaces[0].unexpected=true'
check_rejected unknown-table-field '.tables[0].unexpected=true'
check_rejected unknown-reservation-field '.reservations[0].unexpected=true'
check_rejected unknown-slot-field '.usedSlots[0].unexpected=true'
check_rejected missing-namespace-identity 'del(.namespaces[0].id)'
check_rejected missing-ignored-table-time 'del(.tables[0].updated_at)'
check_rejected missing-ignored-reservation-id 'del(.reservations[0].id)'
check_rejected missing-ignored-reservation-created 'del(.reservations[0].created_at)'
check_rejected missing-ignored-reservation-lease 'del(.reservations[0].lease_expires_at)'
check_rejected invalid-ignored-reservation-id '.reservations[0].id="not-a-uuid"'
check_rejected null-ignored-reservation-id '.reservations[0].id=null'
check_rejected number-ignored-reservation-id '.reservations[0].id=42'
check_rejected invalid-ignored-table-time '.tables[0].updated_at="invalid"'
check_rejected invalid-ignored-created-time '.reservations[0].created_at="invalid"'
check_rejected invalid-ignored-lease-time '.reservations[0].lease_expires_at="invalid"'
check_rejected invalid-calendar-date '.tables[0].updated_at="2026-02-30T05:45:39Z"'
check_rejected invalid-ignored-created-calendar '.reservations[0].created_at="2026-02-30T05:45:39Z"'
check_rejected invalid-ignored-lease-calendar '.reservations[0].lease_expires_at="2026-13-13T05:50:38Z"'
check_rejected null-ignored-table-time '.tables[0].updated_at=null'
check_rejected invalid-time-type '.tables[0].updated_at=42'
check_rejected backwards-table-time '.tables[0].updated_at="2020-01-01T00:00:00Z"'
check_rejected backwards-reservation-lease '.reservations[0].lease_expires_at=.reservations[0].created_at'
check_rejected pending-reservation '.reservations[0].status="pending"'
check_rejected cancelled-reservation '.reservations[0].status="cancelled"'
check_rejected wrong-reservation-kind '.reservations[0].kind="vector-index"'
check_rejected wrong-reservation-tenant '.reservations[0].tenant_id="foreign"'
check_rejected matching-foreign-tenants '.reservations[0].tenant_id="foreign"|.usedSlots[0].tenant_id="foreign"'
check_rejected wrong-slot-tenant '.usedSlots[0].tenant_id="foreign"'
check_rejected wrong-table-catalog '.tables[0].catalog_id="aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"'
check_rejected wrong-namespace-catalog '.namespaces[0].catalog_id="aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"'
check_rejected wrong-bucket '.tables[0].bucket_name="foreign"'
check_rejected orphan-table-namespace '.tables[0].namespace_id="aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"'
check_rejected wrong-resource-name '.reservations[0].resource_id+="other"'
check_rejected matching-but-wrong-resource-ids '.reservations[0].resource_id+="other"|.usedSlots[0].resource_id=.reservations[0].resource_id'
check_rejected wrong-table-shard '.tables[0].coordination_shard_id=2'
check_rejected wrong-reservation-shard '.reservations[0].shard_id=2'
check_rejected wrong-slot-shard '.usedSlots[0].shard_id=2'
check_rejected wrong-remote-shard '.tables[0].shard_id="other"'
check_rejected wrong-reservation-slot '.reservations[0].slot_no=1'
check_rejected wrong-used-slot '.usedSlots[0].slot_no=1'
check_rejected negative-slot '.reservations[0].slot_no=-1'
check_rejected fractional-shard '.tables[0].coordination_shard_id=1.5'
check_rejected string-shard '.tables[0].coordination_shard_id="1"'
check_rejected duplicate-namespace '.namespaces += .namespaces'
check_rejected duplicate-table '.tables += .tables'
check_rejected duplicate-reservation '.reservations += .reservations'
check_rejected duplicate-slot '.usedSlots += .usedSlots'
check_rejected remote-table-uuid-mismatch '.tables[0].remote_table_id="aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"'
check_rejected metadata-location-mismatch '.tables[0].metadata_cache.location="s3://other/path"'
check_rejected metadata-location-outside-table '.tables[0].metadata_location="s3://other/metadata/file"'
check_rejected missing-metadata 'del(.tables[0].metadata_cache)'
check_rejected wrong-metadata-type '.tables[0].metadata_cache=[]'
check_rejected missing-remote-name 'del(.namespaces[0].remote_name)'

# Structurally valid replacements and modifications must still fail equality.
check_rejected same-count-table-replacement '.tables[0].id="aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"' true
check_rejected coordinated-shard-reassignment '.tables[0].coordination_shard_id=2|.reservations[0].shard_id=2|.usedSlots[0].shard_id=2' true
check_rejected coordinated-slot-reassignment '.reservations[0].slot_no=1|.usedSlots[0].slot_no=1' true
check_rejected namespace-updated-at-is-not-ignored '.namespaces[0].updated_at="2026-10-13T05:46:21.27419+00:00"' true
check_rejected table-created-at-is-not-ignored '.tables[0].created_at="2026-10-13T05:45:38.190809+00:00"' true
check_rejected metadata-content-is-not-ignored '.tables[0].metadata_cache.properties.acceptance="changed"' true
check_rejected opaque-metadata-extension-is-not-ignored '.tables[0].metadata_cache.unknown_extension={"new":"content"}' true
check_rejected namespace-content-is-not-ignored '.namespaces[0].metadata.acceptance="changed"' true
check_rejected same-count-remote-table-replacement '.tables[0].remote_table_id="aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"|.tables[0].metadata_cache["table-uuid"]=.tables[0].remote_table_id' true

jq_module -e 'include "iceberg-ownership";
  [($baseline|valid_iceberg_ownership("wrong";$catalogName;$tenantId)),
   ($baseline|valid_iceberg_ownership($catalogId;"wrong";$tenantId)),
   ($baseline|valid_iceberg_ownership($catalogId;$catalogName;"wrong"))] == [false,false,false]
' >/dev/null || fail 'expected identity was not independently enforced'
pass 'caller-provided catalog and tenant identity are independently enforced'
printf 'PASS: %s cases (%s negative mutations); no locks, Docker, HTTP or database calls\n' "$case_count" "$negative_count"
