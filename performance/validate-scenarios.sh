#!/usr/bin/env bash
set -Eeuo pipefail

script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
# The runtime-resolved sibling is included in the acceptance harness snapshot.
# shellcheck disable=SC1091
source "$script_dir/acceptance-lock.sh"

usage() {
  echo "Usage: performance/validate-scenarios.sh SCENARIO_DIR [full|smoke]" >&2
}

die() {
  printf 'validate-scenarios: FAIL: %s\n' "$*" >&2
  exit 1
}

if (($# < 1 || $# > 2)); then
  usage
  exit 2
fi

scenario_dir=$1
mode=${2:-full}
case "$mode" in
  full)
    vector_n=5000
    vector_dimension=128
    vector_queries=200
    slow_duration_seconds=30
    ;;
  smoke)
    vector_n=2000
    vector_dimension=32
    vector_queries=50
    slow_duration_seconds=15
    ;;
  *)
    usage
    exit 2
    ;;
esac

[[ -d "$scenario_dir" ]] || die "SCENARIO_DIR is not a directory: $scenario_dir"
scenario_dir=$(realpath -e -- "$scenario_dir")

validated=0

require_json() {
  local label=$1 file=$2 filter=$3
  [[ -s "$file" ]] || die "$label is missing or empty: $file"
  jq -cs 'if length == 1 then .[0] else error("expected exactly one JSON document") end' \
    "$file" 2>/dev/null | jq -e -L "$script_dir" "$filter" >/dev/null 2>&1 || \
    die "$label violates its scenario contract: $file"
  validated=$((validated + 1))
}

require_json tus-cross-pod "$scenario_dir/tus-cross-pod.json" '
  type == "object" and .scenario == "tus-cross-pod" and .status == "PASS" and
  (.bytes | type == "number" and . > 0) and
  (.sha256 | type == "string" and test("^[0-9a-f]{64}$")) and
  (.route.create == "api-a" and .route.firstPatch == "api-b" and
   .route.finalPatch == "api-a" and .route.download == "api-b") and
  ([.sameOffsetRace.apiAStatus,.sameOffsetRace.apiBStatus] | sort) == [204,409]
'

# `$cross` below is a jq binding inside a literal filter, not a shell variable.
# shellcheck disable=SC2016
require_json tenant-isolation "$scenario_dir/tenant-isolation.json" '
  type == "object" and .scenario == "tenant-isolation" and .status == "PASS" and
  .tenantA == "acceptance-00" and .tenantB == "acceptance-01" and
  .ownerReadHTTP == 200 and
  (.crossTenantReadHTTP as $cross | ([400,401,403,404] | index($cross)) != null) and
  (.sha256 | type == "string" and test("^[0-9a-f]{64}$"))
'

require_json s3-multipart "$scenario_dir/s3-multipart.json" '
  type == "object" and .schemaVersion == 2 and
  .scenario == "s3-multipart" and .status == "PASS" and
  .endpoint == "http://127.0.0.1:15104/s3" and
  .binding == {
    endpoint:"http://127.0.0.1:15104/s3",publishedAddress:"127.0.0.1:15104",
    publishedPort:15104,service:"single",containerPort:5000,
    containerID:.singleContainer.id
  } and
  (.singleContainer.id | type == "string" and test("^[0-9a-f]{64}$")) and
  (.singleContainer.name | type == "string" and length > 0) and
  (.singleContainer.imageID | type == "string" and startswith("sha256:")) and
  .singleContainer.project == "go-storage-acceptance" and
  .singleContainer.service == "single" and .singleContainer.status == "running" and
  .singleContainer.running == true and .singleContainer.paused == false and
  .singleContainer.dead == false and .singleContainer.oomKilled == false and
  (.singleContainer.health == null or .singleContainer.health == "healthy") and
  (.singleContainer.restartCount | type == "number" and floor == . and . >= 0) and
  .parts == 3 and .bytes == 15728640 and .abortedUploadResidual == 0 and
  (.sha256 | type == "string" and test("^[0-9a-f]{64}$"))
'

vector_filter=$(cat <<'JQ'
  type == "object" and .schema_version == 1 and .passed == true and
  .base_url == "http://127.0.0.1:15104" and
  .seed == 20261009 and .n == $n and .dimension == $dimension and
  .queries == $queries and .top_k == 10 and .threshold == 0.95 and
  .hnsw_plan_verified == true and (.hnsw_index | type == "string" and length > 0) and
  (.hnsw_index_scans_before | type == "number" and . >= 0 and floor == .) and
  (.hnsw_index_scans_after | type) == "number" and
  .hnsw_index_scans_after >= .hnsw_index_scans_before and
  (.hnsw_index_scans_after | floor) == .hnsw_index_scans_after and
  (.hnsw_index_scan_delta == (.hnsw_index_scans_after - .hnsw_index_scans_before)) and
  .hnsw_index_scan_delta >= .queries and
  .distances_checked == (.queries * .top_k) and
  .distance_order_verified == true and
  (.max_distance_abs_error | type == "number" and . >= 0 and . <= 0.005) and
  (.recall_at_10 | type == "number") and .recall_at_10 >= .threshold and .recall_at_10 <= 1 and
  .completeness == 1 and
  .per_query_recall_p5_threshold == 0.8 and
  (.per_query_recall_p5 | type == "number") and
  .per_query_recall_p5 >= .per_query_recall_p5_threshold and .per_query_recall_p5 <= 1 and
  .cleanup.delete_index == "deleted" and .cleanup.delete_bucket == "deleted" and
  ((.cleanup.errors // []) | length == 0) and ((.error // "") == "")
JQ
)
[[ -s "$scenario_dir/vector-recall.json" ]] || die \
  "vector-recall is missing or empty: $scenario_dir/vector-recall.json"
jq -e --argjson n "$vector_n" --argjson dimension "$vector_dimension" \
  --argjson queries "$vector_queries" "$vector_filter" \
  "$scenario_dir/vector-recall.json" >/dev/null 2>&1 || die \
  "vector-recall violates its $mode scenario contract: $scenario_dir/vector-recall.json"
validated=$((validated + 1))

validate_slow_consumer() {
  local file=$1 duration=$2
  [[ "$duration" == 15 || "$duration" == 30 ]] || die "invalid slow-consumer observation duration"
  require_json slow-consumer "$file" "
    include \"slow-consumer-evidence\";
    valid_slow_consumer($duration)
  "
}
validate_slow_consumer "$scenario_dir/slow-consumer.json" "$slow_duration_seconds"

require_json postgres-s3-faults "$scenario_dir/postgres-s3-faults.json" '
  type == "object" and .scenario == "postgres-s3-faults" and .status == "PASS" and
  (.events | type == "array" and length == 2) and
  ([.events[].dependency] | sort) == ["minio","postgres"] and
  all(.events[];
    .checksumVerified == true and
    .preFaultObjectChecksumVerified == true and
    .postRecoveryWriteVerified == true and
    (.recoveryMs | type == "number" and . >= 0) and
    (.startedAt | type == "string" and length > 0) and
    (.endedAt | type == "string" and length > 0) and
    ((.faultRequestHTTP | tostring | test("^2")) | not))
'

require_json iceberg-delete-reconcile "$scenario_dir/iceberg-delete-reconcile.json" '
  include "iceberg-ownership";
  def one_document:
    (.resourceDocument | map_values(length)) == {tables:1,namespaces:1,reservations:1,usedSlots:1};
  def one_owned:
    .tables == 1 and .usedSlots == 1 and .namespaces == 1 and .catalogRows == 1 and
    .reservations == 1 and .catalogActive == 0 and .catalogTombstones == 1 and one_document;
  def empty_resources:
    .tables == 0 and .usedSlots == 0 and .namespaces == 0 and .catalogRows == 0 and
    .reservations == 0 and .catalogActive == 0 and .catalogTombstones == 0 and
    .resourceDocument == {tables:[],namespaces:[],reservations:[],usedSlots:[]};
  type == "object" and .schemaVersion == 2 and
  .scenario == "iceberg-delete-reconcile" and .status == "PASS" and
  valid_iceberg_lifecycle and
  .ownershipComparison == {version:1,
    ignoredOperationalFields:["reservations.id","reservations.created_at",
      "reservations.lease_expires_at","tables.updated_at"],
    fullResourceDocumentsRetained:true} and
  .assertions.deleteDuringCatalogOutage.httpStatus == 200 and
  (.assertions.baseline.tables == 1 and .assertions.baseline.usedSlots == 1 and
   .assertions.baseline.namespaces == 1 and .assertions.baseline.catalogRows == 1 and
   .assertions.baseline.reservations == 1 and .assertions.baseline.catalogActive == 1 and
   .assertions.baseline.catalogTombstones == 0 and (.assertions.baseline | one_document)) and
  .identity.namespace.uuid == .assertions.baseline.resourceDocument.namespaces[0].id and
  .identity.namespace.name == .assertions.baseline.resourceDocument.namespaces[0].name and
  .identity.table.uuid == .assertions.baseline.resourceDocument.tables[0].id and
  .identity.table.name == .assertions.baseline.resourceDocument.tables[0].name and
  .identity.table.remoteUuid == .assertions.baseline.resourceDocument.tables[0].remote_table_id and
  .identity.table.location == .assertions.baseline.resourceDocument.tables[0].location and
  .identity.resourceId == .assertions.baseline.resourceDocument.reservations[0].resource_id and
  (.assertions.tombstoned | one_owned) and
  (.assertions.retryResources | one_owned) and
  same_iceberg_ownership(.assertions.baseline.resourceDocument;
    .assertions.tombstoned.resourceDocument;.identity.catalog.uuid;.identity.catalog.name;.identity.tenantId) and
  same_iceberg_ownership(.assertions.baseline.resourceDocument;
    .assertions.retryResources.resourceDocument;.identity.catalog.uuid;.identity.catalog.name;.identity.tenantId) and
  .assertions.retryObserved.state == "retry" and
  .assertions.retryObserved.source == "live" and
  .assertions.retryObserved.outputPresent == true and
  (.assertions.recovered | empty_resources) and
  .assertions.completedJob.state == "completed" and
  .assertions.completedJob.source == "archive" and
  .assertions.completedJob.completedOn != null and
  (.assertions.completedJob.retryCount | type == "number" and . >= 1) and
  .assertions.remoteCatalog.tableHTTPStatus == 404 and
  .assertions.remoteCatalog.namespaceHTTPStatus == 404 and
  .assertions.warehouse.remainingFiles == 0
'

((validated == 7)) || die "validated $validated scenarios, want exactly 7"
jq -n --arg status PASS --arg mode "$mode" --arg scenarioDir "$scenario_dir" \
  --arg validatedAt "$(date -u +%Y-%m-%dT%H:%M:%SZ)" --argjson validatedScenarios "$validated" \
  '{schemaVersion:1,status:$status,mode:$mode,scenarioDir:$scenarioDir,
    validatedAt:$validatedAt,validatedScenarios:$validatedScenarios}'
