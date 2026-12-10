# Retained-resource evidence for the single-tenant Iceberg deletion probe.
# These are PostgreSQL UTC snapshots, not a general Iceberg metadata validator.
# Empty/deleted catalogs are deliberately rejected: final cleanup uses a
# separate zero-resource gate. Never normalize before validating both inputs.

def iceberg_ownership_keys($expected):
  type == "object" and (keys == ($expected | sort));

def iceberg_ownership_text:
  type == "string" and length > 0 and length <= 4096 and
  (test("[\\x00-\\x1f\\x7f]") | not);

def iceberg_ownership_uuid:
  type == "string" and
  test("^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$");

def iceberg_ownership_uint:
  type == "number" and . >= 0 and . <= 9007199254740991 and floor == .;

def iceberg_ownership_timestamp_parts:
  capture("^(?<base>[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2})(?<fraction>\\.[0-9]{1,6})?(?:Z|\\+00:00)$") //
  error("invalid Iceberg evidence timestamp");

def iceberg_ownership_timestamp:
  try (type == "string" and
    (iceberg_ownership_timestamp_parts as $parts |
     ($parts.base + "Z" | fromdateiso8601) as $epoch |
     ($epoch | strftime("%Y-%m-%dT%H:%M:%S")) == $parts.base)) catch false;

def iceberg_ownership_epoch:
  iceberg_ownership_timestamp_parts as $parts |
  ($parts.base + "Z" | fromdateiso8601) + ("0" + ($parts.fraction // "") | tonumber);

def iceberg_ownership_resource_id($catalogId):
  "iceberg-table::" + $catalogId + "::" + .namespace_id + "/" + .name;

def iceberg_ownership_namespace($catalogId; $catalogName):
  iceberg_ownership_keys(["id","catalog_id","bucket_name","name","metadata","remote_name","created_at","updated_at"]) and
  (.id | iceberg_ownership_uuid) and .catalog_id == $catalogId and .bucket_name == $catalogName and
  (.name | iceberg_ownership_text) and (.metadata | type == "object") and
  (.remote_name == null or (.remote_name | iceberg_ownership_text)) and
  (.created_at | iceberg_ownership_timestamp) and (.updated_at | iceberg_ownership_timestamp) and
  (.updated_at | iceberg_ownership_epoch) >= (.created_at | iceberg_ownership_epoch);

def iceberg_ownership_table($catalogId; $catalogName):
  iceberg_ownership_keys(["id","namespace_id","catalog_id","bucket_name","name","location",
    "remote_table_id","shard_key","shard_id","coordination_shard_id","metadata_cache",
    "metadata_location","created_at","updated_at"]) and
  (.id | iceberg_ownership_uuid) and (.namespace_id | iceberg_ownership_uuid) and
  .catalog_id == $catalogId and .bucket_name == $catalogName and
  (.name | iceberg_ownership_text) and (.name | test("[/]") | not) and
  (.location | iceberg_ownership_text and test("^s3://[^/]+/.+")) and
  (.remote_table_id | iceberg_ownership_uuid) and
  (.shard_key | iceberg_ownership_text) and .shard_id == .shard_key and
  (.coordination_shard_id | iceberg_ownership_uint and . > 0) and
  (.metadata_cache | type == "object") and
  .metadata_cache["table-uuid"] == .remote_table_id and .metadata_cache.location == .location and
  (.metadata_location | iceberg_ownership_text) and
  (. as $table | .metadata_location | startswith($table.location + "/metadata/")) and
  (.created_at | iceberg_ownership_timestamp) and (.updated_at | iceberg_ownership_timestamp) and
  (.updated_at | iceberg_ownership_epoch) >= (.created_at | iceberg_ownership_epoch);

def iceberg_ownership_reservation($tenantId):
  iceberg_ownership_keys(["id","kind","tenant_id","resource_id","shard_id","slot_no","status","lease_expires_at","created_at"]) and
  (.id | iceberg_ownership_uuid) and .kind == "iceberg-table" and .tenant_id == $tenantId and
  (.resource_id | iceberg_ownership_text) and
  (.shard_id | iceberg_ownership_uint and . > 0) and (.slot_no | iceberg_ownership_uint) and
  .status == "confirmed" and
  (.created_at | iceberg_ownership_timestamp) and (.lease_expires_at | iceberg_ownership_timestamp) and
  (.lease_expires_at | iceberg_ownership_epoch) > (.created_at | iceberg_ownership_epoch);

def iceberg_ownership_slot($tenantId):
  iceberg_ownership_keys(["shard_id","slot_no","tenant_id","resource_id"]) and
  (.shard_id | iceberg_ownership_uint and . > 0) and (.slot_no | iceberg_ownership_uint) and
  .tenant_id == $tenantId and (.resource_id | iceberg_ownership_text);

def valid_iceberg_ownership($catalogId; $catalogName; $tenantId):
  try (
    . as $document |
    ($catalogId | iceberg_ownership_uuid) and ($catalogName | iceberg_ownership_text) and
    ($tenantId | iceberg_ownership_text) and
    iceberg_ownership_keys(["namespaces","tables","reservations","usedSlots"]) and
    all(.[]; type == "array" and length > 0) and
    all(.namespaces[]; iceberg_ownership_namespace($catalogId; $catalogName)) and
    all(.tables[]; iceberg_ownership_table($catalogId; $catalogName)) and
    all(.reservations[]; iceberg_ownership_reservation($tenantId)) and
    all(.usedSlots[]; iceberg_ownership_slot($tenantId)) and
    ([.namespaces[].id] | length == (unique | length)) and
    ([.namespaces[].name] | length == (unique | length)) and
    ([.tables[].id] | length == (unique | length)) and
    ([.tables[].remote_table_id] | length == (unique | length)) and
    ([.tables[].location] | length == (unique | length)) and
    ([.tables[] | [.namespace_id,.name]] | length == (unique | length)) and
    ([.reservations[].id] | length == (unique | length)) and
    ([.reservations[].resource_id] | length == (unique | length)) and
    ([.reservations[] | [.shard_id,.slot_no]] | length == (unique | length)) and
    ([.usedSlots[].resource_id] | length == (unique | length)) and
    ([.usedSlots[] | [.shard_id,.slot_no]] | length == (unique | length)) and
    (.tables | length) == (.reservations | length) and
    (.tables | length) == (.usedSlots | length) and
    all(.namespaces[]; .id as $id | any($document.tables[]; .namespace_id == $id)) and
    all(.tables[];
      . as $table | iceberg_ownership_resource_id($catalogId) as $resource |
      ([$document.namespaces[] | select(.id == $table.namespace_id)] | length) == 1 and
      ([$document.reservations[] | select(.resource_id == $resource and
        .shard_id == $table.coordination_shard_id)] | length) == 1) and
    all(.reservations[];
      . as $reservation |
      ([$document.usedSlots[] | select(.resource_id == $reservation.resource_id and
        .tenant_id == $reservation.tenant_id and .shard_id == $reservation.shard_id and
        .slot_no == $reservation.slot_no)] | length) == 1)
  ) catch false;

def normalized_iceberg_ownership($catalogId; $catalogName; $tenantId):
  if valid_iceberg_ownership($catalogId; $catalogName; $tenantId) then
    .namespaces |= sort_by(.id) |
    .tables |= (map(del(.updated_at)) | sort_by(.id)) |
    .reservations |= (map(del(.id,.created_at,.lease_expires_at)) | sort_by(.resource_id)) |
    .usedSlots |= sort_by(.shard_id,.slot_no)
  else error("invalid Iceberg ownership evidence") end;

def same_iceberg_ownership($baseline; $current; $catalogId; $catalogName; $tenantId):
  try (
    ($baseline | normalized_iceberg_ownership($catalogId; $catalogName; $tenantId)) ==
    ($current | normalized_iceberg_ownership($catalogId; $catalogName; $tenantId))
  ) catch false;

# Job snapshots are selected from the same live/archive pg-boss job. A retry
# observation must not be paired with an unrelated successful cleanup job.
def iceberg_lifecycle_job($catalogId):
  iceberg_ownership_keys(["id","state","policy","source","createdOn","startedOn",
    "retryCount","retryLimit","startAfter","completedOn","retryBackoff",
    "singletonKey","outputPresent","retryDelaySeconds"]) and
  (.id | iceberg_ownership_uuid) and .singletonKey == $catalogId and
  .policy == "exactly_once" and .retryLimit == 3 and
  .retryDelaySeconds == 5 and .retryBackoff == false and .outputPresent == true and
  (.retryCount | iceberg_ownership_uint and . <= 3) and
  (.createdOn | iceberg_ownership_timestamp) and
  (.startedOn | iceberg_ownership_timestamp) and
  (.startAfter | iceberg_ownership_timestamp) and
  (.startedOn | iceberg_ownership_epoch) >= (.createdOn | iceberg_ownership_epoch);

# Shared by both offline validators and the probe's final PASS serialization.
# Timeline values are captured at millisecond precision. PostgreSQL values have
# microseconds, so only a DB timestamp's sampling upper bound allows 1ms of
# representation truncation; the 90-second recovery budget has no tolerance.
def valid_iceberg_lifecycle:
  try (
    . as $evidence |
    .assertions.retryObserved as $retry |
    .assertions.completedJob as $completed |
    .assertions.baseline.resourceDocument.namespaces[0] as $namespace |
    (.identity.catalog.uuid | iceberg_ownership_uuid) and
    (.identity.tenantId | iceberg_ownership_text) and
    (.timeline | iceberg_ownership_keys(["startedAt","baselineSampledAt","catalogStoppedAt",
      "deleteAcceptedAt","tombstonedSampledAt","retryResourcesSampledAt","recoveryStartedAt",
      "recoveredSampledAt","currentResourcesSampledAt","completedAt"]) and
      all(.[]; iceberg_ownership_timestamp)) and
    (.timeline | map_values(iceberg_ownership_epoch) as $time |
      $time.startedAt <= $time.baselineSampledAt and
      $time.baselineSampledAt <= $time.catalogStoppedAt and
      $time.catalogStoppedAt <= $time.deleteAcceptedAt and
      $time.deleteAcceptedAt <= $time.tombstonedSampledAt and
      $time.tombstonedSampledAt <= $time.retryResourcesSampledAt and
      $time.retryResourcesSampledAt <= $time.recoveryStartedAt and
      $time.recoveryStartedAt <= $time.recoveredSampledAt and
      $time.recoveredSampledAt <= $time.completedAt and
      $time.currentResourcesSampledAt == $time.recoveredSampledAt and
      $evidence.assertions.recoveryDeadlineSeconds == 90 and
      ($time.recoveredSampledAt - $time.recoveryStartedAt) <= 90 and
      ($retry | iceberg_lifecycle_job($evidence.identity.catalog.uuid)) and
      ($completed | iceberg_lifecycle_job($evidence.identity.catalog.uuid)) and
      $retry.state == "retry" and $retry.source == "live" and
      $retry.completedOn == null and $retry.retryCount < 3 and
      $completed.state == "completed" and $completed.source == "archive" and
      ($completed.completedOn | iceberg_ownership_timestamp) and
      $completed.retryCount >= 1 and $completed.retryCount > $retry.retryCount and
      $retry.id == $completed.id and $retry.createdOn == $completed.createdOn and
      ($retry.createdOn | iceberg_ownership_epoch) >= $time.catalogStoppedAt and
      ($retry.createdOn | iceberg_ownership_epoch) <= ($time.deleteAcceptedAt + 0.001) and
      ($retry.startedOn | iceberg_ownership_epoch) <= ($time.retryResourcesSampledAt + 0.001) and
      ($retry.startAfter | iceberg_ownership_epoch) >= (($retry.startedOn | iceberg_ownership_epoch) + 5) and
      ($completed.startAfter | iceberg_ownership_epoch) >= ($retry.startAfter | iceberg_ownership_epoch) and
      ($completed.startedOn | iceberg_ownership_epoch) >= ($completed.startAfter | iceberg_ownership_epoch) and
      ($completed.completedOn | iceberg_ownership_epoch) >= ($completed.startedOn | iceberg_ownership_epoch) and
      ($completed.completedOn | iceberg_ownership_epoch) >= $time.recoveryStartedAt and
      ($completed.completedOn | iceberg_ownership_epoch) <= ($time.recoveredSampledAt + 0.001)) and
    (.assertions.baseline.resourceDocument.namespaces | type == "array" and length == 1) and
    ($namespace | iceberg_ownership_namespace($evidence.identity.catalog.uuid; $evidence.identity.catalog.name)) and
    .identity.namespace.uuid == $namespace.id and
    (.identity.namespace.remoteName | iceberg_ownership_text) and
    .identity.namespace.remoteName ==
      (if $namespace.remote_name == null then
         .identity.tenantId + "_" + ($namespace.id | gsub("-"; "_"))
       else $namespace.remote_name end)
  ) catch false;
