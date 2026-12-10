#!/usr/bin/env bash
set -Eeuo pipefail
script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
evidence_dir=$script_dir
[[ -s "$script_dir/iceberg-ownership.jq" ]] || {
  printf 'iceberg-validator-test: ownership module is missing\n' >&2
  exit 1
}
fixture_root=$(mktemp -d "${TMPDIR:-/tmp}/iceberg-validator-test.XXXXXX")
trap 'rm -rf -- "$fixture_root"' EXIT
scenario_dir=$fixture_root
fixture=$fixture_root/iceberg-delete-reconcile.json
pristine=$fixture_root/pristine.json

# Extract only real function definitions and the Iceberg require_json call.
# Never source a complete validator: its top-level code handles real runs.
formal_source=$(awk '
  /^jq_single_artifact\(\)/ || /^require_json\(\)/ || /^validate_iceberg\(\)/ {copy=1}
  copy {print}
  copy && /^}/ {copy=0}
' "$script_dir/validate-run.sh")
scenario_source=$(awk '
  /^jq_single_artifact\(\)/ || /^require_json\(\)/ {copy=1}
  copy {print}
  copy && /^}/ {copy=0}
' "$script_dir/validate-scenarios.sh")
scenario_iceberg=$(awk '
  /^require_json iceberg-delete-reconcile / {copy=1}
  copy {print}
  copy && /^\047$/ {exit}
' "$script_dir/validate-scenarios.sh")
[[ "$formal_source" == *'validate_iceberg()'* &&
   "$scenario_source" == *'require_json()'* &&
   "$scenario_iceberg" == *'same_iceberg_ownership('* ]] || {
  printf 'iceberg-validator-test: source extraction failed\n' >&2
  exit 1
}

run_formal() (
  validated_files=0
  fail() { printf '%s\n' "$*" >&2; return 1; }
  source <(printf '%s\n' "$formal_source")
  validate_iceberg fixture "$fixture"
)
run_scenarios() (
  validated=0
  die() { printf '%s\n' "$*" >&2; exit 1; }
  source <(printf '%s\n' "$scenario_source")
  source <(printf '%s\n' "$scenario_iceberg")
)

# Self-contained current-schema fixture; no saved run/artifact is a dependency.
jq -n '
  "11111111-1111-4111-8111-111111111111" as $catalog |
  "22222222-2222-4222-8222-222222222222" as $namespace |
  "33333333-3333-4333-8333-333333333333" as $table |
  "44444444-4444-4444-8444-444444444444" as $remote |
  "go-storage-acceptance-delete-fixture" as $name |
  "acceptance-single" as $tenant |
  "acceptance-single_22222222_2222_4222_8222_222222222222" as $remoteNamespace |
  "s3://fixture-warehouse/namespace/table" as $location |
  ("iceberg-table::"+$catalog+"::"+$namespace+"/fixture_table") as $resource |
  "2026-10-13T05:00:00Z" as $created |
  {namespaces:[{id:$namespace,catalog_id:$catalog,bucket_name:$name,name:"fixture_namespace",
      metadata:{fixture:true},remote_name:$remoteNamespace,created_at:$created,updated_at:$created}],
   tables:[{id:$table,namespace_id:$namespace,catalog_id:$catalog,bucket_name:$name,
      name:"fixture_table",location:$location,remote_table_id:$remote,shard_key:".",shard_id:".",
      coordination_shard_id:1,metadata_cache:{"table-uuid":$remote,location:$location},
      metadata_location:($location+"/metadata/00000.json"),created_at:$created,updated_at:$created}],
   reservations:[{id:"55555555-5555-4555-8555-555555555555",kind:"iceberg-table",
      tenant_id:$tenant,resource_id:$resource,shard_id:1,slot_no:0,status:"confirmed",
      lease_expires_at:"2026-10-13T05:05:00Z",created_at:$created}],
   usedSlots:[{shard_id:1,slot_no:0,tenant_id:$tenant,resource_id:$resource}]} as $document |
  {tables:1,usedSlots:1,namespaces:1,catalogRows:1,reservations:1,
   catalogActive:1,catalogTombstones:0,resourceDocument:$document} as $baseline |
  ($baseline|.catalogActive=0|.catalogTombstones=1) as $retained |
  {schemaVersion:2,scenario:"iceberg-delete-reconcile",status:"PASS",
   ownershipComparison:{version:1,ignoredOperationalFields:["reservations.id",
     "reservations.created_at","reservations.lease_expires_at","tables.updated_at"],
     fullResourceDocumentsRetained:true},
   identity:{tenantId:$tenant,catalog:{uuid:$catalog,name:$name},
     namespace:{uuid:$namespace,name:"fixture_namespace",remoteName:$remoteNamespace},
     table:{uuid:$table,name:"fixture_table",remoteUuid:$remote,location:$location},resourceId:$resource},
   timeline:{startedAt:"2026-10-13T05:00:00.000Z",baselineSampledAt:"2026-10-13T05:00:01.000Z",
     catalogStoppedAt:"2026-10-13T05:00:02.000Z",deleteAcceptedAt:"2026-10-13T05:00:03.000Z",
     tombstonedSampledAt:"2026-10-13T05:00:04.000Z",retryResourcesSampledAt:"2026-10-13T05:00:05.000Z",
     recoveryStartedAt:"2026-10-13T05:00:06.000Z",currentResourcesSampledAt:"2026-10-13T05:00:10.000Z",
     recoveredSampledAt:"2026-10-13T05:00:10.000Z",completedAt:"2026-10-13T05:00:11.000Z"},
   assertions:{baseline:$baseline,tombstoned:$retained,retryResources:$retained,
     deleteDuringCatalogOutage:{httpStatus:200},
     retryObserved:{id:"bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb",state:"retry",source:"live",outputPresent:true,
       policy:"exactly_once",singletonKey:$catalog,retryLimit:3,retryCount:0,retryDelaySeconds:5,retryBackoff:false,
       createdOn:"2026-10-13T05:00:02.500+00:00",startedOn:"2026-10-13T05:00:02.600+00:00",
       startAfter:"2026-10-13T05:00:07.700+00:00",completedOn:null},
     recovered:{tables:0,usedSlots:0,namespaces:0,catalogRows:0,reservations:0,
       catalogActive:0,catalogTombstones:0,
       resourceDocument:{namespaces:[],tables:[],reservations:[],usedSlots:[]}},
     completedJob:{id:"bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb",state:"completed",source:"archive",outputPresent:true,
       policy:"exactly_once",singletonKey:$catalog,retryLimit:3,retryCount:1,retryDelaySeconds:5,retryBackoff:false,
       createdOn:"2026-10-13T05:00:02.500+00:00",startedOn:"2026-10-13T05:00:08.000+00:00",
       startAfter:"2026-10-13T05:00:07.700+00:00",completedOn:"2026-10-13T05:00:09.000+00:00"},
     remoteCatalog:{tableHTTPStatus:404,namespaceHTTPStatus:404},warehouse:{remainingFiles:0},
     recoveryDeadlineSeconds:90}}
' >"$pristine"

cases=0
checks=0
failures=0
check_fixture() {
  local label=$1 expected=$2 validator actual
  cases=$((cases+1))
  for validator in formal scenarios; do
    if "run_$validator" >"$fixture_root/$validator.log" 2>&1; then actual=PASS; else actual=FAIL; fi
    checks=$((checks+1))
    if [[ "$actual" != "$expected" ]]; then
      printf 'iceberg-validator-test: %s %s expected=%s actual=%s\n' "$validator" "$label" "$expected" "$actual" >&2
      sed -n '1,4p' "$fixture_root/$validator.log" >&2
      failures=$((failures+1))
    fi
  done
}
mutation() {
  local label=$1 expected=$2 filter=$3
  jq "$filter" "$pristine" >"$fixture"
  check_fixture "$label" "$expected"
}

mutation pristine PASS '.'
for operational_change in \
  '.reservations[0].id="66666666-6666-4666-8666-666666666666"' \
  '.reservations[0].created_at="2026-10-13T05:00:01Z"' \
  '.reservations[0].lease_expires_at="2026-10-13T05:06:00Z"' \
  '.tables[0].updated_at="2026-10-13T05:00:01Z"'; do
  mutation "operational:$operational_change" PASS \
    ".assertions.tombstoned.resourceDocument |= ($operational_change) | .assertions.retryResources.resourceDocument |= ($operational_change)"
done
mutation all-four-operational-fields PASS '
  (.assertions.tombstoned.resourceDocument,.assertions.retryResources.resourceDocument) |=
    (.reservations[0].id="66666666-6666-4666-8666-666666666666" |
     .reservations[0].created_at="2026-10-13T05:00:01Z" |
     .reservations[0].lease_expires_at="2026-10-13T05:06:00Z" |
     .tables[0].updated_at="2026-10-13T05:00:01Z")'

for stage in tombstoned retryResources; do
  for changed_resource in \
    '.tables[0].id="66666666-6666-4666-8666-666666666666"' \
    '.tables[0].remote_table_id="66666666-6666-4666-8666-666666666666" | .tables[0].metadata_cache["table-uuid"]="66666666-6666-4666-8666-666666666666"' \
    '.namespaces[0].name="different_namespace"' \
    '.tables[0].metadata_location += ".replaced"' \
    '.tables[0].coordination_shard_id=2 | .reservations[0].shard_id=2 | .usedSlots[0].shard_id=2' \
    '.reservations[0].slot_no=1 | .usedSlots[0].slot_no=1' \
    '.reservations[0].tenant_id="wrong-tenant" | .usedSlots[0].tenant_id="wrong-tenant"' \
    '.reservations[0].status="pending"' \
    '.reservations[0].id="not-a-uuid"' \
    '.reservations[0].lease_expires_at="2026-10-13T04:59:00Z"'; do
    mutation "$stage:$changed_resource" FAIL ".assertions.$stage.resourceDocument |= ($changed_resource)"
  done
done
for stage in baseline tombstoned retryResources; do
  mutation "missing-document:$stage" FAIL "del(.assertions.$stage.resourceDocument)"
  mutation "null-document:$stage" FAIL ".assertions.$stage.resourceDocument=null"
  for array in namespaces tables reservations usedSlots; do
    mutation "empty-$array:$stage" FAIL ".assertions.$stage.resourceDocument.$array=[]"
    mutation "duplicate-$array:$stage" FAIL ".assertions.$stage.resourceDocument.$array += .assertions.$stage.resourceDocument.$array"
  done
done
for identity_field in tenantId catalog.uuid catalog.name namespace.uuid namespace.name table.uuid table.name table.remoteUuid table.location resourceId; do
  mutation "missing-identity:$identity_field" FAIL "del(.identity.$identity_field)"
  mutation "wrong-identity:$identity_field" FAIL ".identity.$identity_field=\"wrong-identity\""
done
for mutation_filter in \
  'del(.schemaVersion)' '.schemaVersion=1' '.schemaVersion="2"' \
  'del(.ownershipComparison)' '.ownershipComparison.version=2' \
  '.ownershipComparison.fullResourceDocumentsRetained=false' \
  '.ownershipComparison.ignoredOperationalFields += ["reservations.tenant_id"]' \
  '.ownershipComparison.extra="forged"' \
  'del(.assertions.recovered.resourceDocument)' \
  '.assertions.recovered.resourceDocument=null' \
  '.assertions.recovered.resourceDocument.extra=[]' \
  '.assertions.recovered.resourceDocument=.assertions.baseline.resourceDocument'; do
  mutation "$mutation_filter" FAIL "$mutation_filter"
done
for array in namespaces tables reservations usedSlots; do
  mutation "nonempty-recovered:$array" FAIL ".assertions.recovered.resourceDocument.$array=.assertions.baseline.resourceDocument.$array"
done

# Two distinct internally consistent resources must not hide behind count=1.
mutation two-resources-behind-single-count FAIL '
  def second_resource:
    . as $d |
    (.namespaces[0]|.id="77777777-7777-4777-8777-777777777777"|.name+="_second") as $n |
    (.tables[0]|.id="88888888-8888-4888-8888-888888888888"|.namespace_id=$n.id|
      .name+="_second"|.remote_table_id="99999999-9999-4999-8999-999999999999"|
      .location+="_second"|.metadata_cache["table-uuid"]=.remote_table_id|
      .metadata_cache.location=.location|.metadata_location=(.location+"/metadata/00000.json")) as $t |
    ("iceberg-table::"+$t.catalog_id+"::"+$t.namespace_id+"/"+$t.name) as $r |
    .namespaces+=[$n]|.tables+=[$t]|
    .reservations += [($d.reservations[0]|.id="aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"|.resource_id=$r|.slot_no=1)] |
    .usedSlots += [($d.usedSlots[0]|.resource_id=$r|.slot_no=1)];
  (.assertions.baseline.resourceDocument,.assertions.tombstoned.resourceDocument,
   .assertions.retryResources.resourceDocument) |= second_resource'

jq -s '.[]' "$pristine" "$pristine" >"$fixture"
check_fixture multiple-json-documents FAIL
jq -s '.[0],false,.[1]' "$pristine" "$pristine" >"$fixture"
check_fixture hidden-invalid-json-document FAIL
printf '{' >"$fixture"
check_fixture truncated-json FAIL
: >"$fixture"
check_fixture empty-artifact FAIL

# Keep all original 97 ownership/envelope cases above, then exercise the real
# lifecycle predicate with complete timestamps and the same retry job identity.
[[ "$cases" == 97 ]] || { printf 'original fixture count changed unexpectedly: %s\n' "$cases" >&2; exit 1; }
mutation derived-remote-namespace PASS '
  (.assertions.baseline.resourceDocument.namespaces[0].remote_name,
   .assertions.tombstoned.resourceDocument.namespaces[0].remote_name,
   .assertions.retryResources.resourceDocument.namespaces[0].remote_name)=null'
mutation explicit-remote-namespace PASS '
  .identity.namespace.remoteName="explicit_remote_namespace" |
  (.assertions.baseline.resourceDocument.namespaces[0].remote_name,
   .assertions.tombstoned.resourceDocument.namespaces[0].remote_name,
   .assertions.retryResources.resourceDocument.namespaces[0].remote_name)="explicit_remote_namespace"'
for mutation_filter in \
  'del(.identity.namespace.remoteName)' '.identity.namespace.remoteName=null' \
  '.identity.namespace.remoteName="different_remote_namespace"' \
  '(.assertions.baseline.resourceDocument.namespaces[0].remote_name,.assertions.tombstoned.resourceDocument.namespaces[0].remote_name,.assertions.retryResources.resourceDocument.namespaces[0].remote_name)=null | .identity.namespace.remoteName="wrong_derived_name"' \
  'del(.timeline)' '.timeline=[]' 'del(.assertions.recoveryDeadlineSeconds)' \
  '.assertions.recoveryDeadlineSeconds=91' '.assertions.recoveryDeadlineSeconds="90"' \
  '.timeline.recoveredSampledAt="2026-10-13T05:01:36.001Z" | .timeline.currentResourcesSampledAt=.timeline.recoveredSampledAt | .timeline.completedAt="2026-10-13T05:01:37.000Z"'; do
  mutation "$mutation_filter" FAIL "$mutation_filter"
done
mutation recovery-exactly-90-seconds PASS '
  .timeline.recoveredSampledAt="2026-10-13T05:01:36.000Z" |
  .timeline.currentResourcesSampledAt=.timeline.recoveredSampledAt |
  .timeline.completedAt="2026-10-13T05:01:36.000Z"'
mutation microsecond-job-before-rounded-sample-bound PASS '
  .assertions.completedJob.completedOn="2026-10-13T05:00:10.000999Z"'
mutation microsecond-job-after-rounded-sample-bound FAIL '
  .assertions.completedJob.completedOn="2026-10-13T05:00:10.001001Z"'
for timeline_field in startedAt baselineSampledAt catalogStoppedAt deleteAcceptedAt tombstonedSampledAt \
    retryResourcesSampledAt recoveryStartedAt currentResourcesSampledAt recoveredSampledAt completedAt; do
  mutation "missing-timeline:$timeline_field" FAIL "del(.timeline.$timeline_field)"
  mutation "invalid-timeline:$timeline_field" FAIL ".timeline.$timeline_field=\"not-a-timestamp\""
  if [[ "$timeline_field" != startedAt ]]; then
    mutation "reversed-timeline:$timeline_field" FAIL ".timeline.$timeline_field=\"2026-10-13T04:59:59.000Z\""
  fi
done
# startedAt earlier than other timestamps is valid, not a reversed ordering.
# Its invalid ordering is tested separately by moving it after baseline.
mutation reversed-start-after-baseline FAIL '.timeline.startedAt="2026-10-13T05:00:02.000Z"'
for mutation_filter in \
  '.timeline.startedAt="2026-02-30T05:00:00.000Z"' \
  '.timeline.startedAt="2026-10-13T05:00:00.0000001Z"' \
  '.timeline.startedAt="2026-10-13T05:00:00.000+01:00"' \
  '.timeline.currentResourcesSampledAt="2026-10-13T05:00:09.500Z"'; do
  mutation "$mutation_filter" FAIL "$mutation_filter"
done
for job in retryObserved completedJob; do
  for field in id state source outputPresent policy singletonKey retryLimit retryCount retryDelaySeconds retryBackoff createdOn startedOn startAfter completedOn; do
    mutation "missing-$job:$field" FAIL "del(.assertions.$job.$field)"
  done
  for changed_job in \
    '.id="invalid-uuid"' '.id="cccccccc-cccc-4ccc-8ccc-cccccccccccc"' \
    '.singletonKey="cccccccc-cccc-4ccc-8ccc-cccccccccccc"' '.policy="standard"' \
    '.retryLimit=2' '.retryDelaySeconds=4' '.retryBackoff=true' '.outputPresent=false' '.extra="forged"' \
    '.retryCount=-1' '.retryCount=0.5' '.retryCount=4' \
    '.createdOn="not-a-timestamp"' '.startedOn="not-a-timestamp"' '.startAfter="not-a-timestamp"'; do
    mutation "invalid-$job:$changed_job" FAIL ".assertions.$job |= ($changed_job)"
  done
done
for mutation_filter in \
  '.assertions.retryObserved.completedOn="2026-10-13T05:00:04.000Z"' \
  '.assertions.retryObserved.createdOn="2026-10-13T05:00:01.500Z" | .assertions.completedJob.createdOn=.assertions.retryObserved.createdOn' \
  '.assertions.retryObserved.startedOn="2026-10-13T05:00:02.000Z"' \
  '.assertions.retryObserved.startedOn="2026-10-13T05:00:05.500Z"' \
  '.assertions.retryObserved.startAfter="2026-10-13T05:00:02.000Z"' \
  '.assertions.completedJob.createdOn="2026-10-13T05:00:02.501Z"' \
  '.assertions.completedJob.startedOn="2026-10-13T05:00:07.000Z"' \
  '.assertions.completedJob.completedOn=null' \
  '.assertions.completedJob.completedOn="not-a-timestamp"' \
  '.assertions.completedJob.completedOn="2026-10-13T05:00:07.000Z"' \
  '.assertions.completedJob.completedOn="2026-10-13T05:00:10.500Z"' \
  '.assertions.completedJob.retryCount=0' \
  '.assertions.retryObserved.retryCount=1 | .assertions.completedJob.retryCount=1'; do
  mutation "$mutation_filter" FAIL "$mutation_filter"
done
if ((failures)); then
  printf 'iceberg-validator-test: FAIL (%d/%d checks, %d fixtures)\n' "$failures" "$checks" "$cases" >&2
  exit 1
fi
printf 'iceberg-validator-test: PASS (%d fixtures, %d actual-validator checks; no Docker/DB/lock/artifact dependency)\n' "$cases" "$checks"
