#!/usr/bin/env bash
set -Eeuo pipefail
repo_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
script_dir=$repo_dir/performance
fixture_root=$(mktemp -d)
fixture_owner_pid=$BASHPID
watch_pid= writer_pid=
cleanup_fixture() {
  local rc=$? child
  # A child stopped at the observer boundary may still be a shell before exec;
  # only the owning test process may remove the shared fixture directory.
  [[ "$BASHPID" == "$fixture_owner_pid" ]] || return 0
  for child in "$watch_pid" "$writer_pid"; do
    [[ -n "$child" ]] || continue
    kill "$child" 2>/dev/null || true
    wait "$child" 2>/dev/null || true
  done
  rm -rf -- "$fixture_root"
  return "$rc"
}
trap cleanup_fixture EXIT
fault_marker=$fixture_root/marker.json
fault_observations_output=$fixture_root/observations.jsonl
: >"$fault_observations_output"
sampler_process_id=$$
dependency_probes='[]'
collection_errors='[]'
add_collection_error() {
  collection_errors=$(jq -cn --argjson previous "$collection_errors" --arg message "$1" \
    '$previous+[$message]')
}
# Source only actual pure context functions, never sampler startup, lock or Docker.
source <(awk '
  /^is_dependency_service\(\)/ || /^capture_probe_fault_boundary\(\)/ ||
  /^read_fault_marker_snapshot\(\)/ || /^append_fault_observation\(\)/ ||
  /^begin_dependency_probe\(\)/ || /^end_dependency_probe\(\)/ ||
  /^allow_dependency_outage\(\)/ || /^observe_fault_markers\(\)/ {copy=1}
  copy {print}
  copy && /^}/ {copy=0}
' "$script_dir/sample-resources.sh")
dependency_services=(postgres minio iceberg-rest)
write_marker() {
  jq -n --arg service "$1" --arg startedAt "$(date -u +%Y-%m-%dT%H:%M:%SZ)" --argjson pid "$$" \
    '{owner:"fault-postgres-s3",activeDependencies:[$service],startedAt:$startedAt,pid:$pid}' \
    >"$fault_marker"
}
write_observation() {
  local service=$1 milliseconds=$2
  jq -cn --arg service "$service" --argjson ms "$milliseconds" --argjson pid "$$" '
    ($ms/1000|floor|todateiso8601) as $time |
    {schemaVersion:1,valid:true,observationKind:"observer",samplerPID:$pid,
      observedAt:$time,observedAtUnixMs:$ms,marker:{owner:"fault-postgres-s3",
        activeDependencies:[$service],startedAt:$time,pid:$pid}}
  ' >>"$fault_observations_output"
}

write_marker postgres
begin_dependency_probe container:postgres postgres
write_marker minio
end_dependency_probe
allow_dependency_outage postgres
! allow_dependency_outage minio
begin_dependency_probe minio-metrics minio
rm -- "$fault_marker"
end_dependency_probe
allow_dependency_outage minio

# A historical observation must not authorize a later unrelated failure.
begin_dependency_probe postgres-metrics postgres
write_observation postgres "$((probe_started_ms-1))"
end_dependency_probe
! allow_dependency_outage postgres

# Observe a complete start/end fault window occurring inside a long command.
begin_dependency_probe postgres-metrics postgres
write_observation postgres "$(date +%s%3N)"
end_dependency_probe
allow_dependency_outage postgres

begin_dependency_probe postgres-metrics postgres
write_observation minio "$(date +%s%3N)"
end_dependency_probe
! allow_dependency_outage postgres
begin_dependency_probe postgres-metrics postgres
write_observation postgres "$((probe_started_ms+60000))"
end_dependency_probe
! allow_dependency_outage postgres
[[ "$collection_errors" == '[]' ]]

printf '{"activeDependencies":["postgres"]}\n' >"$fault_marker"
begin_dependency_probe postgres-metrics postgres
end_dependency_probe
! allow_dependency_outage postgres
jq -e 'length > 0 and all(.[];. == "fault-marker-invalid")' <<<"$collection_errors" >/dev/null
rm -- "$fault_marker"

# Deterministically unlink the real marker after its existence check and before
# jq opens it. The timeout wrapper changes only this fixture's file, not jq.
collection_errors='[]'
write_marker postgres
timeout() {
  if [[ "${*: -1}" == "$fault_marker" ]]; then
    printf 'read\n' >>"$fixture_root/marker-reads"
    rm -- "$fault_marker"
  fi
  command timeout "$@"
}
begin_dependency_probe postgres-metrics postgres
end_dependency_probe
unset -f timeout
[[ $(wc -l <"$fixture_root/marker-reads") == 1 ]]
[[ "$collection_errors" == '[]' ]]
! allow_dependency_outage postgres

# The background observer uses the same reader and must not emit valid:false
# when a fault owner clears its marker at exactly the open boundary.
: >"$fault_observations_output"
write_marker minio
sleep 10 &
watch_pid=$!
fault_poll_interval=0.01
timeout() {
  if [[ "${*: -1}" == "$fault_marker" ]]; then
    rm -- "$fault_marker"
    kill "$watch_pid"
  fi
  command timeout "$@"
}
observe_fault_markers "$sampler_process_id"
unset -f timeout
wait "$watch_pid" 2>/dev/null || true
watch_pid=
[[ ! -s "$fault_observations_output" ]]

# A file which remains malformed is not the deletion race: exactly two actual
# jq reads are permitted, and the boundary still records a fatal error.
printf '{broken\n' >"$fault_marker"
: >"$fixture_root/marker-reads"
timeout() {
  if [[ "${*: -1}" == "$fault_marker" ]]; then
    printf 'read\n' >>"$fixture_root/marker-reads"
  fi
  command timeout "$@"
}
marker_rc=0
read_fault_marker_snapshot >/dev/null || marker_rc=$?
[[ "$marker_rc" == 2 && $(wc -l <"$fixture_root/marker-reads") == 2 ]]
capture_probe_fault_boundary
unset -f timeout
jq -e '. == ["fault-marker-invalid"]' <<<"$collection_errors" >/dev/null
rm -- "$fault_marker"

# A valid document must not hide trailing/leading extra JSON documents.
for marker_stream in trailing-invalid leading-invalid duplicate-valid; do
  write_marker postgres
  valid_marker=$(<"$fault_marker")
  case "$marker_stream" in
    trailing-invalid) printf '%s\n%s\n' "$valid_marker" '{"invalid":true}' >"$fault_marker" ;;
    leading-invalid) printf '%s\n%s\n' '{"invalid":true}' "$valid_marker" >"$fault_marker" ;;
    duplicate-valid) printf '%s\n%s\n' "$valid_marker" "$valid_marker" >"$fault_marker" ;;
  esac
  marker_rc=0
  read_fault_marker_snapshot >/dev/null || marker_rc=$?
  [[ "$marker_rc" == 2 ]]
done
rm -- "$fault_marker"

# A JSONL writer can be preempted halfway through printf. The shared lock must
# wait for the complete line, while permanent syntax/envelope corruption must
# still fail closed (including an invalid event outside this probe's window).
collection_errors='[]'
begin_dependency_probe postgres-metrics postgres
write_observation postgres "$(date +%s%3N)"
observation=$(<"$fault_observations_output")
: >"$fault_observations_output"
(
  flock --exclusive --wait 1 7
  printf '%s' "${observation:0:24}" >>"$fault_observations_output"
  : >"$fixture_root/writer-started"
  sleep 0.25
  printf '%s\n' "${observation:24}" >>"$fault_observations_output"
) 7>"$fault_observations_output.lock" &
writer_pid=$!
for ((attempt=0; attempt<100; attempt++)); do
  [[ ! -e "$fixture_root/writer-started" ]] || break
  sleep 0.01
done
[[ -e "$fixture_root/writer-started" ]]
end_dependency_probe
wait "$writer_pid"
writer_pid=
[[ "$collection_errors" == '[]' ]]
allow_dependency_outage postgres
append_fault_observation "$observation"
[[ $(wc -l <"$fault_observations_output") == 2 ]]

for corrupt in '{"schemaVersion":1' '{"observedAtUnixMs":0}'; do
  printf '%s\n' "$corrupt" >"$fault_observations_output"
  collection_errors='[]'
  begin_dependency_probe postgres-metrics postgres
  end_dependency_probe
  ! allow_dependency_outage postgres
  jq -e '. == ["fault-observer-invalid"]' <<<"$collection_errors" >/dev/null
done
: >"$fault_observations_output"

# Complete current-schema sample that spans PostgreSQL -> MinIO. Each outage
# has a different probe and its own observed window; union alone authorizes none.
jq -n '
  1791840000000 as $start |
  ["postgres","minio","iceberg-rest","api-a","api-b","single","worker"] as $services |
  def marker($service;$offset): {owner:"fault-postgres-s3",activeDependencies:[$service],pid:4242,
    startedAt:(($start+$offset)/1000|floor|todateiso8601)};
  def observation($service;$offset): {schemaVersion:1,valid:true,observationKind:"boundary",
    samplerPID:1234,observedAtUnixMs:($start+$offset),
    observedAt:(($start+$offset)/1000|floor|todateiso8601),marker:marker($service;$offset)};
  ([{key:"container:postgres",service:"postgres",startedAtUnixMs:($start+1000),
     endedAtUnixMs:($start+11000),faultObservations:[observation("postgres";10000)]},
    {key:"minio-metrics",service:"minio",startedAtUnixMs:($start+20000),
     endedAtUnixMs:($start+30000),faultObservations:[observation("minio";20000)]}] +
   [$services[]|select(.!="postgres")|{key:("container:"+.),service:.,startedAtUnixMs:$start,
     endedAtUnixMs:($start+30000),faultObservations:[]}] +
   [{key:"postgres-metrics",service:"postgres",startedAtUnixMs:($start+15000),
     endedAtUnixMs:($start+19000),faultObservations:[]}]) as $probes |
  ([$probes[].faultObservations[].marker]|unique_by([.owner,.activeDependencies,.startedAt,.pid])) as $markers |
  {schemaVersion:2,samplerPID:1234,timestamp:($start/1000|todateiso8601),
   sampleStartedAtUnixMs:$start,sampleEndedAtUnixMs:($start+40000),dependencyProbes:$probes,
   faultMarkers:$markers,faultMarker:$markers[0],faultWindow:true,activeDependencies:["minio","postgres"],
   collectionErrors:["dependency-unavailable:postgres:status=paused:running=true:paused=true:dead=false:health=healthy","minio-metrics:rc=1:invalid-or-partial-output"],
   collectionErrorEvidence:[
     {message:"dependency-unavailable:postgres:status=paused:running=true:paused=true:dead=false:health=healthy",allowedByFaultWindow:true,probeKey:"container:postgres"},
     {message:"minio-metrics:rc=1:invalid-or-partial-output",allowedByFaultWindow:true,probeKey:"minio-metrics"}],
   baseline:([$services[]|{key:.,value:{containerID:("id-"+.),restartCount:0}}]|from_entries),
   containerStates:[$services[]|{service:.,containerID:("id-"+.),containerCount:1,restartCount:0,
     running:true,dead:false,oomKilled:false,health:"healthy",paused:(.=="postgres"),
     status:(if .=="postgres" then "paused" else "running" end),allowedByFaultWindow:(.=="postgres")}],
   minioBytes:null,minioCollection:{schemaVersion:1,status:"FAIL",source:"du -sb /data",metric:"apparent-tree-bytes",
     startedAt:(($start+20000)/1000|todateiso8601),timeoutSeconds:10,durationMs:5000,maxAttempts:32,bytes:null,
     exitCode:1,errorClass:"command-failed",attempts:[{ordinal:1,exitCode:1,durationMs:4000,
       stdoutShapeValid:false,errorClass:"command-failed",stderrTail:"container is paused"}]},
   filesystem:{path:"/fixture",totalBytes:20000000000,usedBytes:1000000000,
     availableBytes:19000000000,availableInodes:100000,usedPercent:5,minFreeBytes:5368709120},
   containerStats:[$services[]|{ID:(("id-"+.)[0:12]),Container:("id-"+.),
     Name:("go-storage-acceptance-"+.+"-1"),MemUsage:"12MiB / 2GiB",PIDs:"4"}],
   postgres:{connections:1,active:1,xactCommit:0,xactRollback:0,deadTuples:0,
     databaseBytes:1000,walBytes:1000,replicationSlots:0,maxSlotLagBytes:0,queue:{},
     queueDatabases:(["control","acceptance_tenant_00","acceptance_tenant_01","acceptance_tenant_02",
       "acceptance_tenant_03","acceptance_tenant_04","acceptance_tenant_05",
       "acceptance_tenant_06","acceptance_tenant_07","storage_single"]|
       map({database:.,live:{},archive:{},deadLetter:0})),
     queueTotals:{created:0,retry:0,active:0,completed:0,failed:0,cancelled:0,
       archiveCompleted:0,archiveFailed:0,archiveCancelled:0,deadLetter:0}}}
' >"$fixture_root/valid.json"
filter='include "acceptance-evidence"; valid_sample_fault_evidence and valid_sample_container_states and valid_minio_usage_sample and valid_sample_collection_completeness'
jq -L "$script_dir" -e "$filter" "$fixture_root/valid.json" >/dev/null
# Use the actual formal shape too; no lock, Docker, or synthetic old schema.
formal_shape=$(awk '/^      def sample_shape:/{copy=1}
  copy && /^      \. as \$samples \|/{exit} copy{print}' "$script_dir/validate-run.sh")
formal_filter="include \"acceptance-evidence\"; $formal_shape sample_shape"
jq -L "$script_dir" -e "$formal_filter" "$fixture_root/valid.json" >/dev/null
rejected=0
for mutation in \
  'del(.dependencyProbes)' 'del(.collectionErrorEvidence)' 'del(.sampleEndedAtUnixMs)' \
  '.activeDependencies=["minio"]' \
  '.collectionErrorEvidence[1].probeKey="container:postgres"' \
  '.collectionErrorEvidence[0].allowedByFaultWindow=false' \
  '.minioCollection.errorClass="permission" | .minioCollection.attempts[0].errorClass="permission" |
    .minioCollection.attempts[0].stderrTail="Permission denied"' \
  '.minioCollection.errorClass="io" | .minioCollection.attempts[0].errorClass="io" |
    .minioCollection.attempts[0].stderrTail="Input/output error"' \
  '.minioCollection.attempts[0].stderrTail="unexplained command failure"' \
  '(.dependencyProbes[]|select(.key=="minio-metrics").faultObservations[0].observedAtUnixMs)+=60000' \
  '(.dependencyProbes[]|select(.key=="container:postgres").faultObservations[0].observedAtUnixMs)-=60000' \
  '(.containerStates[]|select(.service=="postgres").restartCount)=1' \
  '(.containerStates[]|select(.service=="postgres").oomKilled)=true' \
  '(.containerStates[]|select(.service=="single").restartCount)=1' \
  '(.containerStates[]|select(.service=="postgres").containerID)="replacement"' \
  '(.containerStates[]|select(.service=="postgres")) |=
    (.containerCount=2 | .containerID=null | .restartCount=null | .oomKilled=null)' \
  '(.containerStates[]|select(.service=="postgres")) |= del(.oomKilled)' \
  '(.containerStates[]|select(.service=="postgres")) |= (.status=null | .running=null | .paused=null)' \
  '(.containerStates[]|select(.service=="postgres")) |= (.status="running" | .paused=false)' \
  '.minioCollection.status="PASS" | .minioCollection.bytes=123 | .minioBytes=123 |
    .minioCollection.exitCode=0 | .minioCollection.errorClass=null |
    .minioCollection.attempts=[{ordinal:1,exitCode:0,durationMs:1,stdoutShapeValid:true,errorClass:null,stderrTail:""}]' \
  'del(.postgres)' '.postgres=null' 'del(.postgres.connections)' \
  'del(.postgres.walBytes)' '.postgres.connections="1"' 'del(.postgres.queueDatabases)' \
  '.postgres.queueTotals.created=1' \
  'del(.filesystem)' '.filesystem=null' 'del(.filesystem.availableBytes)' \
  '.filesystem.availableBytes=1' '.filesystem.usedPercent="5"' \
  'del(.containerStats)' '.containerStats=[]' '.containerStats+= [.containerStats[0]]' \
  'del(.containerStats[0].MemUsage)' '.containerStats[0].MemUsage="unknown"' \
  '.containerStats[0].PIDs="NaN"' '.containerStats[0].Container="unrelated"' \
  '.collectionErrors[0]="container-restarted:postgres:0->1" | .collectionErrorEvidence[0].message=.collectionErrors[0]' \
  '(.dependencyProbes[]|select(.key=="container:postgres").faultObservations) as $pg |
    (.dependencyProbes[]|select(.key=="container:postgres").faultObservations)=[] |
    (.dependencyProbes[]|select(.key=="container:api-a").faultObservations)=$pg'; do
  jq "$mutation" "$fixture_root/valid.json" >"$fixture_root/invalid.json"
  if jq -L "$script_dir" -e "$filter" "$fixture_root/invalid.json" >/dev/null 2>&1; then
    printf 'resource-fault-context-test: accepted invalid attribution: %s\n' "$mutation" >&2
    exit 1
  fi
  if jq -L "$script_dir" -e "$formal_filter" "$fixture_root/invalid.json" >/dev/null 2>&1; then
    printf 'resource-fault-context-test: formal gate accepted invalid collection: %s\n' "$mutation" >&2
    exit 1
  fi
  rejected=$((rejected+1))
done

# Preserve the emitter's existing legitimate outage branches: empty listing,
# failed inspect of the known container, and null PG metrics with same-probe
# evidence. None may authorize an unrelated missing collection.
for outage_branch in empty inspect postgres-metrics postgres-queue-metrics; do
  jq --arg branch "$outage_branch" '
    if $branch == "empty" or $branch == "inspect" then
      (.containerStates[]|select(.service=="postgres")) |=
        (.containerCount=(if $branch=="empty" then 0 else 1 end) |
         .containerID=(if $branch=="empty" then null else .containerID end) |
         .status=null | .running=null | .paused=null | .dead=null |
         .health=null | .oomKilled=null | .restartCount=null) |
      .containerStats |= map(select(.Name!="go-storage-acceptance-postgres-1")) |
      .collectionErrors[0]=(if $branch=="empty" then "container-count:postgres:0" else "container-inspect:postgres" end) |
      .collectionErrorEvidence[0].message=.collectionErrors[0]
    else
      (.dependencyProbes[]|select(.key=="container:postgres").faultObservations[0]) as $observation |
      (.dependencyProbes[]|select(.key=="postgres-metrics").faultObservations)=
        [$observation | .observedAtUnixMs+=6000 | .observedAt=(.observedAtUnixMs/1000|floor|todateiso8601)] |
      .postgres=null | .collectionErrors+=[$branch] |
      .collectionErrorEvidence+=[{message:$branch,allowedByFaultWindow:true,probeKey:"postgres-metrics"}]
    end
  ' "$fixture_root/valid.json" >"$fixture_root/outage.json"
  jq -L "$script_dir" -e "$filter" "$fixture_root/outage.json" >/dev/null
  jq -L "$script_dir" -e "$formal_filter" "$fixture_root/outage.json" >/dev/null
done
jq '[.dependencyProbes[].faultObservations[]|.observationKind="observer"]' \
  "$fixture_root/valid.json" >"$fixture_root/observer.json"
jq '[.faultMarkers[]|{owner:.owner,dependency:.activeDependencies[0],windowStart:.startedAt,
  windowEnd:(.startedAt|fromdateiso8601|.+1|todateiso8601)}]' \
  "$fixture_root/valid.json" >"$fixture_root/windows.json"
correlation='include "acceptance-evidence"; [.] | probe_faults_correlate($observations[0];$windows[0])'
jq -L "$script_dir" -e --slurpfile observations "$fixture_root/observer.json" \
  --slurpfile windows "$fixture_root/windows.json" "$correlation" "$fixture_root/valid.json" >/dev/null
for mutation in '.[0].samplerPID=9999' '.[0].marker.pid=9999' '.[0].observationKind="boundary"' 'del(.[0])'; do
  jq "$mutation" "$fixture_root/observer.json" >"$fixture_root/bad-observer.json"
  if jq -L "$script_dir" -e --slurpfile observations "$fixture_root/bad-observer.json" \
      --slurpfile windows "$fixture_root/windows.json" "$correlation" "$fixture_root/valid.json" >/dev/null 2>&1; then
    printf 'resource-fault-context-test: accepted uncorrelated observer: %s\n' "$mutation" >&2
    exit 1
  fi
  rejected=$((rejected+1))
done
for mutation in '.[0].windowStart=(.[0].windowEnd)' '. + [.[0]]' 'del(.[0])'; do
  jq "$mutation" "$fixture_root/windows.json" >"$fixture_root/bad-windows.json"
  if jq -L "$script_dir" -e --slurpfile observations "$fixture_root/observer.json" \
      --slurpfile windows "$fixture_root/bad-windows.json" "$correlation" "$fixture_root/valid.json" >/dev/null 2>&1; then
    printf 'resource-fault-context-test: accepted unrelated/ambiguous scenario window: %s\n' "$mutation" >&2
    exit 1
  fi
  rejected=$((rejected+1))
done
printf 'resource-fault-context-test: PASS (marker unlink/two-read bound, locked JSONL snapshot/corruption, crossed-fault sample, %d negative cases; no Docker/global lock)\n' "$rejected"
