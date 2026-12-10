# Shared, fail-closed evidence contracts. No defaults for new required fields:
# artifacts from a harness without these fields cannot satisfy the new gates.
def evidence_uint:
  type == "number" and . >= 0 and . <= 9007199254740991 and floor == .;

def valid_minio_attempt($ordinal):
  type == "object" and .ordinal == $ordinal and
  (.exitCode | evidence_uint and . <= 255) and
  (.durationMs | evidence_uint) and
  (.stdoutShapeValid | type == "boolean") and
  has("errorClass") and (.stderrTail | type == "string" and length <= 4096) and
  (if .errorClass == null then
     .exitCode == 0 and .stdoutShapeValid == true and .stderrTail == ""
   elif .errorClass == "invalid-output" then
     .exitCode == 0 and (.stdoutShapeValid == false or .stderrTail != "")
   elif .errorClass == "timeout" then
     (.exitCode == 124 or .exitCode == 137 or .exitCode == 143)
   elif .errorClass == "vanished-path" then
     .exitCode != 0 and (.stderrTail | contains("No such file or directory"))
   elif .errorClass == "command-failed" then .exitCode != 0
   elif .errorClass == "permission" then
     .stderrTail != ""
   elif .errorClass == "io" then .stderrTail != ""
   else false end);

def valid_minio_collection:
  . as $collection |
  type == "object" and .schemaVersion == 1 and
  (.status == "PASS" or .status == "FAIL") and
  .source == "du -sb /data" and .metric == "apparent-tree-bytes" and
  (.startedAt | type == "string" and (try fromdateiso8601 catch null) != null) and
  (.timeoutSeconds | evidence_uint and . >= 1 and . <= 10) and
  (.durationMs | evidence_uint) and .durationMs <= (.timeoutSeconds * 1000) and
  .maxAttempts == 32 and (.attempts | type == "array" and length >= 1 and length <= 32) and
  all(range(0;(.attempts|length)); . as $i | $collection.attempts[$i] | valid_minio_attempt($i+1)) and
  ([.attempts[].durationMs]|add) <= .durationMs and
  .exitCode == .attempts[-1].exitCode and has("errorClass") and
  .errorClass == .attempts[-1].errorClass and
  all(.attempts[0:-1][];
    .errorClass == "vanished-path" or .errorClass == "command-failed" or .errorClass == "timeout") and
  (if .status == "PASS" then
     (.bytes | evidence_uint) and .errorClass == null
   else has("bytes") and .bytes == null and .errorClass != null end);

def valid_fault_marker:
  type == "object" and
  (.activeDependencies | type == "array" and length == 1) and
  ((.owner == "fault-postgres-s3" and
      (.activeDependencies == ["postgres"] or .activeDependencies == ["minio"])) or
    (.owner == "iceberg-delete-reconcile" and .activeDependencies == ["iceberg-rest"])) and
  (.startedAt | type == "string" and (try fromdateiso8601 catch null) != null) and
  (.pid | evidence_uint and . > 1);

def valid_fault_observation:
  type == "object" and .schemaVersion == 1 and .valid == true and
  (.observationKind == "boundary" or .observationKind == "observer") and
  (.samplerPID | evidence_uint and . > 1) and
  (.observedAtUnixMs | evidence_uint and . > 0) and
  .observedAt == ((.observedAtUnixMs/1000|floor)|todateiso8601) and
  (.marker | valid_fault_marker) and
  (.marker.startedAt|fromdateiso8601)*1000 <= .observedAtUnixMs;

def valid_dependency_probe:
  . as $probe |
  type == "object" and
  (.key == ("container:"+.service) or
    (.key == "postgres-metrics" and .service == "postgres") or
    (.key == "minio-metrics" and .service == "minio")) and
  (["postgres","minio","iceberg-rest","api-a","api-b","single","worker"] | index($probe.service)) != null and
  (.startedAtUnixMs | evidence_uint and . > 0) and
  (.endedAtUnixMs | evidence_uint) and .endedAtUnixMs >= .startedAtUnixMs and
  (.faultObservations | type == "array" and length <= 64) and
  all(.faultObservations[]; valid_fault_observation and
    .observedAtUnixMs >= $probe.startedAtUnixMs and .observedAtUnixMs <= $probe.endedAtUnixMs);

def probe_allows_dependency:
  . as $probe | valid_dependency_probe and
  (["postgres","minio","iceberg-rest"] | index($probe.service)) != null and
  any(.faultObservations[]; .marker.activeDependencies == [$probe.service]);

def allowed_error_probe_key:
  if test("^(container-list|container-count|container-inspect|dependency-unavailable):(postgres|minio|iceberg-rest)(:|$)") then
    "container:"+(split(":")[1])
  elif . == "postgres-metrics" or . == "postgres-queue-metrics" then "postgres-metrics"
  elif startswith("minio-metrics:") then "minio-metrics"
  else null end;

def valid_sample_fault_evidence:
  . as $sample |
  .schemaVersion == 2 and (.samplerPID | evidence_uint and . > 1) and
  (.sampleStartedAtUnixMs | evidence_uint and . > 0) and
  (.sampleEndedAtUnixMs | evidence_uint) and .sampleEndedAtUnixMs >= .sampleStartedAtUnixMs and
  .timestamp == ((.sampleStartedAtUnixMs/1000|floor)|todateiso8601) and
  (.dependencyProbes | type == "array" and length == 9) and
  ([.dependencyProbes[].key]|sort) ==
    (["container:postgres","container:minio","container:iceberg-rest","container:api-a",
      "container:api-b","container:single","container:worker","postgres-metrics","minio-metrics"]|sort) and
  all(.dependencyProbes[]; valid_dependency_probe and
    .startedAtUnixMs >= $sample.sampleStartedAtUnixMs and .endedAtUnixMs <= $sample.sampleEndedAtUnixMs and
    all(.faultObservations[]; .samplerPID == $sample.samplerPID)) and
  .faultMarkers == ([.dependencyProbes[].faultObservations[].marker] |
    unique_by([.owner,.activeDependencies,.startedAt,.pid])) and
  .activeDependencies == ([.faultMarkers[].activeDependencies[]]|unique) and
  .faultWindow == ((.faultMarkers|length)>0) and
  .faultMarker == (.faultMarkers[0] // null) and
  (.collectionErrorEvidence | type == "array") and
  [.collectionErrorEvidence[].message] == .collectionErrors and
  all(.collectionErrorEvidence[]; . as $error |
    .allowedByFaultWindow == true and
    (.message|allowed_error_probe_key) != null and .probeKey == (.message|allowed_error_probe_key) and
    ([$sample.dependencyProbes[] | select(.key == $error.probeKey and probe_allows_dependency)]|length)==1);

def minio_failure_is_fault_compatible:
  .status == "FAIL" and
  (.errorClass == "timeout" or
    (.errorClass == "command-failed" and .attempts[-1].stdoutShapeValid == false and
      (.attempts[-1].stderrTail | test("container.*(paused|not running|restarting)|stopped container";"i"))));

def valid_minio_usage_sample:
  (.minioCollection | valid_minio_collection) and
  (if .minioCollection.status == "PASS" then
     (.minioBytes | evidence_uint) and .minioBytes == .minioCollection.bytes and
     all((.collectionErrors // [])[]; startswith("minio-metrics:") | not)
   else has("minioBytes") and .minioBytes == null and
     (.minioCollection | minio_failure_is_fault_compatible) and
     .faultWindow == true and
     ([.dependencyProbes[] | select(.key == "minio-metrics" and probe_allows_dependency)]|length)==1 and
     (.collectionErrors | type == "array" and any(.[]; startswith("minio-metrics:"))) end);

def healthy_container_state:
  .status == "running" and .running == true and .paused == false and .dead == false and
  .oomKilled == false and (.health == null or .health == "healthy");

def valid_sample_container_states:
  . as $sample |
  (.containerStates | type == "array" and length == 7) and
  ([.containerStates[].service]|sort) == ["api-a","api-b","iceberg-rest","minio","postgres","single","worker"] and
  all(.containerStates[]; . as $state |
    ([$sample.collectionErrorEvidence[] |
      select(.probeKey == ("container:"+$state.service)) | .message] | sort) as $errors |
    (["service","containerID","containerCount","restartCount","status","running",
      "paused","dead","health","oomKilled","allowedByFaultWindow"] | all(.[]; . as $key | $state | has($key))) and
    (.containerCount | evidence_uint and . <= 1) and
    (if .containerID != null then .containerID == $sample.baseline[$state.service].containerID else true end) and
    (if .restartCount != null then .restartCount == $sample.baseline[$state.service].restartCount else true end) and
    .oomKilled != true and
    (if .allowedByFaultWindow == true then
       ([$sample.dependencyProbes[]|select(.key == ("container:"+$state.service) and probe_allows_dependency)]|length)==1 and
       (if .containerCount == 0 then
          ([.containerID,.restartCount,.status,.running,.paused,.dead,.health,.oomKilled] | all(.[]; . == null)) and
          ($errors == ["container-count:"+.service+":0"] or
            $errors == (["container-count:"+.service+":0","container-list:"+.service]|sort))
        elif .containerCount == 1 and .status == null then
          (.containerID | type == "string" and length > 0) and
          ([.restartCount,.running,.paused,.dead,.health,.oomKilled] | all(.[]; . == null)) and
          $errors == ["container-inspect:"+.service]
        else
          .containerCount == 1 and (.containerID | type == "string" and length > 0) and
          (.restartCount | evidence_uint) and (.status | type == "string" and length > 0) and
          (.running | type == "boolean") and (.paused | type == "boolean") and
          (.dead | type == "boolean") and .oomKilled == false and
          (.health == null or (.health | type == "string")) and (healthy_container_state | not) and
          $errors == ["dependency-unavailable:"+.service+":status="+.status+
            ":running="+(.running|tostring)+":paused="+(.paused|tostring)+
            ":dead="+(.dead|tostring)+":health="+(.health // "null")]
        end)
     else .allowedByFaultWindow == false and .containerCount == 1 and
       (.containerID | type == "string" and length > 0) and (.restartCount | evidence_uint) and
       .containerID == $sample.baseline[$state.service].containerID and
       .restartCount == $sample.baseline[$state.service].restartCount and
       healthy_container_state and $errors == [] end));

# Fields consumed by the resource/leak gates must be present in every complete
# collection, not merely in the first/last aggregate windows.
def valid_postgres_collection:
  . as $pg |
  type == "object" and
  (["connections","active","xactCommit","xactRollback","deadTuples","databaseBytes",
    "walBytes","replicationSlots","maxSlotLagBytes"] | all(.[]; . as $key | $pg[$key] | evidence_uint)) and
  (.queue | type == "object" and all(.[]; evidence_uint)) and
  (.queueDatabases | type == "array" and length == 10) and
  ([.queueDatabases[].database] | sort) ==
    (["control","acceptance_tenant_00","acceptance_tenant_01","acceptance_tenant_02",
      "acceptance_tenant_03","acceptance_tenant_04","acceptance_tenant_05",
      "acceptance_tenant_06","acceptance_tenant_07","storage_single"] | sort) and
  all(.queueDatabases[];
    (.live | type == "object" and all(.[]; evidence_uint)) and
    (.archive | type == "object" and all(.[]; evidence_uint)) and (.deadLetter | evidence_uint)) and
  (.queueTotals | type == "object" and all(.[]; evidence_uint)) and
  (.queueTotals | keys | sort) ==
    (["created","retry","active","completed","failed","cancelled",
      "archiveCompleted","archiveFailed","archiveCancelled","deadLetter"] | sort) and
  (.queueDatabases | reduce .[] as $database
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
     .deadLetter += $database.deadLetter)) == .queueTotals;

def valid_sample_collection_completeness:
  . as $sample |
  ([.containerStates[] | select(.running == true)]) as $running |
  has("postgres") and has("filesystem") and
  (.collectionErrors | type == "array") and
  (if .postgres == null then
     ([.collectionErrors[] | select(. == "postgres-metrics" or . == "postgres-queue-metrics")] | length) == 1 and
     ([.dependencyProbes[] | select(.key == "postgres-metrics" and probe_allows_dependency)] | length) == 1 and
     any(.collectionErrorEvidence[]; .allowedByFaultWindow == true and .probeKey == "postgres-metrics" and
       (.message == "postgres-metrics" or .message == "postgres-queue-metrics"))
   else (.postgres | valid_postgres_collection) and
     all(.collectionErrors[]; . != "postgres-metrics" and . != "postgres-queue-metrics") end) and
  (.filesystem |
    type == "object" and (.path | type == "string" and length > 0) and
    (.totalBytes | evidence_uint and . > 0) and (.usedBytes | evidence_uint) and
    (.availableBytes | evidence_uint) and (.availableInodes | evidence_uint) and
    (.usedPercent | evidence_uint and . <= 100) and (.minFreeBytes | evidence_uint and . > 0) and
    .availableBytes >= .minFreeBytes) and
  all(.collectionErrors[]; startswith("filesystem-") | not) and
  ($sample.containerStats | type == "array" and length == ($running | length)) and
  all($running[]; . as $state |
    [$sample.containerStats[] | select(.ID == $state.containerID[0:12] and
      (.Container == $state.containerID or .Container == $state.containerID[0:12]) and
      .Name == ("go-storage-acceptance-"+$state.service+"-1"))] as $matches |
    ($matches | length) == 1 and
    ($matches[0] |
      (.MemUsage | type == "string" and
        test("^[0-9]+([.][0-9]+)?(B|kB|KB|KiB|MB|MiB|GB|GiB|TB|TiB) / [0-9]+([.][0-9]+)?(B|kB|KB|KiB|MB|MiB|GB|GiB|TB|TiB)$")) and
      (.PIDs | type == "string" and test("^[0-9]+$")))) and
  all($sample.collectionErrors[]; startswith("docker-stats") | not);

def fault_observation_matches_window($observation;$expectation):
  $observation.marker.owner == $expectation.owner and
  $observation.marker.activeDependencies == [$expectation.dependency] and
  ($observation.marker.startedAt|fromdateiso8601) >= ($expectation.windowStart|fromdateiso8601) and
  ($observation.marker.startedAt|fromdateiso8601) <= ($expectation.windowEnd|fromdateiso8601) and
  ($observation.observedAt|fromdateiso8601) >= ($expectation.windowStart|fromdateiso8601) and
  ($observation.observedAt|fromdateiso8601) <= ($expectation.windowEnd|fromdateiso8601);

def probe_faults_correlate($observations;$expectations):
  all(.[].dependencyProbes[].faultObservations[]; . as $observation |
    valid_fault_observation and
    any($observations[]; valid_fault_observation and .observationKind == "observer" and
      .marker == $observation.marker and .samplerPID == $observation.samplerPID) and
    ([$expectations[] as $expectation |
      select(fault_observation_matches_window($observation;$expectation))]|length)==1);

def cleanup_counter_shape:
  (.cleanupAttempts | evidence_uint) and (.cleanupRetries | evidence_uint) and
  (.cleanupRecoveries | evidence_uint) and
  .cleanupRetries <= .cleanupAttempts and .cleanupRecoveries <= .cleanupRetries;

def valid_cleanup_counters($strict):
  cleanup_counter_shape and
  (.tenants | type == "object" and length > 0 and all(.[]; cleanup_counter_shape)) and
  ([.tenants[].cleanupAttempts]|add) == .cleanupAttempts and
  ([.tenants[].cleanupRetries]|add) == .cleanupRetries and
  ([.tenants[].cleanupRecoveries]|add) == .cleanupRecoveries and
  (if $strict then .cleanupRetries == 0 and .cleanupRecoveries == 0 else true end);
