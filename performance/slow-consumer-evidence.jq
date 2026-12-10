# Shared runtime/offline slow-consumer contract. A warmed pool is not evidence
# that cancelled transports were reclaimed: independently derive the four slow
# sockets and require their disappearance alongside the unchanged total-FD gate.

def slow_uint:
  type == "number" and . >= 0 and . <= 9007199254740991 and floor == .;
def slow_sha: type == "string" and test("^[0-9a-f]{64}$");
def slow_inode: type == "string" and test("^[1-9][0-9]*$");
def slow_timestamp_parts:
  capture("^(?<base>[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2})(?<fraction>\\.[0-9]{1,9})?Z$");
def slow_timestamp:
  try (type == "string" and
    (slow_timestamp_parts as $parts |
      ($parts.base + "Z" | fromdateiso8601 | strftime("%Y-%m-%dT%H:%M:%S")) == $parts.base)) catch false;
def slow_epoch:
  slow_timestamp_parts as $parts |
  ($parts.base + "Z" | fromdateiso8601) + ("0" + ($parts.fraction // "") | tonumber);
def slow_tenant_ids:
  [range(0;8) | "acceptance-0" + tostring];

def valid_slow_healthy_load($duration):
  try (
    . as $load |
    ($duration == 15 or $duration == 30) and type == "object" and
    .status == "PASS" and .interrupted == false and
    (.runId | type == "string" and length > 0) and
    (.startedAt | slow_timestamp) and (.finishedAt | slow_timestamp) and
    (.finishedAt | slow_epoch) >= (.startedAt | slow_epoch) and
    (.elapsedSeconds | type == "number" and . >= $duration) and
    .configuration.endpoints == ["http://127.0.0.1:15100","http://127.0.0.1:15102"] and
    .configuration.tenants == slow_tenant_ids and
    .configuration.duration == (($duration | tostring) + "s") and
    .configuration.rps == 20 and .configuration.seed == 20261014 and
    .configuration.hotTenantFraction == 0.7 and .configuration.hotKeyFraction == 0 and
    .configuration.payloadSizes == [4096,65536] and
    .configuration.allowErrors == false and .configuration.maxErrorRate == 0 and
    .configuration.maxDropRate == 0 and
    (.configuration.burstEvery // "") == "" and
    (.configuration.burstDuration // "") == "" and (.configuration.burstRps // 0) == 0 and
    .issued == (20 * $duration) and .completed == .issued and .succeeded == .issued and
    .scheduledTransactions == .issued and .targetTransactions == .issued and
    .scheduleRatio == 1 and .inFlight == 0 and
    .failed == 0 and .dropped == 0 and .errors == 0 and .errorRate == 0 and .dropRate == 0 and
    .checksumMismatches == 0 and .cleanupFailures == 0 and
    (.runError // "") == "" and
    (.tenants | type == "object" and keys == (slow_tenant_ids | sort)) and
    all(.tenants[];
      (.issued | slow_uint and . > 0) and .completed == .issued and .succeeded == .issued and
      .inFlight == 0 and .failed == 0 and .dropped == 0 and .errors == 0 and
      .checksumMismatches == 0 and .cleanupFailures == 0) and
    ([.tenants[].issued] | add) == .issued
  ) catch false;

def slow_descriptor:
  type == "object" and keys == ["fd","identity","kind"] and (.fd | slow_uint) and
  (if .kind == "socket" or .kind == "pipe" then (.identity | slow_inode)
   else (.kind == "file" or .kind == "anonymous") and .identity == "-" end);
def slow_socket:
  type == "object" and keys == ["family","fd","inode","local","remote","state"] and
  (.fd | slow_uint) and (.inode | slow_inode) and
  (.state | type == "string" and test("^[0-9A-F]{2}$")) and
  (if .family == 4 then
    (.local | type == "string" and test("^[0-9A-F]{8}:[0-9A-F]{4}$")) and
    (.remote | type == "string" and test("^[0-9A-F]{8}:[0-9A-F]{4}$"))
   elif .family == 6 then
    (.local | type == "string" and test("^[0-9A-F]{32}:[0-9A-F]{4}$")) and
    (.remote | type == "string" and test("^[0-9A-F]{32}:[0-9A-F]{4}$"))
   else false end);
def slow_stage_rank:
  . as $stage | ["pre-warmup","warmup","connection-warmup","baseline-settle","readiness-first","readiness-second",
    "observation","healthy-drain","before-cancellation","fd-convergence"] | index($stage);
def valid_slow_snapshot($container; $ticks):
  . as $snapshot |
  type == "object" and .containerID == $container and .pidStartTicks == $ticks and
  (.pidStartTicks | slow_inode) and (.capturedAt | slow_timestamp) and
  (.stage | slow_stage_rank) != null and
  (.startedMonotonicMs | slow_uint) and (.finishedMonotonicMs | slow_uint) and
  .finishedMonotonicMs >= .startedMonotonicMs and
  (.finishedMonotonicMs - .startedMonotonicMs) <= 3000 and
  (.memoryBytes | slow_uint) and (.fdCount | slow_uint and . > 0 and . <= 4096) and
  (.descriptors | type == "array" and length == $snapshot.fdCount and all(.[]; slow_descriptor)) and
  ([.descriptors[].fd] | length == (unique | length)) and
  (.sockets | type == "array" and all(.[]; slow_socket)) and
  ([.sockets[].fd] | length == (unique | length)) and
  all(.sockets[]; . as $socket |
    ([$snapshot.descriptors[] | select(.kind == "socket" and .fd == $socket.fd and
      .identity == $socket.inode)] | length) == 1);
def slow_inbound_inodes:
  [.sockets[] | select(.state == "01" and (.local | endswith(":1388"))) | .inode] | unique;
def slow_upstream_inodes:
  [.sockets[] | select(.state == "01" and (.remote | endswith(":2328"))) | .inode] | unique;
def slow_owned_socket_inodes:
  [.descriptors[] | select(.kind == "socket") | .identity] | unique;
def slow_spaced_samples:
  . as $samples | all(range(1; length);
    ($samples[.].startedMonotonicMs - $samples[.-1].startedMonotonicMs) >= 900);

def valid_slow_consumer($duration):
  try (
    . as $document |
    .preconditioning as $conditioning | .readiness as $ready | .fileDescriptors as $fds |
    [.resourceSnapshots[] | select(.stage == "pre-warmup")] as $before |
    [.resourceSnapshots[] | select(.stage == "warmup")] as $warm |
    [.resourceSnapshots[] | select(.stage == "connection-warmup")] as $burst |
    [.resourceSnapshots[] | select(.stage == "baseline-settle")] as $settle |
    [.resourceSnapshots[] | select(.stage == "readiness-first")] as $first |
    [.resourceSnapshots[] | select(.stage == "readiness-second")] as $second |
    [.resourceSnapshots[] | select(.stage == "observation")] as $observed |
    [.resourceSnapshots[] | select(.stage == "before-cancellation")] as $cancel |
    [.resourceSnapshots[] | select(.stage == "fd-convergence")] as $convergence |
    $settle[-1] as $baseline |
    type == "object" and .schemaVersion == 3 and .scenario == "slow-consumer" and .status == "PASS" and
    (.collectionErrors // []) == [] and
    .prematureConsumerExits == 0 and .consumers == 4 and
    .perConsumerRate == "64k" and .rateLimitBytesPerSecond == 65536 and
    .source.bytes == 33554432 and (.source.sha256 | slow_sha) and
    .apiContainer.requestedName == "go-storage-acceptance-api-a-1" and
    .apiContainer.name == "go-storage-acceptance-api-a-1" and
    .apiContainer.project == "go-storage-acceptance" and .apiContainer.service == "api-a" and
    .apiContainer.running == true and (.apiContainer.id | slow_sha) and
    (.apiContainer.imageID | type == "string" and test("^sha256:[0-9a-f]{64}$")) and
    .apiBinding.url == "http://127.0.0.1:15100" and .apiBinding.port == 15100 and
    .apiBinding.publishedPort == 15100 and .apiBinding.service == "api-a" and
    .apiBinding.containerPort == 5000 and .apiBinding.containerID == .apiContainer.id and
    .apiBinding.publishedAddress == "127.0.0.1:15100" and
    .observation.durationSeconds == $duration and
    (.observation.startedAt | slow_timestamp) and (.observation.endedAt | slow_timestamp) and
    ((.observation.endedAt | slow_epoch) - (.observation.startedAt | slow_epoch)) >= $duration and
    ($conditioning.policy == "fixed-profile-warmup" and $conditioning.seed == 20261014) and
    ($conditioning.warmup | valid_slow_healthy_load($duration)) and
    (.healthyLoad | valid_slow_healthy_load($duration)) and
    $conditioning.warmup.configuration == .healthyLoad.configuration and
    $conditioning.warmup.runId != .healthyLoad.runId and
    ($conditioning.warmupStartedMonotonicMs | slow_uint) and
    ($conditioning.warmupFinishedMonotonicMs | slow_uint) and
    $conditioning.warmupFinishedMonotonicMs >= ($conditioning.warmupStartedMonotonicMs + $duration * 1000) and
    ($conditioning.connectionBurst.startedMonotonicMs | slow_uint) and
    ($conditioning.connectionBurst.finishedMonotonicMs | slow_uint) and
    $conditioning.connectionBurst.startedMonotonicMs >= $conditioning.warmupFinishedMonotonicMs and
    $conditioning.connectionBurst.finishedMonotonicMs >= $conditioning.connectionBurst.startedMonotonicMs and
    ($conditioning.connectionBurst.finishedMonotonicMs - $conditioning.connectionBurst.startedMonotonicMs) <= 15000 and
    $conditioning.connectionBurst.deadlineMs == 15000 and $conditioning.connectionBurst.concurrency == 4 and
    $conditioning.connectionBurst.attempts == 1 and
    ($conditioning.connectionBurst.results | type == "array" and length == 4) and
    ([$conditioning.connectionBurst.results[].index] | sort) == [1,2,3,4] and
    all($conditioning.connectionBurst.results[]; .httpStatus == 200 and .curlExitCode == 0 and
      .bytes == $document.source.bytes and .sha256 == $document.source.sha256 and
      (.launchedMonotonicMs | slow_uint) and (.finishedMonotonicMs | slow_uint) and
      .launchedMonotonicMs >= $conditioning.connectionBurst.startedMonotonicMs and
      .finishedMonotonicMs >= .launchedMonotonicMs and
      .finishedMonotonicMs <= $conditioning.connectionBurst.finishedMonotonicMs) and
    ([$conditioning.connectionBurst.results[].finishedMonotonicMs] | min) >
      ([$conditioning.connectionBurst.results[].launchedMonotonicMs] | max) and
    $conditioning.baselineStableSamples == 3 and $conditioning.settleDeadlineMs == 10000 and
    ($conditioning.settleStartedMonotonicMs | slow_uint) and
    ($conditioning.settleFinishedMonotonicMs | slow_uint) and
    $conditioning.settleStartedMonotonicMs >= $conditioning.connectionBurst.finishedMonotonicMs and
    $conditioning.settleFinishedMonotonicMs >= $conditioning.settleStartedMonotonicMs and
    ($conditioning.settleFinishedMonotonicMs - $conditioning.settleStartedMonotonicMs) <= 10000 and
    ($ready.startedAt | slow_timestamp) and ($ready.finishedAt | slow_timestamp) and
    ($ready.startedMonotonicMs | slow_uint) and ($ready.finishedMonotonicMs | slow_uint) and
    $ready.deadlineMs == 10000 and $ready.startedMonotonicMs >= $conditioning.settleFinishedMonotonicMs and
    $ready.finishedMonotonicMs >= $ready.startedMonotonicMs and
    ($ready.finishedMonotonicMs - $ready.startedMonotonicMs) <= 10000 and
    ($ready.finishedAt | slow_epoch) >= ($ready.startedAt | slow_epoch) and
    (.observation.startedAt | slow_epoch) >= ($ready.finishedAt | slow_epoch) and
    ($ready.trackedSocketInodes | type == "array" and length == 4 and
      all(.[]; slow_inode) and length == (unique | length)) and
    ($ready.trackedUpstreamSocketInodes | type == "array" and length == 4 and
      all(.[]; slow_inode) and length == (unique | length)) and
    (($ready.trackedSocketInodes + $ready.trackedUpstreamSocketInodes) | unique | length) == 8 and
    (.consumerEvidence | type == "array" and length == 4) and
    ([.consumerEvidence[].index] | sort) == [1,2,3,4] and
    all(.consumerEvidence[];
      .httpStatus == 200 and .responseHeadersReceived == true and (.firstByteAt | slow_timestamp) and
      (.firstByteAt | slow_epoch) >= ($ready.startedAt | slow_epoch) and
      (.firstByteAt | slow_epoch) <= ($ready.finishedAt | slow_epoch) and
      (.bytesAtObservationEnd | slow_uint and . > 0 and . < $document.source.bytes) and
      (.progressSamples | slow_uint and . >= 3) and (.progressIncreases | slow_uint and . >= 3) and
      .completedNaturally == false and .clientCancelled == true and
      .cancellationSignal == "TERM" and .curlExitCode == 143 and
      (.downloadedBytes | slow_uint) and .downloadedBytes >= .bytesAtObservationEnd and
      .downloadedBytes < $document.source.bytes and (.partialSHA256 | slow_sha) and
      .partialChecksumVerified == true) and
    .boundedBehavior == {policy:"streaming-transport-backpressure",allResponsesHTTP200:true,
      allFirstBytesObserved:true,sustainedTransferObserved:true,activeAtObservationBoundary:4,
      naturallyCompleted:0,clientCancelled:4,serverInitiatedCloses:0,
      memoryWithinLimit:true,fileDescriptorsConverged:true} and
    (.resourceSnapshots | type == "array" and length > 0 and length <= 256) and
    ($before | length) == 1 and ($warm | length) >= 1 and ($burst | length) >= 1 and ($settle | length) >= 3 and
    ($first | length) == 1 and ($second | length) == 1 and ($observed | length) >= $duration and
    ($cancel | length) == 1 and ($convergence | length) >= 5 and
    all(.resourceSnapshots[]; valid_slow_snapshot($document.apiContainer.id; $before[0].pidStartTicks)) and
    (.resourceSnapshots as $samples | all(range(1; $samples|length);
      ($samples[.].stage | slow_stage_rank) >= ($samples[.-1].stage | slow_stage_rank) and
      $samples[.].startedMonotonicMs >= $samples[.-1].finishedMonotonicMs and
      ($samples[.].capturedAt | slow_epoch) >= ($samples[.-1].capturedAt | slow_epoch))) and
    $before[0].finishedMonotonicMs <= $conditioning.warmupStartedMonotonicMs and
    all($warm[]; .startedMonotonicMs >= $conditioning.warmupStartedMonotonicMs and
      .finishedMonotonicMs <= $conditioning.warmupFinishedMonotonicMs) and
    all($burst[]; .startedMonotonicMs >= $conditioning.connectionBurst.startedMonotonicMs and
      .finishedMonotonicMs <= $conditioning.connectionBurst.finishedMonotonicMs) and
    all($settle[]; .startedMonotonicMs >= $conditioning.settleStartedMonotonicMs and
      .finishedMonotonicMs <= $conditioning.settleFinishedMonotonicMs) and
    ($settle[-3:] | slow_spaced_samples) and ([$settle[-3:][].fdCount] | unique | length) == 1 and
    $fds.baseline == $baseline.fdCount and
    $first[0].startedMonotonicMs >= $ready.startedMonotonicMs and
    $second[0].finishedMonotonicMs <= $ready.finishedMonotonicMs and
    $observed[0].startedMonotonicMs >= $ready.finishedMonotonicMs and
    ($conditioning.warmup.startedAt | slow_epoch) >= ($before[0].capturedAt | slow_epoch) and
    ($conditioning.warmup.finishedAt | slow_epoch) <= ($ready.startedAt | slow_epoch) and
    (.healthyLoad.startedAt | slow_epoch) >= (.observation.startedAt | slow_epoch) and
    ((.healthyLoad.startedAt | slow_epoch) + $duration) <= (.observation.endedAt | slow_epoch) and
    (.healthyLoad.finishedAt | slow_epoch) <= ($cancel[0].capturedAt | slow_epoch) and
    (($first[0] | slow_inbound_inodes) as $a | ($second[0] | slow_inbound_inodes) as $b |
      ([$a[] | select(. as $inode | $b | index($inode))] - ($baseline | slow_owned_socket_inodes) | sort)) ==
      ($ready.trackedSocketInodes | sort) and
    (($first[0] | slow_upstream_inodes) as $a | ($second[0] | slow_upstream_inodes) as $b |
      [$a[] | select(. as $inode | $b | index($inode))] | sort) ==
      ($ready.trackedUpstreamSocketInodes | sort) and
    (($ready.trackedSocketInodes - ($cancel[0] | slow_inbound_inodes)) | length) == 0 and
    (($ready.trackedUpstreamSocketInodes - ($cancel[0] | slow_upstream_inodes)) | length) == 0 and
    (.memoryBytes.baseline | slow_uint) and .memoryBytes.baseline == $before[0].memoryBytes and
    (.memoryBytes.peak | slow_uint) and .memoryBytes.peak >= .memoryBytes.baseline and
    (.memoryBytes.final | slow_uint) and .memoryBytes.final == $convergence[-1].memoryBytes and
    .memoryBytes.peak >= ([.resourceSnapshots[].memoryBytes] | max) and
    .memoryBytes.limit == 268435456 and
    .memoryBytes.peakDelta == (.memoryBytes.peak - .memoryBytes.baseline) and
    .memoryBytes.peakDelta <= .memoryBytes.limit and
    ($fds.baseline | slow_uint) and ($fds.final | slow_uint) and
    $fds.limit == ($fds.baseline + 2) and $fds.final <= $fds.limit and
    $fds.requiredConsecutive == 5 and $fds.achievedConsecutive == 5 and $fds.deadlineMs == 30000 and
    ($fds.convergenceStartedMonotonicMs | slow_uint) and ($fds.convergenceFinishedMonotonicMs | slow_uint) and
    $fds.convergenceStartedMonotonicMs >= $cancel[0].finishedMonotonicMs and
    $fds.convergenceFinishedMonotonicMs >= $fds.convergenceStartedMonotonicMs and
    ($fds.convergenceFinishedMonotonicMs - $fds.convergenceStartedMonotonicMs) <= 30000 and
    all($convergence[]; .startedMonotonicMs >= $fds.convergenceStartedMonotonicMs and
      .finishedMonotonicMs <= $fds.convergenceFinishedMonotonicMs) and
    ($convergence | slow_spaced_samples) and
    $fds.convergenceSamples == [$convergence[].fdCount] and $fds.final == $convergence[-1].fdCount and
    all($convergence[-5:][]; .fdCount <= $fds.limit and
      ((($ready.trackedSocketInodes + $ready.trackedUpstreamSocketInodes + slow_owned_socket_inodes) | length) ==
        (($ready.trackedSocketInodes + $ready.trackedUpstreamSocketInodes + slow_owned_socket_inodes) | unique | length)))
  ) catch false;
