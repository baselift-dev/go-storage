#!/usr/bin/env bash
set -euo pipefail

input=${1:?Usage: validate-pre-soak-watchdog.sh INPUT.jsonl OUTPUT.json}
output=${2:?Usage: validate-pre-soak-watchdog.sh INPUT.jsonl OUTPUT.json}
minimum_samples=1400
minimum_coverage=7400
maximum_gap=15

[[ -s "$input" ]] || { echo "watchdog evidence is missing: $input" >&2; exit 1; }
[[ "$minimum_samples" =~ ^[1-9][0-9]*$ ]] || { echo "minimum samples must be positive" >&2; exit 2; }
[[ "$minimum_coverage" =~ ^[1-9][0-9]*$ ]] || { echo "minimum coverage must be positive" >&2; exit 2; }
[[ "$maximum_gap" =~ ^[1-9][0-9]*$ ]] || { echo "maximum gap must be positive" >&2; exit 2; }

physical_lines=$(awk 'END {print NR+0}' "$input")
result=$(jq -sce --argjson minimumSamples "$minimum_samples" \
  --argjson minimumCoverageSeconds "$minimum_coverage" --argjson maximumGapSeconds "$maximum_gap" '
  def epoch: fromdateiso8601;
  def service_set:
    ([.[].service] | sort) ==
      (["postgres","minio","iceberg-rest","api-a","api-b","single","worker"] | sort);
  def expected_databases:
    (["control","acceptance_tenant_00","acceptance_tenant_01","acceptance_tenant_02",
      "acceptance_tenant_03","acceptance_tenant_04","acceptance_tenant_05",
      "acceptance_tenant_06","acceptance_tenant_07","storage_single"] | sort);
  def queue_collection_shape:
    . as $sample | $sample.queueCollection as $collection |
    ($collection | type == "object") and
    ($collection | keys | sort) ==
      (["status","errorClass","startedAt","endedAt","durationMs","timeoutSeconds",
        "statementTimeoutMs","lockTimeoutMs","parallelism","exitCode","validationExitCode",
        "expectedRows","observedRows","expectedDatabases","observedDatabases",
        "failedDatabases","stderrTail"] | sort) and
    ($collection.startedAt | type == "string" and (try fromdateiso8601 catch null) != null) and
    ($collection.endedAt | type == "string" and (try fromdateiso8601 catch null) != null) and
    ($collection.endedAt | fromdateiso8601) >= ($collection.startedAt | fromdateiso8601) and
    ($collection.durationMs | type == "number" and floor == . and . >= 0 and . < 5000) and
    $collection.timeoutSeconds == 10 and $collection.statementTimeoutMs == 5000 and
    $collection.lockTimeoutMs == 1000 and $collection.parallelism == 4 and
    $collection.expectedRows == 10 and $collection.expectedDatabases == expected_databases and
    ($collection.stderrTail | type == "string" and length <= 4096) and
    if $sample.queueDatabases == null or $sample.queueTotals == null then
      $sample.queueDatabases == null and $sample.queueTotals == null and
      $sample.faultMarker.activeDependencies[0] == "postgres" and
      $collection.status == "SKIPPED_POSTGRES_FAULT" and $collection.errorClass == null and
      $collection.exitCode == null and $collection.validationExitCode == null and
      $collection.observedRows == 0 and $collection.observedDatabases == [] and
      $collection.failedDatabases == [] and $collection.stderrTail == ""
    else
      $collection.status == "PASS" and $collection.errorClass == null and
      $collection.exitCode == 0 and $collection.validationExitCode == 0 and
      $collection.observedRows == 10 and
      $collection.observedDatabases == expected_databases and
      $collection.failedDatabases == [] and $collection.stderrTail == ""
    end;
  def queue_shape($limits):
    . as $sample |
    $sample.queueLimits == $limits and ($sample | queue_collection_shape) and
    if $sample.queueDatabases == null or $sample.queueTotals == null then
      $sample.queueDatabases == null and $sample.queueTotals == null and
      $sample.faultMarker.activeDependencies[0] == "postgres"
    else
      ($sample.queueDatabases | type == "array" and length == 10) and
      ([$sample.queueDatabases[].database] | sort) ==
        expected_databases and
      all($sample.queueDatabases[];
        (keys | sort) == (["database","created","retry","active","completed","failed",
          "cancelled","archiveCompleted","archiveFailed","archiveCancelled","deadLetter"] | sort) and
        all(.[] | select(type != "string"); type == "number" and . >= 0)) and
      ($sample.queueDatabases | reduce .[] as $database
        ({created:0,retry:0,active:0,completed:0,failed:0,cancelled:0,
          archiveCompleted:0,archiveFailed:0,archiveCancelled:0,deadLetter:0};
         .created += $database.created | .retry += $database.retry |
         .active += $database.active | .completed += $database.completed |
         .failed += $database.failed | .cancelled += $database.cancelled |
         .archiveCompleted += $database.archiveCompleted |
         .archiveFailed += $database.archiveFailed |
         .archiveCancelled += $database.archiveCancelled |
         .deadLetter += $database.deadLetter)) == $sample.queueTotals and
      ($sample.queueTotals.created + $sample.queueTotals.retry) <= $limits.maxCreatedRetry and
      $sample.queueTotals.active <= $limits.maxActive and
      $sample.queueTotals.completed <= $limits.maxCompleted and
      $sample.queueTotals.archiveCompleted <= $limits.maxArchiveCompleted and
      ($sample.queueTotals.failed + $sample.queueTotals.cancelled +
       $sample.queueTotals.archiveFailed + $sample.queueTotals.archiveCancelled +
       $sample.queueTotals.deadLetter) == $limits.maxFailedCancelledDeadLetter
    end;
  . as $samples |
  ($samples | map(.timestamp | epoch)) as $times |
  ([$samples[] | select(.queueCollection.status == "PASS") |
    .queueCollection.durationMs] | sort) as $queueDurations |
  ($samples[0].queueLimits) as $queueLimits |
  ($samples[0].containerStates |
    map({key:.service,value:{containerID,restartCount}}) | from_entries) as $baseline |
  {
    schemaVersion:1,
    scenario:"pre-soak-watchdog",
    status:(if
      ($samples|length) >= $minimumSamples and
      ($times[-1]-$times[0]) >= $minimumCoverageSeconds and
      (reduce range(1;($times|length)) as $index
        (0; ([.,($times[$index]-$times[$index-1])] | max))) <= $maximumGapSeconds and
      (reduce $times[] as $time ({ok:true,previous:null};
        .ok = (.ok and (.previous == null or $time > .previous)) | .previous=$time) | .ok) and
      $samples[0].faultMarker == null and
      $queueLimits.maxCreatedRetry == 4096 and $queueLimits.maxActive == 512 and
      ($queueLimits.maxCompleted | type == "number" and . >= 0 and floor == .) and
      ($queueLimits.maxArchiveCompleted | type == "number" and . >= 0 and floor == .) and
      $queueLimits.maxFailedCancelledDeadLetter == 0 and
      all($samples[0].containerStates[];
        .status == "running" and .running == true and .paused == false and .dead == false and
        (.health == null or .health == "healthy")) and
      ($queueDurations | length) > 0 and
      $queueDurations[-1] < 5000 and
      $queueDurations[((($queueDurations|length)-1) * 0.99 | floor)] < 2000 and
      all($samples[]; . as $sample |
        ($sample | type == "object") and $sample.schemaVersion == 2 and $sample.status == "PASS" and
        $sample.minFreeBytes == 5368709120 and $sample.errors == [] and
        ($sample.filesystems | type == "array" and length == 1 and
          ([.[].device] | length) == ([.[].device] | unique | length) and
          [.[].label] == ["workspace"] and
          all(.[]; . as $filesystem |
            ($filesystem.label == "workspace" or $filesystem.label == "docker-root") and
            ($filesystem.path | type == "string" and length > 0) and
            ($filesystem.device | type == "string" and length > 0) and
            ($filesystem.totalBytes | type == "number" and . > 0) and
            ($filesystem.usedBytes | type == "number" and . >= 0) and
            $filesystem.usedBytes <= $filesystem.totalBytes and
            ($filesystem.availableBytes | type == "number" and . >= 5368709120) and
            ($filesystem.availableInodes | type == "number" and . > 0))) and
        ($sample.containerStates | type == "array" and length == 7 and service_set) and
        ($sample | queue_shape($queueLimits)) and
        all($sample.containerStates[];
          (.containerID | type == "string" and test("^[0-9a-f]{64}$")) and
          (.restartCount | type == "number" and floor == . and . >= 0) and
          .containerID == $baseline[.service].containerID and
          .restartCount == $baseline[.service].restartCount and
          .oomKilled == false and
          ((.status == "running" and .running == true and .paused == false and .dead == false and
            (.health == null or .health == "healthy")) or
           ($sample.faultMarker.activeDependencies[0] == .service))) and
        ($sample.faultMarker == null or
          (($sample.faultMarker | keys | sort) ==
             (["activeDependencies","owner","pid","startedAt"] | sort) and
           ($sample.faultMarker.activeDependencies | type == "array" and length == 1) and
           (($sample.faultMarker.owner == "fault-postgres-s3" and
              ($sample.faultMarker.activeDependencies[0] == "postgres" or
               $sample.faultMarker.activeDependencies[0] == "minio")) or
            ($sample.faultMarker.owner == "iceberg-delete-reconcile" and
             $sample.faultMarker.activeDependencies[0] == "iceberg-rest")) and
           ($sample.faultMarker.startedAt | type == "string" and
             (try fromdateiso8601 catch null) != null and
             fromdateiso8601 <= ($sample.timestamp | fromdateiso8601)) and
           ($sample.faultMarker.pid | type == "number" and floor == . and . > 1))))
    then "PASS" else "FAIL" end),
    samples:($samples|length),
    firstTimestamp:$samples[0].timestamp,
    lastTimestamp:$samples[-1].timestamp,
    coverageSeconds:($times[-1]-$times[0]),
    maxGapSeconds:(reduce range(1;($times|length)) as $index
      (0; ([.,($times[$index]-$times[$index-1])] | max))),
    minimumSamples:$minimumSamples,
    minimumCoverageSeconds:$minimumCoverageSeconds,
    maximumGapSeconds:$maximumGapSeconds,
    queueLimits:$queueLimits,
    queueCollectionP99Ms:$queueDurations[((($queueDurations|length)-1) * 0.99 | floor)],
    queueCollectionMaxMs:$queueDurations[-1],
    minimumObservedFreeBytes:([$samples[].filesystems[].availableBytes] | min),
    faultSamples:([$samples[] | select(.faultMarker != null)] | length)
  }
' "$input") || { echo "watchdog JSONL is malformed" >&2; exit 1; }

[[ $(jq -r '.samples' <<<"$result") == "$physical_lines" ]] || {
  echo "watchdog physical/JSON line count mismatch" >&2
  exit 1
}
printf '%s\n' "$result" | jq . >"$output"
jq -e '.status == "PASS"' "$output" >/dev/null
