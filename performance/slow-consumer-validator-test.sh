#!/usr/bin/env bash
set -Eeuo pipefail
[[ $# == 0 ]] || { echo 'Usage: bash performance/slow-consumer-validator-test.sh' >&2; exit 2; }
script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
evidence_dir=$script_dir
fixture_dir=$(mktemp -d /tmp/go-storage-slow-validator-test.XXXXXX)
trap 'rm -rf -- "$fixture_dir"' EXIT
fixture=$fixture_dir/slow-consumer.json
pristine=$fixture_dir/pristine.json

# Use both validators' real entry functions and real single-document readers.
# Never source complete validators: their top-level code handles live evidence.
formal_source=$(awk '
  /^jq_single_artifact\(\)/ || /^require_json\(\)/ || /^validate_slow_consumer\(\)/ {copy=1}
  copy {print}
  copy && /^}/ {copy=0}
' "$script_dir/validate-run.sh")
scenario_source=$(awk '
  /^require_json\(\)/ || /^validate_slow_consumer\(\)/ {copy=1}
  copy {print}
  copy && /^}/ {copy=0}
' "$script_dir/validate-scenarios.sh")
[[ "$formal_source" == *'valid_slow_consumer(30)'* &&
   "$scenario_source" == *'valid_slow_consumer($duration)'* &&
   "$formal_source" == *'expected exactly one JSON document'* &&
   "$scenario_source" == *'expected exactly one JSON document'* ]] || {
  printf 'slow-consumer-validator-test: real entry extraction failed\n' >&2
  exit 1
}
run_formal() (
  validated_files=0
  fail() { printf '%s\n' "$*" >&2; return 1; }
  source <(printf '%s\n' "$formal_source")
  validate_slow_consumer fixture "$fixture"
)
run_scenarios() (
  validated=0
  die() { printf '%s\n' "$*" >&2; exit 1; }
  source <(printf '%s\n' "$scenario_source")
  validate_slow_consumer "$fixture" "${1:-30}"
)
make_fixture() {
  jq -n --argjson duration "$1" '
    def timestamp($ms): ("2026-10-14T12:00:00Z" | fromdateiso8601) + ($ms/1000|floor) | todateiso8601;
    ("a" * 64) as $container |
    def config:
      {endpoints:["http://127.0.0.1:15100","http://127.0.0.1:15102"],
       tenants:[range(0;8)|"acceptance-0"+tostring],duration:(($duration|tostring)+"s"),
       rps:20,seed:20261014,hotTenantFraction:0.7,hotKeyFraction:0,payloadSizes:[4096,65536],
       allowErrors:false,maxErrorRate:0,maxDropRate:0};
    def healthy($id; $start):
      (20*$duration) as $n |
      {status:"PASS",runId:$id,startedAt:timestamp($start),finishedAt:timestamp($start+$duration*1000),
       elapsedSeconds:$duration,interrupted:false,configuration:config,
       issued:$n,scheduledTransactions:$n,targetTransactions:$n,scheduleRatio:1,
       completed:$n,succeeded:$n,inFlight:0,failed:0,dropped:0,errors:0,errorRate:0,dropRate:0,
       checksumMismatches:0,cleanupFailures:0,
       tenants:([range(0;8) as $i |
         (($n/8|floor) + (if $i < ($n%8) then 1 else 0 end)) as $issued |
         {key:("acceptance-0"+($i|tostring)),value:{issued:$issued,completed:$issued,succeeded:$issued,
           inFlight:0,failed:0,dropped:0,errors:0,checksumMismatches:0,cleanupFailures:0}}] | from_entries)};
    def descriptors($stage; $slow):
      [{fd:0,kind:"file",identity:"-"},{fd:1,kind:"pipe",identity:"101"},
       {fd:2,kind:"anonymous",identity:"-"},{fd:3,kind:"socket",identity:"200"},
       {fd:4,kind:"socket",identity:"201"},{fd:5,kind:"socket",identity:"202"}] +
      (if $stage == "pre-warmup" then [] else
        [{fd:6,kind:"socket",identity:"300"},{fd:7,kind:"socket",identity:"301"}] end) +
      (if $slow then [range(0;4) | {fd:(8+.),kind:"socket",identity:((401+.)|tostring)}] +
        [range(0;4) | {fd:(12+.),kind:"socket",identity:((501+.)|tostring)}] else [] end);
    def snapshot($stage; $ms; $slow):
      descriptors($stage;$slow) as $fds |
      {stage:$stage,containerID:$container,pidStartTicks:"123456",capturedAt:timestamp($ms),
       startedMonotonicMs:$ms,finishedMonotonicMs:($ms+100),
       memoryBytes:(if $stage == "pre-warmup" then 1048576 else 2097152 end),
       fdCount:($fds|length),descriptors:$fds,
       sockets:[$fds[]|select(.kind=="socket")|
         {family:4,fd:.fd,inode:.identity,
          local:(if .identity=="200" or ((.identity|tonumber)>=401 and (.identity|tonumber)<=404) then "00000000:1388" else "0500CE0A:ABCD" end),
          remote:(if .identity=="200" then "00000000:0000" elif (.identity|tonumber)>=501 then "0600CE0A:2328"
            elif (.identity|tonumber)>=401 then "0100007F:ABCD" else "0400CE0A:1538" end),
          state:(if .identity=="200" then "0A" else "01" end)}]};
    (2000 + $duration*1000) as $warmEnd |
    ($warmEnd + 1000) as $settleStart |
    ($settleStart + 3000) as $readyStart |
    ($readyStart + 3000) as $observationStart |
    ($observationStart + $duration*1000) as $observationEnd |
    ($observationEnd + 1000) as $cancel |
    ([snapshot("pre-warmup";1000;false)] +
     [range(0;$duration)|snapshot("warmup";(2000+.*1000);false)] +
     [snapshot("connection-warmup";($warmEnd+200);false)] +
     [range(0;3)|snapshot("baseline-settle";($settleStart+.*1000);false)] +
     [snapshot("readiness-first";($readyStart+1000);true),
      snapshot("readiness-second";($readyStart+2000);true)] +
     [range(0;$duration)|snapshot("observation";($observationStart+.*1000);true)] +
     [snapshot("before-cancellation";$cancel;true)] +
     [range(1;6)|snapshot("fd-convergence";($cancel+.*1000);false)]) as $resources |
    {schemaVersion:3,scenario:"slow-consumer",status:"PASS",prematureConsumerExits:0,
     source:{bytes:33554432,sha256:("b"*64)},consumers:4,perConsumerRate:"64k",rateLimitBytesPerSecond:65536,
     apiContainer:{requestedName:"go-storage-acceptance-api-a-1",name:"go-storage-acceptance-api-a-1",
       id:$container,imageID:("sha256:"+("c"*64)),project:"go-storage-acceptance",service:"api-a",running:true},
     apiBinding:{url:"http://127.0.0.1:15100",port:15100,publishedPort:15100,
       publishedAddress:"127.0.0.1:15100",service:"api-a",containerPort:5000,containerID:$container},
     observation:{startedAt:timestamp($observationStart),endedAt:timestamp($observationEnd),durationSeconds:$duration},
     consumerEvidence:[range(1;5)|{index:.,httpStatus:200,responseHeadersReceived:true,
       firstByteAt:timestamp($readyStart),bytesAtObservationEnd:655360,progressSamples:$duration,
       progressIncreases:$duration,completedNaturally:false,clientCancelled:true,cancellationSignal:"TERM",
       curlExitCode:143,downloadedBytes:720896,partialSHA256:("d"*64),partialChecksumVerified:true}],
     boundedBehavior:{policy:"streaming-transport-backpressure",allResponsesHTTP200:true,
       allFirstBytesObserved:true,sustainedTransferObserved:true,activeAtObservationBoundary:4,
       naturallyCompleted:0,clientCancelled:4,serverInitiatedCloses:0,
       memoryWithinLimit:true,fileDescriptorsConverged:true},
     memoryBytes:{baseline:1048576,peak:2097152,final:2097152,peakDelta:1048576,limit:268435456},
     fileDescriptors:{baseline:8,final:8,limit:10,convergenceSamples:[8,8,8,8,8],requiredConsecutive:5,
       achievedConsecutive:5,convergenceStartedMonotonicMs:($cancel+200),
       convergenceFinishedMonotonicMs:($cancel+5200),deadlineMs:30000},
     preconditioning:{policy:"fixed-profile-warmup",seed:20261014,warmup:healthy("warmup";2000),
       warmupStartedMonotonicMs:2000,warmupFinishedMonotonicMs:$warmEnd,baselineStableSamples:3,
       connectionBurst:{startedMonotonicMs:$warmEnd,finishedMonotonicMs:($warmEnd+800),deadlineMs:15000,
         concurrency:4,attempts:1,results:[range(1;5)|{index:.,httpStatus:200,curlExitCode:0,
           launchedMonotonicMs:($warmEnd+.*10),finishedMonotonicMs:($warmEnd+500),
           bytes:33554432,sha256:("b"*64)}]},
       settleStartedMonotonicMs:$settleStart,settleFinishedMonotonicMs:($settleStart+2200),settleDeadlineMs:10000},
     readiness:{startedAt:timestamp($readyStart),finishedAt:timestamp($readyStart+2200),
       startedMonotonicMs:$readyStart,finishedMonotonicMs:($readyStart+2200),deadlineMs:10000,
       trackedSocketInodes:["401","402","403","404"],trackedUpstreamSocketInodes:["501","502","503","504"]},
     resourceSnapshots:$resources,healthyLoad:healthy("healthy";$observationStart)}
  '
}
make_fixture 30 >"$pristine"
cases=0
checks=0
failures=0
check_fixture() {
  local label=$1 expected=$2 validator actual
  cases=$((cases + 1))
  for validator in formal scenarios; do
    if "run_$validator" >"$fixture_dir/$validator.stdout" 2>"$fixture_dir/$validator.stderr"; then actual=PASS; else actual=FAIL; fi
    checks=$((checks + 1))
    if [[ "$actual" != "$expected" ]]; then
      printf 'FAIL: %s %s expected=%s actual=%s\n' "$validator" "$label" "$expected" "$actual" >&2
      sed -n '1,3p' "$fixture_dir/$validator.stderr" >&2
      failures=$((failures + 1))
    fi
  done
}
mutation() {
  local label=$1 expected=$2 filter=$3
  jq 'def stage_index($stage; $n): (.resourceSnapshots|to_entries|map(select(.value.stage==$stage)))[$n].key;
    '"$filter" "$pristine" >"$fixture"
  check_fixture "$label" "$expected"
}
mutation pristine PASS '.'
mutation reordered-tracked-set PASS '.readiness.trackedSocketInodes |= reverse'
mutation upstream-reuses-baseline-transport PASS '
  (.resourceSnapshots[]|select(.stage=="baseline-settle")) |=
    (.descriptors += [range(0;4)|{fd:(12+.),kind:"socket",identity:((501+.)|tostring)}] | .fdCount+=4) |
  .fileDescriptors.baseline=12 | .fileDescriptors.limit=14'
mutation bounded-unrelated-fd-jitter PASS '
  (.resourceSnapshots[]|select(.stage=="fd-convergence")) |=
    (.descriptors += [{fd:90,kind:"file",identity:"-"}] | .fdCount+=1) |
  .fileDescriptors.convergenceSamples=[9,9,9,9,9] | .fileDescriptors.final=9'
mutation zero-healthy-requests FAIL '.healthyLoad |= (.issued=0|.completed=0|.succeeded=0|.targetTransactions=0|.scheduledTransactions=0)'
for branch in healthyLoad preconditioning.warmup; do
  for filter in \
    '.status="FAILED"' '.interrupted=true' '.issued=599' '.completed=599' '.succeeded=599' \
    '.scheduledTransactions=599' '.targetTransactions=599' '.scheduleRatio=0.99' \
    '.failed=1' '.dropped=1' '.errors=1' '.checksumMismatches=1' '.cleanupFailures=1' '.inFlight=1' \
    '.configuration.rps=19' '.configuration.seed=7' '.configuration.hotTenantFraction=0.5' \
    '.configuration.payloadSizes=[4096]' '.configuration.endpoints|=reverse' \
    '.configuration.tenants|=.[0:7]' '.configuration.allowErrors=true' '.configuration.maxErrorRate=0.01' \
    '.configuration.duration="15s"' '.configuration.burstRps=40' \
    '.tenants["acceptance-00"].issued=0' 'del(.tenants["acceptance-07"])' \
    '.tenants["acceptance-01"].cleanupFailures=1' '.elapsedSeconds=1' '.runId=""'; do
    mutation "$branch:$filter" FAIL ".$branch |= ($filter)"
  done
done
for filter in \
  '.schemaVersion=2' '.status="FAILED"' '.consumers=3' '.perConsumerRate="128k"' \
  '.collectionErrors=["uncollected evidence"]' \
  '.source.bytes=1' '.apiContainer.running=false' '.apiContainer.id="invalid"' \
  '.apiBinding.containerID=("d"*64)' '.apiBinding.url="http://127.0.0.1:15102"' \
  '.preconditioning.policy="adapt-until-pass"' '.preconditioning.seed=1' \
  '.preconditioning.warmup.runId=.healthyLoad.runId' '.preconditioning.baselineStableSamples=2' \
  '.preconditioning.settleDeadlineMs=30000' '.preconditioning.settleFinishedMonotonicMs+=10000' \
  '.preconditioning.warmupFinishedMonotonicMs=.preconditioning.warmupStartedMonotonicMs' \
  '.preconditioning.warmup.configuration.extra="different"' \
  '.preconditioning.connectionBurst.concurrency=3' '.preconditioning.connectionBurst.deadlineMs=30000' \
  '.preconditioning.connectionBurst.attempts=2' '.preconditioning.connectionBurst.results[0].curlExitCode=28' \
  '.preconditioning.connectionBurst.results[0].finishedMonotonicMs=.preconditioning.connectionBurst.results[3].launchedMonotonicMs' \
  '.preconditioning.connectionBurst.results[0].launchedMonotonicMs=0' \
  '.preconditioning.connectionBurst.finishedMonotonicMs+=15000' \
  '.preconditioning.connectionBurst.results[0].httpStatus=500' \
  '.preconditioning.connectionBurst.results[0].bytes=33554431' \
  '.preconditioning.connectionBurst.results[0].sha256=("a"*64)' \
  '.preconditioning.connectionBurst.results[1].index=1' \
  '.readiness.deadlineMs=20000' '.readiness.finishedMonotonicMs+=10000' \
  '.readiness.trackedSocketInodes|=.[0:3]' '.readiness.trackedSocketInodes[3]="401"' \
  '.readiness.trackedSocketInodes[3]="999"' '.readiness.trackedSocketInodes[3]=404' \
  '.readiness.trackedUpstreamSocketInodes|=.[0:3]' '.readiness.trackedUpstreamSocketInodes[3]="501"' \
  '.readiness.trackedUpstreamSocketInodes[3]="999"' '.readiness.trackedUpstreamSocketInodes[3]="401"' \
  '.consumerEvidence[0].firstByteAt="2026-10-14T11:59:59Z"' \
  '.consumerEvidence[0].firstByteAt=.observation.endedAt' \
  '.consumerEvidence[0].progressIncreases=2' '.consumerEvidence[0].curlExitCode=0' \
  '.consumerEvidence[0].downloadedBytes=.source.bytes' '.consumerEvidence[0].partialChecksumVerified=false' \
  '.memoryBytes.baseline=2097152' '.memoryBytes.peak=1048576' '.memoryBytes.final=1' \
  '.memoryBytes.limit+=1' '.memoryBytes.peakDelta=1' \
  '.fileDescriptors.baseline=8.5' '.fileDescriptors.limit=12' '.fileDescriptors.final=7' \
  '.fileDescriptors.requiredConsecutive=4' '.fileDescriptors.achievedConsecutive=4' \
  '.fileDescriptors.deadlineMs=60000' '.fileDescriptors.convergenceFinishedMonotonicMs+=30000' \
  '.fileDescriptors.convergenceSamples=[8,8,8,8]' '.fileDescriptors.convergenceSamples[0]=9' \
  '.resourceSnapshots[0].containerID=("b"*64)' '.resourceSnapshots[1].pidStartTicks="123457"' \
  '.resourceSnapshots[0].memoryBytes=1.5' '.resourceSnapshots[0].fdCount+=1' \
  '.resourceSnapshots[0].descriptors[0].fd=-1' '.resourceSnapshots[0].descriptors[0].kind="unknown"' \
  '.resourceSnapshots[0].descriptors[0].identity="101"' \
  '.resourceSnapshots[0].sockets[0].inode="999"' '.resourceSnapshots[0].sockets[0].family=5' \
  '.resourceSnapshots[0].sockets[0].local="malformed"' '.resourceSnapshots[0].sockets[0].state="ZZ"' \
  '.resourceSnapshots[0].finishedMonotonicMs-=1000' \
  '.resourceSnapshots[0].finishedMonotonicMs+=3000' \
  '.resourceSnapshots[0].capturedAt="2026-02-30T00:00:00Z"' \
  '.resourceSnapshots[1].stage="unknown"'; do
  mutation "$filter" FAIL "$filter"
done
for key in preconditioning readiness resourceSnapshots fileDescriptors healthyLoad; do
  mutation "missing-$key" FAIL "del(.$key)"
  mutation "null-$key" FAIL ".$key=null"
done
for stage in pre-warmup warmup connection-warmup baseline-settle readiness-first readiness-second observation before-cancellation fd-convergence; do
  mutation "missing-stage:$stage" FAIL ".resourceSnapshots |= map(select(.stage != \"$stage\"))"
done
mutation nonconsecutive-baseline FAIL '
  stage_index("baseline-settle";1) as $i | .resourceSnapshots[$i].fdCount+=1'
mutation unstable-baseline-descriptors FAIL '
  stage_index("baseline-settle";1) as $i | .resourceSnapshots[$i] |=
    (.descriptors += [{fd:99,kind:"file",identity:"-"}] | .fdCount+=1)'
mutation snapshots-out-of-order FAIL '.resourceSnapshots as $original | .resourceSnapshots[1]=$original[2] | .resourceSnapshots[2]=$original[1]'
mutation convergence-not-spaced FAIL '
  stage_index("fd-convergence";1) as $i | .resourceSnapshots[$i] |=
    (.startedMonotonicMs-=500 | .finishedMonotonicMs-=500)'
mutation four-only-converged-samples FAIL '
  stage_index("fd-convergence";0) as $i | .resourceSnapshots[$i] |=
    (.descriptors += [range(90;93)|{fd:.,kind:"file",identity:"-"}] | .fdCount+=3) |
  .fileDescriptors.convergenceSamples[0]=11'
mutation retained-socket-hidden-from-tcp FAIL '
  (.resourceSnapshots[]|select(.stage=="fd-convergence")) |=
    (.descriptors += [{fd:90,kind:"socket",identity:"401"}] | .fdCount+=1) |
  .fileDescriptors.convergenceSamples=[9,9,9,9,9] | .fileDescriptors.final=9'
mutation retained-upstream-hidden-from-tcp FAIL '
  (.resourceSnapshots[]|select(.stage=="fd-convergence")) |=
    (.descriptors += [{fd:90,kind:"socket",identity:"501"}] | .fdCount+=1) |
  .fileDescriptors.convergenceSamples=[9,9,9,9,9] | .fileDescriptors.final=9'
mutation readiness-only-one-snapshot FAIL '
  (.resourceSnapshots[]|select(.stage=="readiness-second")|.sockets[]) |=
    (if .inode=="404" then .state="08" else . end)'
mutation tracked-already-owned-at-baseline FAIL '
  (.resourceSnapshots[]|select(.stage=="baseline-settle")) |=
    (.descriptors += [{fd:90,kind:"socket",identity:"401"}] | .fdCount+=1) |
  .fileDescriptors.baseline=9 | .fileDescriptors.limit=11'
mutation tracked-gone-before-cancellation FAIL '
  (.resourceSnapshots[]|select(.stage=="before-cancellation")|.sockets[]) |=
    (if .inode=="404" then .state="08" else . end)'
mutation upstream-gone-before-cancellation FAIL '
  (.resourceSnapshots[]|select(.stage=="before-cancellation")|.sockets[]) |=
    (if .inode=="504" then .state="08" else . end)'
mutation healthy-load-runs-after-observation FAIL '
  .healthyLoad.startedAt="2026-10-14T12:05:00Z" | .healthyLoad.finishedAt="2026-10-14T12:05:30Z"'
mutation warmup-runs-after-readiness FAIL '
  .preconditioning.warmup.startedAt="2026-10-14T12:05:00Z" |
  .preconditioning.warmup.finishedAt="2026-10-14T12:05:30Z"'
mutation warmup-hidden-memory-spike FAIL '
  stage_index("warmup";0) as $i | .resourceSnapshots[$i].memoryBytes=300000000'
mutation peak-memory-over-limit FAIL '.memoryBytes.peak=300000000|.memoryBytes.peakDelta=(.memoryBytes.peak-.memoryBytes.baseline)'

jq -s '.[]' "$pristine" "$pristine" >"$fixture"
check_fixture multiple-json-documents FAIL
jq -s 'false,.[0]' "$pristine" >"$fixture"
check_fixture hidden-failed-json-document FAIL
printf '{' >"$fixture"
check_fixture truncated-json FAIL
: >"$fixture"
check_fixture empty-artifact FAIL

make_fixture 15 >"$fixture"
cases=$((cases + 1))
checks=$((checks + 2))
if ! run_scenarios 15; then failures=$((failures + 1)); printf 'FAIL: smoke 15-second fixture\n' >&2; fi
if run_formal >"$fixture_dir/formal.stdout" 2>"$fixture_dir/formal.stderr"; then
  failures=$((failures + 1)); printf 'FAIL: formal accepted smoke duration\n' >&2
fi
printf 'slow-consumer-validator-test: fixtures=%s checks=%s failures=%s\n' "$cases" "$checks" "$failures"
((failures == 0))
