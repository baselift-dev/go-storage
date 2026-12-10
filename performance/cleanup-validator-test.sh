#!/usr/bin/env bash
set -Eeuo pipefail
script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
evidence_dir=$script_dir
fixture_root=$(mktemp -d)
trap 'rm -rf -- "$fixture_root"' EXIT
capacity=$fixture_root/capacity
mkdir "$capacity"
jq -n '{percentages:[25,50,75,100,125],peakRPS:40,warmup:"10s",measure:"10s",recovery:"10s"}' \
  >"$capacity/config.json"

# Fresh fixtures using the current required schema; never import an old run or
# old frozen validator to get around cleanup evidence requirements.
for percentage in 25 50 75 100 125; do
  for suffix in warmup measure recovery; do
    stage=$percentage
    [[ "$suffix" == measure ]] || stage=$stage-$suffix
    rps=$((40*percentage/100))
    strict=true
    if [[ "$percentage" == 125 && "$suffix" != recovery ]]; then strict=false; fi
    if [[ "$suffix" == recovery ]]; then
      rps=10
      [[ "$percentage" != 125 ]] || rps=20
    fi
    mkdir "$capacity/$stage"
    jq -n --argjson rps "$rps" --argjson strict "$strict" '
      ($rps*10) as $n | ($n*0.7|floor) as $hot |
      [range(0;8)|"acceptance-0"+tostring] as $names |
      {status:"PASS",interrupted:false,elapsedSeconds:10,
       configuration:{duration:"10s",rps:$rps,hotTenantFraction:0.7,hotKeyFraction:0,
         payloadSizes:[4096,65536,1048576],tenants:$names,
         endpoints:["http://127.0.0.1:15100","http://127.0.0.1:15102"],
         allowErrors:($strict|not),maxErrorRate:(if $strict then 0 else 0.01 end),
         maxDropRate:(if $strict then 0 else 0.01 end)},
       issued:$n,completed:$n,dropped:0,inFlight:0,scheduledTransactions:$n,targetTransactions:$n,
       scheduleRatio:1,achievedTPS:$rps,succeeded:$n,failed:0,errors:0,
       checksumMismatches:0,cleanupFailures:0,cleanupAttempts:$n,cleanupRetries:0,cleanupRecoveries:0,
       errorRate:0,dropRate:0,latencyMs:{count:$n},
       tenants:([range(0;8) as $i |
         (if $i==0 then $hot else
            (($n-$hot)/7|floor)+(if $i <= (($n-$hot)%7) then 1 else 0 end) end) as $count |
         {key:$names[$i],value:{issued:$count,cleanupAttempts:$count,cleanupRetries:0,
           cleanupRecoveries:0}}]|from_entries)}
    ' >"$capacity/$stage/summary.json"
    jq -n '
      {schemaVersion:1,scenario:"queue-snapshot",status:"PASS",capturedAt:"2026-10-13T00:00:00Z",
       limits:{maxCreatedRetry:4096,maxActive:512,maxCompleted:12992,maxArchiveCompleted:196384,
         maxFailedCancelledDeadLetter:0},
       databases:(["control"]+[range(0;8)|"acceptance_tenant_0"+tostring]+["storage_single"] |
         map({database:.,live:{},archive:{},deadLetter:0})),
       totals:{created:0,retry:0,active:0,completed:0,failed:0,cancelled:0,
         archiveCompleted:0,archiveFailed:0,archiveCancelled:0,deadLetter:0}}
    ' >"$capacity/$stage/queue.json"
  done
done

# Exercise the real validate-run function without sourcing the orchestrator,
# acquiring its live mutation lock, or fabricating a complete 24h PASS artifact.
source <(awk '
  /^jq_single_artifact\(\)/ || /^duration_seconds\(\)/ || /^validate_load_summary\(\)/ {copy=1}
  copy {print}
  copy && /^}/ {copy=0}
' "$script_dir/validate-run.sh")
validated_files=0
fail() { printf 'fixture rejected: %s\n' "$*" >&2; }

"$script_dir/validate-capacity.sh" "$capacity" >"$fixture_root/valid.log" 2>&1
validate_load_summary fixture "$capacity/100/summary.json" true 0 0 40 10s
passed=1

check_mutation() {
  local stage=$1 mutation=$2 expect=$3 strict=true rps=40 max_error=0 rc=0
  local original=$fixture_root/pristine.json
  cp "$capacity/$stage/summary.json" "$original"
  jq "$mutation" "$original" >"$capacity/$stage/summary.json"
  if [[ "$stage" == 125 ]]; then strict=false; rps=50; max_error=0.01; fi
  [[ "$stage" != 125-recovery ]] || rps=20
  "$script_dir/validate-capacity.sh" "$capacity" >"$fixture_root/mutation.log" 2>&1 || rc=$?
  if [[ "$expect" == PASS ]]; then
    [[ $rc == 0 ]] || { printf 'capacity rejected valid fixture: %s\n' "$mutation" >&2; exit 1; }
    validate_load_summary fixture "$capacity/$stage/summary.json" "$strict" \
      "$max_error" "$max_error" "$rps" 10s
  else
    [[ $rc != 0 ]] || { printf 'capacity accepted mutation: %s\n' "$mutation" >&2; exit 1; }
    if validate_load_summary fixture "$capacity/$stage/summary.json" "$strict" \
        "$max_error" "$max_error" "$rps" 10s >"$fixture_root/load-mutation.log" 2>&1; then
      printf 'validate-run accepted mutation: %s\n' "$mutation" >&2
      exit 1
    fi
  fi
  cp "$original" "$capacity/$stage/summary.json"
  passed=$((passed+1))
}
retry_mutation='.cleanupAttempts+=1 | .cleanupRetries=1 | .cleanupRecoveries=1 |
  .tenants["acceptance-00"].cleanupAttempts+=1 |
  .tenants["acceptance-00"].cleanupRetries=1 | .tenants["acceptance-00"].cleanupRecoveries=1'
check_mutation 100 "$retry_mutation" FAIL
check_mutation 125-recovery "$retry_mutation" FAIL
check_mutation 125 "$retry_mutation" PASS
for stage in 100 125; do
  for mutation in \
    'del(.cleanupRetries)' 'del(.cleanupAttempts)' 'del(.cleanupRecoveries)' \
    'del(.tenants["acceptance-00"].cleanupRetries)' \
    '.cleanupRetries=-1' '.cleanupRetries=0.5' \
    '.tenants["acceptance-00"].cleanupRetries=1' \
    '.cleanupRecoveries=1'; do
    check_mutation "$stage" "$mutation" FAIL
  done
done
printf 'cleanup-validator-test: PASS (%d current-schema fixtures; both actual validators; no Docker/lock)\n' "$passed"
