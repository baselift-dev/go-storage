#!/usr/bin/env bash
set -Eeuo pipefail

# Explicit, bounded acceptance-stack regression; never called by unit tests.
# This mutates only the load generator's uniquely named test objects.
repo_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
run_dir=${1:?usage: minio-usage-live-test.sh TERMINAL_RUN_DIR}
[[ "$run_dir" == /* ]] || run_dir=$repo_dir/$run_dir
jq -e '.status == "FAILED" or .status == "PASS" or .status == "STOPPED"' \
  "$run_dir/state.json" >/dev/null
exec 9>/tmp/go-storage-acceptance.lock
flock -n 9 || { printf 'acceptance stack is locked\n' >&2; exit 1; }
export ACCEPTANCE_LOCK_OWNER_PID=$$
output=$(mktemp -d "$repo_dir/artifacts/production-acceptance/minio-usage-live.XXXXXX")
printf 'artifactDir=%s\n' "$output"
load_group=
sampler_group=
cleanup() {
  local rc=$? group
  trap - EXIT INT TERM
  for group in "$sampler_group" "$load_group"; do
    if [[ "$group" =~ ^[0-9]+$ ]] && ((group > 1)); then
      kill -TERM -- "-$group" 2>/dev/null || true
      wait "$group" 2>/dev/null || true
    fi
  done
  exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
compose=(docker compose -p go-storage-acceptance -f "$run_dir/harness/performance/compose.yaml")
tenants=$repo_dir/artifacts/production-acceptance/state/tenants.json
setsid --wait timeout --foreground --signal=TERM --kill-after=5s 210s \
  bash -c 'printf "%s\n" "$$" >"$1"; shift; exec "$@"' _ "$output/load.pid" \
  "$run_dir/harness/bin/storage-load" \
  --endpoints http://127.0.0.1:15100,http://127.0.0.1:15102 --tenants "$tenants" \
  --duration 90s --rps 24 --hot-tenant-fraction 0.70 --hot-key-fraction 0 \
  --payload-sizes 4096,65536,1048576 --report-interval 30s \
  --output "$output/summary.json" --events "$output/events.jsonl" \
  >"$output/load.log" 2>&1 9>&- &
load_group=$!
for _ in {1..100}; do
  [[ ! -s "$output/load.pid" ]] || break
  sleep 0.05
done
read -r load_pid <"$output/load.pid"
kill -0 "$load_pid"
setsid --wait timeout --foreground --signal=TERM --kill-after=5s 240s \
  env ACCEPTANCE_COMPOSE_FILE="$run_dir/harness/performance/compose.yaml" \
  ACCEPTANCE_WATCH_PID="$load_pid" ACCEPTANCE_OUTPUT="$output/resources.jsonl" \
  ACCEPTANCE_FAULT_MARKER="$output/no-fault-marker.json" \
  ACCEPTANCE_TENANTS_FILE="$tenants" \
  ACCEPTANCE_CONTAINER_BASELINE="$run_dir/container-baseline.json" \
  ACCEPTANCE_SAMPLE_INTERVAL=10 ACCEPTANCE_COLLECTION_TIMEOUT_SECONDS=10 \
  "$repo_dir/performance/sample-resources.sh" >"$output/sampler.log" 2>&1 9>&- &
sampler_group=$!
collections_ok=true
for index in {1..30}; do
  if "$repo_dir/performance/minio-usage.sh" --timeout-seconds 10 \
      --diagnostics-file "$output/collection-$index.json" -- "${compose[@]}" \
      >"$output/collection-$index.bytes"; then
    :
  else
    collections_ok=false
  fi
  kill -0 "$load_pid" 2>/dev/null || {
    printf 'load ended before collection %d of 30\n' "$index" >&2
    collections_ok=false
    break
  }
  ((index == 30)) || sleep 2
done
load_rc=0
sampler_rc=0
wait "$load_group" || load_rc=$?
load_group=
wait "$sampler_group" || sampler_rc=$?
sampler_group=
jq -s '.' "$output"/collection-*.json >"$output/collections.json"
jq -n --slurpfile load "$output/summary.json" --slurpfile resources "$output/resources.jsonl" \
  --slurpfile collections "$output/collections.json" \
  --argjson loadRC "$load_rc" --argjson samplerRC "$sampler_rc" --argjson collectionsOK "$collections_ok" \
  '{loadRC:$loadRC,samplerRC:$samplerRC,loadStatus:$load[0].status,
    issued:$load[0].issued,succeeded:$load[0].succeeded,failed:$load[0].failed,
    cleanupFailures:$load[0].cleanupFailures,collections:($collections[0]|length),
    resourceSamples:($resources|length),
    recoveredCollections:([$collections[0][]|select((.attempts|length)>1)]|length),
    maxCollectionDurationMs:([$collections[0][].durationMs]|max),
    pass:($collectionsOK and $loadRC==0 and $samplerRC==0 and $load[0].status=="PASS" and
      $load[0].failed==0 and $load[0].cleanupFailures==0 and
      ($collections[0]|length)==30 and ($resources|length)>=8 and
      all($collections[0][];.status=="PASS" and .exitCode==0 and
        .attempts[-1].stdoutShapeValid==true and .attempts[-1].exitCode==0) and
      all($resources[];(.collectionErrors|length)==0 and .minioCollection.status=="PASS"))}' \
  >"$output/validation.json"
jq . "$output/validation.json"
jq -e '.pass == true' "$output/validation.json" >/dev/null
