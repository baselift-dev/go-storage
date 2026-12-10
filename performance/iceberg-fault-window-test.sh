#!/usr/bin/env bash
set -Eeuo pipefail
script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
evidence_dir=$script_dir
fixture_root=$(mktemp -d "${TMPDIR:-/tmp}/iceberg-fault-window-test.XXXXXX")
fixture=$fixture_root/catalog.json
trap 'rm -f -- "$fixture" "$fixture_root/rejected.log"; rmdir -- "$fixture_root"' EXIT

# Extract the production single-document reader, Catalog expectation producer,
# and downstream observer matcher. Do not source validator top-level code, take
# the acceptance lock, or fabricate an authoritative final-evidence artifact.
reader_source=$(awk '
  /^jq_single_artifact\(\)/ {copy=1}
  copy {print}
  copy && /^}/ {exit}
' "$script_dir/validate-run.sh")
expectation_filter=$(awk '
  /^    if expectation=\$\(jq_single_artifact -L / {copy=1; next}
  copy && /^      \047 "\$current\/catalog.json"/ {exit}
  copy {print}
' "$script_dir/validate-run.sh")
matcher_source=$(awk '
  /^  if resource_fault_coverage=\$\(jq / {found=1}
  found && /include "acceptance-evidence";/ {copy=1}
  copy && /^      \. as \$observations/ {exit}
  copy {print}
' "$script_dir/validate-run.sh")
[[ "$reader_source" == *'jq_single_artifact()'* &&
   "$expectation_filter" == *'windowStart:'* && "$expectation_filter" == *'windowEnd:'* &&
   "$matcher_source" == *'def matches('* ]] || {
  printf 'FAIL: source extraction failed\n' >&2
  exit 1
}
source <(printf '%s\n' "$reader_source")
passed=0
report() { passed=$((passed + 1)); printf 'PASS: %s\n' "$1"; }
build_expectation() {
  jq_single_artifact -L "$evidence_dir" -ce --argjson round 7 "$expectation_filter" "$fixture"
}
write_timeline() {
  jq -n --arg started "$1" --arg completed "$2" \
    '{timeline:{startedAt:$started,completedAt:$completed}}' >"$fixture"
}
check_window() {
  local label=$1 started=$2 completed=$3 want_start=$4 want_end=$5 before after
  write_timeline "$started" "$completed"
  before=$(sha256sum "$fixture")
  expectation=$(build_expectation)
  after=$(sha256sum "$fixture")
  [[ "$before" == "$after" ]]
  jq -L "$script_dir" -ne --argjson got "$expectation" --arg start "$want_start" \
    --arg end "$want_end" --arg originalStart "$started" --arg originalEnd "$completed" '
      include "iceberg-ownership";
      ($originalStart | iceberg_ownership_epoch) as $originalStartEpoch |
      ($originalEnd | iceberg_ownership_epoch) as $originalEndEpoch |
      ($got.windowStart | fromdateiso8601) as $startEpoch |
      ($got.windowEnd | fromdateiso8601) as $endEpoch |
      $got == {round:7,dependency:"iceberg-rest",owner:"iceberg-delete-reconcile",
        windowStart:$start,windowEnd:$end} and
      ($originalStartEpoch - $startEpoch) >= 0 and
      ($originalStartEpoch - $startEpoch) < 1 and
      ($endEpoch - $originalEndEpoch) >= 0 and
      ($endEpoch - $originalEndEpoch) < 1
    ' >/dev/null
  report "$label: actual producer, downstream parser, subsecond-only expansion, input unchanged"
}
check_rejected() {
  local label=$1 document=$2
  printf '%s\n' "$document" >"$fixture"
  if build_expectation >"$fixture_root/rejected.log" 2>&1; then
    printf 'FAIL: invalid Catalog timeline accepted: %s\n' "$label" >&2
    exit 1
  fi
  report "$label: rejected"
}
check_match() {
  local label=$1 started=$2 observed=$3 wanted=$4 owner=${5:-iceberg-delete-reconcile}
  local dependency=${6:-iceberg-rest} got
  got=$(jq -L "$script_dir" -cn --argjson expectation "$expectation" \
    --arg started "$started" --arg observed "$observed" --arg owner "$owner" \
    --arg dependency "$dependency" \
    "$matcher_source"'
      {marker:{owner:$owner,activeDependencies:[$dependency],startedAt:$started},
        observedAt:$observed} as $observation |
      {observer:matches($observation;$expectation),
       probeCorrelation:fault_observation_matches_window($observation;$expectation)}
    ')
  jq -ne --argjson got "$got" --argjson wanted "$wanted" \
    '$got == {observer:$wanted,probeCorrelation:$wanted}' >/dev/null || {
    printf 'FAIL: actual matchers %s returned %s, want both %s\n' "$label" "$got" "$wanted" >&2
    exit 1
  }
  report "$label: observer and probe-correlation matches=$wanted"
}

# Demonstrate why the old producer was incompatible with the actual matcher.
jq -ne 'try ("2026-10-13T05:00:00.900Z" | fromdateiso8601 | false) catch true' >/dev/null
report 'previous unrounded millisecond expectation is rejected by fromdateiso8601'
check_window milliseconds '2026-10-13T05:00:00.900Z' '2026-10-13T05:00:02.100Z' \
  '2026-10-13T05:00:00Z' '2026-10-13T05:00:03Z'
check_match lower-bound '2026-10-13T05:00:00Z' '2026-10-13T05:00:00Z' true
check_match cross-second-upper-bound '2026-10-13T05:00:01Z' '2026-10-13T05:00:03Z' true
check_match observed-before-window '2026-10-13T05:00:00Z' '2026-10-13T04:59:59Z' false
check_match observed-after-window '2026-10-13T05:00:01Z' '2026-10-13T05:00:04Z' false
check_match marker-before-window '2026-10-13T04:59:59Z' '2026-10-13T05:00:01Z' false
check_match marker-after-window '2026-10-13T05:00:04Z' '2026-10-13T05:00:04Z' false
check_match wrong-owner '2026-10-13T05:00:01Z' '2026-10-13T05:00:02Z' false fault-postgres-s3
check_match wrong-dependency '2026-10-13T05:00:01Z' '2026-10-13T05:00:02Z' false iceberg-delete-reconcile postgres
check_window whole-seconds '2026-10-13T05:00:00Z' '2026-10-13T05:00:02Z' \
  '2026-10-13T05:00:00Z' '2026-10-13T05:00:02Z'
check_match whole-second-end-not-expanded '2026-10-13T05:00:00Z' '2026-10-13T05:00:03Z' false
check_window zero-fraction '2026-10-13T05:00:00.000Z' '2026-10-13T05:00:02.000Z' \
  '2026-10-13T05:00:00Z' '2026-10-13T05:00:02Z'
check_window microseconds-utc-offset '2026-10-13T05:00:00.000001+00:00' '2026-10-13T05:00:02.999999+00:00' \
  '2026-10-13T05:00:00Z' '2026-10-13T05:00:03Z'
check_window cross-minute '2026-10-13T05:00:59.900Z' '2026-10-13T05:01:00.100Z' \
  '2026-10-13T05:00:59Z' '2026-10-13T05:01:01Z'
check_window cross-day '2026-10-13T23:59:59.999Z' '2026-10-14T00:00:00.001Z' \
  '2026-10-13T23:59:59Z' '2026-10-14T00:00:01Z'
check_match cross-day-upper-bound '2026-10-13T23:59:59Z' '2026-10-14T00:00:01Z' true
check_window same-instant '2026-10-13T05:00:00Z' '2026-10-13T05:00:00Z' \
  '2026-10-13T05:00:00Z' '2026-10-13T05:00:00Z'

pristine='{"timeline":{"startedAt":"2026-10-13T05:00:00.900Z","completedAt":"2026-10-13T05:00:02.100Z"}}'
for mutation in \
  'del(.timeline)' '.timeline=[]' 'del(.timeline.startedAt)' 'del(.timeline.completedAt)' \
  '.timeline.startedAt=null' '.timeline.completedAt=null' '.timeline.startedAt=42' \
  '.timeline.completedAt=true' '.timeline.startedAt="not-a-date"' \
  '.timeline.startedAt="2026-02-30T05:00:00Z"' \
  '.timeline.completedAt="2026-13-13T05:00:02Z"' \
  '.timeline.completedAt="2026-10-13T05:00:02.1234567Z"' \
  '.timeline.startedAt="2026-10-13T05:00:00+01:00"' \
  '.timeline.completedAt="2026-10-13T05:00:00.899Z"'; do
  check_rejected "$mutation" "$(jq -c "$mutation" <<<"$pristine")"
done
check_rejected multiple-documents "$pristine
$pristine"
check_rejected malformed-json '{"timeline":'
check_rejected empty-document ''
printf 'PASS: %s cases; real producer and matcher, no locks, Docker, HTTP or database calls\n' "$passed"
