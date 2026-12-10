#!/usr/bin/env bash
set -euo pipefail

source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/acceptance-lock.sh"

api_a=${ACCEPTANCE_API_A_URL:-http://127.0.0.1:15100}
api_b=${ACCEPTANCE_API_B_URL:-http://127.0.0.1:15102}
tenants_file=${ACCEPTANCE_TENANTS_FILE:?ACCEPTANCE_TENANTS_FILE is required}
output=${ACCEPTANCE_OUTPUT:-/dev/stdout}

for url in "$api_a" "$api_b"; do
  [[ "$url" =~ ^http://(127[.]0[.]0[.]1|localhost|\[::1\]):[0-9]+/?$ ]] || {
    echo "refusing non-loopback acceptance endpoint: $url" >&2
    exit 2
  }
done
tmpdir=$(mktemp -d)
tenant_headers=$tmpdir/tenant.headers

cleanup() {
  # DELETE the resumable resource itself as well as the materialized object.
  # If the test is interrupted after the cross-Pod race, the unfinished TUS
  # row/chunks must not poison the next acceptance run's residual gate.
  if [[ -n "${path:-}" && -f "$tenant_headers" ]]; then
    curl --max-time 10 --silent --output /dev/null -X DELETE \
      --header @"$tenant_headers" \
      -H 'Tus-Resumable: 1.0.0' "$api_a$path" || true
  fi
  if [[ -n "${bucket:-}" && -f "$tenant_headers" ]]; then
    curl --max-time 10 --silent --output /dev/null -X DELETE \
      --header @"$tenant_headers" \
      "$api_a/object/$bucket/cross-pod.bin" || true
  fi
  rm -rf "$tmpdir"
}
trap cleanup EXIT

tenant=$(jq -er '.[0]' "$tenants_file")
token=$(jq -er '.token' <<<"$tenant")
host=$(jq -er '.host' <<<"$tenant")
bucket=$(jq -er '.bucket' <<<"$tenant")
printf 'Authorization: Bearer %s\nX-Forwarded-Host: %s\n' "$token" "$host" >"$tenant_headers"
chmod 600 "$tenant_headers"
size=$((11 * 1024 * 1024))
first=$((5 * 1024 * 1024))
race=$((1024 * 1024))

# A deterministic payload makes the final integrity oracle reproducible.
dd if=/dev/zero of="$tmpdir/payload" bs=1M count=11 status=none
printf 'go-storage-cross-pod' | dd of="$tmpdir/payload" conv=notrunc status=none
expected_sha=$(sha256sum "$tmpdir/payload" | awk '{print $1}')

metadata="bucketName $(printf %s "$bucket" | base64 | tr -d '\n'),objectName $(printf %s cross-pod.bin | base64 | tr -d '\n'),contentType YXBwbGljYXRpb24vb2N0ZXQtc3RyZWFt"
create_status=$(curl --max-time 15 --silent --show-error -D "$tmpdir/create.headers" -o "$tmpdir/create.body" -w '%{http_code}' \
  -X POST --header @"$tenant_headers" \
  -H 'Tus-Resumable: 1.0.0' -H "Upload-Length: $size" -H "Upload-Metadata: $metadata" \
  "$api_a/upload/resumable")
[[ "$create_status" == 201 ]]
location=$(awk 'tolower($1)=="location:" {print $2}' "$tmpdir/create.headers" | tr -d '\r')
[[ -n "$location" ]]
path=${location#*://}
path=/${path#*/}

patch_part() {
  local endpoint=$1 offset=$2 skip=$3 count=$4 body=$5
  dd if="$tmpdir/payload" bs=1M iflag=skip_bytes,count_bytes skip="$skip" count="$count" status=none | \
    curl --max-time 30 --silent --show-error -o "$body" -w '%{http_code}' \
      -X PATCH --header @"$tenant_headers" \
      -H 'Tus-Resumable: 1.0.0' -H "Upload-Offset: $offset" \
      -H 'content-type: application/offset+octet-stream' --data-binary @- "$endpoint$path"
}

first_status=$(patch_part "$api_b" 0 0 "$first" "$tmpdir/first.body")
[[ "$first_status" == 204 ]]

head_status=$(curl --max-time 10 --silent --show-error -D "$tmpdir/head.headers" -o /dev/null -w '%{http_code}' \
  -I --header @"$tenant_headers" \
  -H 'Tus-Resumable: 1.0.0' "$api_a$path")
[[ "$head_status" == 200 ]]
grep -qi "^Upload-Offset: $first" "$tmpdir/head.headers"

# Race the same offset through two API instances. Exactly one writer may move
# the shared upload forward; accepting both would corrupt the TUS generation.
patch_part "$api_a" "$first" "$first" "$race" "$tmpdir/race-a.body" >"$tmpdir/race-a.status" &
pid_a=$!
patch_part "$api_b" "$first" "$first" "$race" "$tmpdir/race-b.body" >"$tmpdir/race-b.status" &
pid_b=$!
wait "$pid_a" || true
wait "$pid_b" || true
race_a=$(cat "$tmpdir/race-a.status")
race_b=$(cat "$tmpdir/race-b.status")
if ! { [[ "$race_a" == 204 && "$race_b" == 409 ]] ||
       [[ "$race_a" == 409 && "$race_b" == 204 ]]; }; then
  echo "TUS same-offset race produced statuses $race_a/$race_b, expected exactly 204/409" >&2
  exit 1
fi

offset=$((first + race))
remaining=$((size - offset))
final_status=$(patch_part "$api_a" "$offset" "$offset" "$remaining" "$tmpdir/final.body")
[[ "$final_status" == 204 ]]

download_status=$(curl --max-time 30 --silent --show-error -o "$tmpdir/download" -w '%{http_code}' \
  --header @"$tenant_headers" \
  "$api_b/object/authenticated/$bucket/cross-pod.bin")
[[ "$download_status" == 200 ]]
actual_sha=$(sha256sum "$tmpdir/download" | awk '{print $1}')
[[ "$actual_sha" == "$expected_sha" ]]

jq -n \
  --arg status PASS --arg createPod api-a --arg firstPatchPod api-b \
  --arg finalPatchPod api-a --arg downloadPod api-b \
  --arg raceA "$race_a" --arg raceB "$race_b" --arg sha256 "$actual_sha" \
  --argjson bytes "$size" \
  '{scenario:"tus-cross-pod",status:$status,bytes:$bytes,sha256:$sha256,
    route:{create:$createPod,firstPatch:$firstPatchPod,finalPatch:$finalPatchPod,download:$downloadPod},
    sameOffsetRace:{apiAStatus:($raceA|tonumber),apiBStatus:($raceB|tonumber)}}' | tee "$output"
