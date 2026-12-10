#!/usr/bin/env bash
set -euo pipefail

source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/acceptance-lock.sh"

repo_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
compose_file=${ACCEPTANCE_COMPOSE_FILE:-$repo_dir/performance/compose.yaml}
compose_project=${ACCEPTANCE_PROJECT:-go-storage-acceptance}
endpoint=${ACCEPTANCE_S3_URL:-http://127.0.0.1:15104/s3}
output=${ACCEPTANCE_OUTPUT:-/dev/stdout}
unset AWS_SESSION_TOKEN AWS_PROFILE AWS_DEFAULT_PROFILE AWS_CONFIG_FILE AWS_SHARED_CREDENTIALS_FILE
export AWS_ACCESS_KEY_ID=acceptance-s3
export AWS_SECRET_ACCESS_KEY=acceptance-s3-secret
export AWS_DEFAULT_REGION=us-east-1
export AWS_EC2_METADATA_DISABLED=true
bucket="mp-$(date -u +%Y%m%d%H%M%S)-$RANDOM"
key=three-parts.bin
abort_key=abort.bin
upload_id=
abort_id=

[[ "$compose_project" == go-storage-acceptance ]] || {
  echo "refusing Docker Compose project outside go-storage-acceptance: $compose_project" >&2
  exit 2
}
[[ -f "$compose_file" ]] || {
  echo "acceptance Compose file is missing: $compose_file" >&2
  exit 2
}
endpoint=${endpoint%/}
[[ "$endpoint" == http://127.0.0.1:15104/s3 ]] || {
  echo "S3 acceptance endpoint is fixed to http://127.0.0.1:15104/s3: $endpoint" >&2
  exit 2
}

# Resolve and authenticate the exact Compose binding before creating a bucket or
# issuing any S3 request. A loopback URL alone could name an unrelated local S3
# service and produce a false-positive multipart result.
compose=(docker compose -p "$compose_project" -f "$compose_file")
mapfile -t single_published < <("${compose[@]}" port single 5000 | sed '/^[[:space:]]*$/d')
((${#single_published[@]} == 1)) || {
  echo "single must publish exactly one address for container port 5000" >&2
  exit 2
}
published_address=${single_published[0]}
[[ "$published_address" == 127.0.0.1:15104 ]] || {
  echo "single:5000 is published at $published_address, want 127.0.0.1:15104" >&2
  exit 2
}
mapfile -t single_ids < <("${compose[@]}" ps -q single | sed '/^[[:space:]]*$/d')
((${#single_ids[@]} == 1)) || {
  echo "single must resolve to exactly one Compose container" >&2
  exit 2
}
single_container=$(docker inspect "${single_ids[0]}" | jq -ce --arg id "${single_ids[0]}" '
  .[0]
  | {id:.Id,name:(.Name|ltrimstr("/")),imageID:.Image,
     project:.Config.Labels["com.docker.compose.project"],
     service:.Config.Labels["com.docker.compose.service"],status:.State.Status,
     running:.State.Running,paused:.State.Paused,dead:.State.Dead,
     oomKilled:.State.OOMKilled,health:(.State.Health.Status // null),
     restartCount:.RestartCount}
  | select(.id == $id and .project == "go-storage-acceptance" and .service == "single" and
      .status == "running" and .running == true and .paused == false and .dead == false and
      .oomKilled == false and (.health == null or .health == "healthy") and
      (.imageID | type == "string" and startswith("sha256:")) and
      (.restartCount | type == "number" and floor == . and . >= 0))
') || {
  echo "single container identity is absent, unhealthy, or outside the acceptance project" >&2
  exit 2
}
s3_binding=$(jq -cn --arg endpoint "$endpoint" --arg publishedAddress "$published_address" \
  --arg containerID "${single_ids[0]}" \
  '{endpoint:$endpoint,publishedAddress:$publishedAddress,publishedPort:15104,
    service:"single",containerPort:5000,containerID:$containerID}')

tmpdir=$(mktemp -d)

s3() {
  acceptance_run_timeout 120s 5s \
    aws --no-cli-pager --endpoint-url "$endpoint" s3api "$@"
}
cleanup() {
  [[ -n "$upload_id" ]] && s3 abort-multipart-upload --bucket "$bucket" --key "$key" --upload-id "$upload_id" >/dev/null 2>&1 || true
  [[ -n "$abort_id" ]] && s3 abort-multipart-upload --bucket "$bucket" --key "$abort_key" --upload-id "$abort_id" >/dev/null 2>&1 || true
  s3 delete-object --bucket "$bucket" --key "$key" >/dev/null 2>&1 || true
  s3 delete-bucket --bucket "$bucket" >/dev/null 2>&1 || true
  rm -rf "$tmpdir"
}
trap cleanup EXIT

s3 create-bucket --bucket "$bucket" >/dev/null
for part in 1 2 3; do
  dd if=/dev/zero of="$tmpdir/part-$part" bs=1M count=5 status=none
  printf 'go-storage-multipart-part-%s' "$part" | dd of="$tmpdir/part-$part" conv=notrunc status=none
done
cat "$tmpdir/part-1" "$tmpdir/part-2" "$tmpdir/part-3" >"$tmpdir/expected"
expected_sha=$(sha256sum "$tmpdir/expected" | awk '{print $1}')

upload_id=$(s3 create-multipart-upload --bucket "$bucket" --key "$key" --content-type application/octet-stream | jq -er '.UploadId')
for part in 1 2 3; do
  (
    s3 upload-part --bucket "$bucket" --key "$key" --upload-id "$upload_id" \
      --part-number "$part" --body "$tmpdir/part-$part" | jq -er '.ETag' >"$tmpdir/etag-$part"
  ) &
done
wait

jq -n \
  --arg e1 "$(cat "$tmpdir/etag-1")" --arg e2 "$(cat "$tmpdir/etag-2")" --arg e3 "$(cat "$tmpdir/etag-3")" \
  '{Parts:[{PartNumber:1,ETag:$e1},{PartNumber:2,ETag:$e2},{PartNumber:3,ETag:$e3}]}' >"$tmpdir/complete.json"
s3 complete-multipart-upload --bucket "$bucket" --key "$key" --upload-id "$upload_id" \
  --multipart-upload "file://$tmpdir/complete.json" >/dev/null
upload_id=
s3 get-object --bucket "$bucket" --key "$key" "$tmpdir/download" >/dev/null
actual_sha=$(sha256sum "$tmpdir/download" | awk '{print $1}')
[[ "$actual_sha" == "$expected_sha" ]]

abort_id=$(s3 create-multipart-upload --bucket "$bucket" --key "$abort_key" | jq -er '.UploadId')
s3 upload-part --bucket "$bucket" --key "$abort_key" --upload-id "$abort_id" \
  --part-number 1 --body "$tmpdir/part-1" >/dev/null
s3 abort-multipart-upload --bucket "$bucket" --key "$abort_key" --upload-id "$abort_id"
abort_id=
remaining=$(s3 list-multipart-uploads --bucket "$bucket" | jq --arg key "$abort_key" '[.Uploads[]? | select(.Key==$key)] | length')
[[ "$remaining" == 0 ]]

jq -n --arg status PASS --arg bucket "$bucket" --arg key "$key" --arg sha256 "$actual_sha" \
  --arg endpoint "$endpoint" --argjson binding "$s3_binding" --argjson container "$single_container" \
  --argjson bytes $((15 * 1024 * 1024)) --argjson parts 3 --argjson abortedResidual "$remaining" \
  '{schemaVersion:2,scenario:"s3-multipart",status:$status,endpoint:$endpoint,
    binding:$binding,singleContainer:$container,bucket:$bucket,key:$key,parts:$parts,bytes:$bytes,
    sha256:$sha256,abortedUploadResidual:$abortedResidual}' | tee "$output"
