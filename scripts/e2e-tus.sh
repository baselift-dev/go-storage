#!/usr/bin/env bash
set -euo pipefail

base_url="${GO_STORAGE_URL:-http://127.0.0.1:15000}"
secret="${AUTH_JWT_SECRET:-docker-dev-only}"
bucket="tus-e2e-$(date +%s)-$RANDOM"
tmpdir="$(mktemp -d)"
b64url() { base64 | tr '+/' '-_' | tr -d '=\n'; }
header="$(printf '%s' '{"alg":"HS256","typ":"JWT"}' | b64url)"
payload="$(printf '%s' '{"role":"service_role","sub":"00000000-0000-0000-0000-000000000001"}' | b64url)"
signature="$(printf '%s' "$header.$payload" | openssl dgst -sha256 -hmac "$secret" -binary | b64url)"
auth="Authorization: Bearer $header.$payload.$signature"
cleanup() {
  curl --max-time 10 --silent --output /dev/null -X DELETE -H "$auth" "$base_url/object/$bucket/resumable.txt" || true
  curl --max-time 10 --silent --output /dev/null -X DELETE -H "$auth" "$base_url/bucket/$bucket" || true
  rm -rf "$tmpdir"
}
trap cleanup EXIT

curl --max-time 10 --fail --silent -X POST -H "$auth" -H 'content-type: application/json' --data "{\"name\":\"$bucket\"}" "$base_url/bucket" >/dev/null
metadata="bucketName $(printf %s "$bucket" | base64),objectName $(printf %s resumable.txt | base64),contentType dGV4dC9wbGFpbg==,cacheControl NjA="
curl --max-time 10 --fail --silent -D "$tmpdir/create.headers" -o /dev/null -X POST -H "$auth" -H 'Tus-Resumable: 1.0.0' -H 'Upload-Length: 11' -H "Upload-Metadata: $metadata" "$base_url/upload/resumable"
location="$(awk 'tolower($1)=="location:" {print $2}' "$tmpdir/create.headers" | tr -d '\r')"
case "$location" in
  http://*|https://*) upload_url="$location" ;;
  *) upload_url="$base_url$location" ;;
esac
curl --max-time 10 --fail --silent -D "$tmpdir/patch.headers" -o /dev/null -X PATCH -H "$auth" -H 'Tus-Resumable: 1.0.0' -H 'Upload-Offset: 0' -H 'content-type: application/offset+octet-stream' --data-binary 'hello' "$upload_url"
curl --max-time 10 --fail --silent -I -D "$tmpdir/head.headers" -o /dev/null -H "$auth" -H 'Tus-Resumable: 1.0.0' "$upload_url"
grep -qi '^Upload-Offset: 5' "$tmpdir/head.headers"
curl --max-time 10 --fail --silent -D "$tmpdir/final.headers" -o /dev/null -X PATCH -H "$auth" -H 'Tus-Resumable: 1.0.0' -H 'Upload-Offset: 5' -H 'content-type: application/offset+octet-stream' --data-binary ' world' "$upload_url"
curl --max-time 10 --fail --silent -H "$auth" "$base_url/object/authenticated/$bucket/resumable.txt" > "$tmpdir/download"
test "$(cat "$tmpdir/download")" = 'hello world'
echo "TUS e2e passed: $bucket"
