#!/usr/bin/env bash
set -euo pipefail

base_url="${GO_STORAGE_URL:-http://127.0.0.1:15000}"
secret="${AUTH_JWT_SECRET:-docker-dev-only}"
suffix="$(date +%s)-$RANDOM-$RANDOM"
bucket="e2e-${suffix}"
limited_bucket="e2e-limit-${suffix}"

b64url() { base64 | tr '+/' '-_' | tr -d '=\n'; }
header="$(printf '%s' '{"alg":"HS256","typ":"JWT"}' | b64url)"
payload="$(printf '%s' '{"role":"service_role","sub":"00000000-0000-0000-0000-000000000001"}' | b64url)"
signature="$(printf '%s' "$header.$payload" | openssl dgst -sha256 -hmac "$secret" -binary | b64url)"
auth="Authorization: Bearer $header.$payload.$signature"

status() { curl --silent --show-error --output "$2" --write-out '%{http_code}' "${@:3}"; }
expect() { local expected="$1" actual="$2"; if [[ "$actual" != "$expected" ]]; then echo "expected HTTP $expected, got $actual" >&2; exit 1; fi; }
tmpdir="$(mktemp -d)"
cleanup() {
  curl --silent --output /dev/null -X POST -H "$auth" "$base_url/bucket/$bucket/empty" || true
  curl --silent --output /dev/null -X DELETE -H "$auth" "$base_url/bucket/$bucket" || true
  curl --silent --output /dev/null -X POST -H "$auth" "$base_url/bucket/$limited_bucket/empty" || true
  curl --silent --output /dev/null -X DELETE -H "$auth" "$base_url/bucket/$limited_bucket" || true
  rm -rf "$tmpdir"
}
trap cleanup EXIT

expect 200 "$(status 200 "$tmpdir/status" "$base_url/status")"
expect 200 "$(status 200 "$tmpdir/create" -X POST -H "$auth" -H 'content-type: application/json' --data "{\"id\":\"$bucket\",\"name\":\"$bucket\",\"public\":true,\"allowed_mime_types\":[\"text/plain\"]}" "$base_url/bucket")"
expect 400 "$(status 400 "$tmpdir/duplicate-bucket" -X POST -H "$auth" -H 'content-type: application/json' --data "{\"name\":\"$bucket\"}" "$base_url/bucket")"
grep -q '"statusCode":"409"' "$tmpdir/duplicate-bucket"

printf 'alpha-v1' > "$tmpdir/payload"
expect 200 "$(status 200 "$tmpdir/upload" -X POST -H "$auth" -H 'content-type: text/plain' -H 'cache-control: public, max-age=60' --data-binary "@$tmpdir/payload" "$base_url/object/$bucket/nested/hello.txt")"
expect 400 "$(status 400 "$tmpdir/duplicate-object" -X POST -H "$auth" -H 'content-type: text/plain' --data-binary "@$tmpdir/payload" "$base_url/object/$bucket/nested/hello.txt")"
grep -q '"statusCode":"409"' "$tmpdir/duplicate-object"
expect 200 "$(status 200 "$tmpdir/public" "$base_url/object/public/$bucket/nested/hello.txt")"
cmp "$tmpdir/payload" "$tmpdir/public"
expect 200 "$(status 200 "$tmpdir/list" -X POST -H "$auth" -H 'content-type: application/json' --data '{"prefix":"nested/"}' "$base_url/object/list/$bucket")"
# The Storage list API returns names relative to the requested prefix.
grep -q '"name":"hello.txt"' "$tmpdir/list"

expect 200 "$(status 200 "$tmpdir/create-limited" -X POST -H "$auth" -H 'content-type: application/json' --data "{\"name\":\"$limited_bucket\",\"file_size_limit\":1,\"allowed_mime_types\":[\"text/plain\"]}" "$base_url/bucket")"
printf 'too-large' > "$tmpdir/large"
expect 400 "$(status 400 "$tmpdir/limit" -X POST -H "$auth" -H 'content-type: text/plain' --data-binary "@$tmpdir/large" "$base_url/object/$limited_bucket/large.txt")"
grep -q '"statusCode":"413"' "$tmpdir/limit"

expect 200 "$(status 200 "$tmpdir/empty" -X POST -H "$auth" "$base_url/bucket/$bucket/empty")"
# With the production queue profile, emptyBucket is intentionally asynchronous.
# Wait for the worker-visible metadata state before deleting the bucket.
emptied=false
for _ in $(seq 1 30); do
  list_status="$(status 200 "$tmpdir/list-after-empty" -X POST -H "$auth" -H 'content-type: application/json' --data '{"prefix":""}' "$base_url/object/list/$bucket")"
  if [[ "$list_status" == "200" ]] && grep -Eq '^\[\][[:space:]]*$' "$tmpdir/list-after-empty"; then
    emptied=true
    break
  fi
  sleep 1
done
if [[ "$emptied" != "true" ]]; then
  echo "bucket did not become empty within 30 seconds" >&2
  exit 1
fi
expect 200 "$(status 200 "$tmpdir/delete-bucket" -X DELETE -H "$auth" "$base_url/bucket/$bucket")"
expect 200 "$(status 200 "$tmpdir/delete-limited" -X DELETE -H "$auth" "$base_url/bucket/$limited_bucket")"
echo "REST e2e passed: $bucket"
