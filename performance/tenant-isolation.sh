#!/usr/bin/env bash
set -Eeuo pipefail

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
key="tenant-isolation-$(date -u +%Y%m%d%H%M%S)-$RANDOM.bin"
headers_a=$tmpdir/tenant-a.headers
headers_b=$tmpdir/tenant-b.headers
bucket_a=

cleanup() {
  local status=$?
  trap - EXIT INT TERM
  if [[ -n "$bucket_a" && -s "$headers_a" ]]; then
    curl --max-time 10 --silent --output /dev/null -X DELETE --header @"$headers_a" \
      "$api_a/object/$bucket_a/$key" || true
  fi
  rm -rf -- "$tmpdir"
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

tenant_count=$(jq -er 'length' "$tenants_file")
((tenant_count >= 2)) || {
  echo "tenant isolation requires at least two tenants" >&2
  exit 2
}

tenant_a=$(jq -cer '.[0]' "$tenants_file")
tenant_b=$(jq -cer '.[1]' "$tenants_file")
tenant_a_id=$(jq -er '.id' <<<"$tenant_a")
tenant_b_id=$(jq -er '.id' <<<"$tenant_b")
bucket_a=$(jq -er '.bucket' <<<"$tenant_a")
printf 'Authorization: Bearer %s\nX-Forwarded-Host: %s\n' \
  "$(jq -er '.token' <<<"$tenant_a")" "$(jq -er '.host' <<<"$tenant_a")" >"$headers_a"
printf 'Authorization: Bearer %s\nX-Forwarded-Host: %s\n' \
  "$(jq -er '.token' <<<"$tenant_b")" "$(jq -er '.host' <<<"$tenant_b")" >"$headers_b"
chmod 600 "$headers_a" "$headers_b"

printf 'go-storage-tenant-isolation:%s:%s' "$tenant_a_id" "$key" >"$tmpdir/payload"
expected_sha=$(sha256sum "$tmpdir/payload" | awk '{print $1}')

put_status=$(curl --max-time 20 --silent --show-error -o "$tmpdir/put.body" -w '%{http_code}' \
  -X POST --header @"$headers_a" -H 'content-type: application/octet-stream' \
  --data-binary "@$tmpdir/payload" "$api_a/object/$bucket_a/$key")
[[ "$put_status" == 200 ]]

owner_status=$(curl --max-time 20 --silent --show-error -o "$tmpdir/owner-download" -w '%{http_code}' \
  --header @"$headers_a" "$api_b/object/authenticated/$bucket_a/$key")
[[ "$owner_status" == 200 ]]
actual_sha=$(sha256sum "$tmpdir/owner-download" | awk '{print $1}')
[[ "$actual_sha" == "$expected_sha" ]]

cross_status=$(curl --max-time 20 --silent --show-error -o "$tmpdir/cross-tenant.body" -w '%{http_code}' \
  --header @"$headers_b" "$api_b/object/authenticated/$bucket_a/$key")
case "$cross_status" in
  400|401|403|404) ;;
  *)
    echo "tenant $tenant_b_id read tenant $tenant_a_id object with unexpected HTTP $cross_status" >&2
    exit 1
    ;;
esac

jq -n --arg status PASS --arg tenantA "$tenant_a_id" --arg tenantB "$tenant_b_id" \
  --argjson ownerHTTP "$owner_status" --argjson crossTenantHTTP "$cross_status" \
  --arg sha256 "$actual_sha" \
  '{scenario:"tenant-isolation",status:$status,tenantA:$tenantA,tenantB:$tenantB,
    ownerReadHTTP:$ownerHTTP,crossTenantReadHTTP:$crossTenantHTTP,sha256:$sha256}' | tee "$output"
