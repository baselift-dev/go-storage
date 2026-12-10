#!/usr/bin/env bash
set -euo pipefail

base_url="${GO_STORAGE_URL:-http://127.0.0.1:15000}"
admin_url="${GO_STORAGE_ADMIN_URL:-http://127.0.0.1:15001}"
admin_key="${SERVER_ADMIN_API_KEY:-docker-admin-key}"
postgres_container="${GO_STORAGE_POSTGRES_CONTAINER:-go-storage-postgres-1}"
postgres_host="${GO_STORAGE_DATABASE_HOST:-postgres}"
suffix="$(date +%s)$RANDOM"
tenant_a="mt-a-$suffix"
tenant_b="mt-b-$suffix"
database_a="go_storage_mt_a_$suffix"
database_b="go_storage_mt_b_$suffix"
bucket="shared-$suffix"
vector_bucket="vec-shared-$suffix"
vector_index="idx-$suffix"
vector_key="shared-key"
secret_a="tenant-a-$suffix-secret"
secret_b="tenant-b-$suffix-secret"
tmpdir="$(mktemp -d)"

b64url() { base64 | tr '+/' '-_' | tr -d '=\n'; }
token() {
  local secret="$1" header payload signature
  header="$(printf '%s' '{"alg":"HS256","typ":"JWT"}' | b64url)"
  payload="$(printf '%s' '{"role":"service_role","sub":"00000000-0000-0000-0000-000000000001"}' | b64url)"
  signature="$(printf '%s' "$header.$payload" | openssl dgst -sha256 -hmac "$secret" -binary | b64url)"
  printf '%s' "$header.$payload.$signature"
}
token_a="$(token "$secret_a")"
token_b="$(token "$secret_b")"

status() { local output="$1"; shift; curl --silent --show-error --output "$output" --write-out '%{http_code}' "$@"; }
expect() {
  local expected="$1" actual="$2" label="$3"
  if [[ "$actual" != "$expected" ]]; then
    echo "$label: expected HTTP $expected, got $actual" >&2
    [[ -f "$tmpdir/last" ]] && sed -n '1,20p' "$tmpdir/last" >&2
    exit 1
  fi
}

tenant_curl() {
  local tenant="$1" bearer="$2" output="$3"; shift 3
  curl --silent --show-error --output "$output" --write-out '%{http_code}' \
    -H "X-Forwarded-Host: $tenant.storage.local" \
    -H "Authorization: Bearer $bearer" "$@"
}

drop_database() {
  local database="$1"
  if [[ "$database" =~ ^go_storage_mt_[ab]_[0-9]+$ ]]; then
    docker exec "$postgres_container" psql -U postgres -d postgres -v ON_ERROR_STOP=1 \
      -c "drop database if exists \"$database\" with (force)" >/dev/null 2>&1 || true
  fi
}

cleanup() {
  for tenant_token in "$tenant_a:$token_a" "$tenant_b:$token_b"; do
    tenant="${tenant_token%%:*}"
    bearer="${tenant_token#*:}"
    tenant_curl "$tenant" "$bearer" /dev/null -X POST -H 'content-type: application/json' \
      --data "{\"indexName\":\"$vector_index\",\"vectorBucketName\":\"$vector_bucket\"}" \
      "$base_url/vector/DeleteIndex" >/dev/null 2>&1 || true
    tenant_curl "$tenant" "$bearer" /dev/null -X POST -H 'content-type: application/json' \
      --data "{\"vectorBucketName\":\"$vector_bucket\"}" \
      "$base_url/vector/DeleteVectorBucket" >/dev/null 2>&1 || true
  done
  tenant_curl "$tenant_a" "$token_a" /dev/null -X POST "$base_url/bucket/$bucket/empty" >/dev/null 2>&1 || true
  tenant_curl "$tenant_b" "$token_b" /dev/null -X POST "$base_url/bucket/$bucket/empty" >/dev/null 2>&1 || true
  tenant_curl "$tenant_a" "$token_a" /dev/null -X DELETE "$base_url/bucket/$bucket" >/dev/null 2>&1 || true
  tenant_curl "$tenant_b" "$token_b" /dev/null -X DELETE "$base_url/bucket/$bucket" >/dev/null 2>&1 || true
  curl --silent --output /dev/null -X DELETE -H "apikey: $admin_key" "$admin_url/tenants/$tenant_a" || true
  curl --silent --output /dev/null -X DELETE -H "apikey: $admin_key" "$admin_url/tenants/$tenant_b" || true
  drop_database "$database_a"
  drop_database "$database_b"
  rm -rf "$tmpdir"
}
trap cleanup EXIT

docker exec "$postgres_container" psql -U postgres -d postgres -v ON_ERROR_STOP=1 \
  -c "create database \"$database_a\"" -c "create database \"$database_b\"" >/dev/null

create_tenant() {
  local tenant="$1" database="$2" secret="$3" bearer="$4"
  local body
  body="{\"anonKey\":\"$bearer\",\"databaseUrl\":\"postgresql://postgres:postgres@$postgres_host:5432/$database?sslmode=disable\",\"jwtSecret\":\"$secret\",\"serviceKey\":\"$bearer\",\"features\":{\"s3Protocol\":{\"enabled\":true},\"vectorBuckets\":{\"enabled\":true,\"maxBuckets\":2,\"maxIndexes\":2},\"icebergCatalog\":{\"enabled\":false}}}"
  expect 201 "$(status "$tmpdir/last" -X POST -H "apikey: $admin_key" -H 'content-type: application/json' --data "$body" "$admin_url/tenants/$tenant")" "create tenant $tenant"
}
create_tenant "$tenant_a" "$database_a" "$secret_a" "$token_a"
create_tenant "$tenant_b" "$database_b" "$secret_b" "$token_b"

for tenant in "$tenant_a" "$tenant_b"; do
  ready=false
  for _ in $(seq 1 30); do
    code="$(status "$tmpdir/last" -H "apikey: $admin_key" "$admin_url/tenants/$tenant/migrations")"
    if [[ "$code" == "200" ]] && grep -q '"isLatest":true' "$tmpdir/last"; then
      ready=true
      break
    fi
    sleep 1
  done
  if [[ "$ready" != "true" ]]; then
    echo "tenant $tenant did not finish migration" >&2
    exit 1
  fi
  expect 200 "$(status "$tmpdir/last" -H "apikey: $admin_key" "$admin_url/tenants/$tenant")" "read tenant $tenant"
  grep -q '"capabilities"' "$tmpdir/last"
  grep -q '"list_V2":true' "$tmpdir/last"
  grep -q '"iceberg_catalog":true' "$tmpdir/last"
done

create_bucket_body="{\"id\":\"$bucket\",\"name\":\"$bucket\",\"public\":false}"
expect 200 "$(tenant_curl "$tenant_a" "$token_a" "$tmpdir/last" -X POST -H 'content-type: application/json' --data "$create_bucket_body" "$base_url/bucket")" "tenant A create bucket"
expect 200 "$(tenant_curl "$tenant_b" "$token_b" "$tmpdir/last" -X POST -H 'content-type: application/json' --data "$create_bucket_body" "$base_url/bucket")" "tenant B create same-name bucket"

printf 'tenant-a-%s' "$suffix" >"$tmpdir/a"
printf 'tenant-b-%s' "$suffix" >"$tmpdir/b"
expect 200 "$(tenant_curl "$tenant_a" "$token_a" "$tmpdir/last" -X POST -H 'content-type: text/plain' --data-binary "@$tmpdir/a" "$base_url/object/$bucket/value.txt")" "tenant A upload"
expect 200 "$(tenant_curl "$tenant_b" "$token_b" "$tmpdir/last" -X POST -H 'content-type: text/plain' --data-binary "@$tmpdir/b" "$base_url/object/$bucket/value.txt")" "tenant B upload"

expect 200 "$(tenant_curl "$tenant_a" "$token_a" "$tmpdir/read-a" "$base_url/object/authenticated/$bucket/value.txt")" "tenant A read"
expect 200 "$(tenant_curl "$tenant_b" "$token_b" "$tmpdir/read-b" "$base_url/object/authenticated/$bucket/value.txt")" "tenant B read"
cmp "$tmpdir/a" "$tmpdir/read-a"
cmp "$tmpdir/b" "$tmpdir/read-b"
if cmp -s "$tmpdir/read-a" "$tmpdir/read-b"; then
  echo "tenant isolation failed: same-name objects returned identical data" >&2
  exit 1
fi

for tenant_token in "$tenant_a:$token_a" "$tenant_b:$token_b"; do
  tenant="${tenant_token%%:*}"
  bearer="${tenant_token#*:}"
  expect 200 "$(tenant_curl "$tenant" "$bearer" "$tmpdir/last" -X POST -H 'content-type: application/json' \
    --data "{\"vectorBucketName\":\"$vector_bucket\"}" \
    "$base_url/vector/CreateVectorBucket")" "$tenant create vector bucket"
  expect 200 "$(tenant_curl "$tenant" "$bearer" "$tmpdir/last" -X POST -H 'content-type: application/json' \
    --data "{\"dataType\":\"float32\",\"dimension\":2,\"distanceMetric\":\"cosine\",\"indexName\":\"$vector_index\",\"vectorBucketName\":\"$vector_bucket\"}" \
    "$base_url/vector/CreateIndex")" "$tenant create vector index"
done

expect 200 "$(tenant_curl "$tenant_a" "$token_a" "$tmpdir/last" -X POST -H 'content-type: application/json' \
  --data "{\"indexName\":\"$vector_index\",\"vectorBucketName\":\"$vector_bucket\",\"vectors\":[{\"key\":\"$vector_key\",\"data\":{\"float32\":[1,0]},\"metadata\":{\"tenant\":\"a\"}}]}" \
  "$base_url/vector/PutVectors")" "tenant A put vector"
expect 200 "$(tenant_curl "$tenant_b" "$token_b" "$tmpdir/last" -X POST -H 'content-type: application/json' \
  --data "{\"indexName\":\"$vector_index\",\"vectorBucketName\":\"$vector_bucket\",\"vectors\":[{\"key\":\"$vector_key\",\"data\":{\"float32\":[0,1]},\"metadata\":{\"tenant\":\"b\"}}]}" \
  "$base_url/vector/PutVectors")" "tenant B put vector"

vector_get_body="{\"indexName\":\"$vector_index\",\"keys\":[\"$vector_key\"],\"returnData\":true,\"returnMetadata\":true,\"vectorBucketName\":\"$vector_bucket\"}"
expect 200 "$(tenant_curl "$tenant_a" "$token_a" "$tmpdir/vector-a" -X POST -H 'content-type: application/json' --data "$vector_get_body" "$base_url/vector/GetVectors")" "tenant A get vector"
expect 200 "$(tenant_curl "$tenant_b" "$token_b" "$tmpdir/vector-b" -X POST -H 'content-type: application/json' --data "$vector_get_body" "$base_url/vector/GetVectors")" "tenant B get vector"
grep -q '"tenant":"a"' "$tmpdir/vector-a"
grep -q '"float32":\[1,0\]' "$tmpdir/vector-a"
grep -q '"tenant":"b"' "$tmpdir/vector-b"
grep -q '"float32":\[0,1\]' "$tmpdir/vector-b"
if grep -q '"tenant":"b"' "$tmpdir/vector-a" || grep -q '"tenant":"a"' "$tmpdir/vector-b"; then
  echo "tenant isolation failed: same-name vectors crossed tenant boundaries" >&2
  exit 1
fi

echo "multitenant object/vector e2e passed: $tenant_a and $tenant_b"
