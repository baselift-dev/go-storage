#!/usr/bin/env bash
set -euo pipefail

# Real local Apache Polaris gate. This starts the released Polaris image (not a
# mock), provisions an isolated external catalog backed by the compose MinIO,
# launches go-storage against Polaris, and runs the strict REST/S3 probe.

for command in docker curl jq; do
  command -v "$command" >/dev/null || {
    echo "FAIL: ${command} is required" >&2
    exit 1
  }
done

repo_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
compose=(docker compose -f "$repo_dir/compose.yaml" -f "$repo_dir/compose.polaris.yaml" --profile polaris)
suffix="${$}-$(date +%s)"
catalog="go_storage_gate_${suffix//-/_}"
api_container="go-storage-polaris-api-${suffix}"
postgres_container="go-storage-polaris-postgres-${suffix}"
api_port=${POLARIS_GATE_STORAGE_PORT:-15080}
polaris_port=${POLARIS_PORT:-18182}
probe_image=${ICEBERG_PROBE_IMAGE:-go-storage-iceberg-probe:local}
response_file=$(mktemp)
polaris_was_running=false
catalog_created=false
token=

if [[ -n "$("${compose[@]}" ps -q polaris 2>/dev/null)" ]]; then
  polaris_was_running=true
fi

cleanup() {
  docker rm -f "$api_container" >/dev/null 2>&1 || true
  docker rm -f "$postgres_container" >/dev/null 2>&1 || true
  if [[ "$catalog_created" == "true" && -n "$token" ]]; then
    curl --silent --show-error --request DELETE \
      -H "Authorization: Bearer ${token}" -H "Polaris-Realm: POLARIS" \
      "http://127.0.0.1:${polaris_port}/api/management/v1/catalogs/${catalog}" >/dev/null 2>&1 || true
  fi
  if [[ "$polaris_was_running" != "true" ]]; then
    "${compose[@]}" stop polaris >/dev/null 2>&1 || true
    "${compose[@]}" rm --force polaris >/dev/null 2>&1 || true
  fi
  rm -f "$response_file"
}
trap cleanup EXIT INT TERM

"${compose[@]}" up --detach --wait polaris

polaris_container=$("${compose[@]}" ps -q polaris)
compose_network=$(docker inspect --format '{{range $name, $_ := .NetworkSettings.Networks}}{{$name}}{{println}}{{end}}' "$polaris_container" | head -n 1)
if [[ -z "$compose_network" ]]; then
  echo "FAIL: unable to resolve the Polaris Docker network" >&2
  exit 1
fi
docker run --detach --name "$postgres_container" --network "$compose_network" \
  -e POSTGRES_DB=postgres -e POSTGRES_USER=postgres -e POSTGRES_PASSWORD=postgres \
  pgvector/pgvector:pg15 >/dev/null
postgres_ready=false
for _ in $(seq 1 60); do
  if docker exec "$postgres_container" pg_isready -U postgres -d postgres >/dev/null 2>&1; then
    postgres_ready=true
    break
  fi
  sleep 1
done
if [[ "$postgres_ready" != "true" ]]; then
  docker logs "$postgres_container" >&2 || true
  echo "FAIL: isolated Polaris-gate PostgreSQL did not become ready" >&2
  exit 1
fi

token=$(curl --fail --silent --show-error --request POST \
  "http://127.0.0.1:${polaris_port}/api/catalog/v1/oauth/tokens" \
  -H 'Content-Type: application/x-www-form-urlencoded' \
  --data 'grant_type=client_credentials&client_id=root&client_secret=s3cr3t&scope=PRINCIPAL_ROLE:ALL' | jq -er '.access_token')

catalog_payload=$(jq -cn --arg name "$catalog" '{catalog:{name:$name,type:"INTERNAL",readOnly:false,properties:{"default-base-location":"s3://warehouse--table-s3"},storageConfigInfo:{storageType:"S3",allowedLocations:["s3://warehouse--table-s3"],endpoint:"http://127.0.0.1:19000",endpointInternal:"http://minio:9000",pathStyleAccess:true,region:"us-east-1"}}}')
catalog_status=$(curl --silent --show-error --output "$response_file" --write-out '%{http_code}' \
  --request POST "http://127.0.0.1:${polaris_port}/api/management/v1/catalogs" \
  -H "Authorization: Bearer ${token}" -H 'Polaris-Realm: POLARIS' \
  -H 'Accept: application/json' -H 'Content-Type: application/json' \
  --data "$catalog_payload")
if [[ "$catalog_status" != "200" && "$catalog_status" != "201" && "$catalog_status" != "204" ]]; then
  echo "FAIL: Polaris catalog provisioning returned HTTP ${catalog_status}" >&2
  cat "$response_file" >&2
  exit 1
fi
catalog_created=true

"${compose[@]}" build storage-api
# This gate deliberately isolates the Iceberg catalog path. The compose
# development default enables vector migrations against its shared Postgres;
# carrying that default into this one-off database would invalidate the test.
"${compose[@]}" run --detach --no-deps --name "$api_container" \
  -p "127.0.0.1:${api_port}:5000" \
  -e "DATABASE_URL=postgresql://postgres:postgres@${postgres_container}:5432/postgres?sslmode=disable" \
  -e DB_BOOTSTRAP_ON_STARTUP=true \
  -e PG_QUEUE_ENABLE=true \
  -e PG_QUEUE_WORKERS_ENABLE=true \
  -e PG_QUEUE_POLL_INTERVAL=100ms \
  -e VECTOR_ENABLED=false \
  -e VECTOR_STORE_MIGRATIONS_ENABLED=false \
  -e ICEBERG_ENABLED=true \
  -e ICEBERG_CATALOG_URL=http://polaris:8181/api/catalog/v1 \
  -e ICEBERG_CATALOG_AUTH_TYPE=token \
  -e "ICEBERG_CATALOG_AUTH_TOKEN=${token}" \
  -e ICEBERG_CATALOG_PATH_MODE=warehouse \
  -e "ICEBERG_SHARDS=${catalog}" \
  -e ICEBERG_MAX_CATALOGS=100000 \
  -e ICEBERG_MAX_NAMESPACES=100000 \
  -e ICEBERG_MAX_TABLES=100000 \
  -e STORAGE_S3_ENDPOINT=http://minio:9000 \
  -e STORAGE_S3_REGION=us-east-1 \
  -e STORAGE_S3_BUCKET=supa-storage-bucket \
  -e AWS_ACCESS_KEY_ID=supa-storage \
  -e AWS_SECRET_ACCESS_KEY=secret1234 \
  -e S3_PROTOCOL_ENABLED=true \
  -e S3_PROTOCOL_ACCESS_KEY_ID=polaris-probe-access \
  -e S3_PROTOCOL_ACCESS_KEY_SECRET=polaris-probe-secret \
  -e AUTH_JWT_SECRET=polaris-probe-jwt-secret \
  -e ICEBERG_S3_DELETE_ENABLED=true storage-api >/dev/null

ready=false
for _ in $(seq 1 90); do
  if curl --fail --silent "http://127.0.0.1:${api_port}/status" >/dev/null 2>&1; then
    ready=true
    break
  fi
  sleep 1
done
if [[ "$ready" != "true" ]]; then
  docker logs "$api_container" >&2 || true
  echo "FAIL: go-storage did not become ready against Polaris" >&2
  exit 1
fi

docker build --quiet -f "$repo_dir/scripts/Dockerfile.iceberg-probe" -t "$probe_image" "$repo_dir" >/dev/null
docker run --rm --network host \
  -e "STORAGE_BASE_URL=http://127.0.0.1:${api_port}" \
  -e STORAGE_JWT_SECRET=polaris-probe-jwt-secret \
  -e S3_ACCESS_KEY_ID=polaris-probe-access \
  -e S3_SECRET_ACCESS_KEY=polaris-probe-secret \
  -e S3_REGION=us-east-1 \
  -e ICEBERG_REQUIRE_EXTENDED_S3=true \
  "$probe_image"

catalog_delete_status=$(curl --silent --show-error --output "$response_file" --write-out '%{http_code}' \
  --request DELETE "http://127.0.0.1:${polaris_port}/api/management/v1/catalogs/${catalog}" \
  -H "Authorization: Bearer ${token}" -H 'Polaris-Realm: POLARIS' \
  -H 'Accept: application/json')
if [[ "$catalog_delete_status" != "200" && "$catalog_delete_status" != "204" ]]; then
  echo "FAIL: Polaris management catalog cleanup returned HTTP ${catalog_delete_status}" >&2
  cat "$response_file" >&2
  exit 1
fi
catalog_created=false

echo "PASS: Apache Polaris REST Catalog and Iceberg S3 facade compatibility gate completed"
