#!/usr/bin/env bash
set -euo pipefail

# Credential-gated compatibility gate for real Iceberg REST providers. The
# probe creates and deletes a catalog projection, namespace, table, objects,
# multipart upload and tags. It never substitutes a mock when provider
# credentials/configuration are absent.

skip_or_fail() {
  local message=$1
  if [[ "${ICEBERG_PROVIDER_REQUIRE_CREDENTIALS:-false}" == "true" ]]; then
    echo "FAIL: ${message}" >&2
    exit 1
  fi
  echo "SKIP: ${message}" >&2
  exit 77
}

require_value() {
  local name=$1
  [[ -n "${!name:-}" ]] || skip_or_fail "${name} is required for a real-provider run"
}

provider=${ICEBERG_PROVIDER:-}
case "$provider" in
  s3tables|glue|polaris) ;;
  *) skip_or_fail "ICEBERG_PROVIDER must be s3tables, glue, or polaris" ;;
esac

if [[ "${ICEBERG_PROVIDER_ACK:-}" != "I_UNDERSTAND_REMOTE_TEST_CREATES_AND_DELETES_RESOURCES" ]]; then
  skip_or_fail "set ICEBERG_PROVIDER_ACK=I_UNDERSTAND_REMOTE_TEST_CREATES_AND_DELETES_RESOURCES"
fi

require_value ICEBERG_CATALOG_URL
require_value ICEBERG_CATALOG_AUTH_TYPE
require_value ICEBERG_CATALOG_PATH_MODE
require_value ICEBERG_SHARDS
require_value STORAGE_S3_ENDPOINT
require_value STORAGE_S3_REGION
require_value STORAGE_S3_BUCKET

case "$provider" in
  s3tables)
    [[ "$ICEBERG_CATALOG_AUTH_TYPE" == "sigv4" ]] || skip_or_fail "S3 Tables requires ICEBERG_CATALOG_AUTH_TYPE=sigv4"
    [[ "$ICEBERG_CATALOG_PATH_MODE" == "warehouse" ]] || skip_or_fail "S3 Tables requires ICEBERG_CATALOG_PATH_MODE=warehouse"
    [[ "${ICEBERG_CATALOG_SIGV4_SERVICE:-s3tables}" == "s3tables" ]] || skip_or_fail "S3 Tables requires ICEBERG_CATALOG_SIGV4_SERVICE=s3tables"
    ;;
  glue)
    [[ "$ICEBERG_CATALOG_AUTH_TYPE" == "sigv4" ]] || skip_or_fail "Glue requires ICEBERG_CATALOG_AUTH_TYPE=sigv4"
    [[ "$ICEBERG_CATALOG_PATH_MODE" == "glue" ]] || skip_or_fail "Glue requires ICEBERG_CATALOG_PATH_MODE=glue"
    [[ "${ICEBERG_CATALOG_SIGV4_SERVICE:-}" == "glue" ]] || skip_or_fail "Glue requires ICEBERG_CATALOG_SIGV4_SERVICE=glue"
    ;;
  polaris)
    [[ "$ICEBERG_CATALOG_AUTH_TYPE" == "token" ]] || skip_or_fail "Polaris requires ICEBERG_CATALOG_AUTH_TYPE=token for this gate"
    [[ "$ICEBERG_CATALOG_PATH_MODE" == "warehouse" ]] || skip_or_fail "Polaris requires ICEBERG_CATALOG_PATH_MODE=warehouse"
    require_value ICEBERG_CATALOG_AUTH_TOKEN
    ;;
esac

repo_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
probe_image=${ICEBERG_PROBE_IMAGE:-go-storage-iceberg-probe:local}
storage_base_url=${STORAGE_BASE_URL:-}
run_id="go-storage-${provider}-gate-${$}"
storage_container="${run_id}-api"
postgres_container="${run_id}-postgres"
provider_network="${run_id}-network"
storage_image="${run_id}:local"
started_service=false

cleanup() {
  if [[ "$started_service" == "true" ]]; then
    docker rm -f "$storage_container" >/dev/null 2>&1 || true
    docker rm -f "$postgres_container" >/dev/null 2>&1 || true
    docker network rm "$provider_network" >/dev/null 2>&1 || true
    docker image rm "$storage_image" >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT INT TERM

if [[ -z "$storage_base_url" ]]; then
  # A locally launched container cannot inherit host workload identity. Require
  # explicit temporary credentials for SigV4 profiles; callers may instead set
  # STORAGE_BASE_URL to test an already deployed workload-identity instance.
  if [[ "$ICEBERG_CATALOG_AUTH_TYPE" == "sigv4" ]]; then
    require_value AWS_ACCESS_KEY_ID
    require_value AWS_SECRET_ACCESS_KEY
  fi
  provider_port=${ICEBERG_PROVIDER_STORAGE_PORT:-15080}
  storage_base_url="http://127.0.0.1:${provider_port}"
  export ICEBERG_ENABLED=true
  export ICEBERG_CATALOG_SIGV4_SERVICE=${ICEBERG_CATALOG_SIGV4_SERVICE:-s3tables}
  export S3_PROTOCOL_ENABLED=true
  export S3_PROTOCOL_ACCESS_KEY_ID=provider-probe-access
  export S3_PROTOCOL_ACCESS_KEY_SECRET=provider-probe-secret
  export AUTH_JWT_SECRET=provider-probe-jwt-secret
  export ICEBERG_S3_DELETE_ENABLED=true

  docker network create "$provider_network" >/dev/null
  started_service=true
  docker run --detach --name "$postgres_container" --network "$provider_network" \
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
    echo "FAIL: provider-gate PostgreSQL did not become ready" >&2
    exit 1
  fi

  docker build --quiet -t "$storage_image" "$repo_dir" >/dev/null
  docker run --detach --name "$storage_container" --network "$provider_network" \
    -p "127.0.0.1:${provider_port}:5000" \
    -e SERVER_HOST=0.0.0.0 -e SERVER_PORT=5000 \
    -e DATABASE_URL=postgresql://postgres:postgres@"$postgres_container":5432/postgres?sslmode=disable \
    -e DB_BOOTSTRAP_ON_STARTUP=true \
    -e PG_QUEUE_ENABLE=true -e PG_QUEUE_WORKERS_ENABLE=true -e PG_QUEUE_POLL_INTERVAL=100ms \
    -e ICEBERG_ENABLED -e ICEBERG_CATALOG_URL -e ICEBERG_CATALOG_AUTH_TYPE \
    -e ICEBERG_CATALOG_AUTH_TOKEN -e ICEBERG_CATALOG_PATH_MODE \
    -e ICEBERG_CATALOG_SIGV4_SERVICE -e ICEBERG_SHARDS \
    -e STORAGE_BACKEND=s3 -e STORAGE_S3_ENDPOINT -e STORAGE_S3_REGION -e STORAGE_S3_BUCKET \
    -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY -e AWS_SESSION_TOKEN \
    -e S3_PROTOCOL_ENABLED -e S3_PROTOCOL_ACCESS_KEY_ID \
    -e S3_PROTOCOL_ACCESS_KEY_SECRET -e AUTH_JWT_SECRET \
    -e ICEBERG_S3_DELETE_ENABLED "$storage_image" >/dev/null

  ready=false
  for _ in $(seq 1 90); do
    if curl --fail --silent "${storage_base_url}/status" >/dev/null 2>&1; then
      ready=true
      break
    fi
    sleep 1
  done
  if [[ "$ready" != "true" ]]; then
    docker logs "$storage_container" >&2 || true
    echo "FAIL: go-storage did not become ready" >&2
    exit 1
  fi
else
  require_value S3_ACCESS_KEY_ID
  require_value S3_SECRET_ACCESS_KEY
  require_value STORAGE_JWT_SECRET
fi

docker build --quiet -f "$repo_dir/scripts/Dockerfile.iceberg-probe" -t "$probe_image" "$repo_dir" >/dev/null

docker run --rm --network host \
  -e "STORAGE_BASE_URL=${storage_base_url}" \
  -e "STORAGE_JWT_SECRET=${STORAGE_JWT_SECRET:-provider-probe-jwt-secret}" \
  -e "S3_ACCESS_KEY_ID=${S3_ACCESS_KEY_ID:-provider-probe-access}" \
  -e "S3_SECRET_ACCESS_KEY=${S3_SECRET_ACCESS_KEY:-provider-probe-secret}" \
  -e "S3_REGION=${STORAGE_S3_REGION}" \
  -e ICEBERG_REQUIRE_EXTENDED_S3=true \
  "$probe_image"

echo "PASS: real ${provider} Iceberg REST and S3 data-plane compatibility gate completed"
