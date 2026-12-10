#!/usr/bin/env bash
set -Eeuo pipefail

source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/acceptance-lock.sh"

repo_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
compose_file=${ACCEPTANCE_COMPOSE_FILE:-$repo_dir/performance/compose.yaml}
project=${ACCEPTANCE_PROJECT:-go-storage-acceptance}
single_url=${ACCEPTANCE_SINGLE_URL:-http://127.0.0.1:15104}
output=${ACCEPTANCE_OUTPUT:-/dev/stdout}
fault_seconds=${ACCEPTANCE_FAULT_SECONDS:-8}
fault_marker=${ACCEPTANCE_FAULT_MARKER:-}
fault_marker_tmp=${fault_marker:+$fault_marker.$$.$RANDOM.tmp}
compose=(docker compose -p "$project" -f "$compose_file")
paused=()

if [[ "$project" != go-storage-acceptance ]]; then
  echo "refusing fault injection for Docker Compose project '$project'" >&2
  exit 2
fi
[[ "$single_url" =~ ^http://(127[.]0[.]0[.]1|localhost|\[::1\]):[0-9]+/?$ ]] || {
  echo "refusing non-loopback acceptance endpoint: $single_url" >&2
  exit 2
}
tmpdir=$(mktemp -d)

service_token() {
  local secret=$1
  printf '%s' "$secret" | python3 -c '
import base64, hashlib, hmac, json, sys
secret = sys.stdin.buffer.read()
def enc(value):
    return base64.urlsafe_b64encode(json.dumps(value, separators=(",", ":")).encode()).rstrip(b"=")
header = enc({"alg":"HS256","typ":"JWT"})
payload = enc({"role":"service_role","sub":"00000000-0000-0000-0000-000000000001"})
message = header + b"." + payload
signature = base64.urlsafe_b64encode(hmac.new(secret, message, hashlib.sha256).digest()).rstrip(b"=")
sys.stdout.buffer.write(message + b"." + signature)
'
}
token=$(service_token acceptance-single-jwt-secret)
auth_header=$tmpdir/auth.headers
printf 'Authorization: Bearer %s\n' "$token" >"$auth_header"
chmod 600 "$auth_header"
bucket="fault-$(date -u +%Y%m%d%H%M%S)-$RANDOM"
key=pre-fault.bin
cleanup_keys=("$key")
printf 'fault-oracle-%s' "$bucket" >"$tmpdir/payload"

clear_fault_marker() {
  [[ -n "$fault_marker" ]] || return 0
  rm -f -- "$fault_marker" "$fault_marker_tmp"
}

write_fault_marker() {
  local service=$1
  [[ -n "$fault_marker" ]] || return 0
  jq -n --arg service "$service" --arg owner fault-postgres-s3 \
    --arg startedAt "$(date -u +%Y-%m-%dT%H:%M:%SZ)" --argjson pid "$$" \
    '{activeDependencies:[$service],owner:$owner,startedAt:$startedAt,pid:$pid}' >"$fault_marker_tmp"
  mv "$fault_marker_tmp" "$fault_marker"
}

restore_all() {
  local status=$?
  trap - EXIT INT TERM
  for cid in "${paused[@]:-}"; do
    [[ -n "$cid" ]] && docker unpause "$cid" >/dev/null 2>&1 || true
  done
  clear_fault_marker
  local cleanup_key
  for cleanup_key in "${cleanup_keys[@]:-}"; do
    [[ -n "$cleanup_key" ]] && curl --max-time 10 --silent --output /dev/null -X DELETE \
      --header @"$auth_header" "$single_url/object/$bucket/$cleanup_key" || true
  done
  curl --max-time 10 --silent --output /dev/null -X DELETE --header @"$auth_header" "$single_url/bucket/$bucket" || true
  rm -rf "$tmpdir"
  exit "$status"
}
trap restore_all EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

container_for() {
  local service=$1 cid label
  cid=$("${compose[@]}" ps -q "$service")
  [[ -n "$cid" ]]
  label=$(docker inspect --format '{{index .Config.Labels "com.docker.compose.project"}}' "$cid")
  [[ "$label" == "$project" ]] || {
    echo "resolved $service to unexpected project '$label'" >&2
    exit 2
  }
  printf '%s' "$cid"
}

container_ready() {
  local cid=$1
  docker inspect "$cid" 2>/dev/null | jq -e '
    .[0].State.Running == true and .[0].State.OOMKilled == false and
    ((.[0].State.Health // null) == null or .[0].State.Health.Status == "healthy")
  ' >/dev/null
}

verify_existing() {
  local suffix=$1 object_key=$2 get
  get=$(curl --max-time 15 --silent --show-error -o "$tmpdir/get-$suffix" -w '%{http_code}' \
    --header @"$auth_header" "$single_url/object/authenticated/$bucket/$object_key")
  [[ "$get" == 200 ]]
  cmp "$tmpdir/payload" "$tmpdir/get-$suffix"
}

write_roundtrip() {
  local suffix=$1 object_key=$2 put
  put=$(curl --max-time 15 --silent --show-error -o "$tmpdir/put-$suffix" -w '%{http_code}' \
    -X POST --header @"$auth_header" -H 'x-upsert: true' -H 'content-type: application/octet-stream' \
    --data-binary "@$tmpdir/payload" "$single_url/object/$bucket/$object_key")
  [[ "$put" == 200 ]]
  verify_existing "$suffix" "$object_key"
}

curl --max-time 15 --fail --silent -X POST --header @"$auth_header" -H 'content-type: application/json' \
  --data "{\"id\":\"$bucket\",\"name\":\"$bucket\",\"public\":false}" "$single_url/bucket" >/dev/null
write_roundtrip baseline "$key"

events='[]'
for service in postgres minio; do
  fault_key="fault-attempt-$service.bin"
  post_key="post-recovery-$service.bin"
  cleanup_keys+=("$fault_key" "$post_key")
  cid=$(container_for "$service")
  started=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  write_fault_marker "$service"
  docker pause "$cid" >/dev/null
  paused+=("$cid")

  set +e
  failure_code=$(curl --max-time 4 --silent --show-error -o "$tmpdir/$service-fault.body" -w '%{http_code}' \
    -X POST --header @"$auth_header" -H 'x-upsert: true' -H 'content-type: application/octet-stream' \
    --data-binary "@$tmpdir/payload" "$single_url/object/$bucket/$fault_key" 2>"$tmpdir/$service-fault.stderr")
  failure_rc=$?
  set -e
  if [[ "$failure_rc" == 0 && "$failure_code" =~ ^2 ]]; then
    echo "$service outage returned unexpected HTTP $failure_code" >&2
    exit 1
  fi

  health_code=$(curl --max-time 4 --silent -o "$tmpdir/$service-health.body" -w '%{http_code}' "$single_url/health" || true)
  sleep "$fault_seconds"
  docker unpause "$cid" >/dev/null
  paused=("${paused[@]/$cid}")

  pre_fault_checksum_verified=false
  recovery_started=$(date +%s%3N)
  for _ in $(seq 1 60); do
    if verify_existing "recovery-$service" "$key" >/dev/null 2>&1; then
      pre_fault_checksum_verified=true
      break
    fi
    sleep 1
  done
  recovery_ms=$(( $(date +%s%3N) - recovery_started ))
  [[ "$pre_fault_checksum_verified" == true ]]
  post_recovery_write_verified=false
  for _ in $(seq 1 60); do
    if write_roundtrip "post-recovery-$service" "$post_key" >/dev/null 2>&1; then
      post_recovery_write_verified=true
      break
    fi
    sleep 1
  done
  [[ "$post_recovery_write_verified" == true ]]
  healthy=false
  for _ in $(seq 1 60); do
    if container_ready "$cid"; then
      healthy=true
      break
    fi
    sleep 1
  done
  [[ "$healthy" == true ]]
  clear_fault_marker
  ended=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  events=$(jq -c \
    --arg service "$service" --arg started "$started" --arg ended "$ended" \
    --arg code "${failure_code:-000}" --argjson rc "$failure_rc" \
    --arg healthCode "${health_code:-000}" --argjson recoveryMs "$recovery_ms" \
    '. + [{dependency:$service,startedAt:$started,endedAt:$ended,faultRequestHTTP:$code,
      faultRequestExit:$rc,healthHTTP:$healthCode,recoveryMs:$recoveryMs,checksumVerified:true,
      preFaultObjectChecksumVerified:true,postRecoveryWriteVerified:true}]' <<<"$events")
done

jq -n --arg status PASS --argjson events "$events" \
  '{scenario:"postgres-s3-faults",status:$status,events:$events}' | tee "$output"
