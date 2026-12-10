#!/usr/bin/env bash
set -euo pipefail

# Comparable REST benchmark. Both implementations must receive the same
# payload, operation count, concurrency and authorization token. Output is CSV
# so it can be retained with the regression evidence.
base_url=${1:?usage: benchmark-rest.sh BASE_URL SERVICE_JWT [label]}
service_jwt=${2:?usage: benchmark-rest.sh BASE_URL SERVICE_JWT [label]}
label=${3:-storage}
operations=${BENCHMARK_OPERATIONS:-100}
payload_bytes=${BENCHMARK_PAYLOAD_BYTES:-4096}
concurrency=${BENCHMARK_CONCURRENCY:-1}
bucket="bench-$(date +%s)-$RANDOM"

for value_name in operations payload_bytes concurrency; do
  value=${!value_name}
  if [[ ! $value =~ ^[1-9][0-9]*$ ]]; then
    printf 'BENCHMARK_%s must be a positive integer (got %q)\n' "${value_name^^}" "$value" >&2
    exit 2
  fi
done

worker_count=$concurrency
if ((worker_count > operations)); then
  worker_count=$operations
fi

payload=$(mktemp /tmp/go-storage-benchmark.XXXXXX)
times_dir=$(mktemp -d /tmp/go-storage-benchmark-times.XXXXXX)
bucket_created=false

cleanup() {
  if [[ $bucket_created == true ]]; then
    curl -fsS -X POST "$base_url/bucket/$bucket/empty" -H "Authorization: Bearer $service_jwt" >/dev/null 2>&1 || true

    # Queue-backed empty operations can return before object deletion finishes.
    # Wait until a one-item listing is empty before attempting bucket deletion.
    bucket_deleted=false
    for ((attempt=0; attempt<240; attempt++)); do
      listing=$(curl -fsS -X POST "$base_url/object/list/$bucket" \
        -H "Authorization: Bearer $service_jwt" \
        -H 'Content-Type: application/json' \
        --data '{"prefix":"","limit":1,"offset":0}' 2>/dev/null) || listing=''
      compact_listing=${listing//[[:space:]]/}
      if [[ $compact_listing == '[]' || $compact_listing == 'null' ]]; then
        if curl -fsS -X DELETE "$base_url/bucket/$bucket" -H "Authorization: Bearer $service_jwt" >/dev/null 2>&1; then
          bucket_deleted=true
          break
        fi
      fi
      sleep 0.25
    done
    if [[ $bucket_deleted != true ]]; then
      printf 'benchmark cleanup did not delete bucket %s within 60 seconds\n' "$bucket" >&2
    fi
  fi

  rm -f "$payload"
  find "$times_dir" -type f -delete 2>/dev/null || true
  rmdir "$times_dir" 2>/dev/null || true
}
trap cleanup EXIT

dd if=/dev/zero of="$payload" bs="$payload_bytes" count=1 status=none
curl -fsS -X POST "$base_url/bucket" -H "Authorization: Bearer $service_jwt" -H 'Content-Type: application/json' --data "{\"id\":\"$bucket\",\"name\":\"$bucket\"}" >/dev/null
bucket_created=true

measure() {
  local phase=$1 method=$2 path=$3 data_arg=$4
  local start_ns end_ns elapsed status worker pid i key url
  local -a pids=()

  find "$times_dir" -type f -delete
  start_ns=$(date +%s%N)

  for ((worker=0; worker<worker_count; worker++)); do
    (
      for ((i=worker; i<operations; i+=worker_count)); do
        key="bench/object-$i.bin"
        url="$base_url/object/$bucket/$key"
        if [[ $path == get ]]; then
          url="$base_url/object/authenticated/$bucket/$key"
        fi

        if [[ $phase == get ]]; then
          if ! curl -fsS -o /dev/null -w '%{time_total}\n' "$url" \
            -H "Authorization: Bearer $service_jwt" >"$times_dir/$i"; then
            rm -f "$times_dir/$i"
            exit 1
          fi
        else
          if ! curl -fsS -o /dev/null -w '%{time_total}\n' -X "$method" "$url" \
            -H "Authorization: Bearer $service_jwt" \
            -H 'Content-Type: application/octet-stream' \
            -H 'x-upsert: true' \
            --data-binary "@$data_arg" >"$times_dir/$i"; then
            rm -f "$times_dir/$i"
            exit 1
          fi
        fi
      done
    ) &
    pids+=("$!")
  done

  status=0
  for pid in "${pids[@]}"; do
    if ! wait "$pid"; then
      status=1
    fi
  done
  end_ns=$(date +%s%N)

  if ((status != 0)); then
    printf '%s benchmark failed; successful request timings are in %s\n' "$phase" "$times_dir" >&2
    return 1
  fi

  for ((i=0; i<operations; i++)); do
    if [[ ! -s $times_dir/$i ]]; then
      printf '%s benchmark is missing timing for operation %d\n' "$phase" "$i" >&2
      return 1
    fi
  done

  elapsed=$(awk -v start="$start_ns" -v end="$end_ns" 'BEGIN { printf "%.9f", (end-start)/1000000000 }')
  awk -v label="$label" -v phase="$phase" -v n="$operations" -v bytes="$payload_bytes" \
    -v concurrency="$worker_count" -v elapsed="$elapsed" '
    { values[NR]=$1; sum+=$1 }
    END {
      asort(values)
      p50=values[int((NR+1)*0.50)]; p95=values[int((NR+1)*0.95)]
      printf "%s,%s,%d,%d,%d,%.6f,%.6f,%.6f,%.2f\n", label, phase, n, bytes, concurrency, sum/NR, p50, p95, n/elapsed
    }' "$times_dir"/*
}

# GET reads exactly the unique object set created by the measured PUT phase.
echo 'implementation,operation,operations,payload_bytes,concurrency,mean_seconds,p50_seconds,p95_seconds,ops_per_second'
measure put PUT put "$payload"
measure get GET get "$payload"
