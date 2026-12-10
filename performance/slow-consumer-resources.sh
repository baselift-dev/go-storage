#!/usr/bin/env bash

# Source-only helpers. One bounded exec captures PID identity, memory, open FD
# identities and owned TCP sockets; no environment, request headers or bodies.
slow_monotonic_ms() {
  awk '{printf "%.0f\n", $1 * 1000}' /proc/uptime
}

slow_resource_snapshot() {
  local stage=$1 budget_ms=${2:-3000} started finished raw snapshot rc=0 remaining_ms parsed_finished
  [[ "$budget_ms" =~ ^[1-9][0-9]*$ ]] || return 2
  ((budget_ms <= 3000)) || budget_ms=3000
  started=$(slow_monotonic_ms)
  local limit
  printf -v limit '%d.%03ds' "$((budget_ms / 1000))" "$((budget_ms % 1000))"
  raw=$(acceptance_run_timeout "$limit" 1s "$acceptance_docker_bin" exec "$api_a_compose_id" sh -c '
    set -eu
    printf "PID\t"
    sed "s/^[^)]*) //" /proc/1/stat | awk "{print \$20}"
    printf "MEM\t"
    cat /sys/fs/cgroup/memory.current 2>/dev/null || cat /sys/fs/cgroup/memory/memory.usage_in_bytes
    count=0
    for entry in /proc/1/fd/*; do
      count=$((count + 1))
      [ "$count" -le 4096 ] || exit 1
      if ! target=$(readlink "$entry"); then
        # A descriptor that genuinely vanished is a normal concurrent close.
        # Permission/I/O failures on a still-present symlink must not erase a
        # leaked socket from the evidence. -e cannot be used for socket links.
        [ ! -L "$entry" ] || exit 1
        continue
      fi
      case "$target" in
        socket:*) kind=socket; identity=$(printf "%s" "$target" | tr -cd "0-9") ;;
        pipe:*) kind=pipe; identity=$(printf "%s" "$target" | tr -cd "0-9") ;;
        anon_inode:*) kind=anonymous; identity=- ;;
        *) kind=file; identity=- ;;
      esac
      printf "FD\t%s\t%s\t%s\n" "${entry##*/}" "$kind" "$identity"
    done
    awk "NR > 8193 {exit 1} FNR > 1 {print \"TCP\\t4\\t\" \$2 \"\\t\" \$3 \"\\t\" \$4 \"\\t\" \$10}" /proc/1/net/tcp
    awk "NR > 8193 {exit 1} FNR > 1 {print \"TCP\\t6\\t\" \$2 \"\\t\" \$3 \"\\t\" \$4 \"\\t\" \$10}" /proc/1/net/tcp6
  ') || rc=$?
  finished=$(slow_monotonic_ms)
  ((rc == 0 && finished >= started && finished - started <= budget_ms)) || return 1
  remaining_ms=$((budget_ms - (finished - started)))
  ((remaining_ms > 0)) || return 1
  printf -v limit '%d.%03ds' "$((remaining_ms / 1000))" "$((remaining_ms % 1000))"
  snapshot=$(timeout --signal=TERM --kill-after=1s "$limit" jq -Rsc --arg stage "$stage" --arg containerID "$api_a_compose_id" \
    --arg capturedAt "$(date -u +%Y-%m-%dT%H:%M:%S.%3NZ)" \
    --argjson started "$started" --argjson finished "$finished" '
    def integer: type == "number" and . >= 0 and floor == .;
    split("\n") | map(select(length > 0) | split("\t")) as $rows |
    [$rows[] | select(.[0] == "PID") | .[1]] as $pids |
    [$rows[] | select(.[0] == "MEM") | .[1] | tonumber] as $memory |
    [$rows[] | select(.[0] == "FD") |
      {fd:(.[1]|tonumber),kind:.[2],identity:.[3]}] as $fds |
    [$rows[] | select(.[0] == "TCP") |
      {family:(.[1]|tonumber),local:.[2],remote:.[3],state:.[4],inode:.[5]}] as $tcp |
    if ($rows | all(.[];
         ((.[0] == "PID" or .[0] == "MEM") and length == 2) or
         (.[0] == "FD" and length == 4) or (.[0] == "TCP" and length == 6)) | not) or
       ($pids|length) != 1 or ($pids[0]|test("^[1-9][0-9]*$")|not) or
       ($memory|length) != 1 or ($memory[0]|integer|not) or ($fds|length) == 0 or
       ($fds|length) > 4096 or ([$fds[].fd]|unique|length) != ($fds|length) or
       ($fds | all(.[]; (.fd|integer) and
         (if .kind == "socket" or .kind == "pipe" then (.identity|test("^[1-9][0-9]*$"))
          else (.kind == "file" or .kind == "anonymous") and .identity == "-" end)) | not) or
       ($tcp | all(.[]; (.family == 4 or .family == 6) and
         (.state|test("^[0-9A-F]{2}$")) and (.inode|test("^[0-9]+$")) and
         (if .family == 4 then
           (.local|test("^[0-9A-F]{8}:[0-9A-F]{4}$")) and (.remote|test("^[0-9A-F]{8}:[0-9A-F]{4}$"))
          else (.local|test("^[0-9A-F]{32}:[0-9A-F]{4}$")) and (.remote|test("^[0-9A-F]{32}:[0-9A-F]{4}$")) end)) | not)
    then error("invalid resource snapshot") else
      INDEX($tcp[]; .inode) as $tcpIndex |
      {stage:$stage,containerID:$containerID,pidStartTicks:$pids[0],capturedAt:$capturedAt,
       startedMonotonicMs:$started,finishedMonotonicMs:$finished,
       memoryBytes:$memory[0],fdCount:($fds|length),descriptors:$fds,
       sockets:[$fds[] | select(.kind == "socket") | . as $fd |
         $tcpIndex[$fd.identity] // empty | . + {fd:$fd.fd}]}
    end' <<<"$raw") || return 1
  parsed_finished=$(slow_monotonic_ms)
  ((parsed_finished >= finished && parsed_finished - started <= budget_ms)) || return 1
  snapshot=${snapshot/\"finishedMonotonicMs\":$finished/\"finishedMonotonicMs\":$parsed_finished}
  printf '%s\n' "$snapshot"
}

slow_capture_resources() {
  local stage=$1 budget_ms=${2:-3000} snapshot
  snapshot=$(slow_resource_snapshot "$stage" "$budget_ms") || return 1
  local ticks
  ticks=$(jq -er '.pidStartTicks' <<<"$snapshot") || return 1
  if [[ -n ${slow_api_start_ticks:-} && "$ticks" != "$slow_api_start_ticks" ]]; then
    return 1
  fi
  slow_api_start_ticks=$ticks
  printf '%s\n' "$snapshot" >>"$tmpdir/resource-snapshots.jsonl" || return 1
  current_resource_snapshot=$snapshot
  current_memory=$(jq -er '.memoryBytes' <<<"$snapshot") || return 1
  current_fd=$(jq -er '.fdCount' <<<"$snapshot") || return 1
}

write_slow_failure_artifact() {
  local exit_code=$1 failed_at=$2 target temporary
  [[ -n ${tmpdir:-} && -d "$tmpdir" ]] || return 1
  target=${output:-/dev/stdout}
  if [[ "$target" == /dev/stdout ]]; then
    temporary=$(mktemp "$tmpdir/failure.XXXXXX") || return 1
  else
    temporary=$(mktemp "${target}.failed.XXXXXX") || return 1
  fi
  [[ -f "$tmpdir/resource-snapshots.jsonl" ]] || : >"$tmpdir/resource-snapshots.jsonl"
  [[ -f "$tmpdir/healthy-summary.json" ]] || printf 'null\n' >"$tmpdir/healthy-summary.json"
  [[ -f "$tmpdir/warmup-summary.json" ]] || printf 'null\n' >"$tmpdir/warmup-summary.json"
  if ! timeout --signal=TERM --kill-after=1s 3s jq -n \
    --arg phase "${failure_phase:-preflight}" --arg reason "${failure_reason:-unexpected command failure}" \
    --arg failedAt "$failed_at" --argjson exitCode "$exit_code" \
    --argjson baselineFD "${baseline_fd:-null}" --argjson limitFD "${fd_limit:-null}" \
    --argjson finalFD "${final_fd:-null}" \
    --argjson burst "${connection_burst:-null}" \
    --rawfile snapshots "$tmpdir/resource-snapshots.jsonl" \
    --rawfile warmup "$tmpdir/warmup-summary.json" \
    --rawfile healthy "$tmpdir/healthy-summary.json" '
      ($snapshots | split("\n") | map(select(length > 0) |
        try (fromjson | if type == "object" then . else null end) catch null)) as $parsed |
      (try ($healthy|fromjson) catch null) as $healthyParsed |
      (try ($warmup|fromjson) catch null) as $warmupParsed |
      {schemaVersion:3,scenario:"slow-consumer",status:"FAILED",exitCode:$exitCode,
       failurePhase:$phase,failureReason:($reason[0:2048]),failedAt:$failedAt,
       fileDescriptors:{baseline:$baselineFD,limit:$limitFD,final:$finalFD},
       resourceSnapshots:$parsed,healthyLoad:$healthyParsed,preconditioning:{warmup:$warmupParsed,connectionBurst:$burst},
       collectionErrors:([range(0;$parsed|length) | select($parsed[.] == null) |
         "invalid resource snapshot: \(.)"] +
         (if $healthyParsed == null and ($healthy|gsub("[[:space:]]";"")) != "null"
          then ["invalid healthy summary"] else [] end) +
         (if $warmupParsed == null and ($warmup|gsub("[[:space:]]";"")) != "null"
          then ["invalid warmup summary"] else [] end))}
    ' >"$temporary"; then
    rm -f -- "$temporary"
    return 1
  fi
  chmod 600 "$temporary" || { rm -f -- "$temporary"; return 1; }
  if [[ "$target" == /dev/stdout ]]; then
    local status=0
    cat "$temporary" || status=$?
    rm -f -- "$temporary"
    return "$status"
  fi
  mv -f -- "$temporary" "$target" || { rm -f -- "$temporary"; return 1; }
}
