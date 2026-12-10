#!/usr/bin/env bash
set -Eeuo pipefail

# Supplemental stdout-only observer. Never source acceptance-lock.sh or write
# into the run directory. The public entrypoint reads only the real /proc.
host_parse_cpu() {
  jq -Rsc '
    def safe_integer: type == "number" and . >= 0 and . <= 9007199254740991 and floor == .;
    split("\n") | map(select(test("^cpu[ \t]"))) |
    if length != 1 then error("missing aggregate cpu") else .[0] end |
    [splits("[ \t]+") | select(length > 0)] | .[1:] |
    if length < 8 or length > 10 or any(.[]; test("^[0-9]+$") | not)
    then error("invalid cpu counters") else map(tonumber) end |
    (if all(.[]; safe_integer) then . else error("unsafe cpu counter") end) as $values |
    ["user","nice","system","idle","iowait","irq","softirq","steal","guest","guestNice"] |
    to_entries | map({key:.value,value:($values[.key] // 0)}) | from_entries
  '
}

host_parse_psi() {
  local require_full=${1:-false}
  jq -Rsc --argjson requireFull "$require_full" '
    def number_pattern: "[0-9]+(?:[.][0-9]+)?";
    ("^(?<kind>some|full) avg10=(?<avg10>"+number_pattern+") avg60=(?<avg60>"+
      number_pattern+") avg300=(?<avg300>"+number_pattern+") total=(?<total>[0-9]+)$") as $pattern |
    split("\n") | map(select(length > 0)) |
    if length < 1 or length > 2 then error("invalid psi lines") else . end |
    map(if test($pattern) then capture($pattern) else error("invalid psi line") end |
      {key:.kind,value:{avg10:(.avg10|tonumber),avg60:(.avg60|tonumber),
        avg300:(.avg300|tonumber),totalMicros:(.total|tonumber)}}) |
    if ([.[].key]|unique|length) != length or ([.[].key]|index("some")) == null
    then error("invalid psi kinds") else . end |
    if all(.[]; all(.value.avg10,.value.avg60,.value.avg300; . >= 0 and . <= 100) and
      (.value.totalMicros >= 0 and .value.totalMicros <= 9007199254740991 and
       (.value.totalMicros|floor) == .value.totalMicros)) then . else error("invalid psi values") end |
    from_entries |
    if $requireFull and .full == null then error("missing full psi") else {some:.some,full:(.full // null)} end
  '
}

host_parse_mem_available() {
  jq -Rsc '
    split("\n") | map(select(startswith("MemAvailable:"))) |
    if length != 1 then error("missing MemAvailable") else .[0] end |
    if test("^MemAvailable:[ \t]+[0-9]+[ \t]+kB[ \t]*$")
    then capture("^MemAvailable:[ \t]+(?<value>[0-9]+)").value | tonumber
    else error("invalid MemAvailable") end |
    if . >= 0 and . <= 8796093022207 then . * 1024 else error("unsafe MemAvailable") end
  '
}

host_cpu_interval() {
  local current=$1 previous=$2 elapsed_ms=$3
  jq -cn --argjson current "$current" --argjson previous "$previous" --argjson elapsed "$elapsed_ms" '
    def absent($error): {seconds:null,totalTicks:null,stealTicks:null,stealPercent:null,error:$error};
    ["user","nice","system","idle","iowait","irq","softirq","steal"] as $keys |
    if $current == null or $previous == null then absent(null)
    elif $elapsed <= 0 then absent("cpu-interval-clock-regression")
    elif any($keys[]; $current[.] < $previous[.]) then absent("cpu-counter-regression")
    else [$keys[] | $current[.] - $previous[.]] | add as $total |
      if $total <= 0 then absent("cpu-counter-no-progress") else
        ($current.steal-$previous.steal) as $steal |
        {seconds:($elapsed/1000),totalTicks:$total,stealTicks:$steal,
         stealPercent:($steal*100/$total),error:null} end
    end
  '
}

host_read_state() {
  jq -ser '
    if length == 1 and (.[0] | type == "object") then .[0] else error("invalid state") end |
    if (.status|type) == "string" and (.status|test("^[A-Z_]+$")) and
       (.status != "RUNNING" or ((.pid|type) == "number" and .pid > 1 and
         .pid <= 2147483647 and (.pid|floor) == .pid))
    then [.status,(.pid|tostring)] | @tsv else error("invalid state identity") end
  ' "$1"
}

host_read_identity() {
  local raw rest
  local fields=()
  IFS= read -r raw <"$1" || return 1
  [[ "$raw" == *') '* ]] || return 1
  rest=${raw##*) }
  read -ra fields <<<"$rest"
  [[ ${#fields[@]} -ge 20 && ${fields[0]} =~ ^[A-Za-z]$ && ${fields[19]} =~ ^[0-9]+$ ]] || return 1
  printf '%s\t%s\n' "${fields[0]}" "${fields[19]}"
}

host_observer_sleep_cleanup() {
  if [[ -n ${host_sleep_pid:-} ]]; then
    kill "$host_sleep_pid" 2>/dev/null || true
    wait "$host_sleep_pid" 2>/dev/null || true
    host_sleep_pid=
  fi
}

# proc_root is an internal injection seam for isolated fixtures, not a CLI or
# environment setting. Only this function installs traps; sourcing is inert.
observe_host_pressure() {
  local run_dir=$1 interval=$2 maximum=$3 proc_root=$4
  local record status pid identity process_state start_ticks bound_pid= bound_start=
  local started=$SECONDS previous_cpu=null previous_ms=0 host_sleep_pid=
  local cpu psi_cpu psi_io psi_memory mem_available delta now_ms observed errors error_json
  local sleep_seconds remaining
  trap host_observer_sleep_cleanup EXIT
  trap 'exit 0' TERM INT
  while ((SECONDS - started < maximum)); do
    if ! record=$(host_read_state "$run_dir/state.json" 2>/dev/null); then
      echo 'host-pressure: invalid or unavailable run state' >&2
      return 1
    fi
    IFS=$'\t' read -r status pid <<<"$record"
    case "$status" in
      PASS|FAIL|FAILED|CANCELLED|STOPPED|INTERRUPTED) return 0 ;;
      RUNNING) ;;
      *) echo 'host-pressure: unrecognized run status' >&2; return 1 ;;
    esac
    [[ -z "$bound_pid" || "$pid" == "$bound_pid" ]] || return 0
    if ! identity=$(host_read_identity "$proc_root/$pid/stat" 2>/dev/null); then
      [[ -e "$proc_root/$pid/stat" ]] || return 0
      echo 'host-pressure: process identity is unreadable or invalid' >&2
      return 1
    fi
    IFS=$'\t' read -r process_state start_ticks <<<"$identity"
    [[ "$process_state" != Z && "$process_state" != X && "$process_state" != x ]] || return 0
    if [[ -z "$bound_pid" ]]; then bound_pid=$pid; bound_start=$start_ticks; fi
    [[ "$start_ticks" == "$bound_start" ]] || return 0

    errors=()
    cpu=$(host_parse_cpu <"$proc_root/stat" 2>/dev/null) || { cpu=null; errors+=(cpu-read-or-parse); }
    psi_cpu=$(host_parse_psi <"$proc_root/pressure/cpu" 2>/dev/null) || { psi_cpu=null; errors+=(psi-cpu-read-or-parse); }
    psi_io=$(host_parse_psi true <"$proc_root/pressure/io" 2>/dev/null) || { psi_io=null; errors+=(psi-io-read-or-parse); }
    psi_memory=$(host_parse_psi true <"$proc_root/pressure/memory" 2>/dev/null) || { psi_memory=null; errors+=(psi-memory-read-or-parse); }
    mem_available=$(host_parse_mem_available <"$proc_root/meminfo" 2>/dev/null) || { mem_available=null; errors+=(meminfo-read-or-parse); }
    now_ms=$(date +%s%3N)
    observed=$(date -u +%Y-%m-%dT%H:%M:%S.%3NZ)
    delta=$(host_cpu_interval "$cpu" "$previous_cpu" "$((now_ms - previous_ms))")
    error_json=$(jq -cn --args '$ARGS.positional' "${errors[@]}")
    jq -cn --arg observedAt "$observed" --argjson pid "$bound_pid" --arg startTimeTicks "$bound_start" \
      --argjson cpu "$cpu" --argjson delta "$delta" --argjson psiCPU "$psi_cpu" \
      --argjson psiIO "$psi_io" --argjson psiMemory "$psi_memory" \
      --argjson memAvailableBytes "$mem_available" --argjson errors "$error_json" '
      {schemaVersion:1,observedAt:$observedAt,pipeline:{pid:$pid,startTimeTicks:$startTimeTicks},
       cpu:{cumulative:$cpu,interval:($delta|del(.error))},
       psi:{cpu:$psiCPU,io:$psiIO,memory:$psiMemory},memAvailableBytes:$memAvailableBytes,
       collectionErrors:($errors + (if $delta.error == null then [] else [$delta.error] end))}
    '
    previous_cpu=$cpu
    previous_ms=$now_ms
    remaining=$((maximum - (SECONDS - started)))
    ((remaining > 0)) || break
    sleep_seconds=$interval
    ((sleep_seconds <= remaining)) || sleep_seconds=$remaining
    sleep "$sleep_seconds" &
    host_sleep_pid=$!
    wait "$host_sleep_pid" || true
    host_sleep_pid=
  done
}

host_pressure_main() {
  if [[ $# -lt 1 || $# -gt 3 ]]; then
    echo 'Usage: observe-host-pressure.sh RUN_DIR [INTERVAL_SECONDS=5] [MAX_SECONDS=108000]' >&2
    return 2
  fi
  local run_dir=$1 interval=${2:-5} maximum=${3:-108000}
  [[ "$interval" =~ ^[1-9][0-9]{0,5}$ && "$maximum" =~ ^[1-9][0-9]{0,6}$ &&
     -d "$run_dir" && -f "$run_dir/state.json" ]] || {
    echo 'host-pressure: require existing run state and positive integer second limits' >&2
    return 2
  }
  observe_host_pressure "$run_dir" "$interval" "$maximum" /proc
}

if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then host_pressure_main "$@"; fi
