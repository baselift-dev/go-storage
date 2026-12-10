#!/usr/bin/env bash

# Serialize every standalone acceptance scenario with performance/run.sh. The
# orchestrator deliberately closes its lock FD in workload children, so an
# internal child proves both ancestry and that its orchestrator still owns the
# exact lock. A direct invocation instead acquires the lock for its own lifetime.
acceptance_lock_guard() {
  local lock_file owner_pid owner_fd owner_target current parent found=false
  # All callers mutate the one fixed go-storage-acceptance Compose project.
  # Therefore neither direct callers nor alternate state roots may redirect
  # the lock and accidentally create two concurrent owners.
  lock_file=/tmp/go-storage-acceptance.lock
  if [[ -n ${ACCEPTANCE_LOCK_FILE:-} && "$ACCEPTANCE_LOCK_FILE" != "$lock_file" ]]; then
    echo "acceptance-lock: the fixed Compose project lock cannot be overridden" >&2
    return 2
  fi
  owner_pid=${ACCEPTANCE_LOCK_OWNER_PID:-}

  if [[ -n "$owner_pid" ]]; then
    [[ "$owner_pid" =~ ^[0-9]+$ ]] && ((owner_pid > 1)) || {
      echo "acceptance-lock: invalid internal owner PID" >&2
      return 2
    }
    owner_fd=/proc/$owner_pid/fd/9
    [[ -e "$owner_fd" ]] || {
      echo "acceptance-lock: orchestrator lock FD is absent" >&2
      return 2
    }
    owner_target=$(readlink -f -- "$owner_fd")
    [[ "$owner_target" == "$(readlink -f -- "$lock_file")" ]] || {
      echo "acceptance-lock: orchestrator owns a different lock" >&2
      return 2
    }

    current=$PPID
    for _ in $(seq 1 64); do
      if [[ "$current" == "$owner_pid" ]]; then
        found=true
        break
      fi
      [[ "$current" =~ ^[0-9]+$ ]] && ((current > 1)) && [[ -r /proc/$current/status ]] || break
      parent=$(awk '$1 == "PPid:" {print $2}' /proc/$current/status)
      [[ "$parent" =~ ^[0-9]+$ ]] || break
      current=$parent
    done
    [[ "$found" == true ]] || {
      echo "acceptance-lock: internal owner is not an ancestor" >&2
      return 2
    }

    # A separately opened descriptor must be unable to acquire the lock. This
    # distinguishes a merely open owner FD from the orchestrator's held flock.
    exec 8>"$lock_file"
    if flock -n 8; then
      flock -u 8 || true
      exec 8>&-
      echo "acceptance-lock: orchestrator does not hold the declared lock" >&2
      return 2
    fi
    exec 8>&-
    return 0
  fi

  mkdir -p -- "$(dirname -- "$lock_file")"
  exec 8>"$lock_file"
  flock -n 8 || {
    echo "acceptance-lock: acceptance environment is owned by another run" >&2
    return 2
  }
}

if acceptance_lock_guard; then
  acceptance_lock_status=0
else
  acceptance_lock_status=$?
fi
unset -f acceptance_lock_guard
if ((acceptance_lock_status != 0)); then
  return "$acceptance_lock_status" 2>/dev/null || exit "$acceptance_lock_status"
fi
unset acceptance_lock_status

# Execute a non-interactive command in its own session, return its exact status,
# and reap any descendant that survives the session leader. The new session
# prevents PTY job-control stops while stdin remains available for deliberate
# psql heredocs and other non-interactive streams used by the scenarios.
acceptance_process_group_alive() {
  local pgid=${1:-}
  [[ "$pgid" =~ ^[0-9]+$ ]] && ((pgid > 1)) || return 1
  ps -eo pgid=,stat= | awk -v target="$pgid" '
    $1 == target && $2 !~ /^Z/ { found=1 }
    END { exit(found ? 0 : 1) }
  '
}

acceptance_terminate_process_group() {
  local pgid=${1:-}
  acceptance_process_group_alive "$pgid" || return 0
  kill -TERM -- "-$pgid" >/dev/null 2>&1 || true
  for _ in $(seq 1 50); do
    acceptance_process_group_alive "$pgid" || return 0
    sleep 0.1
  done
  kill -KILL -- "-$pgid" >/dev/null 2>&1 || true
  for _ in $(seq 1 50); do
    acceptance_process_group_alive "$pgid" || return 0
    sleep 0.1
  done
  return 1
}

acceptance_run_timeout() {
  local limit=$1 kill_after=$2
  shift 2
  local saved_int saved_term saved_hup acceptance_timeout_signal=0 acceptance_timeout_pgid=
  # Callers that must distinguish an orchestrator signal from a child command
  # independently returning 129/130/143 read this immediately after the call.
  acceptance_last_timeout_signal=0
  saved_int=$(trap -p INT || true)
  saved_term=$(trap -p TERM || true)
  saved_hup=$(trap -p HUP || true)
  trap 'acceptance_timeout_signal=130; [[ -z "$acceptance_timeout_pgid" ]] || acceptance_terminate_process_group "$acceptance_timeout_pgid" || true' INT
  trap 'acceptance_timeout_signal=143; [[ -z "$acceptance_timeout_pgid" ]] || acceptance_terminate_process_group "$acceptance_timeout_pgid" || true' TERM
  trap 'acceptance_timeout_signal=129; [[ -z "$acceptance_timeout_pgid" ]] || acceptance_terminate_process_group "$acceptance_timeout_pgid" || true' HUP
  # The explicit fd-0 duplication prevents non-interactive Bash from applying
  # its implicit /dev/null stdin to the asynchronous session leader.
  setsid --wait timeout --foreground --signal=TERM --kill-after="$kill_after" \
    "$limit" "$@" 0<&0 8>&- &
  local pid=$! exit_code=0
  acceptance_timeout_pgid=$pid
  if wait "$pid"; then
    exit_code=0
  else
    exit_code=$?
  fi
  acceptance_terminate_process_group "$pid" || exit_code=1
  wait "$pid" 2>/dev/null || true
  ((acceptance_timeout_signal == 0)) || exit_code=$acceptance_timeout_signal
  trap - INT TERM HUP
  [[ -z "$saved_int" ]] || eval "$saved_int"
  [[ -z "$saved_term" ]] || eval "$saved_term"
  [[ -z "$saved_hup" ]] || eval "$saved_hup"
  # Consumed by sourced callers such as pre-soak-watchdog.sh.
  # shellcheck disable=SC2034
  acceptance_last_timeout_signal=$acceptance_timeout_signal
  return "$exit_code"
}

# Scenario scripts are also supported as guarded standalone probes. Bound every
# direct Docker/Compose call so a wedged CLI cannot outlive the scenario. Calls
# already wrapped by a shorter sampler timeout execute the real binary directly.
acceptance_docker_bin=$(type -P docker || true)
docker() {
  [[ -n "$acceptance_docker_bin" ]] || {
    echo "acceptance-lock: docker is unavailable" >&2
    return 127
  }
  acceptance_run_timeout 120s 5s "$acceptance_docker_bin" "$@"
}
