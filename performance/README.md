# Performance and reliability acceptance

**English (default)** | [简体中文](./README.zh-CN.md)

This directory contains the executable performance and reliability acceptance
gate for go-storage. It runs in the fixed Docker Compose project
`go-storage-acceptance` and does not reuse or stop the repository's development
containers. The stack has two multitenant API Pods, a queue worker, a
single-tenant API for the S3/Vector/Iceberg probes, PostgreSQL, MinIO, and an
Apache Iceberg REST Catalog fixture.

The Compose stack uses isolated, persistent named volumes. They are **not**
assumed to be fresh, and the harness never deletes them automatically. Before a
full run it checks the exact acceptance database/tenant topology and requires
the residual assertions to converge to a clean state before recording the
container baseline. Review retained artifacts before manually removing any
volumes.

## Acceptance scope

### Capacity and tenant distribution

`ACCEPTANCE_PEAK_RPS` explicitly defines 100% in storage transactions per
second and must be a positive multiple of four so every percentage is exact.
The full 72-hour gate currently accepts `4..32` tx/s; 32 tx/s is the highest
workpoint covered by the bounded queue-maintenance contract, so a higher target
requires a separately sized and validated queue profile rather than bypassing
this ceiling.
One transaction is a PUT, checksum-verified GET, and DELETE lifecycle.
The open-loop capacity ladder runs five percentages, each with warm-up,
measurement, and recovery, producing exactly 15 summaries:

| Percentage | Warm-up | Measurement | Recovery load |
| --- | --- | --- | --- |
| 25% | 5 minutes | 15 minutes | 25% for 5 minutes |
| 50% | 5 minutes | 15 minutes | 25% for 5 minutes |
| 75% | 5 minutes | 15 minutes | 25% for 5 minutes |
| 100% | 5 minutes | 15 minutes | 25% for 5 minutes |
| 125% | 5 minutes | 15 minutes | 50% for 5 minutes |

Every summary records scheduled, issued, completed, dropped, failed, and
successful transactions; achieved throughput; per-tenant counts; latency
percentiles; and checksum/cleanup failures. The validator requires a schedule
ratio between 0.99 and 1.01. Strict stages must achieve at least 95% of their
configured target TPS with no operation errors or drops. The 125% overload
stages and the 72-hour soak must achieve at least 80% of their configured target
TPS and remain within their persisted error/drop budgets.

All load phases select `acceptance-00` for 70% of traffic while keeping all
seven cold tenants active. Capacity validation uses a sample-size-aware band;
the full soak requires a 68%-72% hot share and a balanced distribution of the
remaining traffic across the seven cold tenants. Payload sizes are 4 KiB,
64 KiB, and 1 MiB, and keys are independent rather than one serialized hot key.

The ladder is characterization evidence, not a production capacity signature.
There is no user-supplied latency SLO in this repository, and running through
125% neither proves 30% production headroom nor selects a safe production
peak. Production sign-off still needs a workload-specific latency/error SLO and
a measured operating point with at least the required headroom below the
observed knee.

### Protocol and failure scenarios

The seven pre-soak scenarios are:

- **TUS cross-Pod:** create, PATCH, HEAD, and finalize across both direct API
  endpoints, including a same-offset race that must resolve to one `204` and
  one `409`, with no staging chunks left behind.
- **Tenant isolation:** same-tenant cross-Pod read and checksum verification,
  plus a different tenant that must be denied access to the owner's bucket and
  object.
- **S3 multipart:** three-part multipart completion, whole-object SHA-256
  verification, and aborted-upload cleanup. Before its first S3 request, the
  probe binds `http://127.0.0.1:15104/s3` to the Compose `single:5000`
  published port and records the exact healthy container identity.
- **Vector ANN recall:** deterministic pgvector/HNSW recall@10 against an exact
  in-memory cosine oracle, including result count/order/distance validation,
  an HNSW query-plan check, and an observed HNSW index-scan increment for every
  API query.
  The full default is 5,000 vectors, dimension 128, and 200 queries. Both full
  and smoke gates fix aggregate recall@10 at `>= 0.95` and per-query recall@10
  p5 at `>= 0.80`, so aggregate success cannot hide a severely degraded query
  tail.
- **Slow consumers:** four throttled 32 MiB downloads at 64 KiB/s while healthy
  mixed traffic continues. Every stream must receive HTTP 200 and a first body
  byte, make sustained prefix-correct progress, and remain incomplete at the
  observation boundary. Schema v3 first runs one fixed, same-seed healthy
  workload and one batch of four overlapping, checksum-verified full downloads
  to initialize the connection pools. Only then do three stable samples fix
  the FD baseline; failures never trigger another warmup or baseline increase.
  Memory accounting starts before either warmup. The gate tracks four incoming
  and four upstream MinIO socket inodes, including reused upstream connections.
  Within 30 seconds of the first client cancellation, five consecutive samples
  must show all eight inodes absent from the API process and total FDs at most
  baseline + 2. Bounded PID/container-bound snapshots and failure artifacts
  preserve the diagnostic evidence; source cleanup precedes success publication.
  Both offline validators independently enforce the shared frozen contract.
  This validates HTTP streaming transport backpressure
  and client-cancellation cleanup; it does **not** claim an application
  outbound queue, drop counter, or server-initiated slow-client close policy.
- **PostgreSQL and S3-compatible storage faults:** PostgreSQL and MinIO are
  paused independently. Requests must fail during the outage, the pre-fault
  object must retain its checksum, and a new write/read must succeed after
  recovery.
- **Iceberg Catalog deletion/reconcile:** a table-backed catalog is deleted
  while the external REST Catalog is unavailable. The gate verifies tombstone
  and retry state, then recovery, remote deletion, local metadata cleanup,
  reservation/slot release, queue archival, and zero warehouse residue.
  Failures preserve already collected full resource snapshots, sampling times,
  phase and exit code in an atomic `FAILED` artifact before restoring Catalog.
  Serialization failures do not prevent restoration or guarded cleanup; a
  restoration/cleanup failure cannot leave a successful terminal status.
  Full-row fingerprints remain diagnostic evidence. Ownership comparisons
  validate resource identity and reservation/slot mappings, then exclude only
  reservation UUID/creation/lease timestamps and table update timestamps that
  a normal background reconcile can refresh. Every other field is compared;
  counts alone are insufficient. Both validators independently repeat this
  check using the frozen `iceberg-ownership.jq` module. Historical failures
  are preserved, not retroactively reclassified as successful.

MinIO is the S3-compatible fault fixture; it is not AWS S3. The local Apache
Catalog and MinIO probes do not validate AWS S3 Tables, Glue, IAM, workload
identity, cloud pagination, or production network behavior.

### Soak and resource evidence

The default 72-hour clock starts only after the capacity ladder and all seven
pre-soak scenarios pass. A shorter, explicit 24-hour acceptance run is also
supported with `ACCEPTANCE_SOAK_DURATION=24h`; the persisted `config.json`
duration is the validator's source of truth. The soak runs at 60% of the
configured peak with a five-minute 100% burst every hour and preserves
checksum evidence for every operation.

The acceptance worker uses `PG_QUEUE_TENANT_JOB_LIMIT=16` and
`PG_QUEUE_TENANT_CONCURRENCY=2`. These bounds let the hot tenant drain delete
and webhook jobs concurrently while keeping the PostgreSQL pool bounded. Keep
the watchdog live queue cap at 4,096; raising that cap would hide backlog
growth rather than increase capacity.

An independently supervised five-second watchdog starts before the capacity
ladder and remains active through pre-soak convergence. Its immutable contract
requires at least 1,400 samples and 7,400 seconds of coverage, a maximum
15-second gap, 5 GiB free space, and unchanged healthy identities for all seven
containers except the dependency named by an atomic fault marker. Capacity does
not start until the first watchdog sample passes. The harness requires Docker
data and acceptance artifacts to share the monitored filesystem; it fails
preflight instead of leaving a second Docker filesystem outside the growth gate.
Every watchdog sample recomputes all-DB queue totals and enforces their hard
caps; every capacity warmup, measurement, and recovery stage also commits an
all-DB queue snapshot before the next stage begins.

During the default 72-hour soak the harness runs:

- 11 six-hour protocol regressions at hours 6 through 66, each covering TUS,
  multipart, and Vector ANN recall;
- three dependency fault cycles at hours 6, 30, and 54, each covering
  PostgreSQL/MinIO and Iceberg Catalog recovery;
- a resource sample every 60 seconds, requiring at least 4,000 samples and
  258,000 seconds of coverage, no adjacent gap above 130 seconds, and first/last
  samples aligned with the actual soak window within that same bound.

For a 24-hour soak the same schedule is derived from the duration: three
protocol regressions at hours 6, 12, and 18, and one dependency fault cycle at
hour 6. Resource samples cover exactly `postgres`, `minio`, `iceberg-rest`, `api-a`,
`api-b`, `single`, and `worker`. They record identity, running/health/OOM/restart
state, memory and PID counts, PostgreSQL connections/database growth, MinIO
growth, filesystem consumption, active fault markers, and collection errors.
An independent one-second marker observer must match all nine declared fault
windows (PostgreSQL, MinIO, and Catalog in each of three rounds) to their
scenario timelines and to a nearby full resource sample. MinIO growth accepts
only a successful, single-record `du -sb /data` result. Baseline and sampler use
the same collector: up to 32 attempts within the existing ten-second total
budget, with a timeout inside the container as well as outside it. Concurrent
deletion can invalidate a traversal; its partial numeric output is never used.
Permission/I/O errors and malformed output fail closed. `minioCollection`
preserves each attempt's exit status, duration, classification, and bounded,
redacted stderr. This remains apparent-tree bytes, not filesystem-wide usage;
disk growth limits are unchanged.
Only the dependency named by an active fault marker may be unavailable. A
container replacement, restart, OOM, API/worker outage, malformed marker,
sampler exit, heartbeat exit, collection failure outside a declared fault, or
configured resource-growth violation fails the run. A final container identity
and health gate closes the last sampling-interval gap.

Queue state has hard gates across `control`, all eight tenant databases, and
`storage_single`: `created+retry <= 4096`, `active <= 512`, failed/cancelled/DLQ
states equal zero, and live/archive completed counts remain below peak-derived
caps. The validator recomputes totals from every database, checks the late-soak
archive trend, and requires live completed rows to converge to zero at idle
pre-soak/final boundaries. WAL size, replication-slot lag, and metrics-family
cardinality remain observation-only; target-environment sign-off must assign
workload-specific limits to those fields.

The final validator requires exact scenario counts, the configured soak duration
of load elapsed time (at least 24 hours for a full run), clean queues and
temporary resources, zero object/warehouse residue, a valid immutable harness
manifest, and matching configuration, runtime, and final-evidence hashes. A
smoke result is never a substitute for the full elapsed-time gate. The run
cannot become `PASS`, and `result.json` is not committed, until the configured
soak and final validation have completed.

## Prerequisites

- Docker Engine and Docker Compose v2;
- Go 1.25 (automatic toolchain selection is supported);
- `curl`, `jq`, OpenSSL, `python3`, AWS CLI v2, and standard GNU/Linux shell
  utilities used by the scripts;
- at least 20 GiB of free space before startup. From capacity through pre-soak
  and the 72-hour soak, falling below 5 GiB fails the run.

All published acceptance endpoints must remain loopback-only. Fault injection
is refused unless the Compose project name is exactly
`go-storage-acceptance`.

## Commands

Run these commands from the repository root:

```bash
# Build and start the isolated acceptance environment, provision the exact
# tenant topology, and build the load/recall tools.
./performance/run.sh up

# Short end-to-end harness validation. This exercises every scenario but does
# not satisfy the configured full-soak acceptance boundary.
./performance/run.sh smoke

# Optional standalone capacity characterization.
ACCEPTANCE_PEAK_RPS=32 ./performance/run.sh capacity

# Start the full detached acceptance pipeline. The default is 72h; choose 24h
# explicitly when running the shorter soak. Set 100% explicitly from the
# expected production workload; do not treat this example value as a default.
ACCEPTANCE_SOAK_DURATION=24h ACCEPTANCE_PEAK_RPS=32 ./performance/run.sh start-soak

# Print authoritative state and the most recent pipeline log lines.
./performance/run.sh status
```

`status` exits `0` only for an authenticated completed `PASS`; it exits `1` for
`FAILED`, `2` for a healthy `RUNNING` pipeline, `3` for a stale process
identity, `4` for an unexpected state value, and `5` when a claimed `PASS`
cannot be authenticated against its immutable validator and evidence hashes.
Account for the non-zero running status in scripts that use `set -e`.

A short capacity debug run can override stage durations:

```bash
ACCEPTANCE_CAPACITY_WARMUP=10s \
ACCEPTANCE_CAPACITY_MEASURE=30s \
ACCEPTANCE_CAPACITY_RECOVERY=5s \
ACCEPTANCE_PEAK_RPS=50 \
./performance/run.sh capacity
```

## State and evidence

The canonical root is `artifacts/production-acceptance/`:

- `state/active-run` points to the authoritative full run directory;
- `state/tenants.json`, `state/single.token`, and related durable credential
  state are mode `0600`;
- `runs/<run-id>/state.json` is the authoritative lifecycle state;
- `runs/<run-id>/pipeline.log` and `heartbeat.log` contain supervisor progress;
- `runs/<run-id>/config.json` freezes peak, budgets, time boundaries, sampling,
  image ID, and application-source hash; the image carries the same source hash
  as an OCI label and the final validator cross-checks both identities;
- `runs/<run-id>/harness-manifest.json` and `harness/` preserve the immutable
  scripts, binaries, environment, and checksums used for that run;
- capacity, pre-soak, periodic, fault, load-event, and resource artifacts live
  below the same run directory;
- `final-evidence.json`, `runtime.json`, `residuals.json`,
  `final-container-gate.json`, and finally `result.json` form the completion
  evidence.

For direct inspection:

```bash
RUN_DIR=$(<artifacts/production-acceptance/state/active-run)
jq . "$RUN_DIR/state.json"
tail -n 100 "$RUN_DIR/pipeline.log"

# Revalidate a completed immutable run offline.
./performance/validate-run.sh "$RUN_DIR"
```

The credential handling guarantee is deliberately narrow: generated JWTs and
dynamic bearer tokens are not placed in command-line argument vectors or
written to result artifacts, and durable token/header state files are mode
`0600`. The isolated Compose fixture intentionally uses fixed, non-production
PostgreSQL, MinIO, S3, Catalog, and Admin credentials; those values are visible
in Compose configuration and some process arguments. Credentials can also
exist transiently in process memory or environment where an integration
requires them. This harness is not a general secret-management boundary.

## Supplemental S3 denial diagnostics

An intermittent backend `Access Denied` needs the provider's error code and
request ID; the API error string alone does not prove a policy or signature
failure. A read-only companion can observe MinIO HTTP 403 responses without
replacing the running image or modifying its frozen harness:

```bash
RUN_DIR=$(<artifacts/production-acceptance/state/active-run)
DIAGNOSTIC_PARENT=$(mktemp -d artifacts/production-acceptance/s3-diagnostics.XXXXXX)
nohup setsid --fork bash performance/observe-minio-errors.sh "$RUN_DIR" "$DIAGNOSTIC_PARENT/trace" \
  >"$DIAGNOSTIC_PARENT/observer.log" 2>&1 </dev/null
bash performance/minio-error-trace-test.sh
```

Confirm `trace/observer.json` exists and its `observerPID` is actually alive;
successful detachment alone is not proof that capture started.
The companion verifies the actual pipeline PID and Compose container identity,
uses a timeout **inside** the container so terminating `docker exec` cannot leave
an unbounded trace process, and stops when the pipeline ends or after 28 hours.
It preserves only allowlisted diagnostic fields, never raw headers, object
paths, query strings, bodies, or credentials. Subscriptions reconnect every
55 seconds and are capped at 256 records each; output stops at a 16 MiB
threshold, with at most one subscription's bounded output beyond it. Collector
exit codes and redacted client errors remain visible. This is supplemental
evidence, not an acceptance gate or proof of error-free coverage across gaps.

The load generator recognizes the exact HTTP 400 / `statusCode:"404"` /
`code:"NoSuchKey"` response as an already-absent object **only after a failed
PUT**. That prevents a spurious cleanup failure; the original upload error and
strict-stage failure remain. A missing object after a successful PUT still
fails. Source changes do not retrofit an already-frozen run's load binary.

Cleanup has a separate, bounded recovery policy: at most 60 seconds and 16
DELETE attempts, with exponential backoff from 100 ms to 2 seconds. Only
transport failures, HTTP 408/429, and 5xx responses are retryable; PUT/GET and
authorization/validation failures are not retried. Missing data after a
successful PUT remains a failure on the first DELETE; absence following an
ambiguous retryable DELETE can establish cleanup convergence only after a
checksum-verified GET. The summary persists the cleanup policy and attempt,
retry, recovery, and dropped-diagnostic counters. Detailed diagnostics remain
capped at 100 entries. Strict capacity stages additionally require zero
cleanup retries, so recovery cannot hide an unexpected operation failure.

The supervisor gives load-bearing process groups a fixed 75-second TERM drain
and timeout kill grace, so the 60-second cleanup budget can finish and publish
its summary. Generic short command overrides cannot shorten that drain; other
commands retain their existing bounded shutdown. Dependency faults are not
reported as missing tenants: typed database timeouts use the native HTTP 544
`DatabaseTimeout` contract, without retrying PUT/GET or exposing connection details.

Queue polling and maintenance now retry typed transient PostgreSQL failures with
bounded exponential backoff. Readiness is refreshed only after a successful
maintenance/poll cycle; authentication, schema, and configuration errors remain
terminal. This does not retry arbitrary request/job handlers or promise exactly-once
external side effects.

Resource schema v2 attributes each permitted dependency outage to the specific
container/metrics probe and its observation interval. A later fault marker cannot
excuse an earlier probe failure. Marker removal is handled as a normal boundary,
while persistent malformed markers and corrupt observer records fail closed.
Observer JSONL reads/writes are locked to prevent partial-line observations. Final
validation correlates the per-probe evidence with independent observer records and
the actual fault scenario windows; restarts, replacements, OOM, and non-dependency
collection errors remain fatal.

Each sample must also contain complete filesystem and running-container metrics;
missing PostgreSQL metrics are accepted only with the matching declared fault and
explicit probe error. A success envelope cannot coexist with a failure for the
same probe, and multiple marker documents or duplicate service containers are
rejected. These checks do not relax the workload or resource budgets.

## Supplemental host scheduling diagnostics

To investigate tail-latency spikes, an independent read-only companion can
sample host CPU counters, scheduling/I/O/memory pressure, and available memory:

```bash
RUN_DIR=$(<artifacts/production-acceptance/state/active-run)
HOST_DIAGNOSTIC_DIR=$(mktemp -d artifacts/production-acceptance/host-pressure.XXXXXX)
(umask 077; bash performance/observe-host-pressure.sh "$RUN_DIR" 5 108000 \
  >"$HOST_DIAGNOSTIC_DIR/events.jsonl")
```

This foreground command samples every five seconds for at most 30 hours. It
also stops when the pipeline ends or its PID/start-time identity changes. Use
at most one such companion per run. Before starting, verify that the state PID
is the intended live pipeline: the observer binds its current start time, but
does not independently authenticate the command identity at first attachment.
It reads only allowlisted `/proc` files and
the run state; it does not call Docker, PostgreSQL, S3, or HTTP, and does not
change the immutable run. The first sample has no interval CPU/steal value;
collection errors remain explicit rather than becoming zero pressure.

These are host-wide observations, including unrelated workloads. CPU pressure
is scheduling stall time, not utilization; neither it nor checkpoint overlap
alone proves the cause of a request spike. Keep this supplemental evidence
outside the run directory. It is not an acceptance gate, does not relax any
budget, and does not turn an error-free run into a production latency guarantee.

## Isolated harness regressions

These source-level tests extract the actual helper functions and predicates,
use private temporary fixtures, and do not acquire the acceptance lock, call
Docker/HTTP, or modify a running test:

```bash
bash performance/watchdog-marker-test.sh
bash performance/validate-run-artifact-test.sh
bash performance/host-pressure-test.sh
bash performance/slow-consumer-resources-test.sh
bash performance/slow-consumer-validator-test.sh
bash performance/iceberg-failure-artifact-test.sh
bash performance/iceberg-ownership-test.sh
bash performance/iceberg-validator-test.sh
bash performance/iceberg-deadline-test.sh
bash performance/iceberg-fault-window-test.sh
```

They cover marker read/projection failures and bounded timeouts, strict
single-document JSON artifacts (JSONL remains multi-record), and the minimum
resource sample count derived from soak duration: 1,333 for 24h and 4,000 for
72h. The Iceberg fixture additionally checks atomic failure output, complete
resource snapshots, bounded serializer failures and cleanup exit semantics.
The Iceberg validator regression passes 217 self-contained synthetic fixtures:
434 checks against the actual predicates extracted from both validators. It
allows the four documented operational-field updates, but rejects same-count
resource replacements, invalid/missing identity, missing/duplicate documents,
forged schema/ownership declarations, and recovered-resource residue. It also
rejects missing, malformed or reversed timelines, over-budget recovery,
inconsistent job identities/retry policy, and incorrect remote namespace
bindings. This is local fixture evidence, not a Docker integration result.
The deadline regression passes 11 isolated cases. The 90-second recovery budget
is checked before queries and after sampling, with query timeouts reduced to
the remaining budget; offline lifecycle validation independently checks the
recorded window. A late successful query cannot turn an expired probe into PASS.
The separate fault-window regression passes 35 cases against the actual Catalog
expectation producer and both observer/probe-correlation matchers; these cases
are not included in the 217 lifecycle fixtures. Only the derived observation
window rounds its start down and end up to whole seconds, extending each end by
less than one second so millisecond Catalog timelines can match second-precision
markers. Raw timestamps and the exact 90-second recovery gate remain unchanged.
The cases cover second/minute/day boundaries and reject malformed, reversed or
duplicate timelines, out-of-window observations, and incorrect owner/dependency.
They do not replace protocol, capacity, fault, or full-duration acceptance.

The broader `pre-soak-safety-test.sh` also acquires the fixed acceptance lock,
even with its Docker mock. Run it only after the authoritative pipeline has
released that lock; do not bypass the guard or stop a healthy run for it.
Working-tree fixes do not modify an existing run's frozen harness. Record
source-only regression results separately from that run's acceptance evidence.

## PASS boundary

`PASS` means that the persisted configuration and validator contracts for this
specific image, host, workload, and local dependency fixtures all succeeded. It
requires zero checksum mismatch, cross-tenant disclosure, incomplete protocol
cleanup, bad queue state, unexpected process exit, or unexplained dependency
outage, plus every capacity/scenario/soak/resource/final assertion above.

The default maximum error/drop budgets are 1% for the 125% overload stage and
0.1% for the soak, where declared fault windows are included. They can be made
stricter with `ACCEPTANCE_OVERLOAD_MAX_ERROR_RATE`,
`ACCEPTANCE_OVERLOAD_MAX_DROP_RATE`, `ACCEPTANCE_SOAK_MAX_ERROR_RATE`, and
`ACCEPTANCE_SOAK_MAX_DROP_RATE`; the harness refuses weaker values and persists
the chosen values in `config.json`.

A local `PASS` does not by itself establish cloud-service equivalence,
production sizing, a latency SLO, or 30% headroom. Those remain explicit
deployment acceptance inputs.
