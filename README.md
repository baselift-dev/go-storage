# go-storage

**English** | [简体中文](./README.zh-CN.md)

A Go rewrite of Supabase Storage. The project uses a pinned checkout of the native implementation as its contract reference and the currently running native image for supplementary black-box comparison. Those baselines are different versions and must not be treated as one native baseline. See [`REWRITE_PLAN.md`](./REWRITE_PLAN.md), [`REVIEW_2026-09-07.md`](./REVIEW_2026-09-07.md), [`PRODUCTION_DELIVERY.md`](./PRODUCTION_DELIVERY.md), and the executable [`performance/reliability acceptance guide`](./performance/README.md) for the implementation plan, evidence, production boundaries, and configurable 24/72-hour soak gate.

Project documentation is available in English and Simplified Chinese, with English as the default. Public API response text remains English by default to preserve native Storage compatibility.

## Background

The native Supabase Storage component lives in `../storage` and is implemented in TypeScript/Node.js. It combines PostgreSQL metadata and RLS, object storage, and asynchronous workers to provide REST Bucket/Object APIs, S3, TUS, signed URLs, image transformation, multi-tenant administration, Vector, and an Iceberg REST Catalog facade.

go-storage rewrites the service runtime in Go while preserving client usage, HTTP/S3/TUS contracts, database and RLS request scope, physical object keys, queue jobs, and operational interfaces wherever practical. It is not a line-by-line translation of the TypeScript code and does not replay the complete native SQL migration history. Its migration layer uses a Go-owned Bootstrap guarded by strict ownership, ACL, schema-shape, and generation checks.

The project focuses on:

- compatible REST, S3, and TUS interfaces for core Supabase Storage clients;
- single-tenant and multi-tenant deployments with per-tenant database routing;
- explicit separation of metadata/RLS, object providers, Vector providers, Iceberg Catalogs, and asynchronous workers;
- fail-closed behavior for upgrades, wrong-database routing, external resource coordination, and old-image rollback;
- continuous functional and performance comparison using native acceptance tests, Docker black-box tests, and same-host benchmarks.

## Components

| Component | Responsibility |
|---|---|
| `storage-api` | REST, S3, TUS, Admin, Vector, Iceberg, and metrics HTTP endpoints |
| `storage-worker` | pg-boss queues, webhooks, object cleanup, tenant migrations, and Vector/Iceberg coordination |
| `storage-migrate` | Go-owned schema Bootstrap, source inspection, migration, and provider readiness gates |
| PostgreSQL | Metadata, RLS, Admin control plane, queue state, and local Vector/Iceberg projections and coordination state |
| S3 / File | Regular objects and TUS staging/final object providers |
| pgvector / S3 Vectors | Local HNSW or remote ANN Vector providers |
| Iceberg REST Catalog | Remote source of truth backed by Apache Iceberg, Polaris, S3 Tables, or Glue |

## Comparison baselines

| Baseline | Current identity | Purpose and limitation |
|---|---|---|
| Go implementation | Schema `go-storage-bootstrap-v11`; combined `cmd/` + `internal/` source hash `f586f03cb622f2f795498cb21694a1ab239d3000671bc897025c48bdd525170c` | Current functional, migration, Docker, and performance target; the source hash is not a Git revision |
| Native source | Commit `429d6e7969c0c4e33eaf4df737cc484ef68287cd`; `v1.60.29-1-g429d6e79` | API, migration, configuration, and acceptance-contract reference |
| Native runtime image | Reports `1.73.0`; RepoDigest `sha256:0f41ebe206d817fa9c1664f747789cbfb3653f111cd0d7a363f314039c4c1ddf` | Black-box behavior and performance comparison; matching source is unavailable, so the result cannot cover every 1.73 feature |

## Functional completeness and differences (2026-09-07)

Overall, core object APIs and the main protocols have high functional completeness. The primary multi-tenant, Vector, and Iceberg paths are implemented and pass local gates. Full native observability, in-place migration of arbitrary native databases, real cloud providers, and production capacity evidence are not equivalent yet. The current release is therefore a **production candidate for constrained profiles**, not an unconditional drop-in replacement for every Supabase Storage version.

The current schema generation is `go-storage-bootstrap-v11`. In addition to the v10 pg-boss routine ACL upgrade boundary, v11 adds a persistent dedicated-pgvector binding using the physical database UUID and database name, existing-index shape adoption, a route fence on every physical transaction, and generation/OID-fenced DeleteIndex intents with recovery. Tenant migration is also constrained by a database generation trigger, transaction-local GUCs, and strict job payloads.

| Area | Conservative status | Main differences from native Storage |
|---|---|---|
| REST | Mostly complete | Core Bucket/Object, signed URL, RLS, render, and CDN routing are covered; every error/path combination has not been exhausted |
| S3 | Mostly complete | Major commands, SigV4, multipart, copy, and tagging are covered; proxy/region/checksum/tuning and provider combinations are incomplete |
| TUS | Mostly complete | Create, creation-with-upload, HEAD, PATCH, DELETE, and signed flows are covered; `creation-defer-length`, optional S3 locking, and a cross-Pod concurrency quota are missing |
| Admin / MultiTenant | Mostly complete | Tenant, JWKS, S3 credential, migration, capability, and metrics control planes are connected; pprof, full reset/JWK-generator state, and production fleet soak are not equivalent |
| Queue | Mostly complete | Storage jobs, retry/DLQ, exactly-once archive, and bounded maintenance are implemented; the cross-database post-commit window for an external queue is not closed by a durable relay |
| Vector | Mostly complete | Native metadata, dedicated pgvector/HNSW, physical database route binding, JSONB fallback, S3 Vectors adapter, and multi-tenant shard coordination are implemented; real AWS and the OrioleDB bridge are unverified |
| Iceberg | Mostly complete | External Catalog coordination, copy, multipart copy, tagging, and ETag race hardening pass strict Apache/Polaris Docker probes; real Glue and S3 Tables are unverified |
| Observability | Partial | Admin controls two real HTTP metrics families; the broader native metrics, OTEL/tracing, Logflare, pprof, rate limiting, and dependency health are missing |
| Migrations | Partial | Fresh v11 and an exactly audited Go v10→v11 path fail closed; all v10 writers must be frozen and drained before upgrading; native in-place Bootstrap, full upstream down/reset, and unconditional binary rollback are unsupported |

Evidence is generation-specific. The current v11 workspace passed all packages under normal and race runs on independently recreated PostgreSQL databases, plus vet, module, formatting, shell, and Compose checks. Go Docker `full` acceptance is **46 passed / 6 profile-or-backend-gated skipped / 0 failed**. REST/S3/TUS, Apache Iceberg REST, Polaris 1.7, MultiTenant/Admin, and dynamic metrics controls were also rerun. Historical v5/v6/v9/v10 artifacts do not fill gaps in v11 coverage.

| Current-generation gate | Result |
|---|---|
| Go normal / race | `go test -p=1 -count=1 ./...` and `go test -race -p=1 -count=1 ./...` passed all packages on separately recreated PostgreSQL databases |
| Static/build inputs | `go vet ./...`, `go mod verify`, clean gofmt, `bash -n scripts/*.sh`, and Compose configuration passed |
| Native / Go acceptance | Native runtime 1.73.0 `core`: 38 pass / 14 capability skip / 0 fail; Go v11 `full`: 46 pass / 6 profile/backend skip / 0 fail; these are not the same profile |
| Docker protocols | REST, S3, and TUS scripts passed; the final probe image passed Apache Iceberg REST 1.10.1 and `apache/polaris:1.7.0` with OAuth/MinIO, logical cleanup, and strict Polaris management-catalog deletion |
| MultiTenant / Admin | Same-name object and Vector data remained isolated between tenants; Admin acceptance, shared-registry metrics disable/restore, and the Vector lifecycle passed |
| Migration positive/negative | The exactly audited Go v10→v11 path passed after writer freeze, verified dump, and pinned source fingerprint; the old v10 image was tested only against an isolated clone and rejected v11 |
| Security/residue | Final API/worker/probe scans reported zero High/Critical findings; current acceptance prefixes were clean, while historical/test DLQ records remain, so the global queue is not claimed clean |

The current evidence comes from a local workspace and local image sequence. There is no immutable Git revision, final registry RepoDigest for the Go image, archived SBOM/signature, or target-environment acceptance result yet.

## Local development

```bash
cp .env.example .env
go test ./...
go run ./cmd/storage-api
```

The service listens on `http://127.0.0.1:5000` by default:

```bash
curl -i http://127.0.0.1:5000/status
curl http://127.0.0.1:5000/version
```

## Docker test environment

```bash
docker compose up --build --wait
curl -i http://127.0.0.1:15000/status
curl http://127.0.0.1:15000/version
docker compose down --volumes --remove-orphans
```

Compose starts PostgreSQL, MinIO, bucket setup, and the Go API. Host ports are PostgreSQL `15432`, MinIO `19000/19001`, and Storage API/Admin `15000/15001`, avoiding the native `../storage` defaults.

## Feature configuration and operational boundaries

The single-tenant physical object prefix is selected from `PROJECT_REF`, then `TENANT_ID`, and defaults to `storage-single-tenant`. When upgrading from an early Go preview that used `default/`, inventory and migrate physical keys first, or explicitly retain `TENANT_ID=default` during transition. Changing the prefix without migrating keys makes existing metadata point to invisible objects.

`STORAGE_BACKEND=file` can replace S3 when `STORAGE_FILE_ROOT` points to durable writable storage. File and S3 use the same versioned object-key and protocol layers, and File passed the core acceptance profile. Production templates cover only S3; RWX/PV, backup, and scaling for File require a separate design.

Set `PROMETHEUS_METRICS_ENABLED=true` to expose HTTP request counts and latency at `GET /metrics`; it is disabled by default. A single-tenant data plane or multi-tenant Admin server exposes the endpoint, while the public multi-tenant data plane records metrics but returns 404 for `/metrics`. Admin and data plane share one registry. `GET/PUT /metrics/config` persists and controls collection/exposition of `storage_http_requests_total` and `storage_http_request_duration_seconds`, with PostgreSQL LISTEN/NOTIFY synchronization across API replicas. Only these two HTTP families are implemented.

CDN purge requires `CDN_PURGE_ENDPOINT_URL` and optionally `CDN_PURGE_ENDPOINT_KEY`. The worker posts the tenant/bucket/object payload to `{endpoint}/purge`. Missing configuration returns the native-compatible `MissingParameter` error.

Set `VECTOR_ENABLED=true` to enable `/vector/*`. Logical metadata matches native `storage.buckets_vectors` and `storage.vector_indexes(bucket_id, metadata_configuration)`. The default `VECTOR_BUCKET_PROVIDER=pgvector` maps every logical index to a native-named `halfvec` table and an HNSW cosine/L2 index in the dedicated `storage_vectors` database. Single-tenant mode requires `VECTOR_DATABASE_URL`; multi-tenant migration provisions and verifies the physical schema before publishing `COMPLETED`.

v11 persists the tenant-to-physical-database UUID/name binding in metadata and an owner-only identity in the physical database. Adoption verifies each existing table, column, dimension, metric, and HNSW shape. Every physical transaction checks the binding, UUID, and `current_database()` before performing a data-dependent action. A cross-cluster clone that preserves both UUID and database name remains indistinguishable and requires an external cluster identity or regenerated binding during recovery.

Metadata and dedicated pgvector databases do not share a distributed transaction. v11 stores generation/OID-fenced deletion intents before physical DROP and resumes them from Ready or subsequent index/bucket operations. `VECTOR_BUCKET_PROVIDER=jsonb` is an explicit 4096-dimension exact-scan fallback with a 32 MiB candidate limit. The pgvector provider supports at most 4000 dimensions. PutVectors has a 20 MiB request limit and strict JSON validation.

`VECTOR_BUCKET_PROVIDER=s3` uses the official AWS Go SDK. Logical metadata remains in PostgreSQL, while physical indexes and data are forwarded to S3 Vectors. Multi-tenant mode performs persistent reservation/bin-packing across `VECTOR_S3_BUCKETS` and compensates provider, reservation, and slot failures. `make e2e-vector-s3` is a destructive, opt-in real-AWS gate and exits 77 with an explicit SKIP unless enabled. Real IAM, quota, ANN-scale, concurrency, and long-provider-failure evidence remain open.

Set `ICEBERG_ENABLED=true` to enable `/iceberg/*`. The external Iceberg REST Catalog is the remote source of truth; PostgreSQL keeps the local API projection, identity, reservation, and sharding state. The implementation supports token/SigV4 authentication, standard/warehouse/glue path modes, configurable signing service, pagination, reservation/sharding, reconcile, two-phase Catalog deletion, and the `sync-iceberg-catalog-ids` upgrade worker. Catalog metadata requests and successful remote responses are bounded at 64 MiB and decoded as bounded streams.

The Iceberg S3 facade supports PUT/HEAD/GET/Range/delete, multipart, CopyObject, UploadPartCopy, and object tagging, including conditional copy, metadata/tagging directives, strict multipart XML, and `InvalidPartOrder`. Catalog deletion requires `PG_QUEUE_ENABLE=true` on the API and a worker that consumes `delete-iceberg-resources`. Strict Apache and Polaris probes require logical table/namespace/Catalog cleanup, and the Polaris wrapper additionally requires its outer management Catalog DELETE to return 200/204. Local fixtures do not replace target Catalog URL, IAM, sharding capacity, concurrency, or disaster-recovery validation.

Set `IMAGE_TRANSFORMATION_ENABLED=true`, `IMGPROXY_URL`, and `RENDER_SOURCE_URL` to enable `/render/image/{public|authenticated|sign}/*`. Compose starts a private imgproxy sidecar with development error details enabled so Storage can map them to stable, sanitized public errors. The imgproxy endpoint itself must not be public.

Set `MULTI_TENANT=true` to start the separate Admin listener. `SERVER_ADMIN_API_KEYS` (or compatibility alias `ADMIN_API_KEYS`) configures control-plane keys. Admin supports tenant CRUD, tenant migration, JWKS, S3 credentials, metrics configuration, orphan-parameter validation, and queue compatibility responses. Tenant capabilities `list_V2` and `iceberg_catalog` are derived from completed known migrations; failed, pending, or unknown future markers remain false. Iceberg/Vector feature flags use global-or-tenant semantics rather than a hard-coded multi-tenant result.

With `REQUEST_X_FORWARDED_HOST_REGEXP`, the first capture group selects the tenant. Data-plane requests use its `databasePoolUrl` when present, otherwise `databaseUrl`, while DDL always uses the direct URL. Physical object keys are prefixed with `<tenant>/`. A stable database UUID, database name, and live advisory-lock challenge prove that pooled and direct URLs identify the same live database before use.

Set `PG_QUEUE_ENABLE=true` and `WEBHOOK_URL` to emit bucket/object lifecycle events through `storage-worker` with retry and dead-letter behavior. Leaving `PG_QUEUE_CONNECTION_URL` unset, or setting it to the same trimmed string as `DATABASE_URL`, reuses the metadata pool and commits metadata plus outbox state in one PostgreSQL transaction. A separate queue database creates a post-commit crash window without XA and requires explicit compensation, two-timeline recovery, and additional monitoring.

For multi-tenant data-plane queues, `PG_QUEUE_TENANT_JOB_LIMIT` controls the
per-tenant claim batch and `PG_QUEUE_TENANT_CONCURRENCY` bounds concurrent drain
batches. The acceptance profile uses `16` and `2` respectively; size these
against tenant queue lag, PostgreSQL connections, and S3 latency in production.

Development may set canonical `PG_QUEUE_WORKERS_ENABLE=true` (compatibility alias `PG_QUEUE_ENABLE_WORKERS`) for embedded workers. Production should use the standalone worker. Its loopback health endpoint returns 204 only after a successful queue poll that is newer than `WORKER_HEALTH_STALE_AFTER`. Bootstrap validates pg-boss ownership, dynamic partitions, bounds, constraints, seven indexes, triggers, and ACLs under an advisory lock.

Multi-tenant migration supports `on_request`, `progressive`, and `full_fleet`. Jobs carry a strict `$version=v1`, target generation, queue identity, and tenant identity. A database trigger and transaction-local generation/reset GUCs constrain tenant status updates. The automatic path only initializes an empty database, no-ops an already completed v11 database, or applies the exactly audited v10→v11 edge with a pinned inspection fingerprint, recovery reference, and explicit no-binary-rollback acknowledgement.

The Bootstrap is Go-owned and is not the complete native migration ledger. `storage-migrate` treats native/unknown schemas as inspect-only inputs and refuses in-place mutation even when a fingerprint and backup reference are provided. Before v10→v11, freeze and drain every v10 API, worker, Admin migration writer, and old migration Job. Old binaries must never be tested against the upgraded primary database; rollback requires forward repair or an approved recovery target whose schema and external resources match the old binary.

Multi-instance control-plane updates propagate through the PostgreSQL `storage_tenant_update` channel. Every API also reads the control record on each routed request, so a lost notification cannot silently preserve stale tenant configuration.

## Core API performance differences

The current same-host benchmark found no regression in Go object reads or writes. Across four samples, Go PUT throughput was **1.42×–3.97×** native and GET throughput was **1.40×–3.28×** native. The apparent concurrent advantage is larger, but native 4 KiB/c=16 PUT varied from 44.12 to 159.93 ops/s between the two runs, so the maximum ratio is not a stable capacity claim.

### Throughput

| Workload | PUT Go / native ops/s | PUT ratio | GET Go / native ops/s | GET ratio |
|---|---:|---:|---:|---:|
| 4 KiB, c=1 | 69.36 / 45.02 | 1.54× | 110.56 / 79.19 | 1.40× |
| 4 KiB, c=16 | 404.68 / 102.03 | 3.97× | 615.99 / 277.30 | 2.22× |
| 1 MiB, c=1 | 33.72 / 23.72 | 1.42× | 85.90 / 56.76 | 1.51× |
| 1 MiB, c=8 | 149.36 / 66.27 | 2.25× | 390.30 / 119.12 | 3.28× |

### P95 latency

| Workload | PUT Go / native ms | GET Go / native ms |
|---|---:|---:|
| 4 KiB, c=1 | 9.31 / 17.76 | 3.93 / 7.80 |
| 4 KiB, c=16 | 46.65 / 917.97 | 16.50 / 59.13 |
| 1 MiB, c=1 | 23.48 / 42.60 | 6.44 / 14.62 |
| 1 MiB, c=8 | 56.93 / 124.74 | 12.89 / 72.02 |

The comparison used the current local Go v11 image and native runtime image 1.73.0. Both ran on the same host but used separate Compose PostgreSQL/MinIO stacks. Each workload was warmed up and run twice in alternating Go→native and native→Go order. The harness uses a fixed worker pool and unique object keys, calculates throughput from phase wall time, records per-request `curl time_total`, and waits for cleanup after each group.

These results cover only REST object PUT/GET. List, Delete, signed URLs, TUS, S3 multipart, render, RLS, Admin, Vector, and Iceberg do not yet have equivalent dual-runtime benchmarks. The test also lacks strict CPU/memory/I/O isolation, saturation search, error-rate confidence intervals, production network/limits, and a 72-hour soak. It supports only the conclusion that **Go was faster with no observed regression in these local fixed samples**, not a production throughput or SLO commitment.

### Reproduce

Start the Go and `../storage` native Compose stacks, then use a valid service JWT for each runtime:

```bash
BENCHMARK_OPERATIONS=100 BENCHMARK_PAYLOAD_BYTES=4096 BENCHMARK_CONCURRENCY=1 \
  bash scripts/benchmark-rest.sh http://127.0.0.1:15000 "$GO_SERVICE_JWT" go-storage
BENCHMARK_OPERATIONS=100 BENCHMARK_PAYLOAD_BYTES=4096 BENCHMARK_CONCURRENCY=1 \
  bash scripts/benchmark-rest.sh http://127.0.0.1:5000 "$NATIVE_SERVICE_JWT" native-storage
```

See [`REVIEW_2026-09-07.md`](./REVIEW_2026-09-07.md) for raw rounds, P95 values, execution order, and cleanup evidence.
## Full-stack parity and 10-hour soak against storage-api 1.73.0 (2026-11)

**Setup.** Two Docker Compose stacks on one shared 16 vCPU / 30 GiB host served the same two projects behind the same gateway routes (`/p/<project>/{auth,rest,storage,realtime,functions}/v1`): one built from the Go components, one from the upstream images (GoTrue v2.189.0, PostgREST v12.2.3, storage-api 1.73.0, Realtime v2.111.1, edge-runtime v1.76.2; one process per project where upstream is single-tenant). Both used the same PostgreSQL image (supabase/postgres 17.6.1), the same tenant bootstrap and fixtures and the same per-project JWT secrets. A functional suite of 331 checks per project (supabase-js 2.108, raw HTTP and WebSocket, the AWS S3 SDK, TUS 1.0.0) ran before, every 30 minutes during and after a 10-hour soak; every check records an observation (status codes, error codes, response shapes) that is compared between the stacks. The soak drove identical closed-loop traffic into both stacks (about 340 operations/s and 12.2 million operations per stack: REST CRUD and RPC, Storage upload/download/signed URL/remove, a function calling back into REST, Realtime change events and broadcasts, and a loop over the remaining API surface every ~10 s). Latencies below are client-side through the gateway, p50 unless stated, both projects combined.

**Functional.** 67 Storage checks per project: upload with content type, cache control and user metadata, download, `HEAD`, `Range`, `If-None-Match`, info and exists, duplicate/upsert/update, keys with spaces and symbols, empty and 1 MiB objects, multipart/form-data upload, list v1 (limit/offset/sort/search) and list v2 (prefix/delimiter/cursor), move, copy incl. cross-bucket, signed URLs (single, batch, download name, tampered token), signed upload URLs, RLS (another user, anon, `..` traversal), public buckets, bucket create/get/list/update/empty/delete with size and MIME limits, TUS (OPTIONS, three-part upload with `HEAD` resume and offset conflict, creation-with-upload, termination, conflicts), S3 through the AWS SDK (buckets, objects, ranges, `ListObjectsV2` with prefix/delimiter/paging, copy, batch delete, two-part multipart with `ListParts`/`ListMultipartUploads`, abort, presigned GET, wrong secret, session-token RLS, and the gateway path `/p/<project>/storage/v1/s3`), image transformation (authenticated, client transform with WebP negotiation, signed, public, errors) and the tenant admin API. All 67 pass after the fixes below; 56 observations are identical to upstream, 2 differ only in message text and 9 differ (listed below).

Fixed in this round (2026-11-07): (1) TUS chunk writes passed an unknown length to the S3 client, which allocates a 528 MiB part buffer per call — the service sat between 1.2 and 2.5 GiB with a 2.7 GiB peak and TUS took 1.9× upstream's time; the request's `Content-Length` is now passed through and unknown-length streams use 16 MiB parts. (2) Image transformation was unusable in `MULTI_TENANT` mode because imgproxy's source request named no tenant; the tenant now travels on the signed source URL. (3) S3 SigV4 behind a proxy that strips a path prefix or replaces the host: `X-Forwarded-Prefix` is honoured with `REQUEST_ALLOW_X_FORWARDED_PATH=true`, and `S3_PROTOCOL_NON_CANONICAL_HOST_HEADER` names the header that carries the client's host (both as in upstream). (4) PostgreSQL privilege failures (SQLSTATE 42501) are reported like upstream: REST `statusCode "403"`, `Unauthorized`, `AccessDenied` with the fixed message and no database text; TUS 403, and 409 for an existing object; S3 `AccessDenied`.

Known remaining differences: TUS `creation-defer-length` is not supported; batch delete returns 7 fields where upstream returns 14 (`owner`, `owner_id`, `user_metadata`, `last_accessed_at`, …); non-ASCII object keys are accepted (upstream rejects them); S3 `ListParts` returns part sizes (upstream returns null); `NoSuchKey` instead of `NoSuchUpload` after an aborted multipart upload; `BucketNotEmpty` (the AWS name) instead of `ResourceNotEmpty`; `InvalidSignature` instead of `InvalidJWT` for a tampered signed URL; `AccessDenied` instead of `InvalidAccessKeyId` after S3 credentials are removed; the tenant admin API reports two extra fields (`deleteObjectsLimit`, `maxConnections`).

**Performance.** 1,187,733 upload/download/signed-URL/remove cycles plus 4,426 passes over the other operations in 10 hours (upstream stack: 6,200 passes; TUS from the 1-hour run after the fix):

| Operation | go-storage p50 / p95 (ms) | storage-api p50 / p95 (ms) | p50 ratio |
|---|---:|---:|---:|
| Upload (small text object) | 8.94 / 22.1 | 20.6 / 37.8 | 0.43 |
| Download | 5.88 / 8.50 | 7.11 / 13.3 | 0.83 |
| Create signed URL + fetch | 9.02 / 13.3 | 9.68 / 18.9 | 0.93 |
| Remove | 7.40 / 19.4 | 8.85 / 21.7 | 0.84 |
| Copy | 10.7 / 23.7 | 23.0 / 41.8 | 0.46 |
| Move | 11.1 / 23.0 | 26.2 / 45.2 | 0.42 |
| Signed upload URL + upload + remove | 21.7 / 43.5 | 33.9 / 60.4 | 0.64 |
| S3 put + get + delete | 25.4 / 46.2 | 37.4 / 66.0 | 0.68 |
| List folder | 4.36 / 6.50 | 4.97 / 10.7 | 0.88 |
| Object info | 4.19 / 6.56 | 5.54 / 12.5 | 0.76 |
| Range read | 7.25 / 10.2 | 7.85 / 15.1 | 0.92 |
| TUS 128 KiB in two chunks (after the fix) | 66.0 / 90.8 | 138 / 184 | 0.48 |

CPU 47% of one core versus 65% over the 10 hours (28% versus 38% in the 1-hour run after the fix); memory 14–48 MiB after the TUS fix (1.2–2.5 GiB before) versus 470–560 MiB. No failures in 10 hours and no latency drift (within ±3.6%).

