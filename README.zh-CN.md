# go-storage

[English](./README.md) | **简体中文**

Go 重写版 Supabase Storage。项目以固定的原生源码 checkout 作为契约参考，并以当前运行的原生镜像做补充黑盒差分；两者不是同一个版本，不能混为一套“原生基线”。实现范围、复核证据、生产边界和可执行 72 小时门禁分别见 [`REWRITE_PLAN.md`](./REWRITE_PLAN.md)、[`REVIEW_2026-09-07.md`](./REVIEW_2026-09-07.md)、[`PRODUCTION_DELIVERY.md`](./PRODUCTION_DELIVERY.md) 与 [`性能/可靠性验收指南`](./performance/README.zh-CN.md)。

项目文档支持英文和简体中文，默认入口为英文 `README.md`。为保持原生 Storage 契约兼容，公开 API 响应文本仍默认使用英文。

## 项目背景

Supabase Storage 原生组件位于 `../storage`，使用 TypeScript/Node.js 实现，围绕 PostgreSQL metadata/RLS、对象存储和异步 worker 提供 REST Bucket/Object、S3、TUS、signed URL、图片转换、多租户 Admin、Vector 与 Iceberg REST Catalog 等能力。

go-storage 的目标是在 Go 中重写服务运行时，同时尽量保持客户端用法、HTTP/S3/TUS 契约、数据库/RLS scope、对象物理 key、队列任务和运维接口兼容。它不是对 TypeScript 的逐行翻译，也不是完整重放原生 SQL migration 历史；迁移层使用带严格 ownership、ACL、schema shape 和 generation 校验的 Go-owned Bootstrap。

当前项目重点是：

- 为 Supabase Storage 核心客户端提供兼容的 REST、S3 和 TUS 接口；
- 支持单租户与按 tenant 独立数据库路由的多租户部署；
- 将 metadata/RLS、对象 provider、Vector provider、Iceberg Catalog 和异步 worker 明确分层；
- 对升级、错库路由、外部资源协调和旧镜像回滚采取 fail-closed 策略；
- 使用原生 acceptance、Docker 黑盒测试和同机基准持续检查功能与性能差异。

## 项目组成

| 组件 | 职责 |
|---|---|
| `storage-api` | REST、S3、TUS、Admin、Vector、Iceberg 和 metrics HTTP 接口 |
| `storage-worker` | pg-boss queue、webhook、对象清理、tenant migration、Vector/Iceberg 协调任务 |
| `storage-migrate` | Go-owned schema Bootstrap、升级来源检查、迁移和 provider readiness gate |
| PostgreSQL | metadata、RLS、Admin control plane、queue 状态、Vector/Iceberg 本地投影与协调状态 |
| S3 / File | 普通对象和 TUS staging/final object provider |
| pgvector / S3 Vectors | Vector 的本地 HNSW 或远端 ANN provider |
| Iceberg REST Catalog | Apache Iceberg、Polaris、S3 Tables 或 Glue Catalog 的远端事实源 |

## 对比基线

| 基线 | 当前身份 | 用途与限制 |
|---|---|---|
| Go 实现 | schema `go-storage-bootstrap-v11`；`cmd/` + `internal/` 源码哈希 `f586f03cb622f2f795498cb21694a1ab239d3000671bc897025c48bdd525170c` | 当前功能、迁移、Docker 和性能验证对象；源码哈希不是 Git revision |
| 原生源码 | commit `429d6e7969c0c4e33eaf4df737cc484ef68287cd`；`v1.60.29-1-g429d6e79` | API、migration、配置与 acceptance 契约参考 |
| 原生运行镜像 | 自报 `1.73.0`；RepoDigest `sha256:0f41ebe206d817fa9c1664f747789cbfb3653f111cd0d7a363f314039c4c1ddf` | 黑盒行为和性能对比；没有同版本源码，不能外推全部 1.73 新能力 |

## 功能完整度与差异（2026-09-07）

总体判断：核心对象接口和主要协议已经达到较高完整度；多租户、Vector 与 Iceberg 的主链路已实现并通过本地门禁；完整可观测性、任意原生数据库原地升级、真实云 provider 和生产容量证明仍未等价。因此当前定位是**限定 profile 的生产候选**，不是任意 Supabase Storage 版本的无条件 drop-in replacement。

当前 schema generation 为 `go-storage-bootstrap-v11`。在 v10 的 pg-boss routine ACL 分代基础上，v11 增加了 dedicated pgvector 物理数据库的 UUID + database name 持久绑定、existing-index shape adoption、每个物理事务的 route fence，以及 DeleteIndex 的 generation/OID-fenced deletion intent 和恢复。租户迁移也由数据库 generation trigger、事务级 GUC 和严格 payload 共同约束，不再只依赖应用状态。

| 功能域 | 保守完整度 | 与原生 Storage 的主要差异 |
|---|---|---|
| REST | 大部 | 核心 Bucket/Object、signed URL、RLS、render/CDN 路由已覆盖；当前 generation `full` acceptance 已通过，全部错误/path 组合仍未穷举 |
| S3 | 大部 | 主要 command、SigV4、multipart/copy/tagging 已覆盖；proxy/region/checksum/tuning 配置及多 provider 组合未穷举 |
| TUS | 大部 | create/creation-with-upload/HEAD/PATCH/DELETE/signed 已覆盖；仍无 `creation-defer-length`、可选 S3 lock 和跨 Pod 全局并发额度 |
| Admin / MultiTenant | 大部 | tenant、JWKS、S3 credential、migration、capability 与 metrics 控制面已接通；pprof、完整 reset/JWK generator 状态和生产 fleet soak 未等价 |
| Queue | 大部 | Storage job、DLQ/retry、exactly-once archive、bounded maintenance 已实现；external queue 的跨库 post-commit crash window 在当前实现中尚未由 durable relay 封闭 |
| Vector | 大部 | native metadata、dedicated pgvector/HNSW、物理库 route binding、JSONB、S3 Vectors adapter 与多租户 shard coordination 已实现；真实 AWS 与 OrioleDB bridge 未验证 |
| Iceberg | 大部 | 外部 Catalog、协调、copy/multipart/tagging 与 ETag 竞态加固已通过 Apache/Polaris Docker 严格探针；真实 Glue/S3 Tables 未验证 |
| Observability | 部分 | Admin 可控制两个 HTTP metrics family；原生更广指标、OTEL/tracing、Logflare、pprof、rate limiter 与依赖健康尚未补齐 |
| Migrations | 部分 | fresh v11 和精确已审计 Go v10→v11 有 fail-closed 路径，并有 tenant generation fence；升级前必须冻结/排空全部 v10 writer，禁止旧新混跑；不支持原生数据库原地 Bootstrap、完整 upstream down/reset 或无条件二进制回滚 |

证据必须分代记录。当前 v11 工作区已在每轮重新创建的 fresh PostgreSQL 上完成全仓 normal/race，并通过 vet、module、格式、脚本与 Compose 静态检查；当前 Go Docker `full` acceptance 为 **46 passed / 6 profile/backend-gated skipped / 0 failed**，REST/S3/TUS、Apache Iceberg REST fixture、Polaris 1.7、MultiTenant/Admin 和 metrics 动态控制也已复跑。历史 v5/v6/v9/v10 结果继续保留其原 artifact 标签，不用于填补当前未测项。原生运行镜像 1.73.0 的 `core` 黑盒为 **38 passed / 14 capability-gated skipped / 0 failed**；固定源码 checkout 则是 `v1.60.29-1-g429d6e79`，两者不是同一基线。逐项命令、耗时、镜像和迁移证据见 [`REVIEW_2026-09-07.md`](./REVIEW_2026-09-07.md)。当前结果仍来自本地工作区/本地镜像序列；仓库尚无 Git revision、最终 registry RepoDigest、SBOM/签名和目标环境验收，不能称为不可变生产发布 artifact。

| 当前 generation 验证项 | 本轮结果 |
|---|---|
| Go normal / race | v11 在两次分别重建的 fresh PostgreSQL 上运行 `go test -p=1 -count=1 ./...` 与 `go test -race -p=1 -count=1 ./...`，均全包 PASS；包级耗时见 [review](./REVIEW_2026-09-07.md) |
| 静态与构建输入 | `go vet ./...`、`go mod verify`、gofmt clean、`bash -n scripts/*.sh`、`docker compose config` PASS |
| 原生 / Go acceptance | 原生运行镜像 1.73.0 `core`：38 pass / 14 capability skip / 0 fail；Go v11 `full`：46 pass / 6 profile/backend skip / 0 fail；精确 flags 和 skip 分类见 [review](./REVIEW_2026-09-07.md) |
| Docker 协议门禁 | `scripts/e2e-rest.sh`、`scripts/e2e-s3.sh`、`scripts/e2e-tus.sh` PASS；最终 probe image `sha256:1ca9525e…d79a7` 对 Apache Iceberg REST fixture 1.10.1 与 `apache/polaris:1.7.0` + OAuth/MinIO 严格扩展探针 PASS，并确认 Go API logical table/namespace/catalog DELETE；Polaris wrapper 还严格确认外层 management catalog DELETE 返回 200/204 |
| MultiTenant / Admin | 对象与同名 Vector bucket/index/key 的 tenant 隔离、Admin acceptance、共享 registry 的 metrics 动态隐藏/恢复和 Vector lifecycle 均 PASS；临时资源已清理 |
| Migration 正/负向 | exact audited Go v10→v11 在冻结 writer、已验证 dump、固定 source fingerprint 下 PASS；generation/ACL/predecessor/pg-boss shape invariants PASS。旧 v10 镜像只在隔离 clone 上做拒绝启动负测，未指向主库；详见 [review](./REVIEW_2026-09-07.md) |
| 扫描与残留 | 最终 API/worker 镜像的 Alpine 与三个 Go binaries 均为 0 High/Critical；filesystem Go vulnerability=0、configuration misconfiguration=0。Iceberg probe 使用 pinned Node digest、79-package lock、`npm ci`、multi-stage/Alpine upgrade 且 runtime 移除 npm/corepack/yarn，最终本地镜像 OS/Node High/Critical=0。acceptance 当前前缀在 PostgreSQL/MinIO 残留为 0，且未新增 queue jobs；全局 queue 仍保留历史/测试 DLQ 记录，因此不宣称 queue clean |

## 本地开发

```bash
cp .env.example .env
go test ./...
go run ./cmd/storage-api
```

服务默认监听 `http://127.0.0.1:5000`：

```bash
curl -i http://127.0.0.1:5000/status
curl http://127.0.0.1:5000/version
```

## Docker 测试环境

```bash
docker compose up --build --wait
curl -i http://127.0.0.1:15000/status
curl http://127.0.0.1:15000/version
docker compose down --volumes --remove-orphans
```

Compose 启动 PostgreSQL、MinIO、bucket 初始化任务和 Go API。宿主机端口为 PostgreSQL `15432`、MinIO `19000/19001`、Storage API `15000/15001`，避免与原生 `../storage` 的默认端口冲突。

## 功能配置与运行边界

单租户物理对象前缀按原生规则依次读取 `PROJECT_REF`、`TENANT_ID`，默认 `storage-single-tenant`。从早期 Go 预览版的 `default/` 前缀升级时，必须先盘点并迁移对象 key，或在过渡期显式设置 `TENANT_ID=default`；直接切换前缀会让已有 metadata 指向不可见的物理对象。

`STORAGE_BACKEND=file` 可替代 S3；设置 `STORAGE_FILE_ROOT` 指向服务账号可写的持久目录即可。File backend 与 S3 backend 使用同一对象版本 key 与协议层，已通过 core acceptance；File ETag 与当前实现均按 MD5 计算。生产模板只覆盖 S3，File 的 RWX/PV、备份和扩缩容需要另行设计。

设置 `PROMETHEUS_METRICS_ENABLED=true` 后可通过 `GET /metrics` 获取 HTTP 请求计数及延迟指标；默认关闭。单租户数据面和多租户 Admin 暴露该 endpoint，多租户数据面仍采集但对 `/metrics` 返回 404，避免公开 fleet 指标。Admin 与数据面复用同一个 registry；Admin 的 `GET/PUT /metrics/config` 返回并持久化实际的 `storage_http_requests_total`（counter）和 `storage_http_request_duration_seconds`（histogram）开关，关闭后对应 family 会停止采集并从同一输出中隐藏。API 先完成 PostgreSQL `LISTEN`，再读取当前配置，后续以 `NOTIFY` 同步其他副本，避免订阅边界丢更新。当前只实现这两个 HTTP family，不等价于原生的 upload/cache/database/queue/S3/pool 指标、OTEL/tracing、Logflare、pprof、rate limiter 或依赖健康。

CDN purge 需要 `CDN_PURGE_ENDPOINT_URL`，可选 `CDN_PURGE_ENDPOINT_KEY`。服务会向该 URL 的 `/purge` 子路径发送对象失效请求；未配置时按原生契约返回 `MissingParameter`。

设置 `VECTOR_ENABLED=true` 可启用 `/vector/*` API。当前 generation 的逻辑 metadata 已对齐原生 `storage.buckets_vectors` 和 `storage.vector_indexes(bucket_id, metadata_configuration)`；内部 JSONB data table 仍是 Go 扩展。默认 `VECTOR_BUCKET_PROVIDER=pgvector`：每个逻辑 index 对应 `storage_vectors` schema 中一个原生命名的 `halfvec` 表及 HNSW cosine/L2 index。单租户必须配置 `VECTOR_DATABASE_URL`，可用 `VECTOR_DATABASE_CREATE=true` 从 maintenance URL 创建/连接独立 `storage_vectors` database；多租户则在 tenant migration 生命周期中先 provision/verify pgvector physical schema，成功后才发布 migration `COMPLETED`。

v11 在 metadata DB 的 `storage.vector_physical_database_bindings` 持久化 tenant 对应的 physical database UUID 和 database name，在 physical DB 的 owner-only identity 表保存自身 UUID。首次 adoption 不再把已有 Go marker 当作 external-resource gate，而是逐一核验已有 index 的表、列、维度、metric 和 HNSW shape；错误初始化、空但已绑定到其他库或 legacy shape 均 fail closed。Ready/schema DDL、Create/DeleteIndex 及 Put/List/Get/Query/DeleteVectors 等每个物理事务，都会在任何依赖物理数据的动作前核验持久 binding、UUID 和 `current_database()`；错误路由不会读写错误库。完整复制了相同 UUID **且**相同 database name 的跨集群 clone 仍不可区分，生产恢复必须重建 identity/binding 或增加外部集群身份门禁。

metadata 与 dedicated pgvector DB 没有分布式事务。v11 会在 physical DROP 前把 generation/OID-fenced intent 持久化到 `storage.vector_index_deletions`；若随后退出，Ready、Get、List、Create、DeleteIndex 或 DeleteBucket 会恢复并清理同一 generation。provider 长期不可用时 intent 会保持 pending 并让相关操作 fail closed，目标环境仍需验证告警、重试和故障时延。开发环境可用 `VECTOR_STORE_MIGRATIONS_ENABLED=true` 安装 `vector` extension 和 schema；生产 runtime 应保持 false，并由迁移身份预置 pgvector 0.7+。pgvector 维度上限为 4000；显式 `VECTOR_BUCKET_PROVIDER=jsonb` fallback 支持 4096，但只在 32 MiB candidate payload 内 exact scan。`PutVectors` 请求体上限为 20 MiB，Vector JSON 拒绝未知字段、重复 key、显式 `null`、尾随值及类型强制转换；List/Get/Query 按 return flags 只读取需要的列。

`VECTOR_BUCKET_PROVIDER=s3` 使用官方 AWS Go SDK，把物理 Create/DeleteIndex、Put/List/Get/Query/DeleteVectors 转发给 S3 Vectors；逻辑 bucket/index、配额和 API 映射仍保存在 PostgreSQL。单租户使用 `VECTOR_S3_BUCKETS` 的首个 bucket，物理 index 名为 `<PROJECT_REF>-<logical-index>`；多租户会在多个配置 bucket 间使用 `public.shard*` 做持久 reservation/bin-packing，创建失败或 metadata commit 失败会补偿 provider/index/reservation/slot，重试可修复无 reservation 的逻辑孤儿。`VECTOR_BUCKET_REGION` 默认继承 `STORAGE_S3_REGION`，可选 `VECTOR_BUCKET_ENDPOINT` 只用于兼容私有 endpoint 或本地协议 fixture。SDK adapter 和 PostgreSQL coordination fixture 已覆盖分页、过滤、return flags、错误映射、并发分配、重启恢复与补偿。`make e2e-vector-s3` 是真实 AWS 的破坏性 opt-in gate：未设置 `GO_STORAGE_TEST_S3_VECTORS=1` 时退出 77 并明确 SKIP，启用后缺 bucket/凭据/IAM/网络会失败。目标账号的 4096 维、真实配额/并发/故障恢复仍未形成 PASS，OrioleDB bridged HNSW 的特殊 upsert/exact-scan fallback 也未实现或验证。

设置 `ICEBERG_ENABLED=true` 可启用 `/iceberg/*` REST Catalog。当前实现会连接外部 Iceberg REST Catalog，并在 PostgreSQL 保存本地投影和协调状态；支持 token/SigV4 认证、standard/warehouse/glue 路径模式、可配置 SigV4 signing service、warehouse/shards 配置、分页、table reservation/sharding、reconcile、两阶段 catalog 删除恢复，以及 `sync-iceberg-catalog-ids` upgrade worker。Catalog metadata 请求和远端成功响应以 64 MiB 为硬上限并采用流式 JSON 解码。Iceberg S3 facade 覆盖 PUT/HEAD/GET/Range/delete、multipart、CopyObject、UploadPartCopy 和 object tagging，并保留 copy range、条件头、metadata/tagging directive、严格 multipart XML 与 `InvalidPartOrder` 语义。

Iceberg catalog 删除是异步协调链路：API 必须启用 `PG_QUEUE_ENABLE=true`，并运行可消费 `delete-iceberg-resources` 的 worker；只看到主体 CRUD probe 通过，不能判定外部资源已经清理。最终严格 probe 依次提交 Go API logical table/namespace DELETE，并要求 logical catalog DELETE 返回 200/204；Apache 和 Polaris 均通过该门禁。Polaris wrapper 还会删除隔离的外层 management catalog，并把 DELETE 非 200/204 视为失败。主 API 开启 queue 后另行轮询验证了 worker 异步 hard delete，并用 API 删除/恢复了 10 个历史测试 catalog（包含跨 shard duplicate table 场景）；最终本地 active catalog、namespace、table 均为 0，相关 delete job completed 且 retry 为 0。主库另保留 7 条更早测试直接制造的 soft-deleted catalog tombstone，它们不计为 active 远端资源，也未在本轮冒险删除。`make e2e-iceberg-polaris` 可复跑本地 Polaris 门禁；`make e2e-iceberg-provider` 对 S3 Tables、Glue 或既有 Polaris 环境执行凭据门禁测试，缺少配置只会明确返回 SKIP（退出码 77）。Apache/Polaris 本地结果不能替代目标生产 Catalog、IAM、网络、分片容量、并发或灾难恢复验收。

设置 `IMAGE_TRANSFORMATION_ENABLED=true`、`IMGPROXY_URL` 和 `RENDER_SOURCE_URL` 可启用 `/render/image/{public|authenticated|sign}/*`。Compose 默认启动私网 imgproxy sidecar，并按原生测试栈设置 `IMGPROXY_DEVELOPMENT_ERRORS_MODE=true`，使 Storage 能读取上游错误详情、映射后只向客户端返回脱敏稳定错误；imgproxy 端口本身不得暴露公网。Go 服务只签发短期内部 source URL 并代理转换结果，避免将对象后端凭据暴露给 renderer。

设置 `MULTI_TENANT=true` 会启动独立 Admin 端口。`SERVER_ADMIN_API_KEYS`（兼容 `ADMIN_API_KEYS`）是逗号分隔的控制面 API keys。Admin API 提供 tenant CRUD、tenant bootstrap migration、JWKS、S3 credential、metrics config、孤儿对象参数校验以及队列未启用时的兼容响应。`GET /tenants/:tenantId` 的 `capabilities` 由已应用 migration 推导 `list_V2` 和 `iceberg_catalog`：已知原生 migration 按顺序判定，Go v7/v8/v9/v10/v11 仅在状态为 `COMPLETED` 时发布，FAILED/PENDING 和未知未来 marker 保守返回 false。Admin list/get 中 Iceberg/Vector 的 `features.*.enabled` 按原生语义计算为 global feature flag **或** tenant flag，而不是硬编码多租户状态。

设置 `REQUEST_X_FORWARDED_HOST_REGEXP`（兼容 `X_FORWARDED_HOST_REGEXP`，且必须以第一个捕获组返回 tenant id）后，数据面会根据 `X-Forwarded-Host` 选择该 tenant 的 `databasePoolUrl`（有值时）或 `databaseUrl` 与 `jwtSecret`；DDL 始终只连接 direct `databaseUrl`，对象物理 key 始终以前缀 `<tenant>/` 隔离。生产部署应为每个 tenant 配置独立的 PostgreSQL database URL，和原生 Storage 的 tenant-connection 模型一致。tenant 配置更新在下一请求生效，连接池按 tenant、direct/runtime URL 与资源限制重用；首次使用前会用稳定 UUID、数据库名和实时 advisory-lock challenge 证明 pool URL 与 direct URL 指向同一活数据库，不能用复制了 UUID 的 clone 冒充。

设置 `PG_QUEUE_ENABLE=true` 与 `WEBHOOK_URL` 后，bucket/object 生命周期事件由 `storage-worker` 重试投递到 webhook（指数 backoff，达到 `PG_QUEUE_RETRY_LIMIT` 后进入 pg-boss 的 `<queue>-dead-letter`）。默认 queue 与 metadata 使用 `DATABASE_URL`，事件及物理清理 outbox 会和元数据变更在同一 PostgreSQL 事务提交。原生兼容的 `PG_QUEUE_CONNECTION_URL` 可把 pg-boss 放到独立数据库；此模式在 metadata commit 后向中央 queue DB 入队，入队失败会明确返回错误并保留待清理 blob，不会把 metadata/tenant 事务误当 queue 事务。多租户 worker 在该模式只 claim 中央 queue，再按 payload 中 tenant 从 control DB 解析 tenant DB；未配置独立 URL 时仍保留 tenant-local 事务 outbox 扫描。

生产推荐不设置 `PG_QUEUE_CONNECTION_URL`，或让它与 `DATABASE_URL` 在去除首尾空白后完全相同；这两种配置都会复用 metadata pool。独立 queue DB 在 metadata commit 与 enqueue 之间存在无法用单个数据库事务封闭的 crash window；它只能作为接受补偿、双时间线恢复和额外监控成本后的可选 profile。

开发环境可设置规范变量 `PG_QUEUE_WORKERS_ENABLE=true`（兼容旧别名 `PG_QUEUE_ENABLE_WORKERS`）使用 API 内嵌 worker；生产优先运行独立 worker：`go run ./cmd/storage-worker`，或 `docker compose --profile workers up -d storage-worker`。独立 worker 在 loopback `127.0.0.1:${SERVER_WORKER_HEALTH_PORT:-5002}/health` 提供进度感知 readiness：完成成功 queue poll 且未超过 `WORKER_HEALTH_STALE_AFTER` 时返回 204，否则返回 503；stale 阈值必须严格大于 poll interval。`storage-migrate` 会在独立 queue DB 安装上游同名 `pgboss_v10` schema v25、动态分区、queue 函数，以及 exactly-once partition 的 insert/update archive trigger；Bootstrap 在 advisory lock 内再次检查定义，并验证每个动态 partition 的 bound、constraint、7 个 index（含 predicate/include）和 trigger shape，同时拒绝额外非内部 trigger。relation、routine 和 column ACL 只允许预期 owner/grantee；相邻 v10→v11 edge 必须有合法的 completed predecessor audit。生产 runtime 使用 `DB_BOOTSTRAP_ON_STARTUP=false` 时任一漂移都会 fail-fast。

多租户 migration job 的 `$version=v1`、目标 generation、queue 和 tenant identity 必须精确匹配；数据库 trigger 还用事务级 `go_storage.tenant_migration_generation` / `go_storage.tenant_migration_reset` GUC 约束 `public.tenants.migrations_target_version` 和状态转换。`full_fleet` 启动时调度全部分页，之后与 `progressive` 一样用跨 tick 的复合游标和 wrap 重扫，避免低位失败 tenant 饿死高位 tenant。遇到旧 generation 或 malformed singleton blocker 时，Admin 一次性 fleet/reset 返回 HTTP 409，不会误报 scheduled。当前 reset 仍是“标记待迁移并重试 Go Bootstrap”，且同 generation reset 没有 attempt epoch，存在 ABA 可见性边界；它不是原生 migration ledger rewind，也不能当作恢复机制。

多租户 migration 策略由 `DB_MIGRATIONS_STRATEGY` 控制：`on_request`（默认）会在首次 tenant 数据面请求前完成 bootstrap，`progressive` 和 `full_fleet` 按上述公平扫描规则调度。`DB_MIGRATIONS_BATCH_SIZE` 与 `DB_MIGRATIONS_POLL_INTERVAL` 分别控制每批上限和扫描间隔。当前 binary 的自动路径只初始化空库、no-op 已完成 v11，或执行精确已审计的 v10→v11；该 edge 必须固定 inspect fingerprint，并设置发布级 `DB_MIGRATION_BACKUP_REFERENCE` 与 `DB_MIGRATION_ACKNOWLEDGE_NO_BINARY_ROLLBACK=true`。v9 必须先用对应 v10 过渡镜像升级，v7/v8 也必须逐代经过受支持 edge，或把数据迁移到 fresh v11 目标；FAILED/unowned/native/unknown 来源一律 fail closed，migration Job 不得指向这类数据库。

这里的 Bootstrap 是 Go 拥有的兼容 schema（当前 marker 为 `go-storage-bootstrap-v11`），并不是逐条重放原生 Storage 的完整 migration 历史。它会验证 managed schema/object owner 与 relation/routine/column ACL、角色属性/成员关系、queue identity/definition、核心 constraint/index/trigger/function、Vector binding/deletion-intent schema，以及 `storage.foldername/filename/extension/get_size_by_bucket/operation/allow_*` 等 RLS helper。每个 scoped DB transaction 设置原生同名的 role、JWT、headers、method/path 和 `storage.operation` LOCAL GUC。`storage-migrate` 对 native/unknown schema 永远只允许 inspect；即使提供精确 fingerprint、备份引用和确认，也拒绝原地修改。

执行 v10→v11 migration Job 前，必须先阻断新流量并停止、排空所有 v10 API、worker 和 Admin migration writer，确认无旧 generation 请求/job 后再备份、inspect 和迁移；v11 的数据库 trigger 是最后一道拒绝晚到状态写的防线，不是允许 v10/v11 混跑的依据。旧镜像不得连接已升级主库，回滚兼容性负测只能在由 verified dump 恢复的隔离 clone 上进行；生产回滚使用前向修复或已审批的 PITR/恢复目标。受支持的 native→Go 路径是从原生实例导出并导入一个全新的 Go-owned 目标库，再做数据/对象/RLS 差分验收。

多实例控制面更新通过 PostgreSQL `storage_tenant_update` 通道传播。每个数据面 API 会监听该通道并回收对应 tenant 的独立连接池；同时仍在每个路由请求读取控制记录，通知丢失时不会沿用过期的 tenant 配置。

## 核心接口性能差异

当前同机基准没有观察到 Go 核心对象读写性能回退：四组样本中，Go PUT 吞吐为原生的 **1.42×–3.97×**，GET 为 **1.40×–3.28×**。并发样本的表面优势更大，但原生 4 KiB、并发 16 的 PUT 两轮结果从 44.12 波动到 159.93 ops/s，因此不能把最高倍率直接解释为稳定容量差异。

### 吞吐

| 负载 | PUT Go / 原生 ops/s | PUT 比率 | GET Go / 原生 ops/s | GET 比率 |
|---|---:|---:|---:|---:|
| 4 KiB，c=1 | 69.36 / 45.02 | 1.54× | 110.56 / 79.19 | 1.40× |
| 4 KiB，c=16 | 404.68 / 102.03 | 3.97× | 615.99 / 277.30 | 2.22× |
| 1 MiB，c=1 | 33.72 / 23.72 | 1.42× | 85.90 / 56.76 | 1.51× |
| 1 MiB，c=8 | 149.36 / 66.27 | 2.25× | 390.30 / 119.12 | 3.28× |

### P95 延迟

| 负载 | PUT Go / 原生 ms | GET Go / 原生 ms |
|---|---:|---:|
| 4 KiB，c=1 | 9.31 / 17.76 | 3.93 / 7.80 |
| 4 KiB，c=16 | 46.65 / 917.97 | 16.50 / 59.13 |
| 1 MiB，c=1 | 23.48 / 42.60 | 6.44 / 14.62 |
| 1 MiB，c=8 | 56.93 / 124.74 | 12.89 / 72.02 |

测试对象是当前 Go v11 本地镜像与原生运行镜像 1.73.0。二者位于同一宿主机，但使用各自独立的 Compose PostgreSQL/MinIO 栈；每组先 warmup，再按 Go→原生、原生→Go 的顺序交替执行两轮。脚本使用固定 worker pool 和唯一 object key，吞吐按阶段请求数/墙钟时间计算，延迟来自每次请求的 `curl time_total`，每组结束后等待对象清理。

这些数据只覆盖 REST 对象 PUT/GET。List、Delete、signed URL、TUS、S3 multipart、render、RLS、Admin、Vector 和 Iceberg 尚未形成同等级的双端性能基准。测试也没有做到 CPU/内存/I/O 强隔离、饱和点搜索、错误率置信区间、生产网络/限额或 72 小时 soak。因此目前只能判断**本地固定样本无性能退化且 Go 更快**，不能据此承诺生产吞吐、SLO 或所有接口都优于原生。

### 复现方法

先启动 Go compose 与 `../storage` 的原生 compose，再用各自有效的 service JWT 执行：

```bash
BENCHMARK_OPERATIONS=100 BENCHMARK_PAYLOAD_BYTES=4096 BENCHMARK_CONCURRENCY=1 \
  bash scripts/benchmark-rest.sh http://127.0.0.1:15000 "$GO_SERVICE_JWT" go-storage
BENCHMARK_OPERATIONS=100 BENCHMARK_PAYLOAD_BYTES=4096 BENCHMARK_CONCURRENCY=1 \
  bash scripts/benchmark-rest.sh http://127.0.0.1:5000 "$NATIVE_SERVICE_JWT" native-storage
```

完整逐轮吞吐、P95、执行顺序和残留清理证据见 [`REVIEW_2026-09-07.md`](./REVIEW_2026-09-07.md)。
## 全栈功能对比与 10 小时 soak（对照 storage-api 1.73.0，2026-11）

**环境。** 在一台共享的 16 vCPU / 30 GiB 主机上用两套 Docker Compose 栈服务同样的两个项目、同样的网关路由（`/p/<项目>/{auth,rest,storage,realtime,functions}/v1`）：一套由 Go 组件构成，一套由上游镜像构成（GoTrue v2.189.0、PostgREST v12.2.3、storage-api 1.73.0、Realtime v2.111.1、edge-runtime v1.76.2；上游只支持单项目的组件每项目一个进程）。两套栈使用同一个 PostgreSQL 镜像（supabase/postgres 17.6.1）、同一份租户初始化和测试数据、同样的按项目派生的 JWT 密钥。功能套件每项目 331 项检查（supabase-js 2.108、原始 HTTP 与 WebSocket、AWS S3 SDK、TUS 1.0.0），在 10 小时 soak 之前、期间每 30 分钟、之后各跑一遍；每项检查记录一份观察值（状态码、错误码、响应结构），逐项对比两套栈。Soak 对两套栈施加相同的闭环负载（每套约 340 次操作/秒、共 1,220 万次：REST 增删改查与 RPC、Storage 上传/下载/签名地址/删除、回调 REST 的函数、Realtime 变更事件与广播，以及约每 10 秒轮一遍其余接口）。下文延迟为经网关的客户端侧数值，未注明处为 p50，两个项目合计。

**功能。** 每项目 67 项 Storage 检查：带 content type、cache control 和用户元数据的上传，下载、`HEAD`、`Range`、`If-None-Match`、信息与存在性，重复/upsert/更新，含空格与符号的键名，空对象与 1 MiB 对象，multipart/form-data 上传，列表 v1（limit/offset/排序/搜索）与 v2（prefix/delimiter/cursor），移动、复制（含跨桶），签名地址（单个、批量、下载名、篡改令牌），签名上传地址，RLS（他人、匿名、`..` 越界），公共桶，桶的建/查/列/改/清空/删及大小与 MIME 限制，TUS（OPTIONS、三分片上传含 `HEAD` 续传与偏移冲突、创建即上传、终止、冲突），经 AWS SDK 的 S3（桶、对象、Range、带 prefix/delimiter/分页的 `ListObjectsV2`、复制、批量删除、两分片 multipart 含 `ListParts`/`ListMultipartUploads`、取消、预签名 GET、错误密钥、会话令牌 RLS，以及网关路径 `/p/<项目>/storage/v1/s3`），图片转换（鉴权、客户端 transform 与 WebP 协商、签名、公共、错误）和租户管理接口。下述修复之后 67 项全部通过；56 项观察值与上游完全一致，2 项只有错误文案不同，9 项有差异（见下）。

本轮修复（2026-11-07）：(1) TUS 分片写入把长度按未知传给 S3 客户端，后者每次分配 528 MiB 分片缓冲——服务内存在 1.2–2.5 GiB 之间、峰值 2.7 GiB，TUS 耗时是上游的 1.9 倍；现在把请求的 `Content-Length` 传下去，长度未知的流用 16 MiB 分片。(2) `MULTI_TENANT` 模式下图片转换不可用，因为 imgproxy 的回源请求不带租户；现在租户随签名源地址传递。(3) 经过剥掉路径前缀或替换 host 的代理时的 S3 SigV4 校验：`REQUEST_ALLOW_X_FORWARDED_PATH=true` 时按 `X-Forwarded-Prefix` 还原路径，新增 `S3_PROTOCOL_NON_CANONICAL_HOST_HEADER` 指定携带客户端 host 的请求头（两项与上游相同）。(4) PostgreSQL 权限错误（SQLSTATE 42501）按上游形态返回：REST 为 `statusCode "403"`、`Unauthorized`、`AccessDenied` 与固定文案，不再返回数据库原文；TUS 为 403、目标已存在为 409；S3 为 `AccessDenied`。

仍存在的差异：不支持 TUS `creation-defer-length`；批量删除返回 7 个字段（上游 14 个：`owner`、`owner_id`、`user_metadata`、`last_accessed_at` 等）；接受非 ASCII 键名（上游拒绝）；S3 `ListParts` 返回分片大小（上游为 null）；取消 multipart 后返回 `NoSuchKey` 而非 `NoSuchUpload`；删除非空桶返回 `BucketNotEmpty`（AWS 名称）而非 `ResourceNotEmpty`；篡改的签名地址返回 `InvalidSignature` 而非 `InvalidJWT`；S3 凭证删除后返回 `AccessDenied` 而非 `InvalidAccessKeyId`；租户管理接口多返回两个字段（`deleteObjectsLimit`、`maxConnections`）。

**性能。** 10 小时内 1,187,733 次上传/下载/签名地址/删除循环，另有 4,426 遍其余操作（上游栈 6,200 遍；TUS 取自修复后的 1 小时复测）：

| 操作 | go-storage p50 / p95（ms） | storage-api p50 / p95（ms） | p50 比值 |
|---|---:|---:|---:|
| 上传（小文本对象） | 8.94 / 22.1 | 20.6 / 37.8 | 0.43 |
| 下载 | 5.88 / 8.50 | 7.11 / 13.3 | 0.83 |
| 生成签名地址并读取 | 9.02 / 13.3 | 9.68 / 18.9 | 0.93 |
| 删除 | 7.40 / 19.4 | 8.85 / 21.7 | 0.84 |
| 复制 | 10.7 / 23.7 | 23.0 / 41.8 | 0.46 |
| 移动 | 11.1 / 23.0 | 26.2 / 45.2 | 0.42 |
| 签名上传地址 + 上传 + 删除 | 21.7 / 43.5 | 33.9 / 60.4 | 0.64 |
| S3 put + get + delete | 25.4 / 46.2 | 37.4 / 66.0 | 0.68 |
| 列出文件夹 | 4.36 / 6.50 | 4.97 / 10.7 | 0.88 |
| 对象信息 | 4.19 / 6.56 | 5.54 / 12.5 | 0.76 |
| Range 读取 | 7.25 / 10.2 | 7.85 / 15.1 | 0.92 |
| TUS 128 KiB 两分片（修复后） | 66.0 / 90.8 | 138 / 184 | 0.48 |

10 小时 CPU 占用 47% 单核，上游 65%（修复后的 1 小时复测：28% 对 38%）；内存修复后 14–48 MiB（修复前 1.2–2.5 GiB），上游 470–560 MiB。10 小时无失败，延迟无漂移（±3.6% 以内）。

