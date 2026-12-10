# Supabase Storage Go 重写计划

> 文档状态：实现计划与阶段性验收记录；严格原生等价和生产容量尚未宣告完成  
> 编制日期：2026-09-05；最近复核：2026-09-07  
> Go 项目目录：`/home/ec2-user/zhangjunzhao/go-storage`  
> 上游源码目录：`/home/ec2-user/zhangjunzhao/storage`  
> 源码契约基线：`mars@429d6e7969c0c4e33eaf4df737cc484ef68287cd`（`v1.60.29-1-g429d6e79`）  
> 运行时黑盒基线：`supabase/storage-api:latest` 自报 `1.73.0`，实际 RepoDigest 见 [`REVIEW_2026-09-07.md`](./REVIEW_2026-09-07.md)

## 目录

- [0. 当前实施状态与验证记录](#0-实施状态与验证记录2026-09-07-复核)
- [1. 项目背景](#1-项目背景)
- [2. 当前基线与项目规模](#2-当前基线与项目规模)
- [3. 重写目标和范围](#3-重写目标和范围)
- [4. 兼容性定义](#4-兼容性定义)
- [5. 推荐架构](#5-推荐架构)
- [6. 分阶段实施计划](#6-分阶段实施计划)
- [7. 关键实现约束](#7-关键实现约束)
- [8. 测试与验收体系](#8-测试与验收体系)
- [9. 上线与回滚方案](#9-上线与回滚方案)
- [10. 人员与工期](#10-人员与工期)
- [11. 第一迭代任务](#11-第一迭代任务)
- [12. 完成标准](#12-完成标准)

## 0. 实施状态与验证记录（2026-09-07 复核）

### 当前 v11 功能快照

当前 schema generation 为 `go-storage-bootstrap-v11`。v10 将早期 v9 的 pg-boss routine ACL 差异变成显式升级边；v11 进一步加入 dedicated pgvector 物理数据库 UUID + database name 持久绑定、existing-index shape adoption、每个物理事务的 route fence，以及 DeleteIndex 的 generation/OID-fenced deletion intent 和恢复。租户迁移由数据库 generation trigger、事务级 GUC、严格 job payload 与公平 fleet 扫描共同约束；Bootstrap 还检查 predecessor audit、relation/routine/column ACL 和 pg-boss 动态 partition 的完整 shape。

| 功能域 | 保守完整度 | 当前实现与未关闭项 |
|---|---|---|
| REST | 大部 | 核心 Bucket/Object、signed、RLS、render/CDN 已实现；当前 v11 full acceptance 与全仓 normal/race 已通过，全部 error/path 组合仍未穷举 |
| S3 | 大部 | 主要 command、SigV4、multipart/copy/tagging 已实现；proxy/region/checksum/tuning 配置和 provider 矩阵未穷举 |
| TUS | 大部 | create/HEAD/PATCH/DELETE/signed 已实现；无 `creation-defer-length`、可选 S3 lock 和跨 Pod 全局配额 |
| Admin / MultiTenant | 大部 | tenant/JWKS/credential/migration/capability/metrics 已接通；pprof、完整 reset/JWK generator 状态和真实 fleet soak 仍缺 |
| Queue | 大部 | Storage jobs、DLQ/retry、exactly-once archive、bounded maintenance 已实现；external queue 跨库 crash window 仍存在 |
| Vector | 大部 | native metadata、dedicated pgvector/HNSW、物理库 binding/route fence、JSONB、S3 adapter 与多租户 shard coordination 已实现；真实 AWS、OrioleDB bridge 未验证 |
| Iceberg | 大部 | 外部 Catalog、reservation/reconcile、copy/multipart/tagging 与最新 ETag 竞态加固已通过 Apache/Polaris 严格 Docker gate；真实 Glue/S3 Tables 未验证 |
| Observability | 部分 | 两个 HTTP metrics family 可由 Admin 动态控制；更广 metrics、OTEL/tracing、Logflare、pprof、rate limiter 和依赖 health 未对齐 |
| Migrations | 部分 | fresh v11 与 exact audited v10→v11 受支持；升级必须先冻结/排空全部 v10 writer，禁止 v10/v11 混跑；native/unknown 禁止原地 Bootstrap，down/reset/rollback 不等价 |

当前 v11 工作区已在每轮重新创建的 fresh PostgreSQL 上完成全仓 normal/race，并通过 vet、module、gofmt、shell 与 Compose 静态检查；Go `full` acceptance、Docker REST/S3/TUS、Apache fixture、Polaris 1.7、多租户隔离/Admin/metrics/lifecycle、受保护 v10→v11、旧 v10 clone-negative、filesystem/image 扫描和 acceptance 前缀清理也已完成。下方 v5/v6/v9/v10 结果仍保留原 artifact 标签，不能与当前结果混算。尚未关闭的是不可变 Git/registry artifact、真实 AWS S3 Vectors、Glue/S3 Tables、目标 Catalog/IAM、完整配置/observability、external queue、一致性边界、容量/soak 与生产恢复演练。

当前扫描证据为：filesystem Go vulnerability 0、configuration misconfiguration 0；最终 API/worker 镜像的 Alpine 与三个 Go binaries 均为 0 High/Critical；Iceberg probe 固定 Node base digest和 79-package lock，以 `npm ci` 做 multi-stage 构建、升级 Alpine，并从 runtime 移除 npm/corepack/yarn。最终严格 probe image 为 `sha256:1ca9525e…d79a7`，已直接通过 Apache 与 Polaris 的 CRUD + cleanup 测试。它们仍是本地镜像证据，不能替代 registry RepoDigest、SBOM、签名/provenance。

Core Profile 的已实现范围包括 REST bucket/object API、JWT/RLS scope、版本化对象 key、MinIO S3 后端、signed upload/download、TUS、S3 SigV4、multipart、CopyPart、Range、条件请求、分页与用户元数据。

两个独立 Docker 环境可在同一主机上运行：Go 服务为 `http://127.0.0.1:15000`，原生 Supabase Storage 为 `http://127.0.0.1:5000`。必须区分固定源码 checkout 与实际运行镜像：前者用于源码/API/migration 契约盘点，后者用于 1.73.0 黑盒行为和性能样本，不能把运行镜像的结果外推为固定源码内部实现，也不能宣称覆盖了所有 1.73 新能力。

| 验证项 | Go Storage | 原生 Storage / 解释 |
|---|---:|---:|
| 历史 Core acceptance | 38 passed / 14 skipped | 38 passed / 14 skipped；同一 `core` profile |
| 2026-09-07 当前 v11 最终复核 | v11 `full` **46 passed / 6 profile/backend-gated skipped / 0 failed**；精确执行时间与 flags 见 [review](./REVIEW_2026-09-07.md) | 运行镜像 1.73.0 `core` **38 passed / 14 capability-gated skipped / 0 failed**；固定源码不是该镜像源码 |
| 历史 Go full acceptance | 51 passed / 1 S3 backend path-edge skipped / 0 failed | 原生本地 compose 未同时启用全部 capability，不作不成立的 full 差分声明 |
| REST extended | 7/7 | 7/7 |
| TUS | 9/9 | 9/9 |
| S3 | 10/10 | 10/10 |
| S3 wire (`aws-chunked`/trailer) | 3/3 | 3/3 |
| DB behavior | 9/9 | 9/9 |
| RLS policy fixture | 1/1 | 1/1 |
| Go 单元/集成测试 | v11 在两次分别重建的 fresh DB 上运行 `go test -p=1 -count=1 ./...` 与 `go test -race -p=1 -count=1 ./...` **全包通过**；`go vet ./...`、`go mod verify`、gofmt、`bash -n scripts/*.sh` 与 Compose config **通过**。包级耗时见 [review](./REVIEW_2026-09-07.md) | 不适用 |

上表中的 51/1/0 是启用更多 capability 的历史结果；当前 v11 的 46/6/0 必须和精确 flags、skip 分类一起保存。当前 acceptance 前缀在 PostgreSQL/MinIO 残留为 0，且未新增 queue jobs；数据库中的历史 jobs 不属于本次，因此不宣称全局 queue clean。normal/race/static、Docker、acceptance、Apache/Polaris、Admin/MultiTenant、迁移和性能的逐项证据统一记录在 [`REVIEW_2026-09-07.md`](./REVIEW_2026-09-07.md)。

REST 稳定错误码也已针对 1.73.0 黑盒差异补齐：通用 JSON envelope 的 `code` 为可选字段，已覆盖 `NoSuchBucket`、`NoSuchKey`、`BucketAlreadyExists`、`KeyAlreadyExists`，未知路由继续省略；9 个 PostgreSQL 场景及 focused server normal/race/vet 已通过。全错误出口仍需持续由 full acceptance 和差分清单约束。

Go 的 File backend 也在独立容器（`STORAGE_BACKEND=file`）下通过同一 `core` profile 的 38/38；该后端以 `STORAGE_FILE_ROOT` 为根目录，使用受限路径、原子 rename、MD5 ETag 和 metadata sidecar。原生本地 compose 的基线为 S3/MinIO，因此 File 结果是 Go 后端矩阵验证，不是与原生 File compose 的性能比较。

基础 Prometheus 指标已实现：`PROMETHEUS_METRICS_ENABLED=true` 时记录归一化 HTTP route、method、status 的请求 counter 与带 bucket/sum/count 的 histogram；默认关闭。单租户数据面或多租户 Admin 暴露 `/metrics`，多租户数据面只采集并返回 404，避免公开 fleet registry。Admin 与数据面复用同一个 registry，metrics config 的 family 开关控制实际采集和 exposition；listener 先订阅再 load 当前状态，并通过 LISTEN/NOTIFY 同步 API 副本。当前只有两个 HTTP family，原生更广的 request/response size、upload/cache/database/queue/S3/pool metrics、OTEL/tracing、Logflare、pprof、rate limiter 和 dependency health 仍未实现。

CDN purge 已实现原生的配置和调用语义：未配置 `CDN_PURGE_ENDPOINT_URL` 时返回 `MissingParameter`；配置后向 `{endpoint}/purge` 发送 tenant/bucket/object JSON、可选 `CDN_PURGE_ENDPOINT_KEY` Bearer token，并以 10 秒超时处理失败。已通过独立 Docker worker 完成端到端验证：worker 收到 `POST /purge`、`Authorization: Bearer` 和正确的 tenant/bucket/object payload。尚未在实际生产 CDN provider 做双端对照。

Image render capability 已接入真实 imgproxy sidecar：`IMAGE_TRANSFORMATION_ENABLED=true`、`IMGPROXY_URL` 与 `RENDER_SOURCE_URL` 配置后，Go 服务按 public/authenticated/signed 授权对象，签发一分钟内部 source URL，并代理 imgproxy 的 resize/format 响应。原生测试栈依赖私网 imgproxy 的 `IMGPROXY_DEVELOPMENT_ERRORS_MODE=true`，API 读取详细错误后只对外返回脱敏稳定响应；Go Compose 已对齐该参数，imgproxy 本身不得暴露公网。历史 Docker 执行上游 `acceptance/specs/cdn-render.test.ts` 的 render capability 为 **3 passed / 0 failed**（CDN case 未在该轮配置 worker，因此跳过；CDN 已有独立验证），最终镜像仍以本轮 full 结果为准。

Vector capability 已实现并默认关闭；`VECTOR_ENABLED=true` 时暴露 `/vector/*`。逻辑 metadata 使用原生 `storage.buckets_vectors` 与 `storage.vector_indexes(bucket_id, metadata_configuration)` shape；API 已覆盖 20 MiB `PutVectors` body、严格 JSON、index/metadataConfiguration、空成功响应、秒级 creationTime 和 return-flags SQL 投影。pgvector 使用原生命名的 `halfvec`/HNSW（最大 4000 维）。v11 在 metadata DB 持久化 tenant→physical database UUID + database name binding，在 physical DB 保存 owner-only identity；首次 adoption 会验证每个 existing index 的完整物理 shape，不能把已有 migration marker 当作外部资源正确性的证明。错误初始化、空但已绑定到其他库或 legacy shape 均 fail closed。

Ready/schema DDL、Create/DeleteIndex 和 Put/List/Get/Query/DeleteVectors 的每个物理事务都会在任何 DB-dependent action 前核验 binding、UUID 与 `current_database()`；交替从正确/错误 pool checkout 的集成测试证明错误库不被读写。完整复制了相同 UUID 且相同 database name 的跨集群 clone 仍不可区分，这是保留的恢复边界。metadata 与 dedicated pgvector 分处两个数据库且没有分布式事务；v11 的 generation/OID-fenced deletion intent 可恢复 DeleteIndex 中断，但 provider 长期不可用时会保持 pending/fail closed，仍需目标环境告警和时延验证。`VECTOR_BUCKET_PROVIDER=jsonb` 是 4096 维、32 MiB candidate 上限的 exact-scan fallback。S3 Vectors adapter 使用官方 AWS SDK，并用 `public.shard*` 在多个 `VECTOR_S3_BUCKETS` 间持久分配、回收和补偿；HTTP/SigV4 fixture 与 PostgreSQL coordination 已通过。真实 AWS IAM、4096 维、配额、并发和故障演练仍为未关闭项；OrioleDB bridged HNSW 特殊 upsert/exact-scan 也未实现或验证。

Iceberg REST Catalog capability 已实现并默认关闭；`ICEBERG_ENABLED=true` 时暴露 `/iceberg/*`。外部 Iceberg REST Catalog 是远端事实源，PostgreSQL 保存 API 投影、catalog/namespace/table identity 和协调状态。实现覆盖 token/SigV4 认证、standard/warehouse/glue 路径模式、可配置 signing service、warehouse/shards、API 与 reconcile 分页、table reservation/sharding、reconcile、catalog 两阶段删除/恢复扫描，以及 `sync-iceberg-catalog-ids` upgrade worker。Catalog metadata 的入站和远端成功响应上限为 64 MiB，远端 JSON 采用有界流式解码。Iceberg S3 facade 覆盖 PUT/HEAD/GET/Range/multipart/delete、CopyObject、UploadPartCopy、PutObject tagging 与 Get/Put/DeleteObjectTagging；copy 的条件头、inclusive range、COPY/REPLACE metadata/tagging，以及 complete-multipart 的严格 XML/`InvalidPartOrder` 已有定向测试。

Iceberg 删除依赖异步资源协调：启用该 capability 时 API 必须设置 `PG_QUEUE_ENABLE=true`，并运行对应 worker。旧 probe 曾把 queue-disabled 导致的 catalog DELETE 400 宽松接受，只证明主体 CRUD，不能证明协调完成；当前严格 probe 要求 DELETE 返回 200/204 并等待 table/namespace/catalog cleanup。最终 probe image `sha256:1ca9525e…d79a7` 在 Apache Iceberg REST fixture 1.10.1 与 `apache/polaris:1.7.0` 上均通过，Polaris/provider 本地 gate 启用 embedded queue。主 API + worker 还完成异步 hard delete，并通过 API 收敛 10 个历史测试 catalog（包含跨 shard duplicate table）；最终 active catalog、namespace、table 为 0，相关 delete jobs completed 且 retry 为 0。主库仍有 7 条更早测试直接制造的 soft-deleted catalog tombstone，本轮未把 tombstone 行数误报为 active resource，也未删除不在精确清理范围内的历史记录。S3 Tables/Glue provider harness 仍需要真实凭据，缺配置只形成显式 SKIP，不能形成云端 PASS。

这仍不是目标生产 Catalog 的等价证明：本地原生 5000 端口默认未开启 `ICEBERG_ENABLED`，直接访问为 404；只有显式打开开关的临时原生实例可做 Iceberg 差分。Apache/Polaris fixture 不能替代真实 Catalog URL、IAM/token、网络 egress、warehouse 权限、分片容量、并发与恢复演练。目标 Catalog 环境仍必须在 queue + worker 同时启用的条件下复跑成功与故障路径，且以远端资源和本地 reservation/tombstone 收敛为完成条件。

原生 Core 运行中的 14 项跳过来自 `admin`、CDN render、Iceberg、完整 RLS matrix、S3 wire 与 vector profile。当前 v11 Go full 结果是 **46 passed / 6 profile/backend-gated skipped / 0 failed**（10 files passed / 2 files skipped；Vitest 12.68 秒、tests 9.84 秒、命令 wall 13.78 秒）；6 项 skip 为 Admin 整组 2 项、S3 backend 不适用的 REST empty-segment path edge 1 项、Admin health 1 项、CDN purge 1 项和 RLS setup 1 项。历史 51/1 与 v6 结果仅保留在 review 的分代证据中。原生本地 compose 没有同时启用 Admin、Iceberg 等 capability，因此只保留 Core 的直接差分结论，不把 Go full 结果误写成双端 full parity。

Admin 控制面已实现：`MULTI_TENANT=true` 启动独立端口；tenant 注册表支持 list/get/create/upsert/patch/delete。`capabilities` 按已知原生 migration 顺序或 completed Go marker 推导 `list_V2`/`iceberg_catalog`；FAILED/PENDING 与未知 marker fail closed。Admin 与数据面复用 metrics registry，配置会实际启停两个 HTTP family。DDL 始终使用 direct `databaseUrl`，请求优先使用 `databasePoolUrl`；两条连接用稳定 UUID、数据库名和实时 advisory-lock challenge 证明指向同一活数据库。

tenant migration job 必须带严格 `$version=v1`、当前 target generation、queue 与 tenant identity；数据库 trigger 使用事务级 generation/reset GUC 约束 `public.tenants.migrations_target_version` 和状态转换。`full_fleet` 首次调度全部分页，周期扫描用跨 tick 复合游标并 wrap，避免低位失败 tenant 阻塞高位；旧 generation 或 malformed singleton 阻塞 one-shot fleet/reset 时 Admin 返回 HTTP 409，而不是误报 scheduled。pgvector Ready 失败时只更新 FAILED，不提前发布 current。same-generation reset 仍没有 attempt epoch，存在 ABA 边界，也不等价于原生 ledger rewind。Docker Admin acceptance、双 tenant 对象/Vector 隔离、共享 metrics registry 动态启停和 Vector lifecycle 均已通过；精确结果见 [review](./REVIEW_2026-09-07.md)。pprof、完整 reset/JWK generator 状态与生产 fleet soak 仍未等价。

### Core 性能对比

2026-09-07 使用修正后的 `scripts/benchmark-rest.sh`：固定 worker pool、每请求唯一 key、吞吐按阶段墙钟时间计算。v11 本地候选与原生运行镜像 1.73.0 在同一 Docker 宿主机、各自独立的 Compose MinIO/PostgreSQL 栈中交替运行两次，平均吞吐为：

| 负载 | PUT Go / 原生 ops/s | GET Go / 原生 ops/s |
|---|---:|---:|
| 4 KiB，c=1 | 69.36 / 45.02 | 110.56 / 79.19 |
| 4 KiB，c=16 | 404.68 / 102.03 | 615.99 / 277.30 |
| 1 MiB，c=1 | 33.72 / 23.72 | 85.90 / 56.76 |
| 1 MiB，c=8 | 149.36 / 66.27 | 390.30 / 119.12 |

这些是当前 v11 的原始平均吞吐；各轮参数、原始结果和清理证据见 [review](./REVIEW_2026-09-07.md)。下面保留早期 v5 单轮样本，避免把历史证据静默覆盖：

| 负载 | PUT Go / 原生 ops/s | PUT 比率 | PUT p95 Go / 原生 | GET Go / 原生 ops/s | GET 比率 | GET p95 Go / 原生 |
|---|---:|---:|---:|---:|---:|---:|
| 100 × 4 KiB，c=1 | 65.23 / 38.29 | 1.70× | 10.500 / 23.384 ms | 104.97 / 73.25 | 1.43× | 4.372 / 8.853 ms |
| 200 × 4 KiB，c=16 | 412.45 / 62.10 | 6.64× | 43.060 / 1558.650 ms | 580.14 / 229.39 | 2.53× | 19.090 / 71.321 ms |
| 20 × 1 MiB，c=1 | 32.55 / 21.05 | 1.55× | 24.395 / 50.503 ms | 85.05 / 48.51 | 1.75× | 6.203 / 16.716 ms |
| 64 × 1 MiB，c=8 | 158.61 / 64.35 | 2.46× | 49.989 / 160.703 ms | 369.80 / 109.50 | 3.38× | 22.073 / 88.492 ms |

早期 v5 表只属于历史 artifact，不能用于补充 v11。当前 v11 两轮结果仍是不隔离数据库、MinIO、连接池、缓存或预热影响的单客户端开发机样本；没有寻找饱和点，也没有覆盖生产网络、资源限制、错误率和长时间稳定性，因此不能替代生产容量结论或 SLO。

## 1. 项目背景

`../storage` 是 Supabase Storage 原生 TypeScript 实现。计划在 `go-storage` 中使用 Go 重写服务运行时，并在对外行为、数据库结构、对象布局和运维接口方面保持兼容。

本项目采用以下原则：

1. 以外部契约兼容为目标，不逐行翻译 TypeScript。
2. 固定上游 commit，避免开发期间的目标持续漂移。
3. 保持原生 PostgreSQL schema、RLS helper 和请求 scope 的外部契约；当前迁移实现是带强 invariant 的 Go-owned Bootstrap，不假装逐条重放原生 SQL migration 历史。
4. 使用同一套黑盒验收测试验证 TypeScript 和 Go 实现。
5. 先完成单租户核心能力，再补齐多租户和高级能力。
6. 上线期间按 tenant/project 灰度，任何 tenant 同一时间只有一个写入实现。

## 2. 当前基线与项目规模

### 2.1 Go 项目现状

当前 `go-storage` 已是可构建的 Go 服务，包含 API、独立 worker、migration binary、PostgreSQL schema/bootstrap、S3/File backend、REST/S3/TUS/Admin/Vector/Iceberg 协议层、Docker Compose、自测脚本和 Kubernetes 生产候选模板。它是从零重写形成的独立实现，不是原生 TypeScript 服务的分支。Go module 声明 `go 1.25.0`、`toolchain go1.25.14`，Docker build/runtime base 均已固定到 multi-arch digest。

仓库当前未初始化 Git，因此正式交付前还需把源码 revision、依赖锁、构建 provenance 和镜像 digest 纳入不可变版本管理；文档里的本地文件状态本身不是可发布 artifact。

### 2.2 上游基线

本计划固定以下本地上游源码状态作为契约目标：

```text
repository: ../storage
branch:     mars
commit:     429d6e7969c0c4e33eaf4df737cc484ef68287cd
describe:   v1.60.29-1-g429d6e79
```

2026-09-07 复核中实际运行的 `supabase/storage-api:latest` 自报 `1.73.0`，本地 RepoDigest 为 `supabase/storage-api@sha256:0f41ebe206d817fa9c1664f747789cbfb3653f111cd0d7a363f314039c4c1ddf`。所有“读源码得出的契约”和“对运行镜像观察到的行为”必须分别标注；本轮没有 1.73.0 对应源码，因此不能从黑盒结果推断其内部 migration、worker 或全部新功能。

基线大致规模：

| 项目 | 数量 |
|---|---:|
| TypeScript 生产代码 | 约 49,000 行 |
| TypeScript 测试代码 | 约 60,000 行 |
| 非测试路由模块 | 87 个 |
| Tenant migration | 60 个 |
| Multitenant migration | 27 个 |
| Vector store migration | 1 个 |
| SQL migration 合计 | 88 个 |

上游主路由族注册在 `../storage/src/app.ts:88-103`，包括：

- HTTP/REST Bucket 和 Object API。
- TUS resumable upload。
- S3-compatible API。
- Image transformation。
- CDN purge。
- Health、status 和 version。
- Iceberg REST Catalog。
- Vector bucket/index/vector API。

多租户 Admin API 注册在 `../storage/src/admin-app.ts:57-84`。

### 2.3 可直接复用的上游资产

以下资产不应重新发明：

- `../storage/acceptance/`：实现无关的黑盒兼容测试。
- `../storage/migrations/`：现有数据库结构和升级历史。
- `../storage/.env.sample`：环境变量名称和默认值契约。
- `../storage/src/scripts/export-docs.ts`：主 API 和 Admin API OpenAPI 导出方式。
- `../storage/docker-compose.yml` 和 `.docker/`：PostgreSQL、PgBouncer、MinIO、imgproxy、Iceberg Catalog 等测试基础设施。
- `../storage/.github/workflows/acceptance.yml`：后端、数据库和租户模式验收矩阵。

## 3. 重写目标和范围

### 3.1 总体目标

最终目标是完整兼容固定上游源码基线，包括核心 self-host 功能和 capability-gated 高级功能。当前交付是逐项证据驱动的限定 profile 候选；只要第 12 节仍有未关闭门禁，就不能用“完整一致”作为发布声明。

### 3.2 Core Profile

Core Profile 是第一个可投入 self-host 使用的版本，包含：

- `/status`、`/version`、health 和 metrics。
- Bucket 创建、查询、更新、empty 和删除。
- Object 上传、更新、下载、HEAD、info、删除和批量删除。
- public、authenticated、signed download 和 signed upload。
- list-v1、list-v2、cursor、delimiter、sort、copy 和 move。
- PostgreSQL metadata 和 RLS。
- S3 和 File 两种物理存储后端。
- TUS resumable upload。
- 上游定义的 S3-compatible API 子集。
- Image transformation、CDN purge、webhook 和基础 worker。

### 3.3 Full Profile

Full Profile 在 Core Profile 基础上补齐：

- 多租户 tenant 识别、配置、缓存和 PubSub 失效。
- Admin API 和独立 Admin 端口。
- Tenant migration 的 `on_request`、`progressive`、`full_fleet` 策略。
- JWKS 管理和 URL signing key rotation。
- 租户 S3 credentials。
- pg-boss 兼容队列、DLQ、重试和 singleton/exactly-once policy；端到端副作用仍按 at-least-once 与幂等消费设计。
- Orphan object 扫描和同步。
- PostgreSQL 是当前主要验证数据库；OrioleDB/Multigres 的完整 route、RLS、migration 与故障矩阵尚未形成生产证据。
- Vector bucket/index/vector API 已有 native metadata、独立 `VECTOR_DATABASE_URL` pgvector HNSW、显式 JSONB fallback、AWS S3 Vectors adapter 和多租户 shard coordination；真实 AWS 账号及 OrioleDB bridge 仍未验证。
- 外部 Iceberg REST Catalog、namespace/table、本地投影、资源 reservation/sharding、reconcile、删除恢复和 catalog ID upgrade。

Full Profile 当前仍明确排除或受限：TUS `creation-defer-length`、可选 S3 locker 和跨 Pod 全局配额；真实 AWS S3 Vectors/OrioleDB bridge 与 Vector 大规模容量；任意历史原生数据库原地升级；任意生产 Iceberg provider 的自动兼容；原生完整 observability/config 面；以及未在 acceptance/差分清单中覆盖的后续 1.73.0 新能力。

### 3.4 非目标

- 不要求内部代码结构与 TypeScript 一致。
- 不要求继续使用 Fastify、Platformatic 或 Node worker 模型。
- 不实现完整 AWS S3；只实现上游当前注册的 18 个 S3 命令及其兼容行为。
- 不在首个版本中重新设计 PostgreSQL schema、队列协议或对象 key 布局。
- Go 原生 pprof 与 Node/Watt profiling 的实现差异可以存在，但必须作为明确的兼容例外记录，不能静默跳过。

## 4. 兼容性定义

“功能一致”不仅表示路由存在，还包括以下契约。

| 兼容面 | 必须保持的内容 |
|---|---|
| HTTP | method、path、query、header、body、状态码、重定向和可选尾斜杠 |
| REST 错误 | JSON 字段、字符串 `statusCode`、`error`、`message` 和外层 HTTP 状态 |
| S3 错误 | HTTP 状态及 XML `Error/Resource/Code/Message` |
| TUS 错误 | HTTP 状态、纯文本 body、TUS headers 和 offset |
| JWT/JWKS | HS、RSA、EC、EdDSA、`kid`、旧 secret 回退和 token 过期语义 |
| Signed URL | 路径绑定、过期、upload/download scope 以及旧 token 兼容 |
| RLS | role、sub、claims、原始 JWT、headers、method、path 和 operation |
| 数据库 | 表、列、索引、函数、trigger、grant、RLS policy、migration ID/name/hash |
| 对象后端 | key、version separator、ETag、Range、conditional request、metadata 和 xattr |
| Queue | schema、queue name、payload version、retry、DLQ、singleton 和 fallback |
| Webhook | event type、body、Authorization、timeout、禁用规则和重试 |
| 配置 | 环境变量名称、别名、默认值、必填条件和 feature gate |
| 可观测性 | metrics 名称/类型/label、span 属性、request-id 和健康检查 |

### 4.1 REST 错误兼容

上游 REST 的一个重要历史兼容行为是：很多业务错误在 HTTP 层返回 `400`，真实错误码放在 body 中。

示例：

```json
{
  "statusCode": "403",
  "error": "Unauthorized",
  "message": "Access denied"
}
```

Go 版不能把这类响应直接改成 HTTP 403，否则现有 SDK、测试和调用方可能出现行为差异。原始实现见 `../storage/src/http/error-handler.ts:26-115`。

### 4.2 数据布局兼容

物理对象 key 不是简单的逻辑对象名。标准布局为：

```text
{tenant}/{bucket}/{object}{version-separator}{version}
```

具体布局见 `../storage/src/storage/locator.ts:13-32` 和 `../storage/src/storage/backend/adapter.ts:244-252`。

Go 与 TypeScript 必须能够交叉读写对方创建的对象。

## 5. 推荐架构

### 5.1 分层

```text
Transport
├── REST
├── S3
├── TUS
├── Admin
├── Vector
└── Iceberg
        │
Application Services
├── BucketService
├── ObjectService
├── UploadService
├── MultipartService
├── CopyMoveService
└── SignedURLService
        │
Domain Ports
├── MetadataRepository
├── BlobBackend
├── EventQueue
├── Renderer
├── Cache
└── TenantStore
        │
Infrastructure Adapters
├── PostgreSQL
├── S3
├── File
├── Redis
├── imgproxy
├── Webhook
└── OpenTelemetry
```

REST、S3 和 TUS 只负责协议转换，最终应调用同一套对象领域服务，避免三个协议分别实现上传、锁和清理逻辑。

### 5.2 推荐目录结构

```text
go-storage/
├── cmd/
│   ├── storage-api/
│   └── storage-worker/
├── internal/
│   ├── auth/
│   ├── config/
│   ├── database/
│   ├── events/
│   ├── httpapi/
│   │   ├── admin/
│   │   ├── iceberg/
│   │   ├── rest/
│   │   ├── s3/
│   │   ├── tus/
│   │   └── vector/
│   ├── observability/
│   ├── queue/
│   ├── storage/
│   │   ├── backend/
│   │   └── service/
│   └── tenant/
├── migrations/
│   ├── tenant/
│   ├── multitenant/
│   └── vector_store/
├── compat/
│   ├── openapi/
│   └── manifests/
├── acceptance/
├── deploy/
└── docs/
```

### 5.3 运行程序

- `storage-api`：主 API；多租户模式下可同时监听 Admin 端口。
- `storage-worker`：独立消费后台队列。
- 开发和单租户模式可以配置 API 内嵌 worker，但生产环境优先独立部署。

## 6. 分阶段实施计划

预计时间是最初对 4 人核心团队的估算；“已实现”只表示当前本地候选覆盖了该阶段的主要代码和门禁，不表示满足第 12 节的原生/生产等价标准。

| 阶段 | 当前状态 | 已完成 | 未关闭项 | 原预计 |
|---|---|---|---|---:|
| P0 契约冻结 | 部分 | 固定源码 commit、运行镜像 digest/版本、acceptance 黑盒基线 | 主/Admin OpenAPI 与 routes/config/errors/migrations 完整 manifest 未归档；1.73.0 对应源码未知 | 1–2 周 |
| P1 工程基础 | 大部 | Go module/toolchain、目录、配置、日志、request-id、优雅退出、health/status/version、两个可动态控制 metrics family、Docker | 仓库 CI、不可变 Git revision、完整配置差分 | 1–2 周 |
| P2 数据库与 RLS | 大部但设计有界 | PostgreSQL pool、事务 scope、RLS helper、Go-owned v11 Bootstrap、ownership/ACL/invariant、generation fence | 未逐条重放 88 个上游 migration；全 schema diff/原生原地升级不支持 | 3–4 周 |
| P3 后端与对象领域 | 大部 | S3/File、key/version、Range/ETag/condition/multipart、补偿路径 | 12 组合与全部双向数据布局未完成 | 3–4 周 |
| P4 REST 核心 | 大部 | 当前 applicable full acceptance 通过 | 全错误/path/config 差分矩阵未穷举 | 3–4 周 |
| P5 TUS | 部分 | create/creation-with-upload/PATCH/HEAD/DELETE/signed、共享 staging/recovery | defer-length、可选 S3 locker、跨 Pod 全局配额和目标 retention soak | 2–3 周 |
| P6 S3 协议 | 大部 | 18 commands、XML、SigV4/presign/POST、multipart/copy、aws-chunked/trailer | proxy/region/checksum/tuning/provider 全组合 | 4–6 周 |
| P7 Worker 与运维 | 部分 | pg-boss producer/consumer、DLQ/retry/archive/maintenance、webhook/Render/CDN、基础 metrics | OTEL/完整 metrics/pprof/rate limit/dependency health；external queue crash window | 3–4 周 |
| P8 多租户与 Admin | 大部 | tenant/credential/JWKS、capability、metrics、generation-safe migration、full_fleet fairness、双 tenant Docker 验证 | reset attempt epoch/完整语义、JWK generator 状态、真实多副本 fleet soak | 4–6 周 |
| P9 Vector 与 Iceberg | 大部（本地） | pgvector binding/HNSW、S3 Vectors coordination、Iceberg external Catalog/reservation/copy/tagging、Apache/Polaris | 真实 AWS S3 Vectors、Glue/S3 Tables/IAM/容量/故障恢复、OrioleDB bridge | 4–6 周 |
| P10 生产切换 | 未完成 | 本地 normal/race/static、Docker、acceptance、两轮开发机 benchmark、迁移/clone-negative rehearsal | 不可变 artifact、完整矩阵、fuzz/容量、72h soak、目标环境 shadow/canary/恢复演练 | 3–4 周 |

### 6.1 阶段依赖

- P2 是所有写接口的前置条件；RLS scope 未完成前不得实现生产写路径。
- P3 与 P2 后半段可以并行，但 P4 依赖两者。
- P5 和 P6 可以在 P4 的公共对象服务稳定后并行。
- P7 可以先实现 queue producer，并暂时保留 TypeScript worker。
- P8 和 P9 可以在 Core Profile 稳定后并行。

### 6.2 上游差分跟踪

开发期间不直接追逐上游 HEAD。建议：

1. 首个版本只对固定 commit 负责。
2. 每两周生成一次固定基线与上游最新版本之间的差异报告。
3. 将新增 API、migration、配置、错误码和 acceptance case 放入 backlog。
4. 只在当前里程碑稳定后升级兼容基线。

## 7. 关键实现约束

### 7.1 PostgreSQL RLS 是授权边界

Go 版不能把授权改成仅由应用层判断。每个数据库事务必须设置与上游一致的作用域：

- PostgreSQL role。
- `request.jwt.claim.role`。
- `request.jwt`。
- `request.jwt.claim.sub`。
- `request.jwt.claims`。
- `request.headers`。
- `request.method`。
- `request.path`。
- `storage.operation`。
- `storage.allow_delete_query`。

参考实现：`../storage/src/internal/database/pg-connection.ts:660-687`。

当前实现已从 HTTP request context 注入上述 scope，并按原生 operation 表覆盖常用 REST/S3/TUS/Vector/Iceberg route；RLS PostgreSQL 集成验证了 object list/get/upload 与 operation helper。连接池仍必须保留专门测试，证明请求结束、事务回滚和嵌套 superuser 操作后不会泄漏 role、claims、headers 或 operation。

### 7.2 当前 Bootstrap 与上游 migration 的边界

最初计划要求原样重放上游 SQL migration；当前实现没有满足这一设计目标。`storage-migrate` 执行 Go-owned compatibility Bootstrap，当前完成 marker 为 `go-storage-bootstrap-v11`。v11 包含 Vector physical database binding/deletion intent、tenant migration target generation trigger、ACL 与 pg-boss shape 加固，因此不能与 v10 共用 marker或运行时。Bootstrap 创建/修复本运行时需要的 tenant/control-plane、native RLS helpers/request scope、Iceberg coordination、native Vector metadata/binding/deletion intent、multipart、TUS retention、database identity、migration audit 和 `pgboss_v10` schema；数据库 lifecycle advisory lock 串行化完整过程。

source fingerprint 在 read-only repeatable-read snapshot 中产生并在 DDL 事务起点复核。相邻 v10→v11 source 必须存在合法 completed v10 predecessor audit，不能只伪造 marker 字符串；owner 之外的 relation、routine 或 column ACL 都会撤销 ownership proof。pg-boss bootstrap 在执行事务取得专用 advisory lock 后再次验证 core 与动态 partition 的 bound、constraint、全部 7 个 index（含 predicate/include）及 trigger shape，并拒绝额外非内部 trigger。runtime 在 `DB_BOOTSTRAP_ON_STARTUP=false` 时校验 marker、audit、database/queue identity、角色/owner/ACL、核心 object/function/index/constraint/trigger 和 Vector binding；缺失、旧版本、非 `COMPLETED` 或 look-alike marker 都 fail closed。

当前真实 PostgreSQL 正向证据是：先冻结 v10 writer、生成并校验 dump、固定 inspect fingerprint，再完成 exact audited v10→v11；详细 marker、audit、queue/ACL/partition/generation invariant 见 [review](./REVIEW_2026-09-07.md)。首次 Vector adoption 的 fail-closed 测试还证明，Go migration marker 不能充当外部 pgvector 资源已正确绑定的证据，必须独立验证物理 identity 与 index shape。native/unknown ledger 即使提供 fingerprint、backup reference 与 acknowledgement 仍拒绝写入。

这意味着：

- 新建或专用 PostgreSQL 数据库是默认受支持路径；
- 当前 binary 唯一直接支持的 Go-owned 非空自动 edge 是 exact audited v10→v11，且必须提供精确指纹、恢复点、no-binary-rollback acknowledgement、schema/data diff 和恢复演练；v9 必须先使用 v10 过渡镜像，v7/v8 也需逐代过渡，或迁入 fresh v11 目标；
- native/unknown 数据库永远只能 inspect/export；不能把 migration Job 写模式直接指向任何原生 Storage 数据库，目标必须是新建 Go-owned 库；
- Job 前必须阻断新流量并停止、排空所有 v10 API、worker 和 Admin migration writer；数据库 generation trigger 只是拒绝晚到状态写的最后防线，不能据此允许 v10/v11 混跑；
- schema 升级后不得假设旧镜像可直接启动。旧 v10 镜像只允许连接 verified dump 恢复出的隔离 clone 做拒绝启动负测，绝不连接已升级主库；生产恢复使用前向修复或已审批的 PITR/恢复目标；
- `RepairBootstrap` 只能由隔离的 migration/repair Job 执行，修复开始前会撤销旧完成 marker，失败时 runtime 不得继续就绪；
- 同一 tenant/database 不允许 Go/TypeScript 或旧新 Go writer 混跑，migration owner 必须唯一。

若产品要求“直接复用全部上游 migration 历史”，仍需另做兼容 runner 和 snapshot upgrade matrix；现有 Bootstrap 不能被描述成已经满足该目标。

### 7.3 标准上传必须使用补偿事务

标准上传流程必须保持：

1. 使用调用者角色执行可回滚的 insert/upsert，验证 RLS。
2. 生成新的 object version。
3. 以流式方式上传物理对象。
4. 使用 superuser 锁定逻辑对象。
5. 原子更新 metadata 和 version。
6. 入队删除旧 version。
7. 发送 lifecycle webhook。
8. 任一完成阶段失败时，入队清理新物理 version。

参考实现：`../storage/src/storage/uploader.ts:72-297`。

需要重点覆盖以下故障：

- S3 上传成功但 DB 更新失败。
- DB 锁超时。
- 客户端中途断开。
- 同一 key 并发 upsert。
- 请求声明大小与实际大小不一致。
- cleanup worker 被杀死后重试。

### 7.4 S3-compatible API

需要区分：

- 物理 S3 backend：Go 服务访问 AWS S3、MinIO 等后端。
- 对外 S3 protocol：Go 服务模拟上游支持的 S3 API 子集。

对外协议包括上游 `../storage/src/http/routes/s3/router.ts:36-60` 注册的 18 个命令，重点难点是：

- Authorization Header SigV4。
- Query presign。
- Presigned POST policy。
- Session token 到 JWT/RLS 上下文的转换。
- Canonical URI、query、header 和代理前缀。
- `aws-chunked` 连续签名链。
- Trailer signature 校验。
- Multipart create/upload/list/complete/abort/copy。
- S3 XML 请求和响应。

路由必须基于原始 escaped path 设计，不能默认依赖会清理双斜杠或自动反解 `%2F` 的 router。

### 7.5 TUS 多副本一致性

当前 TUS 已把 upload/chunk 状态放入 PostgreSQL、把 staging blob 放入共享 backend，并支持 offset conflict、signed TUS、expiry/termination recovery、Pod 重启续传和 completion saga。仍有三项必须作为显式边界：

- 不支持 `creation-defer-length`，服务要求 `Upload-Length`，因此不得在 `Tus-Extension` 中宣告该扩展；
- `TUS_MAX_CONCURRENT_UPLOADS` 是同一进程内、所有 tenant 共享的 semaphore，不是跨 Pod 的集群总配额；
- S3 backend 会先写共享 staging chunk，再读取并写入最终版本，接近两倍对象流量并需要额外临时容量；容量规划必须覆盖该放大。

生产多副本测试必须覆盖同一 upload 的跨 Pod PATCH、完成/终止竞争、worker/API 被杀、staging cleanup 重试与到期回收，不能只以单 Pod acceptance 代替。

### 7.6 Queue 兼容

上游使用 Supabase fork 的 pg-boss，schema 为 `pgboss_v10`。完整重写应保持：

- 现有 queue 名称。
- `$version`、tenant、host、request-id 等 payload 字段。
- retry、backoff、expiry、retention 和 DLQ。
- singleton/exactly-once 约束。
- 事务内 enqueue。
- queue disabled 时的同步执行。
- enqueue 失败时的同步 fallback。

当前 producer/consumer、DLQ/retry、exactly-once archive 与 bounded maintenance 已实现，并做过原生 pg-boss producer/consumer 互通。tenant migration/reset payload 只接受 `$version=v1`、当前 generation、正确 queue 和 tenant identity；旧 generation 或 malformed singleton blocker 会成为显式冲突，不会当作成功调度。`full_fleet` 的 eager all-page enqueue 与周期公平 rescan 已实现。后续增加或切换 queue 时仍须保持一次只有一个正式 consumer，并录制/重放真实 payload。

上游 worker 清单见 `../storage/src/storage/events/workers.ts:15-28`。

当前推荐 `DATABASE_URL` 与 `PG_QUEUE_CONNECTION_URL` 使用字节级相同的 URL，使 metadata/outbox 在同一事务提交。独立 queue DB 是兼容配置但没有跨库事务：metadata commit 与 enqueue 之间的进程 crash 可能丢 lifecycle 通知或留下 orphan blob，目前也没有 queue-specific source fingerprint、统一恢复点和 no-rollback policy；它需要双时间线备份、补偿扫描与缺口监控，不能作为默认生产 profile。Iceberg reconcile 等单个 job 的业务错误必须只让该 job retry/DLQ，不能令整个 worker 退出；故障隔离证据见 [review](./REVIEW_2026-09-07.md)。

## 8. 测试与验收体系

### 8.1 主兼容测试

直接复用 `../storage/acceptance`，它明确只通过公开 HTTP、S3、TUS 和 Admin 接口运行，适合验证不同语言实现。

测试档位：

- `smoke`：快速健康检查和基本 REST/S3 生命周期。
- `core`：更完整的 REST、TUS、S3 和 multipart。
- `wire`：原始 SigV4、`aws-chunked` 和 trailer negative case。
- `full`：目标环境允许的全部 capability-gated 测试。

### 8.2 差分测试

同一组测试分别请求 TypeScript 和 Go 服务，比较：

- HTTP 状态码。
- 响应 Header。
- JSON、XML 和文本 body。
- 对象内容与校验和。
- PostgreSQL metadata 和副作用。
- webhook payload。
- queue job payload。

UUID、时间戳、签名 token 等非确定字段应通过字段级规则归一化，不能简单忽略整个响应。

### 8.3 Schema Gate

需要验证：

- 从空数据库升级。
- 从每个重要历史 migration snapshot 升级。
- 表、列、约束、索引和 sequence。
- SQL 函数签名、volatility、security mode 和 search path。
- trigger、grant 和 RLS。
- migration ID/name/hash。
- 重复执行不改变最终 schema。
- freeze、reset 和 progressive migration。

### 8.4 RLS Gate

至少覆盖：

- anon、authenticated、service_role。
- 旧式和新式 JWT GUC。
- 自定义用户 policy。
- MIME、文件大小和 user metadata policy。
- 每个 `storage.operation` 值。
- 嵌套 superuser savepoint。
- pool connection scope 泄漏。

### 8.5 后端 Gate

测试组合：

- S3/AWS-compatible storage。
- MinIO。
- File backend。
- TypeScript 写、Go 读。
- Go 写、TypeScript 读。
- 两种 version separator。
- Range、304、416、ETag 和 conditional request。
- metadata、xattr、copy 和批量删除。

### 8.6 Go 专项测试

- 在独立 fresh PostgreSQL 上执行 `go test -p=1 -count=1 ./...`。
- 重新创建 fresh PostgreSQL 后执行 `go test -race -p=1 -count=1 ./...`。
- Path、Range、cursor、JWT、SigV4 和 XML fuzz。
- 大文件 streaming/backpressure 测试。
- Goroutine、连接、文件描述符和请求 body 泄漏测试。
- Context cancellation 和 graceful shutdown 测试。

当前 v11 normal/race、vet/module/gofmt、shell/Compose 静态门禁均已通过；这关闭了本地回归门禁，不关闭 fuzz、容量和目标环境门禁。精确命令和包级结果见 [review](./REVIEW_2026-09-07.md)。

### 8.7 最终验收矩阵

沿用上游 CI 的 12 组合：

```text
Storage backend: S3 | File
Database:        PostgreSQL | OrioleDB | Multigres
Tenancy:         Single tenant | Multitenant
```

此外启用 Admin、CDN、Render、RLS、Vector 和 Iceberg capability gates。

当前 v11 已完成选定 PostgreSQL + S3/MinIO single-tenant full profile、独立 MultiTenant/Admin，以及 Apache/Polaris capability gate；S3/File × PostgreSQL/OrioleDB/Multigres × single/multitenant 的 12 组合尚未完成。真实 AWS S3 Vectors、Glue/S3 Tables 和目标 Catalog/IAM 不得由本地 fixture 替代。

### 8.8 性能与稳定性目标

建议首个生产版本采用以下门槛：

- 同资源限制下吞吐不低于 TypeScript 基线。
- p95 延迟不超过 TypeScript 基线的 1.1 倍。
- 常态内存占用不高于 TypeScript 基线。
- 大文件上传过程内存保持有界，不随文件大小线性增长。
- 无数据错误、scope 泄漏和 goroutine 泄漏。
- 完成至少 72 小时持续读写 soak。

当前只有同宿主机、单客户端 harness 的两轮 v11/原生吞吐样本；它没有证明同资源限制、内存、错误率、饱和点或 72 小时稳定性，所以上述生产门槛仍全部保持未关闭。原始结果见 [review](./REVIEW_2026-09-07.md)。

## 9. 上线与回滚方案

只有在预演证明源数据库 schema、物理 key 前缀、version separator 和对象 metadata 与当前 Go profile 兼容时，才可不批量搬迁。由于当前使用 Go-owned Bootstrap 而非完整上游 migration replay，任意原生数据库不能直接套用这一前提。

对 Go-owned v10→v11 的顺序是硬门禁：先阻断新流量，停止并排空所有 v10 API、worker、Admin migration writer 和 active migration job；再建立并验证恢复点、执行 inspect 并固定 fingerprint；之后运行唯一 migration Job，验证 v11 marker/audit/generation trigger/ACL/pg-boss/Vector binding，最后才启动 v11 API/worker。禁止让 v10 runtime 与 v11 schema 并行。首次 pgvector adoption 还必须独立验证 physical identity 与 existing index shape，不能只看 metadata migration marker。

### 9.1 Shadow 阶段

- 仅镜像 `/status`、GET、HEAD、list 等安全读请求。
- 比较响应和底层对象，但不把 Go 响应返回给用户。
- 不镜像 signed URL 生成以外的有副作用请求。

### 9.2 Canary 阶段

- 按 tenant/project 路由少量真实流量到 Go。
- tenant 是最小切流和回滚单元。
- 同一 tenant/database 只能由 TypeScript 或一个 Go generation 处理写请求；若 schema generation 已升级，旧实现不得保留后台 worker/Admin writer。
- 禁止双写，因为会产生重复对象 version、webhook 和 queue job。

### 9.3 Worker 切换

1. 只在隔离的 pre-v11 clone/queue 中验证 Go producer 与 TypeScript consumer 的兼容性；该实验不能连接已升级主库。
2. 生产切换前阻断新流量，停止并排空全部 TypeScript API/worker/Admin/migration writer，记录 active job 与旧 generation 请求均为 0。
3. 建立并验证恢复点，执行 inspect、唯一 migration Job 和全部 v11 schema/provider gate。
4. 验证完成后按受控 queue cohort 启动 Go consumer；任何 TypeScript worker 都不得重新连接 v11 主库。
5. 对象清理、webhook、Iceberg、Vector migration 等高风险队列分别观察，且 migration owner 始终保持唯一。

### 9.4 回滚

- 只有未升级 schema、或已经在隔离 clone 上证明目标旧 runtime 与该精确 schema/数据兼容时，才可把 tenant 路由切回旧实现并恢复相应 consumer。
- v11 升级后默认不允许启动 v10 或 TypeScript 旧 runtime；旧镜像的兼容性负测只能连接 verified dump 恢复出的隔离 clone，不能连接主库。
- v11 生产故障优先前向修复；需要退回数据状态时使用已审批的 PITR/恢复目标，并重新验证 metadata、object key、queue 和 external provider 状态。
- 是否需要逆向数据迁移取决于该 tenant 的 schema/key/queue/external resource 差分和实际写入；切流前必须为每个 profile给出回滚证据，不能依据抽象兼容目标省略。

## 10. 人员与工期

### 10.1 推荐团队

| 角色 | 主要职责 |
|---|---|
| 技术负责人/兼容契约 | 架构、基线、REST、差分测试和最终验收 |
| 数据库工程师 | PostgreSQL、RLS、migration、多租户和 schema compatibility |
| 存储协议工程师 | S3/File backend、S3 protocol、SigV4、multipart 和 TUS |
| 平台工程师 | Worker、queue、observability、Admin、部署和灰度 |
| QA/SRE（兼职或全职） | Acceptance matrix、故障注入、性能、soak 和回滚演练 |

### 10.2 工期估算

- Core Profile：4 人团队约 4–5 个月。
- Full Profile：4 人团队约 6–9 个月。
- 单人完整实现：建议按至少 12–18 个月评估。

工期最大的不确定项是 S3 wire compatibility、pg-boss exactly-once、多租户 migration 和 Vector/Iceberg，而不是普通 REST 路由。

## 11. 第一迭代任务

本节保留最初 10 个工作日计划并按当前工作区标记实际状态。`[x]` 只代表本地工作区已完成；`[ ]` 代表仍未完成或原设计目标已被有意替代。

### 11.1 仓库与工程

- [x] 初始化 Go module；仓库 Git **未初始化**，不可变 revision 仍缺。
- [x] 锁定项目 Go toolchain。
- [x] 建立 API/worker/migrate 与 internal 分层目录。
- [ ] format、vet、race 本地门禁已通过，但仓库基础 CI 尚未建立。
- [x] 添加 Dockerfile 和本地 Compose service。

### 11.2 基线资产

- [ ] 源码 commit 与运行镜像 digest 已写入本文/review，但尚无独立 baseline lock artifact。
- [ ] 导出主 API OpenAPI。
- [ ] 导出 Admin API OpenAPI。
- [ ] 生成 routes manifest。
- [ ] 生成 config/default/alias manifest。
- [ ] 生成 error contract manifest。
- [ ] 生成 `storage.operation` manifest。
- [ ] 生成 migration ID/name/hash manifest。
- [ ] 未原样引入 88 个 SQL migration；当前选择 Go-owned v11 Bootstrap，因此这是已知设计差异，不得标记完成。

### 11.3 验收接入

- [x] 上游 acceptance runner 可通过 URL 指向 Go 服务。
- [ ] 已保存当前运行镜像 `core` 和多项历史基线，但固定源码/运行镜像的 `smoke/core/wire/full` 完整同版本 golden 仍缺。
- [ ] 已有 acceptance、wire 与协议脚本，但完整自动 TypeScript/Go 差分框架仍未形成。
- [x] `/status`、`/version` 和 health 用例已跑通。

### 11.4 技术 Spike

- [x] PostgreSQL transaction scope 与 RLS GUC Spike，且已有集成测试。
- [x] 原始 URL、双斜杠、escaped slash 和 wildcard router Spike；剩余组合进入长期差分 backlog。
- [ ] TUS PostgreSQL/shared staging 已实现，可选 S3 locker 和跨 Pod 全局额度仍缺。
- [x] SigV4、presigned POST 和 `aws-chunked` streaming Spike。
- [x] pg-boss producer/consumer 互通 Spike；external queue 一致性仍是明确限制。

### 11.5 第一迭代退出条件

- **已满足**：Go 服务构建、启动、优雅退出，以及 health/status/version。
- **部分满足**：acceptance 与运行镜像 baseline 可复跑，但 OpenAPI/contract manifests 未固定为完整 artifact。
- **有意偏离**：实现的是 Go-owned Bootstrap，不是原样上游 SQL migration runner。
- **未满足**：TUS locker/跨 Pod 配额、external queue 和完整差分仍有架构/运营边界，因此第一迭代原退出条件不能整体标记完成。

## 12. 完成标准

只有下表全部为“完成”，才能宣布“与原生 Storage 功能一致”。当前结论仍是**未完成严格原生等价，也未完成生产容量证明**。

| 完成条件 | 当前状态 | 主要缺口 |
|---|---|---|
| 固定基线的所有适用 acceptance | 部分 | Go v11 full 通过；源码 checkout 与运行镜像不同版本，未形成同版本全 profile golden |
| 12 组合验收矩阵 | 未完成 | OrioleDB/Multigres 与多 backend/tenancy 组合 |
| 主/Admin OpenAPI | 未完成 | 未归档完整 schema diff |
| 环境变量、默认值、feature gate | 部分 | 只覆盖当前使用与重点差分项 |
| REST/S3/TUS/Vector/Iceberg 错误契约 | 部分 | 全 path/error/provider matrix 未穷举 |
| 所有 SQL migration 和 schema diff | 未完成 | 当前是 Go-owned Bootstrap，native 原地 migration 不支持 |
| 自定义 RLS policy | 部分 | 代表性 PostgreSQL fixture 通过，非全部既有 tenant policy |
| TypeScript/Go 双向数据操作 | 部分 | 核心对象/queue 有验证，完整 schema/object/provider matrix 未完成 |
| Queue/webhook/worker 录制重放 | 部分 | 重点 job 已互通；external queue crash window 与全 job matrix仍缺 |
| 写路径故障注入 | 部分 | 多项 saga/竞态已覆盖；TUS 多 Pod、真实 provider 长故障仍缺 |
| v11 fresh DB normal/race/static | 完成（本地） | 仍需绑定不可变发布 revision 重跑并归档 |
| 性能门槛和 72 小时 soak | 未完成 | 只有开发机两轮吞吐样本 |
| Canary、全量切换和恢复演练 | 未完成 | 只有本地 v10→v11 与 clone-negative；无目标环境切换/恢复 |
| 兼容例外 ADR/批准 | 部分 | 本文记录边界，但未形成全部 ADR 与风险批准 |
