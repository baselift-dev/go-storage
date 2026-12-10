# Go Storage 生产交付与发布门禁

本文档配套 `deploy/production/` 中的 Kubernetes 模板。模板是生产评审起点，不是已经填入真实依赖、密钥和容量结论的即用清单。当前 schema generation 为 `go-storage-bootstrap-v11`；v11 除了为 dedicated pgvector DeleteIndex 增加持久 deletion intent 与恢复链路，还加入 metadata→physical database 的持久绑定、每个 physical transaction 的路由 fence，以及 tenant migration generation/ACL/queue fail-closed gate。当前交付不声明所有 Supabase Storage 功能或生产容量已经等价，上线范围必须以本次发布实际完成的契约、故障和容量验证为准。2026-09-07 的代码、Docker、原生差分与已知缺口见 [`REVIEW_2026-09-07.md`](./REVIEW_2026-09-07.md)。

## 当前 v11 发布判断

| 领域 | 完整度 | 对生产发布的含义 |
|---|---|---|
| REST / S3 / TUS | 大部 | 当前 generation full acceptance、全仓 normal/race 与 Docker 三协议门禁已通过；TUS defer-length/S3 locker、部分 S3 配置与目标环境容量仍是例外 |
| Admin / MultiTenant / Queue | 大部 | capability、shared-registry metrics 动态 gate、副本同步、tenant migration 与 queue maintenance 已接通；same-generation reset 仍有 ABA 窗口，external queue 缺独立迁移证明，Admin pprof/reset/JWK status 和 fleet soak 仍需接受或补齐 |
| Vector | 大部 | dedicated pgvector、native metadata、持久 physical DB binding/逐事务 fence、S3 adapter/sharding 已实现；v11 以 durable saga 恢复 DeleteIndex 中断，真实 AWS、OrioleDB bridge 和生产 ANN 容量未验证 |
| Iceberg | 大部 | external Catalog、协调、copy/multipart/tagging/ETag 竞态加固已通过 Apache/Polaris 严格 Docker gate；真实 Glue/S3 Tables 和生产 Catalog/IAM/DR 未验证 |
| Observability | 部分 | 当前只有可动态控制的两个 HTTP family 和基础 health；原生完整 metrics、OTEL/tracing、Logflare、pprof、rate limiter 与 dependency health 未实现 |
| Migrations | 部分 | fresh v11 和 exact audited v10→v11 可进入受保护流程；Job 前必须停写并 drain 全部 v10 API/worker/Admin/migration writer，禁止跨代混跑；external queue 尚无同等级升级证明，native/unknown 禁止原地写，down migration/二进制 rollback 不等价 |

当前 generation 的工作区/本地镜像序列门禁见下表；历史 v5/v6/v9/v10 证据仍单独保留，不与当前结果混算。当前 Go 源码内容哈希为 `f586f03cb622f2f795498cb21694a1ab239d3000671bc897025c48bdd525170c`（按排序后的 `cmd/`、`internal/` Go 文件逐文件 SHA-256 再汇总），它是未初始化 Git 工作区的内容证据，不是 Git revision。对应本地 API image ID 为 `sha256:cde78e734384df434a11ec87a93ff7e8fa1d0e6df45f2215df33181f7fcd9950`，worker image ID 为 `sha256:88b491d709b45fb007b15bd1196e5064c6acd838d8ff04729dfe0b7d28085156`；二者也不是 registry RepoDigest。固定原生源码 checkout `429d6e7969c0c4e33eaf4df737cc484ef68287cd`（`v1.60.29-1-g429d6e79`）与运行镜像自报 1.73.0 是两套不同基线，任何发布记录都必须标明使用哪一套。由于工作目录尚未初始化 Git、生产镜像仍是 digest 占位、SBOM/签名和目标环境验证尚无，本轮通过不等于可直接生产发布。

| 当前 generation 门禁 | 本轮证据 |
|---|---|
| Go normal/race/static | 当前源码在分别重建的 fresh PostgreSQL 上执行 `go test -p=1 -count=1 ./...` 与 `go test -race -p=1 -count=1 ./...`，全仓所有 package PASS；`go vet ./...`、`go mod verify`、gofmt、shell syntax 与 Compose config PASS |
| Acceptance / Docker | 当前 v11 Go `full` 46 pass / 6 profile/backend skip / 0 fail（10 files pass / 2 skip；Vitest 12.68s，tests 9.84s，命令 wall 13.78s）；原生运行镜像 1.73.0 `core` 38/14/0（6 files pass / 6 skip，14.42s）；当前本地镜像 Docker REST/S3/TUS PASS |
| Iceberg | cleanup fail-closed 改造后的 probe image `sha256:1ca9525e786a581638cd30104120da4a88436646ac4b4e2483cf31dec02d79a7` 已完整通过 Apache Iceberg REST fixture 1.10.1 与 `apache/polaris:1.7.0` OAuth/warehouse/MinIO 扩展 gate，两个结果的 Go API logical table/namespace/catalog DELETE 检查均为 ok；Polaris wrapper 的外层 management catalog DELETE 也严格返回 200/204，主 API queue+独立 worker 的 async hard delete PASS |
| MultiTenant / Admin | 对象与同名 Vector bucket/index/key 隔离 PASS；Admin acceptance 2/2（Vitest 2.09s，tests 1.65s）、shared-registry metrics disable/re-enable 动态 gate、Vector lifecycle 1/1（706ms）PASS |
| Migration | 在停写/停 worker 后建立并校验 v10 backup，inspect-only 固定 source fingerprint，再执行 exact audited v10→v11；首次因 5 个空 Vector quota bucket 对应的 10 个逻辑 index 没有 physical table 而 fail closed，确认并精确清理测试残留后以新状态重试 PASS。旧 v10 image 只在隔离 clone 上启动，exit 1 且 v11 marker 保持不变；这证明不能直接 binary rollback，不是生产 rollback 成功证据 |
| 扫描 / 清理 | 上述 API/worker 本地 image 的 Alpine 与三个 Go binaries High/Critical=0；filesystem Go vulnerability=0、secret=0、configuration misconfiguration=0；Iceberg probe 以 pinned Node digest + 79-package lock + `npm ci` 构建，cleanup 改造后的本地 image ID 为 `sha256:1ca9525e786a581638cd30104120da4a88436646ac4b4e2483cf31dec02d79a7`。acceptance 当前前缀的 PostgreSQL/MinIO 残留为 0、未新增 queue jobs；这些是本轮即时检查，不声称已有 registry/SBOM/日志归档 |

当前 v11 性能已随最终本地镜像重跑，结果为两轮平均：

| 负载 | PUT Go / 原生 ops/s | GET Go / 原生 ops/s |
|---|---:|---:|
| 4 KiB，c=1 | 69.36 / 45.02 | 110.56 / 79.19 |
| 4 KiB，c=16 | 404.68 / 102.03 | 615.99 / 277.30 |
| 1 MiB，c=1 | 33.72 / 23.72 | 85.90 / 56.76 |
| 1 MiB，c=8 | 149.36 / 66.27 | 390.30 / 119.12 |

这是同一开发机、非资源隔离、按顺序执行的短时样本，不是并发生产容量测试。尤其原生 4 KiB c=16 PUT 的两轮结果从 44.12 波动到 159.93 ops/s，说明均值对宿主机状态/预热/共享依赖敏感；结果不能用于承诺容量、SLO、生产 sizing 或所有原生版本的相对性能。

## 1. 不可破坏的发布约束

1. 所有镜像必须使用不可变 digest。模板中的全零 digest 只是语法合法的占位符，禁止直接上线，也禁止改成 `latest` 或仅使用 tag。
2. `storage-migrate` 必须使用与本次 API/worker 完全相同的镜像 digest。应用 migration Job **之前**必须冻结数据面和 Admin 写入，停止并 drain 所有 v10 API、worker、Admin tenant migration/fleet/reset 以及任何旧 migration writer；数据库 generation fence 是最后一道拒绝保护，不是允许 v10/v11 跨代混跑的依据。Job 成功且 schema/preflight gate 通过后，才能启动不接用户流量的 v11 candidate；所有已启用的外部 capability gate 通过后，才允许放量或扩容。
3. API 和 worker 的 `DB_BOOTSTRAP_ON_STARTUP` 必须保持 `false`。单租户主库以及 control/queue schema 只允许独立 migration Job 执行 schema 变更；旧 Job 也必须在新一代 Job 前确认结束，不能与新 Job 并发。若明确启用多租户自动 migration，on-request 请求路径，以及由 `progressive`/`full_fleet`、reset 或 sync-catalog 调度的 tenant worker，是受 generation/source policy 约束的 tenant schema writer；不得把这一例外扩展到 control/queue schema 或其他 runtime DDL。
4. API 不运行内嵌 worker：`PG_QUEUE_WORKERS_ENABLE=false`。队列只由独立 worker Deployment 消费。
5. 推荐且唯一具备 metadata 与 pg-boss 事务强一致性的 profile，是不设置 `PG_QUEUE_CONNECTION_URL`，或让它与 `DATABASE_URL` 去除首尾空白后完全相同，从而复用 metadata pool。模板 Secret 以显式相同 URL 表达这一 profile。
6. 模板只支持生产 S3 backend。若使用 file backend，必须另行设计 RWX/PV、备份、扩缩容和故障恢复，不能直接套用本模板。
7. 单租户 `PROJECT_REF` 是物理 object key 的首段，模板使用原生默认 `storage-single-tenant`。切换原生实例时必须与现有值完全一致；从旧 Go 预览版的 `default/` 升级必须先迁移 key 或保留旧值，不能把它当作普通显示名称修改。
8. `AUTH_URL_SIGNING_JWK_TYPE` 只能取 `HS512` 或 `ES256`，并必须在 API 和 worker 环境保持一致。修改它不会替换已有 active key；从 HS512 切换到 ES256 必须安排显式 roll，并接受此前 signed URL 立即失效。
9. `storage-migrate` 运行的是 Go-owned `go-storage-bootstrap-v11` 兼容 schema，不是完整重放上游 migration 历史。native/unknown schema 只允许 inspect/export，即使给出精确 fingerprint 和备份参数也禁止原地 Bootstrap；当前 migration Job 的写目标必须是 fresh Go-owned v11 数据库或精确已审计的 v10。v10→v11 必须固定单快照 source fingerprint、提供已验证恢复点并确认旧镜像不是可假定的 rollback 路径；v9 必须先使用 v10 过渡镜像，v7/v8 也需逐代过渡，或迁入 fresh v11 目标。`COMPLETED` marker 只证明数据库 migration invariant，不证明 dedicated pgvector/S3 Vector、Catalog 或其他外部 provider gate 已成功；发布必须同时要求 Job exit 0 和已启用 provider 的 readiness/coordination 验证。
10. Iceberg、Vector、render 和多租户 Admin 默认保持关闭。只有对应依赖、权限、容量、故障恢复和安全评审都形成环境级证据后，才能逐项开启。
11. 最终镜像和 Pod securityContext 必须保持数字身份 `100:101`；不要退回不确定的名字解析，也不要通过覆盖 `runAsUser` 让进程以 root 或任意 UID 启动。
12. migration 使用独立 `go-storage-migrate-secrets`：包含 migration owner 的 metadata/queue URL，可按 capability 提供 dedicated `VECTOR_DATABASE_URL`，多租户 legacy control-plane 转换还需要与 runtime 相同的 `AUTH_ENCRYPTION_KEY`。即使启用这些字段，也禁止让 migration Pod 继承 runtime JWT、Admin key、S3 protocol/object-store、AWS、webhook 或 Catalog token。
13. 单租户 JWT 算法由 `AUTH_JWT_ALGORITHM` 控制，模板显式固定 `HS256`；`AUTH_URL_SIGNING_JWK_TYPE` 只控制新建/轮换的多租户 URL-signing JWK。两者不能互相替代，变更前必须验证现有 token/JWK 兼容性。
14. 多租户自动 migration 只支持空库、已完成 v11 no-op 和 exact audited v10→v11；升级要求发布级 recovery reference、source fingerprint 与 no-binary-rollback acknowledgement。v9 不得绕过 v10 transition，v7/v8 也不得直接跨级到 v11；native、unknown、未证明 ownership 或其他版本必须停止 fleet/on-request 写入并走逐代过渡镜像或 fresh-target 迁移评审。当前 reset 与重试复用同一 generation，没有单调 attempt epoch，仍存在 late same-generation job 在 reset 后回写的 ABA 窗口；reset 前必须停发、drain/隔离该 tenant 的旧 job 并复核状态，不能把 generation fence 写成已消除此风险。

## 2. Queue 数据库 profile

### 推荐：同库强一致

不设置 `PG_QUEUE_CONNECTION_URL`，或让它与 `DATABASE_URL` 去除首尾空白后使用完全相同的连接 URL。两种情况都会复用 metadata pool，对象 metadata 变更与 pg-boss outbox 可以在一个 PostgreSQL 事务中提交；数据库 PITR 也覆盖同一时间线中的 metadata 和 queue 状态。

需要特别注意，当前实现先去除 URL 首尾空白，再比较字符串是否相等；`PG_QUEUE_CONNECTION_URL` 为空也会复用 metadata pool。因此即使两个非空 URL 最终指向同一数据库，只要参数顺序、主机名或 query string 不同，也会进入 external queue 的 post-commit 路径。

### 可选：external queue，非强一致

只有在连接隔离收益明确高于一致性成本、并完成专门故障演练后，才允许将 `PG_QUEUE_CONNECTION_URL` 指向独立数据库。该模式没有跨数据库事务或 XA：

- metadata 先提交，再向 queue DB 入队；
- 在线入队失败会返回明确错误，并保留待清理 blob；
- 进程在 metadata commit 与 enqueue 之间崩溃时，可能丢失 lifecycle 通知或留下 orphan blob；
- empty-bucket 删除后的子任务 fan-out 也存在相同 crash window；
- Iceberg tombstone 有恢复扫描，普通对象可通过 orphan 扫描补偿，但 lifecycle 事件当前没有通用 durable relay。

采用 external queue 时，必须分别备份 metadata/control DB 与 queue DB，保留可关联的恢复时间点，增加 orphan、queue backlog、dead-letter 和 lifecycle 缺口监控，并在变更审批中接受上述数据语义。

本轮 exact audited v10→v11 正向演练使用的是推荐的同库 profile。external queue 尚未形成与 metadata DB 同等级的 queue-specific source fingerprint、升级前结构证明、双恢复点协调及失败/回滚演练，因此不能继承同库 profile 的迁移 PASS。若生产使用 external queue，必须先补齐独立 queue inspect/invariant、备份恢复顺序和 crash-window 演练；否则停止升级或先迁回经验证的同库 profile。

## 3. 模板清单与需要替换的内容

| 文件 | 用途 |
| --- | --- |
| `deploy/production/00-configmap.yaml` | 非敏感 runtime 配置；功能开关默认保守关闭 |
| `deploy/production/01-secret.example.yaml` | runtime 与 migration 两个独立的纯占位 Secret；应由 External Secrets、SOPS 或同类系统替代 |
| `deploy/production/10-storage-inspect-job.yaml` | 对非空源做单快照只读检查并输出 source fingerprint；不得改为写模式 |
| `deploy/production/10-storage-migrate-job.yaml` | 每个 release 唯一命名、先行执行的 migration Job |
| `deploy/production/20-api-deployment.yaml` | 3 副本 API，禁止内嵌 worker |
| `deploy/production/21-api-service.yaml` | 仅暴露数据面 5000 |
| `deploy/production/22-admin-service.yaml` | 单独暴露控制面 5001；只允许私有 admin-client namespace 使用 |
| `deploy/production/30-worker-deployment.yaml` | 2 副本独立 queue worker |
| `deploy/production/40-pdb.yaml` | API/worker 自愿中断预算 |
| `deploy/production/50-networkpolicy.yaml` | default-deny、API ingress、runtime egress 与仅 DNS/DB 的 migration egress；公网 443 占位必须在生产前收窄 |

发布前至少替换：

- 三个 workload 中的镜像 digest；
- migration Job 名、所有 `release-id` label；
- ConfigMap 的 release、S3、tenant、Iceberg 参数；
- ConfigMap 的 `STORAGE_PUBLIC_URL`（TUS `Location` 的对外 origin）、数据库连接池与超时；
- 非空 Go-owned 升级必须另外渲染 inspect 与 migration 两个唯一 Job；后者 `env` 块必须覆盖 ConfigMap，填入本次 inspect 的 `DB_MIGRATION_SOURCE_FINGERPRINT`、已验证的 `DB_MIGRATION_BACKUP_REFERENCE`，并把 `DB_MIGRATION_ACKNOWLEDGE_NO_BINARY_ROLLBACK` 设为 `true`；
- Secret 中全部 `REPLACE_`/`replace-` 值；
- Deployment 的 `delivery.go-storage.io/config-revision`；
- NetworkPolicy 的 API/admin client namespace label和 PostgreSQL CIDR；
- requests/limits、replicas、PDB 与 topology 约束，使其符合实测容量和目标集群规模。

仓库不提供 Namespace 对象。目标 namespace 必须提前创建，并把确实需要访问 API 的 ingress/gateway namespace 标记为：

```bash
kubectl label namespace <gateway-namespace> networking.go-storage.io/api-client=true
```

模板中的 `0.0.0.0/0:443` 只是让依赖尚未确定时可以评审连通性的占位，**不得作为生产批准规则**。上线前必须改为受控 egress gateway、CNI FQDN policy 或经审批的 provider CIDR，并分别覆盖 S3、Catalog、webhook/CDN；若启用 imgproxy，还要加入精确的集群内 Service egress。若 DNS Pod 标签不是 `k8s-app=kube-dns`，也必须按目标集群修改。无法收窄 egress 时停止发布。

## 4. Secret 与身份

`01-secret.example.yaml` 只包含无效占位值。不要把渲染后的 Secret 或明文数据库/AWS/JWT 凭证提交到 Git。文件中的两个 Secret 必须保持分离：runtime identity 按最小权限访问业务 schema/queue，migration identity 需要经过预演的 schema/role 管理权限，但不得获得任何数据面或外部服务 credential。

- PostgreSQL URL 至少启用 TLS；生产优先使用 `verify-full` 并挂载受控 CA，而不是长期停留在模板的 `sslmode=require`。
- JWT secret、service role JWT、Admin key、S3 protocol key 和 control-plane encryption key 必须分别生成、轮换和审计。
- 模板 Pod 默认 `automountServiceAccountToken=false`。使用 AWS static/temporary credentials 时，将其从 secret manager 注入；temporary credential 必须同时提供 access key、secret 和 session token。
- 使用 IRSA、GKE Workload Identity 或其他 projected identity 时，需要增加专用 ServiceAccount/annotation/token projection，再保持 Secret 中 AWS 三项为空。该改动必须经过单独 IAM 最小权限评审。
- S3 权限限定到生产 bucket 和所需 object actions；Iceberg SigV4 还需要目标 Catalog/S3 Tables 的最小操作权限。
- migration owner 应只在发布窗口短时可用并审计连接；不要把它配置到 API/worker Secret，也不要让 runtime role 取得 DDL/role-management 权限。

## 5. Migration-first 发布流程

下面的 `rendered/` 表示已经由 GitOps/secret 管理系统替换所有占位值的输出，不应直接使用仓库原始模板。

### 5.1 发布前恢复点与预检

1. 记录当前 API/worker 镜像 digest、ConfigMap/Secret 版本、数据库 migration 版本和 queue backlog。
2. 进入维护窗口，先从入口冻结用户写流量和 Admin 变更，再停止并 drain **全部** v10 API、worker、Admin tenant migration/fleet/reset 与旧 migration Job。确认没有旧连接继续消费 queue 或写 migration 状态；不能让旧 runtime 留在线上等待 v11 Job 完成。
3. 在停写状态为 metadata/queue PostgreSQL 建立可验证的 PITR 恢复点；同库 profile 只需一个一致时间线，external profile 需要协调两个时间线。
4. 确认对象存储已启用适当的 versioning/replication/retention，并记录最近一次 restore drill。
5. Iceberg 启用时，另外确认外部 Catalog metadata 和 warehouse 的备份/恢复责任与恢复顺序。
6. 在预生产环境使用同一 digest、相同 auth mode 和同类型依赖完成 smoke、并发和故障注入。开发机单客户端数据不能替代生产容量结论。
7. 源码树 Trivy 通过不能替代容器扫描；对最终 image digest 扫描 vulnerability/secret/misconfiguration，保存 SBOM，验证签名/provenance，并确认 digest 与审批记录相同。
8. 对任何非空源数据库，先用相同 digest 的独立 Job 设置 `DB_MIGRATION_INSPECT_ONLY=true`，保存其 JSON 输出、源产品版本、单快照 source fingerprint 和 schema snapshot。native/unknown 来源不得执行写模式，必须导出到新的 Go-owned 目标库；已支持的 Go-owned 升级仍须完成 table/column/index/function/trigger/grant/RLS、对象 key 交叉读取和恢复演练，任一差异未批准则停止发布。
9. 对渲染结果运行占位符检查、schema 验证和 server-side diff：

```bash
rg -n 'REPLACE_|replace-with|release-id|sha256:0{64}' rendered/
kubectl apply --dry-run=server -n "$NAMESPACE" -f rendered/
kubectl diff -n "$NAMESPACE" -f rendered/
```

第一条命令必须没有输出。`kubectl diff` 的退出码 1 表示存在差异，不等同于命令失败。

### 5.2 停写和 drain 后应用配置与 migration

下面命令的前置条件是 5.1 的 v10 writer freeze/drain 已有实时证据。禁止采用“旧 v10 Deployment 继续运行 → 先执行 v11 Job → 再滚动替换”的顺序，也禁止把数据库 generation trigger 当作跨代兼容层。

```bash
kubectl apply -n "$NAMESPACE" -f rendered/00-configmap.yaml
# Secret 通常由 ExternalSecret/密钥控制器创建；仅在已安全渲染时应用：
kubectl apply -n "$NAMESPACE" -f rendered/01-secret.yaml
kubectl apply -n "$NAMESPACE" -f rendered/50-networkpolicy.yaml
# 非空源先运行单独的只读 Job。该清单必须使用唯一名称、相同镜像 digest，
# 并在 Job env 中显式设置 DB_MIGRATION_INSPECT_ONLY=true。
kubectl apply -n "$NAMESPACE" -f rendered/10-storage-inspect-job.yaml
kubectl wait -n "$NAMESPACE" --for=condition=complete --timeout=30m \
  job/go-storage-inspect-<release-id>
kubectl logs -n "$NAMESPACE" job/go-storage-inspect-<release-id> \
  | tee migration-inspect-<release-id>.json
# 审核 JSON 与恢复点后，把其中 fingerprint 精确写入 migration Job env；同时填入
# DB_MIGRATION_BACKUP_REFERENCE，并设置
# DB_MIGRATION_ACKNOWLEDGE_NO_BINARY_ROLLBACK=true、DB_MIGRATION_INSPECT_ONLY=false。
kubectl apply -n "$NAMESPACE" -f rendered/10-storage-migrate-job.yaml
kubectl wait -n "$NAMESPACE" --for=condition=complete --timeout=30m \
  job/go-storage-migrate-<release-id>
kubectl logs -n "$NAMESPACE" job/go-storage-migrate-<release-id>
```

Migration 失败时停止发布，不启动新 API/worker。保留 Job 日志和 PostgreSQL 错误；同时分别检查 schema marker、queue marker 和所有已启用的外部 provider gate。不要在未判定每一层状态前反复执行或做破坏性回滚，尤其不能只因 marker 为 `COMPLETED` 就认定 Job 成功。

本轮本地 v10→v11 演练严格按“停 API/worker → verified backup → inspect-only 固定 fingerprint → migration”执行。首次尝试在 external Vector readiness gate 中 fail closed：5 个空 Vector quota bucket 下有 10 个逻辑 index，但对应 physical table 不存在；数据库 marker 的完成状态没有覆盖这一外部失败。确认这些对象仅为测试残留并按精确标识清理后，重新 inspect/执行才 PASS。生产遇到同类结果时不得照搬删除动作，必须先证明数据归属，并把 Job exit 0、marker/ownership invariant 和 provider readiness 都列为独立成功条件。

Migration Job 明确使用 `DATABASE_STATEMENT_TIMEOUT=0`，因为 online index/constraint 阶段不应继承 API 的 30 秒限制；它仍受 `activeDeadlineSeconds=1800`、发布窗口和数据库侧运维保护约束。默认 `DB_BOOTSTRAP_REPAIR=false`；只有停写、隔离且经审批的专用 repair Job 才能设为 true。migration pool 另限制为 4 个 metadata connections 和 2 个 queue connections。

Job 的 `backoffLimit=1` 允许一次 Kubernetes 自动重试，`ttlSecondsAfterFinished=86400` 会在一天后清理对象。必须把每次 attempt 的日志先送入集中存储，并确保自动重试不会替代人工判定 schema/marker/provider 状态；v10→v11 或启用 external Vector/Catalog 的环境应优先在渲染时将其改为 0，完成故障判定和新的 inspect 后再创建新 Job。

### 5.3 金丝雀与正式 rollout

schema 升级完成后，建议由 Argo Rollouts、服务网格或现有 GitOps progressive delivery 创建独立 v11 canary。这里的 canary 只能与同 digest/同 generation 的 v11 Pod 共存；旧 v10 Pod 必须继续保持停止，不能参与流量或 queue 消费。顺序如下：

1. 启动 1 个 v11 candidate worker，确认没有任何 v10 worker 后再让它消费 queue；观察 job success/retry/dead-letter、DB connections 和依赖错误。
2. 启动 1 个 v11 candidate API Pod，只给内部探针/测试流量，再逐步导入 1%、10%、50% 和 100% 流量；旧 v10 API/Admin 不重新接流量。
3. 每一步至少验证 `/status`、`/health` body 中 `healthy=true`、一次 upload/read/delete、signed URL、TUS、S3，以及物理 cleanup job 已消费。只验证本次启用的能力。
4. Iceberg 启用时执行独立 Catalog namespace/table CRUD、reservation/sharding、删除恢复与认证失败测试。
5. Vector 启用时按实际 provider 验证：pgvector 必须覆盖 HNSW plan、recall、过滤、分页与 reservation 回收；JSONB fallback 必须覆盖超过 32 MiB candidate payload 时拒绝。任何小规模功能测试都不能解释为大规模 ANN 容量结论。
6. 达到观察窗口且没有错误预算、queue lag 或数据一致性退化后，再把其余副本扩展为相同 v11 digest；不要执行跨 generation 的普通 rolling update。

稳定资源的应用顺序：

```bash
kubectl apply -n "$NAMESPACE" -f rendered/40-pdb.yaml
kubectl apply -n "$NAMESPACE" -f rendered/20-api-deployment.yaml
kubectl apply -n "$NAMESPACE" -f rendered/21-api-service.yaml
kubectl apply -n "$NAMESPACE" -f rendered/22-admin-service.yaml
kubectl apply -n "$NAMESPACE" -f rendered/30-worker-deployment.yaml
kubectl rollout status -n "$NAMESPACE" deployment/go-storage-api --timeout=15m
kubectl rollout status -n "$NAMESPACE" deployment/go-storage-worker --timeout=15m
```

ConfigMap/Secret 不会自动触发 Deployment rollout；每次配置变更必须同步更新 `delivery.go-storage.io/config-revision`。

## 6. 健康检查、终止和容量

- API startup/readiness probe 会解析 `/health` body，而不是只接受 HTTP 200；当前 endpoint 在不健康时仍返回 JSON，因此仅用 `httpGet` 不能表达 readiness。当前 `/health` 只主动执行数据库 ping，不验证 S3、外部 Iceberg Catalog、imgproxy、webhook 或 queue consumer 的端到端可用性。
- API liveness 使用 `/status`，不能替代依赖健康和业务 smoke。
- worker 在 loopback `127.0.0.1:5002/health` 提供独立 readiness：只有至少完成一次成功 control-queue poll，且最后一次成功 poll 未超过 `WORKER_HEALTH_STALE_AFTER` 才返回 204，否则返回 503。配置校验要求 stale 阈值严格大于 `PG_QUEUE_POLL_INTERVAL`；使用 Go monotonic clock 计算进度年龄，避免 wall-clock 回拨误判。startup/readiness probe 使用该 endpoint；liveness 仍只用 `kill -0 1` 防止暂时依赖故障引发重启风暴，因此监控必须另外告警 worker readiness、queue oldest age 和 job 推进。
- API 收到 SIGTERM 后有应用级 30 秒 HTTP shutdown；模板预留 60 秒 termination grace 和 5 秒 preStop drain。
- TUS `Location` 是绝对 URL；模板以 `STORAGE_PUBLIC_URL` 固定对外 origin，并用 `NODE_ENV=production` 强制 HTTPS。若入口另有路径前缀，只能在已验证可信代理会清洗该头时启用 `REQUEST_ALLOW_X_FORWARDED_PATH`。
- `UPLOAD_SIGNED_URL_EXPIRATION_TIME` 单位为秒，模板和原生默认均为 60；`TUS_URL_EXPIRY_MS` 单位为毫秒，两者不要混用。
- 当前 TUS 不支持 `creation-defer-length`，创建时必须提供 `Upload-Length`；`TUS_MAX_CONCURRENT_UPLOADS` 只约束单个进程，不是整个 Deployment 的全局额度。
- S3 backend 的 TUS 会先写共享 staging chunk，再读取并写入最终 object version；容量、带宽和成本估算应按接近两倍对象流量及额外临时占用建模，并验证异常终止后的 staging 回收。
- 发布验收必须查询 completed/expired/terminating TUS bookkeeping 与 staging blob，证明后台回收后 bucket empty/delete 不被历史 upload row 阻断；只验证上传请求成功不够。
- 启用 render 时，私网 imgproxy 必须设置 `IMGPROXY_DEVELOPMENT_ERRORS_MODE=true`，让 API 能把 invalid source 等详细错误映射为脱敏稳定响应；imgproxy 不得通过公网 Service/Ingress 暴露，API 也不得透传其详细错误 body。
- `/tmp` 是有 size limit 的 `emptyDir`，root filesystem 为只读；同时设置了 ephemeral-storage request/limit。
- 模板 CPU、内存、副本数只是初始评审值。必须根据并发上传、TUS、队列吞吐、对象大小、Vector 精确扫描和 Iceberg 延迟压测调整。
- 模板按角色设置 metadata 连接池：API 12、worker 8、migration 4；runtime queue pool 为 4，migration queue pool 为 2。同库 profile 会复用 metadata pool，`PG_QUEUE_MAX_CONNECTIONS` 不再形成额外池上限。稳态 3 API + 2 worker 的配置总和为 52；同 generation rollout 的 maxSurge 阶段可到 72。v10→v11 发布禁止 migration 与旧 runtime 并存，因此不能把“另加 4 条 migration 连接”误写成允许重叠；容量核算仍须按真实发布时序、目标数据库 reserved connections 和其他客户端计算。这些值是保守起点，不是实测上限。
- PDB 只约束自愿中断，不保证节点、数据库、S3 或 Catalog 可用性。确认节点数量和调度容量可以满足 `minAvailable`。

## 7. Iceberg 外部 Catalog

Iceberg 默认关闭。启用前必须设置 `ICEBERG_ENABLED=true`、可达的 `ICEBERG_CATALOG_URL`，以及 `ICEBERG_WAREHOUSE` 或 `ICEBERG_SHARDS`。

- `ICEBERG_CATALOG_AUTH_TYPE=sigv4`：使用 AWS credential chain，region 来自 `STORAGE_S3_REGION`；`ICEBERG_CATALOG_SIGV4_SERVICE` 默认 `s3tables`，Glue 必须显式设置为 `glue`。优先 workload identity，静态 credentials 仅作为受控 fallback。
- `ICEBERG_CATALOG_AUTH_TYPE=token`：必须从 Secret 注入非空 `ICEBERG_CATALOG_AUTH_TOKEN`；禁止把 token 放进 ConfigMap、URL 或 Git。
- 常规 Apache REST Catalog 通常使用 `ICEBERG_CATALOG_PATH_MODE=standard`；S3 Tables/Polaris 的 warehouse-prefixed route 使用 `warehouse`；AWS Glue 使用 `glue`，生成 `/catalogs/{catalog}` 前缀。上线前按实际 Catalog 验证，不能依靠错误文本自动 fallback。
- `ICEBERG_S3_DELETE_ENABLED` 默认保持 `false`。只有在删除范围、备份和恢复演练通过后才允许开启。
- Iceberg S3 facade 已覆盖对象 PUT/HEAD/GET/Range/delete、multipart、CopyObject、UploadPartCopy 与 Get/Put/DeleteObjectTagging；CopyObject 的 COPY/REPLACE metadata/tagging、source 条件头、UploadPartCopy 的 inclusive range/条件/错误响应，以及 complete-multipart 的严格 XML/`InvalidPartOrder` 由定向测试约束。最新实现还固定 observed source ETag、让 range fallback 只打开一次快照，并在 complete 时全分页校验 membership/ETag/累计 quota、由 provider 原子拒绝并发替换；当前 generation normal/race、Apache fixture 和 Polaris 1.7 严格扩展 Docker gate 均已覆盖这些加固并 PASS。Catalog metadata 请求与远端成功响应有 64 MiB 硬上限，远端 JSON 使用有界流式解码。
- strict probe 现在要求 Go API 的 logical Catalog DELETE 返回 200/204，否则整个 probe fail closed；不能再把 DELETE 失败吞掉后登记为 PASS。使用改造后的本地 probe image `sha256:1ca9525e786a581638cd30104120da4a88436646ac4b4e2483cf31dec02d79a7`，Apache fixture 和 Polaris 的完整扩展 gate 均 PASS，输出中的 logical table、namespace、`/iceberg/bucket/<catalog>` DELETE 检查都为 ok。Polaris wrapper 还严格要求外层 management catalog DELETE 返回 200/204。Polaris/provider 本地 gate 会为 API 启用 embedded queue；主 Apache compose 则已用 `PG_QUEUE_ENABLE=true` 的 API 加独立 worker 验证 async hard delete。正式 registry digest 仍须复跑，并在请求级结果之外核对 Catalog、本地 reservation/slot/tombstone 与 warehouse object 都已收敛。
- `make e2e-iceberg-polaris` 会启动发布版 Apache Polaris 容器并创建隔离的 Polaris management catalog，在其中验证 Go logical catalog 的创建与严格删除，退出前还严格验证外层 management catalog teardown。`make e2e-iceberg-provider` 使用 `ICEBERG_PROVIDER=s3tables|glue|polaris` 对真实目标执行同一严格 probe。后者需要显式破坏性确认和目标凭据；缺失时退出 77 并打印 `SKIP`，设置 `ICEBERG_PROVIDER_REQUIRE_CREDENTIALS=true` 后则 fail-closed。embedded queue 只让本地 gate 能消费异步 cleanup，不会把缺少真实凭据的 S3 Tables/Glue 结果变成 PASS；mock/fixture 结果不得登记为云供应商 PASS。
- Docker Apache Iceberg REST fixture 1.10.1 覆盖 catalog/namespace/table、location、对象扩展操作、未注册资源拒绝，以及本地 reservation/sharding 投影；分页另由 API/reconcile 定向测试覆盖。2026-09-07 的当前 v11 本地 gate 还完整通过了 `apache/polaris:1.7.0` 的 OAuth、warehouse-prefixed REST、MinIO 数据面和 copy/tagging/tagged multipart/错误语义扩展 probe。二者都是本地 Docker PASS，不证明 AWS S3 Tables/Glue 账号中的 IAM、workload identity、网络、真实分页规模、大 metadata、分片容量、并发、限流或失败恢复顺序；真实目标 provider 仍必须单独执行凭据 gate。
- 本轮还通过公开 API DELETE 恢复并清理了 10 个明确属于历史测试的 catalog，其中 1 个包含跨 shard duplicate table 的异常协调状态。主 API/worker 完成 hard-delete 后，该本地测试 control DB 的 active catalog、namespace、table 计数均为 0，最新相关 delete jobs 均为 `completed` 且 retry count 为 0；另有 7 条更早测试直接制造的 soft-deleted catalog tombstone 保留，不计为 active 资源，也未在本轮越界删除。这证明当前代码能在该组本地已知残留与单个跨 shard 冲突样本中收敛；它不是任意污染数据的自动修复承诺，也不证明真实 AWS S3 Tables/Glue 的 IAM、限流、分页、对象恢复或灾难恢复链路。
- 2026-09-07 资源协调复核暴露过 reconcile 错误字符串携带 NUL、导致 PostgreSQL JSONB 无法记录失败并使 worker 退出的问题；候选回归已证明失败 job 可被安全标记 retry/DLQ、worker 继续处理其他 job、catalog tombstone 最终清理。正式发布 artifact 和目标 Catalog 环境必须保留这组故障注入，不能只做成功路径 CRUD。
- 模板和 Kubernetes schema 检查本身不证明 Catalog URL、权限、reservation/sharding 或资源协调已经在目标生产环境验证。

## 8. Vector 边界

Vector 默认关闭。逻辑 metadata 使用原生 `storage.buckets_vectors` 与 `storage.vector_indexes` shape；内部 `storage.vectors` JSONB 表是 Go 扩展。实现提供 pgvector、JSONB 和 S3 Vectors 三个显式 provider：

- `VECTOR_BUCKET_PROVIDER=pgvector` 是默认 ANN 路径。单租户必须提供 `VECTOR_DATABASE_URL`；`VECTOR_DATABASE_CREATE=true` 可从 maintenance database 创建/连接独立 `storage_vectors` database。每个 index 使用原生命名的 `halfvec` 与 HNSW cosine/L2 index，最大 4000 维；跨 metadata/physical DB 状态机已覆盖 lost commit acknowledgement、generation recheck、并发 create/delete 与 legacy physical shape fail-closed。v11 在 metadata DB 的 `storage.vector_physical_database_bindings` 持久绑定 tenant、physical database UUID 和 database name，并在 physical DB 保存 owner-only identity；每个涉及 physical DB 的 transaction 都先验证期望 UUID 和 `current_database()`，路由错误会在读取、DDL 或数据变更前 fail closed，Ready adoption 也必须验证已有 physical index 的精确 shape。这个 fence 仍无法区分“UUID 和 database name 都被完整复制”的跨集群 clone，生产 clone/restore 必须重新建立受控 identity，不能只依赖运行时检测。两个数据库没有分布式事务，但 v11 会在 physical DROP 前持久化 generation/OID-fenced deletion intent；若随后退出，Ready、Get、List、Create、DeleteIndex 或 DeleteBucket 会恢复并清理同一 generation。provider 不可用期间 intent 保持 pending、相关操作 fail closed，仍必须以告警、重试和目标环境故障测试覆盖；
- `VECTOR_BUCKET_PROVIDER=jsonb` 是显式 fallback，支持 API 的 4096 维上限，但只执行 candidate encoded payload 不超过 32 MiB 的 exact scan；CPU、内存和数据库读取随候选数据增长；
- `VECTOR_STORE_MIGRATIONS_ENABLED=true` 仅用于受控初始化。生产 runtime 保持 false，发布前由 migration 身份安装 pgvector 0.7+ 和 `storage_vectors` schema。多租户 migration 的 on-request/progressive/sync-catalog 路径必须在 physical Ready 后才能把 tenant 标为 COMPLETED；单租户 migration 也必须把进程 exit 和 external Vector readiness 作为 marker 之外的独立 gate，本轮“marker 可完成但 10 个 logical index 缺 physical table”已经证明只查 marker 会产生假成功；
- `VECTOR_BUCKET_PROVIDER=s3` 使用官方 AWS SDK。单租户使用首个 `VECTOR_S3_BUCKETS`；多租户以 `public.shard*` 在配置 bucket 间做持久 reservation/bin-packing，并对 provider create、metadata commit、重启 orphan 和 delete failure 执行补偿/恢复。HTTP/SigV4 fixture 与 PostgreSQL coordination PASS 不能替代真实 AWS；目标 bucket/region/IAM、4096 维、配额、并发和故障演练未通过前不得上线；
- OrioleDB bridged HNSW 的特殊 upsert/exact-scan fallback 仍未实现或验证；Go 与原生 TS 进程共享 dedicated vector database 的双向进程级 E2E 也仍需执行；
- 启用前应以真实维度、过滤器、数据分布和并发压测 HNSW recall、延迟、WAL、autovacuum 和重建窗口。

## 9. 观测与告警

API 开启 metrics collection 后，单租户数据面和多租户 Admin 可以暴露 `/metrics`；多租户数据面必须继续返回 404，Admin 5001 使用独立 Service/NetworkPolicy。Admin metrics config 控制 middleware 与 exposition 共同使用的 shared registry，能够实时停采并隐藏、再重新启用当前两个 HTTP counter/histogram family；本轮 Docker disable/re-enable 动态 gate 已通过。listener 先 LISTEN、再 load current state，并通过 PostgreSQL 通知同步 API 副本。当前内建指标不覆盖原生的 HTTP size、upload、cache、database、queue、S3 和 pool family，因此以下项目仍需由平台 exporter/日志或后续实现补齐：

- 请求量、p50/p95/p99、4xx/5xx、Pod readiness/restart/OOM、CPU/内存/ephemeral-storage；
- PostgreSQL connection、事务/锁等待、磁盘、WAL/PITR、新旧 migration version；
- `pgboss_v10.job` 按 queue/state 的数量、最老 ready job 年龄、retry/failed/dead-letter 增长；
- S3 PUT/GET/DELETE 错误和延迟、orphan 扫描发现量与补偿结果；
- webhook 非 2xx、Iceberg Catalog HTTP/auth/coordination 错误；
- Vector provider、HNSW query 延迟/recall、index build/WAL/autovacuum；JSONB fallback 的 32 MiB 拒绝次数和数据库读取压力。

建议在发布窗口设置针对以下情况的即时告警：API readiness 连续失败、5xx 或延迟超过错误预算、worker restart、queue oldest age 持续增长、dead-letter 新增、PostgreSQL/PITR 异常、S3/Catalog 权限错误。

配置兼容也必须作为独立 gate。Go 尚未完整实现原生的 S3 protocol prefix/forwarded/noncanonical-host/region enforcement、S3 checksum/socket/upload/client tuning、TUS part size/S3 tags/locker，以及 OTEL、tracing、Logflare、pprof 和 render rate-limiter 配置。目标 profile 未使用的缺项可以通过显式禁用和风险接受处理；不能仅因默认 REST smoke 通过就登记为全配置等价。

仓库当前没有直接可用的 `ServiceMonitor`/PodMonitor；Prometheus annotation 也不自动保证目标集群已采集。上线前必须按现有监控栈补齐采集对象、录制规则、告警路由和 dead-man 检测。

当前 API ingress NetworkPolicy 只允许带 `networking.go-storage.io/api-client=true` 的 namespace。若 Prometheus 从独立 monitoring namespace 抓取 `/metrics`，必须显式标记该 namespace，或增加只允许监控 Pod/5000 的专用 policy；否则 Pod 会 Ready 但 metrics 抓取被网络策略拒绝。

## 10. 回滚与恢复

1. 回滚第一步仍是停写：停止 candidate 流量，并停止/drain 全部 v11 API、worker、Admin tenant migration/fleet/reset 和 migration Job。不要先启动旧 digest，也不要让任何 generation 在恢复中的数据库、queue、Catalog 或 object store 上继续写。
2. 不自动执行 down migration。根据审批选择前向修复，或在持续停写下先恢复与旧 binary 兼容且同一事件时间线的 metadata/control DB、queue DB、外部 Vector DB、Catalog metadata/warehouse 和 object versions；external queue/profile 必须按预演顺序恢复双方并核对 backlog、identity 与 marker。只有数据与外部状态恢复完成、ownership/ACL/definition invariant 通过后，才允许启动审批记录中的旧镜像 digest 和旧配置 revision。
3. “切回旧 digest”本身不是回滚。runtime 要求对应 generation marker、Go ownership audit、database/queue identity、owner/ACL/role 和 managed definition invariants 全部有效；本轮只在隔离 clone 上把 v10 old image 指向 v11 数据库，进程 exit 1 且 v11 marker 保持不变。这是 fail-fast/no-binary-rollback 的负向证据，不是旧 binary 可在 v11 schema 上工作的证明，也不能替代目标环境的完整恢复演练。
4. 回滚期间不要临时切换 `PG_QUEUE_CONNECTION_URL`，不要清空或重建 pg-boss schema。兼容状态全部恢复并验证后才启动对应 worker，并持续观察 backlog、retry/dead-letter；external queue 尚缺本轮同等级迁移/回滚证明。
5. metadata 已提交但客户端收到错误时，不应盲目重试破坏性操作；先依据 request/object/version、Vector physical binding/intent、Catalog coordination 和 queue 状态判定事实。
6. 完成恢复并启动旧 digest 后，重复 upload/read/delete、queue drain、signed URL 和本次启用能力的 smoke，并记录孤儿对象、Vector physical mapping、Catalog reservation/tombstone 与生命周期缺口检查结果。任何一步不一致都保持停写并升级为恢复事件。

## 11. 生产验收记录

每次发布至少保存以下证据，不以“Pod Running”作为完成标准：

- Git revision、镜像 digest、签名/SBOM/扫描结果；
- 渲染后的非敏感配置摘要和 Secret revision（不保存明文）；
- backup/PITR recovery point 与最近 restore drill；
- migration Job 名、日志和完成时间；
- canary 分阶段指标、smoke/故障测试结果；
- queue backlog/dead-letter、数据库和对象存储发布前后对比；
- 最终 rollout 状态、回滚负责人和观察窗口结论。

## 12. 模板未覆盖的生产基础设施

`deploy/production/` 只包含 ConfigMap/Secret 示例、migration Job、API/worker Deployment、数据面/Admin ClusterIP Service、PDB 和 NetworkPolicy。以下内容必须由目标平台另行提供并验证，不能因 YAML 能通过 schema 校验而视为完成：

- 外部入口、TLS 证书、host/path routing、body/idle timeout、TUS 长连接与可信 forwarded header 清洗；
- API/worker HPA 或其他自动扩缩策略，以及与数据库连接上限、TUS 单进程 semaphore、queue claim 并发的联动；
- PostgreSQL HA/PITR/restore drill、对象存储 versioning/replication/retention、外部 Catalog metadata/warehouse 的备份责任；
- 私网 imgproxy Deployment/Service/NetworkPolicy（含 `IMGPROXY_DEVELOPMENT_ERRORS_MODE=true` 且禁止公网直连）、CDN/webhook provider 配置，以及启用这些能力时的精确 egress；
- 多租户 Admin 私有入口、额外网络身份/鉴权边界和操作审计；模板已有独立 5001 ClusterIP，但没有 Ingress/Gateway 或审计后端；
- ServiceMonitor/告警规则、集中日志、trace backend、queue/DLQ/orphan/tombstone dashboard；
- 节点反亲和、zone 容灾、优先级、资源容量、image pull policy/registry policy 和 secret rotation controller；
- 云 workload identity 所需的专用 ServiceAccount、annotation/token projection 与最小 IAM policy；当前模板禁用 automount 且没有提供这些对象，AWS Secret 留空本身不会自动获得身份；
- 至少 72 小时持续读写 soak、并发/故障注入、canary 与回滚演练。

在这些项目与 review 文档中的阻断项关闭前，交付判定只能是“可在隔离预生产环境继续验证的限定 profile 候选”，不是可直接生产全量替换。
