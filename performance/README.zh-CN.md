# 性能与可靠性验收

[English（默认）](./README.md) | **简体中文**

本目录提供 go-storage 可执行的性能与可靠性验收门禁。它固定运行在 Docker
Compose 项目 `go-storage-acceptance` 中，不复用或停止仓库中长期运行的开发容器。
验收栈包含两个多租户 API Pod、一个队列 worker、一个用于 S3/Vector/Iceberg
探针的单租户 API，以及 PostgreSQL、MinIO 和 Apache Iceberg REST Catalog
测试服务。

Compose 使用隔离且持久化的 named volumes，**不假设卷是全新的**，harness
也不会自动删除卷。完整测试开始前会校验精确的验收数据库/租户拓扑，并要求残留
断言收敛到干净状态，随后才记录容器基线。手动删除卷前，应先审阅并按保留策略
保存证据。

## 验收范围

### 容量与租户分布

`ACCEPTANCE_PEAK_RPS` 必须显式定义 100% 对应的每秒存储事务数，并且必须是 4 的
正整数倍，以保证每一档都是精确值。完整 72 小时门禁当前只接受 `4..32` tx/s；
32 tx/s 是已由有界队列维护合同覆盖的最高工作点，更高目标必须先单独调整并验证
队列容量，不能通过放宽此上限实现。一个事务为 PUT、带 SHA-256 校验的 GET、
DELETE 完整生命周期。开环容量阶梯包含五档，每档
均执行 warm-up、measurement 和 recovery，共生成 15 份汇总：

| 峰值比例 | Warm-up | Measurement | Recovery 负载 |
| --- | --- | --- | --- |
| 25% | 5 分钟 | 15 分钟 | 25%，5 分钟 |
| 50% | 5 分钟 | 15 分钟 | 25%，5 分钟 |
| 75% | 5 分钟 | 15 分钟 | 25%，5 分钟 |
| 100% | 5 分钟 | 15 分钟 | 25%，5 分钟 |
| 125% | 5 分钟 | 15 分钟 | 50%，5 分钟 |

每份汇总记录 scheduled、issued、completed、dropped、failed、successful、实际
吞吐、各租户计数、延迟分位数以及校验和/清理错误。验证器要求 schedule ratio
处于 0.99-1.01。严格阶段的实际 TPS 必须至少达到目标 TPS 的 95%，且不允许
操作错误或丢弃；125% 过载阶段和 72 小时 soak 的实际 TPS 必须至少达到对应
目标 TPS 的 80%，并满足已固化的错误率/丢弃率预算。

所有负载阶段都将 70% 流量分配给热点租户 `acceptance-00`，同时保证其余七个
冷租户都有流量。容量阶段使用考虑样本量的区间验证；完整 soak 要求热点占比为
68%-72%，剩余流量在七个冷租户间保持均衡。负载大小为 4 KiB、64 KiB 和
1 MiB，使用独立对象键，不会被单个本地热点键互斥锁串行化。

这套阶梯只提供容量特征证据，不等同于生产容量签字。仓库中没有用户提供的延迟
SLO，跑到 125% 也不能证明具备 30% 的生产容量余量，更不能自动选出安全的生产
峰值。生产签字仍需提供与真实负载对应的延迟/错误 SLO，并在实测吞吐拐点以下
选择满足所需余量的工作点。

### 协议与故障场景

soak 前必须通过以下七个场景：

- **TUS 跨 Pod：** 在两个 API 直连端点间完成 create、PATCH、HEAD 和
  finalize；同 offset 竞争必须得到一个 `204` 和一个 `409`，并且不能遗留
  staging chunk。
- **租户隔离：** 同一租户跨 Pod 读取并校验内容；另一个租户访问所有者的 bucket
  和 object 时必须被拒绝。
- **S3 multipart：** 三个 part 完成 multipart、校验完整对象 SHA-256，并验证
  abort 后无残留。首次 S3 请求前，probe 会把
  `http://127.0.0.1:15104/s3` 与 Compose `single:5000` 的 published port 及
  精确健康容器身份绑定，并把绑定写入证据。
- **Vector ANN recall：** 使用确定性的 pgvector/HNSW recall@10，与内存中的
  精确余弦距离 oracle 比较，同时验证结果数量、顺序、distance、HNSW 查询计划，
  并要求每次 API 查询都带来可观测的 HNSW index scan 增量。完整测试默认
  5,000 个向量、128 维、200 个查询；完整测试和 smoke 都固定要求 aggregate
  recall@10 `>= 0.95`、per-query recall@10 p5 `>= 0.80`，避免整体均值掩盖
  查询尾部的严重退化。
- **慢消费者：** 四个 32 MiB 下载分别限速为 64 KiB/s，同时持续健康混合流量；
  每条流都必须收到 HTTP 200 与首个响应字节，持续传输与源文件前缀一致的数据，
  且在观察窗口结束时仍未完成。schema v3 先执行一次固定 seed 的同参数健康负载，
  再执行一批四路同时进行、全量校验的正常下载以预热连接池；随后仅以连续三次
  稳定采样确定 FD 基线，不因失败追加预热或抬高基线。内存从两项预热之前计量。
  探针跟踪四个入站和四个 MinIO 上游 socket inode（包括复用的上游连接），从
  首次取消客户端开始的 30 秒内，必须连续五次同时满足八个 inode 全部从 API
  进程 FD 中消失、总 FD 不超过基线 +2。采集有时限并绑定容器/PID 身份，失败
  artifact 保留快照；成功发布前必须完成源对象清理。两个离线验证器独立执行
  同一冻结合同。该证据仅验证 HTTP 流式传输的
  transport backpressure 和客户端取消后的清理；不代表服务端实现了应用层
  outbound queue、丢弃计数或主动关闭慢客户端的策略。
- **PostgreSQL 与 S3 兼容存储故障：** 分别暂停 PostgreSQL 和 MinIO。故障期间
  请求必须失败；恢复后故障前对象的校验和必须保持一致，且新的写入/读取必须成功。
- **Iceberg Catalog 删除/reconcile：** 外部 REST Catalog 不可用时删除包含表的
  catalog，验证 tombstone 和重试状态；恢复后验证远端删除、本地 metadata 清理、
  reservation/slot 释放、队列归档以及 warehouse 零残留。
  失败时先原子保存已经采集的完整资源快照、采样时间、阶段及退出码，输出
  `FAILED` artifact，再恢复 Catalog。序列化失败不阻止恢复或限定范围的清理；
  恢复/清理失败不能保留成功终态。完整行指纹仍保留作诊断；所有权比较先验证
  资源身份及 reservation/slot 对应关系，仅排除正常后台 reconcile 可刷新的
  reservation UUID/创建时间/租约时间与 table 更新时间，其余字段全部比较，
  不能只比较数量。两个验证器都通过冻结的 `iceberg-ownership.jq` 模块独立重验；
  历史失败原样保留，不追溯改判为通过。

MinIO 是 S3 兼容的故障测试服务，并不等同于 AWS S3。本地 Apache Catalog 和
MinIO 测试不覆盖 AWS S3 Tables、Glue、IAM、workload identity、云端分页或生产
网络行为。

### 72 小时 soak 与资源证据

只有容量阶梯和七个 soak 前场景全部通过后，72 小时时钟才开始。soak 基础负载为
配置峰值的 60%，每小时包含一次 5 分钟的 100% 峰值突发，并为每个操作保留校验
证据。

soak 期间执行：

在容量阶梯开始前，管线会启动一个由主进程直接监管、每 5 秒采样一次的独立
watchdog，并持续运行到 pre-soak 收敛完成。其不可降级合同要求至少 1,400 个样本、
7,400 秒覆盖、最大间隔 15 秒、至少 5 GiB 可用空间；除原子故障标记明确点名的依赖外，
七个容器的身份、重启数和健康状态必须保持不变。首个 watchdog 样本 PASS 前不会开始
容量测试。验收 artifact 与 Docker 数据必须位于同一被监控文件系统，否则 preflight
直接失败。每个 watchdog 样本都会重新计算全库 queue totals 并执行硬门禁；每个容量
warmup、measurement 和 recovery 阶段结束后，也会在进入下一阶段前固化 control、
八个 tenant DB 与 `storage_single` 的队列快照。

- 在第 6-66 小时每 6 小时执行一次协议回归，共 11 次；每次包含 TUS、multipart
  和 Vector ANN recall；
- 在第 6、30、54 小时执行三轮依赖故障；每轮覆盖 PostgreSQL/MinIO 与 Iceberg
  Catalog 恢复；
- 每 60 秒记录一次资源样本，至少需要 4,000 个样本和 258,000 秒覆盖时间；
  相邻样本最大间隔不得超过 130 秒，首尾样本也必须在同一容差内覆盖实际 soak
  窗口。

资源采样精确覆盖 `postgres`、`minio`、`iceberg-rest`、`api-a`、`api-b`、
`single` 和 `worker`。记录内容包含容器身份、运行/健康/OOM/重启状态、内存和
PID 数、PostgreSQL 连接与数据库增长、MinIO 增长、文件系统消耗、当前故障标记
以及采集错误。独立的一秒故障标记观察器必须把三轮中 PostgreSQL、MinIO、Catalog
共九个故障窗口逐一关联到场景时间线和邻近的完整资源样本。MinIO 增长只接受
退出码为零且仅含一条完整记录的 `du -sb /data` 结果。baseline 与 sampler 共用
采集器，在原有十秒总期限内最多尝试 32 次，容器内外均设超时。并发删除导致的
不完整扫描不会被接受；权限、I/O 错误及畸形输出仍须失败。`minioCollection`
记录逐次退出码、耗时、分类及有界脱敏 stderr。指标仍是目录树 apparent bytes，
不是整个文件系统用量，磁盘增长门限不变。
只有当前故障标记点名的依赖可以临时不可用。容器被替换、重启、
OOM，API/worker 不可用，故障标记异常，sampler 或 heartbeat 退出，未声明故障
窗口内的采集错误，或超出资源增长限制，都会使测试失败。负载结束后还会执行最终
容器身份与健康门禁，以覆盖最后一个采样间隔的盲区。

队列状态已设置硬门禁，并覆盖 `control`、八个 tenant DB 与 `storage_single`：
`created+retry <= 4096`、`active <= 512`、failed/cancelled/DLQ 必须为零，live/archive
completed 必须低于按 peak 推导的上限。验证器会从逐库数据重新计算 totals、检查 soak
尾部 archive 趋势，并要求 pre-soak/最终空闲收敛点的 live completed 为零。WAL 大小、
replication slot lag 和 metrics family cardinality 仍只用于观察；目标环境签字必须为这些
字段补充与业务负载对应的硬限制。

最终验证器还要求场景数量精确、实际负载时长不少于 72 小时、队列和临时资源
干净、object/warehouse 零残留、不可变 harness manifest 有效，并验证配置、
runtime、最终证据之间的哈希关系。smoke 结果不能替代完整时长门禁。在真实 72
小时 soak 与最终验证完成前，运行不能进入 `PASS`，也不会提交 `result.json`。

## 前置条件

- Docker Engine 与 Docker Compose v2；
- Go 1.25（支持自动选择工具链）；
- `curl`、`jq`、OpenSSL、`python3`、AWS CLI v2，以及脚本使用的标准
  GNU/Linux 命令；
- 启动前至少 20 GiB 可用空间；从容量测试、pre-soak 到 72 小时 soak 的整个阶段，
  低于 5 GiB 都会立即失败。

所有验收 HTTP 端点必须只绑定 loopback。仅当 Compose 项目名精确为
`go-storage-acceptance` 时，脚本才允许执行故障注入。

## 命令

在仓库根目录执行：

```bash
# 构建并启动隔离验收环境，配置精确的租户拓扑，并构建负载/recall 工具。
./performance/run.sh up

# 短时端到端验证所有场景；它不满足 72 小时生产验收边界。
./performance/run.sh smoke

# 可选：单独执行容量特征测试。
ACCEPTANCE_PEAK_RPS=32 ./performance/run.sh capacity

# 启动后台完整验收。必须根据预期生产负载显式定义 100%；示例值不是默认值。
ACCEPTANCE_PEAK_RPS=32 ./performance/run.sh start-soak

# 输出权威状态和 pipeline 最近日志。
./performance/run.sh status
```

只有已认证且完成的 `PASS` 会让 `status` 返回退出码 `0`；`FAILED` 返回 `1`，
健康的 `RUNNING` 返回 `2`，进程身份失效的 stale 状态返回 `3`，异常状态值返回
`4`；若某个声称为 `PASS` 的结果无法通过不可变 validator 与证据哈希认证，则返回
`5`。在开启 `set -e` 的自动化脚本中应显式处理运行中的非零退出码。

可以缩短阶段进行容量调试：

```bash
ACCEPTANCE_CAPACITY_WARMUP=10s \
ACCEPTANCE_CAPACITY_MEASURE=30s \
ACCEPTANCE_CAPACITY_RECOVERY=5s \
ACCEPTANCE_PEAK_RPS=50 \
./performance/run.sh capacity
```

## 状态与证据

权威根目录为 `artifacts/production-acceptance/`：

- `state/active-run` 指向当前权威完整测试目录；
- `state/tenants.json`、`state/single.token` 等持久凭据状态文件权限为 `0600`；
- `runs/<run-id>/state.json` 是生命周期权威状态；
- `runs/<run-id>/pipeline.log` 和 `heartbeat.log` 记录 supervisor 进度；
- `runs/<run-id>/config.json` 固化峰值、预算、时间边界、采样配置、镜像 ID 和
  应用源码哈希；镜像以 OCI label 保存相同源码哈希，最终验证器会交叉核验两者；
- `runs/<run-id>/harness-manifest.json` 与 `harness/` 保存该次测试使用的不可变
  脚本、二进制、环境和校验和；
- capacity、pre-soak、periodic、fault、load event 和 resource 证据均位于同一
  run 目录；
- `final-evidence.json`、`runtime.json`、`residuals.json`、
  `final-container-gate.json`，以及最后生成的 `result.json` 构成完成证据。

直接检查：

```bash
RUN_DIR=$(<artifacts/production-acceptance/state/active-run)
jq . "$RUN_DIR/state.json"
tail -n 100 "$RUN_DIR/pipeline.log"

# 对已完成且不可变的测试结果做离线复验。
./performance/validate-run.sh "$RUN_DIR"
```

凭据处理保证是有意限定范围的：动态生成的 JWT 与 bearer token 不会放入命令行
参数向量，也不会写入结果 artifact；持久 token/header 状态文件权限为 `0600`。
隔离 Compose fixture 有意使用固定的非生产 PostgreSQL、MinIO、S3、Catalog 和
Admin 凭据，这些值会出现在 Compose 配置和部分进程参数中。集成需要时，凭据仍
可能短暂存在于进程内存或环境中；本 harness 不是通用密钥管理边界。

## S3 拒绝请求的补充诊断

偶发后端 `Access Denied` 需要结合服务端错误码和请求 ID 定位；仅凭 API 错误
字符串不能认定是权限或签名问题。可启动只读伴随采集，观察 MinIO 的 HTTP 403，
无需替换运行镜像或修改冻结 harness：

```bash
RUN_DIR=$(<artifacts/production-acceptance/state/active-run)
DIAGNOSTIC_PARENT=$(mktemp -d artifacts/production-acceptance/s3-diagnostics.XXXXXX)
nohup setsid --fork bash performance/observe-minio-errors.sh "$RUN_DIR" "$DIAGNOSTIC_PARENT/trace" \
  >"$DIAGNOSTIC_PARENT/observer.log" 2>&1 </dev/null
bash performance/minio-error-trace-test.sh
```

应确认 `trace/observer.json` 已生成，且其 `observerPID` 实际存活；仅成功脱离终端
并不证明采集已经启动。采集器核对实际 pipeline PID 和 Compose 容器身份，并在
**容器内部**设置 timeout，
避免只终止 `docker exec` 后遗留无限运行的 trace 进程。pipeline 结束或达到
28 小时后停止。持久化字段采用白名单，不保存原始请求头、对象路径、查询串、
请求/响应体或凭据。每 55 秒重新订阅，每次最多 256 条；文件达到 16 MiB 后停止，
最多额外保留一个有界订阅窗口。采集退出码与脱敏客户端错误可见。它是补充诊断，
不是验收门禁，也不能将订阅间隙没有记录解释为没有错误。

压测工具仅在 **PUT 已失败** 后，才把精确的 HTTP 400、`statusCode:"404"`、
`code:"NoSuchKey"` 组合视为对象已不存在，避免误报清理失败；原始上传错误和
严格阶段 FAIL 仍保留。成功 PUT 后对象缺失仍须失败。源码修复不会追溯修改
已冻结运行中的压测二进制。

清理采用独立的有界恢复策略：总预算最多 60 秒、最多 16 次 DELETE，退避从
100 毫秒增长至最多 2 秒。仅传输失败、HTTP 408/429、5xx 可以重试；PUT/GET
及授权、参数校验失败不重试。成功 PUT 后第一次 DELETE 返回缺失仍须失败；
只有已完成校验和验证的 GET，且之前 DELETE 出现允许重试的不确定结果时，
后续缺失才可证明清理收敛。结果记录清理策略、尝试/重试/恢复次数与诊断截断
计数，详细诊断最多保留 100 条。严格容量阶段另要求清理重试为零，避免重试恢复
掩盖意外操作失败。

测试监督进程为包含压测器的进程组保留固定 75 秒 TERM 收尾及 timeout 强杀宽限，
让 60 秒清理预算和最终结果写入有机会完成；通用短超时覆盖不能缩短此窗口，
其他命令仍保持原有有界退出。依赖故障不再误报为租户不存在：已识别的数据库
超时按原生 HTTP 544 `DatabaseTimeout` 返回，不重试 PUT/GET，也不暴露连接细节。

队列轮询和维护对有明确类型的 PostgreSQL 暂态故障执行有上限的指数退避；只有
维护/轮询周期成功后才刷新 readiness。认证、schema 和配置错误仍直接失败。
该策略不重试任意请求或 job handler，也不保证外部副作用恰好执行一次。

资源 schema v2 将允许的依赖故障归因到具体容器/指标 probe 及其观察时间窗口，
后出现的故障标记不能豁免先前 probe 的失败。标记正常删除按结束边界处理，
持久畸形标记和损坏 observer 记录仍直接失败。observer JSONL 读写使用锁，
避免读取追加中的半行。最终验证将逐 probe 证据与独立 observer、实际故障场景
时间线关联；容器重启、替换、OOM 和非依赖采集错误仍为失败。

每份样本还必须包含完整的文件系统和运行中容器指标；只有对应已声明故障及明确
probe 错误同时存在时，才允许 PostgreSQL 指标暂缺。同一 probe 的成功结果与
失败记录不能同时成立，多文档故障标记或重复服务容器均拒绝通过。这些检查不会
放宽负载或资源预算。

## 主机调度压力的补充诊断

排查尾延迟抖动时，可使用独立只读采集器记录主机 CPU 计数、调度/I/O/内存
压力和可用内存：

```bash
RUN_DIR=$(<artifacts/production-acceptance/state/active-run)
HOST_DIAGNOSTIC_DIR=$(mktemp -d artifacts/production-acceptance/host-pressure.XXXXXX)
(umask 077; bash performance/observe-host-pressure.sh "$RUN_DIR" 5 108000 \
  >"$HOST_DIAGNOSTIC_DIR/events.jsonl")
```

以上命令前台运行，每 5 秒采样，最长 30 小时；pipeline 结束、PID 或启动时间
身份变化时也会退出。每轮最多运行一个此类采集器。它只读取白名单 `/proc`
文件和运行状态，不调用 Docker、PostgreSQL、S3 或 HTTP，不修改冻结运行。
启动前必须确认 state 中的 PID 确实是目标 pipeline；采集器绑定其当前启动时间，
但不会独立鉴别首次绑定进程的命令身份。
首份样本没有区间 CPU/steal 值；采集错误明确记录，不会被写成零压力。

这些指标覆盖整个主机，包括无关负载。CPU pressure 表示调度等待而非利用率；
它与 checkpoint 的时间重合都不能单独证明请求抖动的原因。补充证据须保存在
正式 run 目录之外；它不是验收门禁，不放宽预算，也不代表零错误就满足生产
延迟要求。

## 隔离的 harness 回归

以下源码级测试提取实际 helper 函数和谓词，使用独立临时样本，不获取验收锁、
不调用 Docker/HTTP，也不修改正在运行的测试：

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

覆盖故障标记读取/投影失败及有界超时、普通 JSON 必须恰好一份文档（JSONL
仍允许多条记录），以及按 soak 时长推导的最低资源样本数：24h 为 1,333，
72h 为 4,000。Iceberg fixture 另外验证原子失败输出、完整资源快照、序列化有界
失败及清理退出语义。Iceberg validator 回归已通过 217 个自包含合成 fixture，
对两个真实验证器提取出的谓词共执行 434 次检查：允许已说明的四个运维字段
更新，拒绝同数量资源替换、错误/缺失身份、缺失/重复文档、伪造 schema/所有权
声明及恢复后的资源残留；还拒绝缺失、非法或逆序时间线、恢复超预算、任务身份/
重试策略不一致及错误的远端 namespace 绑定。这仅是本地 fixture 证据，
不是 Docker 集成测试结果。
deadline 回归已通过 11 个隔离用例。90 秒恢复预算由查询前和采样后检查共同
约束，查询超时随剩余预算缩短，离线生命周期验证另行校验记录的时间窗口；
查询即使最终成功，也不能让已过期的探针判为 PASS。
独立的 fault-window 回归通过 35 个用例，覆盖实际 Catalog 预期窗口生成逻辑、
observer 与 probe-correlation 两条匹配路径，不计入上述 217 个生命周期 fixture。
仅派生的观测窗口将开始时间向下、结束时间向上取整到秒，每端扩展均不足 1 秒，
使毫秒级 Catalog 时间线能够匹配秒级故障标记；原始时间戳和精确的 90 秒恢复门禁
保持不变。用例覆盖跨秒/分钟/日期边界，并拒绝非法、逆序或重复时间线、窗口外
观测以及错误的 owner/dependency。
这些测试不能替代协议、容量、故障或完整时长验收。

范围更广的 `pre-soak-safety-test.sh` 即使使用 Docker mock，也会获取固定验收锁。
只能在权威管线释放该锁后执行；不要绕过保护，也不要为此停止健康的长测。
工作区修复不会修改已有运行的冻结 harness；源码级回归结果必须与该运行的
正式验收证据分开记录。

## PASS 边界

`PASS` 表示该特定镜像、主机、负载和本地依赖测试服务满足已固化配置与验证器
契约。它要求上述所有 capacity/scenario/soak/resource/final 断言通过，并且不允许
校验和错误、跨租户泄露、协议清理不完整、异常队列状态、意外进程退出或无法解释
的依赖中断。

默认最大错误/丢弃预算为：125% 过载阶段 1%，soak 0.1%（其中包含已声明故障
窗口）。可使用 `ACCEPTANCE_OVERLOAD_MAX_ERROR_RATE`、
`ACCEPTANCE_OVERLOAD_MAX_DROP_RATE`、`ACCEPTANCE_SOAK_MAX_ERROR_RATE` 和
`ACCEPTANCE_SOAK_MAX_DROP_RATE` 设置更严格的值；harness 会拒绝更宽松的值，
并将所选预算写入 `config.json`。

本地 `PASS` 本身不能证明云服务等价、生产容量规格、延迟 SLO 或 30% 容量余量；
这些仍是部署时必须显式提供并验收的输入。
