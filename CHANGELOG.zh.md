# OpenETL-Go 发布说明

本项目遵循 [Keep a Changelog](https://keepachangelog.com/zh-CN/1.1.0/) 格式。

## [Unreleased]

## [0.2.13] - 2027-01-03

- 重新生成并提交当前前端产物；CI 在重建后检查 tracked/untracked 产物一致性，保留 GoReleaser 原始 clean 检查。
- 旧任务的 SQL NULL 错误字段在任务查询/调度和分页备份中按“无已记录错误”读取，保留非空历史错误且不改写 SQL 原列；关闭官方 v0.2.9 MySQL 升级后的导出失败。

- 正式发布目标限定 standalone 和已认证路径；默认交付仍为 checkpointed at-least-once。YAML、API、UI 使用同一份 Source → Transform → Sink spec。
- 首次任务支持真实连接/库表选择、全量＋增量、多表预检与当前数据核验；提交回执、最近核验摘要和失败恢复跨刷新/重启保留。
- 完整恢复契约覆盖 sink ACK/checkpoint、DLQ persistence/replay、source/sink outage 与重放吸收；本地 drain、原子 rollout、历史切换位置和私有备份材料保持一致。
- 运行历史错误、健康度、审计、诊断事件、保留策略和资源预算进入同一生产运行面。Plugin ABI v1 保留普通旧插件兼容，并在受保护路径执行确定性声明/真实入口/限额准入。
- 正式候选由独立 main/tag Test 完整认证；保留原全部场景并新增官方上一正式版 v0.2.9 的三 SQL backend 升级/隔离恢复/物理旧备份回滚，共 31 mandatory cases。发布仅晋升被测保存字节，独立核对十个平台归档、17 Release 资产和两个 GHCR 版本别名。
- 修复发布工作流 job env 的非法 runner.temp 上下文；正式构建/晋升/读回严格绑定 `0.2.13`、精确 source 和正式 Release 状态，不重标 beta 产物，不推送浮动镜像 latest。

发布前备份 metadata、插件文件和原密钥；回滚使用旧二进制配 PRE-upgrade 旧备份。Migration41/backup format7 的支持边界不变；旧二进制不能直接读取新数据库或新备份。官方 v0.2.9 使用物理备份回滚，beta.27 使用旧逻辑备份。维护演练不承诺部署 RPO/RTO，不自动复制或删除业务表。

standalone 容器认证为 Linux/amd64；其他平台通过 default/extism 归档提供。distributed/remote drain 仍 beta/未认证，MaxCompute writer-disabled/deferred，第三方插件和 UI-E 外部用户研究边界保留。最终 main/tag、资产/GHCR 摘要和实际发布状态见[正式发布记录](./docs/stable-0.2.13-certification.md)；发布前不将待执行证据写为通过。

## [0.2.12] - 未发布

- PR/main47/47成功；独立正式标签的构建因提交前端产物过期而失败。标签永久保留，未发布 Release/GHCR；后续正式收口转 v0.2.13，见[失败记录](./docs/stable-0.2.12-certification.md)。

## [0.2.12-beta.28] - 未发布（由正式版接替）

- 修复 #11 Debezium 发布认证用例的恢复前置：识别 `runtime_close_failed`，仅在该错误下按现有 API 要求重启原应用容器一次，保留 checkpoint/DLQ 和同一镜像；其他错误仍失败，恢复后的 MySQL、rebalance 与 DLQ replay 断言继续执行。最终 source/tag 认证及发布仍待执行。

- 修复 #11 晋升的 checksum 资产路径：上传 candidate.json 中已认证的 checksum_file.path；回归精确核对 17 个资产参数、文件存在与 SHA256，覆盖 Actions gh 和绝对平台 gh shim，避免把 shim 本身误计为资产。

- #11 beta.28 发布接通独立 tag 的完整 Test；发布只消费该 tag 已认证的非 snapshot 保存 bundle，并在晋升前重新核对最终 main/tag、全部 jobs、artifact、版本与 BuildCommit。独立下载比对 17 个 prerelease 资产，通过 GHCR API 读回两个版本别名、不可变 manifest/config/层和可执行文件。未创建 tag 或发布；最终 source/tag 认证和真实读回仍待执行，不升级 connector maturity。
- 修改前 main `3ac62aabfe51e8165d6b016900a4f242e64546a6` 的 [Test 52332110922](https://github.com/a8851625/openetl-go/actions/runs/52332110922) 经分页完整 jobs API 核对为 44/44 completed+success；该结果不认证本轮或合并后的新 SHA。升级前保留 metadata 备份和原加密密钥，回滚使用旧二进制配旧备份；交付仍为 at-least-once，ACK/checkpoint 间可能重放重复。历史 Podman socket 失败、远程/分布式 drain 未认证、UI-E blocked_external 与 MaxCompute deferred 保留，见[认证记录](./docs/beta28-certification.md)。

- 修复当前 main strict 认证链路：Test 为每个精确 PR/main source 编译新的 non-snapshot 工程候选，完整认证后向 Gate 提供 16 条 connector records 与七条 tagged paths；保留原 strict 规则、allowlist、全部 jobs、发布配置和历史证据。最终 PR/main 权威 CI 尚待验证，不以本地通过冒充认证。
- 历史 main `9567a9de…` 的 Test 52140993302 为 41 success / 3 failure；PR #32/#33/#34 已合并，PR #29 已 superseded/closed 且未合并。平台 #12/#13/#14/#16/#17 已交付；beta.28 仍未发布，UI-E blocked_external、remote/distributed drain 未认证、MaxCompute deferred，不升级 maturity。

- 使用当前 main 的真实 Candidate run 51470078052 更新 connector 认证绑定及七条路径证据；保留原 Test 整体失败事实，仍须精确 PR head 和合并后 main strict 验证。不发布、不升级 maturity。

- Debezium 发布认证用例在 broker 重启后有界重试 `409 pipeline_stopping`，等待旧代次退出并确认目标 pipeline running；其他启动错误仍失败，保留 MySQL 恢复/重放断言。

- beta.27 → beta.28 候选的三 SQL backend 离线升级、隔离恢复与旧备份回滚演练已随 PR #24 合并；精确 head Test 51088352519 全部 41/41 completed+success。
- CH-C8 验收切片已随 PR #25 合并；精确 head Test 50848339723 全部 38/38 completed+success。Plugin ABI v1 支持可选确定性/实际函数声明与 timeout、guest 内存页、输出数限额；受保护路径强制准入并在持久化前拒绝不合规升级，保留终止错误、DLQ/replay 与普通旧插件兼容边界。
- beta.28 尚未发布。旧 PR snapshot 证书不能认证不同 source SHA 或重建产物；main/本轮及最终 non-snapshot 认证仍须独立通过。真实证据、发布前命令及未验证边界见 [发布前记录](./docs/beta28-certification.md)。不升级 maturity。

## [0.2.12-beta.27] - 2026-12-12

- 暂停/停止时保留 streaming source 会话，直到最后一个持久化 checkpoint 完成源端确认；启动取消/截止时间和真实保存/Close 错误仍明确可见。

- 暂停/停止等待当前运行的 sink ACK、持久化 checkpoint/DLQ 与资源关闭；显示 `draining`、有界超时及保存/Close 失败，排空未完成前阻止重启和重置。

- 配置/目标切换在排空后原子提交；历史回滚恢复持久化切换位置，包含生命周期 fence 和私有加密备份材料。保留两端业务表；migration 41 与 backup format 7 兼容读取 1–6。

- 本地并行运行支持默认零容忍的不可用 shard 阈值；drain、health、metrics 和告警使用同代次的决定，部分失败 batch 不假报成功。关闭时保留失败状态，并保护告警队列并发关闭。

- 首次任务向导保留提交身份，重试先找回原任务，再检查并重试启动；提交全过程互斥。
- 首次运行显示当前代次的读侧/目标确认/空表/DLQ 事实，不以读完冒充交付。
- 最近核验摘要可刷新/重启恢复，保留方法、范围和时间；新写入、配置变化及重启后显示历史，读错误显示未知。三 SQL backend/backup format 6 保留有界摘要，不持久化业务样本。
- API 可选 submission_key 原子保存任务/版本/回执，同 key 冲突、未知与过期结果明确可见；三 SQL backend 与备份 format 5 保留回执，旧无 key 客户端兼容。

- 多表 MySQL CDC→ClickHouse 在排空旧运行前逐表校验目标；UI 保留 shard 可用性事实，PostgreSQL 切换 checkpoint 迁移可安全重入。

- 可移植备份保留切换证明的 SQL NULL/空值；周期 checkpoint 刷新使用现有有界持久化策略，在停止读取时保留当前代次的上下文。

### 验证

最终 [main](https://github.com/a8851625/openetl-go/actions/runs/48940809520) 与独立 beta.27 [tag认证/晋升](https://github.com/a8851625/openetl-go/actions/runs/48942571837) 均38/38通过，保留全部25候选场景和7条tagged路径。实际下载核对17个prerelease资产、两个GHCR别名及镜像层/配置/二进制；晋升未重建。完整摘要和原失败记录见 [release checklist](./docs/release-checklist.md#v0212-beta27-publication)。

### 升级与边界

升级前备份元数据并保留原加密密钥。Migration41 增加私有切换证明；backup format7 兼容读取1–6，旧二进制不承诺读取format7。回滚需要可读取的源历史与业务键/版本吸收重放，不会自动复制或删除两端业务表。

交付仍为 at-least-once。Drain/rollout 认证覆盖 standalone 线性/本地并行、SQLite/MySQL/PostgreSQL metadata，以及 MySQL CDC/snapshot+CDC → ClickHouse HTTP/native。分布式非零 shard 容忍会被拒绝，远端排空仍未认证；不升级 connector maturity，也不替代外部用户研究门槛。

## [0.2.12-beta.26] - 2026-12-06

- 发布夹具以真实 TCP SQL 返回和 MySQL 授权完成为就绪条件；PostgreSQL 临时初始化服务不再被 socket 探针提前判定为可用。

- 修复并行暂停与最后分片结束的竞态：提前声明父级 paused，仅取消捕获的当前 generation；分片失败仍可见。

- 新增 sink ack/checkpoint/retry/DLQ/replay 与 pause/resume 有界诊断时间线，提供安全关联 ID、游标 API、Prometheus、保留/采样、观测错误可见性和三 SQL backend 备份保真。

- 显式配置 standalone 管道记录/批次预算、本地分片共享背压与并发启动准入；API/Prometheus 可查限额和使用量，DAG 交付硬界、固定画像容量曲线和故障恢复验收已纳入。
- JSONL checkpoint 使用每条记录的冻结字节位置，避免 read-ahead 在重启时跳过未确认记录。

- 运行历史保存错误、错误码和修复建议；调度页支持展开历史错误。
- 启动前写入历史，结束失败在 API/health 可见并在下一次启动/退出前重试；三种 SQL 存储迁移与备份保真。

### 验证

独立 beta.26 [tag认证与晋升](https://github.com/a8851625/openetl-go/actions/runs/47572277722)38/38通过，包括全部25个保存候选场景。实际下载核对17个prerelease资产与两个GHCR别名的认证哈希；晋升后未重建。容器为Linux/amd64；其他平台/arm64通过归档提供。完整收据、文件清单和限制见[release checklist](./docs/release-checklist.md#v0212-beta26-publication-handoff-2026-12-06-asiashanghai)。

### 升级与边界

升级前备份元数据并保留原加密密钥。SQL 正向迁移新增运行错误字段和诊断事件表；逻辑备份格式 4 保留这些数据并兼容读取 1–3，旧二进制不能读取格式 4。

数据交付仍为 at-least-once；诊断事件采样且 best-effort，强杀可能丢失队列事件或尚未落库的结束历史。资源预算约束 retained-record 计量，不隔离任意 connector/plugin 分配或 RSS。connector maturity 不变。

## [0.2.12-beta.25] - 未发布

两次独立发布运行因相关场景在 ETL 启动前的 SQL 夹具初始化失败被阻止；原 tag 和失败记录保留。就绪修正与 IT-12 功能随 beta.26 发布。

## [0.2.12-beta.24] - 未发布

tag 的源码门禁检出并行暂停生命周期竞态，未发布 beta.24 资产；原 tag 与失败运行保留。修复与 IT-12 功能随 beta.26 发布。

## [0.2.12-beta.23] - 2026-12-05

### 恢复修复

- DLQ 重试队列溢出后任务失败，未持久化记录的缺口保持到重启后的源重放；后续队列排空不能静默越过缺口。
- 隔离恢复后的写入使用新的有界 checkpoint 提交预算；真实存储与外部确认失败仍可见且不越界。
- ClickHouse 对每次成功写入冻结确认，隔离、延迟提交和 DLQ 恢复保留完整覆盖；native/HTTP 的非 Nullable NULL 拒绝均为不重试的 schema 错误。修复目标 schema 后先重启任务，再重放。

### 改进

- 在现有全量＋增量向导中勾选同一个 MySQL 库的多张真实表，每张表保留自己的主键与 ClickHouse 目标；普通流程无需编辑主键映射或 YAML。
- 启动前逐表查看源权限、目标映射、业务键、历史覆盖、结构与建表预览。目标冲突、不兼容主键或权限会阻断；不可达及尚未验证的检查明确显示。
- 分别核验所选表的当前内容，区分同数异内容、仅行数与不支持类型；刷新和返回仍指向同一任务。
- 从任务真实表清单选择重同步对象，确认整个任务共同暂停的影响；按失败记录的表/键身份预检与补传，再查看实际剩余量和当前数据。

### 验证与边界

独立 tag [认证与发布](https://github.com/a8851625/openetl-go/actions/runs/46705345325) attempt 2 的38/38 jobs通过，包括source/race、SQLite/MySQL/PostgreSQL storage、frontend、resource和25个保存候选case；保留全部24个旧场景。发布后独立下载核对17个资产的hash，registry config和可执行文件与证书一致；认证后没有重建。原失败与Actions outage记录保留。

默认仍为 checkpointed at-least-once：使用稳定业务键与源版本，指定表重同步需停止整个任务，目标多余行需单独核查；连接器成熟度保持原声明。发布容器认证范围为Linux/amd64，registry没有arm64 entry；arm64可执行文件归档单独提供。完整发布证据、资源口径与限制见 [release checklist](./docs/release-checklist.md#v0212-beta23-publication-handoff-2026-12-03)。

## [0.2.12-beta.22] - 2026-11-29

### 主要更新

- 通过连接和库表向导配置首条 MySQL→ClickHouse 同步：先导入已有数据，再持续同步新增、修改和删除。
- 核验目标当前业务行，使用共同的标量编码和摘要；行数、内容核验、不支持类型和具体数据差异分别显示。
- 同一任务内修复故障、预演补传、明确确认重放并核对恢复结果。部分补传保留已完成数量，剩余量来自完整筛选范围。
- 连接修改保护已持久化的管道引用；加密配置、恢复身份、补传结果与目标确认在重启和备份恢复后仍可保留。
- 资源度量使用 Docker/Podman 一致的 v3 镜像层口径；默认二进制和镜像体积执行显式预算，耗时和 RSS 保留为观测。

### 发布验证

发布必须通过 source、SQLite/MySQL/PostgreSQL storage、frontend 和 exact-candidate 门禁。候选覆盖24个必需场景、七条 tagged 路径、真实首同步/恢复 UI 和可执行文件绑定的 readiness。发布直接晋升已保存镜像并上传相同的 default/extism 归档及 checksum。

### 升级说明与边界

升级前备份 metadata 并保留原 `ETL_SPEC_ENCRYPTION_KEY`。继续使用稳定业务主键和目标 upsert/source-order 模式；默认是 checkpointed at-least-once，重放可能再次投递。新的全量＋增量入门示例使用独立管道身份，请按 quickstart 执行。

本版本仍为 beta。distributed 有独立 beta 边界；MaxCompute 写入仍为 experimental/禁用。首次任务用户研究尚待参与者。MySQL→ClickHouse 内容核验仅覆盖已声明标量类型和原始单表路径。

### 交付细节与历史审计

以下保留原交付说明和2026-11-09的历史审计状态；当前路径认证、资源口径和预算决策以候选产物及 IT-9/IT-10 验收记录为准。

### 修复

- 首条 MySQL→ClickHouse 任务使用全量快照＋增量同步、真实连接/库表默认配置及稳定任务 ID。核验按当前业务行和可比较的标量摘要读取，明确不支持/未知范围及行数与内容检查的区别。失败数据预检显示可补传数量；实际补传保留部分完成结果，并读取完整筛选范围的剩余数量。 源端按完整库表名选择事件，避免混入其他表的数据或 DDL。 MySQL 新增可空列时，ClickHouse 保留对应 NULL 类型，使重新快照和补传能够写入历史空值；入门环境等待完成初始化且认证成功的数据库服务。

- 发布候选在构建、认证和晋升间保留同一镜像、可执行文件及十个默认/extism 归档。源码、配置/二进制哈希、实际用例与执行窗口共同阻断缺失、失败、跳过、过期或篡改证据；发布消费已保存产物，并核对 registry push 返回的不可变摘要。DLQ 维护备份同时保留旧 SQL NULL 与 JSON 形态。

- DLQ 恢复保留服务端稳定身份、捕获时的端点/连接上下文及试运行/重放结果，重启和死信删除后仍可查询。结果落盘失败保留目标确认并返回 503；主动丢弃和留存到期单独记录。任务深链保留精确范围并拒绝无效或敏感参数。三种 SQL backend 与真实容器 21 项 API/UI 检查通过。

- 连接删除及 kind/type 修改在共享 SQL 事务内保护当前线性/DAG spec 引用。引用 API 与删除确认展示稳定的管道/节点身份；加密配置无法读取或旧 spec 损坏时阻断删除。SQLite/MySQL/PostgreSQL、备份恢复、并发 spec 修改及真实容器 API/YAML/UI 9 项检查通过。

- 运行健康状态使用服务端阈值与当前信号：写入熔断、DLQ 数量未知及配置恢复失败在现有四个入口一致可见。熔断冷却先于批次提交期限，默认 30 秒冷却后可正常恢复。Go race tests、9 个前端契约和真实容器 14 个 API/UI 检查通过。

- **认证门禁无法发现过期的 provenance。** `hack/check-connector-evidence.sh` 此前只验证
  certified commit 是否为 HEAD 的祖先，因此一份声称「在早于其所列脚本的 commit 上重跑过」的
  manifest 依然能通过。新增的 `checkRecordProvenance` 还要求：每个被列出的脚本在该记录 commit
  上确实存在，且其最后修改时间不晚于该记录的 `finished_at`。用被撤回的 manifest 重建后验证：
  门禁报出 `script hack/e2e-doris-source-order.sh did not exist at record commit fe8692d4` 并
  以非零退出。
- **MySQL integration smoke 在共享 runner 上以 170ms 失败。** 现改为对账实际提交的
  1000 个 fixture 主键与业务字段，写入耗时记录到日志。Go 1.24.13 与隔离 MySQL 8 的
  targeted race tests 通过，PR run 45652762125 的 integration job 也已通过。
  最终发布门禁还需完成路径与候选资产的新认证。
- **`bench-baseline` 污染了自己的 provenance。** 该 job 把日志 tee 到仓库根目录的
  `baseline-run.log`，而该文件未被忽略，导致 `git status --porcelain` 永不为空、每次记录都带
  `source.dirty: true`。现已在 `.gitignore` 中补 `/baseline-run.log`。
- **英文 CHANGELOG 混入中文内容。** beta.21 的 34 条条目中有 15 条只有中文，且文件自身的
  intro 行也是中文；现全部为英文。

### 变更

- **connector evidence manifest 按真实重跑重写。** 2026-11-09 重新执行了 16 条认证脚本中的
  13 条，manifest 现携带真实时间窗口与镜像 digest。`s3` 与 `doris` 因镜像仓库不可达无法运行，
  标记为 `verified: false` 并呈现 `partial`，在它们重跑前 `-strict` 会失败。本条撤回此前
  那条声称「16 个脚本全部在 `fe8692d` 上通过」的记录；详见 `docs/ROADMAP.zh.md` EV-1。
- **distributed 重认证现在覆盖真实多进程拓扑。** `hack/e2e-distributed.sh` 此前运行时
  `OPENETL_BIN` 分支被 skip，因此「三个以上独立进程」这条验收项从未真正执行。2026-11-09
  以 1 master + 2 worker 独立 OS 进程对共享 MySQL 执行：worker 在线注册、未认证注册返回 401、
  重新分配与 fencing 用例通过。

## [0.2.12-beta.21] - 2026-11-09

### 新增

- **postgres_cdc 升级为 production**，并补齐真实 PostgreSQL 16 认证链路
  （`hack/e2e-postgres-cdc.sh`）：insert/update/delete 经 metadata 主键 upsert 落库、空闲跨越
  `wal_sender_timeout` 的 keepalive、checkpoint 重启不重复回放、TRUNCATE 按默认策略 fail-closed。
  该链路同时发现并修复四个解码缺陷：主键发现 SQL 引用了不存在的别名（`rc.relname`），导致记录
  从不携带 `Metadata.Key`；仅含键的旧元组（`K`）被按"前 N 列"解码而非 replica identity 列；
  默认 replica identity（`d`）对主键未变的 UPDATE 不发旧元组，这类更新被判 `update_before_image_missing`
  进入 DLQ；TRUNCATE 解析把关系计数读晚一个字节，导致 TRUNCATE 被静默忽略却仍报告安全策略。
- **连接器证据重跑（16 条中 13 条通过，2 条 blocked）**：认证脚本在当前代码树与镜像上重新执行，
  16 条中 13 条通过，manifest 按真实时间窗口与镜像 digest 重写。有两条路径在认证主机上无法运行——
  `s3`（`quay.io/minio/mc` 不可达）与 `doris`（两条脚本都需要 Doris FE/BE 镜像）——其记录标记为
  `verified: false` 并呈现 `partial`，在它们重跑前 `hack/check-connector-evidence.sh -strict` 会失败。
  本条取代此前那条「16 个脚本全部通过」的记录：该记录指向的 commit 早于其中两个脚本的存在，
  且门禁现在会校验脚本在记录 commit 上是否存在、以及脚本是否在声称窗口之后被修改。
  详见 `docs/ROADMAP.zh.md` 的 EV-1。
- **数据完整性页签的 UI e2e 覆盖**（`hack/e2e-ui.sh` N1-N9a）：页签、对账表单、重同步表单与禁用/守卫态，
  以及 pipeline 两端无 SQL 查询面时的诚实拒绝路径。同时修复 `GET /pipelines/{id}/reconcile` 对未知
  pipeline 返回 200（现为 404），并把对账拒绝信息改为可操作的英文提示。

- **Doris 源序写入 + 写入确认 + 类型同步 + 三类 sink 的 metadata 主键 + 对账行级差异 +
  对象输出压缩 + beta 连接器加固**：详见英文 CHANGELOG 的对应条目（IT-7 T7.3/T7.4、Doris
  `SinkCommitMetadata` 与 `schema_drift: sync`、JDBC/ES/Redis 的 `pk_columns_from_metadata`、
  reconcile `sample_rows`、`output/compact`、REST `next_url_field` 与限流重试、飞书重试与 token
  刷新、ES `index_template` 与删除 id fail-closed、前端「数据完整性」页签）。
- **维表增量刷新**：`lookup` 新增 `incremental_column` / `incremental_query` /
  `incremental_delete_column` / `full_refresh_interval_sec`，把「每 N 秒整表重载」变成
  「高水位增量合并」，并新增 `incremental_*` 指标与 spec 校验。
- **数据完整性闭环（对账 / 对象提交清单 / 单表重同步 / 无主键表快照）**：
  新增 `POST /api/v2/pipelines/{id}/reconcile` 源目标对账（行数 + 内容摘要 + 分桶定位，
  响应固定带 `limits`，支持 mysql/doris/clickhouse/postgres 目标，Kafka/文件端显式拒绝）；
  `s3`/`file_sink` 新增 `manifest`/`manifest_prefix` 两步提交（数据对象 + manifest 对象，
  manifest key 写入 checkpoint，未引用对象即崩溃残留），并提供
  `sink.ReadLocalManifests`/`sink.CommittedObjectKeys`；新增
  `POST /api/v2/pipelines/{id}/resync` 只对指定表重跑 snapshot（此前只能全库
  `checkpoint/reset`）；`mysql_snapshot_cdc` 新增 `no_pk_snapshot: skip|hash`，用合成
  `_row_hash` 主键快照无主键表（强制 sink `pk_columns_from_metadata: true`）。
  详见 `CHANGELOG.md` 英文条目与 `docs/etl-api*.md`、`docs/etl-config-schema*.md`。

- **DLQ 语义加固（去重 / checkpoint 不变量 / replay 状态机 / 指标口径）**：
  DLQ 写入幂等（`(job_name, record_hash)` 唯一键 + `attempt` 累加、历史行迁移去重）；
  sink 失败但记录已 durable 落 DLQ 后允许推进 checkpoint，DLQ 写失败则有界重试队列 +
  自动解除阻断；replay 串行化、脱离请求 context、oldest-first、复用 `allow_unsafe` 门禁；
  DAG replay 复用 identity 门禁；新增服务端 dry-run；`dlq_backlog` 与
  `etl_dlq_evicted_total` 指标；全量删除返回真实计数；`offset`/`error_class` 过滤；
  max-count 保留确定性 oldest-first + 告警；删除 pipeline 同步清理 DLQ；
  删除死代码文件 DLQ 实现，`dlq.enable`/`dlq.sink` 标注 deprecated+ignored；
  UI backlog 口径统一并新增分页/筛选/防抖/replay_state/真实 dry-run。
- **restart_policy 的 UI 配置与 spec 往返保持（UI-G）**：向导 Safety 步与
  DAG Designer Advanced 抽屉均提供 `restart_policy`（mode/max_restarts/
  initial_delay_ms/max_delay_ms/backoff_multiplier）渐进披露表单（EN/ZH，
  默认未配置等价 `never` 且不改变现有行为，帮助文本说明 checkpoint 恢复
  与 at-least-once 重放边界）；含 `restart_policy` 的 spec 经向导 YAML 导入
  →表单编辑→提交后字段逐值保留（修复 UI 再保存静默丢失该保护的缺陷，
  草稿恢复同样保留）；Pipeline 详情页如实显示已配置 policy 或「未配置
  （never）」两态；`docs/etl-config-schema.md` 补齐该顶层字段文档。
  真实容器 UI E2E 281/281（G1.1–G4.3）。
- **UI-F 控制面真实性与安全（UI-F.1–F.7）**：无效 Pipeline Detail 路由
  fail-closed 不再回退到选中/默认管道；Settings 弹窗路由单一真相源；
  Worker/Connection/Plugin 删除强制对象化确认（取消/Esc/overlay/Close 零
  DELETE，confirm 恰一次目标请求，connection 引用关系不可确认时明确声明，
  不臆造影响）；Audit/Connectors/Extensions 读取失败与空态互斥（503 显示
  可解释错误 + retry）；Workers 任务区 telemetry 缺席如实声明；关键输入
  稳定 label 关联；390px 全控制面页无整页横滚（DAG palette 局部滚动）。
  真实容器 UI E2E 265/265（F1–F6 全断言）。

- **UI 交互与小屏加固（UI-D.1–D.6）**：批量启停确认与结果本地化（EN/ZH）
  并如实声明流式管道中断/重放边界，无目标时禁用+原因可见；Connections/
  Schedules/My Plugins 390px 无整页横滚；向导步进栏移动端可发现（进度/
  aria-current/自动滚动）；顶栏刷新态真实（首次加载/保数据刷新/失败
  三态，图标按钮可访问标签）。真实容器 UI E2E 209/209（D1–D5）。

- **mysql_snapshot_cdc 复合主键快照（IT-6）**：快照游标支持复合 PRIMARY KEY。
  自动探测（`information_schema.KEY_COLUMN_USAGE`，按 `ORDINAL_POSITION` 排序），
  当全部键列 `NOT NULL` 且为可排序类型（整数族/`CHAR`/`VARCHAR`/`BINARY`/
  `VARBINARY`/`DATE`/`DATETIME`/`TIMESTAMP`）时，按行值比较游标分页
  （`WHERE (a, b) > (?, ?) ORDER BY a, b LIMIT n`，走联合索引）；快照记录携带
  完整复合键元数据（`PrimaryKeyColumns` 全列 + JSON 对象 `Metadata.Key`，与
  CDC 记录同格式），ClickHouse `pk_columns_from_metadata` 零改动自动建
  `ORDER BY (a, b)` 表并合并版本。checkpoint 新增可选 `last_composite_cursors`
  字段（旧 checkpoint 字节级兼容）；崩溃/重启从复合游标恢复无缺行、无前缀重放。
  `spec validate`/preflight 新增 `snapshot_coverage` 可见性：启动前输出每表快照
  计划（numeric/ordered/composite 游标）与跳过表清单（逐表 WARN）。
  e2e `mysql_snap_cdc__ch_rmt_composite_pk` 5/5 case 通过；全量 `-e2e.strict`
  回归通过。复合键不参与 `shard_*` MOD 分片（降级不分片，INFO）；含
  nullable/不可排序列的复合键回退为跳过（语义同无主键表）。

### 变更

- 长连接器表单（超过 8 个字段）按连接配置 / 任务行为分组，并给出 scope 图例。
- DAG 工具栏分组补充无障碍标签，空态用图标替换 emoji，空图与小屏下隐藏 MiniMap
  （小屏同时提示画布编辑需要桌面端）。

### 修复

- **DAG 画布可以通过一个根本跑不起来的拓扑。** `validateAndCreate` 只检查画布上「存在」一个
  source 和一个 sink，因此两个互不相连的节点也能显示 `Validation passed`——服务端 preflight
  只校验单节点配置，没有 DAG 拓扑上下文。现在在调用服务端之前先校验拓扑：缺数据源/数据汇、
  数据汇从任何数据源都不可达、孤立节点、自环、重复边与环路。环检测改用 Tarjan SCC，因为
  Kahn 剥离会把环路下游的无辜节点误判为环内。出问题的节点会红框高亮，错误锚定到
  `dag.nodes.<id>`，`Open node` 会把节点滚动到视口内。
- **拖拽出会成环的连接**现在在拖拽时即被拒绝并给出提示，而不是生成一张稍后才失败、且不指出
  是哪条边的图。
- **画布刷新即全部丢失**，而向导一直有本地草稿。现在草稿按 pipeline id 持久化，挂载时恢复，
  创建/更新成功后清除，未保存时离开页面会拦截。
- **删除节点原本立即生效且不可撤销**，现在走统一的确认弹窗。
- **新节点被放在视口之外**（硬编码的 lane 坐标会把 Sink 放到画布下方约 500px 处，而视口没那
  么高），看起来就像「点了没反应」。现在节点落在当前视口中心并做展开，连续添加也不会重叠。
- **DAG 节点属性面板遮住画布**，现改为停靠列，画布让出宽度。
- **ConfigForm 在输入过程中没有任何反馈。** 清空必填字段后界面毫无反应，要等到提交才报错。
  现在必填字段在失焦后即时校验，描述与错误用 `aria-describedby` 关联，`map` 字段的非法 JSON
  会保留用户原文并标红，而不是静默吞掉。
- **密码无法核对**：`password` 字段没有显示/隐藏切换，也没有任何字段带 `autocomplete`，
  密码管理器无法填充凭据。
- **原始 schema key 泄漏到界面**（`field.path`、`field.has_header`）。未映射字段现在渲染为可读
  标签，原始 key 保留在 `title` 中。
- **Dashboard 健康统计与自己的管道列表互相矛盾**：统计卡只渲染九个健康桶中的五个，
  `completed`/`scheduled`/`starting`/`unknown` 的管道直接消失，于是出现「0/3 healthy」旁边三条
  却标着 `Healthy`。现在所有非零桶都会渲染，行徽章显示真实派生状态。
- 详情页与列表对 batch 管道显示 `uptime 0s` 和 `CDC Lag` 的空卡，这两个都是流式概念。
- 重复入口清理：`Create from wizard` 与 `New pipeline` 是同一个处理函数却用了两个标签；
  Connections 页把自己的标题重复了三遍；DLQ 面板重复了空态文案；向导摘要预填了上次草稿的
  连接配置并重复了草稿已保存的提示。

### 测试

- 新增 16 个拓扑校验单测（`web/src/lib/dag-topology.test.ts`，用 `node --test` 运行）。
- 完整 UI e2e 套件 `hack/e2e-ui.sh`：296 通过 / 0 失败。

## [v0.2.12-beta.20] — 2026-09-21 — UI 加固 + ClickHouse 写入契约（IT-5）+ GA 收口评估

交付 UI-A/UI-B/UI-C 三轮前端加固、CH 第一批写入契约迭代（IT-5，CH-C1/C3/C2），
以及 IT-4 GA 收口评估与 IT-3 容量基线收口。**standalone 形态自本版本起可声明 production ready**
（项目级与 distributed 仍为 beta）。

### 新增

- **ClickHouse 写入确认与去重令牌（CH-C1 / IT-5）**：首个生产级 `SinkCommitMetadataProvider`。
  去重令牌由 pipeline key + 源位点（binlog file:pos / kafka partition@offset / snapshot cursor）
  + 批次序号 + 记录数确定性推导，无时钟与随机成分，重试与重放得到同一令牌。
  native 走 context setting、HTTP 走 URL 参数；服务端无 `insert_dedup_token` 时降级为
  `dedup_mode=record_only` 并告警。写入错误分类 acked / not_acked / unknown，
  失败写入阻断 checkpoint 推进（宁可重放不丢数据）。
- **Kafka 元数据信封（CH-C3 / IT-5）**：`core.Metadata` 新增 `Headers`，Kafka source 复制
  sarama headers，跨 source→transform→sink→DLQ→replay 全链保留。Kafka sink 新增
  `pass_headers`（默认开，`__` 前缀内部键过滤）、`max_header_bytes`（默认 65536，超限入 DLQ）、
  `use_source_timestamp`（默认开，零值回退写时钟）——事件时间不再是写入时间。
  Kafka source 能力表新增 `schema_registry` 与 `schema_registry_url`（仅 capability/preflight
  信号 + `schema-registry-not-consumed` 告警，不内置 avro 客户端）。
- **Schema 契约（CH-C2 / IT-5）**：`schema_contract: enforce` 在下次校验成功时冻结列集合
  （fingerprint 归一化类型 + 可空位），加列告警放行，删列/改名/类型不兼容在校验与 preflight
  阶段阻断并给出可解释 diff 与修复指引。契约持久化到新表 `pipeline_schema_contracts`
  （迁移 v23，三后端兼容）。
- **UI 加固（UI-A/UI-B/UI-C）**：向导单一真值、secret 清洗、连接过滤、preflight 分层、
  诚实状态与启动失败可见性；`spec_summary` 真值契约（管道模式/拓扑来自后端事实而非标签猜测）；
  introspection 驱动的库/表/topic 选择器；统一 ConfirmDialog 替换全部 `window.confirm`
  并支持暂停自动刷新；全局搜索（Enter 过滤管道列表，Escape 清空）；Dashboard 行密度切换
  （localStorage 记忆）；DagEditor 全量 i18n；向导 ConfigForm 稳定 id + `htmlFor` 绑定 +
  `field.<name>` 语义标签（悬停显示原始字段名）；transform 上移/下移带下游语义提示、
  多选批量删除与二次确认；**API Token 可选持久化**（默认仍仅内存，勾选“记住”才写入
  localStorage 并展示风险提示，可一键清除）。
- **容量与资源基线（IT-3 / RA-8）**：可复现的路径吞吐与三后端并发曲线测量，
  证据绑定 commit + 镜像 digest + 硬件 + 数据集构造。

### 变更

- **MaxCompute/ODPS 移出执行规划**：roadmap 与迭代中的真实环境认证条目标记为 deferred；
  已交付代码保留，成熟度维持 experimental，preflight 继续阻断 writer 未实现的管道。
- **SinkWriteHook 可选接口转发**：装饰器按需转发 `SinkCommitMetadataProvider`，
  非 provider sink 保持通用 `sink_commit` 路径（修复崩溃后 checkpoint 停滞导致位点丢失）。
- **SecretFieldStore 能力转发**：新增存储能力接口必须同步转发，否则生产启动路径会静默降级。

### 修复

- DLQ 重放 500：`finalizeDedupBatch` 在未调用 `SetPipelineKey` 的重放路径上 panic
  （atomic.Value 未写入即断言），改用稳定兜底键。
- 向导首版 token 恢复路径会在每次刷新时删除已保存 token，改为只种内存不触碰存储。

### 认证证据

- **GA 收口评估**（`docs/ga-assessment-2026-09-16.md`，基线 commit `b1deefa`）：
  项目级 production ready **不成立**（beta 标识保留）；standalone 形态 **可声明**
  production ready，自 v0.2.12-beta.20 发布起生效；distributed 维持 beta
  （PR-D1 证据仍绑定旧 commit/镜像，未在本版本重验）；connector-path 按路径分别成立。
  五项项目门禁与十项 IT-4 验收标准全部记录为 pass。
- **容量基线**（`docs/evidence/it3-baseline-20260916/`，commit `ccc6df1`，2 CPU / 1 GiB 约束）：
  单管道端到端 mysql_cdc→mysql upsert 49,218 rows/s、mysql_batch→ClickHouse native
  76,640 rows/s、kafka→s3 60,065 rows/s；sqlite/mysql/postgres 三后端 n=1/4/8/16/32
  共 15 个并发点全部 `sustained_offered_load=YES`；sqlite checkpoint p95 由
  3.2ms 升至 n=32 的 63.4ms（p99 247ms）→ 超过 8 条并发流式管道建议改用 MySQL/PostgreSQL。

### 已知残留边界

- 语义为 **checkpointed at-least-once**：崩溃可能重放最后一批，重复由业务键/upsert/
  版本列或显式去重吸收；fanout 非原子，其他 sink 可能重放。
- standalone 单点：RPO = 最后一次持久化 checkpoint，RTO = 重启 + checkpoint 恢复。
- MaxCompute experimental（writer 未实现）、Feishu 插件为模板、第三方插件未认证、
  distributed 为 beta。
- SQLite 在 >8 条并发流式管道时 checkpoint 尾延迟上升（p99 247ms@n=32）。
- 本版本路径认证在 linux/arm64 本地完成；linux/amd64 认证依赖发布 tag 上的 CI 全量重跑。
- 多表 `table_template` 的 Schema Registry 消费能力未实现（仅 capability 信号）。

## [v0.2.12-beta.19] — 2026-09-11 — 完整性与正确性加固（IT-2/IT-3）

交付 IT-2 正确性与 IT-3 完整性/容量两轮迭代：记录身份契约、原子备份/恢复、
descriptor 驱动的 secret 加密、生命周期 desired-state，以及新镜像上的全量 connector 重认证。

### 新增

- **记录契约与身份（IT-2）**：统一 `Metadata` 信封，在管道全链携带源位点、主键列与列类型；
  DLQ 记录嵌入 `identity_context`（原始 payload、编码、源/目标库表、重放溯源与状态、记录哈希），
  重放与审计使用同一事件身份。
- **ClickHouse `version_mode` 契约（fail-closed）**：可变/重放数据默认 `source_order`，
  要求 `metadata.source_type` 与 connector 自持的持久位点，推导单调 UInt64 `_version`；
  `append` 仅限 INSERT-only，建普通 MergeTree。设计上拒绝回落墙钟版本。
- **Secret 单一真值（RA-5）**：descriptor `Secret: true` 字段在 spec/connection/settings
  全面静态加密（含 jdbc/dbt/enricher sql/lookup 四条 DSN 路径）；启动时检测遗留明文
  secret（只读），维护命令幂等重新加密。
- **原子恢复与流式导出（RA-6 / T3.3/T3.4）**：可移植备份无静默截断；恢复单事务、
  失败 fail-closed 保留原库；插件 WASM artifact 走不可变暂存迁移，失败不覆盖旧文件。
- **生命周期 desired-state（RA-3）**：管道暴露 `desired_state`/`observed_state`/`generation`；
  `checkpoint/reset` 与 `checkpoint/set` 要求管道先静默（否则 409 `pipeline_not_quiescent` 带修复指引）。
- **备份/恢复与基线工具**：`hack/e2e-backup-volume.sh`、secret 保真检查、
  `check-plaintext-secrets.sh` 扫描器、容量基线脚本，均已接入 CI production gate（按存储后端）。

### 修复

- **Shell e2e 脚本重置运行中管道**：409 静默契约暴露了 s3-minio、mysql-postgres、
  relational-write-modes、clickhouse-replay-ordering 四个脚本的重置用法；现已在重置前先 stop。
- **ClickHouse 类型推断集成测试**对齐 `append` 契约（INSERT-only、普通 MergeTree、无 `_version` 列）。

### 认证证据

- commit `7f98692`、镜像 `3e63238d`（linux/arm64，podman 5.8.4）全量重认证：
  14 个 shell 认证脚本 + 2 条 Go 路径 e2e（mysql_cdc→mysql upsert、
  mysql snapshot+CDC→ClickHouse RMT）全部通过。

### 已知残余

- MaxCompute sink 仍为 `experimental`（P0 阻塞于真实环境凭据）；distributed 形态仍为 beta
  （PR-D1 证据部分完成）；sqlite 并发容量曲线（T3.6-B）与 CI 回归阈值（T3.7）尚未闭合。

## [v0.2.12-beta.17] — 2026-08-21 — Connector 成熟度对齐（GAP-1..6）+ Kafka 预处理

### 新增

- **`postgres_cdc` 填充 `Metadata.Key` 与 `Metadata.ColumnTypes`（GAP-1）**：
  pgoutput 记录此前只带 Source/Table/Timestamp/LSN——DELETE 事件下游无法按 PK 定位，
  auto_create 退化为 name-hint 类型推断。启动时从 `pg_index` 载入 PK 列（复合 PK 按
  indkey 顺序，best-effort）；列类型由 RELATION 学到的 OID 映射为文本类型；UPDATE
  优先 before-image key，镜像 mysql_cdc 契约。
- **`postgres` sink 支持 `pk_columns_from_metadata`**（GAP-3）：kafka 多表扇出→PG
  upsert/delete 的 per-table ON CONFLICT 目标；回退静态 `pk_columns`→`id`。
- **`elasticsearch` sink 支持 `index_template`**（`{table}`/`{db}` 替换）多表扇出
  路由（GAP-4）；缺 table metadata 响亮报错。
- **SQL 错误分类（GAP-5）**：mysql/postgres/jdbc 批量写错误按驱动错误码包
  `core.ClassifiedError`（重复/FK→data、未知列/表→schema、拒绝访问→auth、
  死锁/断连→transient），DLQ 记录携带精确 `error_class` 供过滤/重放决策。
- **per-table 写入指标（GAP-6）**：共享 `tableMetricsSet` 与
  clickhouse/mysql/postgres 的 `TableWriteStats()`——定位多表扇出中拖慢整批的表。
- **Kafka source 预处理**：`format: canal_json`（canal 扁平消息：data→Data、
  old→Before、mysqlType→ColumnTypes、pkNames→Key JSON）；`on_parse_error:
  raw|skip|dlq`；`tombstone_policy: delete|skip`；`expand_key_json`。
- **ClickHouse sink `hosts` HTTP 故障转移列表**：连接级失败轮询下一节点，HTTP 错误
  响应立即返回。

### 修复

- **ClickHouse `pk_columns_from_metadata` 空 Key 回退（GAP-3）**：空 `Metadata.Key`
  记录（如 beta.16 复合 PK 修复前进 DLQ 的存量）回退静态 `pk_columns`→`id` 并告警，
  不再整批失败——此前这类 DLQ 记录永远无法重放。
- **`cdc_on_binlog_purged` 暴露到 connector 表单 schema**（此前只有后端支持，
  UI 表单不显示）。
- mysql_batch 字符串 PK 游标（BUG-1）、writeBatch 隔离上下文（BUG-5）、snapshot_cdc
  CDC ColumnTypes（BUG-6）、Decimal 源精度直传——单测收口；容器 e2e 仍欠
  （镜像构建网络受阻）。

### 残留

- BUG-1/BUG-2（resume_from_current/resnapshot 实机重放）与 BUG-6 的容器 e2e、
  kafka→PG/ES 多表扇出 e2e 仍待补——镜像构建被 go mod download 网络阻塞，
  evidence 相应保留旧 image sha256:4824b260。
- GAP-2（mysql_cdc ColumnTypes）为审计误报——已存在，无工作关项。
- ES mapping-conflict 策略、doris/kafka per-table 指标、Avro/Protobuf 格式：
  ROADMAP 有界后续。



## [v0.2.12-beta.16] — 2026-08-13 — Runner 重启生命周期修复 + snapshot_cdc 复合主键

### Fixed（BUG-4：Runner 重启复用已关闭运行时）

- **Runner 在 Stop/Pause → Start 后重建被关闭的运行时资源。** 此前
  `runLoop` teardown 会关闭 reader、transform chain 和 sink，但
  `Runner.Start` 复用这些已关闭的实例。生产现象：`cdc-cct-2-kafka` 配置
  `rate_limiter(rps=5000, burst=2500)`，Stop/Start 后恰好写入 2500 条（关闭的
  限流器只剩预填的 burst token），之后每条记录等到 30 秒 batch deadline 并以
  `context deadline exceeded` 进入 DLQ。现在只有 `NewRunner` 构建（managed）的
  runner 会按 spec 重建 source/transform chain/sink/hooks/circuit breaker；
  手工注入组件的 runner 保持调用方自有生命周期。checkpoint、DLQ 与 spec
  身份保持不变，无需重置。
- **teardown 重叠现在是可重试错误。** 上一代仍在停止时启动 pipeline 返回
  HTTP 409 `pipeline_stopping`（errors.Is 可识别的 `ErrRunnerStopping`）；
  scheduler 跳过该 trigger 且不把 pipeline 标记为 failed。
- **ParallelRunner：每代独立 done channel；Pause 先暂停运行中的子 runner
  再取消共享 context**，暂停的 pipeline 恢复时使用重建的 shard 运行时而非
  已关闭资源。bounded 内联启动在 Pause/teardown 开始后不再发起新 shard。
- **DAG executor：运行时组件（sources/transforms/sinks/breakers）每轮在
  专用锁下重建，所有 metrics/routing/checkpoint 读取安全快照**，修复 DAG
  重启与遥测采集并发时的 map 并发访问与已关闭组件竞态。DAG runner 现在
  可以反复 Start 而不会二次关闭 done channel。

### Fixed（snapshot_cdc 复合主键）

- **mysql_snapshot_cdc CDC 阶段为复合主键表填充 `Metadata.Key`。** 此前
  `snapshotCDCHandler.OnRow` 仅在表只有一列 PK 时才回退到 canal PK 列，因此
  复合主键表（以及快照阶段经 `skip_no_pk_tables` 跳过、resolvedPKs 持有
  pkKindNone 的表）发出的记录 `Metadata.Key` 为空；clickhouse sink 开启
  `pk_columns_from_metadata` 时整批拒绝：
  `requires Metadata.Key to be a non-empty JSON object for table
  "customer_close"`。CDC 阶段现在与 mysql_cdc 对齐：优先用快照解析键，
  再用 `pkColumnNames` 复合回退，键由 `metadataKeyJSONMulti` 构建（UPDATE
  优先 before-image）。已进 DLQ 的记录部署后可通过 DLQ replay 恢复。

### Tests

- `TestRunnerStopStartRebuildsRateLimiterRuntime`（Stop→Wait→Start 后写入
  超过 burst，0 failed/0 dlq）。
- `TestParallelRunnerCanStartTwiceAfterCompletion`、
  `TestParallelRunnerPauseResumeRebuildsRuntime`。
- `TestDAGRunnerWrapperCanStartTwiceAfterCompletion`、
  `TestDAGRunnerMetricsSafeAcrossRestarts`（`-race` 下 5 轮重启 + 并发
  metrics 采集）。
- `TestPipelineStartReturnsConflictWhilePreviousRunStops`（HTTP 409）、
  `TestTriggerPipelineSkipsRunnerStillStopping`（scheduler 跳过）。
- `TestSnapshotCDCCompositePKKeyDerivation`、
  `TestSnapshotCDCResolvedPKWinsOverCanalFallback`。
- `go test ./internal/etl/...` 全绿；pipeline/orchestrator/server/source/
  sink 包 `-race` 全绿。

### Evidence

- 以上单元 + race 套件；生产环境通过重建 producer pipeline（全新 runner）
  确认修复逻辑下 0 failed/0 DLQ。
- 残留：全新镜像 container e2e 受 `go mod download` 网络停滞阻塞；证据记录
  引用最后一次成功构建的镜像摘要。

## [v0.2.12-beta.15] — 2026-08-12 — CDC DELETE 主键修复（kafka → clickhouse）

### 修复（CDC 删除路由）

- **mysql_cdc 现在为每个 binlog 事件（INSERT/UPDATE/DELETE）填充 `Metadata.Key` 为 per-table 主键 JSON 对象。** 此前只有 mysql_snapshot_cdc 的 snapshot 阶段填充;CDC 阶段把 `Metadata.Key` 留空,导致 CDC 记录经 kafka → clickhouse 且开启 `pk_columns_from_metadata: true` 时,clickhouse sink 无法推导主键并 fallback 到静态 `pk_columns`(常见为 `id`),对主键非 `id` 的表(如以 `session_id` 为键的 `session` 表)报 `delete record missing primary-key column "id"`。修复后 CDC 记录携带 `{"session_id":"..."}`,sink DELETE 解析到正确列。CDC 路径也支持复合主键。
- **kafka source 的 Debezium 解析不再用 `source.event_id` 覆盖 `Metadata.Key`。** Debezium envelope 在 `source` 里携带的去重专用 `event_id`,beta.12 错误地把它提升为 `Metadata.Key`,覆盖了承载在 Kafka 消息 key 里的 per-table 主键 JSON 对象。per-table 主键现在正确地从 Kafka 消息 key(sink 从 `rec.Metadata.Key` 设置)恢复,`pk_columns_from_metadata` 在 Debezium envelope 路径上端到端可用。这是 kafka → clickhouse 上 `missing primary-key column` DELETE 失败的同一根因。

### Tests

- `TestMetadataKeyJSONMulti`(单列/复合主键、缺失/nil 主键、无列)。
- `TestPkColumnNames`(canal schema.Table 主键索引 → 列名)。
- `TestMysqlCDCHandlerFillsMetadataKey`(全 op 回归守卫)。
- `TestKafkaHandlerEnvelopeParsesDebeziumStyle` 更新,断言 per-table 主键 JSON 从 Kafka 消息 key 恢复(而非 event_id)。
- `go test ./internal/etl/...` 全部通过;`go vet` 干净。

### Evidence

- `bash hack/check-release-assets.sh` 通过。
- 容器级 DELETE-through-kafka e2e 待干净镜像 build(主机磁盘压力);修复通过覆盖全链路的单测验证:mysql_cdc 填 Metadata.Key → kafka sink 序列化为 msg.Key → kafka source 恢复 → clickhouse sink pk_columns_from_metadata 解析正确的 DELETE 列。

### Residuals

- BUG-1(mysql_batch 字符串主键游标)仍 queued。
- 主机磁盘/IO 压力导致本轮未能重建容器镜像;主机恢复后用 `docker build` 重建。

## [v0.2.12-beta.14] — 2026-08-12 — SQLite 读写分离 + 默认 retention（BUG-3）

### 修复（存储争用）

- **SQLite storage 后端现在使用独立的读连接池**，checkpoint 保存（热路径短写）不再排队在长 SELECT 查询（`ListPipelines`、`ListAudit`、health/metrics）后面。SQLite WAL 模式允许并发读不阻塞单写者；后端现在开 1 连接写池 + 4 连接读池，所有 `query`/`queryRow` 走读池。此前 `MaxOpenConns(1)` 把所有存储调用（checkpoint、DLQ、audit、spec、API 查询）串行到一个连接，任一慢查询都可能让 checkpoint 保存排队超过 30s commit deadline 并阻塞管道直到重启（BUG-3）。MySQL/PostgreSQL 后端（已 `MaxOpenConns(20)`）不受影响。
- **docker-compose 现在默认 `ETL_AUDIT_TTL=720h`（30 天）和 `ETL_RUN_HISTORY_TTL=168h`（7 天）。** janitor 此前默认禁用（TTL=0），audit_logs / run_history 无限堆积导致控制面 sqlite 膨胀直到 checkpoint 争用成为慢性病。新默认值让新部署的 db 保持有界。

### 文档

- 生产检查清单（`docs/quickstart.zh.md`）新增告警：多 streaming pipeline 或慢盘部署应使用 MySQL/PostgreSQL 控制面后端而非 SQLite，引用 BUG-3。

### Tests

- `TestStoreReadDBRoutesReads`、`TestStoreExecUsesWriteConn`：验证 SELECT 路由到 readDB、写始终用 writer。
- `go test ./internal/etl/...` 全部通过（含完整 sqlstore/sqlite 套件）。

### Evidence

- `bash hack/e2e-kafka-multitable-clickhouse.sh` 退出码 0 PASS（存储路径回归）。
- `bash hack/check-release-assets.sh` 通过。

### Residuals

- BUG-1（mysql_batch 字符串主键游标）仍 queued。
- 慢盘压测（模拟用户 688MB db + load 13）未在 CI 复现；修复通过路由逻辑单测 + WAL 读不阻塞写的原理验证。

## [v0.2.12-beta.13] — 2026-08-12 — CDC binlog 断裂恢复 + ClickHouse Date/YEAR 修复

### 新增（CDC 健壮性）

- **mysql_cdc / mysql_snapshot_cdc 现在检测 MySQL binlog 断裂（ERROR 1236）并按可配置策略恢复，不再无限重试。** 当 checkpoint 指向的 binlog 文件已不存在（被 `binlog_expire_logs_seconds` 清理、`PURGE BINARY LOGS` 或 `RESET MASTER`）时，canal 重连循环此前会对同一失效位点无限重试（`Read error (x13): canal disconnected: ERROR 1236 ...`）。新增 source 配置 `cdc_on_binlog_purged`：
  - `fail`（默认，fail-closed）：停止管道并抛出 `ErrBinlogPurged` 哨兵错误，等待人工重置 checkpoint —— 不静默丢数据。
  - `resume_from_current`：将 CDC 续读位点推进到 MySQL 当前 master 位点并继续。**失效 checkpoint 到现在之间的所有变更被丢弃**（显式 RPO 损失）。
  - `resnapshot`（仅 `mysql_snapshot_cdc`）：回退到 snapshot 阶段，从各表最后游标续读全量后重新进入 CDC。
  检测覆盖类型化 `*mysql.MyError{Code:1236}` 和用户可见文本变体（「Could not find first log file name in binary log index」、「Client requested source to start replication from position > file size」）。

### 修复（ClickHouse 类型处理）

- **`Date` 列**现在接受 RFC3339 / datetime 源值（`"2020-01-01T00:00:00+08:00"`），截断到日期部分，而非报 `parsing time "..." extra text: "T00:00:00+08:00"`。经 kafka envelope 往返的 MySQL `DATE` 被序列化成 RFC3339，clickhouse-go 驱动此前对 `Date` 列拒绝该格式。空串映射到 NULL（Nullable）或 epoch 日。
- **MySQL `YEAR` 列**现在映射到 `UInt16`（ClickHouse）/ `SMALLINT`（MySQL/Postgres/Doris），而非 `DateTime64`。`YEAR` 值如 `2026` 不是可解析的 datetime，原映射导致写入崩溃 `converting float64 to Datetime64 is unsupported`。

### Tests

- `TestIsBinlogPurgedError`、`TestParseBinlogPurgedPolicy`、`TestBinlogPurgedRecoveryResumeFromCurrent`、`TestBinlogPurgedRecoveryFail`、`TestErrBinlogPurgedIsSentinel`。
- `TestConvertClickHouseValueDateColumn`（RFC3339/纯日期/空格分隔/空串/垃圾串）。
- `TestConvertClickHouseValueEdgeTypes`（IPv4/IPv6/FixedString/Enum/LowCardinality）。
- `TestMapSourceTypeYear`（year/year(4) 全方言）。
- `go test ./internal/etl/...` 全部通过；`go vet` 干净。

### Evidence

- 容器级 binlog 断裂 e2e（`hack/e2e-binlog-purged.sh`）：mysql_snapshot_cdc 跑到真实 checkpoint（`mysql-bin.000001:1131`），停止，源端 `RESET MASTER`，重启；`fail` 策略在第 1 次重试（x1）就检测到 ERROR 1236 并以哨兵错误停止管道（对比此前的 x13 无限循环）。
- 容器级 snapshot_cdc -> Redpanda -> ClickHouse 含 YEAR/TIME/Date/datetime/decimal/tinyint(1) 源列：全部自动建表正确（`birth_year UInt16`、`work_time String`、`date_end Date`、`created_at DateTime64(3)`、`score Decimal(18,2)`、`active UInt8`），3 行写入零失败零 DLQ。
- `bash hack/e2e-kafka-multitable-clickhouse.sh` 退出码 0 PASS（回归）。
- `bash hack/check-release-assets.sh` 通过。

### Residuals

- BUG-3（sqlite `MaxOpenConns(1)` checkpoint 争用）仍 queued；binlog 断裂恢复缩小了 checkpoint 阻塞的影响面，但未修复单连接瓶颈根因。
- BUG-1（mysql_batch 字符串主键游标）仍 queued。

## [v0.2.12-beta.12] — 2026-08-11 — Kafka sink 输出 Debezium 风格 envelope

### 变更（envelope 格式）

- **kafka sink 现在写 Debezium 风格 envelope**，取代旧的 `{event_id,op,table,key,data,timestamp,column_types}`。统一 CDC 数据契约，下游可复用已有的 `debezium_cdc` transform 或任意标准 Debezium 客户端，真实源 schema 经 Connect schema fields 贯通。新 envelope：
  - `payload.before` / `payload.after`（行镜像；DELETE 带 `before`）
  - `payload.source`（db/table/ts_ms/event_id/binlog file+pos/offset）
  - `payload.op`（`c`=insert、`u`=update、`d`=delete）
  - `schema.fields[after].fields` 携带每列原始 MySQL COLUMN_TYPE（如 `varchar(32)`/`datetime`/`decimal(10,2)`），kafka source 还原进 `Metadata.ColumnTypes`，sink 经 `MapSourceType` 映射。
- **kafka source 解析新 Debezium envelope**（还原 op/before/after/source db·table·binlog 及 schema 中的列类型），同时仍接受旧 OpenETL envelope 作为回退，支持滚动升级。
- `mysql_snapshot_cdc` snapshot 阶段按表附带 `Metadata.ColumnTypes`（一次 `information_schema.columns` 查询），使 CDC → kafka 链路端到端携带真实源 schema。

### 修复

- `InferFromValues` 检查所有样本（而非只看第一个）：任一非空样本证伪数值/时间提示会让整列回退 String，`work_time` 有的行 `""`、有的行 `"[1,2,3]"` 时建成 String 而非 DateTime64。

### Tests

- 扩展 `TestKafkaSinkWriteSendsEnvelopeAndRecordsMetrics`：断言 Debezium payload（op/after/source.event_id/ts_ms）及 schema after.fields 携带 MySQL 列类型。
- 新增 `TestKafkaHandlerEnvelopeParsesDebeziumStyle`：从 schema 还原 op/db/table/binlog/列类型；旧 envelope 仍可解析。
- 扩展 `TestInferFromValues`（多样本提示安全）。
- `go test ./internal/etl/...` 全部通过；`go vet` 干净。

### Evidence

- 容器级两段式 `mysql:8.0 snapshot_cdc -> Redpanda -> ClickHouse 24.3`：源 `staff(work_time varchar(32))` 含 `""`、`"[1,2,3]"` 和真实时间范围；验证 kafka 消息为 Debezium 结构；自动建表 `work_time String, amount Decimal(18,2), created_at DateTime64(3), id Int32, name String`（全部来自源 schema，非值推断）；3 行正常写入，零失败零 DLQ。
- `bash hack/e2e-kafka-multitable-clickhouse.sh` 退出码 0 PASS（回归）。
- `bash hack/check-release-assets.sh` 通过。

### Residuals

- `mysql_batch` 字符串主键游标（BUG-1）无关。

## [v0.2.12-beta.11] — 2026-08-10 — 源表 schema 经 kafka 贯通;多样本字符串安全推断

### 新增（kafka -> clickhouse 类型错误的根治）

- **源列类型现在能贯穿 kafka 中转**。此前两段式管道（`mysql snapshot_cdc -> kafka -> clickhouse`）在 kafka 边界丢失了真实源 schema：snapshot 阶段不把列类型附到 record，kafka envelope 只序列化行数据。下游 sink 只能从样本值猜类型，导致建错列（如 `varchar` 的 `work_time` 含 `[1,2,3]` 或 `""` 被建成 `DateTime64(3)`，每条写入失败）。现在：
  - `mysql_snapshot_cdc` snapshot 阶段每张表查一次 `information_schema.columns`，把每列的 `COLUMN_TYPE` 附到 record 的 `Metadata.ColumnTypes`（CDC 阶段此前已通过 canal `RawType` 填充）。
  - kafka envelope 新增 `column_types` 字段（`map[string]string`）；kafka sink 序列化、kafka source 还原进 `Metadata.ColumnTypes`。
  - 消费 `Metadata.ColumnTypes` 的 sink（clickhouse auto-create/schema-drift、doris、mysql、postgresql）现在端到端拿到真实源 schema，`varchar`/`json`/`text` 源列建成 String，不再从值猜。
  - 不向后兼容（按要求）：envelope 格式变更；无 `column_types` 的旧 envelope 仍可解析（字段可选），但生产端和消费端应一起升级。

### 修复

- **`InferFromValues` 现在检查所有样本，而非只看第一个**。任一非空样本证伪数值/时间命名提示（如 `work_time` 有的行 `""`、有的行 `"[1,2,3]"`）会让整列回退 String。此前只看第一个样本，首行为空时建成 `DateTime64(3)`，后续 `[1,2,3]` 全部失败。这是上述 schema 贯通修复之下的值推断安全网。

### Tests

- 扩展 `TestKafkaSinkWriteSendsEnvelopeAndRecordsMetrics`：record 的 `ColumnTypes` 经 kafka envelope 往返。
- 扩展 `TestKafkaHandlerEnvelopeRestoresCDCSemantics`：envelope 的 `column_types` 还原进 `Metadata.ColumnTypes`。
- 扩展 `TestInferFromValues`：多样本提示安全（空+垃圾 -> String、空+真时间 -> DateTime、全数字 -> Decimal）。
- `go test ./internal/etl/...` 全部通过；`go vet` 干净。

### Evidence

- 容器级两段式管道（mysql:8.0 `snapshot_cdc` -> Redpanda -> ClickHouse 24.3）：源 `staff(work_time varchar(32))` 含 `""`、`"[1,2,3]"` 和真实时间范围；验证 kafka 消息携带 `column_types:{work_time:"varchar(32)",...}`；自动建表 `work_time String, amount Decimal(18,2), created_at DateTime64(3), id Int32, name String`；3 行全部正常写入（空 created_at -> epoch），零失败零 DLQ。
- `bash hack/e2e-kafka-multitable-clickhouse.sh` 退出码 0 PASS（回归）。

### Residuals

- `mysql_batch` 字符串主键游标不推进（ROADMAP BUG-1）；与本修复无关。

## [v0.2.12-beta.10] — 2026-08-09 — ClickHouse 时间类型字符串安全推断;DateTime 空串兜底

### 修复

- **自动建表不再把非时间文本建成 DateTime 列**。时间类列名提示(`_at`/`_time`/`date`/`timestamp` 等)此前对任意字符串值生效,`work_time` 列若含 `""`、`"[1,2,3]"` 等非日期文本会被建成 `DateTime64(3)`,每条写入都报 `parsing time "[1,2,3]" as "2006-01-02 15:04:05…": cannot parse`。现在 `InferFromValue` 仅当字符串可解析为时间时才采用时间提示(空串保留提示,空行在写入时兜底);hex/数组/垃圾文本回退 String。与 beta.9 的数值提示规则一致,覆盖 `_at`/`_time`/`date`/`timestamp` 系列命名。同样保护不带 ColumnTypes 的 Kafka/envelope 管道。
- **已有 DateTime/DateTime64 列写空串不再整批失败**。`convertClickHouseValue` 现在将空/空白字符串映射为 `Nullable(DateTime*)` 的 `NULL`、非 Nullable `DateTime`/`DateTime64` 的 epoch `1970-01-01 00:00:00 UTC`,与数值空串→0 规则一致。非空不可解析串(如 `"[1,2,3]"`)保持原样,驱动报错 → 进 DLQ(不静默丢数据)。
- 修复 `TestConnectorEvidenceManifestLoadsAndCoversProductionConnectors` 中脆弱的硬编码断言(manifest 记录数改为与当前 production connector 集合比较,而非硬编码 14)。

### Tests

- 新增 `TestInferFromValueTemporalHintRequiresParseableString`(typing):work_time `""` → DateTime64(3)、`"[1,2,3]"`/`"hello"` → String、可解析时间串保留提示,覆盖 ClickHouse/MySQL 方言。
- 新增 `TestConvertClickHouseValueEmptyStringToDateTime`(sink):空/空白 → epoch(DateTime/DateTime64)、→ nil(Nullable)、可解析串正常解析、垃圾串保持原样。
- `go test ./internal/etl/...` 全部通过;`go vet ./internal/etl/sink/...` 干净。

### Evidence

- 容器级(mysql:8.0 → ClickHouse 24.3,dev 镜像):源 `staff(work_time varchar)` 含 `''`、`'[1,2,3]'` 和真实时间串 → 自动建表 `work_time String` + `created_at DateTime64(3)`;3 行全部正常写入(空 created_at → epoch),零失败零 DLQ。
- `bash hack/e2e-kafka-multitable-clickhouse.sh` 退出码 0 PASS(回归)。

## [v0.2.12-beta.9] — 2026-08-09 — ClickHouse 自动建表参考源表元数据;字符串值不再被数值列名提示强转

### 修复

- **ClickHouse 自动建表优先使用源表真实 schema**:此前建表完全依赖采样值 + 列名启发式(`*_id` 后缀 → Int64),MySQL `varchar` 的 `request_id` 携带 hex 主键时被建成 Int64,每条写入都报 `converting string to Int64 is unsupported`。现在 `inferClickHouseType` 优先消费源声明类型(`Metadata.ColumnTypes`),仅在缺失/无法映射时回退到值+名字推断。`mysql_batch` 源为每条 record 附带驱动列类型(零额外查询),`mysql_cdc` 源附带 canal `RawType`(含 `unsigned` 修饰),此前仅 Debezium 路径携带的元数据现在覆盖本机 MySQL 源全链路。
- **字符串值不再被数值命名提示强转为数值列**:`InferFromValue` 的数值类命名提示(`id`/`*_id`/`is_*`/`deleted`/flag/amount…)仅当字符串可解析为数字时生效;hex/UUID 文本回退为对应方言字符串类型。空字符串保留提示(写入时按 0 处理)。同样保护不带 ColumnTypes 的 Kafka/envelope 管道。
- 新增测试:`TestInferFromValueNumericHintRequiresParseableString`(typing)、`TestInferClickHouseTypeDeclaredPriority`(sink)。

### Evidence

- `go test ./internal/etl/...` 全部通过;`go vet` 干净。
- 容器级(mysql:8.0 → ClickHouse 24.3,dev 镜像):自动建表 `request_id String`、`amount Decimal(18, 2)`、`created_at DateTime64(3)`、`user_id Int32`、`ORDER BY (request_id)`;两行 hex `request_id` 正常写入,零失败零 DLQ。
- `bash hack/e2e-kafka-multitable-clickhouse.sh` 退出码 0 PASS(回归)。

### Residuals

- `mysql_batch` 字符串主键游标不推进(`updateLastID` 仅支持数字类型),varchar 主键会造成无限重读循环。已登记为 ROADMAP BUG-1;需 any 类型游标 + checkpoint 格式变更。

## [v0.2.12-beta.8] — 2026-08-09 — ClickHouse 数值列空字符串按 0 写入

### 修复

- **空字符串不再导致整批写入失败**:MySQL/CDC 源中 varchar 空串映射到已存在的数值 ClickHouse 列时,原生驱动 `AppendRow` 报 `converting string to Int64 is unsupported`,整批失败;单行隔离只救回无空串的行,其余落入 DLQ。现在 `convertClickHouseValue` 对数值目标列(Int/UInt/Float/Decimal)遇到空/空白字符串统一按 0 处理(native 与 HTTP 写路径共用)。非数字垃圾字符串仍在 `AppendRow` 处报错并进 DLQ——不做静默数据替换。
- 新增单测 `TestConvertClickHouseValueEmptyStringToNumeric`:空串/空白 → 0(覆盖 Int64/UInt64/Nullable/LowCardinality/Float64/Decimal);垃圾字符串保持原样;正常数字解析无回归。

### Evidence

- `go test ./internal/etl/sink/` 通过;`go vet` 干净。
- `bash hack/e2e-kafka-multitable-clickhouse.sh` 退出码 0 PASS(重建镜像回归)。

### Residuals

- 空串→0 为 at-least-once 同步语义;需显式 NULL 语义的场景请在 sink 前加 `type_convert`/`validate` 转换。

## [v0.2.12-beta.7] — 2026-08-09 — ClickHouse sink 支持多表扇出(`table_template` + `pk_columns_from_metadata`)

### Added

- **ClickHouse sink 多表扇出**:`clickhouse` sink 新增 `table_template`(如 `ods_{table}`,支持 `{db}` 占位)与 `pk_columns_from_metadata`。单 Kafka topic 承载多表 CDC 时,一个 pipeline 即可扇出到多张目标表,补齐与 Doris sink 对齐的能力:
  - `table_template` 用每条记录 metadata 的 `{table}`/`{db}` 替换目标表名;模板引用缺失 metadata 时直接报配置错误,避免静默归并到错误表。
  - `pk_columns_from_metadata` 从 `Metadata.Key`(JSON object)推导每表主键;自动建表时每表 `ORDER BY` 使用各自的键(如 `ods_orders` ORDER BY order_id、`ods_users` ORDER BY user_no),表引擎为 `ReplacingMergeTree(_version)`。
  - 批内压缩、auto-create 的 ORDER BY、UPDATE 路由、DELETE 条件均按每表键生效;同一表在同批内主键集合变化时直接报错(不做隐式键混用)。
  - 未配置新字段时保持原有单表行为(静态 `table`/`pk_columns`/metadata 回退),向后兼容。
- 主键 metadata 解析抽为共享函数 `internal/etl/sink/metadata_pk.go`(Doris 与 ClickHouse sink 共用,Doris 行为不变)。
- 新增单测 `internal/etl/sink/clickhouse_table_template_test.go`:静态表/模板展开/回退/错误路径、配置解析、每表 metadata 主键、键集合变化拒绝、缺 key 拒绝、按每表主键压缩。
- 新增端到端 `hack/e2e-kafka-multitable-clickhouse.sh`:Kafka envelope 多表 → ClickHouse 扇出(异构自动建表 DDL、ReplacingMergeTree 吸收同键更新、流中自动补列、DELETE 走 mutation、checkpoint reset 重放吸收且业务键不膨胀)。
- 新增示例 spec `testdata/pipes-kafka-ch-multitable/kafka-multitable-to-clickhouse.yaml`;`docs/etl-config-schema.md` 增加 clickhouse sink 两个新字段说明。
- `docs/myduckserver-verification.zh.md`:MySQL → MyDuckServer 替代评估的可复现证据(三条 OpenETL 通道当前均不可用 + 引擎能力基线)。

### Evidence

- `go test ./internal/etl/sink/`(含新单测)与 `go test ./internal/etl/...` 全部通过;`go vet ./internal/etl/...` 干净。
- `bash hack/e2e-kafka-multitable-clickhouse.sh` 退出码 0 全部 PASS:两表扇出、异构 ORDER BY、FINAL 吸收同键 update、流中 DELETE、运行时补列、checkpoint reset 重放无重复膨胀。
- `bash hack/check-release-assets.sh` 通过。

### Residuals

- Kafka source 默认自 `newest` 消费(`initial_offset: oldest` 需显式配置),新 consumer group 默认跳过存量消息(已在示例 spec 标注;是否改为默认 `oldest` 属独立事项)。
- ClickHouse 多表路由仅 native 协议经 e2e 覆盖;HTTP 写路径共享同一路由(单测级),本轮未单独跑 e2e。

## [v0.2.12-beta.6] — 2026-08-08 — mysql_snapshot_cdc 输出 JSON 主键键，打通 kafka→doris/es 自动主键探测

### 修复

- **mysql_snapshot_cdc 不再输出空 `Metadata.Key`（重要）**：此前 snapshot 与 CDC 两个阶段生成的 record 从不写入 `Metadata.Key`，导致经 Kafka 中继后下游 doris/elasticsearch sink 的 `pk_columns_from_metadata` 拿到空字符串并报错 `requires Metadata.Key to be a non-empty JSON object`。修复：新增 `metadataKeyJSON` helper，把主键列名与值组装成 JSON 对象（如 `{"id":123}` / `{"audit_log_id":99}`），在 snapshot 路径用已解析的 `rpk.column`，在 CDC 路径优先查 `resolvedPKs[table]`、回退 canal 的 `e.Table.PKColumns`（覆盖 snapshot 被 skip 但 CDC 仍同步的无单列主键表）。insert/update 用 after-image，delete 用被删行，均携带主键。这让「本项目 source → kafka → 本项目 sink」全链路的自动主键探测真正可用，无需静态 `pk_columns`。

### 验证边界

- `go test -race -count=1 ./internal/etl/...` 全部包通过。
- 新增单测：`TestMetadataKeyJSON` 覆盖 int/string/bigint unsigned/空列/缺失值/nil 值等场景；`TestDorisMetadataKeyColumnsFromSnapshotCDCSource` 验证 doris sink 从 `{"address_id":12345}` 解析出 `[address_id]`。
- 全链路实证：`mysql_snapshot_cdc → kafka → kafka(envelope)` 后 rpk 捕获的 Kafka 消息 partition key 与 envelope `key` 字段均为 `{"id":1}`（修复前为空），正是 doris sink `pk_columns_from_metadata` 所需格式。
- 新增 `hack/e2e-snapshot-cdc-kafka-doris.sh` 脚本（本地 Doris BE 进入黑名单的环境性故障未能跑通，脚本逻辑与 `e2e-doris.sh` 对齐；BE 健康时可验证 snapshot dump 5 行 + auto-create `UNIQUE KEY(id)` + CDC upsert）。
- 13 脚本 / 14 记录 connector 认证套件在本发布 commit 重新执行通过，详见 `docs/connector-certification.md`。

## [v0.2.12-beta.5] — 2026-08-08 — mysql_snapshot_cdc unsigned 主键分类修复 + Kafka brokers 解析加固

### 修复

- **mysql_snapshot_cdc 无符号整型主键分类错误（严重）**：`pkKindForType` 先截掉列长度再匹配基础类型，但未截掉 `unsigned`/`zerofill` 后缀，导致 `bigint unsigned`、`int unsigned` 等无显示宽度的整型主键被误判为 `pkKindOrdered`（字符串游标）。后果：快照走字符串游标分页（`WHERE pk > '99'`），跨页时 `'100' < '99'` 字符串比较造成漏行/重复，且该路径禁用 MOD 分片，千万级表只能单线程扫描；多轮重跑叠加导致目标 topic 出现上亿重复消息。修复：截掉长度后额外截掉首个空格后的限定符，使 `bigint unsigned` → `bigint` → 数字游标；并新增 checkpoint 迁移桥，将历史 `last_strs` 中可解析为整数的字符串游标（如 `"99"`）回填到 `last_ids`，避免修复后从头重扫造成更多重复。
- **Kafka brokers 配置解析加固**：`stringSliceField`（preflight）与 `readStringSlice`（runtime）此前只在字符串标量分支解析 JSON 数组文本，未处理「切片元素本身是 JSON 数组文本」（如 `[]interface{}{"[\"redpanda:9092\"]"}`）与双层 JSON 字符串包裹两种形态，导致 sarama 把字面量 `["redpanda:9092"]` 当作单个 broker 地址拨号，报 `missing port in address`。修复：提取递归扁平化 helper 覆盖纯地址、JSON 数组、JSON 字符串包裹三种形态；preflight 路径保留空元素以便继续诊断 "empty partition field" / "empty column name"。

### 验证边界

- `go vet ./internal/etl/...` 通过；`go test -race -count=1 ./internal/etl/...` 全部 24 个包通过。
- 新增单测：`TestPKKindForType` 覆盖 `bigint unsigned`/`int unsigned`/`smallint unsigned` 等无宽度整型；`TestMigrateStringCursorsToNumeric` 覆盖 checkpoint 迁移桥；`TestStringSliceFieldFlattensNestedJSON`、`TestSourceConfigStringSliceNestedJSON`、`TestFlattenBrokerListText` 覆盖 brokers 解析。
- `CONTAINER_CLI=podman bash hack/e2e-snapshot-cdc-heteropk.sh` 扩展为含 `audit_id BIGINT UNSIGNED` 表（含 100/101 三位数 id，旧代码会卡死超时），修复镜像 16 条记录全写成功（records_written=16），buggy 镜像失败（超时 got=0）。
- 13 脚本 / 14 记录 connector 认证套件在本发布 commit 重新执行通过，详见 `docs/connector-certification.md`。

## [v0.2.12-beta.4] — 2026-08-08 — checkpoint 恢复 fail-closed + connector 认证证据门禁（beta）

### 新增

- **Connector 认证证据门禁**（`docs/connector-certification.md` 证据新鲜度清单）：新增 `internal/etl/server/evidence/connector-evidence.json` 证据清单，每个 production source/sink 记录绑定 certified commit/image、依赖版本、执行窗口、过期时间与 named cases；descriptor readiness 暴露 `e2e_evidence` 元数据。`hack/check-connector-evidence.sh` 支持 `-strict` 严格模式：未验证/过期记录或证据清单之后的 runtime/connector/script/workflow 变更均 fail。该门禁已接入 `main` push 与两个 release workflow，release 标签必须绑定到已认证 commit（或其仅更新证据清单/认证文档的后代）。
- **认证套件可重复性收口**：connector e2e 从共享 fixture 隔离为每脚本独立数据目录、重跑结果确定性修复、证据按 source ancestry 绑定，`docs(certification)` 记录 14 条 production 证据。
- **生产就绪审计文档**：`docs/PRODUCTION-READINESS-AUDIT-2026-07-26.zh.md` 记录 checkpoint/DLQ/UI/认证审计结论。

### 修复

- **checkpoint 恢复 fail-closed（PR-2.4.1）**：checkpoint storage 读取错误、损坏 JSON、未知 envelope version、缺失 envelope source 均使 linear/DAG pipeline 启动失败并保持可见 `failed`，绝不打开 source 或退化为空位点；legacy source position 继续兼容。
- **checkpoint 提交顺序（PR-2.4.2）**：`CheckpointForRecord` 不再产生 Kafka MarkOffset/Commit 或 PostgreSQL committedLsn/standby ack 副作用；durable Save 成功后才调用 external Ack；external ack 失败阻断后续 checkpoint 并 fail pipeline（允许安全 replay）；Kafka auto-commit 关闭；PG keepalive 不再误报 read-ahead 进度。
- **snapshot cursor 绑定 durable batch（PR-2.4.3）**：mysql_snapshot_cdc producer 不得在 checkpoint durable 前推进可丢失的 source cursor；linear/DAG 以完整 source batch 生成 checkpoint，numeric/string cursor 与 snapshot→CDC handoff 在 Save 后一致；缺失/非法 cursor、缺失 handoff 与 channel 结束 fail-closed。
- **source position 启动前校验（PR-2.4.4）**：合法 JSON 但语义损坏的 source position（缺字段、负 offset/page/cursor、topic/source mismatch、非法 LSN/phase）在 `Source.Open` 前 fail-closed；API/health 暴露稳定 `last_error_code`/`last_error_remediation`；WebUI pipeline detail/issues 面板展示 checkpoint remediation 并提供安全 retry 入口（不把 reset 当默认修复）。
- **Doris/Kafka 配置 preflight 与运行时契约收口**：Doris `table_template` 不再被误报为缺少静态 `sink.config.table`；`pk_columns_from_metadata: true` 现在从 Kafka envelope 的 JSON object key 推导复合主键，覆盖 batch compact、upsert、DELETE 和 auto-create DDL，标量 key 会给出明确 remediation；仅有 `debezium_cdc` transform 不再隐式绕过主键检查。
- **Kafka brokers 字符串数组兼容**：source/sink runtime、connection context 与 preflight 统一解析 `"[\"broker:9092\"]"` 形式的 JSON 字符串数组，同时保留真实 YAML 数组、普通单字符串和 IPv6 broker 兼容。
- **lookup 排除 DLQ 记录**：lookup/enricher 批量输出不再把已进 DLQ 的记录重新混入 batch（避免重放重复）。
- **UI 错误契约对账**：pipeline 创建/配置错误统一为结构化 error code + remediation，`dag_validation` 输出一致错误路径，WebUI 展示可操作修复建议。
- **preflight 多表 schema 边界显式化**：多表映射/宽表场景的 schema 校验边界更明确（`pipelines_preflight_test.go` 覆盖）。
- **connector descriptor 从 schema 派生**：descriptor 与 schema 单一来源，避免手工维护漂移（`ConnectorDescriptorConfigContractMatchesSchemaExactly`）。

### 验证边界

- `go vet ./internal/etl/... ./internal/logic/... ./internal/cmd/...` —— passed
- `go test -race -count=1 ./internal/etl/... ./internal/logic/...`（24 个包）—— passed
- `go test ./internal/etl/telemetry ./internal/etl/alert -count=1` —— passed
- `bash ./hack/check-release-assets.sh` —— passed
- `bash ./hack/check-connector-evidence.sh -strict -commit <release commit>` —— passed（release 重跑认证证据见 `docs/connector-certification.md`）
- 认证套件在 release commit 重跑：13 个脚本 / 14 条 production 记录全部通过（窗口见 `docs/connector-certification.md`）

## [v0.2.12-beta.3] — 2026-08-08 — Doris sink table_template 多表扇出 + kafka source format=envelope（beta）

### 新增

- **`doris` sink `table_template` 多表扇出**（已交付基线「Doris sink」的有界增强）
  - 单个 doris sink 现在可按记录 metadata 将一个混合多表的流路由到多张 Doris 表：新增 `table_template` 配置（如 `{table}` 或 `ods_{table}`），`{table}`/`{db}` 从 `record.metadata.table`/`record.metadata.database` 替换。这闭合了「kafka source（envelope，多表单 topic）→ doris（多表）」链路，此前需要为每张表单独建 sink。
  - `resolveTable` 改为返回 `(string, error)`：模板引用 `{table}`/`{db}` 但记录缺少对应 metadata 时硬报错（进 DLQ），绝不静默写到畸形表名。全部 4 个调用点（stream load / insert / delete / schema inputs）统一处理该 error。
  - `ValidateSchema` 在 `table_template` 模式下（`s.table==""`）跳过单表存在性预检（多表无法预检），依赖预建表或 `auto_create: true`。

- **`kafka` source `format: envelope` 在 plugin schema descriptor 中暴露**：kafka source 代码早已支持 `format: envelope` 解析 OpenETL CDC envelope 还原 INSERT/UPDATE/DELETE 语义与 Table metadata，但 schema descriptor 此前只暴露 `json`/`text`，导致 WebUI 无法配置。现已补齐 `envelope` 枚举项，WebUI（schema 驱动渲染）自动出现该选项。

### 残留边界

- **Doris Stream Load `LABEL_ALREADY_EXISTS`**：doris sink 的 stream load label = `hash(db.table|body)`，设计上用于幂等去重。当不同次写入的 body 字节完全相同时（如 e2e 重复跑同一条消息），Doris 会以 `LABEL_ALREADY_EXISTS` 拒绝该 load。当前 sink 对该响应的失败判定可能存在既有 bug（误报 written 成功），已登记为独立的有界增强后续处理。生产侧建议确保写入内容带版本/时间戳使 label 天然唯一。
- **`table_template` + `auto_create` + 异构主键**：未开启 metadata PK 时，单 sink 只有一个 `pk_columns` 配置，无法同时为不同主键的多张表 auto-create 正确的 Unique Key 表；开启 `pk_columns_from_metadata: true` 并提供 JSON object key 后，运行时可按表生成对应 Unique Key DDL。标量 key 仍需预建表或静态 `pk_columns`。

### 验证（本机收口）

- `go vet ./internal/etl/... ./internal/logic/... ./internal/cmd/...` —— passed
- `go test -race -count=1 ./internal/etl/... ./internal/logic/...`（30 个包）—— passed
- 单测：`internal/etl/sink/doris_table_template_test.go` 覆盖 `{table}`/`{db}`/字面量替换、模板优先于静态 table、模板引用缺失 metadata 硬报错、config 解析 —— passed
- 单测：`internal/etl/server/schema_test.go` 验证 kafka source format 枚举含 `envelope`、doris sink schema 含 `table_template` —— passed
- `hack/e2e-doris-table-template.sh`：kafka source（`format: envelope`，orders+users 两表混在一个 topic）→ doris sink（`table_template: "{table}"`），orders 表(`order_id BIGINT` PK) + users 表(`user_no VARCHAR` PK) 各 2 条正确路由，`records_read=4 records_written=4 failed=0 dlq=0` —— passed（Doris FE+BE 2.1.11 + Redpanda，实跑）

## [v0.2.12-beta.2] — 2026-08-08 — mysql_snapshot_cdc 全库异构主键快照 + Doris sink interpolateParams（beta）

### 新增

- **`mysql_snapshot_cdc` 全库异构主键快照**（已交付基线「MySQL snapshot+CDC」的有界增强）
  - `tables: ["*"]` 全库快照时，每张表从 `information_schema` 自动探测各自的单列主键，不再要求全局单一 `pk_column`（默认 `id`）。整型主键走数字游标（可配合 `shard_*` 哈希分片），可排序非整型主键（`VARCHAR`/`DATETIME`）走字典序字符串游标。
  - 新增 `pk_columns`（按表覆盖主键，如 `{orders: order_id, users: user_no}`）和 `skip_no_pk_tables`（显式列出的无单列主键表跳过而非报错）两个配置项。全库快照 (`tables:["*"]`）对无单列主键的表（复合主键或无主键）始终以 warning 跳过历史快照，CDC 阶段仍采集。
  - 向后兼容：旧的单表 `pk_column` 配置和旧 checkpoint（单表 `last_id`）照常工作；新增 `last_strs` 字段用 `omitempty`，不影响旧版本读取。

### 修复

- **`doris` sink DSN 加 `interpolateParams=true`**：绕开 Doris FE 2.1.11 在 MySQL 二进制 prepared 协议下 `information_schema` 查询（`tableExists`/`getExistingColumns`）触发 `Error 1105 NullPointerException`（`PlaceHolderExpr.toThrift`）的已知缺陷；改为客户端内插占位符，不再走服务端 prepared statement。

### 残留边界

- **快照分页过程中源表 DDL**：快照事务的 MVCC 保护数据一致性但不保护表结构（MySQL DDL 隐式提交）。快照读到一半时源表 DROP/RENAME 当前游标列会导致分页查询报错（此时 pipeline 进入 backoff 重试，不会静默产出脏数据）；这是 snapshot 类快照器（含 Debezium initial snapshot）的共性局限，后续作为独立的有界增强处理。
- 复合主键表仍只能跳过历史快照（单一 `WHERE col > ?` 游标无法表达复合键），CDC 阶段正常采集。
- 字符串游标路径（非整型主键）不支持 `MOD` 哈希分片。

### 验证（本机收口）

- `go vet ./internal/etl/... ./internal/logic/... ./internal/cmd/...` —— passed
- `go test -race -count=1 ./internal/etl/... ./internal/logic/...` —— passed
- 单测：`internal/etl/source/mysql_snapshot_cdc_pk_test.go` 覆盖自动探测/全局兜底降级/按表覆盖/复合主键跳过/全库跳过/类型分类 —— passed
- `hack/e2e-snapshot-cdc-heteropk.sh`：全库快照（`tables:["*"]`，无 `pk_column`），orders 表(`order_id BIGINT` PK) + users 表(`user_no VARCHAR` PK) 历史快照 + CDC 增量 INSERT，目标表行数与源一致，`records_read=7 records_written=7 failed=0 dlq=0` —— passed（MySQL 8.0 容器，实跑）

## [v0.2.12-beta.1] — 2026-08-06 — 轻量数仓场景 + Kafka CDC 中转链路（beta）

首个面向「轻量数仓」场景的 beta。新增 MySQL 业务库 → OpenETL-Go → Doris 的最简拓扑编排与批量建表工具，并补齐 Kafka 作为 CDC 中转链路所需的三项引擎能力。本轮工作为场景化交付，未绑定 `docs/ROADMAP.zh.md` 的 `PR-*` 门槛项；Kafka 中转链路已有单测与端到端 e2e 证据，但尚未完成认证级别的 crash/replay 对账，故标记 beta。

### 新增

- **轻量数仓（Lightweight DWH）编排与工具**
  - `docker-compose.lightweight-dwh.yml` + `docs/lightweight-dwh.md`：OpenETL-Go + Doris 两组件最简数仓拓扑（无 Kafka / 无 MinIO / 无 Airflow / 无独立 BI），含部署、建库、抽数 spec、源库不在宿主机/多源库/主键碎片化等常见调整与可选 Kafka 中转说明。
  - `hack/gen-doris-specs-by-table.sh`：针对主键高度碎片化的库，「一表一 spec」批量生成 `mysql_batch → doris` 离线抽数 spec（纯查询、无 binlog 依赖、按表序号错峰 cron）。
  - `hack/gen-doris-specs-grouped.sh`：同场景按真实主键分组生成 `mysql_snapshot_cdc → doris` spec，把上百张表收敛到「主键种类数」个 spec。
- **Kafka CDC 中转链路（mysql_cdc → kafka → mysql/doris）**
  - `kafka` sink 新增 `topic_template`（如 `cdc-{db}-{table}`），按记录 metadata 动态路由到各源表独立 topic，不再混写单一静态 topic。
  - `kafka` source 新增 `format: envelope`，解析 OpenETL 自家 envelope（`{event_id,op,table,key,data,timestamp}`），还原 INSERT/UPDATE/DELETE 语义，使中转链路下游（如 Doris / MySQL upsert+delete）表现与直连 CDC 一致。
  - `mysql_batch` source 补齐 `Metadata.Database`，让下游（`topic_template={db}-{table}`、table_mapping 路由、审计）能拿到源库名。

### 语义边界（Kafka 中转链路）

- **envelope 只携带 `Data`（后镜像），不携带 `Before`（前镜像）**。因此 MySQL CDC 的 update/delete 经中转后只有 after-image；依赖 `Before` 的下游 transform/sink（如用前镜像回填的 compact）在中转链路不可用。Doris / MySQL 的 upsert+delete 靠 `Data` 里的主键行，不受影响。
- **`topic_template` 模式跳过 sink 的 topic 校验/自动创建**，依赖 broker 端 `auto.create.topics.enable=true`（Redpanda 默认开启）或预建 topic；模板引用 `{db}`/`{table}` 但 record 无对应 metadata 时 `Write` 硬报错而非静默落到默认 topic。
- 默认仍是 **checkpointed at-least-once**；中转链路的重放边界与直连 CDC 一致。

### 健壮性修复（本轮新代码）

- `kafka` sink `topic_template`：占位符引用 `{db}`/`{table}` 但 metadata 缺失时返回硬错误（原先静默 fallback 到静态 topic，会把不相关表混进同一 topic）；`Open` 跳过 topic 校验时打 warning 日志，提示需开 broker auto-create 或预建 topic。

### 验证（本机收口）

- `go vet ./internal/etl/...` —— passed
- `go test ./internal/etl/source/ ./internal/etl/sink/ -count=1`（含 `-race`）—— passed
- 单测：`TestKafkaSinkTopicTemplateRoutesByMetadata`、`TestKafkaSinkTopicTemplateEmptyResolutionErrors`、`TestKafkaHandlerEnvelopeRestoresCDCSemantics`、`TestKafkaHandlerEnvelopeMalformedFallsBackToValue`、`TestMySQLBatchReaderFillsDatabaseMetadata` —— passed
- `hack/e2e-cdc-kafka-relay.sh`：MySQL CDC → Kafka(topic_template) → Kafka(envelope) → MySQL，覆盖 INSERT/UPDATE/DELETE 经中转后目标表与源一致 —— passed（Redpanda + MySQL 容器，实跑）

### 范围外 / 残余边界

- Kafka 中转链路**未做认证级 crash/replay 对账**（如 SIGKILL producer 中途、checkpoint reset 重放、consumer group rebalance），本轮仅覆盖 happy path 的 INSERT/UPDATE/DELETE 语义还原。完整认证列为后续 follow-up。
- `mysql_batch.Database` 的 e2e 覆盖由单测（sqlmock）保证；轻量数仓 `mysql_batch → doris` 路径未跑真实 Doris e2e（需外部 Doris 镜像）。
- 本轮工作**未挂到 `docs/ROADMAP.zh.md` 的 `PR-*` 门槛**，属于场景化交付；如需提升为认证链路，需补 roadmap 增量并完成对应 crash/replay 证据。
- 分布式（master-worker）仍为 beta / production-candidate；MaxCompute writer 仍未实现。

## [v0.2.11] — 2026-08-04 — Standalone production-ready 正式版（控制面 / 可靠性收口）

首个非 beta 正式版本。将 `v0.2.11-beta.*` 的控制面、可靠性、备份恢复、path contract 与运维工作提升为 **standalone production-ready** 正式发布。分布式（master-worker）仍为 **beta / production-candidate**，受 `PR-D1` 门槛约束；experimental connector（MaxCompute writer）仍未实现。

### Production-ready 范围（standalone）

- **PR-0 控制面持久化与安全默认值**（delivered）：API/内存/DB 一致；加密 spec restart/rollback；current/version/checkpoint 原子边界；scheduler prepare/commit 补偿；production fail-closed profile；CORS / trusted-proxy / 安全响应头；双端口 TLS 拓扑。
- **PR-1 易维护与安全**（delivered，含 1.3）：connection/settings secret envelope；migration conformance；backup/restore/upgrade/rollback runbook；retention janitor（DLQ/audit/run/task）硬上限、健康状态与失败告警。
- **PR-2 数据一致性**（delivered）：两条主推荐链路通过 crash / checkpoint-reset / sink-outage / DLQ-replay 对账，`silent_loss=0`：
  - `mysql_cdc__mysql_upsert` —— MySQL CDC → MySQL upsert（稳定 PK 吸收重放）。
  - `mysql_snap_cdc__ch_rmt` —— MySQL snapshot+CDC → ClickHouse ReplacingMergeTree（`pk_columns` + `_version`；查当前态需 `FINAL` 或物化）。
- **P5 运维与发布门槛**（delivered）：`/api/v2/health` 业务健康、CI production gate、`docs/ops-runbook.md`、`docs/release-checklist.md`、`docs/resource-baseline.md`。

### 语义（不变）

- 默认仍是 **checkpointed at-least-once**；sink ack 之后、checkpoint commit 之前的崩溃可能重放最后一个 batch，靠业务键 / upsert / RMT / 显式 deduplicate 吸收。
- PostgreSQL CDC `on_truncate` 默认 `error`；多 sink fanout 与 CDC → file/S3 默认拦截，需显式 `allow_unsafe`。
- 源 binlog 与 sink 不在同一分布式事务中；非原子 fanout 作为残余边界写入文档。

### 范围外 / 残余边界（未达 production）

- **分布式（master-worker）：beta / production-candidate。** 已交付认证 worker HTTP client、task generation/attempt/lease CAS ownership、stale-owner 409 fencing 与 bounded requeue（`PR-D1`），但 multi-master 与跨 worker 强一致性不在范围；`docker-compose.distributed.yml` 要求 `ETL_API_TOKEN`。
- **MaxCompute / ODPS**：仅注册 descriptor/config/schema/partition 校验与 preflight 拦截 writer-disabled pipeline；SDK 批量 writer、远程权限/表检查、DLQ/retry e2e 与生产成熟度未实现。
- **外部 storage backend e2e**（MySQL/PostgreSQL backup/restore conformance）：无凭据则 skip；SQLite 由单测 + 脚本认证。skip 的外部 backend 不计入该 backend 的生产认证。
- 分布式 multi-master 与跨 worker 强一致性仍不在范围。

### 验证（发布收口）

- `go vet ./internal/etl/... ./internal/logic/... ./internal/cmd/...` —— passed
- `go test -count=1 ./internal/etl/... ./internal/logic/...` —— passed
- `go test ./internal/etl/telemetry ./internal/etl/alert -count=1` —— passed
- `./hack/check-release-assets.sh` —— passed
- `go build .`（pure Go，含 Lua）—— passed

### 证据矩阵

| 项目 | 结果 |
| --- | --- |
| 代码门槛（vet / unit / health / assets） | passed |
| PR-0 控制面持久化与安全默认值 | delivered |
| PR-1 secret / migration / backup-restore / upgrade | delivered（含 1.3） |
| PR-2 path contract（主推荐链路） | delivered；e2e 脚本见 `docs/path-contract.md` |
| SQLite backup/upgrade conformance | passed（单测 + 脚本） |
| MySQL/PostgreSQL storage/backup | 无外部环境则 skip；非认证 |
| Distributed PR-D1（auth/fencing/requeue） | delivered（beta）；`e2e-distributed` 覆盖 fence/auth |

### 自 v0.2.11-beta.4 以来的增量

- fix(ui)：pipeline 版本 diff 只高亮变更行
- fix(docker)：重建前端并嵌入镜像 binary
- fix(ci)：将 binary 排除在 dockerignore 之外以修复 beta 镜像发布

## [v0.2.11-beta.4] — 2026-07-26 — Production-ready 控制面 / 可靠性 / 分布式 beta 收口

### 亮点

- **PR-0 / PR-1 控制面安全底座**：加密 spec restart/rollback、current/version/checkpoint 原子边界、scheduler prepare/commit compensation、production profile fail-closed、CORS/trusted-proxy/security headers、双端口 TLS topology；UI API token 改为页面内存语义。
- **PR-1.3 backup/restore/upgrade/janitor**：控制面 JSON 备份覆盖 11 类对象并对账；legacy SQLite 前向升级与失败阻止启动；retention janitor（DLQ/audit/run/task）含硬上限、health 状态与失败告警。
- **PR-2 主链路故障对账 + path contract**：`docs/path-contract.md` + `GET /api/v2/paths/contracts`；强制 path `mysql_cdc__mysql_upsert` / `mysql_snap_cdc__ch_rmt` 覆盖 happy / crash / checkpoint reset / sink outage+DLQ replay（silent_loss=0）。
- **P5 业务健康与发布门槛**：`/api/v2/health` 业务健康、CI production gate、`docs/ops-runbook.md` / `docs/release-checklist.md` / `docs/resource-baseline.md`。
- **PR-D1 Distributed worker 认证与 fencing（仍 beta）**：authenticated worker HTTP client、task generation/attempt/lease CAS ownership、stale-owner 409 fencing、有界 requeue；`docker-compose.distributed.yml` 强制 `ETL_API_TOKEN`。
- **连接器 / Transform 增量**：dbt transform Phase 1（postgres/duckdb）；`rest_source` 与 SaaS 模板连接器；distinct/sort/cast/coalesce/limit/skip/sample；Kafka source fetch 调优参数；typed auto_create / soft-delete 类型修复；streaming placement scale-out。

### 语义边界

- 默认仍是 **checkpointed at-least-once**；崩溃可能重放最后一批，靠业务键/upsert/RMT 吸收重复。
- PostgreSQL CDC `on_truncate` 默认 `error`；DAG 多 sink fanout 与 CDC→file/S3 默认阻断，需 `allow_unsafe`。
- Distributed 仍是 **beta / 非 multi-master**；MaxCompute writer 仍未实现。

### 验证（本机收口）

- `go vet ./internal/etl/... ./internal/logic/... ./internal/cmd/...`
- `go test -count=1 ./internal/etl/... ./internal/logic/...`
- `go test ./internal/etl/telemetry ./internal/etl/alert -count=1`
- `./hack/check-release-assets.sh`

### 证据矩阵（发布声明）

| 项 | 结果 |
| --- | --- |
| Unit + package tests | passed |
| Release assets pin / secrets | passed |
| SQLite backup/upgrade e2e | 见 Unreleased 历史证据（`hack/e2e-backup-restore-sqlite.sh` 等） |
| MySQL/Postgres storage/backup | 无外部环境时 skip，不记为 production 认证 |
| Path contract forced paths | 见 PR-2 e2e 脚本证据 |
| Distributed PR-D1 | beta；e2e-distributed 覆盖 fence/auth |

### Residual

- MaxCompute writer / 远程权限 / production maturity 未实现
- Distributed multi-master 与跨 worker 强一致不在本版本
- 外部后端 e2e 需凭据环境单独认证

## [v0.2.11-beta.2] — 2026-07-22 — UI 原型对齐与信息架构收口

### 亮点

- **管道列表**：全宽列表（去掉 master-detail 右栏）；hash 筛选；批量选择工具条；行操作右对齐；Start/Stop 在更多菜单。
- **新建向导**：`#/pipelines/new` 全页 6 步 + 摘要 + 草稿；e2e 跳过草稿恢复。
- **DLQ 闭环**：三栏布局；左侧管道筛选/仅积压/排序；右侧 Replay 确认面板（目标数/幂等/dry-run）；Lucide + aria-label。
- **管道详情**：写入语义/生命周期卡；**Logs** 页签（卡片式日志，非终端风格）；**Topology** 只读 DAG；调度在详情弹窗编辑；拓扑写入口只保留设计器。
- **IA 收口**：去掉列表「DAG+日志」复合弹窗；连接器目录合并内置矩阵；调度总览共用弹窗；减少重复编辑入口。
- **AppShell**：顶栏搜索/自动刷新/语言切换/重载锚点；扩展区仅 WASM 我的插件。

### 验证

- `npm --prefix web run build`
- `./hack/e2e-ui.sh` → **108 passed, 0 failed**

### Residual

- DAG 空画布模板、小屏表格信息行、截图刷新、多 run 历史深度。详见 `docs/UI-REDESIGN-TODO.zh.md`。

## [v0.2.11-beta.1] — 2026-07-21 — 任务型 Web UI 重构（P4 落地）

### 亮点

- 一级导航收敛为任务分组：**总览 / 运行 / 资源 / 系统**；「新建管道」成为一级主动作。
- **Designer/DAG 降级为高级编辑入口**（非删除）：日常创建走 Source → Transform → Sink 向导；多源/路由/扇出仍经同一 pipeline/DAG spec 的画布编辑。
- 统一管道健康视图：`healthy` / `degraded` / `failed` / `paused` / `scheduled` / `completed` 等，由运行态、lag、checkpoint、DLQ、最近错误共同派生；总览改为问题优先，不再用「running/总数」冒充健康度。
- Hash 可分享路由：`#/overview`、`#/pipelines`、`#/pipelines/new`、`#/pipelines/:id/:tab`、`#/issues`、`#/dlq`、`#/connections`、`#/connectors`、`#/designer` 等；刷新/直达不丢上下文。
- 新增问题中心、连接器目录（与 Connection 实例分离）、管道详情 tabs（Overview / Runs / Issues / Checkpoints / Spec）。
- DLQ 按 error class / DAG node 聚合；空 backlog 隐藏批量危险操作；replay 反馈剩余积压。
- 视觉 token：冷灰 canvas + 青绿主色；中英 i18n 覆盖新 IA；standalone 默认不突出 Workers，distributed 再展示集群入口。
- 设计基线文档：`docs/UI-REDESIGN.zh.md`、`docs/UI-REDESIGN-PROTOTYPE.html`。

### 验证

- `npm --prefix web run typecheck`
- `npm --prefix web run build`
- `./hack/e2e-ui.sh` → **107 passed, 0 failed**

### 边界

- 默认语义仍是 **at-least-once**；UI 不引入新的执行模型或独立 UI spec。
- P4 分步向导重组、部分 connector 字段级 remediation 与完整无障碍矩阵仍可继续收口（见 ROADMAP P4 子阶段）。

## [v0.2.10-beta.1] — 2026-07-14 — 可靠性认证与真实 WASM 插件链路

### P1：可靠性认证矩阵收口

- 统一线性 pipeline 与 DAG checkpoint envelope：绑定 source position、StateStore snapshot version 和 sink acknowledgement metadata；明确保持 at-least-once，而非跨系统事务。
- DLQ 持久化失败会阻断后续 checkpoint；sink commit metadata/state snapshot/checkpoint store 任一失败均不会静默推进 source position。
- 修复 Kafka offset `0` 未进入 checkpoint 的零值判断缺陷。
- 修复 checkpoint 节流后流转为空闲时，最后一个 sink-acknowledged batch 可能长期不落 checkpoint 的问题；pending boundary 现在由定时器以及 Stop/EOF 强制持久化。
- `allow_unsafe` 成为可执行 spec 字段：Kafka/CDC 写 file/S3 仍默认阻断，只允许测试并记录过 replay 重复边界的链路显式 opt-in。
- 新增 [可靠性认证矩阵](docs/reliability-certification.md)，并扩展 `hack/e2e-kafka.sh`、`hack/e2e-wide-table.sh`，覆盖普通 Kafka crash、broker restart、consumer group rebalance、offset replay、state restore 与 sink commit envelope。

### P2：真实 WASM 插件链路 E2E

- 新增真实 TypeScript transform fixture 和 `hack/e2e-wasm-plugin.sh`，验证真实 WASM 编译、ABI v1 manifest 安装、0/1/N 输出、secret config、错误入 DLQ、升级后 replay 和 restart reload。
- 新增带架构校验和的 compiler image：固定 esbuild 0.25.6、Extism JS PDK 1.6.0 和 Binaryen 130，并在构建期检查 `wasm-merge`/`wasm-opt`。
- 修正 Extism JS SDK bridge：使用当前 `Host`、`Config`、`Var` globals，启用 WASI、调用级配置更新、状态桥接和并发安全的 install/unload/exec。
- 修正服务端 transform-only 编译入口和公开文档：TypeScript 先经 esbuild 打包为 CommonJS，再使用当前 `extism-js input.js -i interface.d.ts -o output.wasm` CLI；source/sink 继续离线编译安装。
- 新增真实 WASM fixture/manifest/compiler 静态认证门闩；未完成独立故障/replay 证据的第三方插件仍保持 beta/dev-only。

### 验证

- `go test ./... -count=1`
- `go test -tags=extism ./internal/etl/plugin/pluginsystem ./internal/etl/server -count=1`
- `npm --prefix web/plugin-sdk run build`
- `npm --prefix web run build`
- `./hack/e2e-kafka.sh`
- `E2E_SKIP_BUILD=1 ./hack/e2e-wide-table.sh`
- `E2E_SKIP_BUILD=1 ./hack/e2e-lookup-state.sh`
- `./hack/e2e-wasm-plugin.sh`

## [v0.2.9] — 2026-07-13 — 多表映射同步、CDC 宽表链路、UI 场景入口、connection scope

### 亮点
- **多表 A→B 同步 + 表名映射**：
  - 管道级 `table_mapping` 支持 `template` / `rules` / `regex`，模板变量含 `{source_table}`、`{source_db}`。
  - 映射前保留 `_source_table` / `_source_database`。
  - `mysql_cdc` / `mysql_snapshot_cdc` 写入 `Metadata.Database`，便于限定库表映射与 `cdc_policy` 过滤。
  - snapshot checkpoint 在表映射后仍按源表名维护游标。
  - 新增 e2e：`hack/e2e-multi-table-map.sh` + `testdata/pipes-multi-table-map/`。
- **多表 binlog → 宽表**：
  - 生产候选路径：`mysql_cdc` + `cdc_policy` + `lookup` + rename/type_convert → ClickHouse 宽表。
  - 新增 e2e：`hack/e2e-mysql-cdc-wide.sh` + `testdata/pipes-mysql-cdc-wide/`。
- **两个核心场景的 UI 产品化**：
  - 向导新增推荐模板：多表库同步 + 表映射、CDC 宽表（lookup 补维）。
  - 向导可编辑 `table_mapping`，生成普通 pipeline YAML。
  - Connection Catalog / Wizard / DAG 表单按连接字段 vs 任务参数分流，文案更清晰。
  - Designer 工具栏文字标签、空态文案、管道/连接/DLQ/审计/WASM 空状态增强。
  - 修复 WASM Plugins 与 Workers 的 i18n 裸 key（中英文）。
- **扩展与运维包装**：
  - 官方飞书表格 source 插件样板：`web/plugin-sdk/examples/feishu-sheet-source/`（beta/dev-only）。
  - 轻量运行形态文档与 smoke：`docs/runtime-modes.md`、`hack/e2e-runtime-smoke.sh`。
  - descriptor/schema 字段 `scope` 标注，以及认证 kit 对插件样板的检查扩展。
- **数仓 ETL 残留证据**（主线已有能力一并纳入本版面）：
  - 关系型写入模式、生成列跳过、Debezium metadata PK、DAG 加载/DLQ 重放等相关 e2e 仍属发布面。

### 发布边界
- 默认交付语义仍是 **at-least-once**。生产链路请用 upsert、稳定业务键、版本列、ReplacingMergeTree 或显式去重吸收重放。
- MaxCompute/ODPS 在无真实环境写入/DLQ/replay 证据前保持 experimental。
- 内置 `feishu_sheet` 与飞书 WASM 插件样板在补真实环境故障注入前保持 beta/dev-only。
- 复杂多事实实时 merge / Flink 级宽表语义仍不在范围内；已认证宽表路径是事实流 + 维表 lookup（+ 可选 tumbling 聚合）。

### 验证
- `go test ./internal/etl/server ./internal/etl/pipeline ./internal/etl/source ./internal/cmd -count=1`
- `npm --prefix web run build`
- `./hack/pack.sh`（UI 已构建时可用 `SKIP_UI=1`）
- `bash hack/e2e-runtime-smoke.sh`
- `E2E_SKIP_BUILD=1 bash hack/e2e-multi-table-map.sh`
- `E2E_SKIP_BUILD=1 bash hack/e2e-mysql-cdc-wide.sh`
- Playwright UI 抽查：Wizard 模板、table_mapping 面板、WASM/Workers 中文 i18n

## [v0.2.8] — 2026-07-06 — lookup query-mode 认证、Plugin ABI v1 生产边界、Doris/UI 收尾发布

### 亮点
- **lookup query-mode 与状态恢复认证**：
  - 完成 lookup 异步 I/O 第一轮闭环，覆盖 query-mode、Redis-only cache gate、preflight/schema/spec 校验和 `hack/e2e-lookup-query.sh`。
  - 新增 lookup query fixture，覆盖成功命中、miss、timeout、lock-wait/replay 行为。
  - 新增 runner DLQ 上下文回归，确保 DLQ 写入失败不会静默推进 checkpoint。
- **Connector certification kit 扩展**：
  - 扩展 descriptor/schema/readiness/e2e evidence/组件文档一致性认证。
  - 补 MySQL、ClickHouse、Kafka、S3/File 生产候选证据，并继续增强 Doris 持续认证。
  - 认证文档新增插件 ABI 规则和生产插件准入 gate。
- **Plugin ABI v1 生产边界**：
  - 在 `internal/etl/plugin/pluginsystem` 统一插件名、kind、manifest 校验。
  - `/api/v2/plugins/install` 支持可选 Plugin ABI v1 `manifest` 字段，显式 manifest 会在写入/加载 WASM 前校验。
  - 插件元数据持久化 ABI、最低运行时版本、manifest JSON 和 `manifest_validated`。
  - `/api/v2/plugins` 与 `/api/v2/plugins/schema` 暴露当前 `plugin_abi` 合约。
  - TypeScript SDK 导出 ABI 常量、manifest 类型和 `definePluginManifest`；VIP 示例插件同步声明 manifest。
  - 新增 `docs/plugin-abi-v1.md`，记录 manifest 形状、兼容矩阵、deprecation policy 和认证边界。
- **Doris 生产候选认证增强**：
  - `hack/e2e-doris.sh` 改为独立 MySQL source 端口，并覆盖 MySQL CDC -> Doris 与 MySQL snapshot+CDC -> Doris。
  - 补 restart/replay 证据：app restart 后继续消费、checkpoint reset replay 吸收、schema drift add-column、Doris BE outage -> DLQ -> 恢复后 replay。
- **Phase 1 验证与 UI 产品化收尾**：
  - 修复 PostgreSQL CDC e2e 中 MySQL client host 口径。
  - Wizard transform chain 完成增删、类型切换、排序、逐阶段 dry-run 和 partial error 阶段定位。
  - UI e2e 覆盖 transform-chain 控件，保持 99 项通过。
- **运行打磨**：
  - 补分布式 worker label HTTP e2e 覆盖。
  - 补日志回归测试。
  - 刷新内嵌 UI 资产和发布版本元数据。

### 发布边界
- Plugin ABI v1 基础设施可作为生产扩展边界使用；单个第三方插件只有在具备 manifest、文档、测试和运行证据后才可声明 production-certified。
- Feishu/Lark 电子表格插件集成已写入 roadmap，作为下一步官方插件样板；现有内置 `feishu_sheet` source 在补更多真实环境证据前仍保持 beta。
- 默认交付语义仍是 at-least-once；生产建议继续依赖 upsert、稳定业务键、版本列和 sink 侧 replay 吸收策略。

### 验证
- `go test ./internal/etl/plugin/pluginsystem ./internal/etl/server ./internal/etl/storage/... -count=1`
- `go test ./internal/etl/... ./internal/cmd -count=1`
- `go test ./... -count=1`
- `npm --prefix web/plugin-sdk run build`
- `npm --prefix web run build`
- `SKIP_UI=1 ./hack/pack.sh`
- `CONTAINER_CLI=podman ./hack/e2e-ui.sh` — 99 passed, 0 failed
- `git diff --check`

## [v0.2.7] — 2026-07-03 — Debezium CDC preflight 修复、enricher 异步 I/O 增强、Phase 1 数仓 ETL 场景闭环

### 亮点
- **Debezium CDC preflight 修复**：新增 `hasDebeziumCDCTransform()` 辅助函数；`checkRelationalSinkConfig` 和 `checkDorisSinkConfig` 在检测到 `debezium_cdc` transform + `auto_create: true` / `pk_columns_from_metadata: true` 时，跳过静态 `table` 和 `pk_columns` 必填检查；对 CDC 管道抑制 `pk_columns` recommendation。
- **enricher 异步 I/O 增强**（Phase 1 "异步 I/O 维表查询增强"）：
  - `concurrency` / `max_in_flight` 并发控制 + `BatchTransform` 实现 batch 内并行。
  - `max_retries` / `retry_base_ms` 指数退避重试（仅 transient 类错误：HTTP 429/5xx、网络超时）。
  - HTTP 429 `Retry-After` 响应头在重试时优先使用服务端要求的退避时间。
  - 显式失败分类：HTTP 429/5xx → `transient`、401/403 → `auth`、其他 4xx → `data`。
  - 完整 `TransformMetricsProvider`：10 个计数器（processed/hits/misses/cache_hits/cache_misses/timeouts/retries/errors/succeeded/in_flight）。
  - SQL mode 现在也受 `timeout_seconds` context deadline 保护（之前仅 HTTP mode 有独立超时）。
  - 新增 `hack/e2e-enricher.sh`，覆盖 4 个场景：happy path、429+Retry-After 重试、timeout→DLQ、batch partial failure→DLQ。
- **Phase 1 数仓 ETL 场景闭环**完成交付：
  - pre_write action（MySQL/PostgreSQL sink：delete/truncate/truncate_partition + 参数化 condition）。
  - map_fields transform（声明式枚举/码值映射）。
  - Post-Commit Trigger（通过 `schedule.type: dependency` 实现 CDC→重算）。
  - increment batch_mode（MySQL/PostgreSQL 累加写入模式）。
  - extract transform（正则 `pattern`+`group` 提取 + `template` 拼接）。
  - feishu_sheet source（OAuth2 client_credentials + 飞书表格拉取）。
  - HTTP source OAuth2 client_credentials 认证增强。
  - Connection 配置职责收束（behavior 字段 deprecation warning+向后兼容）。
  - Sink 元数据驱动列集：生成列自动跳过 + `pk_columns_from_metadata` Debezium key PK 推导。

### 验证
- `go test -count=1 -run TestRunPreflight ./internal/etl/server/`
- `go test -count=1 -run TestEnricher ./internal/etl/transform/`
- `go test ./internal/etl/transform/ ./internal/etl/server/ ./internal/cmd -count=1`
- `go vet ./internal/etl/... ./internal/cmd`
- `E2E_SKIP_BUILD=1 ./hack/e2e-enricher.sh` — 4 场景通过
- `go build -buildvcs=false ./...`

## [v0.2.6-beta-2] — 2026-07-01 — 运行时调度接入 Server

### 亮点
- 将已存在的 `orchestrator.Scheduler`（cron/periodic/dependency 调度引擎）接入 `Server.StartAll`，使得延迟调度的 pipeline 不再在启动时立即执行，而是注册到调度器，由调度器在指定时间触发。
- `Server` 结构体新增 `s.scheduler` 字段，在 `NewServer` 中初始化；`StartAll` 遍历所有 pipeline，对有延迟 schedule 的调用 `s.scheduler.RegisterExecutor(id, runner, sched)`，然后 `go s.scheduler.Run(ctx)`。
- 所有运行时 API 路径（create、update、import、schedule PUT/DELETE、pipeline delete）都会在操作同时注册或注销调度条目，无需重启。
- 新增 `schedulerScheduleFor` 辅助函数，将 `depends_on` 中的 pipeline 名称解析为稳定 ID，确保依赖调度在内部使用 ID 作为 key 时仍能正确触发。
- 重构 `Scheduler` 接口从 `*DAGExecutor` 改为 `pipeline.RunnerInterface`，线性 Runner、ParallelRunner、DAGRunnerWrapper 均可被调度。
- 新增集成测试覆盖：cron schedule 在启动时不立即执行（状态为 `scheduled`）、periodic schedule 真正触发 runner。

### 验证
- `go test ./internal/etl/... ./internal/cmd -count=1`

## [v0.2.6-beta-1] — 2026-07-01 — Phase 1 收尾：connector preflight 全面补齐与连接上下文闭环

### 亮点
- 把 Phase 1（可信同步与轻量汇聚 MVP）剩余的 preflight 缺口收齐：为全部内置 source/sink 补第一版静态字段级 remediation 和真实远端 reachability 检查，preflight 不再只覆盖 schema validator，避免非法配置静默回退默认值后才在运行时暴露为行为差异。
- Source 侧补独立 preflight：Kafka（broker metadata、topic/partition 存在性）、MySQL CDC / snapshot+CDC（静态字段、shard、`start_from`、远端连接/权限/binlog/表）、MySQL batch（`table|query`、cursor column、表/列存在）、PostgreSQL CDC（静态字段、`wal_level=logical`、replication role、publication/slot）、File（`path`/`format`/CSV delimiter、可解析性）、HTTP（`url`/method/pagination、首个分页 sample、auth、JSON 响应、`result_key`）。
- Sink 侧补字段级 static preflight 和真实远端检查：File/S3（`format` 白名单、显式 `endpoint`/`bucket`、retry 非负、bucket reachability）、MySQL/PostgreSQL（`batch_mode`、upsert `pk_columns`、`schema_drift`、`ddl_policy`、`sslmode`、目标表/列 metadata、DDL preview）、ClickHouse（`protocol`、`source_dialect`、`optimize_interval_sec`、`compression`、`version_column`、目标 schema、DDL preview）、Doris（`write_mode`、Stream Load `format`/`scheme`/`timeout`、Unique Key metadata、DDL preview）、Kafka（`compression` 白名单、`retry_backoff_ms`、topic metadata、`auto_create_topic` 降级）、Elasticsearch/OpenSearch（`hosts`/`index`/`chunk_size`/retry 参数，运行时拒绝空值隐式回退 localhost）、MaxCompute/ODPS（endpoint/project/table/access key、partition 冲突、`columns` 类型，真实远端走现有 `maxcompute-preflight`）。
- PostgreSQL CDC source 重写 preflight 和 readiness：静态失败时不继续远端探测，避免首跑 validate 被连接错误掩盖真正缺失字段；新增 `hack/e2e-postgres-cdc.sh` 覆盖 insert/update/delete -> MySQL upsert/delete，以及 stop 后通过保留 replication slot 在 restart 后继续消费。
- Source/Sink runtime 配置补常见数组形态兼容：Kafka `brokers`、MySQL/PG CDC `tables`、MySQL batch `columns`、ES `hosts`、各 sink `pk_columns` 现在同时接受 `[]any` 和 `[]string`，避免 UI/API 生成的数组字段被静默忽略。
- 首次任务向导把 `batch_size` / `checkpoint_interval_sec` / `dlq.enable` 提升为可见的 Runtime safety 表单控制，并修正 preflight / saved-connection recommendation Apply 的状态闭环：顶层运行参数现在写入 wizard 状态源，与 YAML sync 和生成 spec 保持一致。
- Connector readiness 暴露 source 侧 `remote_preflight` gate 和 sink 侧真实 Open + schema metadata 证据；缺少远端检查的 connector 会在 readiness guidance 中显式暴露缺口，不再隐式标 pass。
- 组件文档事实源补齐 PostgreSQL CDC source、Elasticsearch sink、MaxCompute sink 三页，覆盖 descriptor/schema/preflight/readiness/maturity 一致性。

### 边界与不做
- 本迭代只收尾 preflight、连接上下文和 runtime safety 表单，不新增 connector、不改变 transform 执行语义、不引入通用 SQL planner 或 Flink 兼容层。
- MaxCompute/ODPS sink 在没有真实环境 DLQ/replay/e2e 证据前 maturity 继续保持 experimental/beta，不提升 production。
- DAG DLQ replay 当前不支持的行为继续在 API/UI/文档中显式可见。

### 验证
- `podman run --rm -v "$PWD:/workspace" -v openetl-go_go-cache:/go -v openetl-go_go-build-cache:/root/.cache/go-build -w /workspace etl-go-dev:latest sh -c 'go test ./internal/etl/server -count=1'`
- `podman run --rm -v "$PWD:/workspace" -v openetl-go_go-cache:/go -v openetl-go_go-build-cache:/root/.cache/go-build -w /workspace etl-go-dev:latest sh -c 'go test ./internal/etl/source ./internal/etl/sink -count=1'`
- `podman run --rm -v "$PWD:/workspace" -v openetl-go_go-cache:/go -v openetl-go_go-build-cache:/root/.cache/go-build -w /workspace etl-go-dev:latest sh -c 'go test ./internal/etl/... ./internal/cmd -count=1'`
- `npm --prefix web run build`
- `SKIP_UI=1 ./hack/pack.sh`

## [v0.2.5] — 2026-07-01 — 首次任务闭环、Redis 状态约束与 MaxCompute sink

### 亮点
- 将 `0.2.5-beta.1` / `0.2.5-beta.2` 的 AI context pack、受控 DAG 生成、组件文档和保存连接上下文能力收敛为正式版。
- 首次任务向导和 DAG 编辑器继续生成普通 pipeline/DAG spec，不引入专用执行路径；UI 展示 validate/preflight、field issue、readiness、guidance、recommendation 和 DDL preview，并支持对 preflight 推荐配置执行 Apply。
- 保存连接 context 扩展到 source/sink 双向：file/HTTP/demo sample、MySQL/PostgreSQL schema、Kafka topic/partition、MySQL/PostgreSQL/ClickHouse/Doris/Elasticsearch/Kafka sink 目标元数据，以及 File/S3/local-fallback 输出 target、prefix、format、可写或 bucket 存在性提示。
- 明确 runtime state/cache 与 SQL metadata storage 分离：Redis 是内置 state/cache 能力的唯一运行时后端；未配置 Redis 时，依赖缓存/状态的 lookup/enricher/deduplicate/window/join 配置会在 validate/preflight 阶段阻断，SQLite/MySQL/PostgreSQL 只作为 checkpoint、DLQ、audit、pipeline spec、worker/task 等持久化存储。
- MaxCompute/ODPS sink 从 writer-disabled 合约推进到 SDK-backed batch tunnel writer、远端表/分区/权限 preflight、错误分类、sink-local retry/backoff 和 metrics；由于仍缺真实 MaxCompute 环境的 DLQ/replay/e2e 证据，maturity 继续保持 experimental/beta 边界，不提升 production。
- Connector readiness 和 preflight recommendation 进入 API/UI：用户能在启动前看到 maturity gate、schema/preflight 缺口、幂等与 replay 建议、字段级 remediation 和安全修复动作。
- 继续清理 roadmap/spec 中偏 Flink 流计算平台的内容，保持项目定位在轻量、自托管、Source -> Transform -> Sink 的 CDC/ETL 同步、清洗和汇聚运行时。

### 验证
- `podman run --rm -v "$PWD:/workspace" -v openetl-go_go-cache:/go -v openetl-go_go-build-cache:/root/.cache/go-build -w /workspace etl-go-dev:latest sh -c 'go test ./internal/etl/server -count=1'`
- `podman run --rm -v "$PWD:/workspace" -v openetl-go_go-cache:/go -v openetl-go_go-build-cache:/root/.cache/go-build -w /workspace etl-go-dev:latest sh -c 'go test ./internal/etl/... -count=1'`
- `podman run --rm -v "$PWD:/workspace" -v openetl-go_go-cache:/go -v openetl-go_go-build-cache:/root/.cache/go-build -w /workspace etl-go-dev:latest sh -c 'go test ./internal/cmd -count=1'`
- `npm --prefix web run build`
- `./hack/pack.sh`
- `CONTAINER_CLI=podman ./hack/e2e-ui.sh` 当前回归已覆盖 93 个通过项；新增跨模板 saved-connection recommendation Apply 断言被撤回，不作为本次 release gate。

## [v0.2.5-beta.1] — 2026-06-29 — AI context pack 与受控 DAG 生成

### 亮点
- 新增由 connector descriptor、插件 schema、maturity metadata、组件文档、产品边界、DAG 规则、示例和常见错误生成的 AI context pack。
- 新增 `GET /api/v2/ai/context`，并将 `POST /api/v2/ai/generate` 改为使用 context pack，不再依赖硬编码 prompt；生成结果返回 `context_pack_version`、`validation` 和 `review`。
- AI review 会标记缺失必填字段、secret 确认、experimental/dev-only 成熟度、CDC 写 append sink 的重放风险、MaxCompute/ODPS writer-disabled、DDL apply、脚本 transform 和未启用 DLQ 等问题。
- DAG 编辑器 AI 面板会在应用到画布前展示 validation 状态、缺失字段、风险、确认项，以及当前 YAML 与生成 YAML 对照。
- 首次任务向导的 transform chain 支持增删、排序、切换 transform 类型和逐阶段 dry-run，同时仍生成普通 `transforms` 数组。
- 在 `docs/components/` 下补齐第一批核心 production-candidate source/sink/transform 组件文档，包含用途、字段、record 形态、checkpoint/DLQ/幂等边界、示例和证据。
- 更新 API/OpenAPI/Quickstart 文档和内嵌 UI 资源，明确 AI 辅助生成不能绕过 validate/preflight 和人工确认。

### 验证
- `npm --prefix web run build`
- `go test ./internal/etl/server ./internal/etl/transform -count=1`
- `podman run --rm -v "$PWD:/workspace" -v openetl-go_go-cache:/go -v openetl-go_go-build-cache:/root/.cache/go-build -w /workspace etl-go-dev:latest sh -c 'go test ./internal/etl/server ./internal/etl/transform -count=1'`
- `./hack/e2e-ui.sh` — 92 passed, 0 failed
- `./hack/pack.sh`

## [v0.2.4-beta.1] — 2026-06-29 — 连接上下文与 schema introspection

### 亮点
- 新增 `GET /api/v2/connections/{name}/context`，返回保存连接、connector descriptor、推荐调度/batch/checkpoint 参数，以及尽力而为的 source introspection。
- Source introspection 第一版覆盖 file/HTTP/demo 采样、MySQL/PostgreSQL database/table/column/primary key 元数据、Kafka topic/partition 元数据。
- 首次任务向导支持选择保存的 source/sink 连接，展示健康状态、schema/sample/topic/table 上下文，并生成带 `connection` 引用和推荐 batch/checkpoint 参数的普通 spec。
- DAG 编辑器节点属性支持展示保存连接 context，同时保持 DAG spec 使用现有 `connection` 字段。
- 更新 API 文档、OpenAPI metadata、内嵌 UI 资源，并扩展 UI e2e 的保存连接上下文覆盖。

### 验证
- `go test ./internal/etl/server -count=1`
- `web/` 下执行 `npm run build`
- `./hack/pack.sh`
- `./hack/e2e-ui.sh` — 92 passed, 0 failed

## [v0.2.3-beta-1] — 2026-06-27 — 首次任务 UI 与运行参数

### 亮点
- React UI 新增首次任务向导，覆盖数据库同步、Kafka 明细/聚合、Debezium CDC 同步、Kafka 报文解析、文件/HTTP 落地。向导生成普通 pipeline spec，YAML 仍作为可审计事实源。
- 向导支持由 schema 驱动的 source/sink/transform 配置表单、生成 YAML 编辑、YAML 回填表单、transform dry-run、validate + preflight，以及创建后启动。
- DAG 编辑器支持 YAML 与 canvas/form 往返、validate + preflight 操作，并结构化展示错误、warning、preflight issue、field issue、修复建议和 DDL preview。
- 后端新增 runtime CLI flags，覆盖配置文件、本地 data/log/plugin/schema/spec 目录、HTTP 与 ETL API 绑定地址、storage、TLS、API token、audit、日志格式，以及 standalone/master/worker 运行角色。运行配置优先级明确为 CLI flags > 环境变量 > 配置文件 > 内置默认值。
- 新增 `hack/container-cli.sh` 统一检测 Podman/Docker，并同步更新 e2e 脚本和文档中的容器运行时选择。

### 验证
- `go test ./internal/cmd ./internal/etl/server ./internal/etl/sink`
- `go run . --help`
- 非法 `--role` 启动前失败检查
- `E2E_SKIP_BUILD=1 ./hack/e2e-ui.sh` — 88 passed, 0 failed

## [v0.2.3-beta] — Doris 验证与调度约束

### 亮点
- 收紧 Doris sink 合约并补真实 FE/BE 验证：`ddl_policy` 默认改为 `reject`，schema validation 会校验目标表存在性、字段兼容性、Unique Key 与 `pk_columns` 是否一致，`ddl_policy=apply` 只允许安全的 add-column 变更。
- 修正 Doris 2.1 写入和 DDL 细节：Stream Load label 改为确定性生成，JSON/CSV header 显式设置，错误按 retry/DLQ 语义分类，auto-create 要求稳定主键，生成的 Unique Key DDL 使用 Doris 兼容的列顺序和类型推断。
- 新增 `hack/e2e-doris.sh` 并纳入 `hack/e2e-all.sh`；脚本支持 Podman 或 Docker，使用官方 Doris FE/BE 2.1.11 镜像验证 MySQL batch -> Doris 的 Stream Load JSON、Stream Load CSV、MySQL insert fallback、auto-create Unique Key、decimal 推断和零失败记录。
- 增加 source 绑定的调度元数据：source descriptor 暴露 `supported_schedules` 和 `default_schedule`，spec 会回填默认调度，并拒绝不支持的 `schedule.type`，同时校验 `cron`、`periodic`、`dependency` 的必填字段。
- DAG 编辑器会加载 connector descriptor，按当前 source 集合过滤 schedule 类型，支持 dependency schedule，并在切换 source 后重置不再支持的调度选择。

### 验证
- `CONTAINER_CLI="${CONTAINER_CLI:-$(command -v podman || command -v docker)}"; "$CONTAINER_CLI" run --rm -v "$PWD:/workspace" -v openetl-go_go-cache:/go -v openetl-go_go-build-cache:/root/.cache/go-build -w /workspace localhost/etl-go-dev:latest sh -c 'go test ./internal/etl/...'`
- `web/` 下执行 `npm run build`
- `E2E_SKIP_BUILD=1 ./hack/e2e-doris.sh`

## [v0.2.1] — Pipeline 编排口径收敛与连接复用

### 亮点
- 移除独立宽表 preview API 和专用前端页面。明细宽表与聚合表场景统一通过普通 pipeline/DAG 编排表达，由 source、transform、state 和 sink 组合实现。
- 为线性 pipeline spec 和 DAG node 增加 `connection` / `connection_ref` 引用能力，可以把账号、地址等共享连接配置放入连接目录，任务级 table、topic、query 等字段继续保留在 spec 内。
- 重整英文和中文 README，收敛为快速开始、最小 spec、连接复用、编排式宽表汇聚、连接器能力面、运行模型和文档入口，避免把“已注册能力”误读成“独立产品模块”。

### 验证
- `go test ./internal/etl/server ./internal/etl/pipeline ./internal/etl/orchestrator`
- `web/` 下执行 `npm run build`

## [v0.2.0] — Pipeline 编排与可靠性正式版

### 亮点
- 修复 React 生产 bundle 中 routed page 因运行时未定义变量导致的前端空白页回归，并刷新 Go 服务内嵌的 `resource/public` 产物。
- 新增围绕 Kafka 事实流、维表 lookup、tumbling 聚合和 ClickHouse 输出的 pipeline 编排路径，并补齐编排预览、Connections、Schedules 等 UI 入口。
- 新增 DLQ 稳定 ID replay/delete 流程，补强状态化 transform 指标，并为 deduplicate、lookup、join、window 等状态路径引入 state/checkpoint envelope。
- 收束 connector/source/sink/transform/storage/plugin 成熟度口径，按 beta / production-candidate / production-ready 边界表达能力，避免把“已注册”误读为“生产承诺”。

### 编排验证
- 新增 `hack/e2e-wide-table.sh`，基于 Docker 编排 Redpanda + MySQL + ClickHouse。
- 覆盖 Kafka -> lookup -> ClickHouse 明细 pipeline、Kafka -> deduplicate -> lookup -> tumbling aggregate -> ClickHouse 聚合 pipeline、重复 Kafka 消息吸收、schema drift 入 DLQ、lookup miss 入 DLQ 并修复后 replay、lookup refresh failure 入 DLQ、ClickHouse 下线入 DLQ 并恢复后 replay。

### 发布边界
- 这是 0.2.0 正式版。Kafka 编排式聚合、ClickHouse sink 使用方式、lookup stream-table join、tumbling 聚合、SQLite-backed state 可以作为已验证积木使用，但不宣称任意复杂链路或连接器矩阵 production-ready。
- 默认交付语义仍是 at-least-once。Exactly-once、Kafka rebalance/crash 保证、DAG/stateful replay、stream-stream production join、复杂 window、完整 connector certification 仍是 roadmap 项。

### 验证
- `./hack/e2e-wide-table.sh`
- `./hack/e2e-ui.sh` — 73 passed, 0 failed
- Docker：`go test -timeout 120s ./internal/etl/...`

## [v0.1.0-beta2] — Phase 5 可靠性与易用性发布

### 亮点
- 关闭 beta2 的 P0/P1 可靠性门槛：standalone runner 创建、文件源恢复、零幸存批次 checkpoint 安全、Postgres CDC pgoutput 解析、worker slot 限流、sink error metrics，以及 pipeline 硬性 preflight 错误拦截。
- 重整公开 quickstart 体验：规范 MySQL CDC -> ClickHouse 示例、对齐 Docker compose 配置、补全 `/api/v2/plugins/schema` 元数据，并更新 README / quickstart / 部署文档。
- 改善轻量发布形态：运行时镜像不再携带测试夹具，新增 `-tags=nolua` Lua-free 构建选项，同时保持默认 Lua 兼容。

### 验证
- 新增/更新 server preflight、插件 schema 覆盖、runner checkpoint 安全、Postgres CDC 非行消息、worker slot 限流等测试。
- 已验证受影响包：`go test -race -count=1 -timeout=120s ./internal/etl/server ./internal/etl/pipeline ./internal/etl/source ./internal/etl/worker`。

## [v0.1.0-beta] — 首个公开测试版

### 亮点
- **单二进制 ETL/CDC 引擎**，纯 Go 默认构建，零外部运行时依赖
- 8 种 Source + 9 种 Sink + 19 种 Transform，覆盖主流数据同步/清洗/轻度加工场景
- MySQL CDC（binlog）+ PostgreSQL CDC（逻辑复制）+ 快照增量衔接
- JDBC Sink（支持任意 JDBC 数据库，含 Oracle/SQL Server/DB2 等）
- 22 个 E2E 脚本验证（CDC 崩溃恢复 / DLQ / 分布式分片 / ClickHouse 自动建表 …）
- 单机 SQLite（零依赖）/ 可扩展 MySQL·PG + master-worker 真分布式

### 连接器（Sources）
- `mysql_cdc` — MySQL binlog CDC（行级增删改，含 GTID/position checkpoint）
- `mysql_snapshot_cdc` — MySQL 快照（全量）+ 增量 CDC 无缝衔接
- `postgres_cdc` — PostgreSQL 逻辑复制（pgoutput）
- `mysql_batch` — MySQL 全量批量读取
- `kafka` — Kafka 消费者组（at-least-once，offset checkpoint）
- `redis` — Redis SCAN 全量
- `http` — HTTP API 分页读取（断点续传，429/5xx 指数退避）
- `file` — JSON Lines / CSV 文件（byte-offset checkpoint）

### 连接器（Sinks）
- `clickhouse` — 原生协议 + HTTP 协议，自动建表（DDL 翻译），ReplacingMergeTree 裁剪
- `mysql` — 批量 INSERT / upsert（INSERT … ON DUPLICATE KEY UPDATE），幂等，自动建表
- `postgres` — 批量 INSERT / upsert（INSERT … ON CONFLICT），自动建表
- `doris` — Stream Load + MySQL DELETE，auto-create，DDL 翻译
- `kafka` — 同步生产者（支持幂等），auto-create topic
- `elasticsearch` — Bulk API，动态索引，多 host 轮询，429 Retry-After
- `redis` — HASH/STRING/LIST 三种模式
- `s3` — MinIO/S3 对象存储（分片上传，断点重试，Parquet 支持）
- `jdbc` — 任意 JDBC 数据库（MySQL/PostgreSQL/Oracle/SQL Server/DB2/…）

### 转换（Transforms）
- **清洗**：`filter`（表达式引擎）、`deduplicate`、`validate`（8 种校验规则）、`type_convert`
- **加工**：`rename`/`drop_field`/`add_field`、`enricher`、`lookup`、`join`、`window`
- **路由**：`router`（条件分流）、`fanout`（一对多）、`tap`（旁路）、`rate_limiter`
- **脚本**：`lua`（默认，gopher-lua）、`javascript`/`typescript`（QuickJS，CGO）、WASM 插件（extism，wazero）

### 执行模式
- 线性 Pipeline — 串行 Source→Transform→Sink
- DAG — 多源多汇有向无环图，条件边路由
- ParallelRunner — 单源表分片并行写入
- master-worker 分布式 — MySQL/PG 共享存储，分片跨 worker 不重叠分发，worker 崩溃重分配

### 可靠性
- at-least-once + 幂等 sink（upsert / 版本列）
- DLQ 死信队列（SQLite/MySQL/PG，`/api/v2/dlq/*` 查看重放删除）
- 三态断路器（closed→open→half-open），基于 sink 独立隔离
- 指数退避重试（`retry.Do` + 可重试错误分类）
- `-race` 默认跑测试；零静默数据丢失（SPEC §6.1）

### 运维
- REST API `/api/v2/*`（CRUD pipeline，上传下载 YAML，启停，查看状态/DLQ/preflight）
- Prometheus `/metrics`（每 sink 指标：rows/batches/errors/latency，断路器状态）
- JSON 结构化日志（`LOGGER_FORMAT=json`）
- SQLite / MySQL / PostgreSQL 存储后端（pipeline 定义/checkpoint/DLQ/audit）
- Web 管理界面（Svelte，GoFrame resource-pack）

### 平台
- Linux（amd64、arm64）
- macOS（amd64、arm64 / Apple Silicon）
- Windows（amd64）

### 构建标签
| 标签 | 效果 | 默认？ |
|------|------|------|
| *(无)* | 纯 Go 核心 + 全部 Sink/Source + Lua（gopher-lua，纯 Go） | ✅ |
| `-tags=extism` | + WASM 插件运行时（wazero，纯 Go） | — |
| `-tags=nolua` | 剥离 Lua 运行时，进一步瘦身 | — |
| `CGO_ENABLED=1` | + JavaScript/TypeScript transform（QuickJS，CGO） | — |

### 文档
- `docs/quickstart.md` — 5 分钟入门（中英文双语）
- `docs/etl-api.md` — REST API 参考
- `docs/etl-config-schema.md` — 配置字段参考
- `docs/etl-idempotency.md` — 幂等与 exactly-once 语义
- `docs/parallelism-and-batching.md` — 并行与批处理
- `SPEC.md` — 架构与生产就绪标准（Phase 0-5 全部完成）
