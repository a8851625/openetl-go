# CH-C7 plan

## 领取时基线与接口（2026-12-11）

`Runner.Pause` 立即置 paused 并取消上下文；`runLoop` 的 Done 在 reader/writer 与
`closeRuntime` 后关闭。Stop 仅等待 in-flight tracker，未把超时作为错误返回。
`server.requestPipelineQuiesce` 随即持久化 paused/stopped。既有 runActive/generation
fencing、生命周期锁、SQL current/version/checkpoint 事务与 schedule staging 可继续扩展。

PUT、历史 rollback/import 的旧 Runner Stop 结果目前被忽略；rollback 没有目标切换
checkpoint。进程内 ParallelRunner 还没有不可用 shard 比例策略，部分运行失败可能只在
子 Runner 可见。所有新行为延续当前 API/spec/Runner contract。

## R1：真实排空

允许：`internal/etl/pipeline/{pipeline,runner_iface,parallel}.go`、新增有界 drain helper、
server lifecycle/API、必要 orchestrator 兼容、telemetry；对应测试及最小 web status/i18n。
`core/core.go` 仅增加保留 Close 失败的兼容 helper：现有 CloseChain 丢弃 transform
关闭错误，必须由完整 runtime drain 收口；不改变 transform 数据语义或既有接口。
保留旧 RunnerInterface，使用可选 context-aware quiescence 能力。捕获当前 Done/context，
取消新读后等待完整旧生命周期；不持锁等待，不操作替换 generation。
排空中返回真实 draining 状态；超时、checkpoint block 或资源关闭失败有明确错误，
原 checkpoint/DLQ 不清理。API 成功状态只能在真实排空后持久化。

## R2：原子切换与回滚

允许：server 既有 PUT/versions/rollback/import/schedule 路径、storage adapters/sqlstore/
mysql/postgres/SQLite migration/backup、对应测试与 API/runbook。
预检和新 Runner 构造先于旧任务排空；所有同 ID lifecycle 变更串行。旧任务完全静止后
在一个 SQL 事务中保存 current、version、恢复 checkpoint 快照及必要 reset/fence，
再发布新 runtime；任何可失败的准备步骤在发布前执行。

版本记录保存切换时旧 source/shard checkpoint，使用现有 spec cipher 密钥保护；公开
version/diff/export 不返回恢复 state。快照大小有显式上限，超限拒绝而非截断。
回滚历史版本时恢复该版本离开时的切换边界；无证明的历史版本明确阻断危险目标回滚。
SQL migration 和 backup 格式按实现需要递增，保留旧格式读取与 ciphertext fidelity。
保存失败保持旧 spec/version/checkpoint，运行恢复失败显式可见；新目标的实际业务写入
不能由配置回滚撤销，不承诺跨 sink 原子性。

## R3：shard 阈值

允许：parallelism config/default/validation、ParallelRunner 生命周期/metrics、server
telemetry/alert/diagnostics、必要 schema/API/UI consumer 及对应测试/说明。
新增显式 `max_unavailable_shard_ratio`，默认 0；有效范围 [0,1)，超过阈值停止新工作。
只按当前 generation 实际失败/异常退出计数，正常完成、排队与主动暂停不计不可用。
阈值内仍显示 degraded；全批次有失败 shard 不假报完整 completed。
状态/告警/写入决策来自同一事实，保留稳定 shard/checkpoint 身份，不引入新调度器。

## R4：真实路径验收

允许：本项有界 e2e/conformance harness、必要验收修复、API/runbook/evidence。
用 task-owned MySQL/ClickHouse/metadata fixtures，HTTP/native、单/多表，实测 pause
最后写入、target 切换、持久化 rollback、失败/恢复、ACK→checkpoint crash 与重放吸收。
三 backend migration/backup/lifecycle 验证；计量 drain/ACK→checkpoint 时间及业务键差异。

## R5：完整证据与交付

仅原 source/exact-candidate/Delivery、最终 diff/secret/provenance、docs/changelog/状态
对账与 owned 资源收口。保留原 case/allowlist/预算；没有证据不提升 maturity。
可以创建依赖 FR-C1 的独立 draft PR；不自动 merge/release 或领取第六轮。

## 回滚与运维

部署回滚前停止任务、保留 metadata 备份和原密钥；保留 version/checkpoint 快照、
DLQ 与两端业务表。新格式不保证旧 binary 可读。源日志不可用、快照缺失/损坏、
存储失败或未排空时返回具体修复路径，不自动 reset/rebuild 或删除目标数据。

## 当前对账（2026-12-11）

R1 drain 与 R2 原子切换/持久化回滚已交付，见 evidence/r1.md、r2.md。R3也已交付（evidence/r3.md）；当前为
Round4/5真实链路与恢复/重放证据；上方基线描述不作为当前行为说明。R2使用 migration41 和
backup7；三backend同库restore、旧format6、加密/密钥/大小/namespace与事务故障
已验证。完整C7仍active，R4/R5证据未齐。

有界回归前置：早期全storage conformance的Diagnostics TTL在SQLite/PG失败，
疑似非UTC CreatedAt在无时区存储/文本比较中的偏移；R4应实测定位并作最小修复。
此项不改变原C7验收，也不在R2另起主任务。

## 2026-12-12 R5 领取快照与收口位置

R4 delivered：16 个线性/并行/三元数据库真实组合及最终镜像复核、三 backend
full storage/backup race、完整 lifecycle race、40 frontend tests 和真实嵌入 UI
整页重载已通过。Diagnostics TTL、PG migration41 重入、CDC 多表目标预检和
UI 规范化/草稿 policy 保留已按红证据收口。当前 Round5/5 仅原 source、25-case
exact-candidate、Delivery 与最终证据/资源收口，领取时 C7 为 active。
原门禁发现的 SQL NULL 保真、周期 checkpoint 取消竞态与 MinIO 故障注入
时序已在 R5 内有界修正；不修改原 case、allowlist 或预算。
本文件固定技术方案；后续当前状态与最终 run/artifact 身份在
[ROADMAP](../../ROADMAP.zh.md) 和 [交付验收记录](../../release-checklist.md)
闭合，局部验收矩阵见 evidence/acceptance.md。

R5 原 streaming 门禁补充：取消 runner 的 Read context 不得提前结束
source.Open 的 WAL/consumer 会话。source lifetime 保留 generation/context values，
Open 阶段桥接原取消/截止时间；打开成功后只由排空结束的资源关闭取消。
sink ACK/durable DLQ → checkpoint Save → external source ACK 的顺序不变，
源预取仍有界且不作为提交边界。仅改现有 Runner 生命周期和对应回归测试；
真正的 session/协议失败仍阻止成功排空，不放宽原 API/SDK/commit timeout。
