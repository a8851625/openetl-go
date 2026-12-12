# CH-C7：drain 与原子 rollout

执行状态与最终原门禁结果以 [ROADMAP 当前记录](../../ROADMAP.zh.md) 和
[交付验收记录](../../release-checklist.md) 为准；本文件固定需求与完成定义。
2026-12-11 用户明确授权「开始完成 CH-C7」。基线 `796191e`，
依赖已通过 38/38 GitHub CI 的 FR-C1（PR #20，尚未 merge）。唯一主项为 CH-C7。
ROADMAP 的 CH-C7 及共同验收锚点优先；本迭代不改变 UI-E 外部研究或其他候选顺序。

## 结果与范围

操作者暂停时能够确认旧运行已停止新读、完成有界在途提交并结束资源生命周期；
更新 spec/target 或回滚时，当前 spec/version、运行所有权及 checkpoint 恢复边界一致。
显式允许部分 shard 不可用时，健康状态、继续写入/停止决策和告警使用同一阈值。

主验收是 standalone 的线性及进程内 ParallelRunner，MySQL CDC/snapshot+CDC→
ClickHouse HTTP/native，共享 SQLite/MySQL/PostgreSQL metadata。DAG/调度和已有
master-worker 接口必须维持兼容；没有远端 drain 证明的分布式运行不能假报已排空，
也不能借本地证据升级 distributed maturity。

## 必需验收

| ID | 用户或运维结果 | 数据与失败恢复证据 |
| --- | --- | --- |
| C7-A1 | pause/stop 停止新读后，有界等待当前 generation 的 reader/writer、sink ACK、durable DLQ/checkpoint 及资源关闭；排空期间状态真实 | 慢 sink、缓冲批次、部分失败/DLQ、Save/Close 失败、超时；成功返回后无旧写入。超时保留原身份与可重放位置，不能提前 paused |
| C7-A2 | 并发 pause/start/stop 及旧回调不能影响新 generation；存储失败不可被成功状态掩盖 | targeted race，重复请求、请求取消、旧 Done 与新 Start 竞争；三 backend lifecycle 事实 |
| C7-A3 | spec/target 切换先完成旧运行排空；预检/准备/保存失败保留最后成功配置；当前 spec/version/checkpoint 在一个持久化边界变更 | 真正运行的旧任务、并发变更、版本竞争、SQL 故障、restart；新目标不接收旧运行的未完成批次 |
| C7-A4 | 历史回滚使用持久化切换 checkpoint，重启/备份后仍可恢复，目标原数据不删除 | 旧目标→新目标→写入→重启→回滚；按业务键/source_order 核对。恢复原 source/shard checkpoint，而非使用新目标已推进的位置；明确重放及源日志保留边界 |
| C7-A5 | 不可用 shard 超过显式阈值时停止新工作并有界排空，API/metrics/health 与告警一致；阈值内部分不可用可见 | 默认零容忍、阈值等于/超过、启动与运行失败、正常完成/排队/暂停不误计、旧 generation 回调、恢复后重置；无静默 completed |
| C7-A6 | 默认/旧 spec 兼容，秘密与业务 state 不进入公开版本/API/日志；snapshot 迁移、备份、失败原子性及回滚有三 backend 证据 | 版本 checkpoint 快照沿用已有加密密钥；有界且不截断，历史快照不公开；旧 backup 可读，新 backup 不承诺旧 binary 可读 |
| C7-A7 | 当前源码及真实主路径验收闭合 | formatting/targeted/race、三 backend、HTTP/native 单/多表、ACK→checkpoint crash、restart/reset、outage/DLQ/replay；原 source/exact-candidate/Delivery，不删 case、不改 allowlist/预算 |

## 数据语义与边界

继续 checkpointed at-least-once：sink ACK 或 durable DLQ 后才推进位置；未确认范围
可以重放。ClickHouse 依靠业务键/source_order 吸收重复。原子切换是控制面与运行所有权
边界，不是跨目标事务；目标历史数据不会自动复制或删除。
回滚恢复切换位置，需要 source 历史日志仍可读取以及目标能够吸收重放。
不引入新 connector、通用 keyed state/timer、调度器重写、跨 sink exactly-once 或新集群基础设施。

## 完成定义

C7-A1–A7 均有适用范围的 passing evidence，spec/plan/tasks、API/runbook/changelog
与当前事实一致才置 `delivered`。失败、skip 与 blocker 原样记录；最多五轮，不自动领取其他主项。
