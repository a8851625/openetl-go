# PR-2-RR1：恢复边界回归修复与 beta.23

2026-12-01 用户明确授权：完成审查确认的修复，将当前分支合并 main，然后发布新的 beta。
归属既有 PR-2 数据一致性与 PR-2.4 checkpoint 恢复的有界后续。本文件冻结验收规范；当前状态、轮次和最终收口证据以 [路线图 PR-2-RR1](../../ROADMAP.zh.md#2026-12-01-pr-2-rr1恢复回归修复与-beta23) 为准。2026-12-02 领取快照：RR1.1/.2/.3组件delivered，RR1.4 active，继续请求 Round 2/5（原计划 Round 4/5）。
基线 3d944c8（运行时）/9550ce2（保留 IT-11 最终验收）；已发布 beta.22，目标 v0.2.12-beta.23。
当前无其他 active 主任务被移走；CH-C5–C8 候选与 UI-E 外部走查 blocker 保留。

## 用户结果与范围

一次 sink 超时、单条坏记录或 DLQ 后端中断后，可以从原 durable checkpoint 安全恢复；
队列溢出不会让未交付记录被 checkpoint 越过。已到达目标与 DLQ 的完整范围可提交，
不依赖 ClickHouse 隔离记录的好/坏顺序。最后认证同一保存候选，再合并和发布 beta.23。
主路径 standalone/default、mysql_snapshot_cdc/Kafka -> ClickHouse source_order；
checkpoint/DLQ 三 SQL 后端保持原 advertised 范围；native/HTTP 都验证。
仍是 checkpointed at-least-once，重复依靠业务键/source_order/upsert 吸收。

## 必需验收

| ID | 可观察结果 | 证据 |
| --- | --- | --- |
| A1 | 1001+ 条失败超过内存队列后，失败/部分/成功 flush 与后续批次、idle 都不能越过缺口；明确失败并可从原 checkpoint restart/replay | runner race、应用故障注入、源/目标/DLQ 对账 |
| A2 | commit budget 耗尽后隔离恢复，使用有效的新 durable commit budget；真实存储拒绝/代际 fenced/external ack 失败仍 fail-closed | context-aware/SQLite、MySQL/Postgres 后端、Stop/crash、checkpoint/ack 次序 |
| A3 | ClickHouse 好→坏、坏→好、全恢复、多表及 throttled boundary 都有与成功记录绑定的确认；unknown 不被伪造为 ack | native/HTTP 真服务、receipt/envelope 回归、crash/reset/DLQ replay |
| A4 | source NULL 保真；已知非 Nullable 拒绝归已有 schema 类，不重试；无静默零值/丢字段 | sink/core 测试与实际坏记录恢复 |
| A5 | 原 source/race、frontend、三 storage、25 mandatory cases、resource 与完整 exact-candidate/Delivery 全部通过 | 当前提交 CI 和保存候选，原 cases/allowlist 不放宽 |
| A6 | 合并 main 后其完整 gates 通过，beta.23 tag 的独立 source/candidate/promotion 通过；发布归档和镜像与认证字节相同 | main/tag runs、原证书/哈希、promotion receipt、GitHub prerelease/registry digest |
| A7 | 文档、版本、maturity、API 失败状态与运行时事实一致，原 IT-11 closeout 保留，secret/生成资产/diff 检查通过 | acceptance、双语 changelog、runbook、release record、最终 diff |

非目标：新 connector、独立表 checkpoint、跨表事务/跨 sink exactly-once、全局 UI、自动 schema
修改、自动清理业务数据、通用 state/timer、maturity 升级。生产事故逐键对账需现场数据，
不由本项合成 fixture 推定现场已无缺失。
