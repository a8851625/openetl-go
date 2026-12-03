# PR-2-RR1 领取与收口

2026-12-03 当前继续窗口：Round 1/5，RR1.5 `blocked_external`；main 已合并且完整门禁通过，beta.23 tag 完整重跑因 GitHub Actions major outage 尚未启动。Owner：GitHub Actions；解除测试：同一 tag 完整 source/candidate/promotion 通过并核对实际发布资产。下一领取仍为 RR1.5，无新 active。最新领取、失败历史与收口证据见 [r5](./evidence/r5.md)。下表保留原领取快照。

用户于 2026-12-01 明确授权修复、合并 main、发布下一 beta。本页保留领取记录与领取时状态快照；当前执行状态、计数与最终收口以 [路线图 PR-2-RR1](../../ROADMAP.zh.md#2026-12-01-pr-2-rr1恢复回归修复与-beta23) 为准。2026-12-02 快照：RR1.1/.2/.3组件增量delivered，RR1.4 active，继续请求 Round 2/5（原计划 Round 4/5）。

| Round | 增量 | 2026-12-02 领取时状态 | 依赖 | 验收 |
| --- | --- | --- | --- | --- |
| 1/5 | RR1.1 DLQ 溢出 replay 保护 | delivered | 冻结审查与 IT-11 closeout 已保留 | A1 |
| 2/5 | RR1.2 durable commit budget/保存失败 | delivered | RR1.1 | A2 |
| 3/5 | RR1.3 确认覆盖与 NULL 类别 | delivered（组件） | RR1.2 | A3/A4，完整app仍待RR1.4 |
| 4/5 | RR1.4 完整认证与版本准备 | active | RR1.3 | A5/A7 |
| 5/5 | RR1.5 main/tag/同字节发布 | queued | RR1.4 | A6/A7 |

```text
Round: 1/5
Roadmap item: PR-2-RR1 / RR1.1
Profile/path: standalone linear runner, bounded DLQ queue, SQL durable checkpoint/DLQ
Objective: queue overflow 后不能越过未持久化记录；保持原 durable range 可重放
Why eligible: 当前无其他 active；用户授权修复审查发现并发布，归 PR-2 有界后续
Scope: plan RR1.1 的 runner/tests/契约与本迭代证据
Non-goals: receipt、提交预算、自动 schema、版本/合并/发布（后续 rounds）
Acceptance: 1001+ failures；失败/部分/完整 drain；idle/后续成功；restart replay；其他 block 不被清除
Data/rollback: 缺口在当前代际保持；不变更 checkpoint/DLQ schema，不删除旧记录
Evidence: baseline runner race failure；当前 regression/race、后续完整 app 与最终候选补验收
Result: active

## 继续请求与第四增量 claim

Round: 2/5 (continuation window; planned RR1.4 / original Round 4/5)
Roadmap item: PR-2-RR1 / RR1.4
Profile/path: standalone/default; existing 25 saved-candidate cases and three SQL storage backends
Objective: beta.23 current source and complete saved candidate pass original mandatory gates plus actual 1037-record overflow recovery.
Eligibility: RR1.3 component native/HTTP 12/12 and runner/checkpoint race passed; full-app evidence remains mandatory.
Scope: plan RR1.4 version/docs/resource and existing candidate probes/verifier; no allowlist relaxation, no case removal.
Non-goals: new connector, maturity upgrades, production incident reconciliation without site data.
Acceptance: source/race/frontend/storage gates; exact-candidate 25 cases/resource/Delivery; original and new multi-table assertions; complete acceptance matrix.
Data/rollback: same preserved executable/image bytes; no migration, secrets or checkpoint deletion; at-least-once replay with source-order keys.
Evidence: CI exact head and preserved candidate artifacts, acceptance matrix and final diff.
Result: active
Residual/follow-up: RR1.2，保持五轮上限
```

## 第二轮 claim

Round: 2/5
Roadmap item: PR-2-RR1 / RR1.2
Objective: 恢复后的 checkpoint/state/ack 使用有效的 durable commit budget；真正 Save/fence 失败可见并停止，不把旧 context 失败永久隐藏为 running。
Eligibility: RR1.1组件/race/restart已通过，真实应用证据仍按最终矩阵补齐。
Scope: plan RR1.2，runner/context/保存失败测试及契约；不改 receipt/provider。
Acceptance: commit30s耗尽后完整恢复与可用存储保存；SQLite SQL；shutdown deadline/cancel保留；真实保存错误/fence/external ack不越界。
Data/rollback: sink ack之后保存；错误保留原source checkpoint与新代际fence，拒绝TTL解锁。
Evidence: context-aware/SQLite、既有Stop/fence/ack race、最终三backend/current candidate。
Result: active

## 第三轮 claim

Round: 3/5
Roadmap item: PR-2-RR1 / RR1.3
Objective: 每次成功Write的确认绑定成功记录并冻结，跨隔离/延迟保存保留；NULL错误用已有schema类。
Eligibility: RR1.1/.2组件回归通过；当前仅本增量active。
Scope: plan RR1.3，runner/checkpoint receipt、ClickHouse近邻tests/两协议integration、必要恢复e2e与契约。
Non-goals: 伪造ack、独立表checkpoint、跨表事务、新connector或maturity升级。
Acceptance: 好→坏/坏→好/全恢复、throttle多表/late DLQ；metadata失败仍阻断；receipt冻结/覆盖完整；NULL分类和实际不重试。
Data/rollback: v1 envelope/旧native兼容；每条成功记录有实际Write receipt，失败在durable DLQ；unknown/fenced仍replay。
Evidence: targeted/race、native/HTTP真服务、最终候选outage/crash/reset/replay。
Result: active
