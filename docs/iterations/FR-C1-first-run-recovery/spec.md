# FR-C1：首次提交可恢复，首次运行结果可确认

> 状态：`delivered`（2026-12-10，本地工程验收）；FR-C1.1–1.4及F1–F6闭合。用户继续后的窗口c2 Round5/5 closed；最终源码`37b3254`的原候选/source/Delivery、资源门禁及安全收口见[最终验收矩阵](evidence/c2-acceptance.md)。旧窗口PARTIAL记录保留；未运行GitHub CI、发布或merge，不领取第六轮。
> 原验收：[ROADMAP F1–F6](../../ROADMAP.zh.md#候选-spec可观察结果与验收)；路线图优先。

## 问题与结果

2026-12-07 实测重复点击启动两个任务、创建响应丢失后重试生成另一 ID、刷新丢失核验结果。
正常连接/选表/无 YAML 的 MySQL snapshot+CDC→ClickHouse 已交付，沿用现有流程。
本项让同一次提交可恢复，并让首次运行与最近核验结果可解释。

## 验收

| ID | 必需结果 | 验证 |
| --- | --- | --- |
| F1 | 延迟、双击、并发、断网、刷新、重启时同 key 同规范化 spec 只保存一个 ID/version；不同 spec 冲突；不同 key 同名合法 | SQL race/三 backend、实际 UI 故障注入 |
| F2 | save 失败无回执；start 失败仅重试 start；响应丢失读取同 ID/generation 状态；未知/过期/存储错误明确显示 | API/SQL 故障测试、UI、restart/backup |
| F3 | 显示当前 generation 的保存、运行、sink ack、待核验事实；区分空源/未建目标/在途/已写入/DLQ，不以读阶段或采样事件证明交付 | 真实单/多表/空表、慢 sink、权限/schema/DLQ |
| F4 | 最近有界摘要刷新/重启可查；绑定 ID/generation/spec/connection revision/scope/method/time；写入/重启/更新后标历史；差异/unsupported/read error 保真 | 三 backend、race、UI refresh/restart、secret 检查 |
| F5 | 真实连接、选表、前置修复、运行、核验闭环保留同草稿/ID；不要求 JSON/YAML；旧高级 spec 与 secret 保护回归 | 100/50/20/0 行、CRUD、错误地址/权限/旧目标 schema |
| F6 | targeted/race/frontend/三 backend migration/backup/真实 app/UI、相关 crash/reset/DLQ/replay/native 与现有 source/candidate/Delivery gates | 最终验收矩阵；skip/block 不算 pass |

## 约束与非目标

standalone、mysql_snapshot_cdc→ClickHouse HTTP 24.3；共享持久化能力覆盖 SQLite/MySQL/PostgreSQL。
维持 at-least-once、durable DLQ/ACK→checkpoint 和业务键/source_order 重放吸收。
不扩 connector，不改全局名称唯一性，不改执行模型，不承诺跨请求 exactly-once 或两端事务快照。
CH-C7/C8 不领取；真实用户 ≤30 分钟指标由 UI-E 研究验证，缺 3–5 位外部用户保持原 blocker。
所有 mandatory 工程证据通过才可 delivered；本开发授权不含发布/merge。
