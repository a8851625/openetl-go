# 运行历史与错误恢复

`GET /api/v2/pipelines/{id}/history` 返回最近 20 次运行，按开始时间、ID 逆序。
使用 pipeline 实例 ID，重名管道不会共享错误。调度页“运行历史”可展开错误与修复建议。
详情页 Runs 仍是当前进程的实时统计，不代表历史表。

每次已获准的启动先写 running 行，启动失败和结束均保存状态、计数、耗时及
`last_error`、`last_error_code`、`last_error_remediation`。运行时未提供错误码/建议时
相应字段为空；旧行没有记录过原因，同样为空，不能推断为成功。
每次重启分配新行，不覆盖过去错误。错误文本按配置凭据与 DSN/敏感字段模式脱敏，
每字段保留最多 8 KiB 和截断标记；不把该文本当作业务审计或完整 payload。

SQLite/MySQL 8/PostgreSQL 由迁移 33–35 新增字段；MySQL 8 的 TEXT 默认值使用表达式。
分页备份/恢复保留原 ID、时间和错误。旧备份缺新增字段读为空；回退旧二进制可保留列，
旧版不显示新增信息。降级前备份，不删新列。

## 元数据故障

- 开始行保存失败：启动 API 返回失败，不开始 source/sink I/O。
- 结束行保存失败：API 返回 `history_persistence_failed: true`；health 的 `run_history`
  为 degraded。SQL 行可能仍显示 running，不能据此断言业务仍运行。
- 当前进程保留不可变结束快照。恢复元数据存储后重试启动：先保存上一行，成功后才
  开启下一次运行；结束时间保留原结束边界（按 backend 时间精度），不是重试时间。
- 正常退出会等待 observer 写入并重试 pending 行；保存失败返回 shutdown 错误。

**保留当前进程直到 pending 保存成功。** pending 是内存重试记录；强杀或主机丢失会失去
尚未持久化的错误，历史中的 running 行属于“结束未知”。本项不宣称 crash-atomic
运行历史，也不替代 checkpoint/DLQ。API 读历史失败返回 HTTP 500；UI 显示不可用，
不把读取失败当作“没有运行”。配置 run-history retention 继续使用已有 janitor。

默认数据交付仍为 at-least-once；新增历史写入不改变 sink ack、checkpoint 提交、
DLQ 保存/replay 或业务键/版本去重语义。资源预算见 [配置契约](./etl-config-schema.md#pipeline-resource-budgets-ch-c5)，
诊断事件见 [事件运行手册](./diagnostic-events.md)。

## 历史入口与修复核对（P2 有界增量）

调度页的“定位本次运行”打开详情 Runs 的持久化历史，分享 URL 仅携带 pipeline UUID
与 `run_id`，不携带错误文本、业务样本或凭据。刷新后仍按同一 ID 选择最近 20 行中的
对象；过期、不匹配或不存在的 ID 明确显示不可定位，不自动选择其他运行。
Runs 下方实时统计仍是当前进程事实。API 历史 ID 为 JSON number；超过 JavaScript
安全整数范围的 ID 不生成链接，也不能被近似匹配。无历史或无错误字段不证明运行成功。

详情按 diagnostic 的 pipeline_id + run_history_id 展示可靠关联事件及 run/batch 身份；
仅检查最早的 1000 个已保留事件，明确显示未检查余项及缺失边界。
`GET /api/v2/pipelines/{id}/history/recovery?run_id=<decimal>` 只在该管道最近 20 行中
查找精确历史身份，再检查最早 1000 个已保留诊断与最近 500 个恢复记录。成功持久化
DLQ 捕获后产生的 `recovery` 诊断携带运行身份与 recovery UUID 摘要链接；API 只按
该链接关联，并返回检查上限、未读及未匹配边界。重复 record hash、时间或错误文本
均不用于关联。旧数据或缺失诊断明确未知，不能推定另一故障。
分享 URL 保留 pipeline/run/recovery/row/operation 身份；恢复详情与 DLQ 的运行关联
不成立时显示未知并禁用关联范围的写操作。恢复记录可能跨多次运行，不推断共同根因。
修复配置/权限/schema 或恢复 sink 后重新预检，
先 dry-run 再显式 replay；按业务键与版本核对目标。resolved 与 replay success
不是业务核验通过，仍需吸收 at-least-once 重复。

完整复现及核验边界见 [故障恢复核验](./recovery-verification.md)。

错误覆盖边界：启动前校验拒绝不一定产生运行行；已启动的 startup_failed、checkpoint、
DLQ/resource/commit 等路径可提供结构化错误；普通 connector 错误只在上层提供结构化
事实时有 code/remediation，旧行与无结构化错误保留为空，不根据权限/schema 等字符串
补造分类。空表的成功需要核验摘要证明空快照；未建目标的行为依 connector 的显式
schema/auto_create/DDL 配置，不能从无错误历史推断已创建。

历史返回最近 20 行不是采样策略；持久保留由已有 `ETL_RUN_HISTORY_TTL` / `etl.retention.runHistoryTTL`
janitor 配置决定（默认关闭自动过期）。Recovery 独立保留；diagnostic 默认 24h/10000 行、成功批次 1:10 采样，
队列丢弃、持久化失败及过期都会使证据不完整，缺事件不证明未写入或未 replay。
错误脱敏不是任意业务 payload 的 DLP：不要把业务样本放进错误，历史不提供 payload
展开；DLQ 的原有授权与样本保护继续适用。三 SQL backend 和离线备份保真必须由
真实 backend/backup 与精确 candidate head CI 验证，本增量不宣称已完成该环境认证。
