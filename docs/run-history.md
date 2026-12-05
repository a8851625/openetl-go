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
