# 技术方案与允许范围

按 H1 → C5.1 → C5.2 → C6.1 → C6.2 单 writer 顺序执行。

H1：扩展 RunRecord 和 RecordRunEnd 的可选错误参数（兼容现有调用），33–35迁移；
更新全部 SQL reader/fidelity backup。Server 启动先写历史，再启动 runner；失败终止
也有记录。终止快照在下一次启动前完成，保存失败保留 pending，在 API/health 告知
并允许重试。scheduler 非 managed fallback 同样保存错误并显式处理失败。
允许 internal/etl/{storage,server,orchestrator}、web/src/SchedulesPage.tsx、i18n、
resource/public、hack/run_history_ui_e2e.py、docs、CHANGELOG。原错误按已解析配置 secret 和凭据模式脱敏，8 KiB。
不改 checkpoint/DLQ 或 sink 提交边界；旧备份缺字段读为空，新字段备份不重算。
回滚旧二进制保留新增列；降级会失去新增错误显示，先备份，不删列。

C5：扩展既有 Spec/ExecutionConfig/Runner 与 server 的启动准入，预算不建立第二运行模型。
在 source read 和 transform 输出进入既有 writer queue 前预留，sink ack/DLQ durable
后释放；取消必须释放。单条/单批超过硬界明确失败，不静默截断或提交未交付 cursor。
并发准入拒绝必须可解释，不持有已拒绝 slot。允许 core/pipeline/orchestrator/server、
telemetry、配置 schema/文档、hack 固定画像测试/CI；测试不改 connector maturity。
回滚移除预算配置恢复原背压默认，checkpoint 不需迁移。

C6：复用 SQL persistence 和现有 ack/checkpoint/DLQ/lifecycle 调用点。
事件只接受 typed allowlist（IDs、阶段/错误码、计数、位置哈希），禁止自由 message/payload。
有界异步 exporter，shutdown drain/超时、retention 与采样显式；观测失败不改变业务 ack。
允许 diagnostics、storage/backup/janitor、pipeline/server/telemetry、文档/hack/e2e。
回滚保留事件表，旧版忽略；新增表备份/清理与三 backend 对齐。
最终独立故障脚本使用当前候选，不复用旧版本证据当作新通过。

## C5.1 冻结执行细节（Round 2/5，编码前）

`resource_budget`：max_inflight_records=10000、max_inflight_bytes=64 MiB、
max_batch_records=1000、max_batch_bytes=8 MiB、max_parallelism=4（只有显式配置
resource_budget 才启用默认预算）。bytes 是 retained record JSON 编码长度，不是堆/RSS；
process heap 指标另列。source connector 内部缓冲/插件临时分配不能据此声称被硬隔离。
预算启用时 mysql_batch 使用单行读取，防止一个未记账分页绕过在途上限；tradeoff 必须记录。

local ParallelRunner 的所有活跃 shard 共享一个 pool；config 必须能容纳每个 shard 的完整批。
queue 使用内部 record+lease envelope；token 在 batch durability 或取消后释放，关闭时排空
未处理 queue。输入单条/完整 transform 输出超 batch 硬界时 failed + checkpoint fence，
不 truncate，重启从已有 durable cursor 重放。C5.1 曾对 DAG 预算 fail-closed；C5.2 补齐跨路由/全部目标确认的租约与连续源 checkpoint，
所有图阶段计入 max_parallelism。非预算路径保持兼容。

process max_running_pipelines=0（默认不限制）；支持 etl.resources.maxRunningPipelines /
ETL_MAX_RUNNING_PIPELINES。有限准入在 BeginGeneration/history/start 前占 slot，
拒绝返回 429/resource_admission_rejected，不误标为 failed；启动失败或 Done 释放。
保留现有 schedule/desired state 与重启契约，准入结果进 API/health/Prometheus。

C5.1 计量前置澄清：core.Metadata.RawPayload 虽不进 Record JSON，仍保留在内存；
它的原始字节长度也进入同一 byte charge。指标不是 heap/RSS，阈值数字不变。
FP 新 FileByteOffset 随每条 record 保存；旧已错误跳过的输入不能由新代码自动补回。
