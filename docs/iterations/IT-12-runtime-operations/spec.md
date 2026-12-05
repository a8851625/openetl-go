# IT-12：运行历史、资源预算与诊断事件

用户在 2026-12-05 明确授权按顺序执行运行历史错误持久化、CH-C5、CH-C6。
原候选晋级不移动其他 active 项（领取时无其他主任务）；UI-E 外部研究 blocker 保留。
Profile：standalone Source → Transform → Sink；SQL 元数据三 backend。默认五轮窗口。

## 冻结验收

H1（P5/P2 有界后续）：每次启动尝试和终止保存 last_error、last_error_code、
last_error_remediation；成功与失败运行互不覆盖。历史 API、调度页在重启后可查看。
旧行默认空，SQLite/MySQL/PostgreSQL 正向迁移、分页备份/恢复保真；错误脱敏有界。
历史写入失败不可只记日志：启动写失败阻止启动；结束失败在 API/health 可见且可重试。

C5：沿 ROADMAP 原锚点，固定 2 CPU/1 GiB/GOMAXPROCS=2 画像，输出 1/2/4/8
pipeline 容量曲线（吞吐、RSS、队列/在途高水位、背压等待），绑定源码与镜像 digest。
显式 per-pipeline batch、in-flight records/bytes、并发准入上限可配置并有验证错误；
慢 sink 与超限触发可见背压或明确拒绝，不靠 OOM。API/Prometheus 可查询。
warning 默认有效超限 exit 0，显式 enforce exit 1；无效/缺测量 exit 1。
至少覆盖正常/慢 sink、停止取消、重启/reset/replay 不丢数据。CH native/HTTP
单/多表既有 conformance 在最终版本回归；不据单路径升级 maturity。

C6：checkpoint、sink ack、retry、DLQ/replay、pause/resume 事件使用稳定 pipeline ID、
run/batch 关联 ID；checkpoint 用位置摘要，replay 保留原批身份或明确 linked ID。
事件 API 按游标分页，Prometheus 计数；默认 retention 24h、每 pipeline 最多 10000 行、
成功批采样 1/10，失败/生命周期不采样，有界队列/drop counter/health。
安全测试确认无 secret、DSN、原始业务 payload；事件保存失败必须可见，且不改变原有业务 ack/checkpoint 边界，
不让观测丢失静默变成数据丢失。覆盖 sink ack→checkpoint crash、outage、restart/reset、
replay 和 pause/resume；文档说明 best-effort 事件完整率及限制。

Non-goals：通用状态/流计算、OOM memory manager、distributed 资源调度、跨 sink
exactly-once、新增 connector、公开发布/merge、UI-E 用户研究。
