# 单项领取与五轮

| Round | 项目 | 可观察结果 | 状态 |
| --- | --- | --- | --- |
| 1/5 | P5-RH1 | 失败运行错误重启后可查询，三 backend/backup/API/UI 保真 | delivered |
| 2/5 | CH-C5.1 | 配置→运行→metrics 的 batch/in-flight/并发硬界 | delivered |
| 3/5 | CH-C5.2 | 固定画像容量曲线、warning/enforce 与故障验收 | delivered |
| 4/5 | CH-C6.1 | 有界安全事件全生命周期持久化/API/metrics | delivered |
| 5/5 | CH-C6.2 | 三 backend、crash/replay、双协议及文档证据收口 | delivered |

Round: 1/5
Roadmap item: P5-RH1（运行历史 P2 有界后续）
Profile/path: standalone / SQL SQLite+MySQL+PostgreSQL
Objective: 失败运行原因在重启后仍可查，并可区分每次启动。
Eligibility: 用户显式授权，无其他 active；P5 已交付。
Scope/Non-goals/Data semantics/Rollback: 见 plan.md H1。
Acceptance: spec.md H1 全项；race lifecycle、三 storage conformance/migration/backup、真实 UI。
Evidence: evidence/r1.md；三 backend/race/backup、UI 10/10、TS/31 frontend tests/build。
Result: delivered
Residual/follow-up: CH-C5.1，尚未领取。

Round: 2/5
Roadmap item: CH-C5.1
Profile/path: standalone / linear + local parallel Source → Transform → Sink
Objective: YAML/API 配置的 batch/in-flight 硬界与全进程并发启动准入可在 metrics 查询。
Eligibility: P5-RH1 delivered；RA-8/EV-3 已交付；用户明确授权 C5。
Scope: internal/etl/resourcebudget、pipeline、server、orchestrator 的 spec/convert 校验、telemetry；docs/config schema 与必要测试。
Non-goals: 本增量不交付容量曲线/最终 C5，DAG 有预算时先 fail-closed，下一增量补齐；distributed 资源调度、RSS 硬隔离、任意插件 allocator 不纳入。
Data semantics: 预算拒绝不提交覆盖该记录的 checkpoint，不绕开 sink ack/DLQ；取消释放所有 queue/batch 租约；共享 local shard 预算；完整输出超 batch 硬界失败，不静默截断。
Acceptance: 1) spec/API 往返和非法配置拒绝；2) 慢 sink 触发有界 records/serialized bytes 与可见等待；3) batch records/bytes 和 transform 放大超限明确失败且 checkpoint 不越界；4) cancel/restart/reset 无租约泄漏/丢失；5) process admission 拒绝/释放在 API/health/metrics 可解释；6) pipeline/server/telemetry race。
Evidence: evidence/r2.md；C5.2 仍须固定画像曲线、warning/enforce、DAG 及故障/双协议回归，不用本增量宣称整个 C5 delivered。
Result: active
Residual/follow-up: CH-C5.2 queued；CH-C6 未领取。

C5.1 prerequisite FP（同一 Round 2/5，不另领主项）：race 实证 jsonReader.Read 与
CheckpointForRecord 的 byteOffset 竞争；cancel/restart fixture 实际只恢复 8/10 个 business keys。
允许追加 core/core.go、source/file.go/file_test.go：每条 JSON record 冻结消费字节位置，
checkpoint 不使用已前进的 reader 位置；覆盖 LF/CRLF/无末尾换行和 read-ahead。
旧 position JSON 仍可读；旧已提交的错误 byte_offset 不自动修复，须核对后 reset/replay。
Non-goals：文件 parser 失败策略、文件增量 watch、新 connector、跨文件 identity。
Evidence: r2-targeted-final.log/r2-recovery.log（failed）；修复后源包与预算恢复 race 必须通过。

C5.1 close: evidence/r2.md；七包 race 与最终四包 acceptance exit 0，FP 10/10 恢复；Result: delivered（增量）。下一可领取 CH-C5.2；整体 CH-C5 保持 active。

Round: 3/5
Roadmap item: CH-C5.2
Previous goal turn: progress — H1/C5.1 delivered with source changes and passing evidence.
Profile/path: standalone linear/local shards/DAG; fixed 2 CPU/1 GiB/GOMAXPROCS=2
Objective: close full C5 runtime graph budgets and reproducible operational capacity/gates.
Scope: orchestrator/resourcebudget/server/pipeline/telemetry; hack capacity/conformance scripts and docs/evidence.
Non-goals: distributed resource scheduling, arbitrary allocator isolation, new connectors, release publication.
Data semantics: accepted input leases survive routing/reordering and release only after all target batches finish or cancellation; oversized output fences source checkpoint, never truncates. Output buffers have byte/record caps, graph stages bounded by max_parallelism. Sink ack/checkpoint/DLQ order stays unchanged.
Acceptance: 1) DAG slow/reordered/fanout/byte cap/cancel/reset cases; 2) current fixed-profile 1/2/4/8 curves with RSS/queue/wait/throughput and image/source hashes; 3) warning/enforce/invalid measurement CLI cases; 4) normal/outage/crash/replay, CH native/HTTP single/multi-table conformance; 5) final race/docs matrix.
Result: active
Evidence: evidence/r3.md

C5.2 close: evidence/r3.md matrix；DAG race、12-trial curve/gates、live outage/DLQ/replay、ACK→checkpoint crash/reset、native/HTTP single/multi-table passing. Result: delivered。整体 CH-C5 delivered。

Round: 4/5
Roadmap item: CH-C6.1
Profile/path: standalone linear/local shards/DAG, SQLite/MySQL/PostgreSQL metadata
Objective: bounded safe diagnostic timeline across actual ack/checkpoint/failure/lifecycle boundaries.
Eligibility: C5 delivered; C6 already explicitly authorized and next priority.
Scope: diagnostics, storage/backup, pipeline/orchestrator/server/telemetry, docs/tests.
Non-goals: payload tracing, distributed event completeness, durable outbox, changing delivery boundaries, UI workflow, release.
Data semantics: best-effort bounded async events; never gate business sink ack/checkpoint on observer success. UUID run/batch identities, checkpoint digest only; replay linked ID derives from stable pipeline+DLQ identity. Failure/lifecycle never sampled; successful batch sampling decided once per batch (1/10). Retention24h/max10000 per pipeline, queue256, visible drop/save failure/health.
Acceptance: 1) real lifecycle/ack/checkpoint/retry/DLQ/replay hooks; 2) safe typed allowlist, sampling/bounds/retention/failure visibility; 3) cursor API+Prometheus; 4) three migrations and complete backup fidelity; 5) targeted race/tests. C6.2 real crash/outage/restart/reset/replay and final conformance remain mandatory.
Rollback: retain table; older binary ignores it; backup before downgrade. No checkpoint/DLQ schema changes required.
Evidence: evidence/r4.md
Result: active

C6.1 close: evidence/r4.md；fullserver/diagnostics/telemetry race、DAG observer-failure correlation、SQLite+real MySQL/PostgreSQL migration/backup passing. Result: delivered（增量）。整体 C6 active。

Round: 5/5
Roadmap item: CH-C6.2
Profile/path: standalone production; current candidate ClickHouse HTTP/native, single/multi table
Objective: prove useful retained event associations through real crash/outage/restart/reset/replay/pause/resume and reconcile full H1/C5/C6 evidence.
Eligibility: C6.1 delivered; explicitly authorized final increment.
Scope: hack operational fixtures, e2e path assertions, docs/evidence; bounded prerequisite fixes only if current acceptance fails.
Non-goals: sixth increment, new roadmap priority, distributed event completeness, durable outbox, release/merge/push.
Acceptance: 1) current binary/image/source provenance; 2) ACK→checkpoint crash and retained/new run IDs; 3) live outage retry/DLQ linked replay, pause/resume/reset; 4) no credentials/full payload, observer counters and cursor retention; 5) native/HTTP single/multi-table current candidate regressions and final capacity/gates; 6) final diff and complete requirement matrix.
Data semantics/rollback: observer remains best-effort, missing events never prove missing operations; data follows durable checkpoint/DLQ and business-key/version reconciliation. Current append fixture duplicates remain explicit; RMT conformance validates its distinct absorption contract.
Evidence: evidence/r5.md
Result: active

C6.2 bounded prerequisite C6-CAP1 (same Round 5/5): code review found periodic/startup Purge applied TTL but not a lowered maxRows to idle/restored pipelines. Reproduce with the real SQL store retaining10 rows, new runtime maxRows5, no new business writes. Allowed diagnostics/store purge signature, shared SQL query and conformance test; retention row-cap acceptance unchanged. Preserve backup fidelity during maintenance, then apply active runtime policy on startup/minute sweep. No delivery/checkpoint/DLQ changes.

C6.2 close / Round 5/5: evidence/r5.md 完整矩阵；最终候选 real recovery28/28、strict native/HTTP single/multi-table4/4、固定画像12/12曲线、warning/enforce/invalid gates、三backend migration/cap/backup passing，diff check passed。Result: delivered。H1/CH-C5/CH-C6 整体 delivered；没有第六项领取。边界：standalone、at-least-once、诊断best-effort；无未闭合 mandatory gap。UI-E 外部参与者 blocker 保留，不自动领取 C7/C8 或改变优先级。
