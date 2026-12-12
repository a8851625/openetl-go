# CH-C7 tasks

| Round | 增量 | 状态 | 证据 |
| --- | --- | --- | --- |
| 1/5 | CH-C7.1：暂停/停止的真实有界排空 | delivered | evidence/r1.md |
| 2/5 | CH-C7.2：原子 spec/target 切换与持久化 checkpoint 回滚 | delivered | evidence/r2.md |
| 3/5 | CH-C7.3：不可用 shard 阈值与健康/告警/写入一致 | delivered | evidence/r3.md |
| 4/5 | CH-C7.4：真实 HTTP/native、三 backend、故障/重放验收 | delivered | evidence/r4.md |
| 5/5 | CH-C7.5：原完整门禁与证据交付 | [当前交付状态](../../ROADMAP.zh.md) | evidence/acceptance.md；[最终门禁记录](../../release-checklist.md) |

```text
Round: 1/5
Roadmap item: CH-C7 / CH-C7.1
Profile/path: standalone，线性与进程内 shards，三 SQL lifecycle
Objective: pause/stop 返回成功时旧运行真实结束，超时与失败保留安全位置并可解释
Eligibility: 用户明确授权 CH-C7；FR-C1 基线 796191e 的 GitHub CI 38/38；没有其他 active 实现主项
Scope: plan R1；Runner/ParallelRunner、server lifecycle/API、telemetry/最小状态 consumer、tests/docs
Non-goals: R2 原子切换、R3 shard 策略、新 connector/调度器、发布/merge
Acceptance: C7-A1/A2；targeted/race、真实阻塞 sink、SQL fault、status/API 一致；相关旧契约回归
Data semantics: sink ACK 或 durable DLQ 后才 checkpoint；未确认范围保留重放；不清 checkpoint/DLQ
Rollback: 保留原 checkpoint/metadata/密钥；只回收 task-owned fixtures
Evidence: evidence/r1.md（实际命令、失败与通过记录、验收矩阵）
Result: delivered (R1 only; see evidence/r1.md)
Residual/follow-up: 本增量交付后顺序领取 R2，不改变整体 C7-A1–A7
```

```text
Round: 2/5
Roadmap item: CH-C7 / CH-C7.2
Profile/path: standalone/local ParallelRunner; SQLite/MySQL/PostgreSQL metadata
Objective: drain old runtime before atomic spec/target cutover; rollback restores durable cutover position
Eligibility: R1 acceptance passed; next preserved CH-C7 increment
Scope: plan R2; lifecycle-locked PUT/import/version/schedule, SQL adapters/migration/backup, tests/docs
Non-goals: R3 shard threshold, new connectors/scheduler, distributed certification, cross-sink transactions
Acceptance: C7-A3/A4/A6; ACK/commit race, transaction faults, restart/backup, encrypted snapshot and legacy bounds
Data semantics: capture old source/shard positions after drain; rollback replays from saved boundary, preserves both business targets
Rollback: missing/corrupt proof or key blocks dangerous rollback; keep metadata/checkpoint/DLQ
Evidence: evidence/r2.md
Result: delivered (R2 only; evidence/r2.md)
Residual/follow-up: R3 then real paths/full gates; diagnose retained Diagnostics TTL regression within R4/R5
```

```text
Round: 3/5
Roadmap item: CH-C7 / CH-C7.3
Profile/path: standalone/local ParallelRunner
Objective: explicit unavailable-shard threshold drives one consistent write/health/alert outcome
Eligibility: R1/R2 delivered with three-backend drain/atomic/recovery evidence; preserved next increment
Scope: plan R3; parallelism spec/default/validation, ParallelRunner, diagnostics/health/metrics/API/schema and necessary UI consumers/tests/docs
Non-goals: new scheduler/connectors, distributed certification, generic state/timers, cross-sink transactions
Acceptance: C7-A5; default0, valid[0,1), equal/over threshold, actual failures only, queued/completed/paused exclusions, startup/runtime failure, no false completed, generation-safe reset
Data semantics: stop new shard work above threshold; drain in-flight ACK/DLQ/checkpoint; retain stable shard positions for replay
Rollback: remove explicit config to return to zero tolerance; retain checkpoint/DLQ and business targets
Evidence: evidence/r3.md
Result: delivered (R3 only; evidence/r3.md)
Residual/follow-up: R4 real paths/Diagnostics TTL prerequisite; R5 original full gates, no sixth round
```

```text
Round: 4/5
Roadmap item: CH-C7 / CH-C7.4
Profile/path: standalone; MySQL CDC/snapshot+CDC -> ClickHouse HTTP/native, single/multi-table; SQLite/MySQL/PostgreSQL metadata
Objective: real business-key/version evidence proves pause, rollout and durable rollback across recovery/failure boundaries
Eligibility: R1–R3 delivered, three SQL backend durability and full race passed; next preserved increment
Scope: plan R4; bounded real-data harness/e2e/conformance, necessary acceptance fixes, API/runbook/evidence
Non-goals: new connector families, distributed certification, SQL planner/state/timer platform, maturity upgrade, release/merge
Acceptance: C7-A1–A7 applicable real paths; pause final write, target switch/rollback, restart/crash ACK->checkpoint, reset absorption, outage/DLQ/replay; three-backend persistence; real UI policy retention
Data semantics: source log position, sink receipt/ACK or durable DLQ before checkpoint; ClickHouse business keys/source_order absorb replay; preserve both targets and state snapshots
Rollback: missing proof/source history/key blocks reviewed recovery; no target business table delete; retain metadata/checkpoint/DLQ
Evidence: evidence/r4.md and raw commands/runs
Result: delivered (R4 only; evidence/r4.md)
Residual/follow-up: Diagnostics TTL and PostgreSQL migration resumption fixed; R5 original source/exact-candidate/Delivery and final closeout. No sixth round.
```

```text
Round: 5/5
Roadmap item: CH-C7 / CH-C7.5
Profile/path: original standalone source/exact-candidate/Delivery gates
Objective: current C7 source and preserved release artifacts pass all original mandatory gates
Eligibility: R1–R4 delivered; 16 real path combinations, final-image three-backend repeats and full-reload embedded UI passed
Scope: plan R5; freeze/commit, independent draft PR dependent on FR-C1, original source + 25 exact-candidate + Delivery, final provenance/docs/diff and owned resource closeout
Non-goals: new features/connectors, priority changes, maturity upgrade, merge/release, sixth increment
Acceptance: C7-A1–A7 final matrix; every original source job, every required candidate case and Delivery success; no case/allowlist/budget changes
Data semantics: checkpointed at-least-once; retain replayable positions, encrypted proofs and both target business tables
Rollback: retain original metadata/key and exact candidate; no implicit checkpoint reset or target deletion
Evidence: evidence/acceptance.md; final GitHub source/candidate/Delivery provenance is recorded in docs/ROADMAP.zh.md and docs/release-checklist.md
Result: active at claim; authoritative close record is docs/ROADMAP.zh.md (do not infer delivered from local tests)
Residual/follow-up: No sixth round; stop after exact gates and safe handoff, without starting CH-C8 or UI-E implementation
```

R5 bounded gate corrections (2026-12-12): first GitHub run48916682566 on65f963e
finished27/38. Three production/storage jobs failed raw SQL backup fidelity for
cutover_checkpoint NULL vs empty; preserve an explicit backup-only NULL marker,
reject contradictory proof/NULL input atomically, and keep it out of public versions.
Three original streaming/recovery cases failed a periodic checkpoint flush racing
with Stop cancellation; use the existing bounded commit context and retain caller
fencing values, without extending explicit/shutdown deadlines. MinIO outage started
after its short file input had completed; admit the same five-row spec after HTTP
readiness and assert zero writes at disconnection. Original cases,25-case matrix,
100037-row backup scale, allowlists and runtime/resource budgets are unchanged.
Evidence: three-backend NULL/empty/encrypted proof race passed; original three
100037-row volume tests passed; periodic cancellation/expired-budget tests passed;
original recovery UI21 checks passed. The unchanged MySQL30ms synthetic drain
case passed without concurrent fixture compilation (r5-api-mysql-timeout-race-a2.log).
MinIO fixture verification and original S3 repetition passed, including five
transient outage DLQ rows, replay and deterministic objects (r5-s3-outage-local.log).
New exact source/candidate/Delivery is still required; its final result is kept
with the preserved run/artifact identities in the ROADMAP and release checklist.
Round stays5/5; no sixth increment or new primary roadmap item.

R5 streaming acknowledgement correction: run48921711330 on2a61877 completed
32/38;22/24 pre-readiness cases passed. Debezium/MySQL and PostgreSQL CDC stopped
with409. The original local PostgreSQL script reproduced a closed WAL connection
before the final persisted checkpoint could be acknowledged. Canceling the source's
Open context also ends Kafka consumer sessions. Keep a separate source lifetime
until read/write loops settle; cancel new Read calls immediately and close the
source after the durable ACK boundary. During Open, a cancellation bridge still
honors startup cancellation/deadlines. No source protocol, ack policy, gate or
budget is weakened. Corrected regression tests exercise pause, stop and parent
cancellation with persistence-before-external-ack ordering; startup cancellation
still fails promptly. Original PostgreSQL and Debezium e2e passed on the engineering
image; final source/candidate/Delivery is recorded in the live close record.

Retain fixture failures: the reused conformance database contained encrypted rows
under another test key, so full server restart validation correctly refused it;
rerun on new dedicated backend databases. Two C7 harnesses mistakenly shared its
fixed c7-real-app/port28000; rerun them sequentially without changing assertions.
These failures are preserved in evidence, not reported as passing checks.
