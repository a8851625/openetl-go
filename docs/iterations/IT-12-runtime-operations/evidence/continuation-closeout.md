# 2026-12-05 续接验收与文档收口

用户要求继续完成 P5-RH1、CH-C5、CH-C6。同步当前工作区后，三项已有实现与
Round 1–5 证据，ROADMAP 已标 delivered；本次核对最终候选并补完整回归和当前 UI
证据，未领取下一主任务。运行时代码与原最终候选一致，变更保持未提交。

```text
LANE: STANDARD
WHY: 三项已有实现共享生命周期/存储边界，按顺序核对；无需独立写入者。
ACCEPTANCE: 1) 历史错误重启后可查询；2) 预算/背压不跳过交付边界；3) 事件安全有界且失败可见。
SCOPES: docs/iterations/README.md、docs/etl-config-schema.md、docs/run-history.md、ROADMAP 当前快照、本证据目录。
Round: 5/5（已有窗口的安全收口，无第六项领取）
Roadmap item: P5-RH1 / CH-C5 / CH-C6 验收对账
Profile/path: standalone；SQLite/MySQL8/PostgreSQL16 metadata；CH native/HTTP 单/多表
Objective: 最终候选、执行状态、验收证据与公开说明一致。
Non-goals: 新功能、C7/C8 晋级、distributed 认证、发布/merge、UI-E 外部研究。
```

## 验收矩阵

| Criterion | Evidence (command/file/run) | Result | Residual or blocker |
| --- | --- | --- | --- |
| H1：运行错误/码/建议持久化，失败与成功历史分离，重启后 UI 可展开 | 当前候选 `hack/run_history_ui_e2e.py`；[UI 日志](./continuation-ui-final.log) 10/10，`[exit code: 0]`；[资产绑定](./continuation-ui-artifact.json) | passed | UI 使用默认 development profile；production 故障/容量证据另见 R5 |
| H1：开始写入失败阻止运行，结束失败可见/可重试；三 backend 迁移与备份保真 | [全 ETL race](./continuation-final-race.log)；[R1 矩阵](./r1.md)；R5 MySQL/Postgres storage/backup 日志 | passed | 尚未保存的结束快照只在当前进程，强杀后终止状态未知 |
| C5：线性/本地分片/DAG batch、in-flight、准入、取消/重启不丢记录 | `go test -race -p 1 -count=1 -timeout=600s ./internal/etl/...`；[完整输出](./continuation-final-race.log) | passed | retained-record JSON/raw-byte charge 不隔离任意插件分配或 RSS |
| C5：固定 2CPU/1GiB/GOMAXPROCS2，1/2/4/8 各三组容量与门禁 | [最终容量](./r5-capacity.json) 12/12；`python3 -m unittest hack/test_resource_capacity.py` 2 tests/OK，exit 0；`python3 hack/check-resource-capacity.py …/r5-capacity.json [--enforce]` 两模式 valid=true/warnings=[]，exit 0 | passed | 上阈值 warning exit 0、enforce exit 1、缺失/无效测量 exit 1 由 gate cases 验证；曲线仅适用于该 workload |
| C5/C6：ACK→checkpoint crash、outage、restart/reset/replay、pause/resume；native/HTTP 单/多表 | [最终恢复](./r5-recovery.json) 28/28；[strict conformance](./r5-conformance.log) 四子路径，exit 0，无 skip | passed | 原报告的源码/二进制/镜像与当前候选一致；本次未重复运行这两套故障场景 |
| C6：安全关联 ID、游标/metrics、retention/采样/队列、保存失败可见且不阻断业务 ack | 全 ETL race、[R5 验收矩阵](./r5.md)、最终恢复事件页 | passed | best-effort；采样/丢弃/保存失败/TTL/强杀会留下事件缺口 |
| C6：三 SQL backend cap/TTL、migration、分页备份 format4 与旧格式兼容 | 全 ETL race（SQLite）；`r5-storage.mysql.log` / `r5-storage.postgres.log` 各 exit 0、无 skip | passed | 本次通用 race 未配置远端 DSN，不将可选 backend skip 算作认证；远端证据来自同一最终实现的独立 R5 运行 |
| 当前源码与验收资产一致 | [对账报告](./continuation-provenance.json)；容量/恢复报告 source、binary、image hash 均一致；五个 H1 UI source/assets hash 仍一致 | passed | base HEAD `848db32`；实际未提交源码使用独立 SHA256 标识 |
| 前端回归、格式与最终静态检查 | `npm run typecheck && npm test`：31 passed / 0 failed，exit 0；gofmt 无输出；`git diff --check`；容器 `go vet -p 1 ./internal/etl/...` 与预算 gate 复验均 exit 0，见 `continuation-static.log` | passed | 未修改 UI source/assets；最终文档引用/差异检查在此状态更新后运行 |

容器实际版本 `go1.24.13 linux/arm64`；完整 race 输出包含 server 201.588s、pipeline
62.808s、storage/backup 及全部 ETL 包，终止 `[exit code: 0]`。使用仓库默认 CLI
`docker`（本机连接 Podman machine），现有 `etl-go-dev:latest` 与本任务 host cache、
512MiB 测试 tmpfs；不替换为宿主 Go 结果。

## 本次文件清单

- `docs/iterations/README.md`：同步 IT-12 delivered、加入总览行，当前候选范围改为 C7/C8。
- `docs/etl-config-schema.md`：准确说明显式预算中省略/零值使用默认值、负值拒绝，与 `Limits.Defaults/Validate` 一致。
- `docs/run-history.md`：链接已交付的预算和事件契约，移除将它们表述为待开展后续的文字。
- `docs/ROADMAP.zh.md`：当前基线与续接验收索引对账，保持已有优先级。
- `continuation-closeout.md`：本次领取/验收矩阵、文件理由与交接。
- `continuation-final-race.log`：完整容器 ETL race 的原始输出及退出码。
- `continuation-ui-final.log`、`continuation-ui-artifact.json`：最终候选真实 app/Chromium/SQLite 重启验收与资产绑定。
- `continuation-provenance.json`：当前 source hash 对齐 R5 容量/恢复与存储证据索引。
- `continuation-static.log`：文档收口后的 vet、预算 gate、引用/格式检查及退出码。
- `continuation-ui-invalid-profile.log`、`continuation-ui-startup.log`：保留首次 UI 启动失败；误传 `--profile default`，实际 CLI 只接受 development/production。改为 development 后 10/10 通过，未改运行时代码。

前五轮实现的完整文件理由与验收仍见 [R1](./r1.md)、[R2](./r2.md)、[R3](./r3.md)、
[R4](./r4.md)、[R5](./r5.md)。相邻回归面是 lifecycle、scheduler、checkpoint/DLQ、
SQL backup 与 Schedules UI；完整 ETL race、三 backend 独立 conformance、最终候选 UI
和未变更源码的双协议场景覆盖这些边界。未扩大 connector/release maturity 声明。

Result: delivered。H1/C5/C6 无 mandatory acceptance 残留；本次未新增主任务。
UI-E 仍缺外部参与者，C7/C8 仍候选；默认数据交付 at-least-once，事件 best-effort。
Delivery gate: DELIVERABLE。
