# IT-10 领取任务与两周安排

> IT-10状态：`delivered`；Round: 4/5；T10.1–T10.4全部`delivered`，A1–A9通过。
> 状态仅使用 `queued / active / blocked_external / delivered / deferred`，一次一个 active 增量。
> 用户结果与必需验收见 [spec](./spec.md)，允许文件/设计/语义见 [plan](./plan.md)。

## 领取顺序与容量

| Round | 增量 | 一个用户可确认的结果 | 依赖/领取条件 | 状态 | 专注小时 | 证据落点 |
| --- | --- | --- | --- | --- | --- | --- |
| 1/5 | T10.1 接入并取得首批数据 | 按真实说明启动，已有订单进入目标，认证配置确实生效 | 实际100行/CRUD/key/凭据/restart与NULL回归均通过 | `delivered` | 8 h | `evidence/t10.1-first-run.md`、真实 API/data/镜像记录 |
| 2/5 | T10.2 配置自己的库表 | 现有向导从实际连接/schema 生成可启动、可核验的 spec | 37项真实UI/API/data及Go/Frontend回归通过 | `delivered` | 8 h | `evidence/t10.2-config.md`、spec round-trip/UI/负向 |
| 3/5 | T10.3 核验真实数据 | 当前可见目标行与源数据可比较，核验口径/范围清楚 | 实际8行SQL probe与完整app/UI 73项均通过，Go race/frontend回归通过 | `delivered` | 10 h | `evidence/t10.3-verification.md`、读侧 probe/100行/差异 |
| 4/5 | T10.4 故障续传与交付 | 同一任务完成修复、dry-run/replay 与实际恢复核对 | 同一候选24场景、七path/28 checks、108+17首同步、当前HEAD37/37与Delivery Passed通过 | `delivered` | 6 h | `evidence/t10.4-recovery.md`、候选 first-sync/current CI |

总容量 40 h；承诺 32 h；缓冲 8 h（20%）。不是历史 velocity，也不是 CI 墙钟上限。
建议第 1–2 天 T10.1，第 3–4 天 T10.2，第 5–6 天及第 7 天部分 T10.3，
第 7–8 天余下时间 T10.4，第 9–10 天缓冲。检查已满足的行为只补证据，不重做功能。
第五 round 不预领新任务，只补本项必需验收或交接。默认执行窗口最多五轮，不自动第六轮。

## T10.1：接入与首批数据

**Outcome**：同一套入门步骤实际启用配置并交付已有数据＋后续变更。A1/A2。

**Scope**：quickstart 文档/Compose、独立 snapshot+CDC 首例、自有数据/smoke；本轮 docs/evidence。
**Non-goals**：生产部署重构、新认证实现、删除旧卷/旧 pipeline、自动授予源库权限。

**Acceptance**：

1. 逐条执行 fresh-start 说明，服务清单、地址与健康检查真实；token 401/200、key 输入生效。
2. 启动前 100 行及后续增删改在目标按业务键对上；新首例没有冒用旧 CDC 的 checkpoint/name。
3. 错凭据/未授权/旧卷复用有真实反馈；原 demo 与 production 边界明确。

**Data semantics / rollback**：snapshot handoff 和 durable cursor 由现有 source 决定；只改示例/接入，
不修改运行时源序。回滚入口不删业务目标/checkpoint；新例子独立身份，旧任务继续原源位置。
**Failure / input**：自有 native MySQL/CH/app；失败不计 pass，缺 runtime/image 由环境维护者提供，
解除测试为一条完整 app 的实际首批/对账 smoke。
**Evidence**：T10.1 文档包含命令/退出码、匿名配置结果、完整 app digest、目标 100 行及增删改输出。

## T10.2：自己的库表配置

**Outcome**：不用手写同步配置，沿现有向导取得真实、可执行和可核验的单表 spec。A3/A4。

**Scope**：first-task wizard/API/types/i18n/最近 tests；必要 descriptor/introspection/preflight；本轮证据。
**Non-goals**：重建步骤/导航、全局字段分层、新 connector、自动关闭一致快照锁或降级版本模式。

**Acceptance**：

1. 实际连接/表/schema/PK 到默认表单，常规提交不要求 JSON/YAML；默认 `transforms: []`。
2. 用户添加 Transform/编辑高级配置后完整保留，限制有解释；draft/secret references 和旧 spec 往返正确。
3. DDL、PK、source_order/tombstone 风险可查看；权限/schema/不可达/Start 失败分别返回真实结果和动作。

**Data semantics / rollback**：推荐值是同一 spec 的可见默认，不能覆盖用户已有配置；
不改变 checkpoint 或目标 lineage。回滚只恢复呈现，持久化 spec/secret 保留。
**Failure / input**：T10.1 的两端服务；无主键、旧 target engine/版本列、权限失败均真实验证。
**Evidence**：生成 spec、API/UI round-trip、中文字段修复、负向与 browser/container logs，不上传 secret。

## T10.3：真实结果核验

**Outcome**：用户确认的是同一目标的当前业务状态；方法、时间与核验范围可解释。A5/A6。

**Scope**：reconcile 读侧/最近 tests、现有详情/Integrity/routing/API/types；本轮 probe 与证据。
**Non-goals**：写侧去重重做、自动清表/OPTIMIZE/ALTER、结果历史表、通用 SQL planner、任意 Transform 对账。

**Acceptance**：

1. 创建后到同一详情/核验入口；URL、刷新/返回与未知/未核验状态正确，secret 不进入 URL。
2. 计数/摘要/桶/样例均使用 CH 当前状态视图；UPDATE/DELETE/replay 版本行不导致假的行数差。
3. MySQL/CH 的实际摘要/编码 probe 通过；不同方法拒绝直接比较，未支持类型明确限定，不伪造结果。
4. 固定 100 行 fixture 逐字段比对：相同数据通过，真实修改/缺行/缺表或列/查询失败可定位；
   生产样例一致只标该范围，持续写入的在途差异明确需追平后复核。

**Data semantics / rollback**：只读两端声明范围，不改 source position/sink ack/DLQ。
logical delete 在版本合并之后解释；回滚不能恢复不同比较算法并继续声称可靠。
**Failure / input**：T10.2 delivered；ClickHouse24.3/MySQL8 的真实函数/字段 probe；
内部类型/编码缺口先解决，不标成外部 blocker，不调小 A6。
**Evidence**：方法/编码、源/目标 SQL 与范围、正向/差异/NULL/decimal/time/版本复现、UI 和镜像信息。

## T10.4：故障续传与最终门禁

**Outcome**：同一故障任务完成修复并得到实际恢复结果；保存候选证据覆盖新的 first-sync 场景。A7/A8/A9。

**Scope**：既有 recovery UI/API helper 与近 tests；first-sync 自有 runner；候选 CLI/矩阵/tests；
如需 evidence descendant，严格限定 checker/tests；本轮 docs/evidence 与正常 frontend build。
**Non-goals**：incident 平台、自动 replay、source lineage 迁移、清理用户 DLQ、发布/merge/maturity 晋升。

**Acceptance**：

1. 受控 20 条 DLQ，修复验证、dry-run 和明确 replay 后显示真实成功/失败/剩余；刷新回同一对象。
2. Stop/restart、ack→checkpoint crash、checkpoint reset/replay 通过原源序/业务键最终对账；DLQ 保存失败仍阻断。
3. first-sync 在同一保存完整 app 上执行并纳入 mandatory cases；缺/失败/skip/换镜像不能 certified。
4. 最终 HEAD source/三 storage/frontend、原 cases＋first-sync、Delivery gate/strict 与文档检查通过。

**Data semantics / rollback**：业务键/源序吸收至少一次投递；配置回滚不撤销已写业务数据。
保留 checkpoint/DLQ/recovery；移除新 case 不代表此迭代已认证。
**Failure / input**：T10.3 delivered；固定外部服务与 Playwright CLI，环境 owner/unblock 按 plan；
fixture 只清理自己的网络/卷/容器，cleanup 失败记录为实际验收问题。
**Evidence**：20条操作与最终主键/value、raw logs/digest、当前候选 first-sync/certified/Delivery、
[acceptance](./evidence/acceptance.md) A1–A9 实际记录。

## 领取/收口记录

T10.1已交付，实际领取/收口记录见 [t10.1-first-run.md](./evidence/t10.1-first-run.md)。下方为后续复制模板。

```text
Round: <n>/5
Roadmap item: IT-10 / T10.<n>
Profile/path: standalone SQLite; mysql_snapshot_cdc -> clickhouse HTTP source_order
Objective: <一项用户可验证结果>
Scope: <该增量允许文件>
Non-goals: <该增量排除项>
Dependencies: <前项与当前服务输入>
Acceptance: <编号检查>
Evidence: <实际命令/退出码、版本、产物/CI>
Result: <active|delivered|blocked_external>
Residual/follow-up: <精确未闭合项或 none>
```

外部 blocker 必须包含缺失输入、owner 和 unblock test；内部未实现/测试失败保持 active。
必需检查的 skip/block 不计 pass。全部增量关闭后再标 IT-10 delivered；用户研究仍归 UI-E。
