# IT-10 方向记录：首条数据库同步成功闭环

日期：2026-11-28。核对基线：`2fc2ae3d8f876d1ee3532ceac40e56499b65451c`。

用户后续要求按本方向整理具体迭代；已形成正式
[spec](./iterations/IT-10-core-task-usability/spec.md)、[plan](./iterations/IT-10-core-task-usability/plan.md)、
[tasks](./iterations/IT-10-core-task-usability/tasks.md)。IT-10 状态为 `active`，
T10.1已交付；当前进度以正式任务/证据为准。
本轮沿用已讨论的 **MySQL 全量＋增量 → ClickHouse** 单一路径。
本文件保留方向讨论；正式范围、工时、必需验收与领取顺序以三件套及 ROADMAP 为准。
[容量与背压提案](./IT-10-capacity-backpressure-proposal.zh.md)后移。
正式执行依据仍是 [ROADMAP](./ROADMAP.zh.md)，研究前置与既有产品边界保持。

## 用户问题与迭代目标

推荐首先服务这样的任务：业务库里的订单已经存在，后续还会新增、修改、删除；
用户需要把它持续送到分析库供查询使用，希望省掉自己编写全量导入、增量消费和故障补数脚本。

下一迭代的目标是：**用户能沿同一条路径接入自己的库表，确认已有数据和后续变更同步正确，
并在一次目标库故障后完成修复、续传和结果核对。**

成功以目标库里的业务数据和可执行的恢复结果判断，不以创建了 pipeline 或显示 running 判断。
这里的痛点是由产品定位推导的规划假设，尚不能写成外部用户研究已确认的结论。
参考路径若改为 Kafka 清洗/补维，应重新冻结该单一路径的输入和结果，不同时扩大两条主线。

## 已有能力与真实待核对的缺口

项目已有 [首次任务向导](../web/src/pages/pipelines/first-task-wizard.tsx)、连接测试与 introspection、
schema/DDL preview、validate/preflight、全量＋CDC、幂等写入、
[对账面板](../web/src/pages/pipelines/pipeline-integrity.tsx)和持久化 recovery 事实。
P4、IT-5、IT-8 与 P1 已交付的这些能力作为基线，不重复立项。

本次代码/文档核对得到的具体输入：

| 观察 | 用户遇到的问题 | 处理边界 |
| --- | --- | --- |
| [quickstart](./quickstart.zh.md)称 Compose 启动 MySQL、ClickHouse、MinIO、Redpanda；[实际 Compose](../docker-compose.quickstart.yml)仅有 MySQL、ClickHouse、app | 按文档准备环境时，会预期不存在的服务 | 首次运行说明与实际服务、地址、版本、示例数据保持一致 |
| 文档让用户 export token/key 后 restart；Compose 将 `ETL_API_TOKEN`固定为空，也没有相应 key 注入 | 按这些步骤不能把 token/key 送入服务，认证配置结果与用户预期不同 | 用真实环境变量/重建步骤验证启用效果；不新增另一套认证语义，也不把 demo 凭据作为生产默认 |
| 当前默认是多表模板，可选择多种 source/sink，并包含 sample、transform 与运行参数 | “只同步一张 orders 表”的默认配置是否仍要求过多决定，需要沿实际流程核验 | 复用现有向导，修复已可复现的推荐值、字段提示、模板和安全校验问题；保留已配置的高级字段 |
| create/start 成功后调用 `onCreated`；对账另在详情的 Integrity 面板 | 启动之后能否顺着当前对象确认首批交付，需要实走核验 | 接通已有详情/对账入口；显示实际数据与验证范围，不新造成功状态 |

以上是代码和文档观察，不是已经执行的浏览器走查，也不是用户测试结果。
第一轮先做当前完整 app 的技术任务走查；已顺畅的部分保留，只修复明确障碍。

## 三个用户任务

### J1：把业务表接到分析库

当业务需要一份可供分析的订单数据时，我希望选择来源库表和目标连接，并完成已有数据加持续变更的同步，
这样就能开始使用分析库里的数据，不必自行编写导入和 CDC 程序。

设计依据：现有六步向导、Connection Catalog、descriptor/introspection/preflight；
沿用当前页面与导航，实施前只画该路径的字段/动作草图，不做全局产品结构重做。

验收：

1. 按实际 quickstart 文档从干净隔离环境启动，服务、端口、认证和示例数据与说明一致。
2. 选择来源连接、`orders` 表和目标连接；库表、schema、主键及权限信息来自真实 API。
3. 用“同步已有数据并持续更新”等结果说明对应真实 `mysql_snapshot_cdc` spec；
   仅增量与一次性批量的语义不得混淆或隐式切换。
4. 默认路径不要求编辑 JSON/YAML，未使用 Transform 时不强迫配置解析脚本或手填样例；
   已存高级字段、secret reference 与用户修改在 YAML/API/UI 往返中保持。
5. 目标表、auto-create/DDL、业务主键、版本与删除策略在启动前有明确摘要；
   使用已认证的 [ClickHouse 写入契约](./components/sink-clickhouse.md)，不伪造新写入模式。
6. 缺连接、权限或不兼容 schema 时，按既有 blocking/warning 契约解释原因和下一步；
   创建与启动分别报告实际结果，失败不被显示为成功。

### J2：确认数据已经正确交付

当管道启动后，我希望确认目标库中已经出现正确的数据，并看到后续修改也能同步，
这样才可以把这份数据用于查询，而不用仅凭 running 状态猜测。

设计依据：现有 Pipeline Detail、source schema/sample、Integrity panel 和 reconcile capabilities；
不把累计计数当作数据一致性的证明。

验收：

1. 创建后可以沿当前 pipeline 的稳定入口查看实际来源表、目标表及结果验证操作，不丢失对象。
2. 显示实际交付/核对结果；“已启动”“等待首批数据”“已验证样例”“验证失败/不可用”根据真实事实表达。
3. 验证注明表、时间、查询口径和样本范围；抽样一致不被描述为整库一致。
4. 在合成 `orders` 数据中验证 INSERT、UPDATE、DELETE；目标使用该路径的逻辑去重/删除查询语义。
5. 无源数据、无查询权限、CDC 尚未追平或目标查询失败时，提供真实原因与可执行动作，
   不显示假的 100% 或以 checkpoint timestamp 代替成功写入时间。
6. 已有 reconcile 能力不支持的形状明确说明；主路径保持无 Transform、单源表、可识别主键，
   不为“验证成功”旁路源位置、sink ack 或 schema 安全门。

### J3：故障后继续同步并核对结果

当目标库临时不可用或写入失败时，我希望知道该修复什么，修复后能继续同步并核对失败记录，
这样就不必重建任务或手工找遗漏的数据。

设计依据：P1 已交付的 [recovery 契约](./iterations/P1-technical-closure-20261126/r1-evidence.md)、
连接测试、字段 remediation、DLQ dry-run/replay 与现有对账入口；不另建 incident 模型。

验收：

1. 一次目标库故障保留真实 pipeline/recovery 身份；进入修复、刷新和返回后仍是同一对象。
2. 展示服务端已确认的错误与作用范围；无法关联的信号保留 unknown，不按文本相似猜根因。
3. 在原有流程中顺着“修复连接/配置 → 验证 → dry-run → 明确确认 replay → 核对”完成操作。
4. 真实执行结果显示成功、失败与剩余 backlog；修复失败或再次写入失败不显示恢复完成。
5. 停止/重启、重复投递与 replay 遵守 at-least-once；sink 确认或 durable DLQ 之前不能提前提交 checkpoint，
   DLQ 保存失败仍阻断，已写入外部目标的数据不由配置回滚撤销。
6. 技术任务走查覆盖正常写入、目标库 outage、修复、dry-run/replay、重启及最终业务键/版本对账；
   安全确认、隐藏字段、secret masking 与既有认证证据保持。

## 一人两周的承诺建议

沿用 10 个工作日、每天 4 个专注小时，总容量 40 h，承诺 32 h，缓冲 8 h（20%）。
估算针对单一路径的有界技术修复与验证，不是历史 velocity，也不是 UI-E 全部产品改造的容量承诺。

| 顺序 | 用户可验证结果 | 最小垂直切片与依赖 | 估算 |
| --- | --- | --- | ---: |
| T10.1 实际环境能接入并跑出首批数据 | 文档命令、Compose、示例与当前 UI 共同支持一条真实路径 | 从干净环境走到目标数据，记录可复现障碍；修复 quickstart 已知契约差异，冻结其余有界任务 | 8 h |
| T10.2 自己的库表能配置成功 | 在现有向导用实际连接/schema 完成首条单表任务，默认无需 JSON/YAML | 按 T10.1 事实补推荐模板/默认值/字段 remediation；不重建向导或执行模型；复验预检与 spec 往返 | 8 h |
| T10.3 同步结果能被确认 | 从该 pipeline 查看实际首批及 INSERT/UPDATE/DELETE 核对结果 | 接通已有详情/对账；补当前状态读取及共同摘要/编码，不能直接比较MySQL CRC32与CH sipHash64；不扩成SQL planner | 10 h |
| T10.4 一次故障能修复并继续 | 同一对象完成验证、dry-run/replay、恢复与结果核对 | 复用 P1 recovery/DLQ，修复该路径的具体中断点；真实 app/UI/e2e、文档和当前 HEAD CI 收口 | 6 h |
| 缓冲 | 完成上面四项的必要修复/CI 复验与交接 | 不用于第二数据场景、性能治理或全局 redesign | 8 h |

依次执行四个承诺 round；第五 round 仅补必需证据或交接。同一时间只推进一个增量。
T10.1 的走查若证明某步骤已满足验收，只补证据，不为了排满工作量重做已有功能。
若发现必须扩大架构/执行语义，记录精确缺口并单独决定，不不断扩大本轮。

## 允许范围、数据与验证

正式三件套应冻结确切文件，预期范围为：

- `docs/quickstart.zh.md`、`docker-compose.quickstart.yml`、推荐 spec 与自有合成数据/e2e fixture；
  demo 与生产入口分开，真实账号/生产库不用于自动测试或演示写入。
- 现有 `first-task-wizard.tsx`、pipeline detail/integrity、必要的 API/types/i18n 与最近 tests；
  只修该路径的具体问题，不改导航框架、全局信息架构或复制一套 spec。
- 确有缺口时，允许 descriptor/introspection/preflight/reconcile/recovery 的最小契约补齐；
  不修改 CDC 源序、checkpoint/DLQ 安全算法或发明新的 runtime 模型。
- 本轮 evidence、用户操作说明与 ROADMAP；原有用户工作树文件须保留。

隔离数据：`orders` 初始 100 行，按业务主键/源版本核对；新增一行、修改一行、删除一行，
静置到 CDC 追平后核对目标最终可见数据。故障夹具产生明确数量的失败记录，
修复后核对 replay 结果与剩余 backlog。样例/注入只在任务自己的环境执行，
产品 UI 不加入 Failure demo、写入测试订单或 Repair-to-sink 专用控制。

技术证据须绑定源码、完整 app 镜像/可执行文件、依赖版本和实际 API/UI：
相关单测/必要 `-race`、frontend typecheck/lint/build、真实容器 UI、正常/故障/replay 对账，
最终 source、三 storage/frontend、exact-candidate 和 Delivery Passed。
结果记录 pass/fail/skip/block；文档或原型不能代替真实链路。

## 易用性验证与边界

用户成功目标沿用 P4/UI-E：从空环境到首条已验证链路中位 ≤30 分钟，
从故障入口到明确修复操作/人工升级路径 ≤10 分钟。这是待验证目标，尚无参与者耗时基线。

当前没有外部参与者时，先交付上述有可复现依据的技术修复和真实数据闭环；
不把它写成 UI-E 用户研究完成或“已证明所有新用户易用”。
[UI-E 研究协议](./iterations/UI-E-task-flow-recovery/research-protocol.md)仍要求 3–5 名目标参与者，
涉及字段分层重新设计、全局信息架构或新增恢复任务模型的产品结构改动保持原有研究前置。

容量与背压、CH-C6 通用事件、CH-C7 全局 rollout、CH-C8 插件约束、新连接器、
Kafka 第二场景、宽表/复杂聚合和 distributed 扩展均作为后续单独决策，
本期先让一条核心数据任务容易完成并有实际结果。
