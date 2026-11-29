# 下一迭代候选：多张业务表一次接入、逐表确认结果

> 执行决定（2026-11-29）：用户已授权任务领取、开发与验证；本提案晋级 [IT-11](./iterations/IT-11-multi-table-usability/spec.md)。下文保留规划基线。

日期：2026-11-29。代码基线：`aeb9499433d2b98e7b8e8b3499b674ee170210e1`；
已发布基线：[v0.2.12-beta.22](https://github.com/a8851625/openetl-go/releases/tag/v0.2.12-beta.22)。

用户方向：把已标定的核心能力做好、做得简单易用，优先解决用户的核心痛点。
本文是下一迭代的候选提案，不是执行领取记录；具体范围尚未晋级到
[ROADMAP](./ROADMAP.zh.md)，没有修改现有任务的优先级或状态。

## 建议的一个结果

**应用工程师选择同一个业务库的几张表，一次配置到 ClickHouse，确认每张表的已有数据与后续增删改都到达目标；有一张表出问题时，能定位并完成恢复核验。**

验收例子是 `orders`、`order_items`、`users` 三张业务表，分别写到独立目标表。
这只是固定验收夹具，不是对所有业务需求或数据库规模的覆盖声明。
沿用 `mysql_snapshot_cdc -> clickhouse`、standalone/default、SQLite metadata、
ClickHouse HTTP/24.3、无 Transform、业务主键和 `source_order`。

IT-10 已交付单表的接入、当前结果核验和故障续传。下一步把同一套闭环用于一个小型业务数据集，
减少逐张复制配置、手写表映射，以及只看整个 pipeline 的 running/累计条数就猜测每张表是否正确的工作。

## 为什么推荐它

目标用户沿用项目已有定位：兼任数据同步维护的应用工程师、小团队自托管维护者。
目前没有用户访谈频次或采用率数据；下面是从现有代码确认的摩擦点及对应的产品假设，
不能写成“真实用户已经证明多表比清洗更紧迫”。

| 当前实现依据 | 可能阻碍的用户任务 | 本轮要补的结果 |
| --- | --- | --- |
| [向导选表](../web/src/pages/pipelines/first-task-wizard.tsx)使用单个 `<select>`；[snapshotTableConfig](../web/src/pages/pipelines/wizard-spec.ts)写入 `tables: [table]` | 选择订单、明细、用户等多张表时，需要转向配置字段或反复配置 | 从真实 introspection 勾选多张表，保留每张表的真实主键，并生成同一份可检查的 spec |
| [多表预检](../internal/etl/server/preflight.go)会报告 `schema-multi-table-partial`，刻意跳过平铺单表 schema 校验和 DDL preview | 已能读到源表，不等于每个目标表可接收数据；操作者仍要逐张确认目标 | 列出逐表目标映射、业务键、建表方案及 blocking/warning；未知项明确展示 |
| [reconcile](../internal/etl/server/reconcile.go)已有表列表和目标映射计算；[Integrity 面板](../web/src/pages/pipelines/pipeline-integrity.tsx)已有逐表结果、手填表过滤和 resync 输入 | 数据已经到达一部分表时，用户需要把选表、目标、结果和补数对象对应起来 | 接通同一 pipeline 的选定表清单与逐表核验，减少再次手填和找对象 |
| [snapshot+CDC](../internal/etl/source/mysql_snapshot_cdc.go)已有多表与每表主键配置，重同步、DLQ 和 recovery 已有实现 | 如果 UI 只是批量填配置，失败后仍需要理解底层位点和恢复机制 | 复用既有安全操作，明确恢复影响范围，并核对故障表及其他表的实际结果 |

这条路径使用已有连接器、版本与删除语义、对账和恢复能力。仍需用实际多表 app/UI 证据证明它们在本轮组合中成立，
不能借单表 IT-10 或 Kafka 多表认证直接宣称本轮已通过。

常见字段整理也是有价值的后续方向：选字段、改名、转类型可以省掉清洗脚本。
但向导已经有 descriptor 表单和逐阶段 dry-run，且 [reconcile](../internal/etl/server/reconcile.go)
明确拒绝带 Transform 的原始源/目标对账。要把清洗做成“配置后能确认结果”，还要补字段变换后的
schema、主键/删除语义和核验合约，交付不确定性更大。本文建议先完成多表接入；若实际需求主要是字段整理，
应据用户输入重排该建议，而不是把两条主线同时塞入一个迭代。

## 用户实际会完成什么

1. 选择已保存的 MySQL 连接和数据库，勾选 `orders`、`order_items`、`users`。
2. 选择 ClickHouse 连接，查看并确认三组“源表 → 目标表”、真实主键、历史数据范围和删除策略。
3. 查看逐表预检；修复被阻断的表，重新检查后确认创建和启动。
4. 在同一 pipeline 的结果入口看到三张表各自的核验范围、时间、行数/内容结论和具体差异。
5. 某张表写入失败时，沿既有恢复入口修复、dry-run/replay，并重新核对三张表。
   确需 resync 时，选择明确的表并确认对同一管道其他表的暂停影响。

自动勾选整库、发现新表后自动加入、修改源端权限、产品内写入演示数据，都不属于这个流程。

## 四个有界增量

以下是排期前的初步估算，正式 spec/plan/tasks 需要根据第一项的技术核对冻结。
若某项已有完整可用行为，只补其证据，不为填满容量重新实现。

| 顺序 | 用户痛点与可观察结果 | 最小范围 | 验收锚点 | 专注小时 |
| --- | --- | --- | --- | ---: |
| T11.1 选择业务表 | 不再手写表数组和主键 map；一次选定三张真实表，生成可检查的多表 spec | 现有 Source 步骤、introspection、配置往返；实际多表运行基线核对 | 真实表清单/主键；单选旧草稿与高级配置保留；三表 spec 经现有 API 成功运行；未选表不加入 | 6 h |
| T11.2 确认每张表怎么写 | 启动前看清每张表的目标和风险，避免混写或漏掉历史数据 | 现有 Sink/确认步骤与后端多表 preflight 的最小扩展 | 逐表目标/业务键/DDL 或未知原因；目标名称冲突、不可兼容 schema、缺主键和权限问题定位到表；阻断项不得显示通过 | 8 h |
| T11.3 确认每张表已到达 | 创建/启动成功与数据核验分开，结果不靠累计条数猜测 | 同一 pipeline ID 的详情与现有 reconcile；选定表上下文与刷新/返回 | 三表分别核对初始数据和 CRUD；一表差异不能被总数掩盖；不支持类型保持 unsupported；直达/刷新不丢对象 | 8 h |
| T11.4 恢复后仍能确认结果 | 故障表恢复有实际结果，知道操作是否暂停其他表 | 既有 DLQ/recovery/resync 的该路径接通、真实 UI/data e2e 与候选证据 | dry-run 无写入；replay 成功/失败/剩余量真实；选定表 resync 不删除其他表数据；重启/重放后逐表核对；最终 source/storage/candidate/Delivery 通过 | 10 h |
| 缓冲 | 只用于以上范围的必要修复、证据和安全交接 | 不新增第二条主线 | 未验证项明确保留，不压缩验收来赶进度 | 8 h |

依赖顺序：T11.1 → T11.2 → T11.3 → T11.4；同一时间只领取一个主增量。
沿用上一轮的参考容量：1 位实现者、10 工作日 × 4 专注小时 = 40 h，初步计划 32 h、缓冲 8 h（20%）。
这是容量假设和粗估，不是历史 velocity，也不等于已经承诺交付。
四个执行 round，第五轮只补必需验收或交接；本次规划没有领取执行 round。

## 技术选择、接口与交付约束

- 首选复用一个普通多表 pipeline：显式 `source.config.tables` 与每表 `pk_columns`，
  sink 按真实表元数据映射到独立目标，继续使用业务键、`source_order` 和删除标记。
  不是新建“批量同步任务”运行模型。具体 table_template/table_mapping 与 per-table key 合约在 T11.1 核对后冻结。
- 不把多表运行时已存在等同于多表向导已安全。T11.1 必须实际运行三张不同结构/主键名称的表；
  无法闭合的 runtime 或 schema 前置缺口需要记录具体证据，并重新估算后续范围。
- 逐表 preflight 事实由后端从真实多表 spec/introspection/目标连接推导。
  不让 UI 用几份临时单表 spec 的绿灯替代多表运行时校验；不消除现有 warning 来伪装认证。
- YAML、API、UI 使用同一 spec；隐藏高级字段、已保存 connection reference 与 secret reference 往返保持。
  草稿/URL/公开证据不携带连接密码或完整 secret spec。
- 一次创建和启动都针对同一 pipeline ID，分别报告实际结果。
  请求超时或返回结果未知时，保持未知并核对现有对象，不自动重复创建或重置 checkpoint。
- 表级结果来自当前 reconcile 报告，展示核验范围、方法、时间及支持边界。
  不把 running、写入计数、仅行数匹配或一次样例成功包装成“所有表实时一致”。
- checkpoint 是同一多表管道共享的恢复边界。保留 sink 确认或 durable DLQ 后才能推进的契约；
  DLQ 保存失败继续阻断，不能为了让其他表显得正常而丢失故障表记录。
- resync 沿用已有停止/代际隔离要求。停止同一多表管道会暂停其他表；本期不承诺零停机切换、
  各表独立 checkpoint 或跨表原子快照。目标历史/tombstone 不自动删除。

预期修改范围仅限现有向导/配置/i18n/API types、详情 Integrity/恢复入口，必要的
introspection/preflight/reconcile/resync 契约补齐、最近测试、该路径 e2e 与文档证据。
正式 plan 应列出具体允许文件；当前不授权泛化 connector、schema compiler、通用事件流或调度重构。
回滚使用已有 spec/version、metadata 备份和原加密 key；前置失败不落库，已开始的数据写入不承诺跨表回滚。

## 必需验收与证据

| ID | 判定 | 证据范围 |
| --- | --- | --- |
| A1 | 在真实 UI 勾选三张表并生成同一普通 spec，默认不编辑 JSON/YAML；单表旧草稿/高级字段不丢失 | descriptor/introspection、spec/API/UI 往返和真实浏览器 |
| A2 | 映射、真实业务键、snapshot 覆盖、版本/删除语义逐表可确认；三表不能意外写到同一固定目标 | 实际配置、preflight 与目标 DDL；故意冲突负向 |
| A3 | 逐表阻断/警告/未知与真实权限/schema/可达性一致；缺主键不得静默转成仅增量或跳过历史 | 缺主键、缺权限、旧目标不兼容和不可达负向；保持已有 blocking/warning 契约 |
| A4 | 三张表初始数据分别到达，随后各表 INSERT/UPDATE/DELETE 到达；未选表不被同步 | 合成 fixture：orders 100 行、order_items 50 行、users 20 行；源/目标按各自业务键核对 |
| A5 | 逐表核验使用 ClickHouse 当前可见状态及共同编码/摘要；相同数据、真实差异、不支持类型分别正确 | 静置 fixture；同数不同内容负向；单表差异；支持范围沿用 IT-10 |
| A6 | 创建、启动、等待数据、已核验与未知分别报告；同一 ID 的直达、刷新和返回保留对象 | 完整 app/UI 及现有生命周期 API，不引入假成功状态 |
| A7 | 对一张表的受控目标错误，DLQ 记录与身份不串表；修复后的 dry-run/replay 和剩余量真实 | 含不同表身份的故障记录；dry-run 不写目标/不删 DLQ；按实际 identity 核对恢复 |
| A8 | 选定表 resync 要求停止并确认暂停其他表的影响；不能借机清空其他表数据或 checkpoint | 现有 resync API/代际隔离；重同步前后核对三张表；不得承诺它修复任意目标多余行 |
| A9 | crash、重启、checkpoint reset/replay 后每张表的数据均可核对，重复按业务键/源序吸收；DLQ 保存失败仍阻断 | 同一 app 候选的真实恢复及失败注入；沿用 checkpointed at-least-once |
| A10 | 新多表 UI/data 证据来自同一保存候选，文档及 metadata 保持声明一致，最终门禁通过 | 相关 unit/race、frontend、UI/data e2e、三 storage 与 exact-candidate/Delivery；不删旧 case、不增 allowlist |

正式立项时为每项列出命令、夹具、产物、来源 commit/镜像/可执行文件 hash；
所有结果记录 pass/fail/skip/block。跨进程、重放及三个存储后端的验收不能由一个窄单测替代。

执行环境需要 native 容器 runtime、固定 MySQL/ClickHouse 镜像、隔离网络/卷及浏览器测试工具；
owner 为执行环境维护者，解除环境阻塞的检查是完整 app 的实际三表首批写入与核验。
本地 Go 不可用时按仓库 CONTAINER_CLI/开发镜像规则运行测试，不能替换必需的 native/e2e 证据。

## 范围与风险

- 多表异构主键与目标 schema 是最主要技术不确定性：先做实际运行和 preflight 契约核对，再冻结估算。
  首期验收使用每表单列数值主键；复合键、高级映射保留已有支持，不据三表夹具扩大其易用性认证。
- 共享 checkpoint、管道级停机和非跨表原子快照必须解释清楚，不承诺各表无影响独立恢复。
- 实际需求频次未知：当前推荐基于代码摩擦和已交付能力。出现明确的字段清洗/单表痛点时应调整选择，
  不用工程推断替代用户证据。
- [UI-E 研究](./iterations/UI-E-task-flow-recovery/research-protocol.md)仍缺 3–5 名目标参与者；
  内部技术走查与 Playwright 只证明行为，不证明新用户已达到首次成功 ≤30 分钟/恢复 ≤10 分钟。
  本期不重做全局导航或全局字段分层；该研究原有解除条件保持。

常见字段清洗、第二数据库/数据场景、整库自动发现、数据库表 JOIN/宽表、复杂窗口、
CH-C5 容量/背压、通用诊断事件、原子 rollout、插件扩张和 distributed 均不进入该候选迭代。
它们在现有 backlog/候选池的相对顺序不因本文改变。

## 晋级输入

如果选择该方向，先把结果和 A1–A10 写入 ROADMAP 的候选晋级记录，再生成对应 spec/plan/tasks，
明确允许文件及 claim record。实施遵循仓库的 sync → claim → bounded increments →
vertical slice → acceptance evidence → roadmap reconciliation 闭环。

当前交付物只是本提案及代码依据；没有实施多表 UI、没有领取 active 项，也没有新增运行认证声明。
