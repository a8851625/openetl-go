# IT-10：首条数据库同步成功闭环

> 状态：`delivered`；IT-10 / T10.1–T10.4全部交付；规划日期：2026-11-28，技术交付日期：2026-11-29。
> 基线：`2fc2ae3d8f876d1ee3532ceac40e56499b65451c`；1 位实现者、两周参考窗口。
> Round: 4/5；A1–A9通过；当前HEAD CI46193699649的37/37 jobs及Delivery Passed通过。
> 正式验收以 [ROADMAP](../../ROADMAP.zh.md) IT-10 为准；技术输入见 [plan](./plan.md)，领取顺序见 [tasks](./tasks.md)。

## 用户问题与目标

业务库已有订单数据，后续还会新增、修改、删除；用户需要一份持续更新、可用于查询的分析库数据，
希望省掉自己编写全量导入、增量同步和故障补数脚本。

本迭代的结果是：**用户沿同一条路径接入自己的 MySQL 库表，确认已有数据和后续变更到达
ClickHouse，并在一次目标库故障后完成修复、续传和结果核对。**

用户在前轮要求“核心能力简单易用、先解决核心痛点”，本轮要求按该方向整理具体内容。
因此沿用已讨论的数据库全量＋增量场景，CH-C5 容量/背压后移。
这里的用户痛点来自产品定位与当前操作链路，尚不是外部用户研究已验证的结论。

## 具体交付内容

| 用户现在要解决的问题 | 本迭代交付 | 用户怎样确认有用 | 顺序 / 当前状态 |
| --- | --- | --- | --- |
| 已有数据怎么导入，后续变更怎么接着同步？ | 一套可以照着执行的启动说明与全量＋增量示例，明确连接地址、账号权限和目标表 | 启动前的 100 行进入目标；后续新增、修改和删除持续生效 | T10.1 / `delivered` |
| 配置项太多，自己的库表应该怎么填？ | 沿现有向导选择连接、库表和目标，显示真实主键、建表预览及需要修正的字段 | 常规路径不用手写 JSON/YAML，生成的同一份 spec 可以创建并启动任务 | T10.2 / `delivered` |
| 页面显示运行中，数据到底对不对？ | 创建后进入同一任务的核验入口，显示源/目标当前数据、核验时间、范围和具体差异 | 更新、删除和重复重放后仍能核对当前业务状态；读失败或不支持的范围有明确结果 | T10.3 / `delivered` |
| 目标库出错后，要不要重做全量、怎么补失败数据？ | 同一任务内查看失败记录，修复连接/配置，先 dry-run，再确认 replay，最后重新核对 | 20 条受控失败记录恢复后与目标业务数据对上；停止、重启和重放保留已交付数据 | T10.4 / `delivered` |

以上四项共同交付一条可以持续使用的同步路径，验收对应 A1–A9。
两周为参考窗口，按 1 位实现者、40 专注小时规划：承诺 32 小时，缓冲 8 小时；
按接入 → 配置 → 核验 → 恢复顺序交付，A1–A9与同一保存候选24个必需场景已通过。

## 唯一主路径与产品范围

| 项目 | 本轮冻结范围 |
| --- | --- |
| 数据路径 | `mysql_snapshot_cdc -> clickhouse`，无 Transform、单源表，验收样表为单数值主键 `orders.id` |
| 运行形态 | standalone、default 构建、SQLite metadata、真实完整 app 与内嵌 React UI |
| 目标协议/版本 | ClickHouse HTTP，容器内 8123；沿用仓库 24.3 fixture，记录实际版本与镜像 digest |
| 写入语义 | `version_mode: source_order`；`pk_columns: [id]`；`ReplacingMergeTree(_version, _is_deleted)`；允许明确的 auto-create |
| 用户入口 | demo 体验、现有向导配置自己的库表、详情/对账、现有 recovery/DLQ；同一份 spec |
| 主要交付 | 接入步骤可执行、默认配置可完成、实际数据可核对、一次故障可续传 |

既有复合主键、多表、其他协议/连接器和高级 YAML 入口保留原支持，不据本轮单路径验收扩大认证声明。

## 规划基线的事实与缺口（已在本迭代关闭）

| 事实依据 | 对用户结果的影响 | 归属 |
| --- | --- | --- |
| `docs/quickstart.zh.md` 的服务清单与 `docker-compose.quickstart.yml` 不一致；token/key 的 export + restart 未被 Compose 注入 | 按说明执行时，环境与认证结果不符合预期 | T10.1 |
| `pipes-quickstart/mysql-to-clickhouse.yaml` 使用 `mysql_cdc` 和多表 | 不能把该示例说成“已有订单＋后续变更”的首条全量同步 | T10.1 |
| 向导已有连接、schema、preflight 和多种模板；数据库模板默认带 `identity` Transform | 默认配置仍需核对；带 Transform 的 spec 被现有 reconcile 拒绝 | T10.2 |
| `server/reconcile.go` 的目标查询不使用 ClickHouse 当前状态视图；MySQL CRC32 与 ClickHouse sipHash64 的摘要被直接比较 | UPDATE/DELETE/replay 的历史行会影响计数；不同方法的摘要不能证明内容差异 | T10.3 |
| 已有详情/Integrity 和 P1 recovery 事实，创建后触发 `onCreated` | 需要实走核验“启动 → 看结果 → 修复 → 再核对”的对象/操作衔接 | T10.3/T10.4 |

上述为规划基线的代码/文档证据；真实运行复现和修复记录见对应增量及验收矩阵。
P4、IT-5、IT-8、P1 的既有能力作为基线，已满足部分更新当前证据。

## 验收标准

| ID | 必需验收 | 判定与证据 |
| --- | --- | --- |
| A1 | 干净环境按文档启动实际服务；启用 token/key 的步骤真实生效，未授权请求拒绝、授权请求成功 | Compose 配置解析＋真实 app/API；连接信息与 secret 不进入公开产物；T10.1 |
| A2 | 首例覆盖启动前已存在的 100 行订单，并持续同步后续 INSERT/UPDATE/DELETE；示例不混淆仅增量与全量＋增量 | source/target 按业务键逐字段对账；新示例不用旧 CDC checkpoint 冒充 snapshot checkpoint；T10.1 |
| A3 | 用现有向导选择真实连接/库表，默认无需编辑 JSON/YAML；无 Transform 的首路径生成空 Transform 列表；已有高级字段往返保持 | descriptor/introspection、preflight、spec/API/UI 往返与真实浏览器；T10.2 |
| A4 | 启动前说明目标表、主键、建表、源序与删除语义；权限/schema/不可达问题按既有 blocking/warning 契约解释，创建与启动分别报告真实结果 | 真实连接/权限/旧目标表负向；不得改用 wall-clock version 或绕过安全门；T10.2 |
| A5 | 创建后能定位同一 pipeline 的结果核验；直达、刷新、返回保持对象；启动、等待数据和已核验结果分开，URL 不含 secret/spec | 原有 hash router＋详情/Integrity 的真实容器回归；T10.3 |
| A6 | MySQL→ClickHouse 核验使用目标当前可见状态；仅比较同一方法/编码的内容摘要，不能把 CRC32 与 sipHash64 数值直接比较；样例/全量/不支持的范围明确 | 100 行静置 fixture、更新/删除/重复 replay、相同数据与真实差异负向；记录方法、查询口径、时间及范围；T10.3 |
| A7 | 同一故障对象完成修复、连接/配置验证、dry-run、明确确认 replay 与恢复核对；成功/失败/剩余 backlog 与实际一致 | 受控 20 条 DLQ；dry-run 不写目标/不删记录；恢复 identity 与刷新/返回；T10.4 |
| A8 | 停止/重启、sink ack 后 checkpoint 前 crash、checkpoint reset 与 DLQ replay 不丢应交付数据；重复由源序/业务键吸收；DLQ 保存失败仍阻断 | 真实 app 与既有 CH 恢复脚本/必要 fixture；native 原契约回归；T10.4 |
| A9 | 当前版本相关 unit/race、frontend、真实 UI/data e2e 与最终 source/storage/candidate/Delivery gate 通过；新 first-sync 证据来自同一保存候选；文档/版本/secret/maturity 一致 | 当前 HEAD CI、完整 app digest/executable、验收矩阵；不删旧 case、不增 allowlist；T10.4 |

不同数据库/类型无法证明摘要可比时必须明确 unsupported 或限定样例核验，不输出虚假的 match/content_mismatch。
首路径的固定支持类型与方法在 T10.3 编码前用真实 MySQL/ClickHouse probe 冻结；不扩大成通用 SQL planner。
本期不要求任意 JSON/BLOB、跨库类型或任意 Transform 的全量内容对账。

## 交付约束与研究边界

- 保持 `Source -> Transform -> Sink`、checkpointed at-least-once。创建/start/累计处理量不等于数据已核验。
- sink 确认或失败记录 durable DLQ 才能成为 checkpoint 边界；DLQ 持久化失败不能继续提交。
- 不删除旧目标历史/tombstone、不自动重置 checkpoint、不自动修改源端账号/权限来让 demo 通过。
- 使用现有向导/导航/health/recovery 模型，修复单路径具体问题；没有全局信息架构或字段分层重做。
- UI-E 的 3–5 人研究仍 `blocked_external`；≤30 分钟首次成功、≤10 分钟定位修复是待验证用户目标，
  不以工程师/Playwright 耗时替代。其研究和结构改动不属于本期必需技术验收。

## 容量、依赖与完成定义

1 位实现者；10 工作日×4 专注小时＝40 h。承诺 32 h（8+8+10+6），缓冲 8 h（20%）。
从前案的配置工作移 2 h 到结果核验，因已识别读侧必要修复；总容量不变，非历史 velocity。
依赖顺序 T10.1→T10.2→T10.3→T10.4；四项已按前项证据依次交付。

外部环境输入为 native 容器运行时、固定 MySQL/ClickHouse 镜像、隔离网络/卷和浏览器工具；
owner 为执行环境维护者。解除测试是一条完整 app 的实际连接、首批写入和对账 smoke。
缺服务/镜像记录精确 blocker，不以 unit 或旧版数据代替。

IT-10 只有在 T10.1–.4 全部 `delivered`、A1–A9 必需验收通过、
[验收矩阵](./evidence/acceptance.md)填入真实命令/产物/版本、相关文档/证据完成后才能 `delivered`。
任一必需项目未验证则保持 active 或记录精确外部 blocker；不把未做检查转成非目标。
不自动开始 CH-C5、第二数据场景、发布/合并或新一轮任务。
