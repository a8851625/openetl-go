# IT-10 技术方案

> 状态：T10.1–T10.3 `delivered`，T10.4 `active`，Round: 4/5。验收以 [spec](./spec.md) 与 [ROADMAP](../../ROADMAP.zh.md) IT-10 为准。
> 只扩展已有 spec、descriptor/preflight、详情/对账和 recovery；一位实现者顺序推进。

默认投递保持 checkpointed at-least-once；读侧核验、模板和 UI 不能改变源位置、sink ack 或 durable DLQ 边界。

## 方案与文件边界

| 增量 | 允许修改的现有路径/必要新增文件 | 用户结果 |
| --- | --- | --- |
| T10.1 | 中英文 quickstart/README 入门段、`docker-compose.quickstart.yml`、`pipes-quickstart/` 的首例及说明；自有合成 fixture/入门 smoke；`quickstart-env.sh` 与 Git/Docker 的凭据文件排除 | 干净环境实际跑出已有数据＋增量，认证说明有效 |
| T10.2 | `web/src/pages/pipelines/first-task-wizard.tsx`、必要spec/default helper、最近调用组件/tests、`web/src/lib/api.ts`/`types.ts`、`web/src/i18n.ts`；必要的 `server/schema.go`、`connection_context.go`、`preflight.go` 及最近 tests；`first_sync_ui_e2e.py`配置阶段 | 真实连接/schema 到可启动 spec，无 JSON/YAML 必填障碍 |
| T10.3 | `server/reconcile.go`/`reconcile_test.go`；`PipelineDetailPage.tsx`、`pipeline-integrity.tsx`、API/types/routing 的最近 tests；只在实际缺字段时更新 API 文档 | 目标当前数据可核验，方法/范围可解释 |
| T10.4 | 既有 recovery UI/helper 与最近契约 tests；新增 `hack/first_sync_ui_e2e.py`；`hack/release_candidate.py`/最近 tests、`.github/workflows/_candidate.yml`；本轮 docs/evidence | 同一保存 app 证明修复、续传和当前候选完整门禁 |

每轮同时更新本迭代 tasks/evidence 与 ROADMAP。新文件只用于该垂直行为或必要 fixture。
不改 CDC 写入/源序/生命周期安全算法、metadata schema、StateStore、全局导航或新连接器。
如果现有后端契约有阻断性缺口，写清复现、最小修复文件和验收后再在该增量内处理。
`resource/public` 仅通过正常 frontend build 更新，禁止手改生成输出或加入 demo 控制。

## T10.1：启动、认证与首例

- 用 MySQL＋ClickHouse＋完整 app 的隔离环境按文档实际执行，记录服务/地址、健康检查、首批目标数据。
- Compose 使用用户提供的 token/key 输入，文档使用能更新容器环境的步骤；仅 restart 不能应用新 env。
  验证 token 的 401/200 以及 key 配置的持久化行为，公开报告只保留结果不保留实际凭据。
- 提供具名 `mysql_snapshot_cdc -> clickhouse` 单表首例，`transforms: []`；首例明确 auto-create、
  `source_order`、`pk_columns`、`_version`/`_is_deleted` 与目标当前状态查询。
- 新首例与旧 `mysql_cdc` 示例使用不同 pipeline 名称/目标，不冒用旧 checkpoint。
  默认体验只导向该完整同步首例，其余示例保留可选；旧数据卷和持久化 pipeline 不自动删除。
- MySQL readiness 使用真实可供 app 访问的已认证连接，避免初始化 socket 服务提前满足健康检查。
  容器内 `quickstart-mysql:3306`/`quickstart-clickhouse:8123` 与宿主机映射分别写明。

回滚：恢复旧 Compose/示例入口，不删卷/目标/checkpoint；新示例使用独立身份，旧任务继续原位置。
测试包含 fresh volume、已有卷、错误凭据、未授权/授权请求与启动前已存在的数据。

### A2 必要前置：源端 NULL 保真

真实首批 smoke 已写入全部 100 个业务键，但 10 行 `note=NULL` 在目标成为空字符串。
MySQL Describe 已提供 `Nullable`，runner 已调用 `SourceSchemaConsumer`；ClickHouse 未接收该元数据，
auto-create 从 `varchar`/首个非空样例生成 `String`，HTTP 写入将 NULL 默认化。
此缺口直接阻断 A2，不新增主任务或降低逐字段验收。

- 允许最小修改 `internal/etl/sink/clickhouse.go` 与最近 ClickHouse schema/value tests，
  让已有 Describe 元数据参与 scalar auto-create/add-columns 的类型选择，保留 record 声明类型优先级。
  完整 app 复现还确认 `SinkWriteHook` 阻断了 consumer 断言；仅在 `pipeline.go` 的该启动接线
  和最近 runner tests 中沿用既有 validator 解包方式转交元数据，不修改 source/commit/lifecycle算法。
- 真实 NULL 写到非 Nullable 目标列必须报告写入错误并沿既有 DLQ/checkpoint 契约处理，不能悄悄变成默认值。
  空字符串仍是空字符串；缺字段和 reserved version/tombstone 的既有处理保持。
- 不自动 ALTER 已有目标，不改 source order、checkpoint、源 Describe 或连接器认证范围；
  目标 schema 的修复由用户明确执行，回滚不撤销目标 DDL 或业务数据。
- 证据：生成 DDL/NULL 与空串的 unit/race、native/HTTP 既有回归，以及重建完整 app 后的 100 行逐字段 smoke。

## T10.2：现有向导的首路径

- 复用数据库同步模板/步骤，推荐“同步已有数据并持续更新”，对应唯一真实 source 类型。
  只选择 source/sink 连接、库表、目标；高级配置保留现有入口和已编辑值。
- 从 descriptor/introspection 获取必填字段、真实 schema/PK、secret flags 与预览；
  不用静态 UI 表声明能力或猜测缺失主键。来源更换后重新核验关联字段，不覆盖用户已明确修改的值。
- 默认无 Transform；不生成 `identity` 来阻断 reconcile。用户主动添加 Transform 后，明确对账范围限制，
  不把它偷偷删掉。无样例要求的数据库路径不强迫编辑 sample JSON。
- 保持 source/sink 连接引用、完整 spec/default/高级字段与 YAML 往返；
  来源权限、目标旧表 engine/版本列、不可达的 remediation 留在对应字段/操作上下文。
- Create 与 Start 分别按真实结果展示；参考路径仍走常规 validate/preflight/create/start，不能旁路。
- A4实际预检要求demo的schema discovery grant：允许对`testdata/first-sync/mysql/01-init.sql`
  加SHOW DATABASES以对齐既有preflight，仅用于自有fresh demo，不给真实源库自动授权。
- A3实际HTTP回归确认validation会在返回spec中回显inline/解析后的catalog凭据。
  允许仅修改`server.go`的`handleSpecValidate`线性/DAG响应与最近tests，复用现有maskSpecSecrets；
  不改内部执行spec、存储或认证。成功/失败都脱敏，catalog凭据保存值保持。
- A4 actual old-target probe确认nullable MySQL source到CH `String`仍preflight200。
  允许在ClickHouse sink增加只读`ValidateSourceNullability`方法及近tests，并由preflight在
  真实MySQL schema/无Transform路径调用。已有列不接受NULL即blocking field issue；有Transform时
  由实际转换/写入契约验证，避免把合法coalesce/filter路径误判。没有自动ALTER或写侧语义变化。

回滚：恢复模板/表单呈现；既有持久化 spec 和高级字段不变，不能为旧 UI 清理用户配置。
测试覆盖正向、权限/主键/schema 负向、旧 spec round-trip、添加 Transform、已有 draft 和 start 失败。

## T10.3：真实结果核验的必要前置

### 目标读取口径

当前 `reconcileCountSQL`/digest/bucket 查询使用物理表；ClickHouse 的 UPDATE/DELETE/replay 会保留版本行。
对 `source_order` 路径，先验证声明的目标 contract，读取逻辑当前状态：先完成 `FINAL` 版本合并，
再按正确的 deletion 语义排除 tombstone。计数、摘要、桶与样例必须使用同一 target view；
不能只给 COUNT 加 FINAL，或先过滤 tombstone 再合并导致旧行复活。
仅加读侧参数/查询构造，不执行 OPTIMIZE、DELETE mutation、历史清理或自动 ALTER。

### 内容摘要的可比性

当前 MySQL 用 CRC32、ClickHouse 用 sipHash64，并直接比较结果；不同算法的数字没有可比性。
为本期支持类型选择共同的确定性编码/摘要，先用 MySQL 8/ClickHouse 24.3 实际 SQL probe 验证。
输入包括整数、字符串、NULL/空串/字面量标记、固定小数、日期时间、大小写列名和真实差异。
记录方法/version/编码与每侧口径；只有相同声明才可比较。不能只把两种旧算法改成相同 method 标签。
不能可靠规范化的类型/方法明确 unsupported 或限定为有声明范围的按键样例核验；
不会因此生成全量 match，也不扩展 JSON/BLOB/任意转换的通用对账。
原有同库对账行为保留回归；其他跨库算法不匹配不能继续返回假的 content_mismatch。

实际 probe（2026-11-29，MySQL 8.0.46 / ClickHouse 24.3.18.7）已冻结首路径的方法：
逐字段 NULL 标记＋UTF-8 字节长度/HEX 编码，SHA256 行摘要，64 位大端前缀的精确十进制求和。
NULL、空串、字面标记、控制字符、中文/emoji、Decimal(12,2)、Date 与微秒 DateTime64(6) 均一致。
MySQL 文本 CAST 显式指定 utf8mb4，避免会话字符集把中文转换为问号；ClickHouse 用 Decimal256 求和。
只读实现允许必要的 `reconcile_digest.go` / `reconcile_current_state_test.go`，复用现有 SQL 查询面；
验证目标 engine/version/delete 列后，计数、摘要、桶、样例共用 FINAL 后排除 tombstone 的视图。
没有结果、缺 JSON 字段、非法行数、未知类型/时区不转成零或全量 match；API 追加方法/范围/已知状态字段。

### API/UI 衔接

- 复用 `/api/v2/pipelines/{id}/reconcile`：GET capabilities、POST 核验；必要的新增 method/read-scope 信息
  是向后兼容字段。使用已有 started_at/finished_at/limits，不捏造 last successful write。
- 复用 `#/pipelines/:id/overview` 与 `/integrity`、现有 hash router；对象来自创建响应/真实列表解析。
  结果操作具备 pipeline/源表/目标表、时间、查询口径和样例/全量范围。
- 创建/start 成功只表示生命周期结果；在核验完成前显示等待/未核验。读失败、不可用、
  CDC 在途差异如实显示，不将累计计数、行数相等或抽样一致当作全量内容证明。
- 对账由用户触发，有 timeout/数量限制；刷新可重新查询/明确结果过期，不新增 SQL 结果历史表。

回滚：撤回新增呈现/读侧方法并关闭无法正确解释的该路径核验，保留业务数据和写入契约。
旧 server/client 缺新字段时显示范围未知；不能退回旧的不同比较算法并继续称结果可靠。

## T10.4：恢复与同一候选证据

复用 P1 的 recoveryId、连接引用、dry-run、replay 结果与生命周期状态。
UI 只串接同一任务的现有操作；未知关联不按时间/错误文本合并，重复 replay 的安全确认保留。

### A7 必要前置：所选源库表的事件边界

恢复实测 r4 发现 `orders` 的任务收到了 `orders_legacy_target` 的 CREATE TABLE DDL，
20 条 backlog 中混入了测试辅助表事件，回放在第一条 DDL 失败，不能作为 20 条订单恢复证据。
现有 canal 行事件正则未锚定完整库表名，且上游 canal 的 DDL 回调不使用该过滤器。
本项仅允许在 `source/mysql_cdc.go`、`mysql_snapshot_cdc.go`、必要的表选择 helper/最近 tests
及配置文档内修复源库表选择：转义数据库/表名字面值并锚定完整标识；复用 canal 已解析的
`OnTableChanged` 标识过滤 DDL，不另建 SQL parser。不含所选表的 DDL 不交付；同时触及选中与
未选表的 DDL 明确阻断，不静默丢弃选中表的变更。选中表 DDL 保留原文和位置/既有 sink policy。
不改 checkpoint 提交、源序、CDC 生命周期或 DDL 翻译算法，也不清理已有用户 DLQ。
first-sync 须验证未选表不产生目标数据/DLQ，故障前 backlog 为零，20 条 DLQ 全部对应
`orders` 的 INSERT 主键 1001–1020。更新完整 app 后再执行恢复/候选与原 CDC 回归。

恢复夹具在首批数据后停止自己的示例任务，使故障/全局健康检查只覆盖向导创建的主任务；
主任务重启仍须通过原 health 和授权 API，不能忽略旧任务 backlog 或放宽健康判定。
A8 的“checkpoint 未推进”比较 source 的真实 `phase/file/pos`，不把保存 timestamp、generation
或 envelope 的 sink commit 时间当作源进度；未知/非法坐标和有 state 的 envelope 拒绝用于本夹具。
每条受控 INSERT 前记录 MySQL master 坐标，与现有 snapshot CDC 的前一事务边界契约精确对照。
等待已确认记录的坐标实际落盘后再注入故障，记录 before/after/未提交或失败行坐标；
DLQ 保存失败后坐标须仍是前一条已确认记录，解除故障并重启后失败行和其 checkpoint 都须到达。
不修改运行时 checkpoint 或 DLQ gate，不用日志文本代替真实坐标与最终业务数据对账。

### A9 有界补验收：当前 CI 的启动与 schema drift 回归

首轮当前CI `46182264802` 的source/三storage/frontend/race/资源检查通过；旧path证据因相关源码改变被正确拒绝。
原snapshot→ClickHouse tagged/shell和replay-ordering回归在新增loyalty后reset/update未达到目标值；
新first-sync在ClickHouse容器初始health未通过时失败，均保持failed，不移除原case或放宽门禁。
允许仅在现有`internal/etl/sink/ddl/translator.go`/最近tests、ClickHouse source schema integration及
`internal/etl/e2e/path_mysql_snapcdc_clickhouse_test.go`的诊断/同一验收内核对并修复新增列NULL语义；
沿用当前NULL写入失败保护、源序和checkpoint，不能用NULL→默认值让回归变绿。
允许在`docker-compose.quickstart.yml`/必要入门说明和first-sync夹具/tests中修正固定24.3变体的真实就绪检查，
必要故障使用同一自有网络的不可达/恢复，避免额外任务或不稳定的依赖进程重启；实际目标/源位置/20条DLQ验收保持。
两个补验收均归T10.4/A9，仍为Round4/5；不是新roadmap项，不升级maturity，不改变发布/merge边界。

第二轮CI `46185648532` 的source/三storage/frontend/race及全部旧candidate cases通过，
first-sync仍在CH初始health失败。实际Docker Compose5.8.1与Podman Compose1.6.0复现确认：
前者的`config`保留command/entrypoint/healthcheck中的`$$`，后者已解码成`$`；
隔离夹具随后统一转义，导致Docker侧执行了重复转义的健康检查。
仅允许在现有`first_sync_smoke.py`/最近tests中按实际provider解码上述命令字段后再渲染；
已解析environment值不改，未知provider明确失败。失败时采集脱敏health/CH error log，仍执行原cleanup。
本地r11用实际Docker Compose5.8.1驱动native Podman，通过完整108+17 checks、两侧cleanup与原guard；
这不是Docker engine认证。夹具变更须新保存候选及全部mandatory cases复验，不能复用失败CI2称certified。

第三轮CI `46188151993` 的source/三storage/frontend/race/资源及全部旧candidate cases通过；
新first-sync的完整app实际108+17 checks/exit0/cleanup通过，但最终guard把Docker29的OCI index ID
与保存configuration SHA256直接比较而失败。仅允许在现有`first_sync_smoke.py`中按任务指定CLI
保存镜像、复用`release_candidate.image_archive_config`取得实际configuration摘要；实际provider ID单独保留。
`verify_first_sync_probe`比较该保存配置摘要和实际executable；缺/错摘要、partial/缺checks仍拒绝。
最近tests必须覆盖provider index与config不同，以及parent/core缺失或错误配置摘要；不把失败CI3改写成认证。
此为同一T10.4/A9候选身份前置，Round4/5；修正后重新构建并执行全部mandatory cases。

CI4 `46189707830` 的完整运行108+17/exit0/cleanup仍通过，但UI runner旧赋值又把config摘要覆盖到
provider ID，通用镜像校验拒绝；32/37 jobs success，case/认证/aggregate保持failed。
仅删除`first_sync_ui_e2e.py`该覆盖，保留prepare/capture所得provider ID；候选run/collect将实际加载的
execution ID传给first-sync guard，同时绑定core/UI。UI启动前回归先复现失败、修正后通过；
最近tests拒绝parent/core/两侧把config当provider，缺/错config和partial约束保留。仍归T10.4/A9，须新候选全量复验。

新增 first-sync 场景采用既有候选 UI runner 的 `--cli/--image/--out` 约定，
在 `_candidate.yml` 的浏览器矩阵与 `release_candidate.py` 的必需 case 集合中同步登记；
缺该 case、错误镜像/可执行文件、skip 或失败均阻止 certified/Delivery。
原有 P1 UI、shell、tagged path 和 storage/source cases 全部保留，最终 job 数按实际矩阵记录。
如认证后回填 IT-10 evidence 触发 strict descendant 检查，允许最小修改
`hack/cmd/check-connector-evidence/main.go`/最近 tests：只加入明确列出的本轮 bookkeeping 文件，
runtime/script/workflow/fixture 变动仍须重新认证，不增加全局 allowlist。

回滚：恢复新增入口/测试接线时保留旧回归门禁；recovery 数据、DLQ/checkpoint 和目标数据不删除。
撤回新 case 后不得称 IT-10 已通过当前候选验收。

## 数据语义与固定夹具

| 边界 | 必须保持 |
| --- | --- |
| source position | snapshot 游标与已保存 binlog handoff；后续用同一 lineage 的源序，不能用 UI 或写入时钟生成版本 |
| sink ack / checkpoint | 已确认目标写入或 durable DLQ 后才可提交；停止/取消未提交的批次由重启/replay 再处理 |
| 重复/删除 | 业务主键＋源序 ReplacingMergeTree；逻辑读验证最终值/删除，物理版本行数不是重复交付错误结论 |
| 失败与 DLQ | dry-run 不写业务目标、不删 DLQ；持久化失败阻断；replay 状态/成功失败/剩余 backlog 真实 |
| reset / target | reset 会重放，不自动清空目标；切换 source lineage/目标是独立迁移，不沿用旧域造成静默漏数 |
| secret / storage | 仅自有合成数据；secret URL/日志/导出禁止；无 schema migration、默认上报或结果历史表 |

基准夹具 `orders(id, revision, amount_cents, note, updated_at)`：启动前 100 行；
新增 id=101、更新 id=1 的 revision/value、删除 id=2；CDC 追平后最终 100 个可见业务键。
在源端静置的边界比较全部 fixture 字段，不用采样代替这 100 行的测试对账。
故障阶段产生 20 个独立失败记录；fixture 可显式设置批次/retry/circuit breaker 来得到确定场景，
这些参数不进入产品默认值。先 dry-run 再 replay，最终核对新增记录/剩余 backlog。
测试资源使用任务前缀、隔离网络/卷；不操作用户真实库，不加入 Failure demo 等产品控制。

## 检查、风险与外部输入

按增量先窄后宽；以下为验收入口，实际运行结果见[evidence/acceptance.md](./evidence/acceptance.md)。
当前HEAD CI46193699649与源/候选/Delivery聚合通过，T10.1–T10.4已交付。

| 范围 | 检查入口 |
| --- | --- |
| compose/schema/格式 | compose config、shell syntax、YAML parse、gofmt、`git diff --check` |
| API/read-side | `GOTOOLCHAIN=go1.24.13 go test ./internal/etl/server -count=1`；数据/lifecycle 涉及并发时加 `-race` |
| frontend | 在 `web/` 执行 `npm run typecheck`、`npm test`、`npm run lint`、`npm run build` |
| data/recovery | 既有 `hack/e2e-snapshot-cdc-clickhouse.sh`、`hack/e2e-clickhouse-replay-ordering.sh`；必要 auth/token 与 UI 回归 |
| 新用户任务场景 | 新 first-sync runner，在保存候选完整 app 上执行；不能用 Vite/mock/观测 executable 替代 |
| 最终交付 | source/三 storage/frontend、原 case＋新 first-sync、strict source/image 和 Delivery Passed 当前 HEAD 聚合 |

无本地 Go 时按项目容器规则使用 `etl-go-dev:latest` 与 Go cache；容器选择来自
`hack/container-cli.sh`，当前本机显式 `CONTAINER_CLI=podman`，CI 默认 Docker。
不会把 Docker→Podman 的同一 executable 当成两个 provider，也不增加跨引擎 benchmark。

| 风险/依赖 | 缓解与边界 |
| --- | --- |
| 原生 runtime/镜像/浏览器工具缺失 | owner：执行环境维护者；输入：MySQL8/CH24.3、native CLI、隔离空间/Playwright CLI；unblock：实际首批/对账 smoke；缺项记录 blocked_external |
| 摘要/类型规范化比预期复杂 | 首路径的共同编码 probe 与 unsupported 边界先冻结；不做任意数据库/类型兼容；超范围写有界后续 |
| 实走发现需要全局产品结构调整 | 继续修确定性技术缺口；结构改动依 UI-E 研究，不用本轮绕开参与者前置 |
| 32h 估算偏小或最终 CI 失败 | 8h 缓冲只用于本项必需修复/证据；不足时保持 active/精确外部 blocker，验收不改小 |

没有发布、merge/tag、maturity 晋升、新 connector 或第二场景。下一项只有在用户新指令后再领取。
