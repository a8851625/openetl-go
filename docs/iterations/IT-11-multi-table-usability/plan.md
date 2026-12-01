# IT-11 技术方案与允许范围

## 同步与前置事实

当前 main 已发布 beta.22，IT-10/P1/IT-9 delivered，无其他 active 主任务。用户的执行目标使本候选晋级；
保留原 CH-C5–C8 相对次序和 UI-E 研究 blocker。原未跟踪 proposal 保留并纳入本迭代文档。
使用 feat/it11-multitable-usability-20261129 分支，执行环境 CONTAINER_CLI=podman（本机 native Linux arm64），
最终保存候选由 CI native Linux amd64 认证，不能用本地模拟执行替代。

## T11.1：真实选表到写入

在现有 Source 上增加显式多表选择，数据库/表/PK 来自真实 connection introspection。
保留原单表 select 与已有高级值；多表数据由 source.config.tables + 每表 pk_columns 表达。
使用新小型配置 helper：多表不留下误导的 scalar table/pk_column；不覆盖用户已有每表 override。
首路径默认 ClickHouse table_template={table}_synced、pk_columns_from_metadata=true、source_order。
用户明确修改的固定目标/业务键/高级映射不得被自动替换；显示风险交给实际 preflight。
先用三种不同表结构/主键名通过真实 API 跑通，再冻结 UI 默认；必要缺口仅限本路径的前置问题。

必要前置（真实 UI 失败已证实）：Connection refresh 会按 descriptor scope 清理字段；table_template/version_mode/delete_column 和 source pk_columns 被错误归为连接字段，导致多表 spec 丢失。T11.1 增补 internal/etl/server/field_scope.go、connection_scope_test.go，仅修这四个行为字段分类及兼容性，不改变持久化/认证成熟度。

允许文件：web/src/pages/pipelines/first-task-wizard.tsx、wizard-spec.ts、web/tests/wizard-spec.test.cjs、
web/src/i18n.ts、hack/multi_table_ui_e2e.py、testdata/multi-table/；相关 docs 与正常 resource/public 构建输出。

T11.1 第二个必要前置（真实 R2 数据验收失败）：多表 Describe 为空，auto_create 只从样例/COLUMN_TYPE 推断类型，14 个源 NULL 无法写入。增补 core.SchemaInfo 的可选逐表描述、可选 SourceTableSchemaConsumer、Runner 的描述传递，以及 mysql_snapshot_cdc/ClickHouse 对应实现；保留记录协议与 checkpoint/DLQ/版本算法不变。允许 core/core.go、core/schema.go、pipeline/pipeline.go/source_schema_test.go、source/mysql_schema.go/mysql_snapshot_cdc.go/mysql_table_schema_test.go、sink/clickhouse.go/clickhouse_source_schema_test.go，仅为这项源 schema 前置。

## T11.2：后端逐表预检

扩展现有 preflight 结构，逐表返回 source/target/真实 PK/snapshot coverage/schema/DDL/问题。
后端从多表 spec 的有效 mapping 和 source schema 推导；沿用真实 sink ValidateSourceSchema/DDL 契约。
验证所有选定表及有效目标重复；显式 no-PK/权限/schema 错误阻断，连接不可达沿原 warning，未知保持未知。
高级形状不支持则明确 scope，不从 UI 伪装已验证。

允许文件：internal/etl/server/preflight.go、preflight_multi_table.go、对应 *_test.go，
web/src/pages/pipelines/first-task-wizard.tsx、web/src/lib/types.ts、web/src/i18n.ts；fixture/e2e/docs。
只有证明 sink 的既有 schema 接口缺少本项必要数据时，才补最小接口并记录原因，不重构 writer。

T11.2 必要接口前置：ClickHouse 的现有 ValidateTargetContract 只验证 engine/版本/删除列，
未检查实际 ORDER BY 与本表业务键是否一致，也未验证 INSERT/auto-create 权限。
增加只读 ValidatePreflightTable(ctx, keys) 方法（结构化可选接口，不改 core/writer），
允许 sink/clickhouse.go、clickhouse_preflight.go 和对应测试；通过 system.tables 与
SHOW GRANTS（当前用户及 enabledRoles）只读检查，绝不执行 DDL/写入。
真实 R1 证明 ClickHouse 24.3 不支持 CHECK GRANT，失败记录保留；复杂列级/通配授权无法证明时保持 unknown。
逐表 source coverage 复用 source.ProbeSnapshotCoverage 的运行时解析，不重新发明 composite/override 规则。

## T11.3：逐表结果与上下文

复用 reconcile 的表列表、target mapping、当前状态和共同标量摘要；向详情提供已选表清单，
checkbox 过滤及每表结果，刷新/返回始终使用同一 pipeline UUID。
保留自由输入以兼容高级使用；明确核验范围/时间，不把内容 unknown 的行数匹配显示为已核验。

允许文件：web/src/pages/pipelines/pipeline-integrity.tsx、PipelineDetailPage.tsx、
web/src/lib/types.ts、integrity-report.ts、api.ts、i18n.ts、最近 web/tests；
internal/etl/server/reconcile.go 及必要 tests；fixture/e2e/docs。

T11.3 使用既有 GET /pipelines/{id}/reconcile 返回配置中的显式表清单（pipeline_id/table_scope/tables），
不在详情页复制另一份执行语义，也不为读取清单重复做连接预检。
ClickHouse目标解析复用T11.2与runtime一致的映射顺序；模糊路由返回unsupported，不读一个猜测目标。
全部取消选择时禁用Run，不把空checkbox列表转成API的“全部表”默认；报告必须精确覆盖所选表。
核验只读两端；故障夹具的FLOAT/目标内容修改均为owned数据并恢复，不增加产品写入控制。
等待状态用已有reset/start/restart操作准备一个已提交CDC边界、无新写入的owned运行；
只验证真实当前运行计数与“不等于内容已核验”的UI状态，不据此关闭T11.4的ack/crash/DLQ故障门禁。

## T11.4：恢复与认证

在现有表清单上选择 resync 对象，明确同管道停止/影响；复用现有 DLQ identity/replay/recovery。
混合表身份故障记录必须写回正确目标；不引入新的 incident/batch runtime 或按客户端分页伪造 backlog。
通过真实错误、dry-run/replay、单表 resync、重启/reset/crash 核对三表。
保存完整 app 的 multi-table 场景成为强制候选 case；保留原所有 cases/门禁及 actual executable binding。

允许文件：上面的 UI/Integrity；web/src/pages/DLQPage.tsx、components/recovery-records.tsx，
必要 internal/etl/server/resync.go、recovery_api.go、dlq_replay_identity.go 与近 tests；
hack/multi_table_ui_e2e.py、release_candidate.py、test_release_candidate.py、.github/workflows/_candidate.yml；
本轮 docs/evidence、CHANGELOG 双语、组件/API/配置/quickstart 文档；正常 resource/public。
若对应实际实现文件名字不同，先记录唯一映射，再修改；允许目录不表示可以广泛重构。

T11.4 实际API映射已核对：DLQ list/replay在server.go的handleDLQAction，dry-run在dlq_dry_run.go，
recovery_api.go提供恢复事件列表/状态；resync在resync.go调用setManagedCheckpoint的代际隔离。
只有真实多表验收暴露必要缺口时才改这些实现，不用单表回归替代混合身份/共享checkpoint证据。
T11.4 R1真实失败：全表补传后已start运行，但列表仍显示旧stopped，resync按钮短暂可用。
增补允许reconcile.go及近测试，在既有GET context返回runner实际pipeline_status，UI随列表status变化刷新；
不改变POST resync的存储/代际门禁，避免依赖陈旧列表宣称可重同步。

## 数据与回滚

MySQL snapshot 游标及 CDC file/pos、每表 PK metadata 为已有源事实；checkpoint 为共享 envelope。
Sink ack 或 durable DLQ 后提交；源序 ReplacingMergeTree 当前状态读取吸收 replay，不引入 wall clock version。
DLQ 取源表/PK/版本 identity；失败持久化阻断，重启沿既有 checkpoint，reset 需明确确认。
resync 停止且使用 generation fencing，仅指定表重新 snapshot，不删除其他目标或篡改未知 lineage。

不新增 secret 持久化通道/SQL migration。草稿以既有 scrub 存储，URL 无 secret/spec。
配置 rollback 用已保存 spec/version，metadata 备份保留原 key；写入成功的数据不承诺跨表撤销。
fixture 只用合成数据/私有生成凭据，清理仅针对本次 owned 容器/网络/卷。

## 检查与证据

每轮：相关 unit/必要 race、frontend tests/typecheck/lint/build、真实完整 app UI/API/data。
命令结果按 passed/failed/skipped/blocked 记录；本地 Go 用 GOTOOLCHAIN=go1.24.13。
最终：仓库 source/storage/race/frontend/resource、全部旧 cases＋multi-table、ready binding 与 Delivery。
保存 candidate/certification/probe/raw logs 和有效 root/path manifest；不增 allowlist、不移除 case。
外部环境 owner 是执行环境维护者，unblock 为 native MySQL8/CH24.3/app 三表首批＋对账 smoke。
