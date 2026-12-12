# FR-C1 tasks

| Round | 增量 | 状态 | 证据 |
| --- | --- | --- | --- |
| 1/5 | FR-C1.1：回执/互斥/同 ID 恢复与启动重试 | delivered | evidence/r1.md |
| 2/5 | FR-C1.2：首次运行里程碑/空表/待核验 | delivered | evidence/r2.md |
| 3/5 | FR-C1.3：核验摘要保存/恢复/失效 | delivered | evidence/r3.md |
| 4/5 | FR-C1.4：真实连接/前置修复/数据闭环 | delivered | evidence/r4.md |
| 5/5 | 仅本项 mandatory 证据收口 | active（5/5已交接，不领取第六轮） | evidence/acceptance.md |

## Round 1/5 领取（已关闭）

```text
Round: 1/5
Roadmap item: FR-C1.1 (唯一主项 FR-C1)
Profile/path: standalone；SQLite/MySQL/PostgreSQL metadata；MySQL snapshot+CDC→CH HTTP
Objective: 重复提交、响应丢失、刷新/重启后找回同 ID，start 可重试
Eligibility: 用户明确授权上一轮建议开发；没有其他 active 主任务；现有接口/SQL 夹具可扩展
Scope: plan.md R1 文件域
Non-goals: 运行里程碑/核验摘要、全局 name 唯一、新 connector、发布/merge
Acceptance: F1/F2，R1 相关 F6（三 backend migration/backup、race、真实 UI）
Evidence: evidence/r1.md；实际日志/命令/资产与数据记录
Result: active
Residual/follow-up: 交付后按顺序领取 FR-C1.2；不自动切换主项
```

## Round 2/5 领取（已关闭）

```text
Round: 2/5
Roadmap item: FR-C1.2（唯一主项 FR-C1）
Profile/path: standalone；mysql_snapshot_cdc -> ClickHouse HTTP；单/多表及空表
Objective: 同一任务显示当前运行的保存/启动/读侧/确认写入/待核验事实与下一步
Scope: plan R2：Runner/必要 source 观测接口、server detail/API、PipelineDetail/Integrity/i18n、对应测试/文档
Non-goals: 通用进度百分比、checkpoint 安全算法、泛化 state/timer、新 connector、发布
Acceptance: F3；按当前运行 scope 区分慢 sink/DLQ/权限/空表，不能用 reader phase/cumulative metrics 冒充交付
Evidence: evidence/r2.md；source/pipeline/server race；真实单/多表/空表/慢 sink/DLQ UI/data
Result: active
Residual/follow-up: FR-C1.3 核验摘要持久化；不提前把瞬时结果视为持久化证据
```

## Round 3/5 领取（已关闭）

```text
Round: 3/5
Roadmap item: FR-C1.3（唯一主项 FR-C1）
Profile/path: standalone；共享 SQLite/MySQL/PostgreSQL；MySQL→ClickHouse 当前核验
Objective: 最近有界无业务值摘要可刷新/重启恢复，身份/写入/配置/读错误后可解释失效
Eligibility: R2 acceptance 已通过；已有 reconcile 与三 backend backup 路径
Scope: plan R3；reconcile/API、storage summary/migration/backup、Integrity/API/types/i18n、tests/docs
Non-goals: 通用对账平台、业务样本持久化、逐记录额外 SQL、跨端事务快照、发布
Acceptance: F4；三 backend migration/backup/race；真实 UI refresh/restart/差异/unsupported/read error
Data semantics: 不改变 ACK/checkpoint/DLQ；最近每 pipeline 一条有界摘要，原子替换；旧格式备份可读；读/存失败显式显示
Rollback: 停止任务并备份 metadata；保留摘要及密钥，不删业务数据
Evidence: evidence/r3.md
Result: active
Residual/follow-up: R4 F5/F6；R5 只收口 mandatory 证据
```

## Round 4/5 领取（已关闭）

```text
Round: 4/5
Roadmap item: FR-C1.4（唯一主项 FR-C1）
Profile/path: standalone mysql_snapshot_cdc→ClickHouse HTTP/native；共享三 SQL metadata
Objective: 已有连接/前置修复/运行/核验与 crash/reset/DLQ/replay 完整回归
Scope: 现有 first_sync/multi_table UI/data harness、相关 Integrity 语义必要修复、API/runbook/evidence
Non-goals: 新 connector、maturity 升级、改 whitelist、删旧 case、发布/merge
Acceptance: F5、相关 F6；100/50/20/0、真实权限/旧schema、CRUD/crash/reset/DLQ/replay/native
Data semantics: 保留 at-least-once，ACK→checkpoint；测试仅 owned隔离服务，不伪造 health
Rollback: 原 metadata/sink数据与密钥保留；UI回到显式手动操作
Evidence: evidence/r4.md
Result: active
Residual/follow-up: R5 收口 mandatory source/exact-candidate/Delivery；当前两真实engine gate缺独立Docker，full release证据不由局部UI替代
```

## Round 5/5 领取

```text
Round: 5/5
Roadmap item: FR-C1 acceptance closeout（唯一主项FR-C1）
Profile/path: standalone主路径、三metadata backend；既有source/exact-candidate/Delivery gates
Objective: 收口最终源码/候选/安全/验收矩阵，准确保留不可验证项
Scope: 当前实现的必要验收与docs/evidence；不领取第六增量
Non-goals: 发布/merge、connector成熟度升级、新backlog、弱化case/whitelist
Acceptance: F1–F6矩阵；最终diff/provenance；native/HTTP tagged原契约；full gates不以局部通过代替
Evidence: evidence/acceptance.md、gate-preflight.json、scoped artifact/UI/race、tagged记录
Result: active
Residual: 独立Docker engine不存在（docker是Podman symlink），当前full candidate certificate/Delivery aggregate未验证；需真实CI环境及现有全部gate成功
```

Round5 closeout：见 [最终矩阵](evidence/acceptance.md)。FR-C1整体 active/PARTIAL；四开发增量 delivered。默认窗口已达5/5，后续需显式继续。

## 用户继续后的新窗口：2026-12-10

上一窗口Round5/5交接保留。用户明确回复“继续”，按AGENTS.md开启新的五轮窗口；唯一主项仍FR-C1，继续F6，不改变其他backlog优先级。

| 新窗口Round | 有界增量 | 状态 | 证据 |
| --- | --- | --- | --- |
| 1/5 | F6 独立Docker/Podman环境与真实容器探针 | delivered | evidence/c2-r1.md |
| 2/5 | 完整干净源码上的正式GoReleaser候选/10archives/镜像 | delivered | evidence/c2-r2.md |
| 3/5 | 原25case、7tagged paths、完整UI/严格evidence/readiness | delivered | evidence/c2-r3.md |
| 4/5 | 原source gate、三backend secret/backup、真实双engine baseline | delivered | evidence/c2-r4.md |
| 5/5 | 只收口FR-C1完整matrix/Delivery与safe closeout | delivered | evidence/c2-acceptance.md |

```text
Round: 1/5（用户继续后窗口c2）
Roadmap item: FR-C1/F6 环境增量
Profile/path: standalone、原full source/exact-candidate gate环境
Objective: 配置独立Docker engine与已有Podman，真实image/health/网络探针可运行
Eligibility: 用户明确继续；上窗口F1–F5/scoped F6已通过，唯一缺口full gates
Scope: .test/fr-c1-20261210、VM /run与/tmp下task-owned工具/daemon/mount；本iteration docs/ROADMAP
Non-goals: 用户现有images/volumes、全球清理/重启VM、产品代码改造、发布/merge、改gate或whitelist
Acceptance: 1) 真实Docker info/version；2) 真实container health/HTTP；3) 既有Podman engine仍独立可达；4) 工具/空间/资源归属可复核
Data semantics: 不接触业务数据或checkpoint/DLQ；新loop disk与daemon data-root隔离；只用测试凭据
Rollback: 停止task daemon/tunnel，umount并detach owned loop；保留离线证据；不删用户image/volume
Evidence: evidence/c2-r1.md、工具hash与engine/probe日志
Result: active
Residual/follow-up: 正式候选与原完整case/gate，仅完成环境不能标主项delivered
```

```text
Round: 2/5（窗口c2）
Roadmap item: FR-C1/F6 正式候选
Profile/path: standalone，原release_candidate build --snapshot --arch arm64
Objective: 完整干净源码生成一次正式candidate、10archives、实际image并验证字节身份
Eligibility: 独立Docker/Podman真实health/API已通过c2-r1
Scope: ignored isolated checkout/artifacts/tools；本iteration evidence；不修改产品代码/gate
Non-goals: 发布/merge、局部image冒充正式certificate、改GoReleaser配置/whitelist
Acceptance: 原build成功；10archive/平台/variants完整；candidate.json可解析，load验证actual binary/source/hash
Data semantics: 不接触checkpoint/DLQ；构建不publish，证书与代码绑定
Rollback: 保留失败attempt，不覆盖已生成bytes；只清理owned build resources
Evidence: c2-r2.md、原build logs与candidate.json
Result: active
Residual: 25mandatory cases、strict evidence/readiness、source/Delivery待后续round
```

```text
Round: 3/5（窗口c2）
Roadmap item: FR-C1/F6 精确候选认证
Profile/path: 原25 mandatory case matrix；原7tagged路径；default standalone candidate
Objective: 原case/whitelist全部通过并生成完整strict/readiness/certification
Eligibility: 原build/load/10archives身份验证通过c2-r2
Scope: 原release_candidate run/emit/collect/verify及其调用的test/e2e/UI；ignored results；本iteration evidence
Non-goals: 替代binary/image、删case/改whitelist、合成health/响应、发布/merge
Acceptance: 25/25 actual cases；7tagged真实绑定；strict connector/readiness；collect/verify无skip失败
Data semantics: 仅隔离测试服务/fixture；测试ACK→checkpoint/DLQ安全不改算法
Rollback: 失败attempt保留；重试复制同一candidate bytes，不重新构建已认证资产
Evidence: c2-r3.md、原candidate/results、strict/certification
Result: active
Residual: source gate/真实双engine baseline及最终Delivery矩阵在后续round
```


```text
Round: 4/5（窗口 c2）
Roadmap item: FR-C1/F6 source gate
Profile/path: standalone；SQLite/MySQL/PostgreSQL metadata；原 Docker/Podman 资源门禁
Objective: 原十个源码 gate job 的全部命令、真实三后端秘密/备份和双引擎资源验证通过
Eligibility: Round3 原25case、7tagged、strict/readiness/collect/verify/bundle全部通过
Scope: 原 _gate.yml 命令；ignored source-gate-tree / bench-tree / fixtures / results；本项 docs/evidence
Non-goals: 产品代码扩展、gate/whitelist/预算修改、maturity升级、发布/merge、其他 roadmap item
Acceptance: 1) lint/race/frontend/profile/runtime；2) 三backend actual secret artifacts + 100037条各history完整备份/RSS；3) 真实MySQL/CH integration与full tagged strict；4) clean-source baseline原预算、双engine相同image、受控低预算拒绝；5) 原源码聚合全部success
Data semantics: 只操作隔离fixture数据；保留at-least-once和ACK→checkpoint/DLQ；不更改运行算法
Rollback: 停止owned测试服务；保留原失败/成功日志和候选bytes；不清理用户data/images
Evidence: evidence/c2-r4.md、c2-source-*.log、原baseline/probes/budget结果
Result: active
Residual/follow-up: Round5只收口FR-C1最终matrix/Delivery/provenance与safe cleanup；无第六轮
```


```text
Round: 5/5（窗口 c2）
Roadmap item: FR-C1 final acceptance closeout
Profile/path: standalone；三SQL metadata；原source/candidate/Delivery的本地完整执行
Objective: F1–F6矩阵、真实源码/资产/证据一致、原Delivery与安全资源回收全部闭合
Eligibility: Round4原source10job/空allowlist、资源完整实测/双engine/低预算拒绝通过；Round3候选25case已认证
Scope: 本项现有diff/证据/文档；ignored任务资源的安全回收；原aggregate/verify命令
Non-goals: 新实现或roadmap item、第六round、发布/merge、GitHub运行或外部用户研究的虚假声明
Acceptance: 1) F1–F6完整矩阵；2) 原Delivery成功；3) main runtime/source/资产hash一致与diff check；4) 每文件目的、secret/debug/maturity审查；5) owned资源回收与准确handoff
Data semantics: 不改变业务数据、ACK/checkpoint/DLQ或部署；只回收owned测试服务，保留offline候选/日志/失败证据
Rollback: 离线资产/loop磁盘保留，可恢复task环境；不重置用户工作区或删除用户images/volumes
Evidence: evidence/c2-acceptance.md / final checks / 原Delivery / cleanup
Result: active
Residual/follow-up: 无第六轮；GitHub PR/main/tag与发布不在本开发请求范围，UI-E外部研究仍独立blocked_external
```


Round5 final diff audit发现 mandatory F6缺口：Restore允许format5，但ReadJSON遗漏5，CLI旧v5备份不可读。当前轮内有界必要修正，仍唯一主项FR-C1，不领取新increment或第六round。
Scope: storage/backup/backup.go / backup_test.go；回归测试验证v5文件解码+恢复后同receipt/task ID与时间/摘要保真。
Non-goals: 其他backup算法、写入/ACK/checkpoint改变、gate/whitelist修改、发布/merge。
Evidence: c2-legacy-v5-red.log（真实unsupported format5）；c2-legacy-v5-green.log；新最终源码的完整candidate/source/Delivery须重新绑定验证。
原f105597的25case/source/Delivery证书保留为旧源码证据，不能作为修正后最终交付证书。Round5仍active，默认上限仍5/5。

## 当前关闭记录：2026-12-10（窗口 c2）

以上领取记录中的`active`及旧窗口PARTIAL均为当时状态。最终v5解码修正后的源码`37b3254`重新执行完整原门禁，FR-C1整体现为`delivered`；旧f105597证书不作为最终证书。

```text
Round: 5/5（窗口 c2，closed）
Roadmap item: FR-C1 final acceptance closeout
Profile/path: standalone MySQL snapshot+CDC→ClickHouse HTTP/native；SQLite/MySQL/PostgreSQL metadata
Objective: 首次提交/运行/最近核验可恢复，F1–F6及精确源码门禁闭合
Scope: 本项实现/fixtures/docs/evidence；旧v5解码必要修正；owned测试资源收口
Non-goals: 第六round、其他roadmap item、connector成熟度升级、改gate/whitelist/预算、发布/merge
Acceptance: F1–F6矩阵；25原case与10源码job；三backend；双engine资源与负向预算；原Delivery；最终diff/provenance/cleanup
Evidence: evidence/c2-acceptance.md、c2-fixed-*、c2-final-checks.log/json、c2-change-inventory.json、c2-safe-cleanup.json
Result: delivered（本地工程验收；DELIVERABLE）
Residual/follow-up: 本开发请求无必需工程残留；GitHub PR/main/tag CI及发布未执行，UI-E研究仍缺3–5名外部用户；不自动领取下一项
```
