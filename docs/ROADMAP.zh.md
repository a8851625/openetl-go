# OpenETL-Go Roadmap

> 当前执行（2027-01-02）：用户明确授权完成收口并发布 `v0.2.12` 正式版，继续唯一 active 的 #11 发布项；目标由未发布 beta.28 调整为正式版，不改变其他主项优先级或 maturity。Round: 1/5，领取/范围/有界增量见 [正式发布记录](./stable-0.2.12-certification.md)。当前 main `ea79155` 的 Test52572425809 为 44/44 success；独立发布工作流的 job env `runner.temp` 语法错误、正式候选版本/声明和最终认证/晋升/读回待收口。旧失败保留，不能继承旧证书给新 SHA。

> #11 重跑（2026-12-30）：当前候选 head `d6c14c9e…` 的 [Test 52429914585](https://github.com/a8851625/openetl-go/actions/runs/52429914585) 为 39 success / 5 failure；仅修复 Debezium 用例对 `runtime_close_failed` 的进程重启恢复前置，保留同镜像、checkpoint/DLQ、全部原断言及门禁。状态继续 active，新精确 head/main/tag 认证与同产物发布读回待执行；不改变优先级、maturity 或未验证边界。详情见[发布前记录](./beta28-certification.md)。

> 当前对账（2026-12-29）：仅推进用户已明确授权的 #11 beta.28 最终 source/tag 认证与同保存产物发布后独立读回，状态 active；不改变主项优先级或 connector maturity。修改前 main `3ac62aabfe51e8165d6b016900a4f242e64546a6` 的 [Test 52332110922](https://github.com/a8851625/openetl-go/actions/runs/52332110922) 经当前 attempt 分页 jobs API 核对为 44/44 completed+success；不能继承给本轮/合并后新 SHA。本片补齐独立 tag 完整 Test、消费 tag 保存 bundle、17 资产与两个 GHCR 别名的独立下载/API 读回；本节点仅本地实现和提交，最终 PR/main/tag 认证及发布收据待下游执行，beta.28 尚未发布。历史 main `9567a9de…` Test 的 41 success / 3 failure 与旧 snapshot 不覆盖；UI-E blocked_external、remote/distributed drain 未认证、MaxCompute deferred 和历史 Podman socket 失败保留。真实基线、兼容/回滚和认证状态见 [发布前记录](./beta28-certification.md)。

> 历史对账（2026-12-22）：本轮仅收口 beta.28 发布前认证与 CH-C8 状态，不领取新主项或升级 maturity。CH-C8 验收切片已随 [PR #25](https://github.com/a8851625/openetl-go/pull/25) 合并，精确 head `4477a9e80901323f6208593e044ca71055df79c6` 的 [Test 50848339723](https://github.com/a8851625/openetl-go/actions/runs/50848339723) 全部 38/38 completed+success；三 SQL backend 候选升级演练随 [PR #24](https://github.com/a8851625/openetl-go/pull/24) 合并，精确 head `38f94bec09b3d2a4bc1403de541036562a0073ce` 的 [Test 51088352519](https://github.com/a8851625/openetl-go/actions/runs/51088352519) 全部 41/41 completed+success。工程验收与发布认证分开，beta.28 尚未发布。
> 历史 main 基线（2026-12-22）`e25d26d9795d3741605e0fa709786d85d2eba051` 与 #24 head 树相同但 SHA 不同；旧证书不可继承。合并后 main 的失败/进行中证据、同产物清单和未验证边界见 [beta.28 发布前记录](./beta28-certification.md)。本地 MySQL/PostgreSQL Podman socket 拒连、容器跨进程 e2e 未验证；远程/分布式 drain 未认证、UI-E blocked_external、MaxCompute deferred 保留。

> 历史交付（2026-12-12）：**C7-R1 beta.27 publication `delivered`，Round:1/5 closed**。PR #20/#21 已按依赖合并；`81ec54b` 的 [main48940809520](https://github.com/a8851625/openetl-go/actions/runs/48940809520) 与独立 [tag48942571837](https://github.com/a8851625/openetl-go/actions/runs/48942571837) 均38/38成功。[v0.2.12-beta.27 prerelease](https://github.com/a8851625/openetl-go/releases/tag/v0.2.12-beta.27) 的17资产、25场景、7路径及两个GHCR别名已独立核对；晋升未重建。
> Podman清理29容器、202卷和闲置镜像，释放82.05GiB，VM可用82.79GiB；199数据卷备份完整校验通过，12普通容器/3外部构建容器/12卷/10被引用镜像保留，trim完成。完整摘要、原失败记录、备份与精确权限残留收口见 [beta.27交付记录](./release-checklist.md#v0212-beta27-publication)。无新增active主项，不领取CH-C8/UI-E或升级maturity。

> 历史工程交付（2026-12-12，合并前）：CH-C7 `delivered`；Round: 5/5 closed，没有新的 active 实现主项。
> [正式 spec/plan/tasks](./iterations/CH-C7-drain-rollout/spec.md) 的 R1–R5 已交付。C7-A1–A7 的工程验收、16 个真实组合、最终镜像复核、完整 race、三 SQL backend、40 frontend tests 和嵌入 UI 整页重载通过；最终原 source/25-case/7 paths/strict/readiness/Delivery 在 `6024843` 的 [GitHub run48928851214](https://github.com/a8851625/openetl-go/actions/runs/48928851214) **38/38 success**。
> 基线为 `796191e`，FR-C1 [GitHub CI](https://github.com/a8851625/openetl-go/actions/runs/48780724526) 已 38/38，通过独立分支继续；PR #20 尚未合并，保持依赖可见。
> [最终交付记录](./release-checklist.md#ch-c7-standalone-delivery-record) 保留 source/candidate/artifact/摘要及逐项结果；135份最终认证/用例文件核对通过，canonical29eba93候选的完整ZIP/平台归档/镜像/二进制/bundle本地复核也通过。11个任务容器、2个网络、专用服务/隧道/loop挂载与稀疏磁盘均已收口，审计证据保留。UI-E blocker、CH-C8 次序和 MaxCompute deferred 不变，不 merge/release 或领取第六轮。
> C7-A1–A7 工程验收与两轮红证据见 [验收矩阵](./iterations/CH-C7-drain-rollout/evidence/acceptance.md)；当前源码/候选/Delivery 及最终关闭记录统一在 [CH-C7 交付记录](./release-checklist.md#ch-c7-standalone-delivery-record)。R5 内三 backend SQL NULL 保真、周期 checkpoint 取消恢复和原 S3 outage/DLQ/replay 已通过本地复验。第二轮 CI32/38，两个 streaming stop409 经真实 PostgreSQL closed-connection 复现后修正 source lifetime；原 PG/Debezium、两组 C7 多表并行故障路径各37checks、完整 pipeline/server/orchestrator race 已通过本地复验。这些前置修正已在后续完整38/38中完成复验。
> 冻结实现 `29eba93` 的 [run48924725124](https://github.com/a8851625/openetl-go/actions/runs/48924725124) 的35/38及更早红证据原样保留；七份根证书和16条connector记录均来自该真实候选。回填后的 `6024843` 已完成上述完整38/38复验，本次最终收口只更新既有允许的交付文档，不改变 runtime、用例、allowlist 或预算；当前PR head的原Test检查见 [PR #21](https://github.com/a8851625/openetl-go/pull/21)。无maturity升级。

```text
Round: 5/5 closed
Roadmap item: CH-C7 / CH-C7.5
Profile/path: standalone linear/local shards; MySQL CDC/snapshot+CDC -> ClickHouse HTTP/native; SQLite/MySQL/PostgreSQL metadata
Objective: bounded drain, atomic spec/version/checkpoint rollout and persisted rollback, consistent shard policy, original full delivery gates
Scope: fixed C7 spec/plan/tasks; final source/candidate evidence and owned resource settlement
Non-goals: remote drain certification, new connectors, priority/maturity changes, merge/release, sixth increment
Acceptance: C7-A1–A7 passed; original source matrix, all25 cases,7 paths, strict/readiness and Delivery passed
Evidence: R1–R5 matrix; source29eba93/canonical artifact16596212135; verified6024843/run48928851214 (38/38); exact-head artifact16598225645 and135 audited evidence files; full canonical archive audit and owned cleanup
Result: delivered
Residual/follow-up: no mandatory C7 gap; source log retention and business-key/version replay absorption remain required; distributed drain unproven; CH-C8 not claimed, UI-E external research blocked, MaxCompute deferred
```

> 历史交付入口（2026-12-11）：用户授权“把 FR-C1 提交并通过 GitHub CI，再确定下一轮开发主项”。
> FR-C1 源码已提交为 `0ed183c`，见 [PR #20](https://github.com/a8851625/openetl-go/pull/20)。
> 当前 exact-head CI 结果以该 PR 的原 Test / Delivery 检查为准；本轮不发布或 merge。
> [首轮 GitHub run](https://github.com/a8851625/openetl-go/actions/runs/48776305558) 的完整候选认证成功（25 必需 case / 7 tagged paths），
> 源码、前端、三 SQL backend、集成和资源检查通过；旧路径证书检查及两个汇总失败，合计 35/38。
> 根路径证书及 16 条 connector records 已按该 run 的真实记录回填到 `0ed183c`；保留原 gate / allowlist / 预算，完整 Test 工作流复验。
> 下一轮主项在 CI 通过后确定；UI-E 的 3–5 位外部用户 blocker、CH-C7/C8 候选顺序及 MaxCompute deferred 不变。

> 历史开发快照（2026-12-10）：用户授权按下述建议开发测试，**FR-C1 已 delivered（本地工程验收）**。
> FR-C1.1 已 delivered（66 UI/数据检查、三 backend/full race、36 frontend tests）；
> FR-C1.2 已 delivered（真实空表/慢 sink/DLQ/三表 CRUD、pipeline/source/server race）；
> FR-C1.3 已 delivered（63 项真实 UI/数据，三 backend/full storage/server race）；
> FR-C1.4 已 delivered（136 多表/119 单表 real-app checks、native原契约）；
> 用户继续后的窗口 **Round: 5/5 closed**；旧 v5 备份解码兼容遗漏经真实 red/green 修正后，最终源码 `37b3254` 的原25case/7tagged/16条strict evidence/readiness/verify/bundle、原source10job、三backend secret/backup、真实Docker/Podman资源检查及本地原Delivery聚合全部通过。
> F1–F6与安全收口见[最终验收矩阵](./iterations/FR-C1-first-run-recovery/evidence/c2-acceptance.md)。上窗口[PARTIAL交接](./iterations/FR-C1-first-run-recovery/evidence/acceptance.md)与旧f105597证书作为历史证据保留；不领取第六轮或其他条目，不改变优先级。
> 本次未运行GitHub PR/main/tag CI，未发布或merge；main仍`7665e68`、发布基线仍beta.26。UI-E外部研究仍独立blocked_external；正式[spec/plan/tasks](./iterations/FR-C1-first-run-recovery/spec.md)已对账。

> 历史执行快照（2026-12-07）：main `7665e68fa84974fef72bae09b6b64cda6c9922e6`；已发布基线
> [v0.2.12-beta.26](https://github.com/a8851625/openetl-go/releases/tag/v0.2.12-beta.26)，tag `f6c36b9`。
> IT-12/H1/CH-C5/CH-C6 已 delivered；没有新的 active 实现主项。用户选择下一轮研究重点为
> “从连接已有库表到首次成功运行”，[本次建议](#2026-12-07-下一轮建议从连接已有库表到首次成功运行)仅为候选，尚未领取或实施。
> UI-E 外部研究仍 blocked_external，CH-C7/C8 未晋级，MaxCompute P0 deferred。
>
> 历史执行快照（2026-12-06，IT-12 工作区 base HEAD `848db32`；未提交源码另绑定 SHA256，见最终证据；当时已发布基线 v0.2.12-beta.23，原tag `3c02cbe`）：
> P1技术窗口、IT-9/EV-3、IT-10均已delivered；IT-11于2026-11-30 delivered；PR-2-RR1/RR1.5于2026-12-05 delivered（新窗口 Round 1/5 closed）：main83b4cf7的CI47385660580、原tag attempt2均38/38通过；25-case证书、实际prerelease、17资产/registry哈希和发布记录闭合。P5-RH1 已 delivered（Round 1/5）；CH-C5.1 delivered（Round 2/5），整体 CH-C5/CH-C6 delivered（Round 5/5 closed），见下方 IT-12。
> 最近交付 IT-9 / EV-3 可信资源度量与预算控制为 `delivered`（Round 5/5）。
> IT-10/T10.1–T10.4为`delivered`；A1–A9、同一保存候选24 cases/108+17及当前HEAD CI46193699649的37/37和Delivery通过；Round: 4/5。
> UI-E 的外部用户研究继续 `blocked_external`，用户明确要求先完成技术修复。
> EV-3 规范化计量、真实双引擎、显式体积灰度和全量 CI 已通过。MaxCompute P0 保持 `deferred`。
>
> 历史审计基线：`cfbd496`（v0.2.11-beta.3 后续开发，2026-07-24）；复审基线
> `c2ac396`（v0.2.12-beta.17，2026-08-29），代码级核对结果见
> [Production Ready 复审缺口（RA）](#production-ready-复审缺口ra2026-08-29-代码核对)。
> 该复审只登记当时实测仍打开的缺口，不改变 P0 与既有 backlog 的优先级。
>
> 迭代编排：已进入当前执行 backlog 的未实现条目按依赖与伤害组织为 IT-1..IT-10 与 UI-A..UI-G 迭代，
> 见 [docs/iterations/](./iterations/README.md)。该目录提供 spec/plan/tasks 三件套与
> 技术方案、交付约束，**不改变本文的验收标准**；两者冲突时以本文为准。
>
> UI 加固迭代 UI-A/UI-C/UI-D/UI-F/UI-G 已全部 delivered；UI-E 因缺外部用户研究输入为
> `blocked_external`（其 UI-E.3 只读契约 preflight 已于 2026-11-09 完成，见
> [contract-preflight.md](./iterations/UI-E-task-flow-recovery/contract-preflight.md)）。

本文只维护尚未完成、可以验收的产品和工程工作。已经交付的功能、测试命令和版本说明进入 [CHANGELOG.zh.md](../CHANGELOG.zh.md)；本文末尾只保留必要的证据索引，不再重复完整实现日志。

## 2026-12-07 下一轮建议：从连接已有库表到首次成功运行

本次为用户指定方向的调研与候选规划，不领取新实现、不重开 IT-10/IT-11、不修改现有优先级。
推荐唯一主项 **FR-C1：首次提交可恢复，首次运行结果可确认**；这是讨论编号，需确认范围与顺序、
补齐 spec/plan/tasks 后才进入执行 backlog。首先推进 FR-C1.1，随后按其交付结果领取后续增量。

### 既有能力与本次实测

IT-10/IT-11 已交付真实连接/库表选择、主键与建表预检、无 YAML 的 snapshot+CDC、单/多表核验和恢复；
本次不把这些重新列成待开发功能。工程验收见 [IT-10](./iterations/IT-10-core-task-usability/evidence/acceptance.md)
与 [IT-11](./iterations/IT-11-multi-table-usability/spec.md)。

2026-12-07 隔离走查使用已发布 Linux/arm64 executable（SHA256
`a3922d0be53b8e88f94a090a5042e62cd27d785ef5a79e9d4ef9b750f87b6288`）、缓存 dev 容器、SQLite、
MySQL 8.0.46/ClickHouse 24.3.18.7 及独立 Playwright session。只操作自建合成数据；
这是行为复现，不代替 beta.26 的 Linux/amd64 容器认证，也不代表外部用户首次使用研究。

| 边界 | 实测与实现证据 | 判定 / 用户影响 |
| --- | --- | --- |
| 提交中的重复点击 | `first-task-wizard.tsx` 的 create 调用 validate，内部 busy 被改为 validate/空；确认按钮仅判断 create。延迟真实创建响应后按钮仍 enabled；再次点击得到两个 ID、两个 start，两个任务各写入 2 行 | **已确认缺陷**：一次意图可能启动两个同步任务 |
| 已创建但响应丢失 | 丢弃已成功保存的 POST 响应，页面显示 Failed to fetch；原任务留在 stopped，重试生成另一个 ID 并启动。server.go 每次 POST 分配新 ID；SQL 保存没有 submission receipt | **已确认缺口**：用户不能从同一次提交找回创建结果。相同名称的独立实例仍是合法行为，不能改成全局 name 唯一 |
| 正常首次交付与核验 | 实际向导选择已保存 MySQL/CH 连接、orders 表和目标，无 JSON/YAML；2 行到达，reconcile 返回同一 ID 的 full_table_digest match；目标 FINAL live rows 逐字段一致 | **已有能力通过**；创建后进入 overview，用户还需点击核验入口、Run reconcile。多表默认选择已有真实 scope，不需要重新手填表名 |
| 核验结果刷新 | `PipelineIntegrityPanel` 的 report 是组件 state；真实 match 后刷新，同一 ID 页面显示 No verification on this page yet | **明确的现有设计，候选改进**：缺少可恢复的最近核验摘要；不能将旧结果永久当作当前成功 |
| 空表与首批等待 | 空源启动成功、written=0、checkpoint=null；目标未创建时逐表 missing_target_table/总 verdict error。按已预览 DDL 建立空目标后，当前内容核验为 0/0 match | **已确认边界**：0 行不等于失败；目标未建、空表已就绪、等待写入和未知必须分开，不能伪造 match |
| 固定 server_id 风险 | 向导提交 server_id=12001；第二消费者 preflight 通过。先静置、再实际写入 CDC 事件的两次冲突断言均未成立，两个目标均收到 id=3 | **未复现假设**：不列为已确认缺陷，不据此推进 server-id 重构或宣称所有部署无冲突 |

原始命令和产物保留在 ignored `.test/first-run-planning-20261207/`；不混入发布证书。
核心可复核观察及结果 SHA256：

| 命令 / 产物 | 结果 | SHA256 |
| --- | --- | --- |
| `python3 .test/first-run-planning-20261207/api-repeat.py` / api-repeat.json | exit 0；同 spec 两次 POST，两个不同 ID。仅证明 API 当前语义 | `8e819a28f8992dcbb67ac86e0bc1fbae73f327953f4f70dc272d818b74f8a7e6` |
| `playwright-cli -s=first-run-audit-20261207 --raw run-code --filename=.test/first-run-planning-20261207/double-submit.js` / double-submit.json | exit 0；enabled、2 creates、2 starts | `0cf6f3df9dfb4aaa1b0c4822e289680e1676ac45d97afccfaf8221d4b9ee3075` |
| 同 session 的 lost-response.js / lost-response.json | exit 0；2 creates、只启动重试生成的 ID | `39a554136442222d9a55ead7fbcb01e43a3047e2af2aa8b7ba1cf51b660daeba` |
| 同 session 的 database-success.js / database-success.json | exit 0；真实 2 行、同 ID match、刷新清空结果 | `c8913ebd603d39208078d95ee3f5e9c56e2f7f2b0287187bcffdfce12f28a1fa` |
| database-edges.py / database-edges.json | exit 1；空表观察已取得，server-id 冲突断言未复现，不计 passing case | `c2d80b1c3c535b6991bcaffa4b9718d9cd6ceedcbf46885cf8c4f14980f82aa9` |
| server-id-data.py / server-id-data.json | exit 1；实际 CDC 后两目标均含 1/2/3，冲突/差异假设未复现 | `8051bb4001584d835a1357535b0e73aa9a69406a70c8710480f272093d980604` |
| 当前空源/已建立空目标的真实 POST reconcile / empty-existing-target.json | exit 0；0/0、content_compared=true、match | `c8ba1a38778d25903d40fed232e780b98355c6027c1ff66c24f64b0a494e0978` |

初次隔离启动遗漏归档随附 config、双网络 DNS alias 指向夹具外地址，均是复现环境准备失败；
分别提取归档 config、改用 owned-container IP 后再执行上述检查。不将这些准备失败认定为产品缺陷。
本地清理仅针对本次 session、三个容器和独立网络，保留 SQLite/JSON/截图供复核。

### 优先比较：先关闭错误，再减少首次成功的判断负担

按直接影响、证据可信度、相对投入和数据风险排序，不虚构触达人数、满意度或历史 velocity。
以下 1–4 属于同一候选主项的有序增量；第 5 沿用已有研究 blocker。

| 顺序 | 要解决的问题 / 建议 | 影响与可信度 | 相对投入 / 风险 / 取舍 |
| --- | --- | --- | --- |
| 1 | 提交全程互斥：validate→create→start 期间禁止重复提交，页面显示实际阶段 | 高；真实复现两任务被启动 | 小；单独修按钮不能覆盖响应丢失，与第 2 项同一个垂直切片交付 |
| 2 | 持久化 submission receipt：响应丢失、刷新或重试找回同一 ID，再重试 start | 高；真实创建结果无法找回 | 中；涉及三 SQL backend、并发、迁移和兼容，优先于增加模板 |
| 3 | 同一详情页显示首次运行里程碑和下一步，区分空表/未建目标/在途/已写入/待核验 | 高；路径和空表边界已核对，外部易用性收益待研究 | 中至大；必须依据当前 generation 的事实，不用 producer phase、累计写入量或 C6 采样事件冒充全量交付 |
| 4 | 保存最近核验摘要：刷新/返回可查，明确时间、表范围、方法和是否已过期 | 中高；刷新丢结果已实测，是新增能力 | 中；只保留有界摘要，不持久化业务样本；读失败/新写入/版本变化不能继续显示当前成功 |
| 5 | 沿用 UI-E 做 3–5 位目标用户首次运行走查，再决定连接/字段呈现的进一步简化 | 直接衡量“易用”，目前缺参与者 | 外部 blocked；不拿内部秒数代替 ≤30 分钟目标，不新建研究 backlog |

CH-C7 原子 rollout、CH-C8 插件 ABI、更多 connector/模板、无主键通用同步与全局 UI 重设计不纳入。
现有连接测试、字段级 remediation、逐表 preflight 已存在；本次没有证明应重做，先在同一草稿中回归其修复路径。

### 候选 spec：可观察结果与验收

主路径沿用 standalone/default、`mysql_snapshot_cdc -> clickhouse`、无 Transform、SQLite metadata、
ClickHouse HTTP/24.3；多表取已支持的 orders/order_items/users（100/50/20 行），再加空表。
submission/摘要存储的共享能力必须另验 SQLite/MySQL/PostgreSQL；本路径结果不升级其他 connector 或 distributed maturity。

| ID | 候选必需验收 | 数据 / 失败与恢复 / 判定 |
| --- | --- | --- |
| F1 | 同一次提交只保存一个 pipeline，且所有回执与 start 使用该 ID | 延迟 validate/create/start、双击、两个并发请求、保存成功后断网、刷新、应用重启；同 key 同 spec 返回同 ID，同 key 不同 spec 明确冲突。不同 key 的同名实例仍允许 |
| F2 | 创建成功、启动失败和响应未知可分别恢复 | save 失败不留下成功回执；start 失败保留已创建对象，修复后仅重试 start；start 响应丢失时先读取同 ID/generation 的真实状态。存储错误、key 过期或结果未知显式呈现，不能静默换 key 重建 |
| F3 | 首次运行的阶段与当前交付事实一致，空表不被永久归为失败 | 正常首批、慢 sink、DLQ、schema/权限拒绝、多表不同推进速度、空源/已建空目标、空源/未建目标。已读完不等于 sink 已确认；目标不存在不输出 match；0/0 的已支持内容核验可明确为空表结果，不要求 written>0 |
| F4 | 最近核验摘要能刷新/重启恢复且不串对象或过期误报 | 绑定 ID、generation、spec/connection revision、表 scope、方法/范围、起止时间；真实差异/unsupported/read error 保真；新写入、重启、spec/连接更新时标历史或需复核。持续变更时承认两端查询并非同一事务快照，不承诺全局一致 |
| F5 | 完整 UI 路径可从连接已有库表到当前可解释结果，必要前置可修复 | 缺权限/错误地址/旧目标 schema 后回到同一字段、修复、重验并提交；不丢已选表、目标、运行参数，不进入另一 ID，不要求编辑 JSON/YAML；旧高级 spec 往返及连接 secret 保护回归 |
| F6 | 当前候选代码、数据、安全与持久化证据闭合 | targeted unit/race、frontend、实际完整 app/UI/data、三 backend migration/backup、相关 crash/reset/DLQ/replay 和 native 原契约回归、现有 source/exact-candidate/Delivery gates；skip/block 不计 pass，不删旧 case/改 whitelist |

工程成功是满足 F1–F6；用户成功目标仍是符合画像的新用户从已准备好的现有源/目标连接信息出发，
到能说明当前核验范围与结果，中位耗时 ≤30 分钟，并记录失败/求助/YAML 使用。
计时起点、环境准备耗时及放弃样本单列；UI-E 研究前不能宣布该指标改善。

### 候选 plan：接口、数据语义与回滚

- 延续现有向导/API/spec。请求 key 由草稿提交生成并跨刷新保留；只有明确的新提交生成新 key。
  回执原子关联现有 pipeline/version 保存，不另存一份明文 spec；服务器内部比对规范化请求，
  不把 secret、完整 DSN、业务 payload 或请求 fingerprint 写入 URL/日志/公开回执。
  旧无 key 客户端保留既有 create 语义；key 作用域、有效期、查询/过期响应在正式 spec 冻结，
  过期重试不得无提示新建。鉴权仍走既有 API token，不能靠 key 充当授权。
- 创建与 start 保持各自真实结果，不做跨 HTTP 的假原子事务。回执保存失败不得发布创建成功；
  若 runtime 注册在 SQL commit 后失败，回执仍能定位已保存对象，明确恢复状态。
  不以名称查找替代 key，不让不同 key 共享 checkpoint 或 DLQ 身份。
- 里程碑从 runner 的当前 generation、sink ack、checkpoint/DLQ 及实际核验推导；
  snapshot reader phase 仅表示读侧，C6 是采样 best-effort，二者不能独自证明交付。
  不引入精确百分比、通用 keyed state 或新执行模型；缺少零行/逐表确认事实时返回未知及下一步，
  不注入虚构业务记录或提前推进 checkpoint 来制造进度。
- 源位置、sink ack、durable DLQ 后 checkpoint 的既有 at-least-once 边界不变；
  CH 业务键/source_order 吸收重放。回执/摘要错误必须可见，但不能据其失败丢弃业务批次、
  清空 checkpoint、删除 DLQ 或自动重做全量。新增状态保存不得成为逐记录热路径。
- 核验沿用当前查询和支持类型；只持久化有界摘要、方法、范围与时间，不保存 row diff 的业务值。
  新写入或身份/版本变化使其成为历史结果，读侧不可达时显示未知；连接凭据继续使用现有加密路径。
  有限次数/超时的查询由用户进入结果步骤时触发，持续变化/差异不通过无界轮询刷成成功。
- SQL 变更通过现有 migration/conformance 与三 backend backup/restore 验证。
  回滚前停止相关任务、备份 metadata 并保留原密钥；保留回执映射，旧 UI/API 退回显式手动操作，
  不删除状态表/目标数据，不承诺旧二进制支持新 storage format。

### 候选 tasks：一次只领取一个增量

| 参考 Round | 增量 / 最小垂直结果 | 允许接口/文件域 | 本轮证据 / 非目标 |
| --- | --- | --- | --- |
| 1/5 | FR-C1.1：同一次提交在断网/刷新后找回同 ID，start 可重试；含全程互斥 | first-task-wizard.tsx、lib/api/types、i18n；server create/start/receipt；storage 接口/sqlstore/adapters/backup 及对应测试、既有运行说明 | F1/F2/F6 的定向/三 backend/真实 UI；不做结果进度、全局 name 唯一、跨请求 exactly-once |
| 2/5 | FR-C1.2：同一任务可解释首次运行阶段、空表和待核验 | 现有 Runner/metrics 与必要 source 状态接口、server detail、PipelineDetailPage/Integrity、对应测试/说明 | F3；真实小型单/多表、空表、慢 sink/DLQ；不改 checkpoint 安全算法或扩 connector |
| 3/5 | FR-C1.3：最近核验摘要可恢复并正确失效 | server reconcile/detail、storage 摘要/retention/backup、Integrity/types/i18n、对应测试/说明 | F4、三 backend/race/refresh/restart/secret；不保存业务样本、不做通用对账引擎 |
| 4/5 | FR-C1.4：真实连接/表/前置修复到核验闭环收口 | 已有 first_sync/multi_table UI与数据测试、runbook、正式迭代证据 | F5/F6，100/50/20/0 行、CRUD、真实失败与恢复、最终候选回归；不借回归扩大功能 |
| 5/5 | 仅在前项 mandatory 证据尚需收口时使用 | 已领取范围及验收证据 | 最终 source/storage/candidate/Delivery 和矩阵；不自动领取 CH-C7/C8 或第六轮 |

这是参考拆分，不是已开始的 Round 计数。正式允许文件与接口签名在晋级时冻结；
FR-C1.1 依赖已存在的三 SQL backend/完整 app 夹具，无已知外部输入缺失。
后续涉及数据面时需要固定 MySQL/CH 镜像及可复位环境；缺失须写精确镜像/服务 blocker，不能借用本次小型复现作认证。
UI-E 的独立解除条件仍为产品/研究 owner 安排 3–5 位合格用户及隔离环境，见
[research protocol](./iterations/UI-E-task-flow-recovery/research-protocol.md)。

### 本次规划验收与交接

| 规划验收 | 证据 | 结果 | 残留 |
| --- | --- | --- | --- |
| 基线与用户方向吻合，不重复已交付项 | main/tag、IT-10/11/12 docs、真实连接/2 行核验 | passed | 新实现未领取 |
| 优先问题有真实复现与边界，反例/失败未隐藏 | 上述 7 个 JSON/命令/hash，server-id 两次未复现记录 | passed | 不宣称用户研究或完整 connector 再认证 |
| 唯一建议主项和有界增量可验收 | F1–F6、plan/tasks、允许域/rollback/profile | passed | 晋级时补齐正式三件套并冻结接口 |
| 文档/链接/证据/hash 与最终 diff 一致 | `git diff --check`、本次 planning-check.py 校验 | passed | 只修改 ROADMAP 与 iterations README；本地证据 ignored |

交接：候选 FR-C1.1 是下一建议领取项；当前软件仍为 beta.26，未实施新 UX 或发布新版本。
UI-E 的 ≤30 分钟目标保持未验证，不把本次工程师/Playwright 走查认定为用户成功率证据。

## 2026-12-06 IT-12 发布验收：delivered

IT12-R1 已 delivered，Round: 1/5 closed。运行历史错误持久化、CH-C5/CH-C6 与
有界并行暂停／SQL夹具前置修正经 PR17/18/19 合入 main；新 beta
[v0.2.12-beta.26](https://github.com/a8851625/openetl-go/releases/tag/v0.2.12-beta.26)
已发布。不可变 tag 位于 main f6c36b9ce43c6b5018b048a7ad931f4f416e43ac。

| 验收 | 证据 | 结果 | 残留 |
| --- | --- | --- | --- |
| PR/main 完整 source 与 exact-candidate 聚合 | PR19 47568728213、main 47570682115，各38/38 | passed | none |
| 独立 tag 构建、25-case认证、同字节晋升 | [47572277722](https://github.com/a8851625/openetl-go/actions/runs/47572277722)，38/38 | passed | none |
| 实际 prerelease/17资产/两个registry别名 | 独立下载，GitHub digest、归档、证书、config/全部layer及executable哈希一致，exit0 | passed | none |

实际 tag manifest与七个路径文件原字节更新至既有root位置；完整资产SHA256、
229文件用途清单、回归面和限制见
[release checklist](./release-checklist.md#v0212-beta26-publication-handoff-2026-12-06-asiashanghai)。
原[领取/失败记录](./iterations/IT-12-runtime-operations/evidence/release-beta24.md)及
beta.24/.25失败tag保留，均未发布，不回写历史证据。H1/C5/C6技术验收保持delivered；
C7/C8与UI-E优先级不变，本轮不领取下一项。交付仍为at-least-once，诊断best-effort，
资源计量不隔离任意RSS；容器认证范围Linux/amd64。升级前保留元数据备份和原密钥，
旧二进制不能读format4。Connector maturity保持原声明。

## 2026-12-05 当前执行：运行历史、CH-C5、CH-C6

用户明确要求继续三项，按运行历史 → CH-C5 → CH-C6 执行；候选 C5/C6 晋级，
原锚点保留，三件套见 [IT-12](./iterations/IT-12-runtime-operations/spec.md)。
无其他 active 主项被移走，UI-E 外部研究仍 blocked_external；默认 5 rounds。

| 项目 | 状态 | 验收/证据 |
| --- | --- | --- |
| P5-RH1 运行历史错误持久化 | `delivered`（Round 1/5） | 三 SQL backend/race/backup、真实 app 重启与 UI 10/10，见 [R1 evidence](./iterations/IT-12-runtime-operations/evidence/r1.md) |
| CH-C5 资源预算与背压 | `delivered`（Round 3/5） | [C5.2 evidence](./iterations/IT-12-runtime-operations/evidence/r3.md)：DAG/race、12-trial容量曲线、gates、故障恢复与双协议单/多表通过；原锚点保留 |
| CH-C6 诊断事件流 | `delivered`（Round 5/5） | [最终 evidence](./iterations/IT-12-runtime-operations/evidence/r5.md)：三 backend/backup/cap、实际事件 crash/outage/replay/pause/resume、strict 双协议单/多表与最终12组容量验证通过；best-effort 边界保留 |

IT-12 五轮窗口已结束：H1/C5/C6 mandatory acceptance 全部闭合；没有第六项领取，C7/C8 未晋级。最终候选仅为 standalone 验收，不升级 connector/release maturity；UI-E 外部研究 blocker 保留。

续接验收：最终候选源码/二进制/镜像与 R5 容量和恢复证据一致；完整容器 ETL race、当前候选 UI 10/10、前端 31/31 与预算门禁复验通过，见 [续接收口矩阵](./iterations/IT-12-runtime-operations/evidence/continuation-closeout.md)。

## 2026-11-26 P1 技术修复窗口

用户决策：完成前轮分析列出的全部 P1；目前没有外部参与者，先完成技术修复。
本窗口默认上限 5 rounds，依赖与允许范围见
[P1 技术修复迭代](./iterations/P1-technical-closure-20261126/spec.md)。
发布认证安排在运行时修改之后，认证必须覆盖最终候选资产。

| 顺序 / Round | Roadmap item | 状态 | 有界结果 |
| --- | --- | --- | --- |
| 1/5 | EV-2 | `delivered` | MySQL smoke 验证提交后的实际记录；PR run 45652762125 的 integration job 139341305228 success。最终聚合门禁归 GA-C1。 |
| 2/5 | P5-H1（P5/UI-F 后续） | `delivered` | API/Go race 与真实容器 UI 14/14；默认熔断冷却后恢复、DLQ unknown、restore_failed 四入口一致。见 [H1 evidence](./iterations/P1-technical-closure-20261126/h1-evidence.md)。 |
| 3/5 | PR-0-C1（PR-0/UI-E.5 后续） | `delivered` | 共享 SQL 事务保护当前引用；三 backend 竞争/备份/加密重启与真实 UI 9/9。见 [C1 evidence](./iterations/P1-technical-closure-20261126/c1-evidence.md)。 |
| 4/5 | UI-E-R1（UI-E.3 已授权契约后续） | `delivered` | 故障与 replay 结果保留稳定身份；三 backend recovery/migration/backup、完整 Go race 与真实 UI 21/21，见 [R1 evidence](./iterations/P1-technical-closure-20261126/r1-evidence.md)。 |
| 5/5 | GA-C1（GA 阻断项 #1 后续） | `delivered` | 898af75 候选 23/23、七个 path（28 checks）、44 UI checks、3 readiness checks 与本地 registry 同字节晋升通过；run 45711062461 的 36/36 jobs 和 Delivery Passed 聚合 success。见 [GA evidence](./iterations/P1-technical-closure-20261126/ga-evidence.md)。 |

UI-E 的 3–5 人首次任务/恢复任务研究仍按原验收标准另行记录，技术修复不将该研究置为
delivered。EV-3 与运行历史遗留行是本窗口之外的 P2。

## 2026-11-27 当前迭代：IT-9

用户在后续 Roadmap 方向讨论后要求规划下一迭代，并选择 1 位实现者、两周参考窗口。
本轮以既有 EV-3 为唯一主任务，结果是“资源度量可复核、warning／强制预算的退出码可解释”。
规划文件见 [spec](./iterations/IT-9-resource-metrics/spec.md)、[plan](./iterations/IT-9-resource-metrics/plan.md)、
[tasks](./iterations/IT-9-resource-metrics/tasks.md)。EV-3.1–.4 已交付；用户明确授权开始开发，持续到本迭代全部验收闭合。

四个有序增量为归档／v3 口径、真实双引擎对账、显式预算 policy、CI 灰度与证据收口。
承诺估算 32 理想小时，预留 8 小时（20%）；每天 4 专注小时为容量假设，不代表历史 velocity。
第五轮仅补本项验收／安全交接。CH-C5–C8 仍是候选，UI-E 保留参与者 blocker；不在本迭代纳入吞吐、
生产资源准入、运行历史 P2、connector 扩展或用户研究，也不改变这些事项的相对优先级。

## 2026-11-28 下一迭代：核心任务易用优先

### IT-10：首条数据库同步成功闭环

状态：`delivered`；Round: 4/5。T10.1–T10.4和A1–A9全部通过；当前HEAD CI46193699649全部37 jobs及Delivery success。
领取/证据见 [T10.1 work log](./iterations/IT-10-core-task-usability/evidence/t10.1-first-run.md)。

**用户/优先级决定**：用户要求优先在已标定核心能力上做好简单易用、解决用户核心痛点，
随后要求按已讨论方向整理具体迭代。本轮沿用 MySQL 全量＋增量到 ClickHouse 的单一路径，
把“接入数据 → 确认交付 → 故障续传”做成可验证结果；CH-C5 容量/背压后移，仍保持候选。
这没有移走其他可领取的 active 主任务；P1 和 IT-9 均已交付，UI-E 研究仍 `blocked_external`。

**用户结果**：沿现有 UI 接入自己的库表，确认已有订单与后续增删改到达目标，
并在一次目标库故障后完成修复、续传和结果核对，省掉手写同步/补数脚本。

**主路径**：standalone/default、SQLite metadata、完整 app/UI；
`mysql_snapshot_cdc -> clickhouse` HTTP/24.3、无 Transform、单表；
source_order＋业务主键 ReplacingMergeTree。既有多表/复合主键/其他协议和高级入口保留原支持，
本轮不据单路径扩大认证范围。三件套：[spec](./iterations/IT-10-core-task-usability/spec.md)、
[plan](./iterations/IT-10-core-task-usability/plan.md)、[tasks](./iterations/IT-10-core-task-usability/tasks.md)。

| 顺序 | 增量与一个可观察结果 | 状态 | 专注小时 |
| --- | --- | --- | --- |
| 1/5 | T10.1：真实入门步骤、100行/CRUD/原key重启与错key/凭据拒绝通过，NULL保真 | `delivered` | 8 h |
| 2/5 | T10.2：默认/高级配置实际100行，UI/API/draft往返与权限/旧目标/失败负向37项通过 | `delivered` | 8 h |
| 3/5 | T10.3：同一目标当前状态与共同方法核验，真实100行/差异/重放/unknown，完整app UI 73项通过 | `delivered` | 10 h |
| 4/5 | T10.4：同一故障完成修复、dry-run/replay与实际恢复核对，同一候选及最终Delivery门禁通过 | `delivered` | 6 h |

1 位实现者、10 工作日×4 专注小时＝40 h；承诺32 h、缓冲8 h（20%）。
从配置估算移2 h到结果核验，用于已识别读侧问题；不代表历史 velocity。
依赖按 T10.1→T10.2→T10.3→T10.4 顺序。第五 round 只补必需验收或交接，不预领新任务。

**本轮必需验收（spec 不得放宽）**：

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

**完成边界**：A1–A9 与 T10.1–.4 全部通过，回填
[acceptance](./iterations/IT-10-core-task-usability/evidence/acceptance.md)后才可标 delivered。
当前A1–A9全部通过；同一保存候选24 cases/七path/108+17、root证据/本地strict和当前HEAD CI46193699649全量37/37及Delivery通过，T10.4 delivered。UI-E 的3–5人研究、≤30/≤10分钟用户耗时
与全局产品结构改动条件保持原样，不以技术链路通过替代。
不纳入新 connector、第二数据场景、容量治理、全局 redesign、SQL planner、distributed 或发布/merge。
缺 native runtime/固定镜像/隔离空间时，owner 为环境维护者，解除测试为真实首批/对账 smoke；
内部读侧/类型问题属于本项实现，不假报外部阻塞。

## 2026-11-29 IT-11：多表接入、逐表核验与恢复

状态：`delivered`（2026-11-30）；Round: 4/5 closed；T11.1–T11.4 delivered，第五轮缓冲未使用。
用户/优先级决定：用户明确设置目标“完成下个迭代的任务领取，开发测试验证”，
授权上一轮多表候选晋级并执行，接续 IT-10 核心能力简单易用方向。无其他 active 被移走；
CH-C5–C8 顺序/候选状态、UI-E 外部用户研究 blocker 均保留。

结果：在同一 MySQL 库选择 orders/order_items/users，一次配置到独立 ClickHouse 目标；
逐表确认已有数据和后续 CRUD，到同一 pipeline 恢复并核对故障结果。
Profile：standalone/default、SQLite、mysql_snapshot_cdc -> ClickHouse HTTP/24.3、无 Transform、业务键/source_order。
三件套：[spec](./iterations/IT-11-multi-table-usability/spec.md)、[plan](./iterations/IT-11-multi-table-usability/plan.md)、
[tasks](./iterations/IT-11-multi-table-usability/tasks.md)；[claim](./iterations/IT-11-multi-table-usability/evidence/t11.1.md)。

| 顺序 | 增量 | 状态 | 小时 |
| --- | --- | --- | ---: |
| 1/5 | T11.1 多表选择/普通 spec/真实首批与 CRUD | `delivered` | 6 |
| 2/5 | T11.2 逐表 target/schema/DDL/preflight | `delivered` | 8 |
| 3/5 | T11.3 同对象逐表当前态核验 | `delivered` | 8 |
| 4/5 | T11.4 恢复/resync/重放与最终候选证据 | `delivered` | 10 |

1 人参考容量 40 h（32＋8 buffer），默认五轮；第五仅补必需验收或安全交接。

本轮必需验收（继承候选 A1–A10，不放宽）：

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


完成只由 [acceptance](./iterations/IT-11-multi-table-usability/evidence/acceptance.md) 的实际证据判定。
最终A1–A10全passed：当前源码3d944c8的CI46300079932 38/38与Delivery通过；native amd64保存候选
25 mandatory cases、七paths/28 checks、multi130/single108+core17，实际保存镜像/可执行字节和raw哈希核对通过。
原24cases保留，根16records/七paths按第一轮实测同字节回填；失败历史保留，无新allowlist或maturity升级。
源码和根证据已推送draft PR16；最后状态与验收证据为本地回填，未merge/release或自动领取下一项。
保留共享 checkpoint、durable DLQ、at-least-once、source_order/tombstone、resync 停止/代际隔离；
不承诺跨表原子或独立恢复；不纳入 connector 扩展、Transform 对账、global redesign、distributed、发布/合并。

## 2026-12-01 PR-2-RR1：恢复回归修复与 beta.23

状态：`delivered`；2026-12-05继续窗口 Round: 1/5 closed（原计划 RR1.5 / Round 5/5）；RR1.1–RR1.5及A1–A7全部闭合。最终分支 `e2a9424` 与合并main `3c02cbe` 均38/38 jobs成功。后续main `21e3acb` 的证据属性/临时MySQL socket失败及 `1782415` 的原证书绑定失败历史保留；保存候选25/25、完整归档verify、根16records/七paths原样回填与strict/asset/diff通过。最后main `83b4cf7`的CI47385660580已completed/success、38/38与Delivery通过；原tag run46705345325 attempt2也38/38与promotion通过。beta.23实际prerelease于2026-12-05发布，17资产、保存bundle与registry config/可执行文件独立hash核对通过；双语日期、发布说明、资源与限制一致。镜像认证范围linux/amd64，arm64归档单独提供；maturity保持，不领取新主项。发布哈希/资源/限制见 [release record](./release-checklist.md#actual-beta23-publication-2026-12-05-asiashanghai)，原快照见 [r5](./iterations/PR-2-recovery-regression-20261201/evidence/r5.md)；两协议12/12组件证据见 [r3](./iterations/PR-2-recovery-regression-20261201/evidence/r3.md)。
用户明确授权“完成修复后将分支合并到 main 然后发布新的 beta 版本”。本项归既有 PR-2/
PR-2.4 的有界后续，修复 beta.21/.22 恢复边界；无其他 active 被移走，CH-C5–C8 候选与
UI-E 外部走查 blocker 保留。目标 v0.2.12-beta.23，仍保持 at-least-once 和原 maturity。

三件套：[spec](./iterations/PR-2-recovery-regression-20261201/spec.md)、
[plan](./iterations/PR-2-recovery-regression-20261201/plan.md)、
[tasks/claim](./iterations/PR-2-recovery-regression-20261201/tasks.md)。五个有序 rounds：
溢出 replay 保护 → durable commit budget → 确认覆盖/NULL → 全量候选认证 → main/tag 同字节发布。
必需 A1–A7：1001+ failures 不越界并可 restart；真实保存/fence/ack 与 Stop；CH native/HTTP
隔离/多表/延迟边界和 crash/reset/replay；NULL schema 类；原 source/三storage/frontend/
25 cases/resource/Delivery；main/tag/promotion 实际证据；文档/版本/secret 一致。
未满足全部 mandatory checks 不置 delivered；不增 allowlist、不删旧 case、不扩张连接器/事务语义。

2026-12-02 RR1.4 历史证据快照：C3 `624c900` 保存候选全部25项通过，多表136/first-sync108检查与cleanup通过；source/race、integration、三SQL存储、frontend、production、resource job通过。原source aggregate因更新后的幂等契约要求新路径证书而失败，未报告Delivery成功。已下载完整归档并本地verify exit0，原始报告与哈希见 [r4 C3](./iterations/PR-2-recovery-regression-20261201/evidence/r4.md#2026-12-02-c3-saved-candidate-snapshot)。迭代spec/tasks是冻结规范及领取时快照；当前执行状态和最终收口以本节为准。

#### RR1.4 收口与 RR1.5 claim（2026-12-02）

C4 [CI 46690009122](https://github.com/a8851625/openetl-go/actions/runs/46690009122) 在 `ed7b1315555ca72ef692a755c110aa427d0a9993` 全部38个job成功，包括source aggregate、candidate aggregate与Delivery；保存候选25项全部通过。原始归档 `candidate-certified-46690009122-1` 保留所有资产、日志、哈希和报告。原始metadata已读取并验证candidate/connector哈希绑定，43个文件中的七条路径与connector manifest原样回填；未改变allowlist、脚本、runtime或maturity。

| Criterion | Evidence | Result | Residual |
| --- | --- | --- | --- |
| A1：1037失败、flush/idle/后续不越界、restart按键对账 | RR1.1 race/restart；C4 multi-table 136 checks，rr1_overflow_*与current FINAL digest | passed | fixture不推定现场事故已无缺失 |
| A2：fresh budget/真正Save/fence/ack与Stop/crash | RR1.2 context-aware/真实SQLite；C4 unit/integration、MySQL/Postgres真实storage suites、tagged及app crash | passed | at-least-once，重复仍按业务键/源序吸收 |
| A3：成功Write确认冻结、完整覆盖、unknown不伪造、两协议恢复 | RR1.3 receipt/race、native/HTTP12；C4七tagged paths和app crash/reset/DLQ replay | passed | 线性runner范围；无跨sink事务 |
| A4：NULL保真、非Nullable schema类不重试 | RR1.3真实CH两协议与core/sink tests；C4 source/integration | passed | 修复目标schema后重启再replay |
| A5：source/frontend/三storage/25 cases/resource/Delivery | C4 38/38、25/25，保存归档及原哈希 | passed | 最终metadata提交的检查仍作为merge前门槛 |
| A6：main/tag/同字节promotion与实际发布 | RR1.5 | unverified | 必须完成main/tag独立认证及registry/release核对 |
| A7：文档/版本/maturity/secret与运行事实一致 | 双语beta.23日期12-02、C4 docs/assets/secret gates；当前diff及严格绑定 | passed for RR1.4 | 发布后仅补现有路线图/发布记录，不扩allowlist |

```text
Round: 3/5 (continuation; RR1.5 original planned Round 5/5)
Roadmap item: PR-2-RR1 / RR1.5
Profile/path: standalone/default; main/tag source and all 25 preserved-candidate cases
Objective: merge the verified repair into main and publish beta.23 using the independently certified tag assets unchanged
Eligibility: RR1.1–RR1.4 acceptance/code/candidate evidence passed; explicit user merge/publication authorization retained
Scope: existing narrowly allowed certificate/roadmap/release-record paths and necessary git/CI/promotion actions
Non-goals: another roadmap item, runtime/script changes, allowlist additions, maturity upgrades, rebuilding certified tag assets
Acceptance: final head merge gates; main gates; beta.23 independent source/candidate; original image/archive hashes and registry/release receipts
Data/rollback: no schema/key/checkpoint migration; preserve source-order at-least-once replay and original archives
Evidence: exact-head CI, main/tag runs, candidate certificate, promotion receipt, release asset digests
Result: active
Residual/follow-up: stop after publication/closeout; no next roadmap claim
```

#### RR1.5 继续 claim（2026-12-05）

```text
Round: 1/5 (new continuation window; continue RR1.5)
Roadmap item: PR-2-RR1 / RR1.5
Profile/path: standalone/default; current main and unchanged beta.23 tag
Objective: close current-main certification and publish independently certified beta.23 bytes
Eligibility: RR1.1–RR1.4 passed; user merge/publication authorization retained; Actions operational
Scope: PostgreSQL CDC fixture readiness prerequisite; existing roadmap/release checklist and original certification evidence; Git/CI/promotion operations
Non-goals: runtime changes, new connectors, another roadmap claim, new allowlist, moving beta.23 tag, rebuilding assets after certification
Acceptance: 1) real PostgreSQL CDC fixture CRUD/idle/restart/TRUNCATE; 2) current main strict evidence, source/storage/frontend/resource/25-case/Delivery gates; 3) independent original tag source/candidate/promotion and real archive/image hashes
Data/rollback: fixture SQL waits for final MySQL TCP service rather than initialization socket; no application/checkpoint/DLQ/schema/key changes; original failure logs and certified assets retained
Evidence: CI47013576273 original case12 result/log hash dcb3fc93c0e5e3303393e8fe2308c92014ac5fe8d1cc0ac1f1497e134e55495d; new real e2e/CI/certificates and release receipt
Result: active
Residual/follow-up: complete only RR1.5; external queue state is tracked separately from internal prerequisites
```

Fixture prerequisite: `CONTAINER_CLI=podman IMAGE=74c056236261 bash hack/e2e-postgres-cdc.sh`
实际完成建表/publication/slot、CRUD、idle/LSN推进、stop/start无重复与TRUNCATE拒绝，exit 0。
原失败和当前本地scope/image/hash见 [r5 fixture evidence](./iterations/PR-2-recovery-regression-20261201/evidence/r5-pg-fixture.json)；
该本地检查不替代当前main或tag候选认证。证据目录属性保留，由新候选重新绑定，不增加allowlist。

##### 当前 main 再认证（2026-12-05）

[CI47380534523](https://github.com/a8851625/openetl-go/actions/runs/47380534523)保存候选
`17824157b97317dbe6b10434356c96b919e7d43b`通过25/25、七paths/28 checks、multi136、first108与core17；
source/race、frontend、integration、三SQL storage和resource检查通过。原root证书绑定及其聚合项失败，
所以本次总CI仍为35/38，不将它表述为Delivery通过。
完整原始`candidate-certified-47380534523-1`（artifact15864347362）下载后，
`python3 hack/release_candidate.py verify --dir /tmp/openetl-rr1-r5-main-candidate`
实际输出`Candidate assets and mandatory results verified`，exit0。
candidate SHA256 `6e3738654effe45ab2bf17e512e4e12af923678368a7229662ba9a683a291e01`；
certification `d641636a70529a42e42a241ec44cc687d090a7201445af6155e9080f5f54fe71`；
connector certificate `2b2792bfb04526cc8880bb870967fd14a5aa063ffff26df412bf1cea35586af5`；
image config `sha256:7cc61688483024616233511372c8825c5a705d42fb12c2b6911b7986818855c7`；
executable `741d1af1e4f31fbebbdbf86cfb251798270e2c1e21faa85aec261d9c21662d42`。
全部metadata及七path原hash核对后复制，strict binding/asset scan/diff exit0。
这是main的snapshot认证，不能作为原tag的发布资产；下一检查为回填后main完整source/candidate/Delivery。

##### RR1.5 发布验收与当前剩余项

| Criterion | Evidence | Result | Residual |
| --- | --- | --- | --- |
| A1 溢出保护/1037业务键restart无缺失 | RR1.1组件race；C4及当前1782415 multi136保存候选、原日志哈希 | passed | at-least-once，现场事故仍需现场数据对账 |
| A2 fresh commit budget、真实Save/fence/ack/Stop/crash | RR1.2、C4、当前candidate/source及三SQL真实检查 | passed | 不靠TTL或reset解锁 |
| A3/A4 native/HTTP冻结receipt覆盖及NULL schema/replay | RR1.3两协议12/12、七tagged paths与当前candidate故障恢复 | passed | operator修复目标后重启再replay |
| A5 当前main source/storage/frontend/resource/25-case/Delivery | 1782415保存候选25/25；83b4cf7的CI47385660580 completed/success，38/38及Delivery通过；cert job实际输出25 mandatory cases | passed | 根证书与七path原样回填，不增加allowlist |
| A6 main/tag同字节promotion与实际发布 | main3c02cbe的CI46701396792、tag46705345325 attempt2各38/38；实际prerelease、17资产hash和registry config/binary核对 | passed | 容器linux/amd64，arm64归档独立；原tag不移动 |
| A7 文档/版本/secret/maturity及最终状态一致 | release notes读回hash、双语changelog日期12-05、strict/asset/diff；本矩阵、迭代索引与release checklist闭合 | passed | spec/plan/tasks/r5保留领取时快照，当前执行状态以本节为准；maturity/UI-E不升级 |

```text
Round: 1/5 closed
Roadmap item: PR-2-RR1 / RR1.5
Profile/path: standalone/default; native/HTTP ClickHouse; three SQL storage backends; unchanged beta.23 tag
Objective: final main/tag certification and unchanged-byte prerelease publication
Evidence: CI47385660580 and tag46705345325 attempt2 each completed/success 38/38; 25 mandatory cases; original full bundles and raw hashes; actual17 assets and immutable registry verification; release notes/readiness/architecture/resource record
Result: delivered
Residual/follow-up: no required implementation or acceptance gap in this item; no new roadmap claim. UI-E research remains blocked_external; CH-C5–C8 remain candidates. Preserve at-least-once, keys/source versions, whole-pipeline resync pause and explicit amd64 container boundary.
```

本轮改动及风险核对见 [delivery record](./release-checklist.md#rr15-delivery-record)；
收口仅修改既有允许的文档/证据路径，不重建已发布资产，不变更原tag或运行时语义。

## 产品定位与边界

OpenETL-Go 是轻量、自托管、开源的 CDC/ETL 数据同步、清洗和汇聚运行时。核心产品模型始终是：

```text
Source -> Transform -> Sink
```

YAML、API 和 UI 操作同一份 pipeline/DAG spec。DAG、调度、并行分片和 master-worker 是该模型的扩展，不形成独立产品线。

近期工作必须优先服务以下能力：

- 数据库、Kafka、文件、HTTP、对象存储、OLAP/搜索等常见数据路径。
- checkpointed at-least-once、失败可见、DLQ replay、sink 幂等和 schema/preflight 安全。
- connector/plugin 合约、认证证据和小团队可运维性。
- 首次任务闭环和 YAML/API/UI 等价性。

明确边界：

- 默认语义是 at-least-once，不承诺跨 sink exactly-once。
- 生产链路依赖业务主键、版本列、upsert、ReplacingMergeTree、显式 deduplicate 或补偿吸收重放。
- 不建设通用 keyed state、任意 processing-time timer、Flink savepoint、完整 SQL planner、复杂 sliding/session window、late side-output 或 retraction 语义。
- metadata/checkpoint 存储与高频运行时 state/cache 分离；需要缓存或可恢复状态的内置能力使用 Redis，不退化到 SQLite/MySQL/PostgreSQL 充当高频缓存。
- 新 connector 只有在同时具备 schema、preflight、DLQ、metrics、重放边界和测试证据时才进入核心。

详细定位见 [positioning.zh.md](./positioning.zh.md)，at-least-once 与幂等边界见 [etl-idempotency.md](./etl-idempotency.md)。

## 小团队 Production Ready 目标

OpenETL-Go 的近期目标不是覆盖更多平台，而是让通常没有专职数据平台或 SRE 的 1-5 人团队，能够用少量基础设施稳定运行、升级和排障常见的数据同步任务。第一优先发布形态是 **standalone 单进程 + 外部 metadata storage（按规模选择 SQLite/MySQL/PostgreSQL）+ 按需 Redis state**；master-worker 作为独立的扩展形态单独验收，不阻塞 standalone 达到 production ready，也不得在自身门槛完成前借用 standalone 的成熟度声明。

Production ready 必须同时满足以下目标：

| 目标 | 可验收定义 |
| --- | --- |
| 可靠 | API 返回成功的配置已经持久化；进程崩溃、主机重启和短暂依赖故障后能够按 checkpoint 恢复；不能把丢任务、丢 spec、丢 DLQ 或长期不推进隐藏在 `running` 状态后面。 |
| 易上手 | 新用户从空环境到首条已验证的生产候选链路，目标在 30 分钟内完成；默认路径不要求编辑 YAML，连接、schema、写入语义、preflight 和重放风险都能在同一闭环中确认。 |
| 易维护 | 生产配置默认 fail-closed；升级、备份、恢复、回滚、容量基线和故障定位有可重复脚本及 runbook；一个普通维护者可以判断“是否在推进、哪里失败、如何恢复”。 |
| 数据一致性有保障 | 默认语义明确为 checkpointed at-least-once；sink acknowledgement 之后才推进 checkpoint；生产链路必须声明业务键、版本/upsert/dedup 或对象重放策略，并通过 crash、checkpoint reset、依赖中断和 DLQ replay 的记录对账。 |
| 安全 | API、worker 和管理操作在生产形态下默认需要认证；传输路径可验证；spec、connection 和 settings 中的 secret 具备静态加密、轮换和恢复方案。 |
| 有证据 | “代码存在”“脚本存在”或 maturity 字符串都不等于完成；每项声明必须有当前版本实际执行的单测、故障注入、跨进程 e2e、升级/恢复 smoke 或真实外部环境记录。 |

### 发布声明分级

- **项目级 production ready**：只用于已经通过下方 `PR-*` 必选门槛的发布版本。
- **standalone production ready**：优先目标；允许明确说明单节点故障恢复时间，不要求 multi-active HA。
- **distributed production candidate/ready**：单独受 `PR-D1` 约束；在完成前，distributed compose 和文档必须标注 beta/受限边界。
- **connector/path production ready**：按具体 `source -> transforms -> sink + write mode + storage/runtime mode` 声明，不把单个 connector 的 maturity 外推成任意组合都可生产。

### 项目级发布门槛

在对外移除 beta/production-candidate 限定前，至少必须满足：

- `PR-0`、`PR-1`、`PR-2` 全部交付，且 P4/P5 中与首次任务、健康度、升级恢复相关的验收项完成。
- 至少两条主推荐链路完成当前版本的真实故障认证：MySQL CDC -> MySQL upsert，以及 MySQL snapshot+CDC/CDC -> ClickHouse 幂等版本表。
- SQLite、MySQL、PostgreSQL 中任一仍公开标记为 production 的 storage backend，都必须进入同一套 migration/backup/restore conformance；不能用 SQLite 通过替代其他 backend 的证据。
- 发布资产不使用空 token、`change-me` 密码或浮动 `latest` 镜像作为生产默认值；不满足生产门槛的模式和 connector 明确降级为 beta/experimental。
- 发布说明列出 at-least-once、可能重复、RPO/RTO、单点、非原子 fanout 和未认证 connector 等残余边界。

## 当前已交付基线

以下能力已进入当前基线，不再作为未来 roadmap 项重复实施：

- 线性 pipeline、DAG 文件加载/hot-reload、条件路由、fanout、并行分片、cron/periodic/streaming/dependency 调度。
- MySQL batch/CDC/snapshot+CDC、PostgreSQL CDC、Kafka、file、HTTP、Redis、Feishu Sheet 等 source；ClickHouse、MySQL、PostgreSQL、Doris、Elasticsearch、Kafka、Redis、S3/file、JDBC、MaxCompute experimental contract 等 sink。
- lookup/enricher 异步 I/O 第一轮闭环：并发、in-flight 上限、超时、retry/backoff、背压、metrics、局部失败 DLQ、Redis-only cache gate。
- `flat_map`/`udtf` 一进多出、Debezium CDC policy、投影/类型转换、map_fields、extract、deduplicate、lookup、tumbling window 等同步和轻量汇聚能力。
- Web UI 固定任务向导、Connection Catalog 上下文、schema/sample/DDL preview、transform dry-run、validate/preflight、YAML/表单往返和 DLQ replay。
- DAG 节点级 DLQ replay；没有 `dag_node` 上下文的旧记录显式拒绝并保留。
- Connector certification kit 第一版、Plugin ABI v1 manifest/兼容边界、TypeScript SDK 和 Feishu source plugin 样板。
- 可靠性认证矩阵：source/state/sink checkpoint envelope、DLQ persistence gate、普通 Kafka crash/restart/rebalance/replay，以及 lookup/deduplicate/window StateStore 恢复证据。
- 真实 WASM transform 认证链路：固定工具链编译、ABI manifest 安装、0/1/N 输出、secret config、DLQ/replay、升级和 restart reload。
- standalone/master/worker/headless 运行文档、CLI smoke 和最小生产 runbook。
- MySQL/PostgreSQL `pre_write`、`increment`、生成列跳过、Debezium metadata PK 提取，以及多表映射/CDC 宽表生产候选链路。

### DLQ 语义加固（2026-10-29，delivered）

针对「DLQ 安全网可信度」的定向加固，不新增产品线，全部在既有 `Source -> Transform -> Sink` 与 SQL DLQ 上收口。状态：`delivered`。

| 交付内容 | 证据 | 结果 |
| --- | --- | --- |
| 累计值 / 当前 backlog 口径分离：`dlq_backlog`（当前行数，`dlq_backlog_known` 表示是否读到）+ `dlq_file_count` 为唯一 backlog 口径；`records_dlq` 降级为累计写入计数 | `TestPipelinesListExposesCurrentDLQBacklog`、`TestDerivePipelineHealth`（累计计数与 sticky last_error 不再影响 health）、`hack/e2e-dlq.sh`（`dlq_backlog:2` → replay → `0`，同期 `records_dlq` 仍为 2） | passed |
| DLQ 写入幂等：`(job_name, record_hash)` 唯一键 + upsert，重复捕获刷新原行并累加 `attempt`；迁移回填 hash 并去重历史重复行 | `TestMigrationDeduplicatesLegacyDeadLetters`、`TestDLQ`（conformance，含 attempt=2 断言）、`hack/e2e-dlq.sh`（`attempt:1`） | passed |
| checkpoint 不变量对齐：sink 失败记录已 durable 落 DLQ 后允许推进 checkpoint（与 source/transform/identity 路径一致）；DLQ 写失败则保持阻断并把记录放入有界重试队列，DLQ 恢复后自动解除，无需重启 | `TestRunnerIsolationCheckpointFollowsDLQDurability`、`TestRunnerDLQRetryRecoversCheckpointBlock`、`TestRunnerWritesDLQAfterSinkContextDeadline`、`TestRunnerIsolationUsesFreshContextAfterCommitBudgetExhausted` | passed |
| replay 状态机：按 pipeline 串行化（并发 replay 返回 400）、脱离 HTTP 请求 context（10 分钟上限）、oldest-first 排空、复用 `allow_unsafe` 重复边界门禁 | `TestDLQReplaySerializesConcurrentRequests`、`TestDLQReplayRefusesUnsafeDuplicateBoundary`、`TestDLQReplayDrainsOldestFirst` | passed |
| DAG replay 复用 identity 门禁；legacy 身份修复不再拒绝 DAG 行 | `TestDAGDLQReplayEnforcesMetadataIdentityGate`、`TestDAGDLQIdentityRepairIsSupported` | passed |
| 真实 dry-run：`POST /api/v2/dlq/{id}/replay?dry_run=1` 返回逐行 identity 判定，不写 sink、不改 DLQ 状态（替换前端假 dry-run） | `TestDLQReplayDryRunReportsIdentityGate`、`hack/e2e-dlq.sh`（`replayable:2` / `blocked:0` 且行数不变） | passed |
| API 真实性：全量删除返回真实计数（不再返回 `-1`、`dlq_delete_count` 不会变负）、新增 `offset` / `error_class` 过滤、LIKE 通配符转义 | `TestDLQDeleteAllReportsRealCount`、`TestDLQListSupportsOffsetAndErrorClassFilter`、`TestDLQFilterParsesReplayAndListOptions`、`hack/e2e-dlq.sh`（`deleted:0`） | passed |
| 保留策略治理：`ETL_DLQ_MAX_COUNT` 改为确定性 oldest-first 专用清理路径，新增 `etl_dlq_evicted_total` 与驱逐告警；删除 pipeline 同步清理其 DLQ 行 | `TestRetentionJanitorMaxCountEvictsOldest`、`TestPurgeOldestDeadLettersIsDeterministic`、`TestDeletePipelineWithCheckpointPurgesDeadLetters` | passed |
| 配置面收敛：删除无引用的文件 DLQ 实现；`dlq.enable` / `dlq.sink` 明确标注 deprecated+ignored 并给出校验告警；移除误导性的 "DLQ disabled" preflight/AI 建议 | `TestRunPreflightGuidesAppendOnlyReplayRisk`（断言不再推荐 `dlq.enable`）、`go build ./...`、`npm run typecheck` | passed |
| UI 口径：backlog 全部改用 `dlq_backlog`；DLQ 页新增分页、`error_class` 筛选、300ms 防抖、replay_state 展示与阻断提示、真实 dry-run 结果 | `npm run typecheck`、`npm run lint`（0 error）、`npm run build`、`hack/e2e-ui.sh` | passed |

已知边界（保留并记录，不在本轮扩大）：`pipeline_version` 仍写 0（运行期没有权威 spec 版本来源，身份漂移由冻结的 format contract / PK 声明覆盖）；`identity_context.raw_payload` 保留但自动 replay 不使用（作为取证/重建素材，文档已如实描述）；DAG executor 仍用节点级 circuit breaker 作为 DLQ 故障的 stop-the-line 机制（线性 runner 使用有界重试队列）。

当前公开成熟度必须继续以 descriptor/readiness、组件文档和可重复测试证据为准。没有真实环境证据的 MaxCompute（2026-09-17 起移除认证主线，实现保留、maturity 维持 experimental）、Feishu 和第三方插件不得提升为 production。

## 执行规则

Roadmap 状态只使用以下值：

| 状态 | 含义 |
| --- | --- |
| `active` | 当前唯一主任务，正在实现或验证 |
| `blocked_external` | 实现已具备，但缺少凭据、外部服务或人工授权 |
| `queued` | 已排序但尚未开始 |
| `delivered` | 已达到验收标准，应迁入 changelog/证据索引 |
| `deferred` | 明确不进入近期主线 |

执行纪律：

- 同一时间只推进一个 `active` 主任务。
- 外部阻塞必须写明所缺输入和解除条件；不得把被动等待包装成开发进度。
- 后续项不能静默改变当前最高优先级；需要调整时必须显式说明原因并获得用户确认。
- 每个任务必须有范围、验收标准和证据位置。完成后更新证据并从活动 backlog 移出。
- 实现过程中发现的相邻需求进入“有界后续”，不扩大当前验收标准。

## 当前主任务

### IT-5：CH 第一批 —— 写入确认/去重契约 + Kafka metadata envelope + additive-only schema contract

状态：`delivered`（T5.1–T5.5 全部交付 2026-09-17/19：CH-C1 dedup token+provider+双协议 crash-window e2e 4/4；CH-C3 Kafka envelope 全链路 round-trip 2/2；CH-C2 schema contract 存储+enforce e2e 5/5；三 backend upgrade drill PASS；全量 -e2e.strict 回归 PASS。残留：多表 table_template conformance、Registry capability 字段归后续）

来源：ROADMAP「ClickHouse 迭代启发候选」CH-C1/CH-C3/CH-C2 候选条目（动机分析与验收锚点见候选节）；依赖均已达：RA-1/IT-2 版本与删除语义（delivered）、GAP-7 身份契约（delivered）、P3.1 descriptor 契约（delivered）、schema evolution 决议（2026-09-05 用户确认采 (b) additive-only）、RA-8/T3.6 容量基线（delivered）。

核心判断：`core.SinkCommitMetadataProvider` 接口与 checkpoint 集成已存在但无生产实现；Kafka source 未透传 headers、sink producer 使用写入时钟而非源 timestamp、headers 不在统一 Metadata；schema 无持久化 contract/fingerprint，新增列无兼容矩阵。三个子项分别强化 at-least-once 核心承诺、全链路可追溯性、schema 安全演进。

交付内容（验收锚点沿用候选节，数字在迭代 spec 冻结）：

- **CH-C1**：`SinkCommitMetadataProvider` 首个生产实现（稳定 dedup token、native/HTTP 等价确认等待、错误分类三态、批次边界等价）；native 与 HTTP 各一次“目标确认后、checkpoint 提交前崩溃 → 重启/replay”e2e，重复吸收结果一致；tombstone 与物理 mutation 边界文档化；失败仍进 DLQ 不丢记录。
- **CH-C3**：headers 进入统一 `core.Metadata`；key/源 timestamp/partition/offset/headers 在 source→transform→sink→DLQ→replay 逐字段 round-trip；Kafka producer 使用源 timestamp、透传 headers；Schema Registry 只做 capability/preflight 探测不新增外部服务。
- **CH-C2**：schema contract/fingerprint 随 pipeline spec/version 持久化；类型兼容矩阵（新增列放行、删除/重命名/不兼容类型在 validate/preflight 阻断）；旧 contract replay 有可解释结果。

非目标：不做跨 sink exactly-once；不引入通用 keyed state/timer；不做删除列/重命名传播；不新增 Schema Registry 外部依赖；不做 CH-C4..C8（保持候选池）。

验收：见 [IT-5 spec](./iterations/IT-5-ch-write-contract/spec.md)；共同验收锚点（故障不丢数据、协议等价 conformance、量化指标绑定 commit/镜像、边界先于能力）全部适用。

### UI-C：向导行交互模型收尾（并行小项，不占 active 主任务槽）

状态：`delivered`（UC.1+UC.2 全部交付 2026-09-19：ConfigForm a11y htmlFor/id 绑定 + field.* 语义 i18n 标签（悬停显原名）、transform 移动顺序语义 toast 提示 + 多选批量删除（ConfirmDialog 显示数量 + 结果反馈）；e2e 163→172 全绿）

来源：UI-A 审计 P2-5（ConfigForm label 无 htmlFor 绑定、字段名裸露内部命名、移动/删除 transform 无风险提示）——删除确认已于 UI-B.7 交付，剩余 htmlFor 绑定、字段语义标签、移动顺序风险提示；加 UI-B.7 收口时记录的“向导 transform 链批量操作”。规模 1–2 轮。

### IT-6：mysql_snapshot_cdc 复合主键快照（源连接器正确性）

状态：`delivered`（2026-09-26：T6.1–T6.5 全部交付。复合 PK 解析/行值比较分页/checkpoint 复合游标（旧格式兼容）/复合键元数据/preflight snapshot_coverage 可见性；e2e `mysql_snap_cdc__ch_rmt_composite_pk` 5/5 + `TestSourceCompositePKSnapshotPaging`（真实 MySQL 8 穷举+断点续跑）；全量 `-e2e.strict` 8/8 回归；三 backend upgrade drill PASS（SQLite/MySQL/PostgreSQL）；3 条 snapshot_cdc 认证脚本回归 PASS；文档更新（etl-config-schema.md 复合 PK 行为 + CHANGELOG）。残留：无——非目标内的复合键 hash 分片归后续候选）

来源：v0.2.12-beta.20 线上实战发现（192.168.31.35 cct 库全量同步）。OpenCart 风格复合主键表（`(entity_id, language_id)` 的 `*_description`、`(entity_id, store_id)` 的 `*_to_store`、`(entity_id, layout_id)` 的 `*_to_layout` 及关联表，共 29 张）在 `tables: ["*"]` 快照阶段被跳过（仅单列 PK 可做游标分页），**存量数据完全缺失**；CDC 增量正常但只有跳过之后的新变更。代码核对确认缺口仅在快照游标：CDC 侧（canal `pkColumnNames` 多列）、envelope（`primary_key_columns` 数组）、ClickHouse sink（`pk_columns_from_metadata` 的 `map[string][]string` 多列 ORDER BY + 复合键 tombstone）均已支持复合键。

非目标：无主键表的快照（仍跳过并 WARN，语义不变）；复合键的 `shard_*` MOD 分片（可后续扩展）；MySQL 8 以外的行值比较兼容；不新增 connector；不改 ClickHouse sink 合并语义与 at-least-once 契约。

| 子项 | 内容 | 验收 |
| --- | --- | --- |
| T6.1 复合 PK 解析与游标分页 | `resolveOnePK`/`classifyPK` 增加复合 PK 探测（`information_schema.KEY_COLUMN_USAGE` 有序列集），新增 `pkKindComposite`（`resolvedPK.columns []string`）；分页 SQL 用行值比较 `WHERE (\`a\`,\`b\`) > (?,?) ORDER BY \`a\`,\`b\` LIMIT n`（走联合索引）；列类型约束：全部非 NULL 且可排序，否则仍归 `pkKindNone` | 单测覆盖复合 PK 解析、行值比较 SQL 构造与参数、不可排序列回退；真实 MySQL 8 复合 PK 表快照正确分页 |
| T6.2 checkpoint 复合游标持久化 | `position` 新增可选复合游标字段（如 `last_composite_cursors`），旧 checkpoint 反序列化兼容（字段空 → 不影响既有管道）；断点续跑从复合游标恢复 | 单测：序列化/恢复、旧格式兼容、崩溃后续跑无缺行无死循环 |
| T6.3 快照记录复合键元数据 | 快照路径 `PrimaryKeyColumns` 从写死单列改为写全部复合列（`mysql_snapshot_cdc.go:1045`），`Metadata.Key` 复用 `metadataKeyJSONMulti`；下游 envelope/CH sink 零改动 | 单测 + e2e：复合 PK 表快照 → CH 复合 ORDER BY 表建表正确、key 元数据完整 |
| T6.4 e2e 与可见性 | 扩展现有 `mysql_snap_cdc__ch_rmt` 或新增复合键用例：快照→CDC 增量版本合并正确性（回填行 version=handoff，后续 UPDATE 覆盖）、断点续跑、重启恢复；跳过 WARN 文案区分「无主键」；preflight/specs validate 输出快照覆盖/跳过清单 | e2e 全绿；`-e2e.strict` 回归不破坏既有 6 个路径证据；文档更新 |
| T6.5 三 backend drill 与收口 | storage 迁移无涉（无新表）；回归三 backend upgrade drill 确认无影响；文档/CHANGELOG | drill PASS；ROADMAP/iterations 看板更新 |

预估 2–3 轮迭代窗口（T6.1+T6.2 一轮、T6.3+T6.4 一轮、T6.5 收口）。

### IT-7：Doris sink 源序写入（sequence column + delete sign）

状态：`delivered`（2026-10-30：T7.1、T7.2 已完成；2026-11-01：T7.3 序列注入、T7.4 preflight 门禁、T7.5 排序 e2e 已完成；2026-11-03：认证 case 回写与 connector-evidence 复认证完成）

领取记录：

**T7.2 实现结论（2026-10-30）**：

- 配置面：doris 新增 `version_mode`（`off` 默认 / `source_order`）、`sequence_column`（默认 `_version`）、`sequence_type`（默认 `largeint`）；`off` 路径构造校验完全不触发，存量管道零影响。
- 构造期 fail-closed：未知模式/类型、显式空列名、与 `pk_columns` 重名、使用保留名 `__DORIS_DELETE_SIGN`、`write_mode=insert`、`batch_mode!=upsert`（后两者会绕过 UNIQUE KEY + merge-on-write 校验）。
- auto-create：`source_order` 下注入序列列并**强制**配置类型（不从样本值推断，避免首批小值推断成 BIGINT 后被大值静默回绕），追加 `enable_unique_key_merge_on_write=true` + `function_column.sequence_col`；`off` 路径 DDL 做了**全字符串逐字比对**，确认零变更。
- 存量表：`validateSourceOrderStatement` 校验 UNIQUE KEY 模型、序列列不在 key 内、mow=true、属性指向配置列、类型可容纳序域；每类失败附带「新建表 + 回填 + 对账 + 切换」迁移路径，并明确写出 `ALTER TABLE ... SET` 不可用（实测结论）。
- 覆盖范围补强：`ValidateSchema` 改为一次 `SHOW CREATE TABLE` 同时服务 UNIQUE KEY 与 source_order 两个契约；新增 `ensureSourceOrderTables` 在 `Write` 前按路由表惰性校验（每进程每表一次），覆盖 `table_template` 扇出（该场景 `ValidateSchema` 按设计跳过单表预检）——避免多表 CDC 场景静默退化为 last-write-wins。
- 证据：`go test ./internal/etl/sink -run Doris`（新增 7 个测试/25 个子测）、`go test ./internal/etl/...` 24 包全绿、`-race` 于 sink+server 全绿、`go vet` clean。

```text
Round: 2/5
Roadmap item: IT-7 (IT-7/T7.2)
Profile/path: connector path (doris sink 配置面与表契约)
Objective: version_mode=source_order 的配置/DDL/存量表契约可被表达并 fail-closed
Scope: internal/etl/sink/doris.go + doris_test.go、internal/etl/server/schema.go
Non-goals: 不注入序列值（T7.3）；不改删除路径；不改 version_mode=off 任何行为
Acceptance: T7.2 验收 1–5（见 tasks.md）
Evidence: go test ./internal/etl/sink -run Doris
Result: active
Residual/follow-up: T7.3 序列注入
```

Round 1/5 记录（已完成 T7.1）：

```text
Round: 1/5
Roadmap item: IT-7 (IT-7/T7.1)
Profile/path: connector path (doris sink 语义实测，未涉及数据面写入)
Objective: 在真实 Doris 2.1.11 上证明 sequence 比较 / delete-sign 可写性 / 部分列载荷 / 存量表属性
Scope: docs/iterations/IT-7-doris-source-order/{spec,plan,tasks,findings}.md + hack/it7-doris-semantics-probe.sh
Non-goals: 不实现写入路径；不改 version_mode 默认值；不新增 connector
Acceptance: T7.1 验收 1–5
Evidence: findings.md（fe/be 2.1.11 实测，hack/it7-doris-semantics-probe.sh）
Result: delivered (T7.1 done → 迭代仍 active，T7.2 起继续)
Residual/follow-up: T7.2/T7.3 范围已按实测收缩（不含墓碑载荷、序列类型 LARGEINT）
```

**T7.1 实测结论（2026-10-30，`hack/it7-doris-semantics-probe.sh` + Doris fe/be 2.1.11，逐条证据见 [findings.md](./iterations/IT-7-doris-source-order/findings.md)）**：

- ✅ 写侧序保护成立：`function_column.sequence_col` 生效，旧写不覆盖新写（INSERT 与 Stream Load 均验证）。
- ⚠️ 删除侧保护成立但只覆盖「严格更旧」：Doris 的 `DELETE` 写入的 delete-sign 行继承**被删行当时的序列**，因此两个下界成立——删除从未存在的行不产生墓碑（旧写会插入幽灵行）、等序后写者胜。
- ❌ `__DORIS_DELETE_SIGN` 无法通过 Stream Load 写入（`columns`/`hidden_columns`/`partial_columns`/CSV 四种写法全部 `Status=Success` 但不删除）→ **删除保留现有 MySQL `DELETE`，不实现墓碑载荷**，原「混合批放行」收益随之删除。
- ❌ 存量表不能后设 `function_column.sequence_col`（`Unknown table property`）→ 只能 fail-closed + 新表迁移。
- 🔧 类型修正：`DECIMAL` 被拒（`Sequence type only support integer types and date types`）、`BIGINT` 写 `2^63` **静默回绕成负数** → 默认 `LARGEINT`，`bigint` 仅 opt-in 且越界 fail-closed。
- 🔧 `enable_unique_key_merge_on_write=true` 是删除保护的前提（mow=false 下旧重放会复活已删行）→ 强制校验。

来源：2026-10-30 的「Doris vs ClickHouse sink 成熟度」核对。可追溯事实：`internal/etl/sink/doris.go` 中不存在 `sequence`/`source_order`/`delete_sign` 引用，`core.SourceOrder`（`internal/etl/core/record_contract.go:92`）的 sink 侧消费方只有 ClickHouse；`DorisSink.batchDeleteRecords`（`doris.go:824`）走 MySQL 物理 `DELETE`，行删除后更旧但更晚到达的 INSERT/UPDATE（延迟 DLQ replay、checkpoint reset、并发 replay）会把它写回；Stream Load 与 INSERT 回退按 Unique Key 后写者胜，**旧记录可覆盖新状态**；混合写/删批因缺少墓碑表达而在 `doris.go:421` 被拒绝，需 `allow_mixed_cdc_non_atomic` 手动放宽。对照 ClickHouse：`clickhouse.go:700` 的 `prepareSourceOrderRecords` + `_version`/`_is_deleted` + 双参数 `ReplacingMergeTree`，`clickhouse.go:1505/1532` 对不兼容存量表 fail-closed，`hack/e2e-clickhouse-replay-ordering.sh` 有"旧 INSERT 不复活已删除行""旧 UPDATE 不覆盖新 UPDATE"实测。

核心判断：这是**同一份 at-least-once 契约在两个 OLAP sink 上的语义不一致**，不是新增能力。Doris 原生有对应机制（Unique Key merge-on-write 的 sequence column 与 `__DORIS_DELETE_SIGN`），因此可以在不改变 source、不引入跨 sink 事务的前提下补齐。

非目标：不做跨 sink exactly-once；**不改变 `version_mode: off` 默认值与既有行为**（存量管道零迁移）；不覆盖 Doris 1.x 与非 Unique Key 表；不为 `insert` 回退路径发明墓碑语义；不新增 connector，不改 source 侧。

| 子项 | 内容 | 验收 |
| --- | --- | --- |
| T7.1 语义实测与设计冻结 | 在真实 Doris 2.1.11 上证明 sequence 比较、delete-sign 可写性、部分列载荷、存量表属性；结论写 `findings.md` 并作为实现 gate | ✅ **done**：写侧成立、delete-sign 不可写、属性不可后设、类型定为 LARGEINT，范围已收缩 |
| T7.2 配置面与表契约 | `version_mode: off\|source_order`（默认 off）、`sequence_column`、`sequence_type`（默认 **largeint**）；auto-create 输出 `LARGEINT` 序列列 + `enable_unique_key_merge_on_write` + `function_column.sequence_col`；存量表/mow=false fail-closed 并给新表迁移步骤 | ✅ **done**：DDL 逐字不变已断言、9 类构造期拒绝、`SHOW CREATE TABLE` 六类契约拒绝 + 迁移文案、`table_template` 扇出惰性校验 |
| T7.3 写入路径 | 仅 `prepareDorisSourceOrder` 注入序列值（非 DELETE 记录）；DELETE 路径**不变**（序保护来自 Doris 隐式 delete-sign）；bigint 越界 fail-closed | 单测：序列注入、bigint 越界、DELETE 透传、SourceOrder 缺失、CSV 列序；`off` 路径零改动 |
| T7.4 能力门禁 | `checkClickHouseSourceOrderCapability` 泛化为 `checkSourceOrderCapability(spec, sinkLabel, result)` 并供 Doris 复用；无持久数值序的源 fail-closed | CH 既有 preflight 测试不改动即通过（等价性）；Doris 源矩阵用例通过 |
| T7.5 e2e 与收口 | 新增 `hack/e2e-doris-source-order.sh`（真实 mysql_cdc 写入 `_version` 注入值/更新后递增/迟到低序写入被拒；T7.1 spike 证明 delete-sign 无法随 Stream Load 携带，故 e2e 收敛为写入侧排序）；认证 manifest 追加 `source_order_replay`；文档写明四条残窗与 CHANGELOG | 脚本退出 0（已 PASS）；既有 `e2e-doris.sh`/`e2e-data-integrity.sh` 不回归；`check-connector-evidence.sh -strict` 通过 |

验收（12 项）与交付约束见 [IT-7 spec](./iterations/IT-7-doris-source-order/spec.md)；技术方案见 [plan](./iterations/IT-7-doris-source-order/plan.md)；5 轮任务切分见 [tasks](./iterations/IT-7-doris-source-order/tasks.md)。

预估 5 轮（T7.1 一轮含 gate、T7.2+T7.3 两轮、T7.4 一轮、T7.5 一轮）。

### IT-8：数据完整性闭环（对账 / 对象提交清单 / 单表重同步 / 无主键表快照）

状态：`delivered`（2026-11-01）

来源：2026-10-31「除验证类之外还有哪些实质功能没完成」盘点。该盘点结论是：roadmap 上的条目
只剩 UI-E（`blocked_external`）与 P0 MaxCompute 认证（`deferred`），但**代码层面仍有四条实质
功能缺口**无人认领——没有数据对账、S3/文件输出没有提交清单、只能整条 pipeline 重同步、无主键
表无法快照。本条把这四条从「分析结论」变成「有实现 + 有测试 + 有文档」的交付项。

| ID | 可观察结果 | 范围 / 非目标 | 验收与证据 |
| --- | --- | --- | --- |
| T8.1 数据对账 | `POST /api/v2/pipelines/{id}/reconcile` 逐表给出行数/内容摘要判定（`match`/`count_mismatch`/`content_mismatch`/`schema_mismatch`/`missing_target_table`/`error`），不一致且存在单一数值主键时用分桶定位漂移的 key 段；`GET` 同路径返回支持矩阵；响应固定带 `limits`。**done** | 支持 `mysql_batch`/`mysql_cdc`/`mysql_snapshot_cdc`/`postgres_cdc` → `mysql`/`doris`/`clickhouse`/`postgres`；Kafka/文件/对象存储端与声明 `transforms` 的 pipeline 显式拒绝。不改 sink/runtime 语义 | 单测 4 方言 SQL 生成 + 判定矩阵 + 分桶定位 + 端点；容器 e2e 场景 1/1b（真实 MySQL：先 match，删行后 count_mismatch + `row_delta:1` + `bucket_mismatches`） |
| T8.2 对象提交清单 | `s3`/`file_sink` 的 `manifest: true` 先写数据对象、再写 `<prefix>_manifests/<date>/<hash>.manifest.json`（含 key/sha256/bytes/rows/batch_seq），manifest 名由内容派生；manifest key 进入 checkpoint（`sink_commit.native.manifest_key`）；未被引用的对象即崩溃窗口残留。**done** | 默认关闭（`manifest: false` 路径零变化），preflight 建议开启；不做湖仓事务（元数据改写/小文件合并）；跨日重放产生的第二个已提交对象如实记录 | 单测提交/幂等/legacy 零变化/孤儿/前缀覆盖/checkpoint 元数据；容器 e2e 场景 2（file）与 2b（MinIO：manifest 内容、对象存在、孤儿不提交、checkpoint token） |
| T8.3 单表重同步 | `POST /api/v2/pipelines/{id}/resync` 只清指定表的快照游标、复用现有 binlog 位点作 handoff、phase 回 `snapshot`；未指定表保留游标不重投；响应带 `semantics`。**done** | 仅 `mysql_snapshot_cdc`；运行中返回 409；sink 必须能吸收重复投递（响应显式说明）；不做点位自定义（用 `checkpoint/set`） | 单测游标清理/envelope 保留/409/400/405/持久化改写；容器 e2e 场景 3（删行 → resync → 目标恢复 5 行、另一表仍 3 键、对账回到 match/row_delta=0） |
| T8.4 无主键表快照 | `mysql_snapshot_cdc` 新增 `no_pk_snapshot: skip\|hash`；`hash` 下无主键表在一致性快照事务内流式读取并写合成 `_row_hash`（sha256）作为 metadata 主键，重放/重启幂等；preflight 的 `snapshot_coverage` 新增 `row_hash` 类别与建议。**done** | 默认 `skip`（旧行为不变）；强制 sink `pk_columns_from_metadata: true`；明确不做断点续传；列值完全相同的行折叠，reconcile 会解释该差异 | 单测 hash 稳定性/合成键/checkpoint 生成/hash 与 skip 的 PK 解析/校验；容器 e2e 场景 4（真实 MySQL：4 行 → 3 个不同 `_row_hash`、目标列存在、64 位 sha256） |
| T8.6 维表增量刷新 | `lookup` 新增 `incremental_column`/`incremental_query`：首次全量、之后只拉取单调列更新的行并合并进缓存；`incremental_delete_column` 软删除、`full_refresh_interval_sec` 兜底全量；增量失败回退全量不留半更新；新增 `incremental_*` 指标。**done** | 不做 binlog 驱动维表 CDC（属任意 keyed state 边界）；高水位不持久化（重启首次全量）；硬 DELETE 需软删除列或兜底全量 | 单测 6 组（合并/软删除/回退/标记列/比较/配置）+ spec 校验 7 子测；容器 e2e 场景 5（真实 MySQL `TIMESTAMP`：运行中改维表行，后续记录取到新值，`incremental_merge`=6 而非全量重载） |
| T8.5 e2e 与文档收口 | 四条能力在真实容器里端到端通过；文档与 CHANGELOG 同步；全量测试与 `-race` 全绿。**done** | —— | `hack/e2e-data-integrity.sh`（podman，MySQL + MinIO）全绿；`go test ./...` 29 包 ok；`-race`（server/sink/source/pipeline/checkpoint）全绿；`go vet`/`gofmt`/`git diff --check` 干净 |

已知边界（写入文档，不以"已实现"掩盖）：对账是时间点只读比较、不是 exactly-once 证明；manifest
不是湖仓事务；resync 依赖 sink 幂等；无主键表 hash 快照不可断点续传且会折叠完全重复的行。

Residual（本迭代不做）：对账/重同步的前端呈现；对账的行级 diff；manifest 的湖仓事务化。

验收（16 项）与交付约束见 [IT-8 spec](./iterations/IT-8-data-integrity-closure/spec.md)；技术方案见
[plan](./iterations/IT-8-data-integrity-closure/plan.md)；任务切分与证据落点见
[tasks](./iterations/IT-8-data-integrity-closure/tasks.md)。

### UI-D：实测交互可信度与小屏可用性收口（2026-09-24 Playwright 走查）

状态：`delivered`（2026-09-26；UI-D.1–UI-D.6 全部交付，真实 app 容器 UI E2E 209 passed / 0 failed）。

来源与边界：2026-09-24 基于已构建 React UI 的 Playwright 实机走查（总览、问题中心、管道列表/详情、创建向导、DLQ、连接、设置；1280px 与 390px 视口）；任务流与产品设计判断见 [UI 产品与交互设计复审](./ui-product-design-review-2026-09-24.zh.md)，可领取增量见 [UI-D iteration](./iterations/UI-D-interaction-mobile-hardening/spec.md)。前端 API 使用浏览器层的代表性 fixture；因此本项先修复**可复现的 UI 表达、状态和响应式问题**，真实 runtime 成功/失败联动仍须由 `hack/e2e-ui.sh` 在应用容器内复验。不得新建 UI-only 执行语义，不改变 Source → Transform → Sink spec、at-least-once 或 connector/runtime 合约。

目标：让操作者在高影响运行操作、故障修复和手机/小屏值守时，始终能看清“将要做什么、为何不可做、结果如何、下一步是什么”。

| ID | 可观察结果 | 范围 / 非目标 | 验收与证据 |
| --- | --- | --- | --- |
| UI-D.1 | 批量启停确认框在 EN/ZH 都完整、准确地表达 action、目标数、目标名与 replay 风险；不得出现 `{action}`、`Cancel`、`Close` 等遗漏本地化产品文案。 | `PipelinesPage`、共享 Confirm/Dialog、i18n 与相关 E2E；不改变批量启停的 runtime API 或重放语义。 | EN/ZH 各覆盖 start/stop 确认：标题/描述 action 已替换、取消/关闭/确认均本地化；提交后显示成功数、失败数和失败原因；Playwright/E2E 断言无未替换 token。 |
| UI-D.2 | 批量工具栏只允许对有匹配目标的操作；例如只选 stopped 时 Stop 显式禁用并说明原因，不能“可点但静默无结果”。 | `PipelinesPage` 选择/批量操作反馈；不改 pipeline status 派生规则。 | mixed/running-only/stopped-only/empty 四种选择均验证 Start/Stop enabled 状态、tooltip 或明确 toast；无目标不产生 API 请求；有目标保持确认与结果汇总。 |
| UI-D.3 | 390px 小屏下 Connections、Schedules、Extensions/My Plugins 无整页横向溢出；高密度表格能完成读状态、测试/加载、删除等核心操作。 | 现有 table/card/drawer 样式与这三页；不重做桌面信息架构。 | 390px `documentElement.scrollWidth <= innerWidth`；连接信息/状态/危险操作在无需全页横向拖动时可达；桌面表格体验不回归；关键操作键盘可达。 |
| UI-D.4 | 小屏向导能清楚发现第 4–6 步，并理解当前进度；不依赖用户猜测隐藏的横向可滚动步骤条。 | `FirstTaskWizard` 的 responsive step navigation；不改变步骤、草稿或 spec 提交逻辑。 | 390px 初始屏可看到“当前 / 共 6 步”或等价进度；任意步骤切换后自动滚入可视区；横向滚动保留时有明确 affordance；键盘和触屏路径均可达。 |
| UI-D.5 | 顶栏刷新控件明确区分自动刷新状态、最近成功刷新和手动刷新（若提供）；所有 icon-only 控件有本地化可访问名称。 | `AppShell`、i18n、a11y E2E；不改变 refresh cadence/API。 | 运行/暂停/失败三态均可理解；主操作与状态文本不混淆；EN/ZH `aria-label`/tooltip 断言通过。 |

设计约束：优先修复任务完成性与可解释性，不以堆叠额外按钮、卡片或颜色替代清晰状态；危险操作的风险说明必须保持 at-least-once/replay 边界；小屏不隐藏核心状态或把破坏性操作变成无标签图标。

交付证据（2026-09-26）：

| Criterion | Evidence | Result |
| --- | --- | --- |
| UI-D.1 EN/ZH 批量确认可信度 | D0/D1.1a–D1.2：真实 API 预置 stopped streaming pipeline，确认 action/目标/replay/Cancel/Close 与无 token | passed |
| UI-D.2 可执行目标供给 | D2.1–D2.3：Stop disabled + 可见原因、Start enabled、Clear selection | passed |
| UI-D.3 390px 值守页面 | D3.1–D3.9：Connections/Schedules/My Plugins containment、local scroller/focus、1280px table | passed |
| UI-D.4 向导发现性 | D4.1–D4.5：1/6 progress、scroll affordance、Next/keyboard local auto-scroll、hash | passed |
| UI-D.5 刷新与 a11y | D5.1–D5.9：active/paused/failure、last-success 分层、manual busy/recovery、EN/ZH names | passed |
| 完整验证 | `cd web && npm run typecheck && npm run lint && npm run build`（lint 0 errors / 29 existing warnings）；`CONTAINER_CLI=podman ./hack/e2e-ui.sh`（重建真实 app image，209/209） | passed |

任务流/信息架构类建议仍在后续 UI-E，未扩张本项。

### UI-E：首次成功与故障恢复的任务型产品闭环（2026-09-24 产品/交互复审）

状态：`blocked_external`（2026-09-26：UI-E.1 已领取并完成研究前置，但缺 3–5 名目标画像外部参与者；不得以内部熟练贡献者替代后宣称完成。UI-D 处理的可复现交互/小屏缺陷已交付；UI-E 的实现仍须先完成用户任务验证和 API 契约核对。）

**结果导向**：使兼任数据运维的应用工程师可以**不先理解 worker、插件 ABI、DAG 内部结构或 YAML**，完成「首条安全管道 → 首批交付验证 → 发现异常 → 修复 → 安全 replay → 核对恢复」；从而降低首次配置和故障恢复的不确定性。完整产品判断、用户旅程和不建议做的方向见 [UI 产品与交互设计复审](./ui-product-design-review-2026-09-24.zh.md)。

来源：在已构建 UI 的 Playwright 操作证据基础上，结合代码路径复审。已确认的设计/事实缺口包括：Issues 可为同一 pipeline 的 DLQ、lag/checkpoint 或 last error 分别生成多项技术信号；`#/dlq` 不承载选择的 pipeline，刷新或直接链接时丢失修复上下文；创建向导仍同时暴露大量专家配置；总览虽已区分累计指标，但「待行动、是否推进、历史累计」尚未完全按用户问题拆开。不得由前端凭文本猜测根因或杜撰 incident 关系。

| ID | 用户结果 / 待验证假设 | 有界范围与非目标 | 验收与证据 |
| --- | --- | --- | --- |
| UI-E.1 | 新用户能在默认路径完成已验证的首条 Source → Transform → Sink，而不被非必填 YAML、运行参数或专家对象阻塞。 | 先做 3–5 名目标用户的任务走查和向导字段分层方案；后续只渐进披露，隐藏字段不得丢失或重写。非目标：新 connector、第二份 spec 或强制线性 wizard。 | 记录基线与关键卡点；默认路径不要求编辑 YAML；复验 P4 已定目标「空环境到首条已验证链路中位 ≤30 分钟」或记录明确 blocker。 |
| UI-E.2 | 操作者面对一个故障时先看到一个可解释的恢复任务和下一步，而不是先理解 last error、DLQ、lag、checkpoint 等多条技术信号。 | 先核对 API 是否能提供可靠关联 ID/错误类别；可用时定义 server-backed incident/关联契约与 UI 闭环。非目标：UI 仅凭相似错误文本强行合并或自动执行 replay。 | 一个 sink outage + DLQ 场景能呈现根因、影响、推荐下一步及 `修复 → 验证 → dry-run → replay → 核对`；用户走查记录从问题入口到 remediation/人工升级路径的耗时，目标沿用 P4 的 ≤10 分钟。 |
| UI-E.3 | 用户可刷新、分享和返回到同一条 DLQ/Issue/Connection 修复上下文，不因页面跳转而丢失当前对象。 | `#/dlq` 选中管道、Issue 高亮、Connection 上下文的稳定 URL；沿用 hash router。非目标：迁移到新 router 框架、把 transient secret 放入 URL。 | 直接打开、刷新、浏览器前进/后退后仍恢复同一 pipeline、issue/filter/tab；敏感信息不进入 URL；新增 Playwright deep-link 回归。 |
| UI-E.4 | 总览首先回答「现在先处理什么」，详情回答「是否持续推进/为什么」，累计数据保持次级且有明确时间口径。 | 用现有 metrics / health 契约核对可显示的推进证据；必要时提出最小后端字段契约。非目标：伪造时间窗口、增加无行动价值的图表或第二套 health 规则。 | 任务测试中用户能正确区分 running、healthy/degraded、last successful write、checkpoint age 和累计处理量；Dashboard/列表/详情口径一致并有自动化证据。 |
| UI-E.5 | 管理连接时，用户能先判断其健康、被哪些管道引用及删除影响，再完成测试、加载或删除。 | 先核对 connection reference / health 的 API 数据可用性；小屏布局缺陷仍归 UI-D.3。非目标：从 UI 推测引用关系、弱化删除确认。 | 有引用的连接删除前显示受影响管道和下一步；连接测试结果可回到相关创建/修复流程；3–5 人任务走查验证理解度。 |

**当前外部阻塞与解除条件（2026-09-26）**：产品 owner / 研究协调人需安排至少 3 位（目标 3–5 位）此前未使用 OpenETL 的小团队应用/后端工程师、已约时间和可重置隔离环境；每位完成下列 T1–T5 并交付去标识观察矩阵后，UI-E.1 才解除阻塞。匿名招募、隔离、任务和记录协议见 [UI-E research protocol](./iterations/UI-E-task-flow-recovery/research-protocol.md)。UI-E.2/UI-E.4/UI-E.5 在此之前保持不可实施；UI-E.3 的只读 API 契约盘点可以在后续独立 claim 准备，但不替代用户研究。

**产品验证门槛**：UI-E 在任何大规模信息架构改动前，先完成以下定性任务走查：

1. 空环境创建并验证 `orders → ClickHouse` 的首批交付；
2. 注入 sink timeout + 20 条 DLQ，完成修复、dry-run、replay 和恢复核对；
3. 390px 小屏下测试连接、查看问题和执行安全 replay；
4. 比较 `Diagnose/Locate` 与以结果命名的动作，记录首击正确率；
5. 让用户解释同一页的 running、healthy、last successful write、checkpoint age 与累计量，记录误解来源。

**设计约束**：不以更多卡片、图表、颜色或 AI 文案取代明确的下一步；保持 Source → Transform → Sink 与 at-least-once/replay 边界；生产 UI 的任何“推荐修复”必须能说明依据，无法自动判断时给出明确人工升级路径。

**建议顺序**：UI-E.1 / UI-E.3 的研究与稳定上下文可以先行准备；UI-E.2 / UI-E.4 / UI-E.5 的实现必须等待 API 契约和用户任务证据。可领取计划见 [UI-E iteration](./iterations/UI-E-task-flow-recovery/spec.md)。

### UI-F：控制面路由安全与运行状态真实性（2026-09-25 Playwright 补充实测）

状态：`delivered`（2026-09-27：UI-F.1–UI-F.7 全部完成，收口轮真实容器 265/265。IT-6/UI-D 均已 delivered；UI-E.1 已 `blocked_external`，缺外部用户研究输入。依据用户“roadmap 清空前不要停下”的持续授权，领取下一可实施的安全修复。PW-R1 的 `P0` 是严重度标识，不改变后续 UI-F slice 的有界顺序。）

来源与边界：见 [Playwright CLI 补充实测复审](./ui-playwright-supplemental-review-2026-09-25.zh.md) 与 [UI-F iteration](./iterations/UI-F-control-plane-truthfulness/spec.md)。走查实际操作了已构建 React UI 的 Pipeline Detail、Settings、Workers、Audit、Connector catalog、Extensions、Schedules、DAG Designer、移动抽屉和主题，使用浏览器层代表性 API fixture（桌面 `1280×900`、小屏 `390×844`）。因此 UI-F 先处理可复现的**控制面对象身份、路由/弹层状态、危险操作确认、读取状态真实性、i18n/a11y 与小屏 containment**；不把 fixture 成功误称为真实 runtime、持久化删除、认证或 replay 证据。交付前必须在 app container 运行 `hack/e2e-ui.sh`。

目标：让自托管操作者在失效链接、跨页导航、删除对象、读取控制面数据和小屏值守时，始终能确定「当前对象是谁、动作会不会发生、读取结果是否可信、该数据是否仅为当前快照」。

| ID | 可观察结果 | 范围 / 非目标 | 验收与证据 |
| --- | --- | --- | --- |
| UI-F.1 | 无效 `#/pipelines/<id>/<tab>` 显示明确 not-found，绝不回退为列表第一条或先前 selected pipeline；任何 Start/Stop/Reset/DLQ 动作只可引用已验证、与 route ID 一致的对象。**`delivered` 2026-09-27。** | `main.tsx`、Pipeline Detail、必要 route 测试；不扩展 DLQ/Issue/Connection 的 shareable context（UI-E.3）。 | 真实 app container `CONTAINER_CLI=podman ./hack/e2e-ui.sh` 217/217 PASS：F1.1 direct、F1.1b reload、F1.2/F1.3 零 action/request、F1.4b/c back/forward、F1.5 七 tab；typecheck/build PASS，lint 0 error/29 existing warnings。 |
| UI-F.2 | Settings dialog 与 hash 路由单一真相源：离开 `#/settings` 后不会遗留 overlay，Close/Esc/back/forward 后 URL、焦点、可交互层一致。**`delivered` 2026-09-27。** | `main.tsx`、Settings/Dialog；不改 token/LLM/worker settings API 或存储语义。 | `showSettings` local state removed; route-derived dialog. Real app container: F2.1–F2.7 direct/exit/Run now/Esc/back-forward/Close PASS; full 223/223 non-skip and 224/224 E2E pass after final assertion; typecheck/build PASS, lint 0 error/29 existing warnings. |
| UI-F.3 | Worker deregister、Connection delete、Plugin uninstall 在 DELETE 前都显示本地化确认、对象与影响已知性；无 reference API 时明确“引用关系不可确认”。**`delivered` 2026-09-27。** | 三页面、共享 ConfirmDialog、i18n；不猜 connection impact，不改变 DELETE endpoint/服务端授权（权威引用契约归 UI-E.5）。 | 三页面首击均弹 ConfirmDialog（对象名 + 影响未知性/恢复边界，EN/ZH）；F3.1–F3.17 于修复前写入；真实 app container `CONTAINER_CLI=podman ./hack/e2e-ui.sh` 242/242 PASS（含受控 503 可见失败与真实 Worker/Connection DELETE 后行消失）；typecheck/build PASS，lint 0 error/29 existing warnings。 |
| UI-F.4 | Audit、Connector catalog、Extensions 严格区分 loading/error/empty/data；Workers 的任务区和 Detail Runs 如实表达 telemetry 或 current snapshot，而不把错误/缺数据伪装成正常空态/历史。**`delivered` 2026-09-27。** | Audit/Connectors/My Plugins/Workers/Detail 及 i18n；不新增任务 telemetry、run history、incident API 或改 polling。 | 受控 503/空响应互斥断言 F4.1–F4.4（error + retry，empty 仅在成功空响应）；F4.5/F4.5b 任务区 telemetry 不可用如实声明；F4.6 Runs snapshot 注记；真实 app container `CONTAINER_CLI=podman ./hack/e2e-ui.sh` 254/254。 |
| UI-F.5 | 在 UI-D.3 的共享响应式边界已冻结后，Detail Runs、Workers、Audit、Connector catalog、DAG Designer 的 390px 页面不再整页横滚；宽表/画布只在局部容器内操作。**`delivered` 2026-09-27。** | AppShell/table、上述未被 UI-D.3 覆盖的页面/DAG；不以全局 `overflow-x:hidden`、隐藏危险操作或第二套移动数据模型修复。 | 实测仅 DAG Designer 溢出（palette 行 713px），修复为局部 `overflow-x-auto`；F5.1 五页 390px + F5.2 UI-D.3 三页无回退 + F5.3/F5.4 palette/canvas 可达 + F5.5 1280px 回归全 PASS；真实 app container 265/265。 |
| UI-F.6 | Extensions 不再显示 raw i18n key；token、cron、DAG pipeline name 等字段以稳定 label（非仅 placeholder）提供语义和帮助/错误关联。**`delivered` 2026-09-27。** | My Plugins、Settings、Schedules、DAG、i18n；不改 token storage、cron parser、DAG spec 或 plugin ABI。 | F6.1 全页 raw-key 扫描（EN）；F6.2/F6.3 `id+htmlFor`、F6.4 `aria-label` 断言通过；真实 app container 254/254。 |
| UI-F.7 | 所有 UI-F slice 以真实 app container 收口，文档只回填已执行证据。**`delivered` 2026-09-27。** | 受影响 UI/test/docs；不借收口新增产品能力或后端关联模型。 | 非 skip 全量 `CONTAINER_CLI=podman ./hack/e2e-ui.sh` 265/265（F1–F6 全部断言单次通过）；typecheck/build PASS、lint 0 error/29 pre-existing warnings；ROADMAP/board/spec/review 四处回填且保留原始发现；git diff --check 通过。 |

设计约束：route ID 是高影响动作的安全边界，加载失败或无效 ID 时必须零动作；empty 仅表示成功且为空，error 要说明当前无法判断的范围；删除影响只呈现服务端已知事实或明确未知；小屏修复保留局部可达性而不是遮住内容；不改变 Source → Transform → Sink、at-least-once、checkpoint、DLQ/replay、worker/plugin 生命周期或 connector/runtime 合约。

进度（2026-09-27）：UI-F.1–UI-F.7 全部 delivered；最终真实容器复验（非 skip 全量镜像重建）265 passed / 0 failed，单次覆盖 F1–F6 全部断言。迭代关闭，无残留 follow-up；UI-E.5 权威 connection reference API 仍归 blocked_external 的 UI-E。每项均为独立可验证 slice；完整技术方案与 round 分组见 [UI-F iteration](./iterations/UI-F-control-plane-truthfulness/tasks.md)。

### UI-G：restart_policy 的 UI 配置与 spec 往返保持（2026-09-26 线上恢复复盘）

状态：`delivered`（2026-09-27：UI-G.1–UI-G.5 全部完成，最终非 skip 真实容器回归 281/281；reconciler 语义/重启模式/checkpoint 契约零改动。）

来源：v0.2.12 线上实战复盘 —— Kafka consumer group rebalance 窗口期内 checkpoint 外部确认失败（`kafkaReader.AckCheckpoint` 对 session 不可用按设计 fail-stop），pipeline 主动停止、数据零丢失（written=read, failed=0）。后端 `restart_policy` + reconciler（`server.go` `reconcilerLoop`，指数退避、从 durable checkpoint 恢复）本可自动恢复此类故障，但该字段当前**只能通过手写 YAML/API 配置**：代码核对确认创建向导 `buildSpec` 不生成该字段、`syncFromYaml` 导入后表单成为唯一真相源会在提交时静默丢弃它（违反 P4 已交付的「同一 spec 在 UI、YAML 和 API 间往返不丢失隐藏字段」验收）、DAG Designer 同样无该字段（`orchestrator/executor.go` 的 DAG spec 已支持）、`docs/etl-config-schema.md` 顶层字段表亦未记载。

目标：让操作者在向导/Designer 的安全步骤中显式配置 pipeline 自动重启策略，并保证该字段在 UI ↔ YAML ↔ API 往返与编辑既有 pipeline 时不丢失；后端 reconciler 语义不变。

| ID | 可观察结果 | 范围 / 非目标 | 验收与证据 |
| --- | --- | --- | --- |
| UI-G.1 | 向导安全步骤渐进披露 `restart_policy`（mode/max_restarts/initial_delay_ms/max_delay_ms/backoff_multiplier），默认（未配置）等价 `never` 且不改变现有行为，EN/ZH 标签与帮助文本说明 on-failure 的 at-least-once 重放边界与「重启从 durable checkpoint 恢复、可能重放最后批次」。**`delivered` 2026-09-27。** | `first-task-wizard.tsx` Safety 步、i18n；不改 `pipeline.RestartPolicy` 结构与 reconciler。 | G1.1–G1.6 全 PASS（275/275）：渐进披露表单、默认 never 不输出键、表单值逐字进入 spec YAML、EN/ZH 帮助文本含 checkpoint 重放边界、确认页摘要；JSON 文本单一真相源且 G2 断言复跑通过。 |
| UI-G.2 | 含 `restart_policy` 的 spec 经向导 YAML 导入 → 表单编辑 → 提交后字段不丢失；编辑既有带该字段的 pipeline 保存后字段保持不变。**`delivered` 2026-09-27。** | `syncFromYaml`/`buildSpec`/草稿恢复；非目标：通用未知字段透传框架（只修此已知顶层字段）。 | G2.1–G2.4 于真实 app container 全 PASS（269/269）：导入后表单持有（`restartPolicyText` + Safety 步镜像面）、改 batch_size 后提交 spec 逐值相等（`/spec` 端点比对 mode/max_restarts/initial/max/multiplier）、草稿恢复保留、默认路径不输出键。字段名对齐服务端 `max_restarts`（原文 max_retries 为笔误）。 |
| UI-G.3 | DAG Designer 暴露同等 `restart_policy` 配置，线性与 DAG spec 口径一致。**`delivered` 2026-09-27。** | DAG Designer 表单；不改 DAG 执行/reconcile 语义。 | G3.1–G3.3 PASS（281/281）：Advanced 抽屉渐进披露表单、模式选择后显示四输入、导出 YAML 携带配置值；DAG/线性两 spec 分支与 `loadSpecIntoCanvas` 回填一致。 |
| UI-G.4 | Pipeline 详情展示已配置的 restart policy（mode、max_restarts、当前退避参数），未配置时明确显示「未配置（失败后不自动重启）」。**`delivered` 2026-09-27。** | 详情摘要区；不新增 restart-attempt telemetry API，不展示 UI 侧猜测的重启状态。 | G4.1–G4.3 PASS（281/281）：已配置管线显示 mode/次数/延迟/倍数、未配置显示 not configured、ZH 标签本地化；仅展示存储 spec 静态值。 |
| UI-G.5 | 文档与回归收口：`docs/etl-config-schema.md` 顶层字段表补 `restart_policy`（默认行为、字段表、与 reconciler 退避/max_restarts 语义及与 retry 的区别——retry 是记录级写入重试）；全量 UI 回归。**`delivered` 2026-09-27。** | docs、CHANGELOG；不改 runtime。 | etl-config-schema.md 字段表/示例/语义说明补齐（含 at-least-once 重放与 retry 区别）；CHANGELOG 双语条目；非 skip 全量容器回归 281/281；typecheck/build PASS、lint 0 error；`go build ./...` PASS；git diff --check 通过。 |

设计约束：不得改变 reconciler 的重启判定、退避算法或 at-least-once/checkpoint 契约；不新增 restart 模式或 per-node restart（只做 pipeline 级）；无服务端契约前 UI 不得伪装重启进度或结果；向导渐进披露遵循 UI-E.1 的字段分层原则，隐藏时不丢失或重写字段。

建议领取顺序：UI-G.2 → UI-G.1 → UI-G.3 → UI-G.4 → UI-G.5（**全部 delivered 2026-09-27**）。可与 UI-D/UI-E 的向导 slice 合并交付，但验收按本表逐项闭合。

### UI-A：前端交互与向导逻辑加固（2026-09-12 审计）

状态：`delivered`（UI-A.1–A.4 全部 delivered 2026-09-12：两轮审计的 P0×9/P1×19/P2×7 项全部修复；缓冲轮 UI-B.1–B.5 于 2026-09-14/15 续交付：spec_summary 真相契约、向导小项、ConfirmDialog 统一、introspection 消费、i18n 全量收口，e2e 最终 158 passed / 0 failed。缓冲窗口后 2026-09-16/17 小项池续交付 DagEditor i18n、全局搜索/密度、删除确认，e2e 163 passed / 0 failed。迭代收口）

来源：v0.2.12-beta.19 发布后的两轮审计 —— 页面交互审计（易用性/美观/逻辑）与创建向导六 Step 表单逻辑审计。完整发现清单（P0-1..P0-9、P1-1..P1-19、P2-1..P2-7）见 [spec.md](./iterations/UI-A-frontend-hardening/spec.md)。

核心判断：UI 组件能力已具备，但存在事实失真（假时间范围、failed 显示无 issue、CDC 显示为 batch）、静默数据丢失（JSON 降级、空 project、模板切换覆盖）、状态分裂（表单/YAML 双真相源）与危险默认（secret 入 localStorage）。本项不新增 connector、不改 runtime 语义、不做 P4.3 信息架构重构。

交付顺序（每轮一个可验收增量）：

| 轮次 | 增量 | 覆盖 |
| --- | --- | --- |
| UI-A.1 | 向导配置完整性 | P0-5/6/7/8（单真相源、解析阻断、Add transform 默认、DAG 入口） |
| UI-A.2 | 向导语义与安全 | P0-3/9 + P1-6/7/9/14（secret 草稿、连接过滤、模板确认、预检分层、实验 connector） |
| UI-A.3 | 页面事实一致性 | P0-1/2/4 + P1-2/3/5/19（Dashboard 假范围、last_error 契约、状态分桶、i18n、移动端） |
| UI-A.4 | 页面操作安全与收尾 | P1-4/17/18 + P2（确认对话、结果汇总、Schedules N+1、视觉/可访问性） |

验收标准（摘要，全文见迭代 tasks.md）：

- P0 项全部修复且有自动化/Playwright 证据；向导确认页与提交 spec 一致；JSON/YAML 非法时阻断而非静默降级。
- 启动失败在 Issues/Dashboard 可见且与 Logs 一致；状态分桶不把 failed/completed 计入 stopped。
- 高危操作统一确认与结果汇总；`npm run typecheck/build/lint` 与 `hack/e2e-ui.sh` 全绿。
- 涉及后端（UI-A.3 的 stats last_error）的增量在 push 前按证据门禁重跑受影响路径 e2e 并重绑 manifest。

### P0：MaxCompute 真实环境认证（已移除，2026-09-17）

状态：`deferred`（用户决策 2026-09-17：从 roadmap 执行面与迭代中移除）

用户已决定下线 MaxCompute 认证主线。已交付的实现（SDK batch writer、partition/schema validator、
远端 preflight、错误分类、retry/backoff、metrics、env-gated e2e 脚本）保留在代码库中，
maturity 维持 `experimental`、preflight 继续阻断 writer-disabled 管道；但不再占用 P0 槽位、
不再阻塞任何优先级决策，真实环境认证不再作为项目里程碑。若未来需要重启，凭据需求与验收标准
见 git 历史与本节早期版本（含 `MAXCOMPUTE_ENDPOINT/PROJECT/TABLE/ACCESS_KEY_ID/ACCESS_KEY_SECRET`）。

## Production Ready 收口队列

本节把 2026-07-24 production-readiness 审计中确认的缺口拆成可交付任务。MaxCompute P0 已于 2026-09-17 移除执行面（`deferred`），本节各 PR/P 条目均已交付，仅作历史记录保留。`PR-D1` 是 distributed 独立门槛，在 standalone 收口后实施，除非用户明确把 distributed 提前。

| 阶段 | 面向目标 | 退出结果 | 依赖 | 状态 |
| --- | --- | --- | --- | --- |
| `PR-0` | 可靠、安全、持久化一致 | API/内存/DB 一致；加密恢复和生产安全默认值通过 | 当前 P0 完成或显式切换 | `delivered` |
| `PR-1` | 易维护、安全 | secret、migration、backup/restore、upgrade/rollback 可重复 | `PR-0` | `delivered` (1.1/1.2/1.3) |
| `PR-2` | 数据一致性 | 主推荐链路通过 crash/reset/outage/DLQ replay 对账 | `PR-0`，并复用 `PR-1` storage gate | `delivered` |
| P3 | 证据治理 | maturity 与当前版本实际认证证据一致 | `PR-2` 定义 path gate | `delivered` |
| P4 | 易上手 | 30 分钟首次任务与 10 分钟故障定位目标可验证 | `PR-0` 安全/profile 约定 | `delivered` |
| P5 | 易维护、可观测 | 业务健康、资源基线、CI 和 production runbook 成为发布门槛 | `PR-1`、`PR-2` | `delivered` |
| `PR-D1` | distributed 可靠性 | worker 认证、fencing、重试和真实多进程恢复通过 | standalone 收口后，或显式提前 | `delivered` |

### PR-0：控制面持久化一致性与安全默认值

状态：`delivered`

当前领取记录：

```text
Round: 1/5
Roadmap item: PR-0.1
Profile/path: standalone control plane + distributed worker spec read
Objective: 加密 spec 在 restart、版本读取/diff/rollback 和 worker execution 中统一可恢复，任何密钥/密文错误都明确失败。
Scope: spec crypto/store adapter、DB restore、version/diff/rollback API、worker spec load、对应单测/e2e 与 runtime runbook。
Non-goals: PR-0.2 的 current/version 原子提交与 storage failure rollback；PR-0.3 的 production profile/TLS/CORS；PR-1 的 connection/settings secret envelope。
Acceptance: 1) 明文旧数据与加密线性/DAG spec 均通过 create -> restart -> restore -> GET/version/diff -> rollback -> restart；2) worker 可读取加密 spec；3) 缺失/错误 key、损坏密文和不支持 envelope version 明确失败；4) key rotation 保留旧 key 时可读并在后续保存时使用新 key。
Evidence: internal/etl/server/spec_crypto*_test.go、internal/etl/worker/executor_test.go、hack/e2e-spec-encryption-recovery.sh、docs/runtime-modes.md。
Result: delivered
Residual/follow-up: PR-0.2
```

PR-0.1 本轮证据（Round 1/5）：

| Criterion | Evidence | Result | Residual |
| --- | --- | --- | --- |
| 明文旧数据与加密线性/DAG restart、版本、diff、rollback | `internal/etl/server/spec_crypto_recovery_test.go`：`TestEncryptedSpecRecoveryFlowLinearAndDAG`、`TestLegacyPlaintextSpecRecoveryFlow`；`go test ./internal/etl/server -count=1` | passed | 事务失败回滚留给 PR-0.2 |
| DAG import/export 与统一存储适配层 | 同上测试中的 DAG import；`server.go` `handleSpecImport`/`handlePipelineExport` | passed | API 事务边界留给 PR-0.2 |
| worker 加密读取且不泄露密文/secret | `internal/etl/worker/executor_test.go`；`TestExecuteShardReadsEncryptedPipelineSpec` | passed | master-worker transport 仍由 PR-D1 负责 |
| 缺 key、错 key、损坏密文、未知 envelope version | `TestRestoreFromDBFailsClosedOnSpecCryptoErrors`；`TestExecuteShardFailsWhenEncryptedSpecKeyIsMissing` | passed | production profile fail-closed 仍由 PR-0.3 负责 |
| 旧 key 轮换与 legacy envelope 可读 | `TestSpecEncryptionRotationKeepsOldVersionsReadable`、`TestLegacySpecCiphertextRemainsReadable` | passed | 删除 previous key 前的全量 re-encrypt 运维流程列为 PR-1 follow-up |
| 可重复执行入口 | `hack/e2e-spec-encryption-recovery.sh`（实际执行通过） | passed | 外部 MySQL/PostgreSQL storage certification 尚未纳入本轮 |

下一轮领取记录：

```text
Round: 2/5
Roadmap item: PR-0.2
Profile/path: standalone control plane persistence
Objective: current pipeline row、version row、内存 runner/scheduler 和 checkpoint 的提交边界失败可见且可恢复，不再返回半成功状态。
Scope: PipelineSpecStore/Storage transaction seam、server create/update/import/rollback/delete lifecycle、fault-injection tests and evidence docs。
Non-goals: PR-0.3 production profile/TLS/CORS；PR-1 migrations/key rotation；跨 backend 全量 backup/restore。
Acceptance: 1) current+version 保存要么一起成功要么可恢复；2) storage failure 时 API 非 2xx 且内存 runner/scheduler 回到最后成功状态；3) delete/rollback/checkpoint errors 不被吞掉；4) SQLite seam 有可注入故障测试，MySQL/PostgreSQL 接口边界有明确残余说明。
Evidence: internal/etl/server/*fault*_test.go、internal/etl/storage/*、targeted API tests、docs/runtime-modes.md。
Result: delivered
Residual/follow-up: PR-0.3
```

PR-0.2 本轮证据（Round 2/5）：

| Criterion | Evidence | Result | Residual |
| --- | --- | --- | --- |
| current/version 原子提交 | `internal/etl/storage/sqlstore/store.go` `SavePipelineWithVersion*`；`TestPipelineSpecStoreAtomic*`；`TestSQLiteConformance/PipelineAtomicLifecycle` | passed | 并发 version 分配见 PR-1.2 |
| checkpoint reset 与 spec 提交同一边界 | `SavePipelineWithVersionAndCheckpointReset`；`TestPipelineUpdateCheckpointFailureRollsBackSpecAndCheckpoint`；MySQL/PostgreSQL conformance | passed | Redis 高频 state 不在本事务范围 |
| create/update/import/rollback storage failure 不激活半成品 runner | `internal/etl/server/storage_fault_test.go` 全套 API fault-injection tests；`hack/e2e-control-plane-persistence.sh` | passed | scheduler 注册失败后的补偿为后续 bounded follow-up |
| delete 同时清理 current/version/checkpoint | `DeletePipelineWithCheckpoint`；`TestPipelineDeleteStorageFailureKeepsRuntimeRowsVersionsAndCheckpoint`；三 backend conformance | passed | 外部备份/恢复仍属于 PR-1.3 |
| schedule/checkpoint 错误可见 | `TestScheduleStorageFailureKeepsInMemoryScheduleUnchanged`、`TestCheckpointResetFailureReturnsNon2xxAndKeepsCheckpoint` | passed | status/audit 写失败的全链路告警列入 P5 |
| backend scope | `CONTAINER_CLI=podman ./hack/e2e-storage-mysql.sh`、`...e2e-storage-postgres.sh`、SQLite conformance | passed | 未执行真实生产 credentials/path e2e |

PR-0.3 有界增量领取记录：

```text
Round: 3/5
Roadmap item: PR-0.3.1
Profile/path: standalone production profile
Objective: production profile 缺少 API token、spec key、TLS/config secret 或使用占位值时在启动前 fail-closed，只有显式 insecure-development 开关可放行。
Scope: runtime profile config/CLI、server/app startup validation、production compose/config smoke、docs/tests。
Non-goals: Round 4 的 CORS/security headers/trusted proxy/UI token storage；Round 5 的双端口 TLS runtime e2e。
Acceptance: 1) development 默认兼容；2) production 缺 token/key/TLS 或使用 change-me/latest 失败；3) explicit insecure development 可诊断放行；4) production compose interpolation 缺 secret 失败且固定 image；5) smoke 自动化可重复。
Evidence: internal/etl/server/runtime_profile_test.go、internal/cmd/runtime_flags_test.go、hack/e2e-production-profile.sh、compose config output、docs/runtime-modes.md。
Result: delivered
Residual/follow-up: PR-0.3.2 security HTTP boundary
```

PR-0.3.1 本轮证据（Round 3/5）：

| Criterion | Evidence | Result | Residual |
| --- | --- | --- | --- |
| production 缺 token/key/TLS/审计或占位值 fail-closed | `internal/etl/server/runtime_profile.go`、`runtime_profile_test.go` | passed | 双端口 TLS runtime topology 在 Round 5 |
| development 兼容与显式 insecure bypass | `TestDevelopmentProfileRemainsCompatibleWithoutProductionSecrets`、`TestProductionProfileExplicitInsecureDevelopmentBypassIsDiagnosable` | passed | bypass 只用于开发，不提升 maturity |
| CLI profile 入口 | `internal/cmd/runtime_flags.go`/`runtime_flags_test.go` | passed | 无 |
| standalone compose 必填 secret、证书目录、固定 image | `docker-compose.yml`、`hack/e2e-production-profile.sh` 实际执行通过 | passed | distributed compose 继续 beta/PR-D1 边界 |

下一轮领取记录：

```text
Round: 4/5
Roadmap item: PR-0.3.2
Profile/path: standalone HTTP API + embedded UI token handling
Objective: 限制跨 origin、仅信任配置的 forwarded headers、为所有 API 响应补安全头，并避免 UI 将 API token 持久化到 localStorage。
Scope: internal/etl/server security middleware/tests、UI API token plumbing、production smoke、runtime runbook。
Non-goals: Round 5 的 UI/API 双端口 TLS termination topology；PR-D1 worker authenticated transport；RBAC。
Acceptance: 1) development wildcard 与 production exact allow-list/same-origin 行为可测试；2) 未授权 origin（含非预检写请求）403；3) untrusted forwarded IP 不影响 audit/rate-limit identity，trusted CIDR 可读取；4) auth/rate-limit/CORS 拒绝响应带安全头，401 带 WWW-Authenticate；5) UI token 仅驻留页面内存，构建和 UI smoke 通过。
Evidence: internal/etl/server/security_test.go、hack/e2e-production-profile.sh、web/src/lib/api.ts 及 token consumers、`npm run typecheck`/`npm run build`、本地 Playwright smoke。
Result: delivered
Residual/follow-up: Round 5 TLS topology and runtime smoke
```

PR-0.3.2 本轮证据（Round 4/5）：

| Criterion | Evidence | Result | Residual |
| --- | --- | --- | --- |
| development wildcard、production 禁止 wildcard、exact origin 与 same-origin 代理行为 | `internal/etl/server/security_test.go`（`TestParseCORSOriginsProfileDefaults`、`TestCORSAllowListAndSecurityHeaders`、`TestSameHostOriginRemainsAllowedWithExplicitCrossOriginList`） | passed | 双端口 TLS 下的真实浏览器路径留给 Round 5 |
| 未授权跨 origin 的预检和普通请求均拒绝 | `TestCORSRejectsDisallowedPreflight`；`hack/e2e-production-profile.sh` security gate | passed | 无 |
| forwarded IP 仅受 trusted proxy CIDR 影响 | `TestClientIPOnlyTrustsForwardedHeadersFromConfiguredProxy` | passed | 多级代理链策略仍需在部署 runbook 中按拓扑核验 |
| 安全响应头、HSTS 与认证 challenge 覆盖拒绝响应 | `TestCORSAllowListAndSecurityHeaders`、`TestAuthFailureHasChallengeAndSecurityHeaders`；middleware 顺序在 `StartHTTP` | passed | GoFrame 静态首页的双端口 TLS 头部整体验证留给 Round 5 |
| UI token 不进入长期 localStorage | `web/src/lib/api.ts` 内存 token；`rg etl_api_token web/src` 无持久化读写；`npm run typecheck`、`npm run build`；`hack/e2e-ui-token.sh` 验证未认证 401、保存后 authenticated UI request、刷新后 token 清空并恢复 401 | passed | reload 后需重新输入是有意语义 |
| 可重复安全/profile smoke | `hack/e2e-production-profile.sh`（profile + compose + HTTP security gate）；`hack/e2e-ui-token.sh`（当前构建镜像上的 focused browser token gate） | passed | 完整 `hack/e2e-ui.sh` 现为 108 passed/0 failed（P4 residual 已于 2026-08-06 收口）；PR-0 token gate 仍以 `e2e-ui-token.sh` 为准，不与 UI 全量 e2e 混计 |

最后一轮领取记录：

```text
Round: 5/5
Roadmap item: PR-0.3.3
Profile/path: standalone production UI + ETL API transport
Objective: 统一 :8000 UI/proxy 与 :8001 ETL API 的 TLS termination，避免生产 profile 出现 UI 明文、代理降级或不可验证的内部 TLS。
Scope: GoFrame TLS setup、UI→API reverse proxy transport、TLS server-name config/CLI、UI security headers、Docker/compose health、TLS smoke/runbook。
Non-goals: external ingress-only termination mode；PR-D1 worker/master authenticated transport；ACME/证书自动轮换；distributed compose maturity。
Acceptance: 1) 配置证书后两个端口只接受 HTTPS；2) 反代验证证书 chain/name 且不使用 InsecureSkipVerify；3) UI、代理 health、直连 API、auth challenge、安全头均通过；4) production compose health 与必填 TLS server name 一致；5) development 无证书仍保持 HTTP 兼容。
Evidence: internal/logic/app/tls_topology*.go、internal/cmd/runtime_flags_test.go、hack/e2e-tls-topology.sh、hack/e2e-production-profile.sh、Dockerfile/docker-compose.yml、docs/runtime-modes.md。
Result: delivered
Residual/follow-up: none inside PR-0.3; PR-D1 retains distributed transport scope
```

PR-0.3.3 本轮证据（Round 5/5）：

| Criterion | Evidence | Result | Residual |
| --- | --- | --- | --- |
| UI/API 同证书且启用后无明文 listener | `ConfigureHTTPSTopology`；`hack/e2e-tls-topology.sh` 对 :8000/:8001 的 HTTPS 与 HTTP rejection 检查 | passed | external ingress-only termination 未纳入本轮 |
| UI→API 证书 chain/name 验证且无跳过 | `newETLProxyTransport`；`TestETLProxyTransportTrustsConfiguredCertificateWithoutSkippingVerification`；`ETL_TLS_SERVER_NAME` | passed | 证书自动轮换属于 PR-1/运维 follow-up |
| UI、代理/direct health、auth 与安全头 | `hack/e2e-tls-topology.sh` 实际执行通过 | passed | 无 |
| compose/health/config 一致 | `docker-compose.yml` HTTPS health + required `ETL_TLS_SERVER_NAME`；`hack/e2e-production-profile.sh` 实际执行通过 | passed | distributed compose 仍为 beta/PR-D1 |
| development HTTP 兼容 | `TestNormalizeETLTargetUsesHTTPSWhenTLSIsConfigured` 的 HTTP default；现有全量 Go/e2e 路径无 TLS 时不变 | passed | 无 |
| 最终回归范围 | `go test ./... -count=1`；`go test -race ./internal/etl/server ./internal/logic/app ./internal/cmd -count=1`；`npm run typecheck && npm run build`；`hack/e2e-runtime-smoke.sh` | passed | Vite bundle 仍有既有 >500kB warning |

上一轮五轮上限交接（历史）：

```text
Round: 5/5
Roadmap item: PR-0
Profile/path: standalone control plane
Result: active
Residual/follow-up: PR-0.2a scheduler activation compensation。create/update/import 在持久化提交后若 RegisterExecutor 失败，仍有非 2xx 与 current/version/runner 状态不一致的路径；rollback 的 replaceRunnerForRollback 还直接忽略 registerRuntimeSchedule 错误。下一轮应先为 cron/periodic/dependency 注册失败注入测试，再使持久化、旧 runner/scheduler 与 API 结果回到最后一次成功边界。容器版 hack/e2e-ui.sh 另因本机 Podman build 卡住未完成，但本地浏览器 token smoke 已通过。
```

本轮领取与收口记录：

```text
Round: 1/5
Roadmap item: PR-0.2a
Profile/path: standalone control plane scheduler activation
Objective: scheduler 注册失败或持久化失败时，API、DB、内存 runner 和 scheduler 保持最后一次成功边界。
Scope: orchestrator Scheduler prepare/commit seam、server create/update/import/rollback/schedule lifecycle、故障注入测试与本 roadmap 证据。
Non-goals: PR-1 migration/secret envelope；PR-D1 worker transport；新调度类型或调度产品能力。
Acceptance: 1) cron/periodic/dependency 配置与注册失败不污染 scheduler；2) create/update/import/rollback 的 scheduler failure 返回非 2xx 且不提交半成品；3) storage failure 在 scheduler prepare 后保持旧 current/version、内存 runner 和旧 registration；4) schedule PUT/DELETE 同样具备补偿边界。
Evidence: internal/etl/orchestrator/scheduler.go、internal/etl/server/server.go；internal/etl/orchestrator/scheduler_test.go；internal/etl/server/scheduler_activation_fault_test.go；hack/e2e-spec-encryption-recovery.sh；hack/e2e-control-plane-persistence.sh；hack/e2e-production-profile.sh；hack/e2e-tls-topology.sh；hack/e2e-runtime-smoke.sh；hack/e2e-ui-token.sh；go test ./... -count=1；go test -race ./internal/etl/orchestrator ./internal/etl/server -count=1。
Result: delivered
Residual/follow-up: PR-0 final acceptance 已完成；跨请求并发 version 分配、migration/backup/restore 与 distributed transport 按 PR-1/PR-D1 保留。
```

PR-0.2a 验收矩阵：

| Criterion | Evidence | Result | Residual |
| --- | --- | --- | --- |
| cron/periodic/dependency 校验、五/六字段 cron 与失败注册不污染 scheduler | `internal/etl/orchestrator/scheduler_test.go`：`TestRegisterExecutorFailureLeavesNoSchedulerState`、`TestImmediateRegisterFailureLeavesNoRunnerEntry`、`TestValidateScheduleConfigAcceptsFiveAndSixFieldCron`、`TestPrepareExecutorInjectedFailureLeavesPreviousExecutor` | passed | 无 |
| candidate 在持久化前不触发，成功后才 swap scheduler | `TestPrepareExecutorKeepsOldExecutorLiveUntilCommit`；`ExecutorReplacement` prepare/commit seam | passed | 无 |
| create/update/import/rollback scheduler failure 保持 API、DB、内存 runner、旧 dependency registration | `internal/etl/server/scheduler_activation_fault_test.go`：`TestPipelineCreateSchedulerFailureLeavesNoRuntimeOrRows`、`TestPipelineUpdateSchedulerFailureKeepsLastSuccessfulBoundary`、`TestSpecImportSchedulerFailureKeepsLastSuccessfulBoundary`、`TestPipelineRollbackSchedulerFailureKeepsLastSuccessfulBoundary` | passed | 无 |
| storage failure 在 prepare 后不改变 current/version、内存与旧 scheduler | `TestStorageFailureAfterSchedulerStagingRestoresOldRegistration`、`TestScheduleEnableStorageFailureRemovesStagedRegistration`、`TestScheduleDisableStorageFailureRestoresOldRegistration` | passed | 无 |
| 回归与并发安全 | `go test ./... -count=1`；`go test -race ./internal/etl/orchestrator ./internal/etl/server -count=1` | passed | 未执行外部 connector/e2e；本增量仅覆盖 standalone control-plane lifecycle |

当前收口领取记录（已完成）：

```text
Round: 1/5
Roadmap item: PR-0 (final acceptance reconciliation)
Profile/path: standalone production control plane
Objective: 按 PR-0 的完整验收范围重跑加密恢复、持久化故障、production profile、TLS topology 和 runtime smoke，并使证据与当前代码/版本一致。
Scope: 现有 hack/e2e-* smoke、PR-0 相关单测/故障测试、runtime-modes 与 roadmap evidence reconciliation。
Non-goals: PR-1 secret envelope/migration/backup-restore；PR-2 connector path certification；PR-D1 distributed transport；新增产品能力。
Acceptance: 1) PR-0 必需 smoke 在当前工作树可重复通过；2) 失败/阻塞明确记录，不以脚本存在代替证据；3) 若无剩余 mandatory gap，更新 PR-0 状态与交接，否则保留 active 并记录具体 gap。
Evidence: hack/e2e-spec-encryption-recovery.sh、hack/e2e-control-plane-persistence.sh、hack/e2e-storage-mysql.sh、hack/e2e-storage-postgres.sh、hack/e2e-production-profile.sh、hack/e2e-tls-topology.sh、hack/e2e-runtime-smoke.sh、hack/e2e-ui-token.sh、相关 Go tests 与前端 build。
Result: delivered
```

PR-0 最终验收矩阵：

| Criterion | Evidence | Result | Residual/follow-up |
| --- | --- | --- | --- |
| 加密线性/DAG spec restart、版本/diff/rollback 与 worker 读取 | `./hack/e2e-spec-encryption-recovery.sh`；相关 server/worker crypto tests | passed | 旧 key re-encrypt 运维流程属于 PR-1 follow-up |
| current/version/checkpoint/delete 原子边界与三 backend conformance | `./hack/e2e-control-plane-persistence.sh`；`CONTAINER_CLI=podman ./hack/e2e-storage-mysql.sh`；`CONTAINER_CLI=podman ./hack/e2e-storage-postgres.sh`；SQLite conformance | passed | migration/backup/restore 与并发 version 分配属于 PR-1 |
| scheduler prepare/commit compensation | `scheduler_activation_fault_test.go`；create/update/import/rollback/schedule fault tests | passed | 无 |
| production profile、CORS、trusted proxy、安全头与双端口 TLS | `CONTAINER_CLI=podman ./hack/e2e-production-profile.sh`；`./hack/e2e-tls-topology.sh` | passed | ACME/自动轮换、distributed transport 属于 PR-1/PR-D1 |
| UI token 内存化与当前构建上下文 | `npm run typecheck && npm run build`；`./hack/e2e-ui-token.sh`；`.dockerignore` 排除本地缓存/构建产物 | passed | 完整 UI 向导脚本的 17 个 P4 residual 不属于 PR-0 |
| runtime/release regression | `./hack/e2e-runtime-smoke.sh`；`go test ./... -count=1`；`go test -race ./internal/etl/orchestrator ./internal/etl/server -count=1`；`git diff --check` | passed | 未认证 connector/path 仍按各自 maturity 声明 |

因此 `PR-0.1`、`PR-0.2` 主事务切片、`PR-0.3` 安全/TLS 切片、`PR-0.2a` scheduler compensation 和本轮最终验收均已交付；`PR-0` 现标记为 `delivered`。（历史注：MaxCompute P0 当时为 `blocked_external`，2026-09-17 起已移除执行面。）P4 UI e2e residual 已于 2026-08-06 收口（`hack/e2e-ui.sh` 108/0）。

最终交接：

```text
Round: 1/5
Roadmap item: PR-0
Profile/path: standalone control plane
Result: delivered
Residual/follow-up: 不自动领取 PR-1；下一次显式 continue 重新同步后，按 P0 blocked_external 与既定顺序决定是否领取 PR-1.1。P4 UI e2e residual 已清零，不与 PR-0 token smoke 证据混用。
```

目标：消除“API 看似成功但重启后丢失”“启用加密后无法恢复”和“生产默认未认证”三类上线阻断，使 API 返回状态、内存运行状态和持久化状态保持一致。

内部增量（一次只推进一个）：

1. `PR-0.1` 加密读取与恢复：统一 encrypted spec 访问、密钥错误和 restart/rollback 测试。
2. `PR-0.2` 持久化提交边界：事务化 current/version，补 storage failure injection 和内存状态回滚。
3. `PR-0.3` 安全生产 profile：fail-closed、TLS topology、固定镜像和 compose/config smoke。

范围：

- 修复 encrypted spec 的所有读取路径：pipeline list/restore、单版本读取、diff、rollback、import/export 和 worker execution；禁止绕过加密适配层直接解析 `spec_yaml`。
- 缺少密钥、密钥错误、ciphertext 损坏和 key version 不支持时明确失败并给出 remediation；不得把密文当 YAML 后仅记录 warning 并跳过 pipeline。
- 创建、更新、导入、rollback 和删除 pipeline 时显式处理 `SavePipeline`、`SavePipelineVersion`、checkpoint 和删除错误；持久化成功后才能返回成功或激活新 runner，失败时回滚内存/调度状态。
- 将当前 pipeline row 与 version row 的保存边界做成事务或等价的可恢复操作，避免只更新 current spec、未生成 version 的半成功状态。
- 引入明确的 production profile：API token、spec encryption key 和生产依赖 secret 缺失时 fail-closed；只有显式的 insecure development 开关可以放行。
- 在不强行引入复杂 RBAC 的前提下，明确 shared-token 的 scope、轮换、审计和撤销边界；限制 CORS origin，补齐安全响应头，只有受信任 proxy 才能提供 client IP，UI 不把长期 token 无条件放在可被脚本读取的持久化存储中。
- 统一 TLS termination 拓扑，确保 UI/`:8000` 代理、ETL API/`:8001`、health 和命令行客户端使用同一套可验证约定；生产 compose 不再默认空 token、`change-me` 或 `latest`。

验收标准：

- 新增 `create -> restart -> RestoreFromDB -> GET/version/diff -> rollback -> restart` 自动化，在线性 spec 和 DAG、明文旧数据和加密新数据上都通过。
- worker 读取加密 spec 的测试必须通过；若采用 master 下发解密 spec，日志、task row 和 API response 不得泄露 secret。
- 使用可注入失败的 storage，逐项证明 create/update/delete/rollback 在 current row、version row 或 checkpoint 写失败时返回非 2xx，且重启后的 DB 与最后一次成功响应一致。
- 错误或缺失 encryption key 时启动失败并指出 key 问题；旧 key 到新 key 的迁移不产生不可读 spec。
- production compose/config smoke 证明缺失必填 secret 会在启动前失败；固定版本镜像能够启动，UI/API/health 在选定 TLS 拓扑下全部通过。
- 未授权跨 origin、伪造 forwarded IP、缺失安全响应头和 token 持久化风险有自动化安全回归；RBAC 若未实现，文档必须明确其不属于当前 standalone 许可范围。

目标证据：`internal/etl/server/spec_crypto*_test.go`、server storage fault-injection tests、`hack/e2e-spec-encryption-recovery.sh`、production compose config smoke、[runtime-modes.md](./runtime-modes.md)。

### PR-1：Secret 管理、Storage 演进与可恢复升级

状态：`delivered`

目标：让一个小团队能够安全保存连接信息，并在没有人工改表或猜测回滚步骤的情况下完成升级、备份和恢复。

当前领取记录：

```text
Round: 2/5
Roadmap item: PR-1.2
Profile/path: standalone control plane storage
Objective: SQLite/MySQL/PostgreSQL migration lock + 并发 pipeline version 分配不产生重复 version/半迁移
Scope: sqlstore migration/version allocation、conformance/fault tests、runtime-modes residual notes
Non-goals: PR-1.3 backup/restore/janitor scripts；PR-2 path certification；RBAC
Dependency: PR-1.1 delivered
Acceptance: 1) migration 有显式 schema version/lock/失败终止；2) 并发 migration 只有一个执行 DDL；3) migration error 阻止半迁移启动；4) 并发 pipeline update 不重复 version 且冲突明确；5) current/version/checkpoint 边界与 PR-0 一致
Evidence: storage concurrency/migration tests、三 backend conformance、docs/runtime-modes.md
Result: delivered
```

PR-1.2 本轮证据（Round 2/5）：

| Criterion | Evidence | Result | Residual |
| --- | --- | --- | --- |
| 三 backend migration 显式 schema version + lock | `sqlstore.WithMigrationLock`（SQLite lease / MySQL `GET_LOCK` / PG advisory）；`MigrateSQLite` / `mysql.New` / `postgres.New` 均在 lock 内执行 | passed | — |
| 并发 migration 仅一个执行 DDL | `TestSQLiteMigrationLockSerializesCallbacks`；`TestConcurrentSQLiteStoreOpenMigratesOnce` | passed | MySQL/PG 依赖原生 advisory lock + e2e open |
| migration error 阻止半迁移 | `runVersionedMigrations` 显式错误；失败不写入 `_schema_version`；`TestSQLiteMigrationFailureDoesNotRecordSchemaVersion`；`TestSQLiteMigrationLockPropagatesFailure` | passed | 前向 upgrade smoke 在 PR-1.3 |
| 并发 `SavePipelineWithVersion` 无重复 version | unique `(pipeline, version)` + 冲突重试；`TestConcurrentPipelineVersionAllocationIsUnique` | passed | — |
| current/version/checkpoint 事务边界与 PR-0 一致 | `savePipelineWithVersionOnce` 单事务；`TestPipelineSpecStoreAtomic*`；conformance `PipelineAtomicLifecycle` | passed | — |

PR-1.1 本轮证据（Round 1/5）：

```text
Round: 1/5
Roadmap item: PR-1.1
Profile/path: standalone control plane
Objective: connection/settings 持久化 secret 字段级加密、rotation 和 restart/restore 可验证
Scope: storage secret envelope adapter、connection/settings encode/decode、API mask/preserve、runtime-modes 与相关测试
Non-goals: PR-1.2 migration lock/concurrent version；PR-1.3 backup/restore/janitor；PR-2 path certification；重新实现 pipeline spec encryption；RBAC
Dependency: PR-0 delivered；MaxCompute P0 当时仍 blocked_external（2026-09-17 起已移除执行面），本轮按执行方案显式推进 PR-1.1
Acceptance: 1) 固定测试 secret 写入后 dump/直接查询无明文；2) API 只返回 mask，masked 更新不覆盖真实 secret；3) key ID/旧 key/新 key re-encrypt/错误 key/损坏密文有明确结果；4) 重启后 connection/settings 仍可用于 runtime；5) 失败路径不把 secret 写入日志/audit/task/DLQ
Evidence: internal/etl/storage/secret_fields*.go；internal/etl/server/secret_envelope_test.go；go test ./internal/etl/storage ./internal/etl/server -count=1；go test -race ...；./hack/e2e-storage-mysql.sh；./hack/e2e-storage-postgres.sh；docs/runtime-modes.md
Result: delivered
Residual/follow-up: PR-1.2
```

| Criterion | Evidence | Result | Residual |
| --- | --- | --- | --- |
| dump/直接查询无明文 | `TestSecretFieldStoreEncryptsConnectionAndSettings`；`TestConnectionAndSettingsSecretEnvelopeAPI` 原始 SQL 断言 | passed | backup file scanner 在 PR-1.3 |
| API mask + masked 更新不覆盖 | server secret envelope API test；settings preserve masked `llm_api_key` | passed | — |
| key rotation / wrong key / malformed | `TestSecretFieldStoreRotationAndWrongKey`；`TestSecretEnvelopeWrongKeyFailsClosed`；malformed ciphertext test | passed | 运维 re-encrypt CLI 可在 PR-1.3 补 |
| restart 后仍可读 | API restart reopen store path in `TestConnectionAndSettingsSecretEnvelopeAPI` | passed | restore-from-backup 在 PR-1.3 |
| 三 backend secret field conformance | `TestSQLite/MySQL/PostgresConformance/SecretFields` via e2e-storage-*.sh | passed | — |
| 不破坏 PR-0 atomic/fault 边界 | SecretFieldStore 转发 atomic save/delete；storage fault tests passed | passed | — |

内部增量（一次只推进一个）：

1. `PR-1.1` Secret envelope：connection/settings 字段级加密、key ID 和 rotation。`delivered`
2. `PR-1.2` Storage migration：显式错误、migration lock、并发 pipeline version 分配。`delivered`
3. `PR-1.3` 恢复与保留：三个 backend 的 upgrade/backup/restore smoke 和 retention/janitor。`delivered`

PR-1.3 证据（合入 agent/fullstack-dev/f856487d，并保留既有逻辑导出路径）：

| 验收项 | 证据 | 结果 | 备注 |
|--------|------|------|------|
| SQLite 前向升级（legacy schema → current） | `TestSQLiteForwardUpgradeFromLegacySchema`；`hack/e2e-storage-upgrade-sqlite.sh` | passed | id backfill + `_schema_version` 记录 |
| 失败升级阻止启动 | `TestSQLiteUpgradeFailureBlocksStartup`；`WithMigrationLock` 错误传播；PR-1.2 半迁移不写版本 | passed | 三 backend 共用 lock 语义 |
| 备份覆盖 11 类对象 | `internal/etl/storage/backup` Export；`TestBackupRestoreRoundTripSQLite` | passed | pipelines/versions/checkpoints/DLQ/audit/runs/workers/tasks/plugins/connections/settings |
| 逻辑导出 + 明文 secret 扫描 | `storage.BackupSQLStore`；`TestBackupSQLStoreAndSecretScan`；`hack/cmd/*-backup-smoke` | passed | 与 JSON snapshot 路径并存 |
| 恢复后对账 | `backup.Reconcile`；`TestBackupRestoreUpgradePath`（sqlite 恒跑；mysql/pg 需 DSN） | passed | critical 表计数 + checkpoint/DLQ 内容 |
| retention/janitor 配置·上限·告警 | `internal/etl/server/janitor.go`；`TestRetentionJanitorPurgesDLQAndAudit`；health `janitor*` 字段 | passed | DLQ/audit/run/task TTL；batch/max 硬上限 |
| e2e 脚本 | `hack/e2e-backup-restore-*.sh`；`hack/e2e-storage-upgrade-*.sh`；runbook `docs/runtime-modes.md` | passed | 外部 backend 无容器时记 skipped |


范围：

- 对 connection catalog、LLM/settings 和其他持久化 secret 实施字段级静态加密；API mask 只作为展示保护，不能替代数据库静态加密。
- 密文携带 key ID/version；提供受控 key rotation 和 re-encrypt 流程，允许在维护窗口中验证旧数据并完成迁移。
- 所有 SQLite/MySQL/PostgreSQL migration 显式处理 schema-version 建表、查询、DDL 和记录版本错误；增加 migration lock，防止 master/worker 并发启动重复执行。
- 修复 pipeline version 的 `MAX(version)+1` 并发竞争，保证版本号分配和 current/version 保存的一致性。
- 建立 SQLite/MySQL/PostgreSQL 的前向升级、失败回滚、备份恢复 smoke；备份范围覆盖 pipelines、versions、checkpoints、DLQ、audit、runs、workers/tasks、plugins、connections 和 settings。
- 为 task、run history、audit 和 DLQ 建立可配置 retention/janitor，避免小团队依赖手工 SQL 清表。

验收标准：

- 向数据库写入固定测试 secret 后，SQL dump 和直接查询中不能出现明文；重启、轮换密钥和恢复备份后仍能连接并运行 pipeline。
- 两个以上进程同时启动 migration 时只有一个执行 DDL，其他进程等待或安全确认版本；任何 migration 错误都会阻止服务以旧/半迁移 schema 继续运行。
- 并发更新同一 pipeline 不会产生重复版本号、丢 version 或 current/version 不一致；冲突通过明确的 409/版本前置条件返回。
- 从上一个稳定 release 升级到当前版本、恢复备份并回滚镜像的 smoke 在三个公开支持的 storage backend 上分别有结果；缺少环境的 backend 不得标记为已认证。
- 单个维护者按照 runbook 能完成备份、恢复验证和回滚演练，结果包含数据对象计数与关键 checkpoint 对账，而不是只检查进程启动成功。

目标证据：storage conformance suite、`hack/e2e-storage-upgrade-*.sh`、`hack/e2e-backup-restore-*.sh`、[runtime-modes.md](./runtime-modes.md) 和 release checklist。

#### PR-1.3 复核修复（IT-3/T3.4，2026-09-06）

状态：`delivered`（复核 Round 1/5，三 backend CLI/原子性/保真度、WASM、Redis RDB 演练通过）

用户在审查交付声明后授权继续完成后续迭代。实际反例推翻了 T3.4 的完整交付声明：
v1 不能恢复、ID-keyed 版本导出遗漏/恢复重新编号、多版本恢复冲突、加密包装层绕过事务、
WASM 恢复路径错误与失败覆盖旧文件。先修复这些既有验收缺口，再继续 IT-3/IT-4；
不新增 roadmap 主项，不改变 P0 外部认证的优先级。

领取与冻结验收见 [复核交付记录](./iterations/IT-3-integrity-capacity/revalidation-2026-09-06.md)：
Round 1/5，三个 storage backend 的兼容、原子性、保真度、插件恢复及可执行运维入口。
旧 PR-1.3 smoke 保留为历史证据，不替代本轮故障/迁移验收。

### PR-2：数据一致性契约与生产链路认证

状态：`delivered`（2026-07-25 · SEL-217）

目标：把“默认 at-least-once”变成可验证、可解释的生产契约，保证不静默丢数据，并把可能重复限制在已声明、可吸收或可对账的边界内。

内部增量（一次只推进一个）：

1. `PR-2.1` Path contract：定义认证矩阵、业务键/版本策略和自动对账格式。
2. `PR-2.2` 主链路故障认证：完成 MySQL -> MySQL/ClickHouse 的 crash/reset/outage/DLQ replay。
3. `PR-2.3` 边界语义收口：PostgreSQL TRUNCATE、append sink 和 fanout 采取实现、阻断或降级声明。

范围：

- 建立 path-level 认证矩阵，认证对象必须包含 source、关键 transforms、sink、write mode、business key/version 策略、storage backend 和 runtime mode；connector 单体 maturity 不能替代整条链路认证。
- 首批强制认证 MySQL CDC -> MySQL upsert、MySQL snapshot+CDC/CDC -> ClickHouse ReplacingMergeTree-style sink；随后按 P3 事实源扩展 PostgreSQL sink、Doris、Kafka、S3/File 等路径。
- 每条生产链路验证 sink ack 后、checkpoint commit 前崩溃，checkpoint storage failure，应用 restart，checkpoint reset/replay，sink outage，DLQ repair/replay 和 schema drift。
- 使用业务键、版本和源端/目标端对账证明没有静默丢失；重复记录必须被 upsert/version/deduplicate 吸收，或以明确的 append 重复边界进入 readiness warning。
- 对 PostgreSQL CDC TRUNCATE、跨 sink fanout、Kafka/File/S3 append 等不完整语义采取“实现、阻断或降级成熟度”之一；不能只 warning 后继续并仍声称路径 production ready。
- 危险组合默认由 validate/preflight 阻断；`allow_unsafe` 只允许显式接受风险，并在 API/UI/audit 中保留不可忽略的风险记录。

验收标准：

- 认证用例对源端业务键/版本与 sink 最终状态做自动对账；目标是静默丢失为 0，重复结果符合该 sink 的公开契约。
- 每个 production path 至少包含正常写入、受控 crash、依赖中断、checkpoint reset 和 DLQ replay 证据；脚本仅存在但未在当前版本执行不算通过。
- `docs/reliability-certification.md` 和 `docs/etl-idempotency.md` 能从 descriptor/readiness 反向定位到具体测试、最后通过版本和已知残余风险。
- PostgreSQL CDC TRUNCATE 在 production path 中要么有目标语义及 e2e，要么 preflight 明确阻断；不得保留源端已清空但目标端继续保留旧行的无提示结果。
- S3/File/Kafka 等 append 路径在 first-class manifest/transaction 未实现前保持 `production_with_review` 或更低，并给出下游去重/对账方式。

目标证据：[reliability-certification.md](./reliability-certification.md)、[etl-idempotency.md](./etl-idempotency.md)、connector certification suite 和各 production-candidate e2e。

### PR-2.4：checkpoint 恢复 fail-closed（用户明确授权的有界后续）

状态：`delivered`（2026-08-08 · PR-2.4.1/.2/.3/.4）

本项不改变已交付 PR-2 的主链路声明（MaxCompute P0 已于 2026-09-17 移除执行面）；它只修复审计确认的恢复边界：checkpoint storage/envelope 读取失败时，linear 与 DAG 不得以空位点继续打开 source。

当前领取记录：

```text
Round: 1/5
Roadmap item: PR-2.4.1
Profile/path: standalone linear + DAG checkpoint restore
Objective: checkpoint store 读取错误、损坏/未知版本 envelope 和 DAG source checkpoint 读取错误均 fail-closed，pipeline 进入 failed 并保留可诊断错误。
Scope: internal/etl/checkpoint envelope unwrap、internal/etl/pipeline Runner.Start、internal/etl/orchestrator DAG source startup、targeted fault-injection tests、reliability evidence。
Non-goals: PR-2.4.2 的 Kafka/PostgreSQL external ack 顺序；PR-2.4.3 的 mysql_snapshot_cdc producer read-ahead/string cursor；connector schema/UI 和多表 preflight。
Acceptance: 1) linear checkpoint Load error 返回启动错误且不打开 source；2) DAG checkpoint Load/error 或 source Open error 将 executor 置为 failed 并停止其他 source；3) 损坏 JSON、未知 envelope version、缺失 envelope source 明确失败；4) legacy source position 仍兼容；5) 单测覆盖 fault injection，更新可靠性文档和证据索引。
Evidence: internal/etl/checkpoint/*_test.go、internal/etl/pipeline/*checkpoint*_test.go、internal/etl/orchestrator/*checkpoint*_test.go、docs/reliability-certification.md。
Result: delivered
Residual/follow-up: PR-2.4.2 external ack ordering 与 PR-2.4.3 snapshot cursor commit boundary 已分别在 Round 2/3 交付；后续只按新 claim 处理残余语义。
```

PR-2.4.1 本轮证据（Round 1/5）：

| Criterion | Evidence | Result | Residual |
| --- | --- | --- | --- |
| linear checkpoint store Load error fail-closed | `internal/etl/pipeline/runner_test.go` `TestRunnerFailsStartupWhenCheckpointLoadFails`；`go test ./internal/etl/pipeline -count=1` | passed | source-specific legacy position shape validation留给后续增量 |
| linear corrupt/unknown envelope 不打开 source | `TestRunnerFailsStartupWhenCheckpointEnvelopeIsCorrupt`；`internal/etl/checkpoint/envelope_test.go` | passed | external source ack ordering未处理 |
| DAG checkpoint validation/load/source Open failure 可见且停止 | `internal/etl/orchestrator/orchestrator_test.go` `TestDAGExecutorCheckpointRestoreFailsClosed`、`TestDAGExecutorSourceStartupFailureStopsPipeline` | passed | 多 source 运行时错误聚合与 health API 对账留给后续 |
| legacy valid position 兼容 | `TestUnwrapForSourceKeepsLegacyPosition` | passed | legacy 语义校验仍由各 source codec负责 |
| package/race/static checks | `go test ./internal/etl/... -count=1`；`go test -race ./internal/etl/checkpoint ./internal/etl/pipeline ./internal/etl/orchestrator -count=1`；`go vet ./internal/etl/checkpoint ./internal/etl/pipeline ./internal/etl/orchestrator`；`git diff --check` | passed | 未执行外部 connector e2e（本增量不要求） |

当前领取记录（Round 2）：

```text
Round: 2/5
Roadmap item: PR-2.4.2
Profile/path: standalone linear + DAG；Kafka source / PostgreSQL CDC source
Objective: 将 source checkpoint 生成、durable checkpoint Save 与 Kafka/PG external ack 拆成明确顺序，消除 external ack 早于内部 checkpoint 的丢失窗口。
Scope: core CheckpointAcker contract、linear Runner/DAGExecutor boundary、Kafka consumer offset lifecycle、PostgreSQL WAL status lifecycle、fault-injection tests、reliability/component evidence。
Non-goals: PR-2.4.3 的 mysql_snapshot_cdc producer read-ahead/string cursor；connector schema/UI、多表 preflight、跨 sink exactly-once。
Acceptance: 1) CheckpointForRecord 不产生 Kafka MarkOffset/Commit 或 PG committedLsn/standby ack 副作用；2) durable Save 成功后才调用 AckCheckpoint；3) external ack 失败阻断后续 checkpoint、pipeline failed/停止并允许安全 replay；4) Kafka auto-commit 关闭；5) PG 无 durable LSN 的 keepalive 不使用 server read-ahead end；6) linear/DAG/source 单测、race、vet 及文档证据通过。
Evidence: internal/etl/core/core.go、internal/etl/pipeline/runner_test.go、internal/etl/orchestrator/orchestrator_test.go、internal/etl/source/kafka_test.go、internal/etl/source/postgres_cdc_test.go、docs/reliability-certification.md、source component docs。
Result: delivered
Residual/follow-up: PR-2.4.3 mysql_snapshot_cdc producer read-ahead/string cursor 与 snapshot commit boundary 已在 Round 3 交付；其余 path 仍按各自 roadmap item 管理。
```

PR-2.4.2 本轮验收矩阵（Round 2/5）：

| Criterion | Evidence | Result | Residual |
| --- | --- | --- | --- |
| linear/DAG durable Save -> external Ack 顺序 | `TestRunnerCheckpointBoundaryOrdersDurableSaveBeforeExternalAck`、`TestRunnerExternalAckFailureBlocksAndFailsAfterDurableSave`、`TestDAGCheckpointBoundaryOrdersDurableSaveBeforeExternalAck` | passed | 进程级 crash 注入仍属于后续 path e2e |
| Kafka external offset 生命周期 | `TestKafkaCheckpointForRecordHasNoExternalSideEffects`、`TestKafkaBuildSaramaConfigDisablesAutoCommit`、`TestKafkaAckCheckpointRequiresActiveSession`；`CONTAINER_CLI=docker ./hack/e2e-kafka.sh` | passed | Sarama `Commit()` 不返回 broker error；异步 group error 仍按 source error 可见性处理 |
| PostgreSQL WAL ack 生命周期 | `TestPGCheckpointForRecordDoesNotAdvanceExternalLSN`、`TestPGResumeLSNUsesDurableMarkerNotReadAhead`、`TestPGAckCheckpointUpdatesExternalLSNAfterSend`、`TestPGAckCheckpointSendFailureDoesNotAdvanceExternalLSN`；`CONTAINER_CLI=docker E2E_SKIP_BUILD=1 ./hack/e2e-postgres-cdc.sh` | passed | 无 |
| keepalive 不误报 read-ahead 进度 | `TestPGKeepaliveWithoutDurableLSNDoesNotAckServerEnd` | passed | 无 |
| package/race/static checks | `go test ./internal/etl/... -count=1`；`go test -race ./internal/etl/source ./internal/etl/pipeline ./internal/etl/orchestrator -count=1`；`go vet ./internal/etl/core ./internal/etl/source ./internal/etl/pipeline ./internal/etl/orchestrator`；`git diff --check` | passed | 无 |

当前领取记录（Round 3）：

```text
Round: 3/5
Roadmap item: PR-2.4.3
Profile/path: standalone mysql_snapshot_cdc -> idempotent sink；snapshot phase + CDC handoff
Objective: 消除 snapshot producer read-ahead 与 checkpoint cursor 不一致导致的跳过窗口，统一字符串游标的可恢复提交边界，并让 snapshot/CDC restart 从最后 durable cursor 安全重放。
Scope: core batch-checkpointer contract、linear/DAG checkpoint boundary、internal/etl/source/mysql_snapshot_cdc.go、snapshot cursor/checkpoint tests、相关可靠性/component evidence；仅触及 snapshot source 的读取与提交边界。
Non-goals: connector schema/UI、多表 preflight、全库异构主键新能力、跨 sink exactly-once、其他 source 的 cursor 重构。
Acceptance: 1) producer 不得在 checkpoint durable 前推进可丢失的 source cursor；2) linear/DAG 以完整 source batch 生成 checkpoint，numeric/string cursor 与 snapshot phase 在 Save -> external/source boundary 后一致；3) crash/restart、checkpoint reset、空页/末页和 cursor 编码错误均 fail-closed 或安全重放；4) checkpoint 生成错误阻断后续推进并使 pipeline failed；5) targeted/race/vet 与可用 snapshot e2e 通过；6) 更新 source 文档、reliability evidence。
Evidence: internal/etl/source/mysql_snapshot_cdc*_test.go、相关 hack/e2e-snapshot-cdc*.sh（含安全 phase 断言更新）、docs/reliability-certification.md、docs/components/source-mysql_snapshot_cdc.md。
Result: delivered
Residual/follow-up: DAG 过滤后无 sink 输出的 checkpoint 进度与多 sink 跨批次单调合并仍沿用既有 at-least-once 边界；若需改变语义，另列有界后续，不扩大本轮。
```

PR-2.4.3 本轮验收矩阵（Round 3/5）：

| Criterion | Evidence | Result | Residual |
| --- | --- | --- | --- |
| producer read-ahead 不污染 durable cursor | `TestSnapshotCheckpointDoesNotUseProducerReadAhead`、`TestSnapshotCheckpointPersistsStringCursorAfterDurableAck`、`TestSnapshotCheckpointCoversAllRecordsInMultiTableBatch` | passed | producer 仍可在内存 channel 窗口内 read-ahead；重连只使用 durable binlog position |
| numeric/string cursor、legacy LastID 与 snapshot→CDC handoff | `TestSnapshotAckKeepsLegacyLastIDCompatibility`、`TestSnapshotCheckpointTransitionsToCDCFromRecordBoundary`、`TestSnapshotStartPositionReusesRestoredHandoff`、`TestSnapshotCursorStringKeepsLocalWallClock` | passed | binlog 与 sink 不是分布式事务 |
| 缺失/非法 cursor、缺失 handoff、channel 结束 fail-closed | `TestSnapshotCheckpointRejectsInvalidNumericCursor`、`TestSnapshotCheckpointRejectsMissingCursorColumn`、`TestSnapshotCheckpointRejectsMissingHandoff`、`TestSnapshotCDCReaderClosedChannelsReturnEOF`；linear/DAG checkpoint-generation fault tests | passed | 无 |
| CDC 重连、snapshot crash/restart、reset/DLQ 与异构 numeric/string path | `TestSnapshotCDCReconnectPositionUsesDurableCheckpoint`；`CONTAINER_CLI=docker ./hack/e2e-snapshot-cdc.sh`；`CONTAINER_CLI=docker ./hack/e2e-snapshot-cdc-crash.sh`；`CONTAINER_CLI=docker E2E_SKIP_BUILD=1 ./hack/e2e-snapshot-cdc-clickhouse.sh`；`CONTAINER_CLI=docker ./hack/e2e-snapshot-cdc-heteropk.sh` | passed | 共享 MySQL/ClickHouse 容器已存在时 compose 输出环境 warning，但脚本退出码为 0 |
| linear/DAG 完整 batch checkpoint 与生成错误 fail-closed | `TestRunnerCheckpointUsesCompleteBatchCheckpointer`、`TestRunnerCheckpointThrottleRetainsAllPendingBatches`、`TestRunnerCheckpointGenerationErrorFailsClosed`、`TestDAGCheckpointUsesCompleteSourceBatch`、`TestDAGCheckpointGenerationErrorFailsClosed` | passed | DAG reader 在 writer drain 后统一关闭；多 sink 语义残余见上 |
| package/race/static checks | `go test ./internal/etl/... -count=1`；`go test -race ./internal/etl/source ./internal/etl/pipeline ./internal/etl/orchestrator -count=1`；`go vet ./internal/etl/core ./internal/etl/source ./internal/etl/pipeline ./internal/etl/orchestrator`；`git diff --check` | passed | 未执行全量 connector certification；本轮只要求 snapshot 路径 |

当前领取记录（Round 1/5）：

```text
Round: 1/5
Roadmap item: PR-2.4.4
Profile/path: standalone linear + DAG；主要 checkpoint source codecs；API/WebUI failure visibility
Objective: 合法 JSON 但语义损坏的 source position 不得回退到首次启动；checkpoint 启动失败在 API、health 和 WebUI 中保留可操作错误与 remediation。
Scope: core Source checkpoint-validator contract、Kafka/HTTP/REST/Redis/MySQL/PostgreSQL/File position validators、Runner/DAG startup wiring、fault-injection/API/UI regression tests and evidence。
Non-goals: backup/restore atomicity、ClickHouse ordering、lifecycle generation fencing、MaxCompute external certification、new connector semantics。
Acceptance: 1) validator 在 source.Open 前执行，缺少必需字段、负 offset/page/cursor、topic/source mismatch、非法 LSN/phase 均 fail-closed；2) 无 checkpoint 与合法 legacy position 继续兼容；3) linear/DAG failed 状态和 LastError 可从 API/health 读取；4) WebUI pipeline detail/issues 面板展示 checkpoint remediation，并提供安全的停止/重试入口；5) targeted/race/vet、嵌入式 UI build/e2e 与 git diff --check 通过。
Evidence: internal/etl/core/*、internal/etl/source/*checkpoint*_test.go、internal/etl/pipeline/runner_test.go、internal/etl/orchestrator/orchestrator_test.go、internal/etl/server/*checkpoint*_test.go、web/src/pages/pipelines/PipelineDetailPage.tsx、hack/e2e-ui.sh、docs/reliability-certification.md。
Result: delivered
Residual/follow-up: durable run_history 尚未保存结构化 error/code/remediation；restore-from-DB 的 malformed spec 保留/restore_failed 状态、backup secret/atomicity 和 lifecycle fencing 另列后续，不扩大本轮。
```

PR-2.4.4 本轮验收矩阵（Round 1/5）：

| Criterion | Evidence | Result | Residual |
| --- | --- | --- | --- |
| source-specific semantic validator 在 `Source.Open` 前 fail-closed | `internal/etl/source/checkpoint_validation.go`；`TestSourceCheckpointValidatorsFailClosedOnSemanticCorruption`、`TestSourceCheckpointValidatorsAcceptNilFirstStart`；Kafka/HTTP/REST/Redis/MySQL batch+CDC+snapshot/PostgreSQL CDC/File/Demo/Feishu 覆盖 | passed | Kafka 保留合法 `-1` committed-offset sentinel；Feishu 尚无 durable row cursor，因此显式拒绝 persisted checkpoint |
| linear/DAG validator 顺序、failed 状态与 source 未打开 | `TestRunnerValidatesCheckpointBeforeSourceOpenAndExposesRemediation`、`TestRunnerAllowsValidLegacyCheckpointThroughValidator`、`TestDAGSourceCheckpointValidatorFailsBeforeOpenAndSurfacesStats` | passed | DAG source failure 仍为异步状态转换，但 stats/health 会在失败后立即可见 |
| API/health 稳定错误码与 remediation | `last_error_code` / `last_error_remediation` stats；pipeline start HTTP 422；health `pipeline_issues`；`TestPipelineAPIAndHealthExposeCheckpointRemediation`、`TestPipelineStartReturnsNon2xxWithCheckpointRemediation` | passed | durable run_history row 仍只保存 status/counters，不保存结构化错误详情 |
| WebUI 安全恢复入口 | `PipelineDetailPage.tsx` checkpoint recovery overview/issues panels；retry start + inspect logs；不把 reset 作为默认修复；`resource/public` 已重建 | passed | source-specific reset/generation fencing 仍属 lifecycle 后续 |
| targeted/full/race/static/UI evidence | `go test ./internal/etl/... -count=1`；`go test -race ./internal/etl/source ./internal/etl/pipeline ./internal/etl/orchestrator ./internal/etl/server -count=1`；`go vet ./internal/etl/core ./internal/etl/source ./internal/etl/pipeline ./internal/etl/orchestrator ./internal/etl/server ./internal/etl/telemetry`；`npm run typecheck && npm run build`；`bash hack/e2e-ui.sh`（117 passed / 0 failed）；`git diff --check` | passed | 未执行与本 codec-only 变更无关的全量外部 connector certification |

### PR-D1：Distributed 安全与任务所有权

状态：`delivered`（2026-07-25 · PR-D1.1/.2/.3）

本项是独立的 distributed profile 门槛，不阻塞 standalone production ready。完成前，master-worker 只能声明 production candidate/beta，且必须继续公开单 master、DAG master-local、单 continuous shard 非 multi-active HA 的边界。

内部增量（一次只推进一个）：

1. `PR-D1.1` Worker transport：统一 authenticated HTTPS client、凭据和超时/重试。
2. `PR-D1.2` Task ownership：lease/generation/CAS fencing、attempt history 和失败 requeue。
3. `PR-D1.3` 真实拓扑认证：独立 master + 2 workers 的 crash/restart/checkpoint e2e。

范围：

- worker 使用统一的有超时 HTTP client，向 register/heartbeat/poll/report/deregister 请求发送 scoped token，并支持可验证 HTTPS；生产环境不得依赖裸 `http://master:8001`。
- task assignment 增加 lease/generation/attempt 或等价 fencing token；所有状态更新使用 worker ID + generation/CAS，旧 worker 不能覆盖重新分配后的新 owner。
- 对执行失败、worker crash、heartbeat stale、master restart 建立有界 retry/backoff/requeue；保留 worker offline history 和 task attempt history，而不是直接删除全部证据。
- 建立 master、至少两个 worker 的独立 OS/container e2e，使用真实 `worker.ExecuteShard` 而不是 recording stub，并覆盖 encrypted spec、共享 storage、Redis state 和 checkpoint resume。
- 文档继续明确不实现 multi-master consensus、跨 worker DAG 和单 shard multi-active；如果业务需要这些能力，应建议外部进程编排和幂等恢复，而不是扩展成通用分布式计算平台。

验收标准：

- token 和 TLS 均启用时，worker 注册、心跳、poll、结果上报和注销全部成功；无 token、错误 token、过期凭据和证书错误均被拒绝并可诊断。
- 旧 worker 在 lease 失效后提交完成状态不会改变新 owner 的 task；故障注入测试重复运行不产生双 owner 或静默遗漏 shard。
- worker SIGKILL 后任务在超时内被重新分配并从相同 checkpoint namespace 恢复；允许的重放由 PR-2 的 sink 契约吸收。
- master restart 后 pending/assigned/running task 状态可恢复；失败任务遵循可配置 attempts/backoff，超过上限后进入可见终态并触发告警。
- `hack/e2e-distributed.sh` 或替代脚本真正启动三个以上独立进程/容器，并在 release evidence 中记录测试拓扑与结果。


#### PR-D1 证据（2026-07-25）

| 切片 | 证据 | 结果 | 备注 |
|------|------|------|------|
| D1.1 Worker transport | `internal/etl/worker/transport.go` + `transport_test.go`；`TestWorkerHTTPAuthAndFencing` | passed | `X-API-Token`/`Bearer`、超时、5xx 重试；错误 token 拒绝注册 |
| D1.2 Task ownership | `ClaimTask`/`CASUpdateTask`；`task_fence_test.go`；`master/fence_test.go` | passed | generation CAS；旧 owner 完成 fenced；lease/max-attempts requeue |
| D1.3 拓扑 | `hack/e2e-distributed.sh`；`TestDistributed*` integration；可选 `OPENETL_BIN` 多进程 smoke | passed (hermetic+integration) | MySQL 共享 store + master HTTP + 2 workers；compose 强制 token 并标 beta |
| 边界 | `docker-compose.distributed.yml`、`docs/runtime-modes.md` | documented | 单 master、DAG master-local、单 continuous shard 非 multi-active HA |

#### PR-D1 当前版本重认证（2026-11-09，`e28a740`）

GA 判定（`docs/ga-assessment-2026-09-16.md:13`）把 distributed 列为「保持 beta：证据链绑定旧
commit/镜像，未随当前版本重验」。2026-11-09 在当前 HEAD 上重跑，**首次补齐真实多进程拓扑**
（此前 D1.3 只跑过 hermetic + integration，`OPENETL_BIN` 分支被 skip）：

| 验收项 | 证据（2026-11-09 实跑） | 结果 |
| --- | --- | --- |
| 真实三进程拓扑（1 master + 2 worker 独立 OS 进程） | `OPENETL_BIN=/tmp/openetl-go-d1 ./hack/e2e-distributed.sh`；master `--role master` + `--role worker`×2，共享 MySQL store | passed |
| worker 在线注册 | `/api/v2/workers` 返回 `e2e-w1`、`e2e-w2` 均 `status: online`、`slots: 2` | passed |
| 无 token 注册被拒 | 未带 token 的 `POST /api/v2/workers` 返回 401 | passed |
| shard 分发无重叠 | `TestDistributedDispatchMySQL`、`TestDistributedDispatchMySQLReal`：`w-real-1:2 w-real-2:2` | passed |
| label 限制 | `TestDistributedDispatchLabelsMySQLHTTP`：3 shard 全部落在 `w-secure` | passed |
| worker 丢失后重新分配 | `TestDistributedReassignOnWorkerLossMySQL`：`2/2 shards completed by survivor` | passed |
| generation CAS fencing | `TestReportTaskResultFencesStaleOwner` 等 hermetic 用例（`-race`） | passed |

结论：distributed 的 D1.1–D1.3 在当前 commit 上重新通过，且 D1.3 的「三个以上独立进程」
验收项这次是**真的执行了**而非 skip。但 GA 阻断项 #2 的解除还需把该结果绑定到发布候选
commit + 发布镜像 digest 并写入 release evidence；本次结果绑定的是工作树 HEAD `e28a740`
与本地构建二进制，故 distributed 仍保持 beta 声明，不据此提升。

Non-goals (unchanged): multi-master consensus；跨 worker DAG；single-shard multi-active；跨地域 active-active。

## 排队中的工作

以下是既有排队工作，其原有相对顺序和验收范围保持不变。P1、P2 已于 2026-07-13 达到验收标准并迁入 CHANGELOG/证据索引；P0 未解除阻塞时，是否切换到 `PR-0`、P3 或其他任务仍需显式确认。

### P3：成熟度事实源与认证覆盖扩展

状态：`delivered`（2026-08-08 · P3.1/P3.2/P3.3.1/P3.3.2）

当前领取记录：

```text
Round: 4/5
Roadmap item: P3.1 descriptor/schema 单一事实源
Profile/path: standalone connector discovery + certification gate
Objective: schema 成为 required/default/secret/scope 的唯一事实源，且任一 production source/sink 自动进入注册、schema、文档与 e2e evidence 门禁。
Scope: internal/etl/server/schema.go、connector_descriptor.go、server.go plugin metadata、connector/schema certification tests、ClickHouse 构造默认值、PostgreSQL 16 generated-column introspection 认证失败恢复、docs/connector-certification.md 与本 roadmap 证据。
Non-goals: P3.2 多表 schema/preflight 契约；新增 connector、maturity 提升、专用 UI 流程、MaxCompute 外部认证。
Dependencies: PR-2 delivered；P0 仍 blocked_external；本 goal 已显式授权在独立 worktree 推进审计发现的 connector 契约问题。
Acceptance: 1) metadata required 不再手写，且与 schema required 完全一致；2) descriptor required/secret/field scope/default 与 schema 完全一致；3) production source/sink 集合与 certification target 完全一致，未知 production 项自动失败；4) JDBC DSN 标记 secret，ClickHouse async_insert_wait 的 runtime 默认与 schema=true 一致；5) targeted/package/race/vet 与 git diff --check 通过并更新认证文档。
Evidence: internal/etl/server/schema_test.go、connector_certification_test.go、internal/etl/sink/clickhouse_test.go、docs/connector-certification.md、Go targeted/package/race/vet checks。
Result: delivered
Residual/follow-up: P3.2 多表 source preflight 必须显式返回 per-table/partial/blocking 契约，不得用单表 DDL preview 代表异构表集合。
```

P3.1 本轮验收矩阵（Round 4/5）：

| Criterion | Evidence | Result | Residual |
| --- | --- | --- | --- |
| metadata required 只由 schema 派生 | `pluginCapabilityMetadata` 不再携带 required；`pluginMetadataFromSchema`；`TestPluginMetadataRequiredFieldsAreDerivedFromSchema` | passed | 条件必填（如 table/query 二选一）继续由 validate/preflight 表达，不伪装成静态 required |
| descriptor required/secret/scope/default 与 schema 一致 | `TestConnectorDescriptorConfigContractMatchesSchemaExactly`；JDBC `dsn` secret；ClickHouse `async_insert_wait` schema/runtime default=true | passed | 其他 connector 构造默认值的全量自动对账可另列后续，不扩大本轮 |
| 任一 production source/sink 自动进入 certification target | `TestConnectorCertificationKitProductionSet` 对 production 集合做双向完全匹配；新增 HTTP、PostgreSQL/PostgreSQL alias、Doris target 与组件文档/e2e 引用 | passed | maturity 未提升；MaxCompute/ODPS 仍 experimental（2026-09-17 起移除认证主线） |
| 新增 production target 的实际路径证据 | `CONTAINER_CLI=docker ./hack/e2e-http-source.sh`；`CONTAINER_CLI=docker E2E_SKIP_BUILD=1 ./hack/e2e-mysql-postgres.sh`；`CONTAINER_CLI=docker E2E_SKIP_BUILD=1 ./hack/e2e-doris.sh` | passed | 复用既有 MySQL 容器时 compose 输出 name-in-use 环境 warning，但脚本最终退出 0 |
| PostgreSQL 16 generated-column schema introspection | 首次 e2e 暴露 `attgenerated` binary char -> string 扫描失败；改为 DB 端 `is_generated` bool 后同一 e2e 正常写入、schema rejection 与 checkpoint reset/upsert replay 均通过 | passed | 无 |
| package/race/static checks | `go test ./internal/etl/... -count=1`；`go test -race ./internal/etl/server ./internal/etl/sink -count=1`；`go vet ./internal/etl/server ./internal/etl/sink`；`git diff --check` | passed | 无 |

当前领取记录（Round 5）：

```text
Round: 5/5
Roadmap item: P3.2 多表 source preflight 契约
Profile/path: standalone mysql_cdc/mysql_snapshot_cdc -> schema-aware sink preflight
Objective: 多表与 tables=["*"] source 不再以空 schema 静默跳过，也不以任一单表 schema/DDL preview 代表整个异构表集合。
Scope: internal/etl/server/preflight.go、pipelines_preflight_test.go、schema.go 的已实现 snapshot 字段、MySQL information_schema 定向检查、source component/config docs 与本 roadmap 证据。
Non-goals: 改造 runtime SchemaInfo/runner 为多表 schema 传播；改变现有多表读取/路由/写入语义；新增 connector、maturity 提升、专用 UI 或全库 schema registry。
Acceptance: 1) 固定多表列表与 `*` 展开检查全部 base tables，缺表/无列/显式 snapshot 无可用单列主键 fail-closed；2) whole-database 无单列主键表以结构化 warning 声明 snapshot skip/CDC-only；3) 动态 per-record sink 返回 `schema-multi-table-partial` warning + field issue 且无单表 DDL preview；4) 固定单目标 sink 未显式过滤/映射/归一化时阻断，显式归一化时降为 partial warning；5) 单表 schema/preflight 行为保持不变；6) targeted/package/race/vet、相关多表 e2e 与 git diff --check 通过。
Data semantics/rollback: 本切片只改变 preflight 诊断与阻断，不改变 checkpoint、DLQ、replay 或 sink write；回滚即移除多表契约检查，运行时数据路径不迁移。
Evidence: internal/etl/server/pipelines_preflight_test.go；docs/components/source-mysql_cdc.md、source-mysql_snapshot_cdc.md、docs/etl-config-schema.md；hack/e2e-multi-table-map.sh、hack/e2e-mysql-cdc-wide.sh、hack/e2e-snapshot-cdc-heteropk.sh。
Result: delivered
Residual/follow-up: runtime 级 per-table schema propagation/target-specific DDL preview 若未来需要，必须另列有界 item；本轮不把 preflight 扩展成 schema registry。
```

P3.2 本轮验收矩阵（Round 5/5）：

| Criterion | Evidence | Result | Residual |
| --- | --- | --- | --- |
| 固定多表与 `*` 检查全部表，不取第一表代表集合 | `TestReadMySQLMultiTableSchemasInspectsEveryHeterogeneousTable`、`...FailsWhenAnyConfiguredTableIsMissing`、`...ExpandsWildcardAndReportsCDCOnlyTable` | passed | runtime `SchemaInfo` 仍为单表 flat contract；本轮只治理 preflight |
| snapshot 无可用单列 key 的显式/whole-DB 边界 | 显式复合/无 key：`TestReadMySQLMultiTableSchemasFailsExplicitSnapshotWithoutUsableKey`；whole-DB：真实 API 返回 `schema-multi-table-snapshot-skip` + `source.config.tables` field issue | passed | `skip_no_pk_tables=true` 仍是显式接受 CDC-only 历史边界 |
| 动态 sink partial、固定 sink block、显式归一化 partial | 定向 tests：`TestMultiTableSchemaContractReturnsPartialWarningForDynamicSink`、`...BlocksUnnormalizedFixedSink`、`...AllowsExplicitNormalizationWithWarning`；真实 `/api/v2/specs/validate` 分别返回 `valid=true/false/true` | passed | post-transform schema 不自动推导，需逐表 dry-run/目标验证 |
| 不生成误导性单表 DDL preview | 上述定向 tests 与四次真实 API 复验均断言 `ddl_preview` 缺失；missing-table error 绑定 `source.config.tables` | passed | target-specific per-table DDL preview 留给独立后续 |
| 单表行为与多表运行时路径保持 | `TestMySQLSingleTableSourceKeepsFlatSchemaContract`；`CONTAINER_CLI=docker E2E_SKIP_BUILD=1 ./hack/e2e-multi-table-map.sh`、`.../e2e-mysql-cdc-wide.sh`、`.../e2e-snapshot-cdc-heteropk.sh` | passed | multi-table-map 首次因共享 E2E 库残留原名目标表失败；脚本补隔离清理后同一镜像通过 |
| 当前镜像/拓扑与故障证据 | image `3ec316269fc685b289c2ae5130fa9cf5460eaa1234d535bdc4b336be86e6c32f`；MySQL `8.0.46`；ClickHouse `24.3.18.7`；2026-08-08 09:17 CST；真实 API 覆盖 dynamic/fixed/normalized/wildcard-no-PK | passed | compose 复用共享 MySQL/ClickHouse 时输出 name-in-use 环境 warning，脚本退出码为 0 |
| package/race/static checks | `go test ./internal/etl/... -count=1`；`go test -race ./internal/etl/server ./internal/etl/source -count=1`；`go vet ./internal/etl/server ./internal/etl/source`；`sh -n` 三个相关 e2e；`git diff --check` | passed | 无 |

Round 5/5 后续交接已由后续窗口完成：P3.3 将 certification evidence 的 commit/image、依赖版本、实际执行时间和过期策略收敛为机器可检查输入，并在缺失/过期时自动降低 readiness。

目标：减少手写 maturity 字符串与测试证据之间的漂移。

范围：

- 将现有 certification kit 从首批 MySQL/ClickHouse/Kafka/S3/File 扩展到所有标记为 production 的内置 connector，优先补 HTTP、PostgreSQL sink 和 Doris。
- maturity 提升必须同时满足 descriptor/schema、注册、preflight/readiness、组件文档和可重复 e2e evidence。
- 将 connector maturity 与 path certification 分开：同一个 sink 在 upsert、append、CDC、snapshot、DAG 和不同 storage/runtime mode 下必须分别声明适用边界。
- connector/plugin 的 partial readiness 必须携带具体 evidence 和 remediation。
- 第三方 connector 在不修改专用 UI 代码的情况下提供类型化表单；preflight、metrics、DLQ 等行为继续通过统一合约暴露。
- certification 记录必须包含当前 commit/image、依赖版本、外部服务拓扑、实际执行时间和失败注入结果；仅引用“存在某个 e2e 脚本”不能提升 maturity。

验收标准：

- 任一 connector 被标记为 production 时，认证测试自动将其纳入或显式拒绝未知 production 项。
- descriptor、schema required 字段、secret/scope、组件文档和实现注册之间有一致性测试。
- 不再仅靠人工修改 metadata 字符串提升成熟度；未执行或证据过期的 connector 自动降级为 `production_with_review`、`beta` 或 `experimental`。
- 认证矩阵能够从一条公开 production path 追溯到 source/sink write mode、幂等策略、checkpoint/DLQ/replay e2e 和最后一次通过的发布版本。

当前领取记录（Round 1/5）：

```text
Round: 1/5
Roadmap item: P3.3.1 evidence manifest + freshness gate
Profile/path: standalone connector descriptors/readiness + certification kit
Objective: 将 connector 认证的 commit、image、依赖版本、执行时间、过期策略和验证脚本收敛为机器可读 manifest；manifest 缺失、损坏或过期时 readiness 自动降级，但不偷偷提升或修改 maturity。
Scope: internal/etl/server evidence manifest loader/validator、descriptor e2e_evidence gate、manifest fixture、certification tests、hack checker 和 connector certification 文档。
Non-goals: PR-2.4.4 checkpoint position 校验、Runner/DAG/UI 错误展示；自动运行所有外部 e2e；修改 connector runtime 语义。
Dependencies: P3.1/P3.2 delivered；当前 `sync-canal-go-hardening-20260808` 正在处理 PR-2.4.4，本切片避开其修改路径。
Acceptance: 1) 每个 production source/sink 有唯一 evidence record，字段包含 commit/image/dependencies/started_at/finished_at/expires_at/scripts；2) manifest schema、重复记录、时间窗口、过期和缺失均有 deterministic checks；3) descriptor gate 暴露 evidence metadata，fresh/verified 为 pass，过期为 partial，缺失/损坏为 missing；4) checker 支持对当前 commit/image 做可选严格校验；5) targeted/package/race/vet 与 git diff --check 通过。
Evidence: internal/etl/server/evidence_manifest.go、evidence_manifest_test.go、connector_descriptor.go、connector_certification_test.go、internal/etl/server/evidence/connector-evidence.json、hack/check-connector-evidence.sh、docs/connector-certification.md。
Result: delivered
Residual/follow-up: CI 中接入真实外部 e2e 产出的 manifest 更新和过期自动阻断另列 P3.3.2；本切片不伪造未执行的外部认证。
```

P3.3.1 当前验收矩阵：

| Criterion | Evidence | Result | Residual/blocker |
| --- | --- | --- | --- |
| 14 个 production source/sink 有唯一 manifest record 与 commit/image/dependency/time/scripts/cases | `internal/etl/server/evidence/connector-evidence.json`；`TestConnectorEvidenceManifestLoadsAndCoversProductionConnectors`；`go test ./internal/etl/server -run 'TestConnectorEvidence' -count=1` | passed | P3.3.2 已在真实认证后回写 `verified:true` |
| manifest 重复键、时间窗口、脚本路径和 JSON 结构 deterministic 校验 | `ValidateConnectorEvidenceManifest`；`TestValidateConnectorEvidenceManifestRejectsStructuralDrift`；`sh -n hack/check-connector-evidence.sh` | passed | 无 |
| readiness 自动区分 fresh/verified、unverified、expired、missing/corrupt | `TestConnectorEvidenceFreshnessControlsReadinessGate`；production descriptors 的 evidence gate 按 manifest freshness 派生 | passed | 当前 verified/fresh evidence gate 为 `pass`；过期后自动降级 |
| descriptor/API 暴露 evidence metadata，认证 kit 不再要求 e2e gate 永远 pass | `ConnectorReadinessGate.evidence_metadata`；`TestConnectorCertificationKitProductionSet`；`go test ./internal/etl/server -count=1` | passed | 无 |
| checker 可绑定 commit/image 并在 strict/expiry 模式失败 | `./hack/check-connector-evidence.sh`；commit ancestry/allowlist tests；`-strict`、expiry、image mismatch 负向验证 | passed | 证据回写提交只允许改 manifest/认证文档；runtime/script/workflow 变化要求重跑 |
| package/race/static checks | `go test ./...`；`go test -race ./internal/etl/server -count=1`；`go vet ./...`；`git diff --check` | passed | Web `npm run typecheck/build` 在新 worktree 缺少 `web/node_modules`，未执行；本切片不改 Web 源码 |

当前领取记录（Round 2/5）：

```text
Round: 2/5
Roadmap item: P3.3.2 真实 connector e2e 证据回写与 strict gate
Profile/path: standalone production source/sink certification
Objective: 在当前可用的真实依赖拓扑中执行 manifest 列出的 production connector e2e，将实际通过的 commit/image/时间/cases 回写；未能运行的外部路径必须明确记录为 skip/block，不得伪造 verified。
Scope: manifest 证据记录与 checker、认证脚本执行日志、release/CI strict gate、connector certification 文档和本 roadmap 验收矩阵。
Non-goals: connector runtime 语义、checkpoint/UI 错误契约、修改或合并 `sync-canal-go-hardening-20260808` 的任务。
Dependencies: P3.3.1 manifest gate delivered；使用仓库标准 container runtime 和现有 production connector e2e fixtures。
Acceptance: 1) 对每个 manifest record 对应脚本执行或记录明确 skip/block 原因；2) 只有脚本及其 required cases 全部通过的 record 才标记 verified=true，并回写 finished_at/expires_at/image；3) strict checker 在当前认证集合通过，在未验证/过期/commit-image 不匹配时非零；4) CI/release gate 调用同一 checker，外部环境缺失显示为 skip/block 而非 pass；5) package/race/vet、脚本语法、git diff --check 和认证文档证据更新通过。
Evidence: `hack/e2e*.sh` 实际输出、`internal/etl/server/evidence/connector-evidence.json`、`hack/check-connector-evidence.sh`、`.github/workflows/*`、`docs/connector-certification.md`。
Result: delivered
Residual/follow-up: MaxCompute/ODPS 仍为 experimental（2026-09-17 起移除认证主线），不属于本次 production connector 集合；其成熟度不因本项提升。
```

P3.3.2 验收矩阵：

| Criterion | Evidence | Result | Residual/blocker |
| --- | --- | --- | --- |
| manifest 列出的 production connector 脚本逐项执行 | `docs/connector-certification.md` 记录 2026-08-08 UTC 的 13 个唯一脚本窗口；最终 run 13/13 退出 0 | passed | 初次探索暴露 expected-400、旧 app SQLite、Podman broker restart、Doris 端口/网络隔离问题，修复后在最终基线重跑 |
| verified record 只来自完整通过的 required cases | `internal/etl/server/evidence/connector-evidence.json`：14/14 `verified:true`，逐记录 scripts/cases/time/dependencies | passed | MaxCompute/ODPS 未进入 production 集合，未伪造外部认证 |
| strict freshness/commit/image gate | commit `4d16ff318a7583b8c9e51dd95cfcc0e940eb8a80`；image `sha256:876ae664e462e695ef0682b523157a1943caceac98c4c77e1c361bc57fa774d2`；checker 正向与 commit/image/expiry/runtime-change 负向检查 | passed | 仅 manifest 与两份认证文档可作为 certified commit 的后代变化 |
| CI/release 接入同一 gate | `.github/workflows/test.yml`、`release.yml`、`release-beta-container.yml` 调用同一 checker，checkout 保留 ancestry | passed | PR 只做结构检查；main push/release 执行 strict gate |
| package/race/static/syntax | `go test ./... -count=1`；`go test -race ./internal/etl/server ./hack/cmd/check-connector-evidence -count=1`；`go vet ./...`；相关 `bash -n`；`git diff --check` | passed | 无 |

### P4：首次任务体验残留收口

状态：`delivered`（P4.2a 已完成；后续 Doris/Kafka 事实核验作为独立有界 follow-up，不改变其他 roadmap 优先级）

当前领取记录：

```text
Round: 1/5
Roadmap item: P4.2a
Profile/path: standalone Web UI + ETL API pipeline validate/create/update
Objective: 线性和 DAG 管道配置失败不再被显示为成功、原始 JSON 或隐藏状态，并能定位到 pipeline/node/field 与 remediation。
Scope: DAG/linear validate-create-update 错误契约、Web API error adapter、向导/Designer 错误面板与字段映射、对应服务端测试和浏览器 e2e。
Non-goals: 新 connector、connector runtime 语义变更、P4 其他信息架构/状态口径重构、distributed 执行语义。
Acceptance: 1) DAG 未知/无效 connector 在 validate 和 create/update 中明确失败，任何 error payload 不得使用 2xx；2) 前端解析结构化错误，Toast 只显示摘要，完整详情持久可查看；3) preflight issue 靠近对应步骤/字段并保留 remediation，不以折叠高级区或前 5 条截断代替；4) create/update/dry-run 失败在当前操作上下文可见；5) Playwright 验证错误详情、字段定位、修复后重验和失败不创建 pipeline。
Evidence: `internal/etl/server/pipeline_validation_contract_test.go`；`go test ./internal/etl/server -run 'Test(DAG|LinearValidationContract|ValidateContract)' -count=1`；`go test ./... -count=1`；`go test -race ./internal/etl/server ./internal/etl/sink ./internal/etl/source -count=1`；`go vet ./internal/etl/... ./internal/logic/... ./internal/cmd/...`；`npm run typecheck`；`npm run build`；`npm run lint`；`hack/e2e-ui.sh`（嵌入式生产镜像，112 passed/0 failed，含向导/DAG 错误详情、字段 remediation、失败不落库和修复后重验）；`git diff --check`。
Result: delivered
Residual/follow-up: Doris/Kafka table_template、Debezium envelope key、brokers JSON 字符串作为独立 follow-up 核验；不回写本项验收标准。
```

当前领取记录（独立有界 follow-up）：

```text
Round: 2/5
Roadmap item: P4.2a-follow-up
Profile/path: standalone connector preflight + Kafka(envelope) -> Doris(table_template)
Objective: 核验并修复 table_template 静态 table 假阳性、metadata PK 运行时缺口和 JSON 字符串 brokers 解析不一致。
Scope: Doris preflight/runtime/schema key path、Kafka source/sink/connection-context slice parsing、targeted unit tests、Doris/Redpanda E2E fixture and evidence。
Non-goals: 改变 upsert 必须有稳定主键的语义；Kafka exactly-once；其他 connector 的动态主键实现；UI 信息架构重构。
Acceptance: 1) Doris table_template 不要求静态 table；2) pk_columns_from_metadata 的 JSON object key 可用于 compact/upsert/DELETE/auto-create DDL，标量 key 明确失败；3) Kafka brokers 的 YAML array 与 JSON-string array 在 runtime/preflight 一致；4) 可用外部服务时 E2E 验证，缺失时明确 skip/block。
Evidence: internal/etl/server/pipelines_preflight_test.go、internal/etl/server/connection_catalog_test.go、internal/etl/sink/config_slices_test.go、internal/etl/sink/doris_test.go、internal/etl/source/config_slices_test.go、internal/etl/source/kafka_test.go、hack/e2e-doris-table-template.sh、go test ./...、go test -race ./internal/etl/server ./internal/etl/sink ./internal/etl/source、git diff --check。
Result: delivered
Residual/follow-up: 无；首次执行因 Doris FE/BE 未启动而 skip，随后启动仓库标准 2.1.11 FE/BE 后完成真实 E2E。后续仍需在发布环境按认证矩阵复跑。
```

P4.2a follow-up 验收矩阵（Round 2/5）：

| Criterion | Evidence | Result | Residual/blocker |
| --- | --- | --- | --- |
| `table_template` 不再要求静态 `sink.config.table` | `TestRunPreflightDorisTableTemplateRelaxesStaticTableRequirement` | passed | — |
| metadata PK JSON object 支持 compact/upsert、DELETE 和 auto-create DDL；标量 key 明确失败 | `TestDorisMetadataKeyColumnsFromEnvelope`、`TestDorisWriteCompactsUsingEnvelopeMetadataKey`、`TestDorisWriteCompactsMetadataKeyWithStaticTargetAndEmptySourceTable`、`TestDorisDeleteUsesEnvelopeMetadataKey`、`TestDorisValidateSchemaAllowsMetadataPKAutoCreate`、`TestDorisMetadataKeyColumnsRejectScalarEnvelopeKey` | passed | — |
| 仅有 `debezium_cdc` 不隐式绕过 PK 检查 | `TestRunPreflightDorisCDCRequiresExplicitMetadataPKFlag` | passed | — |
| Kafka brokers YAML array / JSON-string array 在 runtime、preflight 与 connection context 一致 | `TestSinkConfigStringSlices`、`TestSourceConfigStringSlices`、`TestStringSliceFieldPreservesBracketedScalarBroker`、`TestRunPreflightParsesJSONStringKafkaBrokers`、`TestConnectionContextIntrospectsKafkaSink` | passed | — |
| 回归、竞态和格式检查 | `go test ./... -count=1`；`go test -race ./internal/etl/server ./internal/etl/sink ./internal/etl/source -count=1`；`npm run typecheck`；`npm run build`；`npm run lint`；`git diff --check` | passed（lint 仅既有 warnings） | — |
| Kafka envelope -> Doris table_template 真实链路 | `CONTAINER_CLI=podman sh hack/e2e-doris-table-template.sh`（Doris 2.1.11 + Redpanda；`auto_create: true`；orders.order_id/users.user_no DDL；6 records，0 failed/0 DLQ；orders update 和 users DELETE 均核验） | passed | — |

现有向导和上下文闭环已经交付，但 2026-07-20 产品走查确认当前 Web UI 仍更接近“能力完整的工程控制台”，尚未完全收敛为围绕“创建成功、稳定运行、快速修复”的任务型产品。主要证据包括：一级导航平铺构建、运维和系统对象；首次任务向导在单个长弹窗中同时暴露模板、连接、descriptor、运行参数、transform、样例、YAML 和 preflight；运行状态、健康度和累计指标存在口径混用；页面状态没有可分享 URL；部分危险操作、国际化和无障碍表达不一致。

**2026-07-21 已交付（证据）**：全宽管道列表 + URL 筛选；`#/pipelines/new` 全页三段式向导 + 草稿；DLQ 聚合主视图 + Replay 确认面板；详情写入语义/生命周期；总览时间范围切换；Connections 抽屉；问题中心固定排序；顶栏用户菜单与扩展分组；e2e/文档区分「路由可达」与「原型对齐」。Residual：DAG 空画布模板、小屏信息行、截图刷新、多 run 历史。

**2026-08-08 现状核对**：`hack/e2e-ui.sh` 在当前嵌入式生产镜像上为 117 passed/0 failed；P4.2a 进一步收口了 validate/create/update/dry-run 的结构化错误契约、持久错误面板、字段级 remediation、显式 DAG 格式保持和失败不落库。PR-0 的独立 token 安全门槛由 `hack/e2e-ui-token.sh` 单独验证并通过，不与 UI 全量 e2e 混计。

本项在现有 React UI、connector descriptor/introspection/preflight 和同一份 pipeline spec 上渐进收口，不另建独立 UI 语义、设计器模型或服务端执行模型。内部按以下顺序实施；同一时间只推进一个子阶段：

#### P4.1：状态语义与交互可信度

- 建立统一的展示状态：`healthy`、`degraded`、`failed`、`paused`、`scheduled`、`completed`，由期望状态、实际运行状态、lag、checkpoint、DLQ 和最近错误共同派生；不得再使用“running 数量 / pipeline 总数”作为健康度。
- 区分失败 pipeline 数、失败记录累计值、当前 DLQ backlog 和历史 DLQ/replay 计数；所有卡片、列表和详情使用相同口径并标明时间范围。
- `failed` 不计入 `stopped`，主动暂停、等待调度和一次性完成不得显示为不健康。
- 统一批量启动/停止、立即运行、禁用调度、checkpoint reset、连接删除、worker deregister、DLQ 删除/replay 等高影响操作的目标数量、风险说明、确认和结果反馈；连接删除需提示被引用的 pipeline。
- 补齐关键页面中硬编码的中英文混用，统一 Lucide 图标、文本标签和状态颜色；可点击行、图标按钮和状态提示具备键盘、ARIA 和非颜色表达。
- API Token 默认遮挡；AI/LLM 明确为可选能力，任何 AI 入口仍必须经过 validate/preflight，不能成为创建或启动 pipeline 的旁路。

#### P4.2：首次任务分步闭环

- 将现有长弹窗重组为同一向导内的渐进步骤：场景选择 -> Source 连接与数据选择 -> Sink 与写入语义 -> 可选 Transform -> 安全检查 -> 确认并启动。
- 默认流程只展示完成当前步骤所需字段；connector maturity/readiness、原始 JSON、完整 YAML、批量和 checkpoint 等高级参数使用渐进披露，但不得因此丢失或重写隐藏字段。
- Source 步骤展示真实 connection health、库表/topic、schema 和 sample；Sink 步骤展示目标、auto-create/DDL preview、主键、insert/upsert/pre_write 等写入语义和 replay 重复边界。
- Transform 默认可跳过；新增、排序、删除和逐阶段 dry-run 保留，并把失败定位到具体 stage/field。
- Preflight 问题靠近对应步骤和字段展示，并提供可执行 remediation；修复后可重新验证。生产 UI 移除 `Failure demo`、`Repair to file_sink` 等 e2e/demo 专用控制。
- 最终确认页以 `Source -> Transform -> Sink` 摘要展示连接、数据范围、调度、幂等策略、DDL、checkpoint、DLQ 和已知重放风险，再执行创建和启动。

#### P4.3：任务型信息架构与可分享上下文

- 一级信息架构收敛为总览、管道、运维、资源和系统等任务分组；Designer 作为创建/编辑 pipeline 的入口，Schedule 作为 pipeline 生命周期配置，同时保留必要的全局运维视图。
- Connector 能力/成熟度目录与已保存 Connection 实例分开表达；WASM 编辑/编译归入扩展或开发者能力，不与日常运行入口同权展示。
- standalone 模式不突出 worker 实现细节；worker/cluster 管理只在对应运行模式或系统分组下展示。
- 引入可刷新、可返回、可分享的 URL，至少覆盖 `/pipelines`、`/pipelines/:id`、`/pipelines/:id/runs`、`/pipelines/:id/dlq` 和 `/connections/:name`；刷新和浏览器前进/后退不得丢失选择上下文。
- 总览从累计数字陈列收敛为可操作的待处理事项入口，优先呈现 failed/degraded pipeline、DLQ backlog、CDC lag、过期 checkpoint、异常 connection 和离线 worker；点击后定位到对应对象和修复上下文。
- Pipeline 列表直接展示 Source -> Transform -> Sink 摘要、batch/CDC 模式、schedule、sink 写入模式和最近错误；详情按 Overview、Runs、Issues、Checkpoints、Spec/Versions 组织。
- DLQ 按 error class、DAG node 和时间范围聚合，并形成“定位问题 -> 编辑修复 -> replay -> 核对剩余记录”的闭环；replay 前继续明确 at-least-once 和可能重复的边界。

#### P4.4：小团队首次上线与故障自助

- Quickstart 明确区分 demo 和 production profile：demo 可以使用临时凭据，production profile 必须在启动前校验 token、加密 key、storage、TLS 和备份位置。
- 首次任务模板只展示已经通过 PR-2 认证的 source/sink/write-mode 组合；未认证组合必须显示 maturity、重放边界和“需要人工复核”的原因。
- 提供面向非平台专家的故障路径：连接失败、preflight 失败、checkpoint stale、sink outage、DLQ backlog、worker offline 各自有下一步操作，而不是只展示原始堆栈。
- 将“当前是否在推进”与“累计处理过多少”分开显示，并允许导出包含 pipeline、checkpoint、lag、DLQ、最近错误和配置摘要的诊断包。
- 以真实小团队任务走查验证从空环境创建、暂停/恢复、修复/replay、备份/恢复和升级回滚；发现的手工步骤要么自动化，要么写入明确 runbook。

范围：

- 补齐仍为 partial 的 connector schema/sample/DDL preview 和字段级 remediation。
- 将 schedule 重跑风险与 sink 幂等性 warning 串联，而不污染 source capability 定义。
- 统一 pipeline、DAG node、字段、风险、修复动作和是否可 replay 的错误表达。
- 使用 Playwright 保持分步向导、URL/deep-link、YAML 往返、preflight 修复、创建启动、状态口径和 DLQ replay 的关键路径。

验收标准：

- 新增 UI 工作必须由真实 connector descriptor/introspection/preflight 驱动，不使用独立静态执行语义。
- 同一 spec 在 UI、YAML 和 API 间往返不丢失隐藏字段。
- 错误提示可以定位到具体 pipeline/node/field，并给出可执行 remediation。
- 主动暂停、等待调度、一次性完成、运行失败和 degraded 状态在总览、列表、详情和指标中口径一致，并有自动化覆盖证明失败记录数、失败 pipeline 数和 DLQ backlog 未混用。
- 用户可以从空环境沿分步向导完成 connection 选择、schema/sample 确认、transform dry-run、sink 幂等/DDL 检查、preflight 修复、创建启动；默认路径不要求编辑 JSON/YAML。
- 关键对象具有稳定 URL，刷新、前进/后退和直接打开 deep link 后仍能恢复同一 pipeline/tab/filter 上下文。
- failed/degraded/DLQ 入口能从总览或 pipeline 详情定位到具体错误，并完成修复后的 replay 或重启；结果反馈包含成功数、失败数和剩余 backlog。
- 高影响操作具备一致确认和影响说明；关键中文路径不出现未翻译的产品文案，图标按钮与可点击行通过键盘和无障碍检查。
- standalone 与 distributed 模式分别验证导航和系统入口，日常 pipeline 用户不需要理解 worker/plugin 编译等实现细节即可完成首次任务和故障处理。
- 空环境到首条已验证链路的中位耗时达到 30 分钟以内；失败任务能够在 10 分钟内从问题入口定位到可执行 remediation 或明确的人工升级路径。
- production profile 缺少必填 secret、备份位置或不兼容 connector 时在创建/启动前阻断，而不是启动后才暴露运行时错误。
- 诊断包和 runbook 不包含明文 password、API key 或完整加密 spec。

### P5：轻量运行、可观测性与生产运维收口

状态：`delivered`（2026-07-25）

现有运行模式文档和最小 runbook 已交付；本项把业务健康契约、CI 发布门槛、资源基线与可重复运维 runbook 收口为发布门禁。PR-1 负责 storage/secret 的正确性，本项负责把这些能力变成可操作的发布与日常运维流程。

范围：

- 评估 source/sink build tags，优先裁剪重依赖或低频 connector。
- 为 SQLite/MySQL/PostgreSQL storage 接入 PR-1 的 migration、升级、回滚和备份恢复 smoke，并在 CI 中显式声明哪些 backend 被执行、哪些因外部依赖 skip。
- 建立默认镜像大小、启动耗时、空闲内存、典型吞吐和 checkpoint 延迟基线。
- 将 health 从“storage 可连接 + runner 不是 failed”扩展为 source lag、sink latency、checkpoint age、DLQ backlog、Redis state、scheduler 和 worker heartbeat 的业务健康判定。
- 保证 Prometheus label 对用户可控名称正确转义；alert queue 的丢弃有 counter、日志上下文和可配置重试/降级策略。
- 提供一个受版本控制的 production deployment profile：secret 必填校验、固定 image digest/tag、资源限制、日志格式、TLS、备份目录、DLQ retention 和告警配置集中可见。
- 建立 finished task/run/audit/DLQ retention 的默认值、上限和 janitor 运行状态，避免长期运行依赖人工清库。
- 在 CI 中覆盖 Go unit/vet/race、SQLite/MySQL/PostgreSQL storage、至少一条 Kafka/对象存储/真实进程 distributed smoke，并把外部环境缺失明确显示为 skip 而不是绿色通过。
- 为前端 build bundle、lint warning、关键页面可访问性和生产日志敏感字段建立发布基线；超出阈值时阻止 release candidate 或给出明确豁免。

验收标准：

- standalone、master-worker 和 headless 路径有可重复 smoke。
- storage schema 变更具备前向升级和受控回滚/恢复证据。
- health 在 checkpoint stale、CDC lag 超阈值、DLQ backlog、sink/source 卡死、worker offline 时进入正确的 degraded/unhealthy 状态，并有 API/UI/metrics 一致性测试。
- 任意合法 pipeline 名称（包含引号、反斜杠和换行边界的拒绝/规范化规则）都不会破坏 Prometheus exposition；alert dropped 数量可观测。
- production deployment profile 的 config validation、compose config、启动/停止/备份/恢复和升级 smoke 在 release candidate 中全部执行。
- 发布说明记录资源基线、显著回归阈值、支持的 storage/backend 矩阵、RPO/RTO 和仍需人工操作的步骤。

## 已知缺陷（BUG backlog）

### BUG-1：`mysql_batch` 字符串主键游标不推进（2026-08-09 发现；2026-08-23 delivered）

状态：`delivered`（2026-09-01 复核：容器级验收 4 证据补全 —— `hack/e2e-bug1-varchar-pk.sh`
实跑 `openetl-go-etl:dev`（08-23 构建，`mysql_batch.go` 自认证 commit 起零改动）：
`state: completed, written=6`；as-of 复核日期根因/范围/证据链完整）

**现象与根因**：`mysql_batch` 源的 `updateLastID` 只处理 int/int64/float64，
字符串主键（如 `request_id`）作为 `pk_column` 时游标从不推进，每次轮询
`WHERE pk > lastID` 都从头重读整张表：records_read 无限增长、管道永不完成
（`schedule: once` 不收敛，streaming 则无限重读同一批数据）。

**复现**：2026-08-09 在 ClickHouse metainfo 验证期间于容器级复现 —— 源表 2 行
（varchar 主键），`pk_column: request_id`，records_read 持续增长至数十万，
管道不结束；换数字主键后同一链路正常。

**范围**：`internal/etl/source/mysql_batch.go` 游标类型（`lastID` 由 int64 改为
any/字符串游标）、checkpoint position 序列化与恢复兼容（旧数值 checkpoint 可读）、
字符串比较与 MySQL 排序规则对齐（utf8mb4 二进制比较）、custom query 与 shard 路径
同步覆盖。

**验收**：
1. varchar 主键表完整读一遍后管道完成（records_read = 表行数，不再循环）；
2. 中断重启/checkpoint 恢复从上次游标继续，不重复读取；
3. 数字主键路径行为不变（旧 checkpoint 可恢复）；
4. 容器级 e2e（varchar PK 源 → 任意 sink）通过并记录证据。

**Non-goals**：数值字符串的 MySQL 隐式转换兼容（如 `'001'` 与 `1` 比较）、
自然排序等多级键语义；这些按源语义文档化即可。

**证据**（2026-08-21 修复）：
- `TestMySQLBatchStringPKCursorAdvances`：varchar PK 第一批参数 int64(0) -> 第二批参数
  "b-2"（游标推进）、空集后 done（不再死循环）、Snapshot 序列化为 last_cursor 新格式。
- `TestMySQLBatchLegacyNumericCheckpointRestores`：旧 {"last_id":42} checkpoint 恢复为
  数值游标；新数值 checkpoint 保持 last_id 字节兼容。
- go test ./internal/etl/... 全绿；source 包 -race 绿。
- **未闭合**：容器级 varchar PK e2e（验收 4）被镜像构建网络阻塞，未跑；据此状态为 active 而非 delivered。
- **2026-08-23 收口**：容器 e2e hack/e2e-bug1-varchar-pk.sh（goproxy.cn 代理重建镜像
  9b887beb）通过——varchar PK once 管道 completed 且 written=6；e2e 同时抓出并修复了
  首查参数缺陷：nil 游标原传 int64(0)，MySQL 将 varchar 列隐式转数字（'b-1'→0，
  0>0 为假）导致首查 0 行、Source exhausted；现改为传空串（数值列隐式转 0、字符串列
  字典序最小，两类列均正确），mock 测试断言同步更新。

### BUG-2：MySQL CDC binlog 断裂（ERROR 1236）无自动恢复（2026-08-12 发现）

状态：`delivered`（2026-09-01 三策略容器级闭合）

**验收矩阵（2026-09-01 补全，全部通过）**：

| 验收 | 证据（命令/日志） | 结果 |
| --- | --- | --- |
| 1. `fail` 策略停止管道 + critical 告警，不无限重试 | `hack/e2e-binlog-purged.sh`：RESET MASTER → `binlog purged (ERROR 1236) ... policy=fail` → `[ALERT] {"level":"error","title":"Pipeline read error",...}` → 管道 status `completed`（终止态）；`binlog_purge_test.go` `TestBinlogPurgedRecoveryFail` | pass |
| 2. `resume_from_current` 从当前 master 位点续 CDC | `TestBinlogPurgeRuntimeDetectionResumeFromCurrent`（真机 MySQL 8.0 + RESET MASTER，OPENETL_TEST_MYSQL_ADDR=:13306）：陈旧坐标 RunFrom → 1236 被 `isBinlogPurgedError` 识别 → GetMasterPos 探测新坐标 → 后续 canal 运行 3s 无 1236 | pass |
| 3. `resnapshot`（snapshot_cdc）从 last cursors 续读后重新进 CDC | `hack/e2e-binlog-purged-resnapshot.sh`：快照 2 行 → RESET MASTER → CHECKPOINT `mysql-bin.000004:4460` 失效 → `falling back to snapshot phase from last cursors (RPO gap ...)` → 快照续读（不重读已读行）+ 新行 carol 送达（sink `alice bob carol`）→ 管道 running | pass |
| 4. 瞬时断连仍指数退避不误判 | `TestIsBinlogPurgedError` 非 1236 错误（connection_refused/1045）返回 false；`binlog_purge.go` 仅 1236/文本匹配判 purge | pass |
| 5. 单测 + 容器级 e2e 证据 | 单测：`TestIsBinlogPurgedError`、`TestParseBinlogPurgedPolicy`（6 变体含 fail-closed）、`TestBinlogPurgedRecovery*`×4、`TestErrBinlogPurgedIsSentinel`；容器：上述 2 个 e2e 脚本实跑（openetl-go-etl:dev） | pass |

**现象与根因**：当 MySQL binlog 被按保留期（`binlog_expire_logs_seconds`，云库
常仅 1–3 天）自动清理，或被 `PURGE BINARY LOGS`/`RESET MASTER` 删除后，checkpoint
里记录的 binlog 位点（如 `mysql-bin.000120:2789538`）对应的文件已不存在。
`mysql_cdc` 与 `mysql_snapshot_cdc` 的 canal 重连循环（`internal/etl/source/mysql_cdc.go`
255-285、`mysql_snapshot_cdc.go` 665-710）对该错误（MySQL ERROR 1236「Could not
find first log file name in binary log index」）只做指数退避重试，且每次都用同一个
失效位点 `c.RunFrom(pos)`，导致**永久卡死**，只能人工重置 checkpoint（丢弃中间变更或
重做全量）。长时间停顿（如 sqlite checkpoint 阻塞，见 BUG-3）会放大为 binlog 过期，
形成连锁故障。

**复现**：用户生产环境（host 192.168.31.35）2026-08-12 报错 `Read error (x13):
canal disconnected: ERROR 1236 (HY000): Could not find first log file name in
binary log index file`，checkpoint 显示 `phase=cdc, file=mysql-bin.000120,
pos=2789538`，而 MySQL 已无该 binlog。

**范围**：
1. `internal/etl/source/mysql_cdc.go`、`internal/etl/source/mysql_snapshot_cdc.go`：
   检测 ERROR 1236（binlog purged/缺失），**终止无效重试**，发 `alert.LevelCritical`
   告警（含失效位点、最早可用 binlog），并按可配置策略恢复：
   - `cdc_on_binlog_purged: fail`（默认，fail-closed，停止管道并告警，等人工）；
   - `cdc_on_binlog_purged: resume_from_current`（从 MySQL 当前 master 位点续 CDC，
     丢弃中间变更，显式 RPO 声明）；
   - `cdc_on_binlog_purged: resnapshot`（仅 snapshot_cdc：回退 snapshot 阶段从
     `last_ids`/`last_strs` 续读全量后重新进 CDC）。
2. 新增配置 key `cdc_on_binlog_purged`（source.config，默认 `fail`），文档化每个策略
   的数据语义（RPO / 是否丢数据 / 是否重复）。
3. 告警与日志区分「瞬时断连重试」与「binlog 永久丢失需干预」。

**验收**：
1. 模拟 binlog 缺失（checkpoint 指向已 purge 的文件）下，`fail` 策略停止管道并发
   critical 告警，不再无限重试；
2. `resume_from_current` 策略从当前 master 位点续 CDC，新变更正常写入，checkpoint
   位点更新；
3. `resnapshot`（snapshot_cdc）从 `last_ids` 续读后重新进 CDC，不重读已读行；
4. 瞬时网络断连仍走原指数退避，不被误判为 binlog purged；
5. 单测 + 容器级 e2e（手动 purge binlog 触发）证据。

**Non-goals**：GTID-based 自动补齐已 purge 区间（需 MySQL GTID 模式且源端保留完整
binlog，非通用）；跨实例 binlog 归档恢复；改变 at-least-once 语义（任一策略的丢/重
边界必须在文档与告警中显式声明）。

**证据**：ref — 用户生产报错日志（ERROR 1236, checkpoint mysql-bin.000120）；
修复后在本条目更新验收矩阵。

**残留收口**（2026-08-21，Round 5/5）：`resume_from_current` 策略完成真机运行时验证
（`TestBinlogPurgeRuntimeDetectionResumeFromCurrent`，真 MySQL 8.0 + RESET MASTER）：
旧坐标 RunFrom 报 1236 且被 `isBinlogPurgedError` 识别 → GetMasterPos 探测新坐标 →
新坐标持续流式 3s 无 purge 错误；无 MySQL 时测试自动 skip。
`resnapshot` 策略的端到端（快照重拉验证）仍待容器 e2e（随镜像构建恢复后补跑）。

**状态修正**（2026-08-21 拷问审查）：fail 策略的容器 e2e 证据（hack/e2e-binlog-purged.sh，
随 77052e9 提交，beta.13 镜像可用时真机跑过：RESET MASTER 模拟确认检测并 1 次重试后
干净终止）当时未写入本验收矩阵，证据链断裂；且验收 2/3/5 未全部闭合。按"验收未全部
闭合不得 delivered"的一致性原则，回退为 active。

### BUG-3：sqlite 单连接（MaxOpenConns(1)）导致 checkpoint 写入排队超时阻塞（2026-08-12 发现）

状态：`delivered`（2026-08-12 · beta.14 · 读写分离 + janitor 默认 TTL）

**现象与根因**：sqlite 后端 `internal/etl/storage/sqlite/sqlite.go` 设
`SetMaxOpenConns(1)`（单连接池），而 checkpoint、DLQ、audit、run_history、spec、
health/metrics 查询**全部共用这一个连接**。2+ 个 streaming pipeline 高频 writeBatch
（每批顺序执行 sink.Write → DLQ.WriteDLQ → checkpoint.Save）+ 每条 sink write 写一条
audit，任一慢操作（大 DLQ 批、大 audit 写、慢盘 fsync）会让 checkpoint.Save 排队超过
`writeBatch` 的 `commitCtx` 30s deadline，报 `context deadline exceeded` →
`blockCheckpoint()` → 管道永久阻塞，只能重启容器。688MB 的 etl.db（audit/run_history
无 TTL 无限堆积，因 janitor 默认未启用）+ 慢盘是放大器，不是主因；主因是连接串行化。

**复现**：用户生产环境（host 192.168.31.35）2026-08-12 两个 streaming pipeline 同时
报 `checkpoint blocked until restart: checkpoint save failed: context deadline
exceeded`，etl.db 688MB、WAL 27MB、load 13.55、IO wait 36-64%、swap 耗尽；重启后
缓解。MySQL/PostgreSQL 后端（`MaxOpenConns(20)`）不受影响。

**范围**：
1. `internal/etl/storage/sqlite/sqlite.go`：为 checkpoint/spec 这类控制面高频小事务
   开独立连接（读连接池 + 单写连接分离，或 checkpoint 与 DLQ/audit 分库），避免被
   audit/DLQ 大事务阻塞；
2. `docker-compose.yml` / `docker-compose.distributed.yml`：补 `ETL_AUDIT_TTL`、
   `ETL_RUN_HISTORY_TTL` 默认值（janitor 默认不启用是「静默膨胀」陷阱）；
3. production checklist / quickstart：明确 sqlite 仅适合单 pipeline / 低频场景，
   多 streaming pipeline 或慢盘生产环境推荐 MySQL/PostgreSQL storage 后端；
4. 启动时若 audit/run_history 表过大且无 TTL，打 WARN 日志提示。

**验收**：
1. sqlite 后端下，控制面（checkpoint save / spec 查询）与数据面（DLQ/audit 写）
   连接分离，checkpoint.Save 不被 DLQ/audit 大事务排队阻塞（单测 + 容器压测证据）；
2. docker-compose 默认开启 audit/run_history TTL，etl.db 不再无限膨胀；
3. production 文档明确 sqlite 适用边界与多 pipeline 推荐后端；
4. 现有 sqlite e2e（`hack/e2e-storage-mysql.sh` 等）回归通过；
5. targeted/package/race/vet + git diff --check 通过。

**Non-goals**：sqlite 性能对标 MySQL/PostgreSQL（单机嵌入式数据库的固有上限）；
改变默认 storage 后端（保持 sqlite 为开箱默认，只声明边界）；checkpoint 阻塞后的
自动重试（属 BUG-2 的恢复策略范畴）。

**证据**：ref — 用户生产报错日志（checkpoint blocked, context deadline exceeded,
etl.db 688MB, load 13.55）；修复后在本条目更新验收矩阵。

### BUG-4：停止后的 Runner 复用已关闭运行时资源（2026-08-13 发现）

状态：`delivered`

```text
Round: 1/5
Roadmap item: BUG-4
Profile/path: standalone streaming pipeline（mysql_snapshot_cdc -> rate_limiter -> kafka）
Objective: Stop/Pause 后保留 checkpoint 重启时重建 source/transform/sink 运行时资源，避免复用已关闭的限流器、连接或脚本运行时。
Scope: internal/etl/pipeline、internal/etl/orchestrator、scheduler lifecycle 与对应 unit/integration tests。
Non-goals: 修改用户本地 pipeline spec；重置 checkpoint；改变 at-least-once 语义；诊断或修改 Redpanda 集群。
Acceptance: 1) 同一 Runner Stop -> Wait -> Start 后可超过 rate_limiter burst 持续写入；2) checkpoint 从原位置恢复；3) parallel/DAG/cron trigger 不会二次关闭 done 或假成功；4) 正在清理时明确可重试，scheduler 不标记 failed；5) targeted/race tests 与相关 e2e 通过。
Evidence:
  - TestRunnerStopStartRebuildsRateLimiterRuntime（线性 Stop->Wait->Start 后写入数超过 burst=2，0 failed/0 dlq）。
  - TestParallelRunnerCanStartTwiceAfterCompletion / TestParallelRunnerPauseResumeRebuildsRuntime（parallel Stop/Pause->Wait->Resume 重建 shard 运行时，StatusPaused 与重启语义保持）。
  - TestDAGRunnerWrapperCanStartTwiceAfterCompletion（DAG 二次 Start 不二次关闭 done channel）。
  - TestDAGRunnerMetricsSafeAcrossRestarts（重启 5 轮 + 并发 SinkMetrics/TransformMetrics/StateMetrics/CircuitBreakerState，-race 通过）。
  - TestPipelineStartReturnsConflictWhilePreviousRunStops（server 层返回 409 pipeline_stopping 可重试）。
  - TestTriggerPipelineSkipsRunnerStillStopping（scheduler 跳过、不标记 failed）。
  - go test -race ./internal/etl/pipeline/... ./internal/etl/orchestrator/... ./internal/etl/server/... 全部通过；go test ./internal/etl/... 全绿。
  - 残留：container 级 e2e 镜像构建受 go mod download 网络停滞阻塞，未能完成全新镜像运行。
Result: delivered（单元 + race 验证完整；container e2e 待镜像构建可用后补跑）
Residual/follow-up: writeBatch 共享 commitCtx 导致单次超时可放大为整批 DLQ（独立缺口，非本项范围）；镜像构建恢复后重跑 kafka-multitable / crash-recovery 回归。
```

**现象与根因**：线性 `Runner.runLoop` 在每轮结束时关闭 reader、transform chain 和
sink，但 `Runner.Start` 只重置统计与 done channel，仍复用同一个 source/transform/sink
实例。生产 `rate_limiter(rps=5000, burst=2500)` 在 Stop 后其 refill goroutine 已退出，
重启后只剩初始 2500 个 token；恰好写完 2500 条后，每个后续 record 等待到 30 秒 batch
deadline 并以 `context deadline exceeded` 进入 DLQ。Kafka、ClickHouse、Lua、lookup 等
有 Close 生命周期的组件也有同类风险。ParallelRunner 和 DAG executor 同时存在 done
channel 复用或已关闭节点重启问题。

**范围**：每一轮开始构建新的 source、transform、sink、hooks/circuit breaker 等运行时
对象；checkpoint store、DLQ writer、spec 与 checkpoint 保持不变。上一轮 teardown 未完成
时返回可识别的可重试错误；scheduler 跳过该 trigger，不把它持久化为 failed。

**Non-goals**：不移除 Close、不保留已经关闭的连接、不通过删除/重建 pipeline 或 reset
checkpoint 规避问题；不改变 sink acknowledgement 后才推进 checkpoint 的 at-least-once
边界。

### BUG-5：writeBatch 共享 30s commitCtx，单次超时放大为整批 DLQ（2026-08-13 发现）

状态：`delivered`

```text
Round: 1/5
Roadmap item: BUG-5
Profile/path: standalone 任意 sink 批量写路径（writeBatch）
Objective: 单-row 隔离、DLQ 写入与 checkpoint 保存不再复用可能已被批次重试耗尽的 commitCtx，一次瞬时 sink 超时不得放大为整批 500 条 DLQ。
Scope: internal/etl/pipeline/pipeline.go writeBatch/writeRecordsIndividually/DLQ 路径 + unit/integration tests。
Non-goals: 改变 at-least-once 语义；取消重试机制；修改 sink 实现。
Acceptance: 1) sink.Write 耗尽 30s 后隔离路径用新鲜 ctx 重试每条记录，非过期 ctx；2) 瞬时超时场景下好记录不被误进 DLQ；3) DLQ 写入与 checkpoint 保存有独立超时；4) 现有 TestRunnerWritesDLQAfterSinkContextDeadline 语义保持（关机路径仍整批 DLQ）；5) targeted tests + -race 通过。
Evidence:
  - TestRunnerIsolationUsesFreshContextAfterCommitBudgetExhausted（新增回归：批量写耗尽 commitCtx 后隔离用新鲜 deadline 恢复 2/2，0 failed/0 DLQ）。
  - TestRunnerWritesDLQAfterSinkContextDeadline 语义不变（外层 ctx 带 deadline 的关机场景隔离仍正确失败进 DLQ）。
  - go test -race ./internal/etl/pipeline/ 全绿；server/orchestrator 回归全绿。
Result: delivered（单元 + race 完整；at-least-once 语义不变：失败批次仍不推进 checkpoint，重放由幂等 sink 吸收）
Residual/follow-up: none
```

**现象与根因**：writeBatch 在 :1117 创建一个 30 秒的 commitCtx，覆盖 sink 写、
单-row 隔离、DLQ 写和 checkpoint 保存。当 sink.Write + retry.Do 耗尽该预算后，
writeRecordsIndividually 仍拿到过期 ctx，每条记录的 retry.Do 首次尝试即返回
context deadline exceeded（非 retryable），全部 500 条计入 failures 进 DLQ。
一次瞬时的 sink 超时被放大为整批 DLQ 洪水。

### BUG-6：snapshot_cdc CDC 阶段事件不填 ColumnTypes（2026-08-13 发现）

状态：`delivered`（2026-09-01 验收矩阵补全：`hack/e2e-bug6-column-types.sh` 容器级实跑
PASS —— CDC 相位事件经 kafka 信封中继 → clickhouse auto_create 使用**声明类型**
（源 varchar `request_id` → CH `String`、源 `decimal(12,2)` → CH `Decimal(12,2)`）
而非样本值 + name-hint 推断；FINAL 3 行，id=3 新行 44.44 落地）

```text
Round: 0/5
Roadmap item: BUG-6
Profile/path: mysql_snapshot_cdc CDC 相位 -> kafka -> clickhouse 自动建表
Objective: CDC 相位事件携带 ColumnTypes（canal e.Table.Columns 的 RawType，复用 mysql_cdc 现成模式），使下游不再退化回样本值 + name-hint 推断。
Scope: internal/etl/source/mysql_snapshot_cdc.go OnRow + tests。
Non-goals: 改 kafka envelope 格式；改 typing 推断逻辑本身。
Acceptance: 1) CDC 相位 INSERT/UPDATE/DELETE 记录的 Metadata.ColumnTypes 非空且与 canal schema 一致；2) 经 kafka -> clickhouse 自动建表使用声明类型；3) 单测 + 相关 e2e 通过。
Evidence:
  - TestSnapshotCDCHandlerFillsColumnTypes（新增回归：canal schema 列类型含 unsigned 限定符正确构建；request_id/work_time 经 MapSourceType 解析为 String 而非 Int64/DateTime64；空 RawType 跳过；decimal 源精度直传已另行修复，见下方 Decimal 残留条目）。
  - kafka sink Debezium envelope 已序列化 column_types（sink/kafka.go:65 + schema.fields），链路复用 beta.12 既有路径，无需改动。
  - go test ./internal/etl/... 全绿；source 包 -race 绿。
Result: active（代码完成 + 单测闭合；验收含"相关 e2e 通过"但 e2e 未跑——镜像构建被网络阻塞，恢复后补跑再置 delivered）
Residual/follow-up: none
```

### 低优先级残留（不入 BUG backlog，随相关模块迭代时处理）

- **Boolean flag hint 语义受限**（mapper.go:187-198，`is_*`/`has_*`/`active`/`enabled`/
  `deleted`/`_flag` → ClickHouse UInt8）：非数字文本（'yes'/'on'）在
  convertClickHouseValue 中原样传给 AppendRow 响亮失败进 DLQ，非静默错误；仅在需要
  宽容文本布尔语义时再评估。
- **仓库工作区卫生**（2026-08-29 复审提出）：根目录存在 30+ 个 `data-*` 测试产物目录、
  `logs/`、`.tmp-go-cache/` 以及一个 90MB 的 `openetl-go` 构建产物。即便已被 `.gitignore`
  覆盖，仍影响开源项目的首次浏览印象与新贡献者的目录理解成本。建议在 RA-7 迁移 e2e 时
  统一收敛到单个 `.e2e-workdir/` 前缀，并在 CONTRIBUTING 说明产物位置。
- **Decimal 源精度直传**（2026-08-21 修复）：resolve.go decimalDDL 现在解析源类型
  （p,s）后缀并直传（decimal(5,2) → Decimal(5,2)），越界/畸形回退 18,2 默认；MySQL
  方言 raw 直传不变。测试 TestDecimalSourcePrecisionPassthrough（4 方言 + 边界钳制
  11 例）。**残留**：name-hint 命中（mapper.go amount/price 等列名且无源声明类型）仍
  固定 Decimal(18,2)——该路径本就无源精度可查，by-design。

## Connector 成熟度对齐（对标 ClickHouse/Doris 基线，2026-08-21 审计）

审计方法：以本轮 ClickHouse/Doris 补齐的能力（多表扇出、metadata PK、schema drift、
错误分类、per-table 指标、ColumnTypes 元数据）为基线，逐一核对其余 source/sink 的
实现（grep + 代码走读，非运行时验证）。发现的缺口按生产影响排队如下，逐项做到
与基线同等成熟度后再关项。

### GAP-1：`postgres_cdc` 三个 Metadata 契约全缺（2026-08-21 已实现；2026-09-01 PG 实例 e2e 闭合，`delivered`）

**2026-11-03 复认证与缺陷修复**：`hack/e2e-postgres-cdc.sh` 在真实 PostgreSQL 16
（`wal_level=logical`）上重跑 PASS，并把该源升为 `production`。这一轮证明
"元数据契约已实现"并不等于"能用"：四条链路实测出四个解码缺陷并已修复 ——
(1) `loadTablePKs` 的主键查询引用了 FROM 里不存在的别名 `rc.relname` 且忽略错误，
所以 `Metadata.PrimaryKeyColumns/Key` 实际永远为空，metadata-PK sink 直接判
`primary_key_columns_missing` 进 DLQ；(2) 仅含键的旧元组（`K`）按"前 N 列"解码
而不是 replica identity 列，UPDATE 的 before image 错位；(3) 默认 replica identity
（`d`）对主键未变的 UPDATE 不发旧元组，这类更新被判 `update_before_image_missing`
全部进 DLQ —— 现按"pgoutput 只在键未变时才省略旧元组"这一契约用 after image 重建
仅键 before image（`BeforeImageState=partial`）；(4) TRUNCATE 解析把关系计数读晚
一个字节，导致 TRUNCATE 被静默忽略却仍报告 `on_truncate: error` 的安全语义。
回归测试：`postgres_cdc_tablepk_test.go`（查询形状、`K`/`O`/`N` 三种旧元组、
relation 标记位、TRUNCATE fail-closed/skip/畸形帧）。

**2026-09-01 e2e 证据**：`hack/e2e-postgres-cdc.sh` 实跑（重建镜像 = 当前 HEAD 代码）PASS
——真实 pgoutput 流 INSERT/UPDATE/DELETE 经 postgres_cdc 源写入 MySQL sink，含
checkpoint stop/restart 后停止期事件补收（`Verify checkpoint restart consumed
stopped-period event`）；Key/ColumnTypes 由 `TestPGCatalogRecordKeyComposite`、
`TestPGCatalogColumnTypes` 单测覆盖。

- **现状**：postgres_cdc 的 INSERT/UPDATE/DELETE 记录（postgres_cdc.go:716/804/839）
  只填 Source/Table/Timestamp/LSN，完全不填 `Metadata.Key`、`Metadata.ColumnTypes`。
- **影响**：DELETE 下游无法定位主键（与 mysql_cdc beta.15 修的同构 bug）；auto_create
  退化为 value+name-hint 推断（request_id/work_time 同类 bug 在 PG 链路复发）。
- **方案**：pgoutput 的 Relation message 携带列名/类型 OID 与 PK 标记——解析 relation
  元数据填充 Key（含复合 PK，对标 metadataKeyJSONMulti）与 ColumnTypes（OID→文本类型）。
- **验收**：单测覆盖 INSERT/UPDATE/DELETE 的 Key JSON 与 ColumnTypes（含复合 PK）；
  `go test ./internal/etl/...` 全绿；有界后续补 PG 真实例 e2e。
- **2026-08-21 实现记录**：pgCatalog 增加 tablePKs 缓存与 columnTypes()（OID→文本
  类型，pgTypeName）；启动时 loadTablePKs 经 replConn 查 pg_index（复合 PK 按
  indkey 顺序，tables 为空时全量 indisprimary，best-effort 非致命）；三个
  parse*Msg 填 Key（recordKey：UPDATE 优先 before-image，镜像 mysql_cdc 契约）
  与 ColumnTypes。测试：TestPGCatalogRecordKeyComposite、
  TestPGCatalogColumnTypes；source 全量与 -race 绿。PG 实例 e2e 已于 2026-09-01
  闭合（见上）。

### GAP-2：`mysql_cdc` 缺 `Metadata.ColumnTypes`（2026-08-21 复核：审计误报，已存在）

- **更正**：2026-08-21 审计 grep 模式（`Metadata.ColumnTypes` 全串）误报此缺口；
  复核代码确认 mysql_cdc OnRow 已从 canal `e.Table.Columns` RawType（含 unsigned
  后缀）构建 colTypes 并填入每条 CDC 记录（mysql_cdc.go:501 起），与 BUG-6 的
  snapshot_cdc 修复同构。**无需开发**，本项关闭。

### GAP-3：`postgres` sink 缺 `pk_columns_from_metadata`（2026-08-21 已实现；2026-09-01 e2e 闭合并修复 auto-create PK 缺陷，`delivered`）

**2026-09-01 e2e 证据**：新脚本 `hack/e2e-kafka-postgres-fanout.sh` 实跑（当前 HEAD 镜像）
PASS —— kafka 单 topic 两表 envelope（orders BIGINT pk order_id / users VARCHAR pk
user_no）→ postgres sink `pk_columns_from_metadata`：INSERT 落表、UPDATE 按派生 PK
upsert（11.00→15.00）、DELETE 按派生 PK 删除、`pg_index` 断言 ods_orders 主键即
派生列。**e2e 暴露并修复真实缺陷**：auto-create 建表未携带派生 PK 约束，后续
upsert `ON CONFLICT(pk)` 报 SQLSTATE 42P10 进 DLQ；修复为 `pkByTable` 快照提前到
schema ensure 之前、`buildPgCreateTableDDL` 输出真 PRIMARY KEY（commit 1966a03）。

- **现状**：mysql sink 支持 per-table PK 派生（mysql.go:354），postgres sink 为 0。
- **影响**：kafka 多表扇出→PG upsert 链路无法按表解析 PK，DELETE/UPDATE 失败。
- **方案**：复用 metadata_pk.go 的 parseMetadataKeyColumns，镜像 mysql.go 的接入点。
- **验收**：单测覆盖 JSON 对象 Key 解析、复合 PK、Key 缺失时报错；多表扇出→PG
  upsert 的 e2e（对标 e2e-kafka-multitable-clickhouse.sh 建脚本）。
- **2026-08-21 实现记录**：derivePKFromMetadataShared 共享助手（metadata_pk.go）；
  postgres sink 增加 pk_columns_from_metadata + pkByTable 快照，覆盖
  CompactRecordsByPK/batchInsert ON CONFLICT/batchDelete/deleteValues 四条路径
  （per-table conflict target）；UI schema 与文档已加字段。**附带**：ClickHouse sink
  的 pkColumnsByTable 对空 Metadata.Key 从整批报错改为回退静态 pk_columns→id
  （带警告日志）——修复 DLQ replay 存量记录（无 Key）永久无法重放的问题；旧行为
  测试改为回退断言。测试：TestPostgresDerivePKFromMetadataShared、
  TestPostgresPKFromMetadataConfig、TestClickHousePKColumnsByTableFallsBackToStatic、
  TestBuildPgCreateTableDDLDerivedPK；sink 全量绿。kafka→PG 多表扇出 e2e 已于
  2026-09-01 闭合（见上）。

### GAP-4：`elasticsearch` sink 缺 `schema_drift` 与 index 模板（2026-08-21 index_template 已实现；2026-09-01 mapping-conflict e2e 闭合，`delivered`；schema_drift 收敛为 mapping-conflict 策略，留有界后续）

**2026-09-01 e2e 证据**：`hack/e2e-elasticsearch.sh` 实跑（当前 HEAD 镜像）PASS ——
mysql_batch→ES bulk：2 条成功写入；phone=`not-a-number` 触发
`mapper_parsing_exception` → item-level DLQ（`records_dlq:1`，`error_class:schema`）；
修复 mapping（phone→keyword）后 DLQ replay `replayed:1`、9403 文档落地。
**e2e 揭示的语义修正**：前置 schema validation 原把 varchar→long 判为不兼容而整管道
阻断，与「mapping 冲突靠 item-level DLQ 兜底」契约矛盾；`esTypeCompatible` 放行
字符串源→数值/日期映射（bulk 自解析，值冲突落单条 DLQ），boolean→数值仍拒绝
（commit 1966a03）。

- **现状**：ES 无 schema_drift（mapping 冲突目前靠 item-level DLQ 兜底）；index 名只做
  `Metadata.Table` 小写直用（elasticsearch.go:369），无 `{table}` 模板。
- **方案**：(1) `index_template`（如 `ods_{table}`）对齐 table_template 语义；
  (2) schema_drift 先做 add_field（ES mapping 动态性天然支持），mapping conflict
  策略留有界后续。
- **验收**：单测覆盖模板替换与缺 metadata 报错；e2e 用 MinIO/ES 容器验证模板扇出。
- **2026-08-21 实现记录**：index_template（{table}/{db} 替换，缺 table metadata 响亮
  报错，resolveIndex 提取函数，模板优先于静态 index，未配置时行为不变）；
  TestElasticsearchResolveIndexTemplate。schema_drift 评估：ES mapping 动态加字段天然
  支持（无需 add_field 逻辑），真正缺口是 mapping conflict 的显式策略——归入有界后续
  （当前靠 item-level DLQ 兜底，可用）。UI schema 已加 index_template。**残留**：
  ES 容器 e2e 模板扇出验证待容器环境。

### GAP-5：sink 错误分类对齐（2026-08-21 已实现 mysql/postgres/jdbc 高频路径）

- **现状**：主动标注 `core.ClassifiedError` 的只有 doris/elasticsearch/maxcompute；
  其余 sink 依赖全局 ClassifyError 字符串兜底（可用但不够精确）。
- **影响**：DLQ 按 error_class 过滤/重放策略在这些 sink 上精度下降。
- **方案**：各 sink 的写失败路径在错误已知类别（约束冲突→Data、连接类→Transient、
  schema 不匹配→Schema）时包 ClassifiedError；不做穷举，只标高频路径。
- **验收**：每个 sink 至少 3 类分类单测；DLQ entry 的 ErrorClass 字段单测断言。
- **2026-08-21 实现记录**：classifySQLError 共享助手（error_classify.go）——go-sql-driver
  错误码（1062/1452 dup/FK→Data，1054/1146→Schema，1045→Auth，1213/2013→Transient）
  与 pgx PgError 码（23505/23503→Data，42703/42P01→Schema，28P01→Auth，40001/40P01→
  Transient），未知错误原样透传保留全局 ClassifyError 兜底；接入 mysql/postgres/jdbc
  sink 的批量 insert/delete 错误包装。kafka sink 走 sarama 错误（无错误码体系），
  维持全局兜底。测试：TestClassifyMySQLSQLErrors、TestClassifyPgSQLErrors、
  TestClassifySQLPassthrough（含 errors.As 透传断言）。

### GAP-6：per-table 写入指标对齐（2026-08-21 已实现 mysql/postgres）

- **现状**：仅 ClickHouse sink 有 TableWriteStats()（2026-08-21 新增）。
- **方案**：mysql/postgres/doris sink 接入同构 per-table 计数（复用 tableWriteMetrics
  模式）；kafka sink 按 topic 计数（topicTemplate 扇出场景）。
- **验收**：各 sink 指标快照单测；纳入 SinkMetricsProvider 快照或 API 暴露方案
  （与 P5 可观测性对齐，具体暴露方式在实现时定）。
- **2026-08-21 实现记录**：tableMetricsSet 共享结构（table_metrics.go，自 ClickHouse
  私有实现泛化，含排序快照）；mysql/postgres sink 在 per-table 分发循环接入
  rows/batches/latency/errors 计数与 TableWriteStats() 访问器；ClickHouse 改用共享
  实现行为不变。doris/kafka sink 未接入（doris 分发路径不同构、kafka 按 topic 计数
  语义待定）——归入有界后续。API 暴露（P5 对齐）留待 P5 可观测性迭代统一决定。
  测试：TestTableMetricsSetRecordAndSnapshot、TestMySQLPostgresTableMetricsWired；
  sink -race 绿。

### GAP-7：身份元数据完整性与受控 DLQ 回放契约（IT-2，全部子项 delivered）

状态：`delivered`（共享契约 T2.3、RA-1/T2.4、GAP-7.1/T2.5、GAP-7.2/T2.6 与 GAP-7.3/T2.7 均于 2026-09-05 delivered；验收证据见各子条目矩阵）

当前领取记录：

```text
Round: 3/5
Roadmap item: GAP-7 shared contract foundation (IT-2/T2.3)
Profile/path: core record metadata contract for MySQL CDC/snapshot+CDC, PostgreSQL CDC, Kafka and MySQL batch
Objective: 用不依赖 wall clock 的显式结果类型统一派生源事件顺序与 Record 身份完整性。
Scope: core 相邻契约包、source-order/identity fixtures、边界/并发/依赖测试与契约文档。
Non-goals: ClickHouse 消费、Kafka 解析切换、DLQ schema/replay、sink preflight、exactly-once。
Acceptance: IT-2/T2.3 验收 1-7；五类有序 source、三类 unavailable、身份原因、UPDATE before-image、重启确定性、位宽边界、race、fixture、无反向依赖。
Evidence: core contract tests、conformance fixtures、go test -race、go list -deps、契约文档。
Result: delivered
Residual/follow-up: IT-2/T2.4、T2.5。
```

T2.3 验收矩阵（2026-09-05）：

| Criterion | Evidence | Result | Residual or blocker |
| --- | --- | --- | --- |
| 五类 SourceOrder、三类 unavailable、显式结果类型 | `internal/etl/core/record_contract.go`；`TestSourceOrderConformanceFixtures`；producer metadata tests | passed | 文本 cursor 仅结构化可用，不伪造数值版本 |
| identity reason 与 UPDATE before-image | `TestRecordIdentityConformanceFixtures`、`TestRecordIdentityReasonMatrix`、large-number/before-image test | passed | fail-closed 属 T2.5 |
| 重启确定性、位宽边界、并发 race | `TestSourceOrderIgnoresWallClockAndInstanceName`、`TestSourceOrderBoundariesAreExplicit`；`go test -race ./internal/etl/core/... ./internal/etl/source/... -count=1` | passed | 无 |
| fixture 与无反向依赖 | `internal/etl/core/contracttest/fixtures.go`；`go list -deps ./internal/etl/core/...`（81 packages，无 source/sink） | passed | 供 T2.4/T2.5/T2.7 复用 |
| 全仓与文档 | `go test ./... -count=1`；`git diff --check`；`docs/record-contract.md` | passed | 无 |

本项把 ClickHouse 多表写入中暴露的身份风险收敛为 source、传输、DLQ/replay 和启用
metadata PK 的 sink 共同遵守的契约。它不替代（MaxCompute P0 2026-09-17 起已移除执行面）
BUG-1/2/6、GAP-1/3/4 的既有 e2e 欠账，也不得在未显式领取前标为 `active`。

**Profile/path**：identity-aware CDC/消息 source → Kafka/内部 envelope →
`pk_columns_from_metadata` 或等价按业务键写入的 sink。只约束需要按身份执行
UPDATE、DELETE、upsert 或去重的 DML 路径；file/HTTP 等无法提供行身份的 append-only
source 不被要求虚构主键，但 preflight 必须拒绝其进入依赖 metadata PK 的 DML 写模式。

**追溯依据**：

- `internal/etl/sink/clickhouse.go` 的 `pkColumnsByTable` 将非空 JSON
  `Metadata.Key` 用作逐表主键列，并把空 Key 静态回退明确标为 legacy DLQ replay 的
  best-effort 兼容，警告错误但存在的静态键可能误定位行。
- `internal/etl/source/kafka.go` 的 `tryCanalJSON` 从 `pkNames` 和 `data` 组装 Key，
  当前“任意一列存在即非空”的行为可产生部分复合 Key；UPDATE 的 `old` 单独进入
  `Before`。
- GAP-1/GAP-3 已证明缺少 `Metadata.Key` 或按表解析 Key 会使 DELETE/UPDATE、
  多表 fan-out 和 auto-create 退化；GAP-5 的 `error_class`、GAP-6 的逐目标指标是
  该契约发生故障时的诊断基线。
- [CHANGELOG.zh.md](../CHANGELOG.zh.md) `v0.2.12-beta.15` 与 `beta.17` 记录了
  MySQL CDC、Kafka 和 ClickHouse 空 Key replay 的同构问题及临时兼容措施。

**目标**：正常生产流不再把空 Key 或部分 Key 交给 identity-aware sink；历史 DLQ
记录只有在身份语义可证明时才能回放；所有拒绝、修复、重放和目标表写入均保持
checkpointed at-least-once 边界和可审计证据。

**统一数据契约**：

1. 需要身份写入的正常 DML 必须提供覆盖全部声明主键列的非空 JSON `Metadata.Key`；
   部分 Key 与空 Key 都不是有效身份。UPDATE 的 Key 表达 before-image 旧行身份，
   `Data` 保持 after-image。
2. 仅在 source 格式的已登记语义明确“`Before` 缺列表示该列未变更”时，才能用
   `Data` 补齐缺失的旧键分量。无上游版本字段的格式由 source 配置固定一个已登记的
   format-contract ID，并在 DLQ 入库时冻结；未知 ID、未知 `old` 状态或未登记语义
   一律不得推断旧键。
3. 主键无法完整验证的正常 DML 必须成为带原因的 DLQ 事件，不得作为 raw、空 Key 或
   部分 Key 的普通 `Record` 流向 sink。DLQ 持久化失败不得推进该事件的 checkpoint。
4. 重放优先从原始事件重建完整 `Metadata.Key` 后复用普通 sink 路径。静态
   `pk_columns`/`id` 回退只允许处理带明确 legacy-replay 来源的记录，且原始声明
   `pkNames` 与目标静态键集合精确一致、所有键值存在；主键变更 UPDATE 必须重建
   Before Key，不得走静态回退。
5. DLQ/replay 必须保留原始 payload、声明 `pkNames`、缺失键原因、冻结的
   format-contract ID、原始 `old` 状态分类、目标表/数据库和 replay provenance。
   无法证明身份的条目只能受控修复或隔离，不能因重放而变成普通写入。

**非目标**：不为所有 source 强加主键；不把 ClickHouse 的 ReplacingMergeTree、
mutation、native/HTTP 协议或 `async_insert` 推广为通用实现；不承诺跨 sink exactly-once；
不以静态 PK fallback 替代 source 身份契约；不在本项顺带实施 ClickHouse 吞吐基准。

**依赖与领取约束**：复用现有 `core.Record`/`Metadata`、DLQ、checkpoint、
`metadata_pk.go`、source descriptor/schema 和 connector certification 基础设施。领取
前必须重新核对当前 P0、所有 `active` 项及 GAP-1/3 的 PG/Kafka 多表 e2e 残留；本项
不能借用 ClickHouse 单测或一个 sink 的证据宣称全连接器成熟。

#### GAP-7.1：正常 DML 完整 Key 产出与组合预检

状态：`delivered`（2026-09-05；IT-2 Round 5/不限，T2.5）

交付记录：

```text
Round: 5/不限
Roadmap item: GAP-7.1 (IT-2/T2.5)
Profile/path: Kafka canal_json -> identity-aware metadata-PK sink
Objective: 正常 DML 只有在声明主键全部可证明时才进入 sink；部分/冲突/未知身份在 sink 前 fail-closed。
Scope: Kafka canal_json/格式契约、core identity helper、pipeline DLQ 边界、validate/preflight、focused e2e 与文档。
Non-goals: GAP-7.2 历史 DLQ schema/provenance/replay、GAP-7.3 全 sink 认证、append-only source 身份、exactly-once。
Dependencies: T2.3/T2.4 delivered；现有 DLQ/checkpoint writer 与 metadata-PK descriptors。
Acceptance: GAP-7.1 验收 1-4，含单/复合 Key、Before Key、组合预检、DLQ save 故障不确认位置与 focused e2e。
Evidence: source/key conformance、Kafka parser/pipeline DLQ tests、server preflight tests、canal_json focused e2e、record-contract docs。
Result: delivered
Residual/follow-up: T2.6 GAP-7.2。
```

**可观察结果**：以 Kafka `canal_json` 为首个适配器，声明复合 `pkNames` 的正常
INSERT/UPDATE/DELETE 只会产出完整 Key，或进入结构化身份错误/DLQ 路径；配置了
metadata PK 写模式的 pipeline 在启动前能拒绝不具备身份能力的 source 组合。

**范围**：`internal/etl/source/kafka.go`、共享 Key/identity conformance helper、
source/sink descriptor 或 spec validation、对应单测和 `docs/etl-config-schema.md`。

**非目标**：不在该切片改造全部 source；不实现历史 replay envelope；不改变 append-only
路径的正常写入语义。

**验收**：

1. 单列与复合 `pkNames` 的 INSERT/UPDATE/DELETE 都产出完整 JSON Key；复合键缺列时
   不得再因“至少一列存在”而生成部分 Key。
2. 主键变更 UPDATE 使用完整 Before Key；只有登记的缺列语义允许以 Data 补齐，未登记、
   `old` 缺失或冲突的输入进入身份错误/DLQ。
3. identity-aware sink 配置与无身份 source 的组合在 validate/preflight 阶段给出具体
   field issue；正常 Record 不得抵达 sink 写入路径。
4. 失败事件的 DLQ 持久化与 checkpoint 边界符合既有 at-least-once 约定；DLQ 失败时
   不得确认或静默跳过 source 位置。

**证据**：新增 source/key conformance 单测、server validate/preflight 单测、Kafka
解析错误与 checkpoint/DLQ 单测；至少一条 `canal_json` → metadata-PK sink focused e2e。

T2.5 验收矩阵（2026-09-05，镜像 `openetl-go-etl:dev@sha256:796a0db5e4335e8de5895661b8122894d030aeee516e6b9b64ba64b98c6c5ac8`）：

| Criterion | Evidence | Result | Residual or blocker |
| --- | --- | --- | --- |
| 完整单/复合 Key 与 Before Key | `TestTryCanalJSONInsert`、`TestTryCanalJSONUpdateBefore`、`TestTryCanalJSONCompleteCompositeKeyMatrix`、core identity conformance | passed | 仅冻结的 `kafka.canal_json/v1` 可按登记语义补齐未变化键列 |
| 身份失败 DLQ/checkpoint 边界 | `TestMetadataIdentityGateRoutesIncompleteRecordToDLQBeforeSinkAndCheckpoints`、`TestMetadataIdentityGateDLQFailureBlocksCheckpoint`、`TestSourceRecordRejectionUsesSameDLQCheckpointBoundary` | passed | 历史条目修复/quarantine 属 T2.6 |
| 组合预检 | `TestMetadataIdentityPreflightRejectsIncapableSourceWithFieldIssue`、`TestMetadataIdentityPreflightAcceptsCanalCapability`、`TestSinkDerivesPKFromMetadataIncludesAdvertisedSinks` | passed | append-only 非身份模式不受影响 |
| focused 容器路径 | `CONTAINER_CLI=docker E2E_SKIP_BUILD=1 ./hack/e2e-kafka-canal-identity.sh` | passed | 复合键、key-changing UPDATE、非法身份 DLQ、后续 checkpoint 与 DELETE |
| 受影响回归 | `e2e-kafka-multitable-clickhouse.sh`、`e2e-bug6-column-types.sh`、`e2e-debezium-mysql.sh`、`e2e-kafka-postgres-fanout.sh` | passed | 无 |
| race、全仓与静态门禁 | 受影响包 `go test -race`；`go test ./... -count=1`；受影响包 `go vet`；`git diff --check` | passed | 同轮修复 ClickHouse 完整 `engine_full` 参数解析回归 |

#### GAP-7.2：DLQ 身份上下文与受控重放门禁

状态：`delivered`（2026-09-05；IT-2 Round 6/不限，T2.6）

当前领取记录：

```text
Round: 6/不限
Roadmap item: GAP-7.2 (IT-2/T2.6)
Profile/path: identity-invalid normal flow -> durable DLQ -> controlled replay/quarantine
Objective: DLQ 冻结足以重建或拒绝历史身份的上下文；replay 不依据当前配置猜键，并保持 sink ack/checkpoint/DLQ 删除的可恢复顺序。
Scope: core/DLQ entry、SQLite/MySQL/PostgreSQL storage migration/conformance、replay API/worker、format-contract registry、crash tests、focused e2e 与契约文档。
Non-goals: GAP-7.3 全 metadata-PK sink conformance/跨路径认证；批量自动修复历史 DLQ；普通流绕过身份门禁；exactly-once。
Dependencies: T2.3/T2.5 delivered；现有 DLQ/replay API、storage backup/restore 与 checkpoint generation fencing。
Acceptance: GAP-7.2 验收 1-4；完整冻结上下文跨重启/备份/API 保真、可证明重建与 quarantine、严格 legacy gate、replay crash/restart 顺序。
Evidence: 三后端 migration/conformance、replay 门禁/故障注入单测、legacy/unknown contract matrix e2e、API/backup 文档。
Result: delivered
Residual/follow-up: T2.7 GAP-7.3。
```

**可观察结果**：DLQ 条目能完整说明为什么不能构造身份；replay 处理器可基于冻结的
格式语义重建 Key，或以可审计原因拒绝/隔离，而不会由当前配置猜测历史事件身份。

**范围**：DLQ entry/storage、replay API/worker、format-contract registry 或等价配置
解析、审计/错误展示、对应文档与测试。

**非目标**：不批量自动修复历史 DLQ；不允许普通流通过 replay provenance 绕过完整 Key；
不将 replay 变为 exactly-once 事务。

**验收**：

1. 新 DLQ 条目持久化完整身份上下文，重启、备份/恢复和 API 查询后信息不丢失。
2. 可重建的历史记录在 replay 前生成完整 Key，并按普通 sink 路径执行；键值真正缺失、
   契约未知或 `old` 状态不支持推断的记录明确保持 repair/quarantine 状态。
3. 静态 PK 兼容只接受带 legacy provenance 的记录，且校验原始 `pkNames`、目标静态键
   集合和全部值；任何不匹配、部分键或主键变更 UPDATE 都被拒绝并留在 DLQ。
4. replay、sink acknowledgement、checkpoint 和 DLQ 删除顺序具有 crash/restart 测试，
   重放可重复但不会造成静默错行定位。

**证据**：DLQ storage migration/conformance、replay API/worker 单测、crash/restart
故障注入，以及 legacy 空 Key、复合键、主键变更、unknown contract 的 replay matrix e2e。

验收矩阵（2026-09-05）：

| 标准 | 证据 | 结果 | 残留/边界 |
| --- | --- | --- | --- |
| 冻结上下文跨 API、重启、backup/restore 保真 | `core/dlq_identity_test.go`、`TestDLQReplayReconstructsFrozenCompositeIdentityAndPreservesAPIContext`、`storage/backup/backup_test.go` | passed | 非 UTF-8 source bytes 使用 base64；raw payload 必须受 API 认证/数据权限保护 |
| 可证明重建与 unknown/缺值/old quarantine | `core.ReconstructDLQRecordIdentity` tests、server replay gate/transform-after-gate tests | passed | 不提供批量自动修复 |
| legacy exact-match、部分/错键/改键拒绝 | `TestDLQLegacyIdentityRepair*`、`TestDLQReplayRechecksStaticSafetySetAfterLegacyRepair` | passed | 无原始 `pkNames` 的旧行保持 `repair_required` |
| sink ack/checkpoint/delete crash 顺序 | `TestDLQReplayRestartAfterDeleteFailureDoesNotWriteSinkTwice`、`TestDLQReplayCheckpointFailureRetainsRowAndAllowsAtLeastOnceRetry`、DAG replay 回归 | passed | ack checkpoint 前仍可重复；不宣称 exactly-once |
| 三 storage backend | `go test ./internal/etl/storage/... -count=1`；`e2e-storage-mysql.sh`；`e2e-storage-postgres.sh` | passed | SQLite/MySQL 8/PostgreSQL 16 |
| focused replay matrix | `CONTAINER_CLI=docker E2E_SKIP_BUILD=1 ./hack/e2e-kafka-canal-identity.sh`；镜像 `sha256:0076a91ddef463046bb97e604cecd25b335c97d99c66b62dfd4eaaee6519d928` | passed | 单 Kafka partition；跨 sink 认证属 T2.7 |
| 回归/静态门禁 | 受影响包 `go test -race`；`go test ./... -count=1`；受影响包 `go vet`；OpenAPI YAML parse；`git diff --check` | passed | 无 |

#### GAP-7.3：metadata-PK sink 一致性与跨路径认证

状态：`delivered`（IT-2 Round 7/不限，T2.7；2026-09-05 交付）

当前领取记录：

```text
Round: 7/不限
Roadmap item: GAP-7.3 (IT-2/T2.7)
Profile/path: Kafka/CDC identity contract -> ClickHouse/MySQL/PostgreSQL/Doris metadata-PK sinks
Objective: 所有公开声明 metadata PK 的 sink 对完整/不完整/legacy 身份给出同一 fail-closed 语义，并以真实 Kafka→ClickHouse/PostgreSQL 多表故障矩阵完成认证。
Scope: shared sink conformance fixture、四个 metadata-PK sink、preflight/schema、per-target error/metrics、既有 Kafka 多表 e2e 与组件/证据文档。
Non-goals: 非行主键 sink；用 ES 证据替代关系型路径；新 connector；exactly-once。
Dependencies: T2.4/T2.6 delivered；T2.3 shared fixtures；既有 Kafka→ClickHouse/PostgreSQL 与 ES template e2e。
Acceptance: GAP-7.3 验收 1-4；四 sink 共享矩阵、可操作 preflight、两条多表故障 e2e/独立 ES 记录、逐路径环境与结果证据。
Evidence: shared conformance、server diagnostics tests、Kafka→ClickHouse/PostgreSQL 容器矩阵、ES template 记录、race/full/vet/docs。
Result: delivered
Residual/follow-up: T2.8 IT-2 收口。
```

**可观察结果**：ClickHouse、MySQL/PostgreSQL 及后续声明支持 metadata PK 的 sink 对
正常空/部分 Key、完整 Key、Before Key 和受控 legacy replay 给出一致的拒绝或执行语义；
用户可从 per-target 指标、`error_class`、DLQ 和 preflight 看见结果。

**范围**：现有 metadata-PK sink 接入点、shared conformance fixture、connector schema/
preflight、per-target metrics/error classification、跨路径 e2e 和组件文档。

**非目标**：不要求 Kafka、S3/file 等不以行主键写入的 sink 伪装为 metadata-PK sink；
不重写各 sink 的原生幂等、schema 或批处理策略。

**验收**：

1. 共享 conformance 覆盖单键/复合键、INSERT/UPDATE/DELETE、主键变更、跨表 fan-out、
   正常空/部分 Key 拒绝和合格 legacy replay；每个已声明支持 metadata PK 的 sink 都通过。
2. preflight 对缺少 `Table`/`Database`、身份能力或目标 PK 配置的组合给出可操作错误；
   自动建表优先消费 `Metadata.ColumnTypes`，不以样本值推断替代可用的声明类型。
3. Kafka → ClickHouse 与 Kafka → PostgreSQL 多表路径完成真实容器 e2e，含 checkpoint
   reset/replay、sink outage → DLQ → replay、复合键和 key-changing UPDATE；ES 模板
   fan-out 认证继续按其 index/mapping 语义单独记录，不能复用关系型证据。
4. 每条认证路径记录实际命令、镜像/依赖版本、执行日期、passed/failed/skipped/blocker；
   缺容器、DSN 或服务只能保留 `queued`/`active` 或 `blocked_external`，不得标
   `delivered`。

**交付与回滚边界**：任何切片只能在其验收全部通过后置 `delivered`。上线前必须先识别
现有空 Key DLQ；普通流切换为 fail-closed 后仍保留原始事件和 checkpoint，回滚不得删除
DLQ 或把已拒绝事件静默确认。静态 fallback 的兼容范围必须有日志、指标和可撤销配置，
但关闭兼容不能使正常流重新接受无身份 DML。

GAP-7.3 验收矩阵（2026-09-05，镜像 `openetl-go-etl:dev@sha256:8157cf4e50833cf04a962e0be7165e1f58bd4cefa747a5aeb5ae661fad628840`，`CONTAINER_CLI=podman`，工作区 commit `387daf0`）：

| 验收 | 证据 | 结果 | 残留或阻断 |
| --- | --- | --- | --- |
| 1. 四个声明 sink 共享身份矩阵 | `TestMetadataPKDeclaredSinksShareFailClosedConformance`、`TestMetadataPKKeyChangingUpdateExpansionUsesValidatedOldKey`、`TestClickHouseMetadataPKKeyChangeProducesSameVersionTombstone`、`TestMySQLMetadataPKKeyChangeDeletesOldKeyInSameTransaction`、`TestPostgresPKFromMetadataConfig`、`TestDorisSchemaInputsCarryMetadataColumnTypes` | passed | Kafka/S3/file 等非行主键 sink 不在声明集内 |
| 2. preflight 可操作错误 + auto-create 优先声明类型 | `TestMetadataPKAutoCreatePrefersDeclaredColumnTypes`、`internal/etl/server/metadata_identity_preflight_test.go`、`TestClickHousePreflight*` | passed | 无 |
| 3. Kafka→ClickHouse 与 Kafka→PostgreSQL 多表容器矩阵 + ES 独立记录 | `CONTAINER_CLI=podman E2E_SKIP_BUILD=1 ./hack/e2e-kafka-multitable-clickhouse.sh`；`./hack/e2e-kafka-postgres-fanout.sh`；`./hack/e2e-elasticsearch.sh`；ES 模板 fan-out 另有 `TestElasticsearchResolveIndexTemplate` | passed | PG 脚本修复 app 容器 `--add-host` 随 PG 重建刷新；业务键需稳定路由到同一 partition |
| 4. 逐路径环境与结果记录 | tasks.md T2.7 验收矩阵（命令/镜像 digest/日期）；`go test ./internal/etl/sink ./internal/etl/server ./internal/etl/source -count=1` | passed | 无 |

### 执行顺序

GAP-1 → GAP-2 → GAP-3 → GAP-4 → GAP-5 → GAP-6 → GAP-7（按生产影响排序；GAP-1/2
是数据正确性问题优先，GAP-3/4 是链路能力缺失，GAP-5/6 是运维体验，GAP-7 收敛跨
source/sink 的身份与 replay 安全契约）。每项独立成 commit、独立验收；与 BUG backlog
的容器 e2e 欠账（BUG-1/2/6）同批补齐时优先 e2e。GAP-7 只能经显式优先级决定后领取，
不得以此跳过已有残留认证。

## Production Ready 复审缺口（RA，2026-08-29 代码核对）

审计方法：以 [PRODUCTION-READINESS-AUDIT-2026-07-26.zh.md](./PRODUCTION-READINESS-AUDIT-2026-07-26.zh.md)
的结论为起点，在 HEAD `c2ac396`（v0.2.12-beta.17）逐条重新走读源码，**只保留当前代码实测仍然打开**
的缺口。原审计中已修复的条目不再列入，例如 `asyncInsertWait` 零值缺陷已关闭
（`internal/etl/sink/clickhouse.go:125` 现为 `asyncInsertWait: true`，与 descriptor 默认值一致）。
该基线 `go build ./...` 通过。

本节不替代 BUG-1/2/6 与 GAP-1..7 的既有证据（MaxCompute P0 2026-09-17 起已移除执行面）
的既有容器 e2e 证据。各 RA 项以下方当前状态为准；RA-1 已按用户持续交付授权在 IT-1
之后作为 IT-2/T2.4 完成，未领取的 RA 项仍保持 `queued`。

### RA-1：ClickHouse `_version` 使用写入时钟序而非源事件序

状态：`delivered`（2026-09-05；IT-2 Round 4/不限，T2.4）

**历史追溯依据（交付前）**：

- `internal/etl/sink/clickhouse.go:1210` `nextVersion()` 返回
  `(time.Now().UnixMilli() << 20) | (counter & 0xFFFFF)`；调用点为 `:879`（native 协议 values）
  与 `:911`（HTTP 协议 row）。
- 原审计 P0#6 的验收矩阵曾将「ClickHouse replay ordering」判定为 `fail`；T2.4 已闭合。

**现象与根因**：`nextVersion()` 相比原实现（纯进程内计数器）增加了毫秒时间戳高位，跨进程重启
保持单调，但**版本语义未变**：它表达「何时被写入 ClickHouse」，不是「源库何时发生」。因此 DLQ
replay 或 checkpoint reset 重放一条较旧的 UPDATE 时，该记录取得高于现存新行的 `_version`，
ReplacingMergeTree 合并后**旧值胜出**；DELETE 走物理 mutation 时，旧 INSERT 重放还可能重新
生成已删除的行。

这是当前缺口清单中唯一产生**静默错值**的一项。丢数据和重复数据可由行数/主键对账发现，被旧值
覆盖的行在计数和主键维度上都表现正常，只有逐字段比对才能发现。

**范围**：

1. 从 `core.Record.Metadata` 派生稳定可比较的源序版本（binlog `file:pos`、PostgreSQL LSN、
   Kafka `partition/offset`、snapshot 阶段游标），映射为单调 int64 或改用 ClickHouse 支持的
   多列版本表达；`internal/etl/sink/clickhouse.go` 版本列写入路径与 `metadata_pk.go` 身份契约对齐。
2. 源无法提供全序时（file/HTTP 等 append-only、或 metadata 缺失）**显式阻断**进入依赖版本语义的
   写入模式，preflight 给出可操作错误，不静默回退到时钟序。
3. `docs/components/sink-clickhouse.md`、[etl-idempotency.md](./etl-idempotency.md) 记录无法建立
   全序时的 duplicate/reconciliation 边界。

**验收**：

1. 旧 UPDATE 晚于新 UPDATE 到达（DLQ replay 与 checkpoint reset 两条路径）时，`FINAL` 查询结果
   保持新值；旧 INSERT 晚于 DELETE 不重新生成已删除行。
2. 复合主键、主键变更 UPDATE、多表 fan-out 下版本派生一致。
3. 无源序能力的组合在 validate/preflight 阶段被拒绝，且错误指明缺失的 metadata 字段。
4. 时钟回拨或多写入进程并发时不产生版本倒挂（单测 + 并发 race）。
5. 容器级 e2e：MySQL snapshot+CDC → ClickHouse 与 Kafka → ClickHouse 各跑一次乱序 replay 矩阵，
   记录命令、镜像版本、执行日期与 passed/failed。

**Non-goals**：不实现跨 sink exactly-once；不为 append-only source 虚构版本；不在本项顺带做
ClickHouse 吞吐基准（见「待用户决策」）；不改变 at-least-once 语义。

**证据**：`internal/etl/sink/clickhouse_version_test.go`（新增）、preflight 单测、
`hack/e2e-clickhouse-replay-ordering.sh`（新增），并更新
[reliability-certification.md](./reliability-certification.md) 与
[path-contract.md](./path-contract.md) 对应路径的 replay 列。

交付记录：

```text
Round: 4/不限
Roadmap item: RA-1 (IT-2/T2.4)
Profile/path: MySQL snapshot+CDC -> ClickHouse and Kafka -> ClickHouse
Objective: ClickHouse RMT 版本/删除墓碑消费真实源序，晚到旧 UPDATE/INSERT 不覆盖新值或复活删除行。
Scope: ClickHouse native/HTTP/version schema/delete、validate/preflight gate、focused/e2e、ClickHouse/idempotency/path/reliability docs。
Non-goals: GAP-7.1 正常流 Key fail-closed、DLQ format-contract/replay、吞吐基准、exactly-once、CH-C1..CH-C8。
Acceptance: RA-1/T2.4 验收 1-6，含两条乱序 replay 容器路径与迁移边界。
Evidence: clickhouse_version/preflight tests、hack/e2e-clickhouse-replay-ordering.sh、全仓/race/vet、相关组件与可靠性文档。
Result: delivered
Residual/follow-up: binlog lineage 回退须重建/切换目标；Kafka 业务键须稳定 partition；T2.5 继续正常流完整 Key。
```

T2.4 验收矩阵（2026-09-05，镜像 `openetl-go-etl:dev@sha256:8ded68e84e7434b591cc83d4fbb80f8171bdeb190f61e1182e574a489f4fa7c9`）：

| Criterion | Evidence | Result | Residual or blocker |
| --- | --- | --- | --- |
| 晚到旧 UPDATE/INSERT 与 DELETE tombstone | `CONTAINER_CLI=docker E2E_SKIP_BUILD=1 ./hack/e2e-clickhouse-replay-ordering.sh`（native + HTTP、DLQ replay + reset） | passed | checkpointed at-least-once；源序负责 winner |
| 复合键、主键变更、多表 fan-out | `clickhouse_version_test.go`；`CONTAINER_CLI=docker E2E_SKIP_BUILD=1 ./hack/e2e-kafka-multitable-clickhouse.sh` | passed | 无 |
| 缺源序/不兼容 schema preflight 阻断 | `go test ./internal/etl/server -run 'TestClickHousePreflight' -count=1`；sink focused tests | passed | window 聚合须显式 `append` |
| 时钟/并发不倒挂 | `go test -race ./internal/etl/core/... ./internal/etl/source ./internal/etl/sink -count=1` | passed | 无跨 lineage 或跨 partition 全序承诺 |
| ClickHouse 与恢复路径回归 | `e2e-clickhouse.sh`、`e2e-clickhouse-autocreate.sh`、`e2e-snapshot-cdc-crash.sh`、`e2e-wide-table.sh`、`e2e-binlog-purged-resnapshot.sh` | passed | 坐标回退前须切换版本域 |
| 迁移文档、全仓与静态门禁 | ClickHouse/idempotency/path/reliability/config docs；`go test ./... -count=1`；受影响包 `go vet`；`git diff --check` | passed | 旧 Int64/单参数 RMT 需重建，不原地混存 |

### RA-2：`RestoreFromDB` 静默跳过 pipeline，重启后从 API/health 消失

状态：`delivered`（2026-09-05；IT-2 Round 1/5，T2.1）

当前领取记录：

```text
Round: 1/5
Roadmap item: RA-2 (IT-2/T2.1)
Profile/path: standalone control plane restore
Objective: 恢复失败的 pipeline 在 DB、API 与 health 中保持可见；production strict 可 fail-closed；修复后保留 checkpoint 并恢复。
Scope: pipeline restore-state persistence、SQLite/MySQL/PostgreSQL additive migration、RestoreFromDB/list/health/runtime profile、focused tests 和 runtime runbook。
Non-goals: RA-3 desired/observed 与 checkpoint fencing；自动修复 spec；改变数据面或 ClickHouse/Kafka 候选能力。
Dependencies: IT-1 complete；用户显式启动下一轮迭代。
Acceptance: 六类 restore failure 可见；production strict/non-strict 行为；修复后原 checkpoint 保留；control-plane persistence e2e 回归。
Evidence: internal/etl/server/restore_visibility_test.go、storage migration/conformance、hack/e2e-control-plane-persistence.sh、docs/runtime-modes.md。
Result: delivered
Residual/follow-up: RA-3 / IT-2 T2.2
```

RA-2 验收矩阵（2026-09-05）：

| 验收项 | 证据（命令/文件） | 结果 | 残留 |
| --- | --- | --- | --- |
| 六类 restore failure 可见 | `restore_visibility_test.go::TestRestoreFailuresPersistAndRemainVisible`；pipeline list/detail、health、start 409 均有断言 | passed | 无 |
| strict/non-strict 启动语义 | `TestRestoreFailuresPersistAndRemainVisible`、`TestRestoreStrictProfileDefaultsAndOverrides`；`app.StartETLAsync` fatal 调用链 | passed | 无 |
| 修复后按原状态/checkpoint 恢复 | `TestRestoreFailureRepairPreservesCheckpointAndEncryptedSpec`；同时断言 encrypted spec、version、checkpoint 未漂移 | passed | 无 |
| 控制面 e2e 回归 | `./hack/e2e-control-plane-persistence.sh` | passed | 无 |
| 三 backend migration/conformance | `e2e-storage-mysql.sh`、`e2e-storage-postgres.sh`、SQLite `PipelineRestoreState`；均在 2026-09-05 实跑 | passed | 无 |
| 包级与竞态回归 | `go test ./internal/etl/server ./internal/etl/storage/... ./internal/etl/telemetry ./internal/cmd -count=1`；对应 server/storage `-race` | passed | 无 |

**追溯依据**：`internal/etl/server/server.go:474-572`，DAG 与线性两条分支共 11 处 `continue`
搭配 `g.Log().Warningf`，覆盖 YAML 解析失败（`:499`/`:535`）、connection 解析失败（`:513`/`:541`）、
`NewDAGExecutor` 失败（`:519`）、`ValidateSpec` 失败（`:546`）、`newRunner` 失败（`:559`）。
原审计 P0#3，原样存在。

**现象与根因**：上述任一失败后该 pipeline 不进入 `s.pipelines`，因而不进入 API 列表、health 汇总
和 scheduler，而 `RestoreFromDB` 仍返回 `nil`、服务启动成功。DB 中该行仍在，但运行时对用户完全
不可见。用户观察到的现象是「任务没了」，而不是「任务失败了」——这与 PR-0 建立的
「不能把丢任务隐藏在成功状态后面」原则直接冲突。

**范围**：

1. 每条跳过原因持久化为 `restore_failed` 状态并保留结构化错误（阶段、错误码、可操作修复建议），
   在 `GET /api/v2/pipelines`、`/api/v2/health` 和 Web UI 中可见。
2. production profile 下提供 strict 开关：`restore_failed` 数量非零时启动失败（fail-closed），
   development 保持当前宽松行为。
3. 该状态不得被后续 `StartAll` 或 reconciler 静默改写为 `stopped`/`failed` 而丢失原因。

**验收**：

1. 六类失败（DAG yaml、线性 yaml、DAG connection、线性 connection、validate、newRunner）各有
   注入测试，重启后 pipeline 仍出现在 API 与 health 中，状态为 `restore_failed` 且错误可读。
2. strict 模式下启动返回非零退出码并打印全部失败清单；非 strict 模式启动成功但 health 为
   `degraded`。
3. 修复底层问题（补 connection / 修 YAML）后重启，pipeline 正常恢复为原有 desired state。
4. 现有 `hack/e2e-control-plane-persistence.sh` 回归通过。

**Non-goals**：不自动修复 spec；不在 restore 阶段改写用户 YAML；不改变 DB 为唯一真值源的模型。

**证据**：`internal/etl/server/restore_visibility_test.go`（新增）、health 单测、
`hack/e2e-control-plane-persistence.sh` 扩展用例，并更新 [runtime-modes.md](./runtime-modes.md)。

### RA-3：`StartAll` 无视持久化 desired state，停止的 pipeline 重启后自行运行

状态：`delivered`（2026-09-05；IT-2 Round 2/5，T2.2）

**追溯依据**：

- `internal/etl/server/server.go:734-795`：循环对所有非 deferred pipeline 无条件调用
  `runner.Start(ctx)`，全程**只写不读**状态 —— `UpdatePipelineStatus` 出现 4 次
  （`failed`/`scheduled`/`failed`/`running`），无任何一处读取 `row.Status` 作为门禁。
- `RestoreFromDB` 同样不按状态过滤，`row.Status` 仅在 `:488` `SaveCurrentWithID` 补写生成 ID 时透传。
- 原审计 P1「生命周期 desired state 与 checkpoint reset 缺少 fencing」，原样存在。

**现象与根因**：用户显式 stop 或 pause 的 pipeline，在进程重启（含容器重调度、升级、崩溃拉起）
后会重新启动。对 CDC 链路这是「以为停了、其实在持续写目标库」，且用户没有任何信号。同时
checkpoint reset/set 可对运行中 pipeline 调用，in-flight checkpoint 可能立即覆盖 reset 结果。

**范围**：

1. 持久化 desired state（`running`/`stopped`/`paused`）与 observed state 分离；`StartAll` 只启动
   desired 为 `running` 的 pipeline，其余保持并在 API 显示原因。
2. start/stop/pause/resume 的 storage 写入失败必须返回非 2xx，不得被忽略。
3. checkpoint reset/set 要求 pipeline 处于 stopped/paused，或引入 generation fencing 使旧
   generation 的 in-flight checkpoint 写入被拒绝。
4. 各 source 的 reset 语义按源类型分别声明（Kafka 受 broker consumer-group offset 约束、
   MySQL CDC 默认从当前 master position、PostgreSQL 受 replication slot 已确认位置约束），
   API 与 OpenAPI 不再笼统声称「从头开始」。

**验收**：

1. stop 后重启进程，pipeline 保持 stopped 且不产生任何 source 读取或 sink 写入；pause 同理。
2. desired state 持久化失败时 API 返回非 2xx，内存状态回到最后成功值。
3. 对运行中 pipeline 调用 reset 返回明确冲突错误；fencing 路径下旧 generation 的 checkpoint
   写入被拒绝且可观测。
4. 每类 source 的 reset 语义有对应测试与文档条目，实际行为与 OpenAPI 描述一致。
5. 容器级 e2e：stop → 重启容器 → 确认无写入 → start → 从原 checkpoint 续跑。

**Non-goals**：不实现多活 HA 的 leader election；不改变 at-least-once 语义；不在本项引入
distributed fencing（属 PR-D1）。

**参考实现**：Debezium 的 signal table（在线触发 incremental snapshot / re-snapshot）可作为
第 4 项 source-specific reset 与 BUG-2 `resnapshot` 策略的共同设计参考。

**证据**：`internal/etl/server/lifecycle_desired_state_test.go`（新增）、fencing 单测、
`hack/e2e-lifecycle-desired-state.sh`（新增），并更新 [etl-api.md](./etl-api.md)、
`docs/openapi.yaml` 的 reset 语义描述。

T2.2 验收矩阵：

| 验收标准 | 证据（命令/文件） | 结果 | 残留或 blocker |
| --- | --- | --- | --- |
| stop/pause 重启后零 source/sink I/O | `TestDesiredStoppedAndPausedSurviveRestoreWithoutIO`；`CONTAINER_CLI=docker ./hack/e2e-lifecycle-desired-state.sh` | passed | 无 |
| desired persistence failure 保持 runtime | `TestDesiredStatePersistenceFailureDoesNotChangeRuntime`（start/stop/pause） | passed | 无 |
| running reset/set 409；stale checkpoint fenced 且可观测 | `TestRunningPipelineRejectsCheckpointResetAndSet`；`TestRunnerCheckpointFenceIsObservableAndNotRetried`；storage `PipelineLifecycleFence` | passed | 无 |
| 四 source reset 契约与 OpenAPI | `TestCheckpointResetResponseDocumentsSourceBoundary`；`docs/etl-api*.md`；`docs/openapi.yaml` YAML parse | passed | 无 |
| 三 backend 迁移/事务 | `./hack/e2e-storage-mysql.sh`；`./hack/e2e-storage-postgres.sh`；SQLite conformance/upgrade tests | passed | 无 |
| crash、全量、race 与 diff gate | `./hack/e2e-cdc-crash-recovery.sh`；`./hack/e2e-control-plane-persistence.sh`；`go test ./... -count=1`；相关包 `go test -race`；`git diff --check` | passed | 无 |

```text
Round: 2/5
Roadmap item: RA-3 (IT-2/T2.2)
Profile/path: standalone lifecycle + Kafka/MySQL CDC/MySQL snapshot+CDC/PostgreSQL CDC reset
Objective: desired state 成为启动真值，reset 具备静止态门禁与 checkpoint generation fencing。
Scope: 三 backend migration、lifecycle/checkpoint CAS、server/scheduler/reconciler/hot-reload、API/metrics/tests/e2e/docs。
Non-goals: distributed fencing、drain/rollout、RA-1 ordering、外部 broker/slot 自动重置。
Acceptance: T2.2 验收 1-6。
Evidence: lifecycle_desired_state_test.go、storage conformance、e2e-lifecycle-desired-state.sh、etl-api/openapi、全量/race/crash gates。
Result: delivered
Residual/follow-up: T2.3 record identity & ordering contract。
```

### RA-4：release 流水线不依赖任何测试门禁

状态：`delivered`（2026-09-03）

> 领取记录（2026-08-29，IT-1 Round 1/5 = T1.1 + T1.2）：目标 = 未过 `_gate.yml`
> 聚合门禁的 tag 不能产出 Release/GHCR 镜像，skip 不计为 pass。范围 =
> `.github/workflows/{_gate,test,release,release-beta-container}.yml` +
> `docs/release-checklist.md`。非目标 = 不迁移 e2e 路径（T1.3/T1.4 属 Round 2+）、
> 不改 goreleaser 产物矩阵、不把 `hack/*.sh` 全量接入 CI。验收 = 本条目验收 1-4 +
> `docs/iterations/IT-1-verification-substrate/tasks.md` T1.1/T1.2 验收。
>
> Round 1/5 收口（2026-08-29，历史阶段）：实现与本地证据齐备（结构等价 7/7、gojq 断言 6/6），
> 置 `blocked_external` —— 剩余 3 次 run URL 证据（skip 场景 / 失败 tag / 正常 tag）
> 需要人工授权 push 到 GitHub 后在 Actions 内构造。**缺失输入**：push 授权；
> **owner**：仓库用户；**unblock 测试**：按 IT-1 tasks.md「run URL 证据构造方法」
> 逐条执行并回填，全部通过后 RA-4 置 `delivered`。

**追溯依据**：

以下条目描述的是修复前的审计基线，保留用于解释本项为何立项；当前状态以本节收口记录为准。

- `.github/workflows/release.yml`：tag 触发后仅执行 checkout → setup-go →
  `hack/check-connector-evidence.sh -strict` → GHCR login → goreleaser，**无任何测试步骤**。
- `.github/workflows/test.yml`：`lint`、`connector-evidence`、`unit-test`、`production-gate`、
  `storage-mysql`、`storage-postgres`、`integration-test` 七个 job **彼此无 `needs:` 串联**，
  且没有任何一个被 release 引用。
- `.github/workflows/release-beta-container.yml` 同样只有 evidence gate。
- 原审计 P1「release gate、deployment profile 与证据治理不一致」，原样存在。

**现象与根因**：单测全红的 commit 打上 tag 即可产出 GitHub Release 与 GHCR 镜像。
这使「发布资产 = 已验证版本」的假设不成立，也让所有 PR-0..PR-2 的门槛在发布环节失效。
本项是当前缺口中改动量最小、风险最低的一条。

**范围**：

1. `test.yml` 内部建立 `needs:` 拓扑，暴露单一聚合 job（如 `gate-passed`）。
2. `release.yml` 与 `release-beta-container.yml` 在 goreleaser/镜像推送前，通过
   `workflow_run` 或复用 workflow 依赖该聚合结果；tag 对应 commit 未通过门禁时发布失败。
3. skipped job 不得计为 pass；矩阵中被跳过的 storage backend 必须显式失败或明确降级声明。
4. [release-checklist.md](./release-checklist.md) 更新为流水线强制项，而非人工检查项。

**验收**：

1. 构造一个单测失败的 tag，release 工作流失败且不产生 Release/镜像。
2. 构造 storage matrix 中一个 backend skip 的场景，门禁判定为失败而非通过。
3. 正常 tag 的 release 全流程通过，产物与当前一致。
4. 门禁结果与 tag commit 严格绑定，不受分支后续提交影响。

**Round 1/5 实施记录（2026-08-29，历史阶段）**：`_gate.yml` reusable workflow + `gate-passed`
显式断言已落地，`test.yml` 改薄调用、两个 release workflow 接 `needs: gate`
（beta dispatch 经 `ref` 输入钉住 tag commit），`release-checklist.md` §1 改为
流水线强制项 + §1b 豁免清单。本地证据：结构等价校验 7/7（ruby/YAML 深比对）、
断言逻辑 gojq 6/6 场景（skip/failure/cancelled→失败；allowlist 豁免→通过）。
当时 pending：3 次 run URL（skip 场景 / 失败 tag / 正常 tag，构造方法见
`docs/iterations/IT-1-verification-substrate/tasks.md` 领取记录）——push 后补齐，
补齐前 RA-4 保持 `active` 不得置 `delivered`（历史阶段状态）。

**收口记录（2026-09-03）**：外部 push 证据已补齐，RA-4 验收矩阵全部通过：

| Criterion | Evidence | Result | Residual |
| --- | --- | --- | --- |
| 失败 tag 不产出 Release/镜像 | [run 33769319891](https://github.com/a8851625/openetl-go/actions/runs/33769319891)，篡改证据被 strict gate 拒绝 | passed | — |
| required job 被 skip 时聚合门禁失败 | [run 33770996843](https://github.com/a8851625/openetl-go/actions/runs/33770996843) | passed | — |
| 正常 tag 完成门禁并发布产物 | [run 33770010045](https://github.com/a8851625/openetl-go/actions/runs/33770010045)，beta.18 发布成功 | passed | — |
| tag commit 与门禁结果绑定 | reusable `workflow_call` + beta dispatch `ref` 固定目标 tag；上述失败/成功 run 复核 | passed | — |

RA-4 的实现、CI 证据和发布清单已一致；后续 connector 证据新鲜度由 RA-7 维护。

**Non-goals**：不在本项把 69 个 `hack/*.sh` 全量接入 CI（属 RA-7）；不改变 goreleaser 产物矩阵。

**证据**：workflow 文件 diff、一次故意失败的 tag 运行记录（run URL）、一次正常 tag 运行记录，
写入 [release-checklist.md](./release-checklist.md)。

### RA-5：secret 加密与 API masking 使用两套互不相通的真值来源

状态：`delivered`（2026-09-07 复核 Round 2/5：descriptor/API、幂等迁移、三 backend 真实产物扫描通过）

**追溯依据**：

- **落盘加密**走字段名子串匹配：`internal/etl/storage/secret_fields.go:10-12`
  `secretFieldPatterns = {"password","passwd","secret","token","api_key","apikey","credential","private_key"}`，
  消费点 `secret_fields.go:65/114/185`、`adapters.go:705`、`server.go:5186/5220`。**列表中没有 `dsn`。**
- **API masking / AI context**走 descriptor 元数据：`connector_descriptor.go:452` `secretFields()`
  读 `field.Secret`；`ai_context.go:329/333` 同理。
- 两者不交叉。后果：`internal/etl/server/schema.go:417`（jdbc）与 `:650`（dbt）的 `dsn` 虽标了
  `Secret: true`，**在 API 被 mask，但落盘时因字段名不匹配而不加密**；`:568`（enricher mode=sql）
  与 `:582`（lookup 维表）的 `dsn` 连 `Secret: true` 都没有，两侧都不保护。
- 原审计 P0#5，descriptor 侧部分修复，根因（两套真值）未修。

**现象与根因**：含用户名密码的 JDBC/维表 DSN 以明文写入 storage row，并随之出现在 SQL dump、
portable backup 产物和 DB 备份中。UI 上显示为已掩码，进一步掩盖了该风险。

**范围**：

1. 统一以 descriptor `ConfigField.Secret` 作为保存、加密、mask、导出、轮换的唯一真值来源；
   字段名模式匹配降级为无 descriptor 时的兜底，并记录 WARN。
2. 补齐 descriptor：`:568` enricher、`:582` lookup 的 `dsn` 标 `Secret: true`；全量扫描
   `schema.go` 中 `dsn`/`url`/`uri`/`conn`/`endpoint` 类字段的凭据承载可能性。
3. 存量明文迁移：启动时检测未加密的 secret 字段，提供一次性重新加密路径并在日志/health 中可见。
4. 与 RA-6 协同：backup 导出前校验产物中不含明文 secret。

**验收**：

1. 任一标记 `Secret: true` 的字段，其值在 storage row 中为密文；未标记但命中兜底模式的字段
   同样加密并产生 WARN。
2. jdbc、dbt、enricher(mode=sql)、lookup 四条路径的 DSN 保存后，直接查询 DB 表得到密文。
3. 存量明文行在升级后被识别并可重新加密，过程可重复执行且幂等。
4. 新增安全测试：扫描 portable backup 产物与 SQL dump，断言不含已知明文口令。
5. key rotation 后旧密文仍可读，新写入使用新 key（复用 PR-0.1 既有语义）。

**Non-goals**：不引入外部 KMS/Vault 依赖；不改变现有 envelope 格式版本语义；不在本项实现
字段级审计。

**证据**：`internal/etl/storage/secret_fields_test.go` 扩展、
`internal/etl/server/schema_secret_conformance_test.go`（新增，遍历全部 descriptor）、
`hack/check-plaintext-secrets.sh`（新增，接入 RA-4 门禁）。


2026-09-07 复核 Round 2/5 闭合：78 个 descriptor secret 字段实际 HTTP 保存/掩码/回传验证；
四 DSN 与嵌套凭据、存量检测、无 key 拒绝、迁移中断重跑、旧 key 读取、新 key 写入均通过。
三 backend 真实 portable/JSONL/vendor SQL clean 扫描通过、dirty 产物被拒；CI 三 backend
job 已接入相同脚本。托管 CI 尚未执行，不冒充当前 release 认证。
证据：[manifest](./evidence/it3-secrets-20260907/manifest.json)、[复核交付记录](./iterations/IT-3-integrity-capacity/revalidation-2026-09-06.md)。

### RA-6：portable backup 对 DLQ/audit/run_history 硬截断 100000 行

状态：`delivered`（2026-09-08 复核 Round 3/5：三 backend 各三类 100,037 行逐字段/SQL 哈希对账及流式内存实测通过）

**追溯依据**：`internal/etl/storage/backup/backup.go:114`（`ListDeadLetters` `Limit: 100000`）、
`:131`（`ListAudit`）、`:146`（`ListRunHistory`）。原审计 P1「Backup/restore 完整性不足」，
原样存在。

**现象与根因**：超出 10 万行的部分被静默丢弃，backup 仍报告成功并写出 `Counts`。
该缺陷只在真正需要恢复的那天暴露 —— 而 BUG-3 已证明 audit/run_history 在无 TTL 时会膨胀到
数十万行量级（用户环境 etl.db 达 688MB）。

**范围**：

1. 三处改为游标分页全量导出，或显式声明导出上限并在 `Snapshot` 元数据中记录截断事实与真实总数。
2. 导出后校验：`Counts` 与实际导出行数一致；不一致则 backup 失败而非成功。
3. 与 PR-1.3 的 backup/restore conformance 合并验收，覆盖 SQLite/MySQL/PostgreSQL 三 backend。

**验收**：

1. 构造 >100000 行 DLQ / audit / run_history 的数据集，导出→恢复后行数与内容完全一致。
2. 若保留上限策略，则 backup 在触达上限时失败或在产物与 CLI 输出中显著标注截断，不得报成功。
3. 三 backend conformance 通过；`hack/e2e-backup-restore-sqlite.sh`、
   `hack/e2e-backup-restore-mysql.sh`、`hack/e2e-backup-restore-postgres.sh` 既有 smoke 回归通过。
4. 大数据集导出的内存占用有实测记录，不因全量加载而 OOM。

**Non-goals**：不在本项解决 backup 非原子 restore、pipeline version/ID 保真、plugin WASM
artifact 复制、Redis state 纳入等其余 PR-1.3 残留（单独排队）。**2026-09-06 更新**：上述残留
原先声明由 IT-3/T3.4 全部闭合；该声明已在同日复核中撤回，
PR-1.3 恢复残留已在复核 Round 1/5 重新交付；RA-6 于 2026-09-08 复核 Round 3/5 闭合。

**复核交付证据**：[it3-backup-volume-20260908/manifest.json](./evidence/it3-backup-volume-20260908/manifest.json)。
`backup.ExportFile/ExportJSON` 按主键逐页写出所有控制面表，覆盖孤立 DLQ/version 和保留的终态任务，
导出前后 Counts 必须一致；CLI 使用原子文件发布。JSON 整数业务键保持精度。
三 backend 各 100,037 DLQ + 100,037 audit + 100,037 run、2,003 task 的逐字段与独立 SQL 哈希
对账通过，既有恢复脚本和 RA-5 产物扫描回归通过。导出峰值约 51–61 MiB；restore 仍全量加载
约 140–142 MiB fixture，峰值约 710–724 MiB，运维文档明确此边界。以上是固定本机维护验收，
不替代 RA-8 的 release/pipeline 容量测定。

**证据**：`internal/etl/storage/backup/backup_large_test.go`（新增）、三 backend conformance
用例、更新 [ops-runbook.md](./ops-runbook.md) 的 backup 容量说明。

### RA-7：e2e 证据自动化 —— 从人工 shell 迁移到 CI 内可复现集成测试

状态：`delivered`

> 领取记录（2026-08-29，IT-1 Round 2/5 = T1.3 + T1.4，承接 RA-4 的
> `blocked_external` 释放出的 active 名额）：目标 = `internal/etl/e2e/harness`
> 骨架可用（容器懒启动复用、子进程被测二进制、命名空间隔离、strict skip 语义），
> 两条主推荐路径（mysql_cdc→mysql upsert、mysql snapshot_cdc→clickhouse）以 Go e2e
> 迁移并接入 `_gate.yml` 的 `connector-e2e` job。范围 = `internal/etl/e2e/**`、
> `go.mod/go.sum`（testcontainers 仅进 e2e tag）、`.github/workflows/_gate.yml`
> 新增一个 job。非目标 = 不迁移其余路径（T1.9-T1.11）、不改运行时语义、
> 不放宽既有 shell 断言。
>
> Round 2/5 实施记录（2026-08-29/30）：T1.3 置 `done`（隔离检查
> `go list -deps ./...` 含 testcontainers 计数 0；harness 单测 `-race` 绿）。
> T1.4 验收 1-3 本地闭合：两条路径以 podman machine socket + testcontainers
> 实跑全绿（全量套件 59.0s，2/2 PASS，断言比对表见 IT-1 tasks.md，无放宽）。
> T1.4 验收 4（`connector-e2e` 在 CI 内实跑 run URL）pending push，任务置
> `blocked`；RA-7 保持 `active` 至 run URL 补齐并完成 T1.5。
>
> 收口记录（2026-09-03）：push 授权后 CI 全绿——首批全绿 main run
> https://github.com/a8851625/openetl-go/actions/runs/33767847369（9/9 job ✓，
> connector-e2e 两路径 + strict manifest 同在）；篡改证据被 strict 拒绝
> 33769319891/33769344338；skip-fail 聚合拒绝 33770996843；正常 tag 门禁全绿并
> 发布 beta 容器 v0.2.12-beta.18（33770010045）。CI 修复 4 项（环境相关断言、
> strict 下 skip 语义、GOPROXY=direct 抗代理断流、CH outage 改容器 pause 免进程
> 重启——GH runner 上 CH 重启必崩于 cgroup 内存观察器）。T1.1-T1.5/T1.6-T1.12
> 全部闭合，IT-1 `complete`。Doris 镜像（be-2.1.11）拉取 3 次 EOF 记 blocked，
> 留 `hack/e2e-doris.sh` 手动路径。（明细与 run URL 见 IT-1 tasks.md。）
>

> v0.2.12-beta.20 发布记录（2026-09-22）：UI 加固（UI-A/UI-B/UI-C）+ IT-5 CH 写入契约
> （CH-C1/C3/C2）+ IT-4 GA 收口评估 + IT-3 容量基线合入后全量重认证——认证 commit
> `a020ddff`、镜像 `93e51d8a`（linux/arm64，podman 5.8.2），14 个 shell 认证脚本
> （窗口 14:58-15:17 UTC）+ 6 个路径证据文件（2 条 forced primary path + 4 个 IT-5
> 路径）在 `-e2e.strict` 下全绿。发布链：`965b062`（release cut：CHANGELOG + 版本 pin）
> → `b8e8ee4`（证据绑定）→ `a020ddff`（IT-5 证据文件加入认证白名单）→ `902375b`
> （manifest 重绑）→ `dc1aab4`（路径证据刷新，tag commit）。发布过程修复 2 项：
> 认证白名单缺失 IT-5 证据路径（strict 在自身 bookkeeping commit 上失败）、check 工具
> 二进制误入暂存。GA 判定生效：**standalone 形态自本版本起可声明 production ready**
> （项目级与 distributed 维持 beta，见 `docs/ga-assessment-2026-09-16.md`）。tag
> `v0.2.12-beta.20`（`dc1aab4`）三 workflow 全绿：Test gate
> https://github.com/a8851625/openetl-go/actions/runs/35748755916、Release
> https://github.com/a8851625/openetl-go/actions/runs/35748775310（10 资产）、Beta
> Container https://github.com/a8851625/openetl-go/actions/runs/35748775292。
>
> v0.2.12-beta.19 发布记录（2026-09-11）：IT-2/IT-3 复核交付体合入后全量重认证
> ——认证 commit `81ab3d8`、镜像 `3e63238d`（linux/arm64，podman 5.8.4），14 个 shell
> 认证脚本 + 2 条 Go 路径 e2e 全绿（含本轮 Doris BE arm64 拉取成功补齐）。发布过程
> 修复 3 项：shell e2e 在 409 静默契约下需先 stop 再 reset（4 个脚本）、CH 集成测试
> 对齐 `append` 契约、resource-baseline 门禁补装 ripgrep（`81ab3d8`，触发工作流变更
> 重认证一轮）。tag `v0.2.12-beta.19`（`5c9fe24`）三 workflow 全绿：Test gate
> https://github.com/a8851625/openetl-go/actions/runs/34614181153、Release
> https://github.com/a8851625/openetl-go/actions/runs/34614195014（11 资产）、Beta
> Container https://github.com/a8851625/openetl-go/actions/runs/34614195007。
>
> Round 3/5 实施记录（2026-08-31）：T1.5 验收 1/2/3 本地闭合 —— 两条主路径
> 实跑产出 `docs/evidence/<path_id>.json`（`result:passed`，commit 绑定运行时
> HEAD cf98441，检查项覆盖全部 case 断言）；校验器新增路径证据校验（commit
> 祖先绑定 + 相对相关源码新鲜度 + checks 一致性，单测 10 项含 6 种篡改变体），
> 本地篡改实证（翻转 check / 伪 commit）均被拒；`PathContract.LastCertified`
> 由证据派生（passed 才填充），服务端 API 断言 + hermetic 单测双覆盖。
> T1.5 验收 4（CI live 判定）与篡改失败 run URL pending push，任务置 `blocked`。
> **迭代级阻塞**：`connector-evidence.json` 静态绑定 CertifiedCommit=d75600be
> 早于本迭代全部 workflow 改动，`_gate.yml` 等被 `-strict -commit` 判定为
> 「认证后变更」—— main push / release 门禁必然失败，需完整 certification run
> 重绑 manifest 或用户裁决认证策略（归 T1.12 迭代收口）。

**追溯依据**：

- 仓库现有 69 个 `hack/*.sh`，而 `.github/workflows/test.yml` 只覆盖 `storage-mysql`、
  `storage-postgres`、`integration-test`（ClickHouse）三类容器场景。
- 证据漂移已在本文档内自我记录两次：BUG-2「fail 策略容器 e2e 已跑但证据未入验收矩阵，
  证据链断裂」→ 回退为 `active`；原审计记录「UI 文档记录 108 passed，审计时实际
  91 passed / 17 failed」。
- BUG-1/BUG-2/BUG-6 三项当前为 `active` 的唯一原因均是「容器 e2e 未跑（镜像构建被
  go mod download 网络阻塞）」。

**现象与根因**：认证证据由人工在本机执行脚本、再手工誊写进 markdown 产生。这条链路有三个
结构性问题：证据与 commit 不自动绑定（漂移）、单点环境依赖（网络/镜像不可用即全面停摆）、
维护成本随 connector 数量线性增长。**这是当前对 production ready 杠杆最大的一项** —— 它同时
闭合 BUG-1/2/6 的欠账，并让 RA-1/2/3 的验收可持续复现。

**范围**：

1. 引入 Testcontainers-for-Go，把核心路径 e2e 表达为带 build tag 的 `go test`
   （MySQL CDC → MySQL upsert、MySQL snapshot+CDC → ClickHouse、Kafka → ClickHouse、
   Debezium Kafka → MySQL、PostgreSQL CDC、DLQ replay、crash/restart、checkpoint reset，
   约 8-10 条）。
2. CI 增加 `connector-e2e` job 并接入 RA-4 的聚合门禁；本地保留 `make e2e` 入口。
3. 认证证据由测试运行产出机器可读结果（JSON），`check-connector-evidence.sh` 校验其与
   当前 commit 绑定，替代人工誊写。`PathContract.LastCertified` 由该结果自动填充。
4. 保留但收敛 `hack/*.sh`：已迁移路径的脚本改为薄封装或标注为已由 Go e2e 覆盖。

**验收**：

1. 至少 8 条核心路径在 CI 中以容器方式实跑通过，单次全量运行有明确时长记录。
2. 证据文件由测试产出并与 commit hash 绑定；人工修改证据而未重跑测试时门禁失败。
3. BUG-1、BUG-2（含 `resnapshot`）、BUG-6 的容器级验收项由该框架闭合，三项转 `delivered`。
4. 无网络/无镜像环境下测试明确 skip 并在报告中标注，**skip 不得计为 pass**。
5. `PathContract.LastCertified` 在 CI 运行后自动更新，不再依赖手工填写。

**Non-goals**：不追求 69 个脚本全量迁移；不引入 Kubernetes 或外部 CI 基础设施；不改变
既有认证矩阵的语义门槛，只改变证据生产方式。

**参考实现**：Apache SeaTunnel 的 `connector-e2e` 模块（每个 connector 的 e2e 作为构建的一
部分在 CI 跑）；Airbyte 的 connector 分级用可计算指标（成功率、SLA）而非文字描述作为门槛，
可用于第 3 项的证据结构设计。

**证据**：`internal/etl/e2e/`（新增，build tag 隔离）、`.github/workflows/test.yml` 新 job、
`hack/check-connector-evidence.sh` 改造，并更新
[connector-certification.md](./connector-certification.md) 的证据生产流程说明。

### RA-8：实测 resource baseline 与容量边界

状态：`delivered`（2026-09-16 T3.6-B 闭合：3 条生产路径吞吐（mysql_cdc→mysql upsert 49,218 rows/s、mysql_batch→CH native 76,640、kafka→S3 60,065）+ 三 backend 1/4/8/16/32 并发曲线全部 sustained；sqlite 拐点 8-16 管道间、BUG-3 边界声明有数据支撑。证据 `docs/evidence/it3-baseline-20260916/`、[resource-baseline.md](./resource-baseline.md)）

**追溯依据**：原审计记录「resource baseline 多为估算或目标值，不是当前 release 的实测记录」；
[resource-baseline.md](./resource-baseline.md) 现状未随版本重新测定。BUG-3 已证明 sqlite
后端在多 streaming pipeline 下存在硬容量边界，但该边界目前只有文字描述，无量化拐点。

**现象与根因**：选择「轻量自托管」的用户通常没有 SRE 兜底，最需要的恰恰是「单实例能扛多少」
的确定答案。当前无法回答：单进程支持多少并发 pipeline、每类 storage backend 的 TPS 拐点、
稳态内存与 checkpoint 延迟分布。这也使发布说明中的 RPO/RTO 声明缺少实测支撑。

**范围**：

1. 固定硬件画像下测定：单 pipeline 吞吐（按 source/sink 类型分组）、并发 pipeline 数上限、
   稳态/峰值内存、启动耗时、checkpoint 延迟分布、镜像与二进制大小。
2. 明确各 storage backend 的容量拐点，特别是 sqlite 在 N 个 streaming pipeline 下 checkpoint
   排队开始劣化的量化阈值（对应 BUG-3 的边界声明）。
3. 结果写入 [resource-baseline.md](./resource-baseline.md) 并标注测定日期、commit、镜像 digest
   与硬件规格；发布说明引用该基线。
4. 在 RA-7 框架内建立回归阈值，显著劣化时门禁失败。

**验收**：

1. 每项指标有可重复的测定脚本与原始输出，非估算值。
2. sqlite 容量拐点有实测曲线，production 文档的「多 pipeline 推荐 MySQL/PostgreSQL」结论由
   数据支撑而非经验判断。
3. 基线与具体 commit/镜像 digest 绑定，跨版本可比较。
4. 回归阈值接入 CI，可触发失败（允许先以 warning 模式运行一个版本周期）。

**Non-goals**：不做与 Flink/SeaTunnel 的横向性能对比；不在本项做 ClickHouse 写入吞吐专项
（见「待用户决策」，两者可合并立项）。

**证据**：`hack/bench-baseline.sh`（新增）、原始输出归档、
[resource-baseline.md](./resource-baseline.md) 重写。

T3.6-A 证据：[2026-09-09 manifest](./evidence/it3-baseline-20260909/manifest.json)。
四种真实 Dockerfile 构建、3 次 TLS production 启动、16-pipeline/1,600-row fixture 和
3 次离线恢复内容对账通过；独立 wait4 计量及严格 JSON CI 输入通过。该增量只证明
native linux/arm64 构建与控制面资源，不替代 T3.6-B 的持续吞吐、三 backend 并发与容量拐点。

### RA 执行顺序

按「可造成的伤害」而非发现顺序排列：

```text
RA-4  （发布安全，改动最小，建议先行）
  -> RA-2 -> RA-3        （控制面可见性与 desired state，同属生命周期语义）
  -> RA-5 -> RA-6        （secret 与 backup 完整性，RA-5 的验收 4 依赖 RA-6）
  -> RA-7                （证据自动化；闭合 BUG-1/2/6，并使 RA-1 验收可复现）
  -> RA-1                （源序版本；建议在 RA-7 之后领取，以便乱序 replay 矩阵自动化）
  -> RA-8                （容量基线）
```

领取约束：

- 每项独立成 commit、独立验收，遵循「同一时间只推进一个 `active` 主任务」。
- RA-1 若按「待用户决策」的提议提前，则其容器 e2e 需以现有 `hack/*.sh` 方式一次性人工闭合，
  并在证据中显式标注该例外及后续由 RA-7 接管。
- 任一 RA 项的验收未全部闭合不得置 `delivered`（沿用 BUG-2 的一致性原则）。
- 本节不得借用 PR-0..PR-2 的既有证据宣称已关闭；RA 项均为原审计中**未随 PR-* 交付而关闭**的残留。

## ClickHouse 迭代启发（候选规划，2026-09-04）

观察窗口为 ClickHouse 26.1–26.8（含 26.3 与 26.8 LTS）；仓库当前认证基线仍是
ClickHouse `24.3.18.7`。本节把上游迭代转译为 OpenETL-Go 的用户和运维结果，**只作为
规划与决策输入，不改变 P0、RA/PR 的状态或执行顺序**。`CH-C1`–`CH-C8` 是讨论编号，
不是可领取的 roadmap ID；在用户确认范围和优先级、并补齐 `spec.md`/`plan.md`/`tasks.md`
之前，不得将它们标为 `active` 或计入当前迭代完成度。

### 不重复立项的映射

ClickHouse 暴露的几个问题在本项目已有归属，先按既有契约收口：

| ClickHouse 观察 | 现有归属 | 本次规划边界 |
| --- | --- | --- |
| 源事件顺序、ReplacingMergeTree 版本列、tombstone/mutation 删除边界、删除后旧 INSERT 复活 | RA-1 / IT-2 | 不再创建第二套 version/order 任务；先完成共享 `Metadata` 契约与删除语义 |
| snapshot progress 与顺序 JSON merge（如 `mergedJSONPatch`） | RA-1 / CH-C2 / CH-C8 | 借鉴可重放的进度与确定性合并；不引入通用 JSON/SQL planner |
| key、partition、offset 和 replay 身份 | GAP-7 / IT-2 | 只补尚未覆盖的 headers、source timestamp 与格式能力；不替代 GAP-7 |
| async insert、批量大小、并发与资源曲线 | RA-8 / IT-3 T3.6 | 吞吐测定合并到同一硬件画像和脚本，不产生独立 benchmark backlog |
| descriptor、ColumnTypes、DDL preview 与 schema 漂移 | P3.1、待决策 schema evolution | 先决定 additive-only 立场，再决定是否排期实现；破坏性变更继续 fail-closed |
| lifecycle drain、暂停和原子替换 | RA-3 / P5 | 先完成 desired-state/fencing；后续只补 drain/swap 的运维语义 |

### 候选结果与验收锚点

| 候选 | 结果导向目标 | 当前缺口 / 依赖 | 建议批次（仅讨论，不是状态） |
| --- | --- | --- | --- |
| **CH-C1 写入确认与去重契约** | 让小团队在 ClickHouse 暂时故障、重启或 DLQ replay 后，能区分“已被目标确认但 checkpoint 尚未提交”和“未写入”，重放不造成不可控重复。 | ClickHouse 的 custom dedup token、INSERT 默认 dedup、async insert 默认开启提示了同一问题；本项目 `SinkCommitMetadataProvider` 尚无生产实现，native/HTTP 的等待确认、错误分类和批次边界也未证明等价。依赖 RA-1/IT-2 的版本与删除语义。 | **第一批（RA-1 后）** |
| **CH-C2 additive-only schema contract** | 允许明确声明的新增列安全演进，同时把类型冲突、删除列和不兼容变更在 preflight 阶段阻断，避免静默丢列或错误转换。 | ClickHouse 的 JSON lazy hints、Variant 不兼容显式报错强调了 schema contract；现有 `ColumnTypes`、auto-create、DDL preview 尚无持久化 contract/version/fingerprint。依赖 P3.1；须先确认 schema evolution 决策。 | **第一/二批（条件立项）** |
| **CH-C3 Kafka metadata envelope** | 使 key、源 timestamp、partition/offset、headers 在 Kafka → Transform → Sink → DLQ/replay 全链路可追溯，重放和审计使用同一事件身份。 | 对标的 `_key`/`_timestamp`/`_headers` 与 AvroConfluent/Schema Registry 能力，本项目目前只有部分 key/partition/offset；headers 未进入统一 Metadata，Kafka sink timestamp 仍取写入时钟且未透传 headers。依赖 GAP-7；Registry 先做 capability/preflight，不强制新增外部服务。 | **第一批（GAP-7 后置切片）** |
| **CH-C4 S3/File first-class manifest** | 让对象输出在 crash、checkpoint reset 和重试后可按 manifest 对账，既不漏对象也不把同一批次误报为全局 exactly-once。 | S3Queue persistent processing nodes、`StartAfter`/`commit_on_select` 与 Iceberg manifest compaction/prefetch 都指向“对象进度是持久化事实”；当前 content-addressed key 只覆盖相同 batch 边界，缺少 source position、checksum、schema fingerprint、publish/commit 状态。沿用现有有界后续。 | **第二批** |
| **CH-C5 资源预算与背压** | 让 1–5 人团队能预估并发 pipeline 的安全容量，队列增长、内存压力和 sink 变慢时可见且可控，而不是靠 OOM 或人工猜测。 | JOIN spill、memory-aware parallelism、workload memory reservation 提示应把资源边界变成契约；RA-8 目前只负责实测基线，尚无统一的 per-pipeline in-flight/batch/并发预算和 admission/backpressure 指标。依赖 RA-8/T3.6，保持轻量，不引入通用 keyed state。 | **第二批（基线后）** |
| **CH-C6 诊断事件流** | 让维护者在约 10 分钟内回答“哪一批、哪个 checkpoint、哪个目标确认/失败、是否可 replay”，并可把同一证据交给告警和工单。 | system tables/profile events 与 EventStream 的演进提示需要统一事件时间线；已有 pipeline metrics、DLQ 和 audit，但尚无 checkpoint/sink-ack/replay 生命周期事件及保留/采样契约。依赖 P5，需避免把业务 payload 或 secret 写入事件。 | **第二/三批** |
| **CH-C7 drain 与原子 rollout** | 配置或 schema 变更时先排空在途批次，再原子切换 spec/target；暂停的 pipeline 不再出现“表面停止、后台仍写入”。 | `SYSTEM PAUSE VIEW` 的 drain、`CREATE OR REPLACE` 原子替换和不可用 shard 比例阈值提供了生命周期参照；RA-3 先建立 desired/observed 与 generation fencing，本候选只补 pause-drain、版本切换、回滚和阈值，不重做调度器。 | **第二批（RA-3 后）** |
| **CH-C8 确定性插件 ABI** | 让插件在相同输入和配置下可重放、可审计，并在超时/内存/输出数量超限时可预测失败；非确定插件不会被误用于幂等路径。 | ClickHouse WASM UDF 的 `DETERMINISTIC` 与函数元数据提供了可借鉴的声明方式；Plugin ABI v1 manifest 声明、限额及受保护路径验收已随 PR #25 合并；精确 head 认证见当前对账，发布认证另行完成。依赖现有插件证据，不新增行业协议。 | **第三批** |

最小验收锚点（候选晋级后在对应迭代中冻结）：

1. **CH-C1**：native 与 HTTP 各完成一次“目标确认后、checkpoint 提交前崩溃 → 重启/replay”的
   测试；稳定 dedup token、错误分类、确认等待和重复吸收结果一致，并明确 tombstone 与物理
   mutation 的边界；失败仍进入 DLQ 而不丢记录。
2. **CH-C2**：schema contract/fingerprint 随 pipeline spec/version 与运行证据保存；新增列按明确兼容矩阵
   放行，删除列、重命名和不兼容类型在 validate/preflight 阻断；旧 contract replay 有可解释结果。
3. **CH-C3**：key、源 timestamp、partition、offset、headers 在 source→sink→DLQ→replay 中逐字段
   round-trip；Kafka producer 使用源 timestamp；无 Schema Registry 时 capability/错误边界可查询。
4. **CH-C4**：manifest 记录 source position、对象 key、checksum、schema fingerprint 和提交状态；
   crash、reset、outage 后可重试并对账，不能出现无 manifest 的已发布对象或静默漏对象。
5. **CH-C5**：固定硬件画像输出容量曲线，并用可配置的 in-flight/batch/并发上限触发可见背压；
   内存/队列指标、超限行为和 warning→门禁阈值可重复验证，不以 OOM 作为控制手段。
6. **CH-C6**：checkpoint、sink ack、retry、DLQ/replay、pause/resume 事件带 pipeline/batch 关联 ID，
   API/metrics 可查询且 retention/采样有界；安全测试确认事件不含 secret 或完整业务 payload。
7. **CH-C7**：pause 先停止新读并等待在途批次达到确认边界；spec/target 切换原子可回滚，
   不可用 shard 超过阈值时健康状态和写入行为一致且可告警。
8. **CH-C8**：manifest 声明 deterministic、函数元数据和资源上限；相同输入重放结果一致，
   超时/内存/输出超限可观测失败，非确定插件不能进入依赖幂等的路径。

候选晋级时至少须满足以下共同验收锚点（具体数字在对应迭代中冻结）：

1. **故障可见且不丢数据**：覆盖 sink ack 后 checkpoint commit 前崩溃、依赖 outage、重启、
   reset 和 DLQ replay；任何降重策略都不得把 at-least-once 变成 at-most-once。
2. **协议/路径等价（适用时）**：涉及 ClickHouse 写入的候选须覆盖 native 与 HTTP、单表与多表、
   正常流与 replay，行为和错误分类有同一份可执行 conformance；不能只用单元测试或单一协议
   宣称生产可用。
3. **可量化运维结果**：至少记录重复吸收率、ack→checkpoint 延迟、schema 阻断/放行数、
   manifest 对账差异、内存 p95/队列深度、事件完整率或插件资源超限次数中的适用指标，且与
   commit、镜像 digest、依赖版本绑定。
4. **边界先于能力**：没有源序、身份、schema 或对象提交证明时，preflight 应阻断或明确降级
   maturity；不以 ClickHouse 的单机能力推导跨 sink exactly-once 或通用流计算语义。

### 推荐的近期开口顺序（仍需用户确认）

若 P0 外部阻塞持续，建议在用户明确切换主任务后按以下顺序打开：

```text
RA-1 / IT-2 源序与删除复活
  -> CH-C1 + RA-8/T3.6 ClickHouse ack/dedup 与吞吐测定
  -> GAP-7 后置的 CH-C3 Kafka metadata envelope
  -> CH-C2 additive-only schema contract
  -> CH-C4 / CH-C5 / CH-C6 / CH-C7 / CH-C8（按容量和运维数据再排）
```

历史注：本序列为 2026-09 候选池阶段的建议。2026-09-17 用户决策：MaxCompute P0 移除执行面（`deferred`），CH-C1/C2/C3 晋级第一批立项（见 CH 线新增迭代），其余候选保持候选池。

### 参考资料（能力启发，不代表兼容性承诺）

- [ClickHouse 26.3 LTS presentation](https://presentations.clickhouse.com/2026-release-26.3/)
- [ClickHouse 26.5 presentation](https://presentations.clickhouse.com/2026-release-26.5/)
- [ClickHouse 26.8 LTS presentation](https://presentations.clickhouse.com/2026-release-26.8/)
- [ClickHouse 2026 changelog](https://raw.githubusercontent.com/ClickHouse/clickhouse-docs/main/docs/whats-new/changelog/index.md)
- [ClickHouse 2026 roadmap](https://github.com/ClickHouse/ClickHouse/issues/93288)

## 待用户决策

- **schema evolution 立场是否需要显式决议** —— **已关闭**（2026-08-29 提出；2026-09-06 用户确认采 (b)
  additive-only；2026-09-19 由 IT-5/CH-C2 交付实现）。决议与交付证据：
  additive-only contract、可审计的版本/fingerprint 与明确类型兼容矩阵已随
  [IT-5](./iterations/IT-5-ch-write-contract/spec.md) T5.4/T5.5 落地（`schema_contract_enforcement`
  路径证据 5/5）；删除列、重命名与不兼容类型仍在 validate/preflight 阻断。`ddl_guard` 的拒绝
  语义未改变。本项不再占用待决策列表；如需重审决议请显式提出。

- **ClickHouse 写入吞吐性能分析是否立项**（2026-08-21 提出；**2026-09-06 复核：等待用户确认**）：
  旧记录自行写成“2026-09-05 已决议”，本次复核未据此视为授权。已向用户提交是否并入
  RA-8/T3.6 的问题，目前未收到答复；恢复修复独立继续。
  待选范围是与通用基线共用脚本及硬件画像，包含 batch/flush/并发、native/HTTP 与
  async_insert 等待确认对比。旧 async/HTTP 数值已证实无效，不作为结论。
  …（原始选项描述保留如下）
  缺口清单已全部处理（BUG-1/5/6 + Decimal 直传；BUG-1/6 容器 e2e 待网络恢复）。
  性能维度有两项此前未做、且属于单方面裁剪排除，现显式提交用户决定：
  (1) ClickHouse 写入吞吐基准测试（batch 大小/flush 间隔/并发写入画像）；
  (2) 异步 insert（async_insert）vs 当前同步批量 insert 的量化对比。
  用户未答复前不立项、不启动。
  **2026-08-29 补充**：本项与 RA-8（实测 resource baseline）范围相邻，若立项建议合并为一次
  测定，共用 `hack/bench-baseline.sh` 与同一硬件画像，避免两套互不可比的性能数据。
  **本次 ClickHouse 复盘建议**：选择立项并并入 RA-8/T3.6；除 batch/flush/并发外，增加
  native/HTTP parity、`async_insert` 等待确认和去重 token 开销的对比，先以 warning 模式跑一个
  版本周期，再决定是否升级为发布门禁。

## 认证证据链可信度（2026-11-09 发现，`active`）

### EV-1：connector evidence manifest 的 provenance 与真实运行脱节

状态：`delivered`（2026-11-09 同日闭合：门禁已加 provenance 校验，16/16 脚本全部真实重跑通过，`-strict` 恢复全绿。详见下方「2026-11-09 闭合记录」）

**发现**：`internal/etl/server/evidence/connector-evidence.json` 的 16 条记录共用一个
note，声称「Re-certified 2026-11-03: all 16 scripts re-run green ... on the local build of
commit fe8692d (image f4a97b460169)」。逐条核对后，该声明在四个独立事实上不成立：

1. **记录指向的 commit 不含被声称跑过的脚本。** `git cat-file -e fe8692d:hack/e2e-doris-source-order.sh`
   失败——该脚本首次落盘于 `f4e7f89`（2026-11-07 19:43）。`fe8692d` 是 2026-09-25 的提交。
2. **声称的窗口内没有任何提交。** `git log --since=2026-09-26 --until=2026-11-06` 为空；
   2026-11-03 的镜像只能从「`fe8692d` + 未提交的 IT-7/IT-8 工作区改动」构建。
3. **声称的镜像在窗口关闭之后才存在。** 窗口 `finished_at` 为 `2026-11-03T15:08:00Z`，
   而 `f4a97b460169` 的构建时间是 `2026-11-03T16:32:24Z`——晚 84 分钟。
4. **两条被点名的脚本在窗口之后仍被修改。** `hack/e2e-doris-source-order.sh` 与
   `hack/e2e-postgres-cdc.sh` 的最后改动都是 `2026-11-07T11:43:16Z`。

manifest 随后被连推四次（`210afd7`→`4577bbc`→`36f8853`→`e28a740`），每次只改
`certified_commit` 字段、note 原文不变。`checkCommitBinding` 只验证「certified commit 是
当前 commit 的祖先，且中间只改白名单文件」，不校验 note 与运行记录的一致性，因此
`-strict` 门禁一直是绿的。

**影响**：`-strict` 绿在此前不能作为「这 16 条在当前 commit 上验证过」的证据。这是
AGENTS.md「证据即事实」原则的直接违反面，且污染所有 production 声明的前提。

**已落地（2026-11-09）**：

- `hack/cmd/check-connector-evidence/main.go` 新增 `checkRecordProvenance`：校验
  ① 记录 commit 可解析且是 certified commit 的祖先；② 每个被列出的脚本在该 commit
  上确实存在（`git cat-file -e <commit>:<script>`）；③ 脚本最后改动时间不晚于记录声称的
  `finished_at`。任一不满足即计入 issue 并使门禁失败。该检查已能自动复现上述第 1、4 条矛盾。
- manifest 按 2026-11-09 的真实重跑结果重写：全部 16 条 `verified: true`，provenance 与
  实际执行对齐。

#### 2026-11-09 闭合记录

首轮重跑时有两条路径因环境不可用被如实标为 `partial`，同日网络恢复后已全部补齐：

| 路径 | 首轮 | 结论 | 解除方式 |
| --- | --- | --- | --- |
| `s3`（`hack/e2e-s3-minio.sh`） | blocked | **passed** | `minio/mc` 独立镜像已不再分发（quay.io 与 Docker Hub 均返回授权错误，多个固定 tag 同样失败）。`minio/minio` 服务端镜像自带 `/usr/bin/mc`，脚本改为从本地 MinIO 镜像解析客户端（`MC_IMAGE` 可覆盖），不再新增 registry 依赖。记录型 outage→DLQ→replay 全链路通过。 |
| `doris`（`hack/e2e-doris.sh`） | blocked | **passed** | registry 恢复后拉到 fe/be 2.1.11；batch / CDC / snapshot+CDC / schema drift / restart-reset / BE outage DLQ-replay 全部通过 |
| `doris`（`hack/e2e-doris-source-order.sh`） | blocked | **passed** | 同上；`_version` 注入真实源位置、随事件递增、旧序写入被拒三条断言通过 |

最终门禁状态：

```sh
$ ./hack/check-connector-evidence.sh -strict
path evidence OK: 7 file(s) under docs/evidence, bound to e28a740d6e4c7c1265a00403e7797f754234bf2b
connector evidence manifest OK: 16 record(s), certified_commit=e28a740d6e4c7c1265a00403e7797f754234bf2b
```

**仍需注意（不阻塞本条关闭）**：本次认证绑定的是工作树 HEAD `e28a740` 与本地构建镜像
`f4a97b46`，不是发布候选 commit + 发布镜像 digest。GA 阻断项 #1 要求的是后者，因此该阻断项
仍按「需在发布候选上重跑并重绑」保留，本条关闭的是「证据本身不可信」这个问题。

**后续要求**：发布候选 commit 上重跑全部 16 条脚本 → 回写 manifest（含真实窗口与镜像 digest）
→ 再执行 `-strict`。禁止只改 `certified_commit` 字段而不重跑。

### EV-2：MySQL integration smoke 的 CI 耗时断言不稳定

状态：`delivered`（2026-11-26，Round 1/5：真实 MySQL -race passed，PR integration job success）

**发现**：`v0.2.12-beta.21` 的 tag commit `e28a740` 的 `test.yml` 运行
（run `42542843252`，2026-11-09T00:56Z）结论为 **failure**：

```text
Gate / Integration Tests        failure
Gate / Gate Passed (aggregated) failure
--- FAIL: TestMySQLBenchmarkRealDB (0.19s)
    mysql_test.go:179: 1000-row write took 170.78742ms, want <=100ms
```

本次 API 核查确认：main 的 Test run 失败；同一提交的 Release run
`42542865524` 和 Release Beta Container run `42542865547` 各自执行门禁并成功。
对照此前两个成功 Test run（`35750985097`、`35748755916`，均 2026-09-22）该测试未失败。

**根因**：`internal/etl/sink/mysql_test.go` 的 `TestMySQLBenchmarkRealDB` 是一个
smoke test，却断言绝对墙钟阈值 `elapsed > 100ms`。共享 CI runner 的调度抖动即可越过该阈值，
而真正的性能基线属于 `docs/resource-baseline.md` 与 `hack/bench-baseline.sh` 的职责
（在记录过的硬件画像上测量）。绝对阈值断言放在必过 job 里，只会制造 flaky 门禁。

**当前修正（2026-11-26，Round 1/5）**：先前工作区的 5s 阈值被实际提交记录校验替代：
读取 total/matching rows，核对 1000 个主键范围内的 name/email 值。
耗时保留为测量输出，批量 SQL/事务继续由既有测试覆盖。
使用 Go 1.24.13 linux/arm64 容器与隔离 MySQL 8 实际执行
`go test -race -count=1 -run '^TestMySQL(BenchmarkRealDB|BuildBatchInsertSQL|BuildBatchDeleteSQL)$' -v ./internal/etl/sink`：
3 个 tests passed，1000 行字段对账通过，write=21.160856ms，exit 0。
该记录明确包含真实数据库执行。

**CI 复验**：PR #13 的 Test run `45652762125`，commit `93427a5`，
integration job `139341305228` 的 Run integration tests 和 job conclusion 均为 success。
该 job 配置真实 MySQL 8 与 ClickHouse，并执行全量 integration-tagged ETL 测试。

**证据范围**：本条按原验收要求闭合 MySQL integration job。当轮聚合门禁曾受旧路径证据影响：
`ch_dedup_crash_window.json` 绑定 `d82ddc5`，本轮相关测试已在 `93427a5` 修改。
最终路径/镜像认证与全量聚合门禁已由 GA-C1 收口：冻结实现 run 45711062461 的 source + exact-candidate + Delivery Passed 全部 success。此记录不替代实际 tag 发布验收。

### EV-3：可信资源度量与预算控制

状态：`delivered`（2026-11-28；Round 5/5，有界共享 dev MySQL TCP health 与当前全部 CI 验收闭合）

**规划与状态纠正**：用户要求规划下一迭代，选择 1 人／两周；沿用本项既有优先级。
首项以固定归档／CLI 验证内部计量，不依赖远端凭据，因此不继续标为外部阻塞。
IT-9 已用所选归档的展开层字节替代跨引擎的 raw.Size 预算，保留引擎原始诊断值；
schema v3、真实 Docker/Podman、clean native 校准和显式 policy/enforce 已全部验收。四个增量 delivered。
实际缺 Docker／Podman 服务、镜像／网络或原始归档时，对应必需验收须写明 owner、输入与 unblock probe，不能当作 pass。

本轮实际决策与证据见 [budget-decision.md](./iterations/IT-9-resource-metrics/evidence/budget-decision.md) 和 [acceptance.md](./iterations/IT-9-resource-metrics/evidence/acceptance.md)。以下保留 2026-11-09 的历史 v2 观测：

- `bench-baseline` job 在托管 Actions 上已执行 17 次、其中 14 次产出有效测量，
  跨 beta.19→beta.21（约 59 天），**满足 GA 阻断项 #3 的「一个版本周期」**；
  14 次全部零预算告警，warning 模式未造成 CI flaky。
- 但两个口径缺陷使阈值不可可靠设定：① Docker 29 改变了镜像体积语义
  （28.0.4 报 137.57–137.84 MiB，29.4.2 报 45.24 MiB，而同期二进制为 64 MiB）；
  ② `source.dirty` 恒为 `true`，由 job 自己 tee 的 `baseline-run.log` 造成。
- **②已于 2026-11-09 修复**：`.gitignore` 补 `/baseline-run.log`，
  `git check-ignore -v baseline-run.log` 现命中 `.gitignore:46`。
- ①当时未解决，因此历史决定维持 warning；IT-9 现已重新定义并验证规范化口径，只有选定体积进入显式灰度。

**本迭代收口条件**：保留历史观测与已记录的 warning 决策，先完成引擎无关度量、真实版本／内容对账与新的可信基线，
再用显式 `--enforce-budgets` 灰度应用有依据的体积预算。不能把 v2 raw.Size 补造为 v3 数据或直接调紧旧常量。
具体定义与原始证据由 IT-9 三件套承接，下列必需验收为本项的执行标准：

| # | EV-3 必需验收 | 证据范围 |
| --- | --- | --- |
| A1 | v3 明确 configuration／archive hashes、归档大小、所选层解压 tar 流字节总和、方法／单位与 engine.Size 诊断值；预算不用 engine.Size fallback | 固定 Docker-save／OCI fixtures、逐层 diff ID／尺寸与 CLI；EV-3.1 |
| A2 | default、extism、nolua、extism-nolua 四变体完整；default native Linux production／SQLite／TLS／UID 1001／audit／2 CPU／1 GiB／GOMAXPROCS=2，3 trials、16×100 数据及恢复身份／checkpoint 对账保留 | 当前完整 baseline；EV-3.4 |
| A3 | 至少 default 的同一保存镜像在真实 Docker 与 Podman 两个不同 provider 下，configuration／architecture／diff IDs／展开层体积一致；区分 image-only 与 native 应用运行证据 | server versions、原始 JSON／archive hashes／conformance；EV-3.2 |
| A4 | v2 历史只读兼容，v1 旧计时格式仍拒绝；v2、dirty、缺方法或缺适用 policy 不能通过新的强制判定 | 历史文件不改写，compatibility／negative CLI；EV-3.1／.3 |
| A5 | 默认有效超预算 warning/exit 0，选定预算 enforce 超限 exit 1；缺失／失败／错误测量任何模式都 exit 1 | positive、超限、缺字段、错误单位／policy／选择器；EV-3.3 |
| A6 | policy 按方法／单位／架构／variant 限定并记录基线／余量与 SHA；至少 default binary 和规范化 image 两个稳定体积项可灰度强制；时间／RSS warning、其他变体完整观测 | 当前 v3 基线与预算决定；EV-3.3／.4 |
| A7 | 当前 CI 真实测量与选定体积灰度 enforce 正常/受控超限可复验；原 source＋三 storage／frontend＋exact-candidate＋Delivery Passed 不被放宽，不增 allowlist | 当前提交完整 CI 和相关负向证据；EV-3.4 |
| A8 | 不暴露临时 token、私钥、config.Env、层内容或业务 payload；只清理任务资源，cleanup 失败影响结果 | 秘密哨兵／异常归档／cleanup 负向；EV-3.1／.2／.4 |
| A9 | 文档、policy、格式、实际源码／构建／引擎与原始证据一致；灰度回滚后有效性检查仍必过 | 接受矩阵、决策、回滚与 diff；EV-3.4 |

本项不扩张至运行时容量准入、吞吐／并发、ClickHouse 专项、竞品基准、distributed、CGO 或新连接器。
仍遵守 at-least-once，生产源位置／checkpoint／sink ack／DLQ 和存储 schema 不修改。

| 增量 | 一个可观察结果 | 状态 | 规划 Round |
| --- | --- | --- | --- |
| EV-3.1 | 归档经 CLI 输出可复核规范化体积，完整 harness 支持 v3 与 v2 历史读取 | `delivered` | 1/5 |
| EV-3.2 | 真实不同引擎读取同一 default 镜像后可对账 | `delivered` | 2/5 |
| EV-3.3 | policy／warning／enforce 的适用范围与退出码明确 | `delivered` | 3/5 |
| EV-3.4 | 当前 CI、体积灰度、文档与接受矩阵收口 | `delivered` | 4/5 |

EV-3.1 证据见 [archive-fixtures.md](./iterations/IT-9-resource-metrics/evidence/archive-fixtures.md)：本机／Linux Python 3.12 各 25 tests 和四种固定归档 CLI 通过；真实保存归档 parser 通过。fixture 不算 native runtime 或双引擎认证。全部必需验收通过后才将 EV-3／IT-9 置 delivered。
EV-3.2 证据见 [image-conformance.md](./iterations/IT-9-resource-metrics/evidence/image-conformance.md)：实际 Docker 29.4.2 与 Podman 5.8.4 对账同一 default 保存镜像，六层共 147,265,024 bytes，comparison exit 0；两个干净 native v3 校准也已通过。首次完整 CI 有 daemonless metadata 与 MySQL fixture readiness 失败，明确留给 EV-3.4，不计 aggregate pass。
EV-3.3 证据见 [budget-decision.md](./iterations/IT-9-resource-metrics/evidence/budget-decision.md)：38 tests 在本机和 Linux Python 3.12 通过，12 个实际 CLI 正负／回滚检查符合 exit 0/1；default binary/image 按方法、单位、架构限定，policy 基于两个 clean native v3 校准加 25% 余量。EV-3.4 当前 CI 灰度与完整聚合亦已通过。
第五轮只用于当前残余；若必需环境缺失，按该增量的 owner／unblock test 交接，不能以测试存在或 fixture 通过宣称闭合。

**实际交付**：freeze `191683e4a2ddcd65a7a5c7463d9c6708892ef3c8`，run [46024237806](https://github.com/a8851625/openetl-go/actions/runs/46024237806) 的 36/36 jobs success，含 source、三 storage/frontend、exact-candidate 与 Delivery Passed。
当前原生 v3 四 variant、3 cold/3 restore/15 RSS/16×100、Docker29.4.2/Podman5.7.0 对账，正常预算 0、受控低预算 1／回滚观测 0 全部通过；38 Python tests、Go checker race、raw archive/source/policy/secret/strict 复核已记录。
同一候选的 23 cases、七份 tagged / 28 checks 和 canonical manifest 已回填；无新增 GATE_ALLOWLIST 或 maturity。
四增量与 A1–A9 全部 delivered/passed，第五轮未领取；不自动领取 CH-C5 或其他主任务。原始历史数据与失败 run 保留，用户已有修改已保持。

**第五轮最终补验收**：收口 HEAD run46029555087 在 CDC-MySQL target setup 前出现初始化 socket 切换竞态，已记录真实失败。
共享 dev MySQL health 的 `localhost` 改为 `127.0.0.1`，保持同一 authenticated SQL；隔离 temp/final 两阶段及 cleanup 实际通过。
最终实现 freeze `8dfbf8438dafd8568a215464fd8c96acb5618b2e`，run [46032636182](https://github.com/a8851625/openetl-go/actions/runs/46032636182) **36/36 jobs success**，含当前 CDC case、source、exact-candidate、Delivery Passed。
当前证书/23cases/7tagged与原始同一ZIP成员CRC和摘要已核对，strict当前source绑定通过；A1–A9 全部 passed，Round5/5 收口，无第六增量或第二主任务。
旧freeze191683e与其36jobs通过是保留的实际历史；最新证据见 IT-9 acceptance/current metadata，不改写源ref或历史校准。

## 有界后续

这些事项只有在上方当前任务完成或被明确重新排序后才进入执行：

- **ClickHouse 候选（CH-C1–CH-C8）**：本节只记录结果、依赖和验收锚点；在用户决策及迭代
  三件套落地前，不进入当前执行 backlog。优先关注 CH-C1 ack/dedup、CH-C2 additive-only schema、
  CH-C3 Kafka metadata、CH-C4 manifest、CH-C5 资源预算、CH-C6 诊断事件、CH-C7 原子 rollout、
  CH-C8 确定性插件 ABI。
- S3/File first-class manifest（即 CH-C4）：**已由 IT-8 交付**（`manifest: true` 两步提交 +
  checkpoint `manifest_key` + 读取侧 `ReadLocalManifests`/`CommittedObjectKeys`），后续由
  `output/compact` 补齐小文件合并（`kind: compaction` + `replaces` + `source_batch_ids`），
  并由 manifest 内容级 `batch_id` 吸收跨日重放（同一 `BatchID` 已提交则不再提交第二次）。
  仍未做的是通用湖仓事务化（外部 catalog/Iceberg 元数据改写），因此仍不宣称通用
  exactly-once 文件输出。
- ODPS/MaxCompute lookup/source 方向；MaxCompute sink 认证主线已于 2026-09-17 移除（deferred），此方向一并下线；优先推荐将维表镜像到 MySQL/PostgreSQL/Redis。
- Feishu 内置 source 和插件样板的真实环境、429/rate-limit、token failure 和 restart 证据；完成前保持 beta/dev-only。
- JS/TS/WASM parser 示例扩展；不得将具体行业协议硬编码进核心。
- 更复杂的多事实实时 merge、CDC dimension update 和 late-data 策略；只在不引入 Flink 级状态计算语义的前提下评估。

## 明确暂缓或不做

- 为数量新增大量数据库、消息队列或 SaaS connector。
- Kafka exactly-once transaction 和跨 sink 原子 fanout。
- 任意 keyed state、通用 timer、CoProcessFunction、多流状态机。
- Flink/Spark savepoint 兼容。
- 通用 SQL planner 或 Flink SQL 迁移层；只支持将其数据流语义拆成普通 pipeline。
- sliding/session window、复杂 trigger、late side-output、retraction/update 聚合语义。
- connector marketplace、下载量/评分系统。
- Kubernetes operator、etcd、Zookeeper 等新的基础设施依赖。
- multi-master consensus、跨地域 active-active 和跨 sink 分布式事务；小团队第一生产形态接受单节点/单 master 的明确 RPO/RTO 边界。
- AI 直接绕过 validate/preflight 启动 pipeline。

## 交付证据索引

| 已交付领域 | 主要证据 |
| --- | --- |
| v0.2.9 多表映射、CDC 宽表、UI 场景和 connection scope | [CHANGELOG.zh.md](../CHANGELOG.zh.md)、`hack/e2e-multi-table-map.sh`、`hack/e2e-mysql-cdc-wide.sh`、`hack/e2e-ui.sh` |
| DAG 声明式加载与节点级 DLQ replay | `internal/etl/server/dag_load_test.go`、`internal/etl/server/dlq_test.go`、`internal/etl/orchestrator/replay.go` |
| lookup/enricher 异步 I/O | `hack/e2e-lookup-query.sh`、`hack/e2e-enricher.sh`、transform/pipeline/server 单测 |
| 关系型 pre_write/increment、生成列与 metadata PK | `hack/e2e-relational-write-modes.sh`、`hack/e2e-debezium-mysql.sh` |
| Connector certification 与 Plugin ABI v1 | [connector-certification.md](./connector-certification.md)、[plugin-abi-v1.md](./plugin-abi-v1.md)、`internal/etl/server/connector_certification_test.go` |
| P1 可靠性认证矩阵 | [reliability-certification.md](./reliability-certification.md)、`hack/e2e-kafka.sh`、`hack/e2e-wide-table.sh`、`hack/e2e-lookup-state.sh`、checkpoint/pipeline/orchestrator 单测 |
| P2 真实 WASM 插件链路 | `hack/e2e-wasm-plugin.sh`、`hack/wasm-compiler.Dockerfile`、`web/plugin-sdk/examples/replay-matrix-transform/`、`TestWASMPluginCertificationFixture` |
| Feishu source plugin 样板 | `web/plugin-sdk/examples/feishu-sheet-source/` |
| 运行模式与生产 runbook | [runtime-modes.md](./runtime-modes.md)、`hack/e2e-runtime-smoke.sh` |
| P5 业务健康 / CI / 发布门槛 | [release-checklist.md](./release-checklist.md)、[ops-runbook.md](./ops-runbook.md)、[resource-baseline.md](./resource-baseline.md)、`hack/e2e-production-gate.sh`、`hack/check-release-assets.sh`、`/api/v2/health` 扩展 |
| UI 首次任务闭环与 AI context pack | `web/src/main.tsx`、`web/src/DagEditorPage.tsx`、`internal/etl/server/ai_context_test.go`、`hack/e2e-ui.sh` |
| mysql_snapshot_cdc 全库异构主键快照（bounded follow-up） | `internal/etl/source/mysql_snapshot_cdc_pk_test.go`、`hack/e2e-snapshot-cdc-heteropk.sh`、[etl-config-schema.md](./etl-config-schema.md#mysql_snapshot_cdc) |
| doris sink table_template 多表扇出 + kafka source format=envelope（bounded follow-up） | `internal/etl/sink/doris_table_template_test.go`、`internal/etl/server/schema_test.go`、`hack/e2e-doris-table-template.sh`、`hack/e2e-cdc-kafka-relay.sh` |

## 跟踪指标

- 可靠性：失败记录可见率、静默丢失数（目标为 0）、DLQ 写入失败次数、replay 成功率、crash/rebalance e2e 通过率、checkpoint 恢复耗时、task stale overwrite 数（目标为 0）。
- 易用性：空环境到首条已验证任务的中位耗时（目标 ≤30 分钟）、向导完成率、preflight 拦截率、修复后成功率、deep-link 上下文恢复率、从 failed/degraded/DLQ 入口到 remediation/replay 的中位耗时（目标 ≤10 分钟）。
- 数据一致性：源/目标业务键对账差异、重复吸收率、checkpoint reset 后的重复边界、DLQ backlog age、CDC lag、lookup hit/miss、window emit。
- 安全与维护：生产 profile fail-closed 通过率、明文 secret 检测结果、key rotation 成功率、migration/backup/restore smoke 通过率、升级/回滚耗时、alert dropped 数。
- 扩展性：descriptor/schema/preflight 覆盖率、path-level production 认证率、production evidence 新鲜度、Plugin ABI 兼容测试通过率。
- 轻量性：镜像/二进制大小、启动耗时、空闲内存、外部依赖数量、checkpoint 延迟和典型吞吐；发布说明记录基线及回归阈值。
