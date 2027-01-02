# v0.2.12 正式发布收口

## 最终结果：未发布，正式收口转 v0.2.13

Round: 2/5，#11 / GA-R2。PR #37 的 Test53316450458 和合并后 main
`70bba74201cbb6ebf823dc73592076e7df292f12` 的 Test53321173541 均经当前
attempt 全量 jobs API 核对为 47/47 completed+success，包括三个汇总。
已创建的 annotated tag `v0.2.12`（tag object
`cbbb26de5efbe04bf90a68feabc7420c287c1bde`）永久保留，不移动、不覆盖。

独立 tag Test53328548852 attempt1 的候选构建真实失败：`npm run build`
生成的前端产物不同于提交的 `resource/public`，GoReleaser 的原始 dirty
检查拒绝；候选用例未执行，不能将 main/PR 绿色证据继承给 tag。原
`candidate-built-53328548852-1` artifact18476974693 和 build.log 保留。
正式 Release/GHCR 未发布；失败后的 tag Test 和 Release53328548956
取消以停止无效等待。下面的 active/待执行内容属于历史领取记录。

继续同一 #11 的有界前置：重建并提交当前 UI 产物、增加前端产物一致性检查，
使用新版本 `v0.2.13` 重新认证和发布，不放宽原门禁。见
[下一正式版收口](./stable-0.2.13-certification.md)。

用户于 2027-01-02 明确要求完成剩余收口并发布正式版。本次继续当前 active 的 #11 发布项，将目标由未发布的 beta.28 改为 `v0.2.12`；这是用户指定的发布目标调整，不改变其他主项优先级或 connector maturity。历史失败和 beta.28 未发布记录保留。

```text
Round: 1/5
Roadmap item: #11 / GA-R1
Profile/path: standalone; existing certified connector paths; SQLite/MySQL/PostgreSQL metadata
Objective: freeze a usable v0.2.12 build/certify/promote/readback path with conservative support and upgrade boundaries
Scope: existing release/candidate Python helpers and tests, Actions callers, version metadata, release notes/checklist/assessment; bounded previous-stable upgrade evidence if required
Non-goals: new connectors, distributed/remote drain certification, deployment, latest alias, runtime delivery or plugin ABI changes
Dependencies: clean ea79155 baseline; main Test52572425809 44/44 successful; GitHub/GHCR access available
Acceptance: 1. workflow validation; 2. stable/beta version and publication-state rejection tests; 3. unchanged mandatory source/candidate/strict/size gates; 4. explicit stable upgrade/rollback support; 5. frozen release docs
Evidence: local regressions/actionlint and subsequent exact-head/main/tag Test; final independent asset/GHCR readback
Result: active
Residual/follow-up: GA-R2 exact-source certification and actual publication; no second primary roadmap item
```

基线：本地及 GitHub main `ea791553bd825c51574bba7b9f585a8dcaeb69eb`，工作区干净。最新已发布为 beta.27。当前 main 全部 44 Test jobs 成功，包括七条 tagged paths、16 connector records、三 SQL backend 维护演练与三个汇总。该证据不能认证下一 SHA 或正式版字节。

GA-R1 从版本配置/API of release helpers 到保存候选、晋升和独立读回形成一个垂直切片；失败、skip、过期、版本/source/产物不一致均拒绝。允许工作流/版本/文档和必要的上一正式版升级夹具，禁止更改 runtime checkpoint、DLQ、sink ACK 或成熟度实现。升级在隔离 metadata 中演练，原密钥和旧物理/逻辑备份保留；回滚配旧二进制和旧备份，不能删除或重建业务表。

GA-R2 在最终 main/tag 的完整 Test 成功后只晋升该 tag 保存的产物。验收包含全部原 mandatory cases、三 SQL backend 升级/恢复/回滚、十个平台/variant 归档、17 发布资产和两个 GHCR 版本别名；发布后从独立目录下载/API 读取并比对 digest/config/layers/executable。若任何 mandatory 失败，继续有界修复并重新认证，不移动既有 tag、不改 allowlist、不使用旧绿色 run。

正式声明仅覆盖 standalone 与已认证路径；distributed/remote drain 保持 beta/未认证，MaxCompute writer-disabled/deferred，UI-E 外部研究继续 blocked_external。默认 at-least-once，业务键/源版本/upsert 吸收 ACK/checkpoint 间的重放；单点、非原子 fanout、保留源历史和备份/原密钥边界保持。

## GA-R1 本地验收

| 验收 | 证据 | 结果 | 残留 |
| --- | --- | --- | --- |
| 工作流可解析且正式 tag 独占独立路径 | actionlint1.7.12（六个相关 workflow）、shell syntax | passed | GitHub 最终 source/main/tag 尚待执行 |
| 正式/beta 状态、source/产物篡改拒绝与同字节晋升 | test_beta28_release.py 30 tests | passed | mock transport 不是实际发布认证 |
| 原候选门禁与正式版本十平台构建 | test_release_candidate.py 25；test_candidate_prepublication.py 7（真实小型 Go 十平台编译） | passed | 完整 app/tag candidate 交 GA-R2 |
| 新维护夹具编译和 lifecycle 回归 | internal/cmd targeted test/race、go vet | passed | MySQL/PostgreSQL 真实运行交完整 CI |
| 官方上一正式版 SQLite 维护演练 | 本地已校验官方 Darwin/arm64 v0.2.9，development binary；TestPreviousStableUpgradeCLI | passed | 本地开发二进制不是正式候选；最终 Linux/amd64 三 backend 仍必须认证 |
| diff/版本/声明一致 | git diff --check；consts、frontend package/lock、README、release notes | passed | primary item 保持 active |

本地旧 schema 夹具首轮漏填正常 DLQ writer 会生成的 record_hash，升级正确回填引发原始 SQL 比较失败；随后独立恢复发现旧 record JSON/空 label map 与 typed Storage 的编码不同。保留失败记录；夹具改为旧版实际 Record 编码并显式比较空 label-map 的语义、非空 selector 和原业务值。未修改 migration、backup 或 runtime。最终 SQLite 升级/reopen、独立恢复、旧物理备份/旧 API reopen 通过，11 表 inventory 和 PRE-upgrade dump 哈希留在本地日志。

GA-R1 工程切片 delivered；#11 整体仍 active。进入 Round: 2/5 / GA-R2：精确 PR head、合并后 main、独立正式 tag 的完整 Test，31 cases/7 paths/16 records/三 backend/full source gates 与保存产物晋升，最后独立发布读回及证据对账。缺失/失败/skip 不通过；不移动正式 tag 或更新 image latest。

GA-R2 的实际 lifecycle race 演练发现 Settings SQL updated_at 是显式 restore 的 SetSetting 时间，原 backup/API 仅保留 key/value。新增夹具明确要求该列处于实际 restore 时间窗内，其余旧字段继续比较；upgrade/物理 rollback 仍保留原时间戳，不将 checkpoint/DLQ 或历史业务字段排除。原失败日志保留，未改变 runtime、backup format、门禁或旧 mandatory cases。

最终夹具审查另将 MySQL/PostgreSQL 的旧版初始化移至专属空库 openetl_previous_stable，避免前置 conformance 已迁移的 openetl_backup 被误用；物理 dump 也只从该旧版专属库取得。实际旧版已有 _schema_version，首次基于表名的断言失败保留；最终在旧 runtime 启动前检查库完全为空，初始化后检查 pipelines 不含新版 generation/desired_state 字段。SQLite 同样执行该前置，DSN 通过显式 CLI 传给旧/新二进制。原 conformance、三 beta27 cases 和全部原 source/candidate 门禁保持。

## GA-R2.1：旧 MySQL task 的可选错误字段读兼容

当前精确 head f8578ac 的 Test53313919593 中 stable09-mysql 真实失败：官方旧库升级后新增 task_assignments.last_error 为 SQL NULL，backup page 将其 Scan 到 string 导致 export 失败；原 command.log/result.json 保留。SQLite/PostgreSQL 新维护场景及其余原场景通过，不能把它们移给新 source。

继续 #11 的 bounded prerequisite，允许 sqlstore 普通任务读取和 backup page 读取、一个实际 SQL NULL 回归及 release docs；不改 migration/format、任务所有权、checkpoint/DLQ、错误传播或 maturity。可选 LastError 的模型是 string/omitempty，SQL NULL 表示无已记录错误；读取映射为空字符串，原 SQL 列不被改写，非空历史错误必须保留。验收：NULL/非空任务 Get/List/dispatch/backup 的真实 DB 回归，fencing/race，原 MySQL maintenance red→green，以及最终 source/main/tag 全量认证。

真实 SQL NULL 回归在修复前 Get、pipeline list、dispatch list、backup page 四项均失败；非空历史错误四项通过。采用 sql.NullString 读取后，全部四项 NULL/非空检查及原列不被改写检查、Claim/CAS/requeue race、SQLite backup conformance 和 vet 通过。新维护夹具另显式写入旧 PluginEntry 正常 writer 的空 manifest_json，避免用其 MySQL 可空默认值伪造旧 writer 数据；新增 task last_error 的真实 NULL 仍保留。MySQL 真实红→绿和新精确 source 完整认证仍待执行。
