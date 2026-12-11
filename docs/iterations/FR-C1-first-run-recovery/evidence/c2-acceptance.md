# FR-C1 最终工程验收与 c2 Round 5/5 交接

FR-C1 **delivered（本地工程验收）**，F1–F6通过；用户继续后的窗口 **Round: 5/5 closed**。下述结果来自原工作流命令的本地执行，未运行GitHub PR/main/tag CI，未发布或merge。

## 最终源码与资产

- 最终隔离源码：`37b3254d5ea86ab83355836af0cb1cb7caf32023`；main仍为`7665e68fa84974fef72bae09b6b64cda6c9922e6`，主工作区未创建commit。
- 正式GoReleaser **1.26.2** / Go **1.24.13** snapshot，default/extism共 **10 archives、10 binaries**；[candidate](c2-fixed-candidate.json)、[build日志](c2-fixed-build.log)。构建覆盖五个平台组合，实际候选运行是Linux/arm64，不宣称每个平台均已运行。
- 候选image config ID：`sha256:d33bdfb3f8b7a545e7df245f29cf4c9be730675a2dcfcd03c01281e838f09908`；实际binary SHA256：`55409f0eb370965f0ecb996ff709d4c88ee041d72cb694b75e120ef03f8c9020`。
- 原候选`build/run/emit-evidence/collect/verify/bundle`结果见[matrix日志](c2-fixed-matrix.log)、[最终证书](c2-fixed-certification.json)和[bundle hash](c2-fixed-candidate-bundle.sha256)。离线源bundle、候选及原始失败/成功结果保留在ignored `.test/fr-c1-20261210/`。

## F1–F6 验收矩阵

| Criterion | Evidence（实际命令/文件/run） | Result | Residual / boundary |
| --- | --- | --- | --- |
| F1 同key/spec只保存一个ID/version；延迟、双击、并发、断网、刷新、重启恢复；冲突与不同key同名 | [R1](r1.md)：66项真实UI/数据、三backend/API并发与SQL原子回滚；最终[source race](c2-fixed-source-unit-test.log)、[MySQL](c2-fixed-source-storage-mysql.log)/[Postgres](c2-fixed-source-storage-postgres.log)复验 | passed | optional keyed API；维持旧无key客户端，不承诺跨请求exactly-once或multi-active认证 |
| F2 save失败无回执；start失败只重试原ID；响应未知/过期/读失败明确显示 | R1 SQL/API失败注入、restart/restore；[最终单表UI](c2-fixed-first-sync-result.json)119/119，包括真实认证失败后仅start修复 | passed | 过期/删除不隐式创建另一任务；未知状态保持原身份 |
| F3 当前generation的保存/运行/read/实际sink ACK/待核验；空源、未建目标、在途、已写入、DLQ分别显示 | [R2](r2.md)真实空0/0、8秒慢sink与DLQ；[R3](r3.md)63项；最终单表119/119、[多表UI](c2-fixed-multi-table-result.json)136/136及[source integration race](c2-fixed-source-integration-test.log) | passed | source读完和target存在不能证明内容match；重启丢失瞬时观察显示未知 |
| F4 最近有界安全摘要刷新/重启恢复；ID/generation/spec/connection/scope/method/time绑定与失效；差异/unsupported/read error保真 | R3三backend summary/migration40/backup6/race、真实refresh/restart及安全字段检查；最终三backend/source race与单/多表UI复验 | passed | 每任务最近一条；新鲜状态最长约一分钟，外部变更须手动复核；两端不是事务快照 |
| F5 真实连接/选表/前置修复/运行/核验保留草稿及ID；无JSON/YAML；advanced/secret回归 | [R4](r4.md)与最终单表119、多表136：100/50/20行、CRUD、错误地址/权限/旧schema、unknown/差异、部分DLQ回放、SIGKILL、reset与重放；空0行见R2/R3 | passed | standalone MySQL snapshot+CDC→ClickHouse HTTP 24.3；native由原tagged契约复验，不升级connector成熟度 |
| F6 定向/full race/frontend/三backend migration与完整backup/真实app/UI/相关crash/reset/DLQ/replay | [原源码10job aggregate](c2-fixed-source-aggregate.json)全部passed、exit0、空allowlist；frontend test/typecheck/lint/build；真实MySQL/ClickHouse integration race；生产runtime12/12；三backend secret artifacts与100037条各history/2003tasks备份恢复 | passed | 日志中的既有lint/chunk提示保留；范围与原gate一致，未以单测替代真实backend |
| F6 精确候选原25必需case、7tagged paths、16条strict evidence、readiness、verify/bundle | [certification](c2-fixed-certification.json)25/25且源码/image/binary一致；[strict日志](c2-fixed-strict-evidence.log)、[connector records](c2-fixed-connector-evidence.json)、[readiness](c2-fixed-readiness-result.json)；原失败attempt保留 | passed | p1-references前两次transport readiness失败，第三次原case成功；未删除case或改白名单 |
| F6 原资源度量/预算及真实Docker与Podman同archive conformance | [baseline](c2-fixed-baseline-result.json)：4variants、3次启动/RSS与3次offline restore、valid/0warnings；[budget](c2-fixed-budget-normal.json)、[enforce反例](c2-fixed-budget-low-enforce.json)、[observe反例](c2-fixed-budget-low-observe.json)、[双engine结果](c2-fixed-engine-conformance-result.json) | passed | Docker27.5.1/Podman5.8.4是真实独立engine；conformance为image-only。仅原policy列明的default/arm64体积指标阻断，其他variant如实列unbudgeted |
| F6 原test.yml Delivery闭合 | [Delivery](c2-fixed-delivery.json)/[实际日志](c2-fixed-delivery.log)：source与candidate均success，无豁免，exit0 | passed | 本地执行原聚合；没有GitHub CI run或发布声明 |
| 最终源码/资产/gate一致、每文件目的、差异与资源收口 | [provenance](c2-fixed-final-provenance.json)：runtime drift0、三public assets匹配、六protected文件未变；[最终检查](c2-final-checks.json)/[实际输出](c2-final-checks.log)、[全文件清单](c2-change-inventory.json)、[安全回收](c2-safe-cleanup.json) | passed | 保留用户改动；只回收owned服务/挂载/socket，离线证据保留，用户images/volumes未动 |

三backend完整备份/secret结果：[SQLite backup](c2-fixed-backup-volume-sqlite.json)、[MySQL backup](c2-fixed-backup-volume-mysql.json)、[Postgres backup](c2-fixed-backup-volume-postgres.json)；[SQLite secret](c2-fixed-secret-artifacts-sqlite.json)、[MySQL secret](c2-fixed-secret-artifacts-mysql.json)、[Postgres secret](c2-fixed-secret-artifacts-postgres.json)。各history全字段及独立SQL hash核对，无100000条截断；导出RSS与恢复测量均记录，不把恢复RSS冒充流式导出预算。

最终资源binary **64,422,072 bytes**（上限80,740,352）、uncompressed layers **142,063,104 bytes**（上限177,209,344）。原policy SHA256 `428718897d185407fb745dc9b58b85ec099373b5488acb8e853ba8cfae7ae7d0`未改；临时one-byte-low反例enforce exit1、observe exit0，数据仍valid。资源镜像config `127131500794afc28762c0b555bac0b33c0ef93499e4cdac4a3d0360119b4f8e`是原baseline构建的独立测量资产，与正式candidate分别记录。

## 兼容遗漏与历史证据更正

R3原“format5读取passed”仅覆盖`Restore`接收v5，遗漏`ReadJSON/ReadFile`入口；最终diff审查发现decoder不接受5。新增真实`TestLegacyV5ReceiptRestoreSQLite`先以unsupported format5失败（[red](c2-legacy-v5-red.log)），补齐decoder后验证文件读取、恢复的receipt/task ID、digest及时间（[green](c2-legacy-v5-green.log)，exit0）。随后在新源码`37b3254`重新执行完整candidate/source/资源/Delivery。

[旧窗口acceptance](acceptance.md)、c2-r1–r4、旧`f105597`证书和失败日志均保留为当时状态，不替代上述最终证书。旧binary不承诺读取新backup6；回滚需保留metadata备份及配置密钥。

## 回归面与交接

提交事务/生命周期、三backend persistence/backup/secret、ACK→checkpoint/DLQ、旧advanced spec/连接表单、同ID恢复、HTTP/native源序与重放吸收，均有对应定向/race/真实UI/原门禁证据。保持at-least-once；重试与重放仍需业务键/source_order或幂等sink吸收可能重复。

任务Docker/Podman服务、runner、browser RPC、watcher、SSH隧道及owned挂载已停止/卸载，owned loop已detach；仅保留离线磁盘/source bundle/candidate/logs。见[cleanup](c2-safe-cleanup.json)、[engine shutdown](c2-engine-shutdown.json)、[mount cleanup](c2-mount-cleanup.json)。

本开发请求无必需工程残留。GitHub PR/main/tag CI和发布未执行；UI-E仍`blocked_external`，由产品/研究owner安排3–5名目标用户及隔离环境，按原[research protocol](../../UI-E-task-flow-recovery/research-protocol.md)解除；不声明≤30分钟用户指标。CH-C7/C8未晋级，不自动领取新条目。

```text
Round: 5/5（用户继续后的窗口c2，closed）
Roadmap item: FR-C1
Profile/path: standalone MySQL snapshot+CDC→ClickHouse HTTP/native；SQLite/MySQL/PostgreSQL metadata
Objective: 同次提交可恢复，首次运行与最近核验结果可确认
Scope: FR-C1.1–1.4实现、必要v5兼容修正、原验收fixtures/docs/evidence、安全收口
Non-goals: 第六round、新roadmap item、成熟度升级、gate/白名单/预算弱化、发布/merge
Acceptance: F1–F6及源码/资产/清单/安全收口，见矩阵
Evidence: c2-fixed-*、c2-final-checks.log/json、c2-change-inventory.json、c2-safe-cleanup.json
Result: delivered（本地工程验收）
Residual/follow-up: UI-E外部研究独立blocked；GitHub CI/发布需后续明确授权，不自动切换优先级
```

Verdict: DELIVERABLE
