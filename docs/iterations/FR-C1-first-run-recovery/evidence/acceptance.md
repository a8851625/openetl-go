# FR-C1 工程验收与 Round 5/5 交接

当前结果：**PARTIAL**；主项 FR-C1 保持 `active`，FR-C1.1–FR-C1.4 已交付；Round 5/5 到达默认上限，不自动领取第六轮。

## 验收矩阵

| Criterion | Evidence（实际命令/文件） | Result | Residual / next action |
| --- | --- | --- | --- |
| F1 同提交同 ID/version，双击/响应丢失/刷新/重启、不同 key 同名 | [R1](r1.md)，r1-safe-ui 66 checks；当前 r3-full-storage-server-race 覆盖 submission tests | passed | optional keyed API；旧客户端兼容，不承诺 exactly-once |
| F2 save/start/未知/过期/读错误分别恢复，启动修复只用原 ID | R1；r4-first-ui-a1-final 119 checks，包括真实改密→start HTTP失败→修复，仅一次create | passed | 未知/过期保持原身份，需显式处理 |
| F3 当前 generation 的 read/ack/空表/目标/DLQ 分开 | [R2](r2.md) 49 checks；[R3](r3.md) 63 checks；当前多表136 checks | passed | source读完/target存在不等于内容match；重启未保留观察显示未知 |
| F4 安全有界摘要刷新/重启恢复、scope/method/time/revisions、新写入/配置/错误失效 | R3；r3-three-backend-target/r3-full-storage-server-race；R4当前UI的刷新/unknown/历史/差异/unsupported | passed | 最多一分钟最近状态；外部变化需复核，两端非同事务快照 |
| F5 真实连接/选表/旧schema/权限/运行/核验修复，同草稿/ID，advanced与secret回归 | [R4](r4.md)：多表136/单表119，100/50/20；R2/R3空0；core首例；19+1部分回放与CRASH/reset/overflow1037业务键 | passed | 不升级connector maturity，不扩profile |
| F6 targeted/full race、frontend、three backend migration/backup、真实app/UI、native/HTTP安全回归 | 当前 Go1.24.13 source-full-race 全ETL/logic exit0；source-vet 全repo exit0；three-backend full storage/server exit0；frontend36/typecheck/lint0error29warning/build；SQLite actual secret artifact e2e exit0；原native shell exit0；r5-tagged-ch-crash native/HTTP单/多表8checks/43.327s exit0 | passed（这些明确范围） | 不能替代以下聚合门禁 |
| F6 现有 full source / exact-candidate / Delivery aggregate | .github/workflows/_gate.yml、_candidate.yml、test.yml；gate-preflight.json；full-candidate-verify.log：exit1，缺正式candidate.json | **not passed** | full candidate25cases/10archives/readiness/strict evidence未执行；独立Docker/Podman真实engine conformance缺Docker engine |
| 最终runtime源码、实际二进制和scoped测试一致 | final-provenance.json runtime_source_drift=[]；r4-a1-artifact.json；两个r5-tagged-paths actual binary hash与snapshot commit | passed（scoped） | 非完整发布证书；后续test/docs变化列明 |
| 最终diff/格式/证据/资源回收 | final-check.json，change-inventory.json，remaining-test-cleanup.log，所有最终UI cleanup=true | passed | 不覆盖原user planning changes；不进行发布/merge |

## 已验证资产

当前scoped binary SHA256：`6456e6e9cf60e93220d47fe2df5e6ca03cfc06263c16084c543630b34223d048`。
源码snapshot commit：`d471b9cd16662850732e87401c0237b45d7e0ece`；image：`localhost/openetl-go:fr-c1-r4-a1-20261209`。
原生/HTTP tagged evidence在隔离snapshot运行，两个文件均绑定上述commit与actual binary hash，8项结果全passed。
这些是当前改动的本地验收资产，不是GoReleaser完整发布/认证bundle。

## 失败与环境尝试保留

所有旧failed/cancelled结果保留。R1–R4说明各轮修正；本轮tagged先遇readonly module cache，再遇SELinux socket访问，之后遇测试spec硬编码127.0.0.1而runner处于bridge namespace，均未构成契约通过。最终仅使用owned测试容器的私有module cache、socket label禁用和host network，在精确snapshot/二进制上运行原测试，全部通过。

source-secret-artifacts首次dev容器无bash，最终临时容器安装bash/python后运行原script通过；source-secret-scan首次无artifact/needles的usage error不是pass，真正artifact/SQL dump扫描由source-secret-artifacts-final覆盖。first-sync harness首次默认Python缺PyYAML，最后venv下11tests passed。structural connector manifest检查通过，只说明旧清单结构，不认证当前候选。

## 未闭合条件与下一领取

1. **Missing input/service:** 能运行独立Docker daemon与Podman的隔离Linux/CI环境；本机`/Users/Admin/bin/docker`指向Podman，两个命令不是两个engine。Owner：项目CI/环境维护者。Unblock test：原`_gate.yml`的实际Docker/Podman image probes及compare全部成功，不修改allowlist或measurement policy。
2. **Required remaining evidence:** 当前完整干净源码上的正式GoReleaser candidate；原25个mandatory cases、10 archives、7 tagged paths、readiness、strict connector evidence、collect/verify全部成功。Owner：项目CI维护者。命令见`_candidate.yml`与`hack/release_candidate.py`；局部runtime image不能传给verify冒充bundle。
3. **Next claim:** 继续FR-C1 F6，不开始CH-C7/C8或其他backlog。需要用户明确继续/新的round window；在具备上述环境后运行原source/exact-candidate gates并由test.yml的Delivery聚合，所有mandatory成功才把FR-C1改为delivered。
4. UI-E的3–5位外部用户和≤30分钟指标仍由原research owner验证，独立blocker不由这些工程师/Playwright测试解除。

## 交接记录

```text
Round: 5/5
Roadmap item: FR-C1 acceptance closeout
Profile/path: standalone MySQL snapshot+CDC→ClickHouse HTTP/native；SQLite/MySQL/PostgreSQL metadata
Objective: 交付四个有界增量并收口当前证据，保留真实mandatory gaps
Scope: 上述实现/fixtures/docs/evidence；全文件目的见change-inventory.json
Non-goals: 发布/merge、maturity升级、新connector、新backlog、第六轮
Acceptance: F1–F5 passed；F6 scoped checks passed，full aggregate not passed
Evidence: 当前矩阵、原始日志、UI结果、三backend/race、actual binary/source/tagged artifacts
Result: active（FR-C1整体）；PARTIAL
Residual/follow-up: 同项F6在独立Docker/Podman CI与正式candidate25cases/10archives上继续；保留原priority
```

Regression surface：提交事务/生命周期、三backend持久化与备份、ACK→checkpoint/DLQ安全、旧advanced spec/secret路径、同ID页面恢复、native/HTTP源序契约均有当前测试。未验证的完整CI/候选门禁已独立列明。

Verdict: PARTIAL
