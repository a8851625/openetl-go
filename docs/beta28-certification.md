# beta.28 发布前认证记录

核对日期：2026-12-29。#11 已获用户 2026-12-28 的明确发布授权，仅限
`v0.2.12-beta.28` prerelease、17 资产与两个 GHCR 版本别名；不部署、
不更新 latest、不改变 ABI/maturity/存储契约。当前仍为 Unreleased。

## #11 最终 source/tag 接线与待执行认证

2026-12-30 重跑读取 GitHub 原文：[PR #36](https://github.com/a8851625/openetl-go/pull/36)
仍 open/未合并，head `d6c14c9ece2a11257926726da936cd030068f082`。
该 head 的 [Test 52429914585](https://github.com/a8851625/openetl-go/actions/runs/52429914585)
attempt 1 为 completed/failure，44 jobs 中 39 success、5 failure；Debezium 用例
在 broker restart 后遇到 `runtime_close_failed`，连带 Candidate/Connector Evidence/
Gate/Delivery 汇总失败。原 case 的 result.json/command.log 显示 checkpoint/DLQ 保留，
但 pipeline start 的重试不能解除进程级资源关闭失败的 fence。
本次辅助脚本识别该诊断，原用例仅在该错误下重启原应用容器一次，保留同镜像及
checkpoint/DLQ 挂载，再继续 MySQL 恢复、rebalance、锁等待重试与 DLQ replay 的
全部原断言。其他错误或再次关闭失败仍退出失败；不修改 runtime fence、strict 或
任何 mandatory case。该调整验证现有进程重启恢复边界，不证明原进程资源关闭成功。
本轮新精确 head 的完整 Test 尚待 verify；旧失败与新本地回归分别记录，未发布。
本轮实际执行 `bash hack/e2e-debezium-mysql.sh` 在 build 阶段退出 125：注入的
Podman socket `/private/tmp/loopforge-openetl/podman.sock` 不存在。容器场景未执行，
不能记通过；新增 HTTP/CLI/shell 回归与语法检查已接入原 Candidate build，完整
Debezium mandatory case 及全部认证仍保留在 Test，由新精确 head 的 CI 实际执行。

GitHub 当前 main 为 `3ac62aabfe51e8165d6b016900a4f242e64546a6`。
2026-12-29 通过 run API 与当前 attempt 的分页完整 jobs API 核对
[Test 52332110922](https://github.com/a8851625/openetl-go/actions/runs/52332110922)：
44/44 completed+success，含 Gate / Gate Passed (aggregated)、Candidate / certified、
Delivery Passed (aggregated)。这是本轮修改前基线的认证；本轮提交与之后的普通合并
产生新的 SHA，不能继承该 run、旧 snapshot 或 #24/#25/#26 的证书。

本切片补齐独立 tag 的完整 Test。main/PR 保留现有版本化 non-snapshot 工程构建，
tag 使用原 GoReleaser 非 snapshot 构建；所有原 source/candidate jobs、strict、
allowlist、预算和权限门禁保留。`release-beta28.yml` 替代本版本的重复 Release 构建，
等待最终 main 和独立 tag 两个精确 source 的完整 Test 成功，只下载 tag Test 的
`candidate-certified-<run>-<attempt>` artifact。失败、取消、跳过、pending、
缺 aggregate、新 attempt、过期 artifact、source/version/BuildCommit/冻结输入
不符，或 saved bundle 与外层证书不一致，均在发布前拒绝。

发布前保存 `test-certification.json` 和两个 run 的完整 jobs 原文，并再次查询
权威 Test/artifact、tag 解引用及最终 main。原完整认证继续验证全部 REQUIRED、
三 SQL backend 的 beta.27 维护演练、16 connector records、七 tagged paths、
原日志/时间窗、10 default/extism 归档与可执行、镜像 archive/config 及 bundle。
晋升消费该 tag bundle，不重新编译或重标 snapshot；只推送
`ghcr.io/a8851625/openetl-go:0.2.12-beta.28` 和 `:v0.2.12-beta.28`。

发布后 `beta28_release.py readback` 在独立目录下载全部 17 资产，核对实际清单、
归档/可执行/checksums/bundle/完整证书与保存产物。它直接通过 GHCR HTTPS API
读两个别名及 immutable manifest（包括 OCI index）、config 和各层，验证压缩 blob
哈希及解压 rootfs diff IDs，并按层覆盖/whiteout 规则核对 `/app/openetl-go`。
不依赖容器缓存或 push 输出宣称读回通过。`readback.json` 和原下载/API/blob 证据
保存在独立 Actions artifact；任一失败不生成通过收据。已有 beta.28 的 image-only
重试须先重新对账原 tag Test bundle，仍不重建，并保留独立 registry 读回。

本节点仅本地实现、测试与提交，未 push、创建 tag、Release 或发布 GHCR。
最终 PR head、合并后的 main、独立 tag Test、实际发布时间/17 资产摘要、GHCR digest
和独立读回收据均尚待下游执行；完成前不得写已发布/delivered/GA。
下列历史失败、兼容性与未验证边界继续保留。

## 历史 main 与严格认证修复（2026-12-28）

GitHub main `9567a9de843bc61be38ed2b4e7469d7d65d866df` 为 PR #34 merge；
[PR #32](https://github.com/a8851625/openetl-go/pull/32)、
[PR #33](https://github.com/a8851625/openetl-go/pull/33)、
[PR #34](https://github.com/a8851625/openetl-go/pull/34) 已合并。
[main Test 52140993302](https://github.com/a8851625/openetl-go/actions/runs/52140993302)
经 jobs API 读取为 completed，41 success / 3 failure；Connector Evidence Manifest、
Gate Passed、Delivery Passed 失败。旧证书 source `221efa49f3cecd0fcc8fb963efecb3f8c28fbbf5`
之后 `_gate.yml` 的变更被 strict 拒绝，这是正确的失效判定。
本次保留旧 manifest、七条旧路径证据与所有历史失败，不将旧 source 的通过移给新 source。

本切片 Test 增量接通同 run 的完整候选认证与 Gate：每个 PR/main 精确 source
生成新的 non-snapshot `0.2.12-beta.28` 工程候选、16 条 connector records 和七条
tagged paths。无 tag 构建直接按既有配置编译/打包新的版本化字节，保留原 tagged-release
构建与发布配置；不重标历史 snapshot、不发布。Gate 验证完整认证、版本、source、
image config、binary、冻结输入及原 scripts/cases/policy 后，临时装入同候选的真实证据
并执行原 strict 检查。新原始日志、时间窗、依赖和产物哈希保留在同 run artifact。
本次最终 PR head 及普通合并后 main 的全部 Test jobs 尚待 verify/deliver 核验；
pending/failed/skipped/cancelled 均不通过，main 若仍失败须继续有界 follow-up。

[PR #29](https://github.com/a8851625/openetl-go/pull/29) 已标注 superseded 并关闭，
读回为 CLOSED、mergedAt=null，其 SQL readiness、容器 API/启动诊断和清理行为已由
#34/current main 覆盖。平台任务书中的 LoopForge #12/#13/#14/#16/#17 已交付；
GitHub issues 已禁用，不能将这些编号当作 GitHub issue 状态查询结果。
最新 GitHub prerelease 仍为 beta.27；beta.28 尚未发布。UI-E `blocked_external`、
remote/distributed drain 未认证、MaxCompute `deferred` 均保留。

## 历史 GitHub 原文证据（2026-12-22）

| 切片 | 合并与精确 head | Test 结果 |
| --- | --- | --- |
| 三 SQL backend 维护升级/恢复/回滚 | [PR #24](https://github.com/a8851625/openetl-go/pull/24)，merge `e25d26d9795d3741605e0fa709786d85d2eba051`，head `38f94bec09b3d2a4bc1403de541036562a0073ce` | [51088352519](https://github.com/a8851625/openetl-go/actions/runs/51088352519)，41/41 completed+success |
| CH-C8 A1–A5 验收切片 | [PR #25](https://github.com/a8851625/openetl-go/pull/25)，merge `5b3b0bfd6d1ac059208ef370b647ca72a1db0134`，head `4477a9e80901323f6208593e044ca71055df79c6` | [50848339723](https://github.com/a8851625/openetl-go/actions/runs/50848339723)，38/38 completed+success |

通过 GitHub PR API 与分页 jobs API 核对，包含 Gate / Gate Passed (aggregated)、Candidate / certified、Delivery Passed (aggregated)。#25 source gate 执行真实 WASM/container fixture；A1 准入、A2 重复/重载与配置隔离、A3 限额/恢复、A4 升级拒绝与持久化保真、A5 重启/DLQ replay 的命令与约束见 [spec](./iterations/CH-C8-deterministic-plugin-acceptance/spec.md)。这是冻结切片的工程验收，不是任意 guest 确定性证明或完整路线图 delivered 声明。

合并不继承认证：#25 merge 的 [main 50933751665](https://github.com/a8851625/openetl-go/actions/runs/50933751665) completed+failure，Connector Evidence Manifest、Gate/Delivery 汇总失败。#24 merge 的 [main 51096118486](https://github.com/a8851625/openetl-go/actions/runs/51096118486) 在本次读取时 in_progress，不能写 pass。本轮本地提交还未 push，本轮 PR 精确 head 的 Test 须由 verify 执行，历史绿色不能替代它。

## 同产物身份对账

- 本轮 main 基线 `e25d26d9795d3741605e0fa709786d85d2eba051` 与 #24 head 的 `git diff` 为空，树相同但 source SHA 不同。BuildCommit/镜像 revision 与证书 source 绑定精确 SHA；本轮文档及校验脚本也改变冻结输入。旧证书不得继承到 main/本轮 head。
- #24 build [job 157751449481](https://github.com/a8851625/openetl-go/actions/runs/51088352519/job/157751449481) 日志明确 `snapshot: true`，捕获 source `38f94bec09b3d2a4bc1403de541036562a0073ce`、image config `sha256:7b35afd2a6eb398dfab7d70a0b09d2e886b62b1d0999949e6ecd06c096806634`、10 archives。这不是最终 non-snapshot beta.28。
- GitHub artifact API 返回 #24 `candidate-certified-51088352519-1` ID `17560293019`，ZIP digest `sha256:cbdf691aa12cd71c7066a984adaa75fb2f37ba949a45597731ec2de1db42e8d6`，1539402142 bytes、expired=false；#25 `candidate-certified-50848339723-1` ID `17460096108`，ZIP digest `sha256:471a198a60d04f65c1b32de08932cbcc2f99b4affb6b5419334615092ba2f2aa`，1539463783 bytes、expired=false。
- 上述为 API 元数据与构建日志核对。本节点没有下载完整 ZIP 或独立校验其中归档、可执行文件、版本、bundle、证书 SHA256；不得把 ZIP digest 当作 bundle/image/binary 哈希。发布授权证据必须补齐下表，旧 snapshot 包只供历史审计。

## 可直接执行的认证检查

输入：GitHub repo、待审 PR 编号、完整 40 位预期 source、对应 Test run ID、保存候选目录。使用平台 gh shim；以下命令只读取和验证，不发布。先从 PR API 取得 head，再从 workflow 查询同 head 的 Test；不能选其他 SHA 的绿色 run。

```sh
export GH_HOST=github.com
GH="$AGENTFLOW_WORKSPACE_GIT_BINS/gh"
REPO=a8851625/openetl-go
# 由 verify 填写本轮真实值，不能填写历史 #24/#25 代替本轮
: "${PR:?}" "${RUN_ID:?}" "${EXPECTED_SOURCE:?}" "${CANDIDATE_DIR:?}"
"$GH" api "repos/$REPO/pulls/$PR" --jq '.head.sha'
"$GH" api "repos/$REPO/actions/runs/$RUN_ID" > run.json
jq -e --arg sha "$EXPECTED_SOURCE" '.name=="Test" and .head_sha==$sha and .status=="completed" and .conclusion=="success"' run.json
"$GH" api --paginate --slurp "repos/$REPO/actions/runs/$RUN_ID/jobs?per_page=100" > jobs.json
jq -e '[.[].jobs[]] | length>0 and all(.[]; .status=="completed" and .conclusion=="success") and ([.[].name] | contains(["Gate / Gate Passed (aggregated)","Candidate / certified","Delivery Passed (aggregated)"]))' jobs.json
python3 hack/release_candidate.py verify --dir "$CANDIDATE_DIR" --expected-source "$EXPECTED_SOURCE"
# 仅对最终 non-snapshot 包执行，snapshot 包应拒绝
python3 hack/release_candidate.py verify --dir "$CANDIDATE_DIR" --expected-source "$EXPECTED_SOURCE" --expected-version 0.2.12-beta.28
(cd "$CANDIDATE_DIR" && shasum -a 256 -c candidate-bundle.sha256)
```

所有检查退出 0 才接受，missing/failed/skipped/cancelled/pending 均拒绝。`verify` 仍执行原归档/镜像/二进制、证书/全部必需用例、7 tagged paths、时效/日志及 artifact 校验；新增参数只收紧身份，没有移除旧检查。测试已由原 `_candidate.yml` build job 执行，不需修改门禁。`verify` 不证明当前 checkout 与 source 相同；须另用 `git rev-parse HEAD` 核对精确 source，干净隔离 checkout 的冻结输入由 build/run 检查。PR API head 也必须等于 EXPECTED_SOURCE。

| 授权前必备证据 | 判定与位置 |
| --- | --- |
| 本轮 PR/source gate 与 exact-candidate gate | run.json/jobs.json；全部 completed+success，完整 head 与 PR 一致 |
| 最终 non-snapshot source/version/BuildCommit | candidate.json、dist/metadata.json、归档可执行 version；精确 source 与 0.2.12-beta.28 一致 |
| 10 default/extism 平台归档与可执行 SHA256 | candidate.json 的 archives/binaries、dist/checksums.txt；逐文件与解包成员一致 |
| 镜像身份 | candidate-image.tar 的 archive_sha256/config id/层及实际 executable SHA256 与 candidate.json 一致；engine id 不替代 config id |
| 完整认证与 bundle | certification.json、connector-evidence.json、全部 REQUIRED 用例与 7 paths、日志哈希、candidate-bundle.sha256；未过期且完整 |
| 兼容/升级/恢复/回滚 | beta27-sqlite/mysql/postgres 的 result/command.log、官方 beta.27 原归档 checksum/source、旧备份/原加密密钥；离线维护 fidelity，不是部署 RTO/RPO |
| 合并、发布授权及独立读回 | #11 已于 2026-12-28 明确授权。verify 自判精确-head Test 全 jobs，PASS 后 deliver 普通合并，再认证最终 main 和独立 tag。仅晋升 tag Test 的保存 bundle；发布后记录 17 资产与 immutable registry digest/config/层/executable 的独立读回，不能继承旧证书 |

## 兼容性与保留边界

2026-12-27 的 #12 工程复验修复将 Podman `CONTAINER_HOST` 传给 Go Docker API，
拒绝冲突地址，以真实 API 请求和目标库 TCP SQL 结果判定夹具可用，并保留探针/
清理失败。新增回归以增量方式进入原 unit job，保留所有原门禁与认证产物身份。
首次隔离本地运行实际发现注入的 Podman socket 不存在、没有已配置 VM；历史失败
保留。平台恢复 API 后，两个客户端对齐同一引擎，本地 MySQL/PostgreSQL 完整演练
各连续通过两次，使用相同本地候选和校验过的官方 beta.27 旧产物。跨进程夹具补充
显式隔离配置、启动退出诊断和有界健康等待；真实启动/重启及失败/取消回归已通过。
修复后本地 strict 跨进程 e2e 连续两次退出 0，每次 7 份路径证据、30 个通过断言、
无实际 skip，三个独立依赖容器均成功清理。SQLite 沿用本任务此前两次完整通过的
同字节、未受改动维护路径证据；本地复验不代替本轮 PR 精确 head 的 CI 或发布认证。
操作入口与逐次复验边界见[本地复验说明](local-container-reverification.md)。
本轮各次真实结果由工作区 `test-report.md` / `delivery.md` 记录；没有本轮 PR 精确
head 的完整 Test 结果前不得宣称认证通过，历史本地/CI 结论保留如下。

普通旧插件可加载；旧/非确定/缺少真实入口与限额的插件不得进入受保护重放吸收路径。确定性是作者声明及同版本/输入/配置的已测重放契约，非任意代码证明。timeout/guest pages/output records 不等于进程 RSS 或 host 字节预算；拒绝升级保持 WASM/PluginEntry 与持久化生命周期事实。参见 [ABI](./plugin-abi-v1.md)。

维持 at-least-once：sink ACK 与 checkpoint commit 间可能重复；append 不吸收重复，业务 key/version/upsert 必须承担重放吸收。DLQ replay 成功后按 ID 删除，不推进源 checkpoint。升级前备份 metadata 并保留原加密密钥；旧二进制使用可读取的旧备份回滚，不承诺读取新格式，不自动迁移/删除业务表。维护演练不替代插件运行、错误密钥恢复或部署 RPO/RTO 认证。

历史本地 MySQL/PostgreSQL 维护演练因 Podman socket 拒绝连接未验证，历史本地容器跨进程 e2e 未验证；这些失败与历史 CI 对应测试成功分别保留，本任务的本地复验结果见上文。本轮还修正 Debezium 认证脚本：broker 重启后只对 `409 pipeline_stopping` 做有界重试，使用单 pipeline GET 确认 running，其他错误或超时仍失败；保留真实 MySQL 恢复、rebalance 与 DLQ 断言。原 PR #26 head `7140ddfb2a3cef1ff2b6156349ae27462ff54e7d` 的 [Test 51101127417](https://github.com/a8851625/openetl-go/actions/runs/51101127417) 为 38 success/3 failure，不继承其认证；修复后的精确 head 必须由 verify 重跑完整 Test。远程/分布式 drain 未认证，UI-E blocked_external，MaxCompute deferred；不凭本轮收口改变这些状态。
