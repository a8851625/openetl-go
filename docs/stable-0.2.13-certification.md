# v0.2.13 正式发布收口

继续用户已授权的 #11 正式版发布。`v0.2.12` 标签构建因仓库前端产物过期而被
GoReleaser 的 dirty 检查拒绝，未发布；保留标签与[全部原失败/领取证据](./stable-0.2.12-certification.md)。
本次采用下一个补丁号，不移动旧标签、不继承旧证书或重标 beta 字节。

```text
Round: 3/5
Roadmap item: #11 / GA-R3
Profile/path: standalone; existing certified paths; SQLite/MySQL/PostgreSQL metadata
Objective: close the stale committed UI prerequisite and publish independently certified v0.2.13 bytes
Scope: resource/public; existing frontend/release workflow callers and fixed-version helpers/tests; version metadata and release evidence/docs
Non-goals: runtime changes, new connectors, distributed/remote drain certification, deployment, image latest, priority/maturity changes
Dependencies: main70bba742 and PR37 each47/47; failed immutable v0.2.12 tag; Node24 and GitHub/GHCR access
Acceptance: 1. rebuilt committed UI is unchanged by another build; 2. existing release regressions/actionlint; 3. exact PR/main/tag all jobs and three aggregates success; 4. all31 cases/7 paths/16 records/10 archives and three-backend previous-stable maintenance; 5. same-byte promotion,17 assets and two GHCR aliases independently read back
Evidence: commands and final exact-source CI/artifact/publication receipts below
Result: active
Residual/follow-up: final certification/publication pending; no new primary item
```

生成产物通过固定 lockfile 的 Node24/Vite 构建后提交；新增 gate 比较 tracked diff
和 untracked 产物，避免只检查已跟踪文件而漏掉 Vite hash 文件。保留 GoReleaser
原始 clean-source 检查、构建方法、全部 mandatory cases、strict/readiness/size/source
门禁与发布权限。默认 at-least-once，升级保留 metadata、插件文件和原密钥；回滚
配旧二进制与 PRE-upgrade 旧备份。维护演练仍非部署 RTO/RPO 认证。

正式支持范围仅 standalone 和已认证路径。distributed/remote drain 仍 beta/未认证，
MaxCompute writer-disabled/deferred，UI-E 外部用户研究 blocked_external，第三方
插件声明不证明确定性。无 connector maturity 升级。

## 验收矩阵

| Criterion | Evidence | Result | Residual or blocker |
| --- | --- | --- | --- |
| 当前 UI 产物与源码一致 | Node24 npm ci/build；npm test 45/45、typecheck、lint 0 errors/29 既有 warnings；重复 build 后 tracked/untracked 检查通过，旧产物 diff 检查 red 保留 | passed (local) | 最终 CI 待执行；本地输出与失败标签 CI 的新 hash 文件一致 |
| 正式版本/状态与保存字节拒绝回归 | test_beta28_release.py 30、test_release_candidate.py 25、test_candidate_prepublication.py 7；actionlint1.7.12 六个工作流 | passed (local) | mock transport/小型编译不代替实际 app 和发布认证 |
| PR/main/tag 完整精确 source 认证 | Test current-attempt jobs、三个汇总 | pending | 最终 SHA 待提交 |
| 31 cases/7 paths/16 records/10 archives 与三 backend 维护 | 独立 tag certified bundle | pending | 最终 tag 待执行 |
| 实际正式发布和独立读回 | Release API、17 assets、GHCR manifest/config/layers/executable | pending | 完整认证后晋升 |

## GA-R3.1：共享门禁的正式版本一致性

PR #38 首个 head `b04ade130a57e26dbbd8f605f9432d99366b0289` 的
Test53329326505 attempt1 候选认证成功（31 mandatory cases、七 paths）；新前端
产物一致性检查通过，但 Connector Evidence Manifest 在 staging 时仍要求
旧 `0.2.12`，正确拒绝 `0.2.13`。原日志、candidate-certified artifact18477684831
和失败保留；不能继承其证书到下一 SHA。仅将既有共享 gate 的正式期望版本
同步到 0.2.13，并扩展原 workflow contract regression 核对构建/门禁/发布的
版本一致性；全部原 jobs、版本拒绝、strict 规则与预算保持。仍在 Round:3/5
的同一有界切片内修正，最终 PR/main/tag 认证待重跑。
