# FR-C1 GitHub delivery

用户于 2026-12-11 授权提交 FR-C1、通过 GitHub CI，再确定下一轮开发主项。
本记录补充 GitHub 交付证据；此前本地验收和失败记录保持为历史证据。

```text
Round: 1/5（提交与 GitHub CI 窗口）
Roadmap item: FR-C1 GitHub delivery
Profile/path: standalone MySQL snapshot+CDC→ClickHouse；SQLite/MySQL/PostgreSQL metadata
Objective: FR-C1 源码与文档提交至独立分支，GitHub 原 Test 工作流通过
Scope: FR-C1 已验收源码、测试、前端资源、迭代文档及必要 CI 修复与证据
Non-goals: 发布、merge、增加 connector、改变 gate/allowlist/预算、开始下一主项开发
Acceptance: 1) 已提交源码与本地最终候选一致；2) GitHub PR exact head 的原 source/candidate/Delivery 全部通过；3) 根据当前路线图确定下一主项及有界验收
Evidence: c2-acceptance.md；submission-offline-checks.log；GitHub PR/run 链接待回填
Result: active
Residual/follow-up: CI 完成后回填实际结果，再确定下一轮主项
```

提交前复核：离线验收脚本通过，当前非文档源码与隔离验收提交
`37b3254d5ea86ab83355836af0cb1cb7caf32023` 一致；36 项前端契约测试通过。
本地 Go 为 1.27.3，未用它替代项目 Go 1.24.13 的 runtime 验收；最终 GitHub
证据以仓库原工作流为准。新增及变更文件的高置信凭据模式扫描无命中。

沿用既有迭代的 evidence `.gitattributes`，仅对原始 `.log` 禁用文本归一化及
空白检查，保留命令输出字节和已记录 SHA256；源码、文档及 JSON 仍执行正常差异检查。
