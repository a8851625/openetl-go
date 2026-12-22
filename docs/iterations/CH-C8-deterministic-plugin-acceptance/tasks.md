# CH-C8 任务分解

Round: 1/5。只推进本次已授权验收切片。

| ID | 可观察增量 | 依赖 | 状态 | 证据 |
| --- | --- | --- | --- | --- |
| C8.3 | 正式 spec/plan/tasks 冻结 A1–A5 与数据边界，核对既有真实 WASM 证据，强化升级拒绝断言 | 既有 C8.2 实现 | 已合并 | PR #25；Test 50848339723 |
| C8.4 | 在精确 PR head 完成真实容器重启/replay 与全部权威 jobs 核对 | C8.3 候选 | 验收通过 | 精确 head 4477a9e80901323f6208593e044ca71055df79c6；Test 50848339723 全部 38/38 success |

C8.3 验收：三件套、索引/CHANGELOG 一致；完整 PluginEntry/WASM 升级拒绝断言；最后修改后运行本地可执行检查；容器失败如实记录；候选本地 commit、clean，不 push。

C8.4 验收：按 spec A1–A5 核对真实结果。manager 重载不是跨进程证据；DLQ key/source metadata 的适用范围不得泛化为所有插件自动保真。所有必需 Actions jobs 必须 completed+success。仅核对或返工本项，不领取其他 ROADMAP 任务。

领取记录：Roadmap item CH-C8；Profile/path standalone WASM transform；Objective 验收收口；Non-goals 分布式、迁移、发布、maturity；Result 已合并的验收切片，非完整路线图 delivered/发布认证。当前对账见 [发布前记录](../../beta28-certification.md)。
