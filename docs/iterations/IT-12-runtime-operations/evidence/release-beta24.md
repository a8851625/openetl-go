# IT12-R1：v0.2.12-beta.24 发布工作记录

```text
Round: 1/5
Roadmap item: IT12-R1（用户显式授权的 IT-12 发布后续）
Profile/path: standalone；三 SQL metadata backend；CH native/HTTP 单/多表；现有 release matrix
Objective: IT-12 经 PR 合入 main，新 beta 的发布资产与认证字节一致。
Eligibility: H1/C5/C6 已 delivered；用户授权 commit/PR/merge/release；无其他 active 主项。
Scope: IT-12 当前变更、版本/双语 changelog/README、现有候选认证脚本及测试、发布证据文档。
Non-goals: C7/C8、新 connector、distributed/maturity 升级、改变 at-least-once/观测边界。
Dependencies: GitHub Actions/GHCR；现有 25-case build→certify→promote pipeline。
Acceptance: 1) PR 和 main 完整聚合；2) 独立 tag 认证/晋升；3) 实际发布资产与 registry hash 对账。
Data semantics: 历史/事件表正向迁移；backup format4 兼容读取 v1/v2/v3；观测 best-effort。
Rollback: 保留元数据备份/原密钥；旧二进制忽略新增列/表，不能读取 v4 备份；不删除新增数据。
Evidence: 本记录、PR/main/tag Actions、certification/connector manifests、下载资产和 promotion receipt。
Result: active
Residual/follow-up: 尚未提交/创建 PR/发布；五轮技术窗口证据保留，不当作新 tag 的认证。
```

## 编码前发布增量

同一有界发布项内，先冻结版本并提交 PR，再使用真实候选执行记录更新 root/path
证据，完整 PR/main 通过后才切 tag；tag 发布后下载并独立验证所有资产。
现有 25 个 mandatory cases 全部保留：tagged 对已有 CH 诊断断言显式启用
`E2E_DIAGNOSTICS=1`/测试采样1；p1-health 同一完整 app 增加历史错误、成功分离、
重启、真实 Schedules UI 展开/刷新检查。候选收集拒绝缺失这些新断言。
默认采样10和 best-effort 语义仍由 unit/storage 验收覆盖。版本仅升至 beta.24，
不将容量曲线外推为通用安全并发数，不升级 connector maturity。

## 本地提交前验证

- `python3 -m unittest discover -s hack -p test_release_candidate.py -v`：18/18，exit0；缺失/失败的历史和诊断断言被拒绝。
- `npm run typecheck && npm test && npm run lint && npm run build`：31 tests passed、0 errors/29 既有 lint warnings、build2.45s，exit0；生产 assets 内容未变。
- `bash hack/check-release-assets.sh`：passed，exit0。
- 新 `Probe.verify_run_history()` 使用当前 IT-12 本地 runtime/资源目录、独立 SQLite 与 playwright-cli：五项全部 PASS，exit0。仅验证新增探针，不是 beta.24 tag certification。
- 上一续接的 Go1.24.13 全 ETL race/vet 已通过；本次只追加版本/候选验收脚本，PR/tag 仍须重新运行完整门禁。

新增发布文件理由：`internal/consts/consts.go`、web package/lock、README 双语版本 pin；
双语 CHANGELOG 说明 beta.24 与升级边界；`health_ui_e2e.py` 加入同一 app 历史/UI
生命周期断言；`release_candidate.py` 启用已实现的诊断 path 测试并强制新断言；
`test_release_candidate.py` 验证缺失/失败断言不可晋升；candidate/roadmap/本记录说明
验收契约。IT-12 实现文件理由仍在 R1–R5，所有现有用户改动保持原内容。
失败命令保留说明：最初误用 Python 执行 bash asset checker（SyntaxError），随后
正确用 bash 执行通过；未修改或放宽 checker。

暂存全部原始证据后，`git diff --cached --check` 检出日志终端空白及 CSV CRLF。
本目录 `.gitattributes` 仅为 raw `.log`/`.csv` 保留原字节并关闭 trailing-space 检查；
不改写已有日志、JSON、源码或其它目录的检查规则。最终暂存差异检查仍必须通过。

## PR #17 首次认证（4ca7f95）

[run47534961273](https://github.com/a8851625/openetl-go/actions/runs/47534961273) 完成，
33/38 success，整体 failure。旧 root CH path 证据因相关源文件改变被正确拒绝；
另外 tagged 的全部 Go 场景通过（包括四个协议/单多表诊断时间线），但只生成
`ch_dedup_crash_window_multitable_native/http.json`，原收集器要求的稳定总文件
`ch_dedup_crash_window_multitable.json` 缺失，candidate 与 Delivery 聚合被拒绝。
该文件名缺口属于同一发布验收，不改生产交付语义。

有界修正：父级 recorder 继续使用稳定多表 path ID，覆盖 native/HTTP 两个子场景；
每项 assertion 带 protocol 前缀，父级失败/skip 生命周期仍使总记录不能通过。
候选收集显式要求两种协议的诊断断言；全部 25 cases 与七个稳定 path ID 保留。
其它 source/storage/frontend/resource 和 P1 UI cases 已通过（p1-health 包含五项历史断言）。
必须在新提交完整重跑，旧 passing cases 不替代新候选认证。

修正后本地 `python3 -m unittest discover -s hack -p test_release_candidate.py` 18/18，
容器 Go1.24.13 `go test -tags=e2e -p 1 -run '^$' ./internal/etl/e2e/...` 编译通过（无实际场景执行），
`git diff --check` exit0；实际 path 收集验收由新候选完整运行提供。

## 72207d5 的完整重跑

[run47537124326](https://github.com/a8851625/openetl-go/actions/runs/47537124326) 完成，
33/38 success、整体 failure：tagged 已通过并生成七个稳定 path（四个协议/单多表
诊断断言都通过）；Doris source-order 在 ETL 启动前建表失败，FE 已把 BE 标为 Alive，
但报错明确显示 hdd/ssd disk map 为空，无法分配一个 replica。原 command log SHA256
`37bf66631a1f4f7362c7d1e7a02b651c5508e2818d273dea21341b6f4cf282a0` 保留在 Actions artifact。

有界 fixture 前置修正：Doris 两个脚本共同等候命名列 Alive=true、AvailCapacity>0、
TotalCapacity>0；空/零磁盘或缺少列不能成功，超时输出 SHOW BACKENDS。新增共享 shell
helper 和候选验证器的两个 readiness regression tests，20/20 passed、shell syntax/diff
check exit0。生产 sink/CDC/版本/交付边界未改；仍须新提交完整候选和发布认证。

本文件保留发布前领取与失败原始记录；后续最新状态和实际发布证据以 ROADMAP 与
docs/release-checklist.md 为准，避免在来源认证后修改未获许可的证据路径。
