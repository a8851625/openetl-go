# 运行前检查与修正

本切片对应 `openetl-pre-run-checks`（#16）。基线为 #10 的 PR #31、#13 的 PR #27 与 #14 的 PR #28；不修改路线图状态、插件 ABI、submission receipt、存储格式或发布声明。

既有连接测试/context、字段级 remediation、目标 schema/DDL preview、MySQL 多表逐表预检、插件声明拒绝、首次运行/空表核验和提交互斥均继续使用。新增修补覆盖以下可复现缺口：batch 与单表 snapshot+CDC 元数据可见却未验证 SELECT；SHOW GRANTS 不可读取却无未知提示；线性连接解析失败无修正字段；插件声明失败仅有字符串；配置编辑/延迟响应可能留下旧检查结果。

在向导检查失败后，按字段提示打开对应步骤。连接有问题时，使用“在新标签页修正此连接”，在已有 Connections 页面修改保存，再回到原向导点击“重新读取连接元数据”。重读保留所选表、映射、运行参数和高级 spec。重新检查后提交；页面刷新使用已有脱敏草稿及 submission receipt 恢复契约。

配置检查与运行事实分开：MySQL batch/显式 snapshot 表用带 `LIMIT 0` 的只读 SELECT 检查读权限，不读取业务行。snapshot/全字段 batch 使用 `*`；列投影 batch 仅检查实际选列及游标列，避免要求无关列权限。失败定位到 `source.config.table(s)`。grants 读取失败保持 warning/未验证。动态路由、复杂 transform、角色权限和检查后状态变化仍可能无法提前证明；直接源 schema/DDL 不能认证任意 transform 输出，新增 `post-transform-schema-unverified` 指引与既有 warning/unknown 保留，需核对实际 schema、权限及 transform dry-run。检查不执行目标 DDL 或业务写入，不替代启动时校验、sink acknowledgement 或内容核验。

向导修改配置会清除旧结果和旧警告确认；修改期间到达的检查响应不能恢复旧结果。表字段 schema 问题打开目标配置步骤，`transforms[n]` 和 `transforms.n` 都能定位 transform。非法插件声明在 My Plugins 保留输入并展示插件、manifest 字段和修正步骤；错误只返回已知安全描述，不反射任意声明值。声明通过不证明 guest 执行或确定性。

复现与回归入口（均使用合成数据）：

1. `go test -race -count=1 ./internal/etl/server`：权限未知/SELECT拒绝/连接定位，真实 file→file 的错误格式→修正→重查→同 key 保存重试；保存后删除输入，启动必须失败，恢复输入后同 ID 启动并观察真实写入。原 submission、空表/缺目标、schema 与 secret masking 回归保留。
2. `go test -tags=integration -race -count=1 ./internal/etl/server -run PreRunChecksReal -v`：MySQL 服务中创建仅 INSERT 可见的临时账号，SELECT 被拒→授予 SELECT→重查通过→撤销 SELECT 后 create 仍拒绝→恢复并同 key 提交。设置 `OPENETL_PRE_RUN_STRICT=1` 时缺服务不得 skip。
3. `python3 hack/pre_run_checks_ui_e2e.py --cli docker --image <exact-built-image> --out <new-output-directory>`：真实 quickstart/app/UI，撤销 SELECT、修正、保持草稿、重读、编辑/延迟响应失效、旧目标 UInt32 version schema 拒绝、刷新、丢失保存响应后同 receipt 启动并核对 100 行。
4. `hack/submission_ui_e2e.py` 回归既有重复点击、丢失 create/start 响应和刷新；`npm test/typecheck/lint/build` 覆盖现有前端契约。

权威证据由 PR 精确 head 的 GitHub Actions Test 提供。新增 `Pre-run Checks (real API and UI)` job 加入原 Gate 聚合，保留原 jobs、权限和 Candidate/Delivery 门禁。实现节点的本地结果与未验证项见工作区 `implementation.md`；未通过的真实服务/UI 用例不能宣称已认证或 delivered。

延迟响应用例在 Playwright 宿主中有界等待真实 `route.fetch()` 完成，再修改草稿并释放响应；页面内仅检查按钮和旧结果的状态。等待超过 15 秒会使测试失败，不跳过后续修正或 submission receipt 断言。

保存但不启动的故障回归在恢复 ClickHouse 后，先等待带认证的 `SELECT 1` 成功，再等待本次向导检查的真实响应及 UI 完成更新。检查失败仍使测试失败；若仍显示 warning 确认框，先验证启动按钮被禁用，再显式确认并启动。随后继续核对同 receipt/同 ID、一次 create/start、一个版本与 100 行真实写入，不强制点击或绕过运行校验。
