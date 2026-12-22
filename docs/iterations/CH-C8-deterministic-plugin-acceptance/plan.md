# CH-C8 技术方案

验收以 [spec.md](spec.md) 为准。优先复用既有实现，只修未满足行为或证据断言。

## 接线与验证

- pluginsystem/abi.go、admission.go、manager.go：声明校验、保护名称、安装前编译/准入；实际实例锁内逐调用检查。拒绝升级前后比较 WASM 字节与完整 SQL PluginEntry，避免仅检查单字段。
- transform.go、source_sink.go：每调用限额、失败实例重建、原输入进入 PartialTransformError；source 终止错误不能成为 EOF。
- pipeline/orchestrator：在重放依赖与幂等 sink 路径绑定强制准入，普通配置不能关闭。
- server lifecycle.go、rollout.go、DLQ：start/reset/set/rollout/replay 在持久化生命周期副作用和 sink 开启前准入。
- storage 与真实 WASM fixture/e2e：保持 SQL/DLQ 身份、checkpoint 边界；不改存储契约。

这些路径是工程计划，不是文件白名单；必要相邻修复纳入 implementation.md。本轮新增正式文档与升级无副作用断言，不引入新运行时设计。

## 恢复与回滚

插件名称保护在 manager 生命周期内持续。合法升级创建新实例，收紧 output_records 后整体失败；恢复合规插件后从已有 checkpoint 或显式 DLQ replay 恢复。source 固定实例被关闭后报告错误。已确认写入保留，禁止为了降重删除可能未确认输入。

容器 fixture 先输出 single/split 共 3 条，fail/overflow 共 2 条 DLQ；升级后 replay 共 2 条。重启从未推进的 overflow 边界继续：overflow 允许恰好一个额外 append 输出，其余身份各一次，总计 7 条。这是明确的 at-least-once 重复边界。

回滚本轮候选只需撤销文档与测试断言；无存储迁移、ABI 或发布配置变化。不能通过移除准入或弱化 CI 回滚既有安全边界。

## 真实测试策略

1. go vet -tags=extism ./internal/etl/plugin/pluginsystem ./internal/etl/server ./internal/etl/pipeline ./internal/etl/orchestrator
2. go test -race -count=1 -tags=extism ./internal/etl/plugin/pluginsystem ./internal/etl/server ./internal/etl/pipeline ./internal/etl/orchestrator
3. go test -race -count=1 ./internal/etl/... ./internal/logic/...
4. sh hack/e2e-wasm-plugin.sh

现有 .github/workflows/_gate.yml unit-test 已执行上述真实 WASM race 与容器 e2e，新增断言被同一命令覆盖，无须追加重复门禁。本地容器失败记录在 implementation；跨进程证据交 verify 的精确 head Actions，不能用 manager 重载替代进程重启。
