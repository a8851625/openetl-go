# CH-C8：确定性插件 ABI 验收

平台工作项：issue-1797868644128236200。范围已由本轮 requirement 授权；本文不改变 ROADMAP 优先级或 maturity。状态：已合并的验收切片，精确 PR head 权威认证通过；beta.28 发布认证待完成。证据与范围见 [发布前对账](../../beta28-certification.md)。

## 问题与可观察结果

既有 ABI v1 已实现声明、限额与受保护路径准入，但此前没有正式迭代三件套。需要将真实 WASM 的局部验证与跨进程证据分开，避免把声明当作确定性证明。

## 验收标准

| ID | 冻结标准 | 可执行证据 |
| --- | --- | --- |
| C8-A1 | manifest 明确 deterministic、实际入口与资源限额；非法声明拒绝；未知/非确定/旧未验证插件不能由普通配置绕过受保护路径 | abi/admission tests；server plugin_contract/determinism tests |
| C8-A2 | 同版本、同输入、同配置的 0/1/N 输出在重复调用和重新加载后相同；调用配置不串扰 | TestRealWASMLimitsAndReload |
| C8-A3 | 超时、guest 内存页、输出数超限可观测且带插件身份；该调用无部分输出，失败输入保留；后续合法调用恢复 | limits_extism_test.go；TestRealWASMRuntimeLimitUpgradeKeepsDurableDLQAndRecovery |
| C8-A4 | 受保护同名不合规升级在持久化前拒绝；WASM 字节、完整 PluginEntry 不变，checkpoint/DLQ/generation/history 不受影响；合法限额变化按新实例逐调用检查 | TestRealWASMProtectedUpgradeAndRecovery；server lifecycle refusal；真实容器升级拒绝 |
| C8-A5 | 进程重启与显式 DLQ replay 保留业务身份与适用 metadata/source position；只在 sink 成功后删除失败记录；明确 checkpoint 与重复边界 | hack/e2e-wasm-plugin.sh；server dlq_semantics tests |

## 限额与兼容性

timeout_ms：1–300000 毫秒，缺省 30000；memory_pages：1–65536 个 64 KiB guest 线性内存页，缺省 runtime 默认；output_records：1–1000000 条/调用，缺省不限数量。受保护路径必须显式提供 timeout/memory，transform 还须 output_records。输出数量限制不等于 host 字节预算，guest 页限制不等于进程 RSS。

作者声明不证明任意 guest 确定性；不要求不同版本输出一致。普通旧路径兼容，但旧插件不得进入重放吸收路径。以 docs/plugin-abi-v1.md 为公开 ABI 契约。

## 数据语义与非目标

维持 at-least-once；成功 sink ack 与 checkpoint commit 之间仍可能重放。失败调用不产生部分输出，其他成功调用可以落 sink。DLQ replay 成功后按 ID 删除，不推进源 checkpoint。append sink 保留可能重复；幂等 sink 必须用业务 key/version/upsert 等吸收。guest 持久化状态、全局 exactly-once、分布式升级、存储迁移、新协议/连接器、发布与部署均不在范围。

## 完成定义

本地真实测试用于反馈；容器跨进程测试与 PR 精确 head 的 Test workflow 全部 jobs、Gate Passed、Candidate certified、Delivery Passed 均 completed+success 才能完成权威验收。未运行或失败不可写 pass；PR #25 的精确 head Test 50848339723 已全部 38/38 completed+success；此结论只覆盖 A1–A5 的既定切片，不宣称完整路线图条目 delivered 或 beta.28 已发布。
