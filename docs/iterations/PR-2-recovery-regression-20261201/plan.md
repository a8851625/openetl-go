# PR-2-RR1 技术计划

## 数据语义

source position 由完整 processed range 生成；checkpoint 只覆盖 sink 已确认或 durable DLQ 的记录。
source external ack 必须在同一 checkpoint Save 之后。DLQ queue 只用于有界重试，不是 durable
目的地；overflow 的缺口事实在当前运行代际保持，普通 flush 不能解除。新 Start 从原 durable
position 重读后才能清除旧内存状态。checkpoint generation fencing 保持。

恢复提交独立于已耗尽的 sink/isolation context，且有界、保持 shutdown deadline；真实保存或
external ack 失败不按 TTL 自动解锁。成功 sink Write 的 receipt 立即冻结并绑定实际成功记录，
不能把最后一个成功 token 当作未确认记录的证明。保留 v1 envelope 读取与旧 native 字段兼容，
多写入 receipt 明确覆盖当前 checkpoint 范围。NULL 拒绝使用已有 schema 类。

## 有序增量与允许文件

1. RR1.1（Round 1）：队列溢出缺口保持、失败/重放；允许 pipeline.go、runner/overflow 近邻测试、
   本迭代 docs、etl-idempotency/reliability/ops 文档。非目标 receipt/提交预算/版本发布。
2. RR1.2（Round 2）：新 durable commit budget、真实保存失败 fail-closed 和 Stop/ack 边界；
   允许 pipeline.go、checkpoint 近邻逻辑/测试、storage conformance 测试/脚本、相同契约文档。
3. RR1.3（Round 3）：checkpoint-bound receipts 与 ClickHouse 隔离恢复/NULL 分类；允许
   pipeline/metrics.go、checkpoint/sink_commit、ClickHouse sink/近邻测试、必要 core interface、
   真实恢复 e2e 和现有 candidate case 接入、契约/runbook/changelog。非目标独立表 checkpoint。
4. RR1.4（Round 4）：当前代码和保存候选全量认证、beta.23 版本准备；允许必要恢复 e2e/
   candidate verifier/workflow、现有认证证据原样回填、internal/consts、web package metadata、
   README/双语 CHANGELOG/release docs、正常 resource/public 构建。
5. RR1.5（Round 5）：最终 main/tag 认证、merge/promotion 及发布记录；只允许证据、版本/发布
   必需修正与验收；不得领取第六增量或其他 roadmap 项。

## 验证与回滚

先复现安全断言，再最小修复并 targeted/race；然后三 backend 和两协议真实验证，再完整 app
outage/crash/reset/replay 与同一候选门禁。不用缺 DSN 的 skip 替代 CI 实际后端。
无 SQL schema 迁移；保留旧 checkpoint/DLQ/secret key。回滚保留旧数据库/目标，重放仍需
业务键/source_order；beta.21/.22 有已确认恢复缺陷，不能靠清 checkpoint 或 TTL 掩盖。
发布必须 build→certify→promote，禁止认证后重建、删旧 case 或新增 gate allowlist。
