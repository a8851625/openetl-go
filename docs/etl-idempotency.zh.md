# ETL 幂等性规约

运行时提供 at-least-once 投递语义。Checkpoint 仅在批次成功写入 Sink 并 durable 保存之后提交，因此崩溃时可能重放最后一个未提交的批次。Kafka 与 PostgreSQL CDC 仅在 durable checkpoint 成功后确认外部 source cursor；external ack 失败会停止管道，并从已保存边界安全重放。生产管道必须选择能够容忍重复或重放 CDC 事件的 Sink 模式。

## 通用规则

[源保留与重放恢复](./source-retention-replay.md) 定义保留周期、可恢复位置、缺口诊断及
可执行恢复步骤。普通 SQL upsert 不比较业务 `version`：延迟旧 replay 可以覆盖新值或
复活删除键。ClickHouse `source_order` 使用同一稳定位置域中的原始源顺序，其 `_version`
不是业务版本。恢复前后必须按键、版本和内容对账。

- 每个 CDC/snapshot+CDC 管道应在 `record.data` 中保留稳定的主键。
- 批量和快照任务应写入幂等目标模式，或写入新的分区/对象前缀。
- 非幂等 Sink 仅适用于追加型审计/事件流，其中重复是预期的，由下游消费者去重。
- DLQ 重放会重新应用 Transform 并写入同一个 Sink；Sink 模式也必须容忍重放。

## Sink 规约

| Sink | 推荐模式 | 重复行为 | 说明 |
| --- | --- | --- | --- |
| MySQL/TiDB | `batch_mode: upsert` + `pk_columns` | 重放行覆盖相同主键 | CDC 和崩溃恢复（使用可变表时）必须使用此模式。普通 insert 仅对追加型唯一事件安全。 |
| ClickHouse | 兼容 ReplacingMergeTree 的表（含 `_version`），或 ETL `auto_create: true` | 后续版本通过 `FINAL` 去重；合并前可能存在原始重复行 | 需要精确当前状态的查询应使用 `FINAL` 或下游物化。删除依赖表设计/墓碑策略。 |
| Kafka Sink | 生产者写入为 at-least-once | 可能出现重复消息 | 使用确定性消息 key 和消费者端幂等。Kafka 精确一次事务尚未实现。 |
| Elasticsearch | 基于主键的稳定文档 `_id` | 重放文档替换相同 ID | 局部 bulk 条目错误会暴露失败记录索引，runner 只把失败记录写入 DLQ，不会重写已被接受的记录。 |
| S3/OSS/File Sink | 每批次新建对象/文件 | 重放批次可能创建额外对象 | 回填任务使用清单文件或确定性输出前缀。对象清单支持尚未实现。 |
| 本地 File Sink | 每次 flush 新建文件 | 重放批次可能创建额外文件 | 适用于提取/调试流程；如需精确一次输出，消费者必须去重。 |

## Source 指导

| Source | 推荐 Sink 规约 |
| --- | --- |
| `mysql_cdc` | 以源主键为 Key 的 Upsert/Merge 目标。 |
| `mysql_snapshot_cdc` | Upsert/Merge 目标，因为快照行可能重放，且 CDC 可能围绕捕获的 binlog 位置重叠。 |
| `mysql_batch` | 可变目标表使用 Upsert；提取场景可使用追加型 file/S3。 |
| `file` | 取决于文件语义；如果源文件会被重新处理，下游使用确定性 Key。 |
| `http` | 游标/分页 checkpoint 减少重放，但崩溃后 Sink 仍需容忍重复页面。 |
| `kafka` | 使用确定性 Sink Key 或消费者去重。 |

## 运行时保证

- Checkpoint 在 Sink 写入成功后推进。
- 线性 runner 在每次成功 Write 后立即冻结确认，逐条隔离、延迟提交与可恢复 DLQ 中断保留完整范围；多次写入存为 `sink_commit.writes`，最后一次 native 确认保留旧路径。提交前校验确认与记录数量/内容一致，不能从后续成功 token 推定早先失败已确认。
- Checkpoint 仅覆盖已确认写入或 durable DLQ 的记录。队列溢出使任务失败，普通排空不能清除缺口；重启从原 durable checkpoint 重放。真实保存、确认元数据或外部 ack 失败仍不越界。
- ClickHouse 的已知非 Nullable 列拒绝显式源 NULL，native/HTTP 均使用不重试的 schema 类；NULL 不会变为空串或零值。修复目标 schema 后先重启任务，再重放。
- 被过滤的记录可推进 checkpoint，因为它们是故意跳过的。
- 失败记录写入 DLQ，尽可能附带 `error_class` 分类。
- Transient 和 unknown 错误会重试；config/auth/schema/data/programming 错误快速失败进入 DLQ 或使操作失败。

## 尚未保证

- 跨 Sink 原子扇出尚未实现。
- Kafka 事务性精确一次尚未实现。
- S3/File 确定性对象清单尚未实现。

### 幂等路径的 WASM 准入（CH-C8 / C8.2）

依赖吸收重放的目标及 dependency 重算路径，要求插件实际入口具有显式、
已验证的确定性声明和完整 guest 限额。checkpoint reset/set、显式 DLQ replay
及重置 checkpoint 的 rollout 在副作用前准入；allow_unsafe 或
require_deterministic=false 无法绕过。已准入名称在 manager 生命周期内拒绝
不合规升级，插件文件/元数据保留原版本。合规限额变化绑定新实例，超限调用
整体失败并进入既有 DLQ 流程；修复后重启或显式重放。checkpoint 仍遵循
sink ACK/持久化 DLQ 边界，不新增 exactly-once 保证，也不证明任意代码确定性。
具体目标模式、source 实例边界与验证范围见 [Plugin ABI](plugin-abi-v1.md)。
