# ETL API v2 参考

## 可恢复提交

`POST /api/v2/pipelines` 在 `spec` 旁接受可选 `submission_key`（UUID v4）。
key 在当前 metadata 实例内唯一；JSON 对象键顺序不影响比对，数字表示保留。
同 key 同请求返回原 ID，不新增版本；同 key 不同请求返回 409 `submission_conflict`。
不同 key 仍可创建同名独立任务。有 key 的创建原子保存任务、版本与回执，状态为 stopped；
另一次 start 请求才声明运行意图。无 key 的旧客户端行为保持兼容。

启用配置加密时，新比对摘要也通过同一 SpecCipher 加密；比对与备份恢复保留原密钥。
摘要不作为鉴权凭据，也不在这些端点返回。

`POST /api/v2/submissions/lookup` body 为 `{ "submission_key": "<uuid-v4>" }`，
沿用 API token 鉴权；返回原 ID、名称、observed 状态、generation、保存与过期时间，
不返回 spec、凭据或内部比对 hash，key 不进入 URL。
回执有效期 7 天；过期或原任务已删除返回 410，保留原身份映射，旧重试不能静默重建。
未找到已提交回执返回 404 `submission_not_found`；存储读取失败返回 503，不当作未创建。
缺少原子回执能力的自定义 store 对有 key 请求明确拒绝。

响应未知时保留 key 并查询回执；已保存后只检查同 ID/generation 并按实际状态重试 start。
向导只在浏览器保存 key 与启动意图，保存失败阻止提交；明确选择新提交才换 key。
创建与启动分开，不改变 checkpointed at-least-once 数据语义。
备份 format 5 保留回执并兼容读取 1–4；备份/恢复前停止写入并保留密钥。
不承诺旧二进制读取 format 5。

## 认证
- 设置 `ETL_API_TOKEN` 来保护 ETL API 路由。
- 客户端通过 `X-API-Token: <token>` 或 `Authorization: Bearer <token>` 传递令牌。
- `GET /api/v2/health` 不需要认证，用于存活检查。

## Secret 字段

Connection 响应和线性/DAG pipeline spec 统一根据 connector descriptor 掩码 secret
字段，包括 JDBC/dbt/enricher/lookup DSN。Connection 返回 `******`；spec 保留旧的
首尾字符掩码格式（较长值）。更新已有 secret 时回传该
占位符会保留存储中的真实值。落盘加密使用同一 descriptor；显式非 secret 字段保持
可读。未声明字段采用旧字段名匹配兜底，并产生 WARN。

`secret_encryption` health 反映存量 connection/settings 明文检测结果。离线
`--check-secrets` 和可幂等重跑的 `--remediate-secrets` 用法见
[运维手册](./ops-runbook.md#11b-existing-plaintext-secrets)。

## 恢复失败的 Pipeline

启动时无法重建 runner 的持久化 pipeline 仍会出现在
`GET /api/v2/pipelines` 和 `GET /api/v2/pipelines/{id}` 中，状态为
`restore_failed`。`restore_error` 包含失败 `stage`、稳定 `code`、
`message`、可操作的 `remediation`、`previous_status` 与 `failed_at`。
对该 pipeline 执行 start/resume 会返回 HTTP `409` 及同一诊断，不再误报 `404`。

`GET /api/v2/health` 会返回 pipeline 级 `restore_failed`、总体
`degraded`、`restore_failed_count` 和 JSON 格式的 `pipeline_issues`。
修复 spec 或引用的 connection 后重启即可恢复；restore 状态更新不会重置
checkpoint。strict/non-strict 启动配置与处置流程见
[runtime-modes.md](./runtime-modes.md)。

## DLQ API

DLQ 列表追加 `total` / `total_known`，表示完整筛选范围的剩余行数，与当前页 `limit` / `offset` 无关。
计数失败或旧/自定义 backend 不提供时返回 `total_known:false`；不能用当前页数量或 0 代替未知。
补传部分失败仍可能返回已完成数量，例如 `{"replayed":19,"error":"..."}`；这 19 条同样计入
`dlq_replay_count`。操作后重新读取相同筛选范围的总数；服务端未报告的失败数量保持未知。
dry-run 的 `replayable` 表示“可补传”，不表示已经写入目标或已经完成补传。

死信记录包含 `error_class` 字段，表示运行时对失败原因的分类。当前分类包括 `transient`（瞬时错误）、`data`（数据错误）、`schema`（模式错误）、`auth`（认证错误）、`config`（配置错误）、`programming`（编程错误）和 `unknown`（未知错误）。重试策略使用相同的分类：transient 和 unknown 错误会重试，而 data/schema/auth/config/programming 错误会快速失败进入 DLQ 或直接使操作失败。

### 列出 DLQ 记录

新增 `row_id` 十进制字符串用于精确行定位，保留数字 `id` 兼容旧客户端。
可通过 `recovery_event_id`、`id`、`node_id`、`connection_name` 精确约束列表、
试运行、重放和删除范围；无效、空值或重复身份参数会被拒绝。
服务端恢复 UUID、关联字段、留存结果及故障边界见
[恢复追踪契约](./recovery-tracking.md)。
`GET /api/v2/dlq/{pipeline}`

查询参数：
- `limit`：最大返回记录数。默认 `100`。使用 `0` 表示无限制。
- `timestamp`：精确匹配 RFC3339Nano 格式的 DLQ 时间戳。
- `from`：包含此 RFC3339Nano 时间戳及之后的记录。
- `until`：包含此 RFC3339Nano 时间戳及之前的记录。
- `contains`：对序列化的失败记录负载进行子串匹配。
- `error_contains`：对 DLQ 错误字符串进行子串匹配。

SQL-backed DLQ 响应会包含稳定 `id`，用于按记录删除和重放。DAG DLQ 响应在失败记录带有节点上下文时还会包含 `dag_node`。新记录还会返回 `identity_context`：原始 source payload（合法 UTF-8 使用 `source_bytes`，否则以 `source_bytes_base64` 保存 base64）、原始主键声明、身份失败原因/缺列、冻结的 format-contract ID 与 before-image 状态、源/目标坐标、replay provenance/state 及认可 checkpoint。原始 payload 属于生产数据；该 API 必须启用认证并沿用数据访问控制。

示例：
```sh
curl -H "X-API-Token: $ETL_API_TOKEN" \
  'http://127.0.0.1:8001/api/v2/dlq/orders?limit=20'

curl -H "X-API-Token: $ETL_API_TOKEN" \
  'http://127.0.0.1:8001/api/v2/dlq/orders?contains=customer_id'

curl -H "X-API-Token: $ETL_API_TOKEN" \
  'http://127.0.0.1:8001/api/v2/dlq/orders?error_contains=Duplicate'
```

### 重放 DLQ 记录

`GET /api/v2/recovery-events?pipeline_id=<uuid>` 和
`GET /api/v2/recovery-events/<uuid>` 可在重启、死信移除及管道删除后查询结果。
试运行只记录身份预检结果，不写目标、不改变死信交付状态。
恢复结果落盘失败返回 `503 / recovery_metadata_unavailable`，保留 `sink_acked`
死信；重启后重试只完成清理。主动丢弃或 TTL/容量驱逐不会被记为重放成功。
`POST /api/v2/dlq/{pipeline}/replay`
`POST /api/v2/dlq/{pipeline}/{id}/replay`

重放使用与列表相同的查询参数。重放的记录会重新经过 Transform 链并写入配置的 Sink。metadata-PK pipeline 会先依据记录本身或冻结的 format contract 证明完整身份，并在 Transform 后再次校验；绝不会从当前 source 配置猜测历史键语义。不能证明的记录继续保持 `repair_required` 或 `quarantined`，并返回 HTTP `409` 以及结构化 `id`、`replay_state`、`reason`。

Sink 确认 replay 后，SQL-backed DLQ 行会先持久化为 `sink_acked`，再删除。若在该 replay checkpoint 前崩溃或落盘失败，下次可能再次写入（即公开的 at-least-once 边界）；若 checkpoint 已成功而进程崩溃或删除失败，下次只清理 DLQ，不再写 Sink。此 replay checkpoint 不推进 source checkpoint。

按 ID 端点用于确定性地重放单条记录，响应会包含 `{"replayed":1}` 这类结果反馈。线性 pipeline 支持 DLQ 重放。DAG pipeline 对包含 `dag_node` 的 DLQ 记录支持节点级重放：sink 节点失败会直接写回该 sink，transform 节点失败会从该 transform 重新执行并继续向下游路由。缺少 `dag_node` 的旧 DAG DLQ 记录会返回 HTTP `400` 和 `{"error":"...dag_node...","replayed":0}`，且不会删除 DLQ 记录。

示例：
```sh
curl -X POST -H "X-API-Token: $ETL_API_TOKEN" \
  'http://127.0.0.1:8001/api/v2/dlq/orders/replay?contains=9901'

curl -X POST -H "X-API-Token: $ETL_API_TOKEN" \
  'http://127.0.0.1:8001/api/v2/dlq/orders/123/replay'

curl -X POST -H "X-API-Token: $ETL_API_TOKEN" \
  'http://127.0.0.1:8001/api/v2/dlq/orders/replay?from=2026-06-06T00:00:00Z&until=2026-06-07T00:00:00Z'
```

### 修复单条 legacy 身份声明

`PUT /api/v2/dlq/{pipeline}/{id}/identity`

这是历史 metadata-PK DLQ 行的单条显式兼容门禁，仅适用于线性 sink 同时配置了 `pk_columns_from_metadata: true` 和静态 `pk_columns` 安全集合的情况。请求中的 `primary_key_columns` 必须与历史 Record 已保存的原始声明及目标静态集合都精确一致；服务端还会验证全部值，拒绝部分键、凭当前配置补造声明，以及所有 legacy 主键变更 UPDATE。修复成功后，完整 Key 与 `legacy_verified` provenance 会先持久化，之后才允许 replay；不提供批量或自动修复。

```sh
curl -X PUT -H "X-API-Token: $ETL_API_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"primary_key_columns":["tenant_id","id"]}' \
  'http://127.0.0.1:8001/api/v2/dlq/orders/123/identity'
```

### 删除 DLQ 记录
`DELETE /api/v2/dlq/{pipeline}`

删除使用与列表相同的查询参数。如果不提供选择性过滤条件，则删除该管道的整个 DLQ 文件。

示例：
```sh
curl -X DELETE -H "X-API-Token: $ETL_API_TOKEN" \
  'http://127.0.0.1:8001/api/v2/dlq/orders?error_contains=unknown%20column'

curl -X DELETE -H "X-API-Token: $ETL_API_TOKEN" \
  'http://127.0.0.1:8001/api/v2/dlq/orders'
```

## Checkpoint API

Pipeline 响应会暴露三个生命周期字段：`desired_state` 是持久化的操作意图
（`running`、`stopped` 或 `paused`），`observed_state` 是最后一次持久化的运行态，
`generation` 是 checkpoint fencing token。start/resume 会先持久化
`desired_state=running` 再打开 source；stop/pause 会先持久化静止意图再改变 runner。
若 desired state 持久化失败，请求返回非 2xx，runner 保持原状态。

pause/stop 会等待当前 generation 停止新读，并完成 sink ACK、持久化 DLQ/checkpoint
及资源关闭。等待时 `status=draining`；成功 HTTP 200 包含 `drained:true` 与
`generation`。API 最多等待 20 秒；HTTP 504 `pipeline_draining` 与 `drained:false`
表示尚未确认排空，应等待后重试同一操作。旧运行未静止前 start 和 checkpoint
变更仍被拒绝。HTTP 409 `pipeline_drain_failed` 表示运行失败，HTTP 500 表示
元数据保存失败。资源 Close 失败需修复资源并重启进程，保留 checkpoint/DLQ。
远端 worker 只有取消请求、没有排空证明时不能返回成功。

PUT、spec 导入、历史回滚和调度变更先准备候选，再排空旧运行并保存其运行历史。
当前配置、版本、generation 和 checkpoint reset/restore 在同一 SQL 事务中提交。
保存失败保留旧配置和位置，但旧运行可能已停止；读回状态后重试 start 或 update。
源坐标或逻辑分片归属变化会重置进入重放，仅变更 sink 保留源位置。候选通过明确
start 或其配置的 schedule 启动。

历史回滚恢复离开该版本时保存的位置，让切换后的记录重放到旧目标；不删除或复制
两端业务数据。需保留源日志、transform state 快照，并让 sink 吸收重复。快照缺失
或损坏返回 409 `cutover_checkpoint_unavailable`，不能使用新目标已经推进的位置。
私有快照上限 4 MiB，超限拒绝且不截断；沿用现有配置加密策略，不出现在公开
versions/diff/export 中。Migration 41 与 backup format 7 保留快照，兼容读取 1–6。
回滚二进制前保留原密钥及元数据备份，不承诺旧二进制读取新格式。

本地并行 stats 的 `shard_availability` 包含 generation、实际失败数/比例、阈值、
超阈值决定和 drain 超时标记。metrics 提供 `shard_generation`、
`unavailable_shards`、`unavailable_shard_ratio`、`max_unavailable_shard_ratio`、
`shard_threshold_exceeded`、`shard_drain_timed_out`，Prometheus 对应 `etl_*` gauge。
阈值内继续 running，但 health 为 degraded；超过阈值后物理状态保持 draining 至
Done，health 为 failed。告警使用同一 generation 和决定。部分失败的 batch 仍以
failed 结束，新代次清零这些事实。未启动分片显示 queued/unavailable=false。
关闭进程保留失败的 observed state，不覆盖成成功 stopped。

checkpoint `set` 与 `reset` 都是管理操作，只允许在 pipeline 已 stopped 或 paused
时执行。运行态调用返回 HTTP `409`、错误码 `pipeline_not_quiescent` 和处置建议。
成功操作会在同一事务中提升 `generation` 并修改 checkpoint；旧 generation 的在途
写入会被拒绝、记录日志并计入 `checkpoint_fenced_total`，绝不会借用新 token 重试。
交付语义仍是 at-least-once，sink 必须能够吸收 replay 重复。

### 设置 Kafka 重放 Offset
`POST /api/v2/pipelines/{pipeline}/checkpoint/set`

Kafka source 推荐使用结构化 checkpoint 请求，而不是手写内部 checkpoint JSON。`offset` 和 `replay_from_offsets` 表示“下次启动从这个 offset 开始读取”；OpenETL-Go 内部会保存 `offset-1`，因为 Kafka 在 sink 写入成功后提交的是下一条 offset。

示例：
```sh
curl -X POST -H "X-API-Token: $ETL_API_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"source":"kafka","topic":"debezium.orders","partition":0,"offset":42}' \
  'http://127.0.0.1:8001/api/v2/pipelines/orders/checkpoint/set'

curl -X POST -H "X-API-Token: $ETL_API_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"source":"kafka","topic":"debezium.orders","replay_from_offsets":{"0":42,"1":1000}}' \
  'http://127.0.0.1:8001/api/v2/pipelines/orders/checkpoint/set'
```

如果要直接设置已提交 offset，可使用 `{"mode":"last_committed","offsets":{"0":41}}`。旧的原始 checkpoint 形态 `{"position":{...}}` 仍然兼容。

### 重置 Source Checkpoint

`POST /api/v2/pipelines/{pipeline}/checkpoint/reset`

响应包含 `generation` 和 `reset_semantics`（`effect`、`external_boundary`、
`operator_action`）。reset 只修改 OpenETL 的持久化 checkpoint；下次启动位置取决于
source：

| Source | reset 后的下次启动边界 |
| --- | --- |
| `kafka` | 删除 OpenETL offset，但不会改变 broker consumer group offset 或 topic retention；需要更早重放时必须单独重置 consumer group。 |
| `mysql_cdc` | 重新发现当前 MySQL master position；这不是“从最旧 binlog 重放”。受控重放应使用 `checkpoint/set` 指定仍被保留的 file/position。 |
| `mysql_snapshot_cdc` | 删除 snapshot/CDC handoff 状态，重新执行完整 snapshot 后再进入 CDC；所有源行都可能再次投递。 |
| `postgres_cdc` | 删除 OpenETL 保存的 LSN，但 replication slot 与 WAL retention 仍是外部边界；reset 不会移动或重建 slot。 |

调用任一 checkpoint 管理端点前，先 stop 或 pause 并等待 pipeline 静止。系统不会自动
重置外部 broker group、replication slot 或数据库日志位置。

### 压缩文件 / 对象存储输出

`POST /api/v2/pipelines/{id}/output/compact`

把某个日期分区内「已提交」的数据对象合并成一个对象，并发布一条 compaction manifest 通过
`replaces` 退役被替换的 key。读取侧用 manifest 集合解析已提交视图（`CommittedObjectKeys`），
因此每行只可见一次；被替换的对象不会删除，整个操作可回滚。需要 `s3` / `file_sink` 且
`manifest: true`。

请求体（全部可选）：`day`、`min_objects`（默认 4）、`max_objects`（默认 32）、
`max_object_bytes`（默认 1 MiB）、`dry_run`。

响应：`groups[]`（`merged_key`、`manifest_key`、`replaced_keys`、`source_batch_ids`、`rows`、
`bytes_before`、`bytes_after`）以及总计与 `skipped_groups`。

配套的两个保证：

- **跨日重放去重**：内容相同的批次只会提交一次。跨日重放会在当天前缀下写入数据对象，但不再
  产生第二条 manifest，因此重复对象保持「未提交」（读侧不可见，可安全清理）。
- **可回滚压缩**：压缩从不删除数据，只改写「哪些对象算已提交」。

这不是湖仓事务：没有多对象原子提交、没有跨表快照隔离，也没有半途失败后的自动续跑（重跑即可，
压缩本身幂等）。

## 单表重同步（snapshot+CDC）

`POST /api/v2/pipelines/{pipeline}/resync`

只对**指定表**重新执行 snapshot 阶段，而不是重置整个 checkpoint 后重投所有表。

```sh
curl -X POST -H "X-API-Token: $ETL_API_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"tables":["orders"]}' \
  'http://127.0.0.1:8001/api/v2/pipelines/shop-sync/resync'
```

实现方式：每张表的 snapshot 游标本来就存在 checkpoint 里，端点只删除指定表的游标、
沿用现有 binlog 位点作为新的 snapshot handoff、并把 phase 改回 `snapshot`。未指定的表
保留自己的游标，下次启动不会重复投递。

| 项目 | 行为 |
| --- | --- |
| Source 类型 | 仅 `mysql_snapshot_cdc`；其他源没有按表快照游标（请用 `checkpoint/reset`）。 |
| Pipeline 状态 | 必须已静止（stopped/paused），否则返回 409 `pipeline_not_quiescent`。 |
| Sink | 必须能吸收重复投递（upsert / 业务键 / 版本列）。纯 insert sink 会产生重复行。 |
| 顺序 | 复用较旧的 binlog 位点作为 handoff，因此重读行的源序不会晚于实时 CDC 行。 |
| 表名 | 必须出现在 pipeline 的 `source.config.tables`（或 `table`）中，否则返回 400。 |

### 源端与目标端对账（数据校验）

`POST /api/v2/pipelines/{pipeline}/reconcile` 按需比较源库与目标库；同路径 `GET`
返回支持矩阵与限制说明。

```sh
curl -X POST -H "X-API-Token: $ETL_API_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"tables":["orders"],"deep":true,"buckets":16}' \
  'http://127.0.0.1:8001/api/v2/pipelines/shop-sync/reconcile'
```

每张表依次比较：行数 → 两端共有列的整表内容摘要（`deep:false` 可跳过）→ 若不一致且
该表有单一数值主键，则再做分桶摘要比较，定位是哪一段 key 漂移。

判定值：`match`、`count_mismatch`、`content_mismatch`、`schema_mismatch`、
`missing_target_table`、`unsupported`、`error`。每次响应都带 `limits`，明确它不是 exactly-once 证明。

MySQL → ClickHouse 的内容核验使用同一套 `sha256-prefix64-sum/v1` 方法与
`scalar-null-length-utf8-hex/v1` 编码，行级样例使用 `sha256/v1`；不直接比较 CRC32 与 sipHash64。
当前支持整数、VARCHAR/TEXT、精度不超过 38 且 scale 不超过 18 的兼容 DECIMAL、DATE，
以及 UTC 口径下不超过 6 位小数的 DATETIME。目标时间精度不能低于源端；JSON/BLOB、浮点、
TIMESTAMP、FixedString 和未经证明的类型/时区返回 `unsupported`，不会因两边行数相同而报告内容一致。

ClickHouse `source_order` 核验先检查真实 engine/version/delete 列契约，然后所有读取使用同一
`FINAL` 合并后排除 tombstone 的当前业务视图。计数、内容摘要、桶和样例均不统计物理历史版本。
每表追加 `source_read_mode` / `target_read_mode`、`digest_method` / `digest_encoding` /
`row_digest_method`、`content_compared` 和 `comparison_scope`：`full_table_digest` 表示整表摘要，
`count_only` 仅表示行数，`none` 表示尚无可用比较。行级差异仍为有界样例，不能替代全量逐字段对账。
`source_rows_known` / `target_rows_known` 为 false 时行数未知；客户端应显示未知，不把缺结果或查询失败显示为 0。
`deep:false` 下的 `match` 只说明行数一致；旧响应缺少这些字段时显示范围未知。

支持的组合（两端都需要 SQL 查询面）：

| Source | Sink |
| --- | --- |
| `mysql_batch`、`mysql_cdc`、`mysql_snapshot_cdc` | `mysql`、`doris`；`clickhouse` 按上方标量范围；`postgres` 当前仅行数 |
| `postgres_cdc` | `postgres` |

Kafka / 文件 / HTTP / 对象存储 / Elasticsearch 端没有 SQL 查询面，会带明确原因拒绝。
声明了 `transforms` 的 pipeline 也会被拒绝：对账比较的是源与目标原始列，转换后的字段
无法逐列对齐。

对账是只读的时间点比较，不锁源表；pipeline 运行中执行可能看到在途差异，需要决策级
结论时请在 checkpoint 静默后重跑。

## 插件元数据

发现已注册的插件及其基本能力。

```sh
curl -H "X-API-Token: $ETL_API_TOKEN" \
  'http://127.0.0.1:8001/api/v2/plugins'
```

响应包含旧版列表以及 `metadata`：

```json
{
  "sources": ["file", "mysql_cdc"],
  "sinks": ["file_sink", "clickhouse"],
  "transforms": ["identity", "lua"],
  "metadata": {
    "sources": {
      "mysql_cdc": {
        "required": ["host", "user", "database", "tables"],
        "capabilities": ["cdc", "checkpoint", "schema_descriptor_single_table"],
        "maturity": "production"
      }
    }
  }
}
```

## 插件试运行

对已安装的 transform 插件运行一条样例记录。多输出插件会在 `records`
中返回全部输出，并在 `output_count` 中返回数量；`record` 和 `output`
为兼容旧客户端保留第一条输出。

```sh
curl -X POST -H "X-API-Token: $ETL_API_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"name":"raw-parser","record":{"operation":"INSERT","data":{"id":1},"metadata":{"source":"ui","table":"sample"}}}' \
  'http://127.0.0.1:8001/api/v2/plugins/dry-run'
```

```json
{
  "name": "raw-parser",
  "kind": "transform",
  "filtered": false,
  "output_count": 2,
  "records": [
    {"operation": "INSERT", "data": {"id": 1, "idx": 1}, "metadata": {"source": "ui", "table": "sample"}},
    {"operation": "INSERT", "data": {"id": 1, "idx": 2}, "metadata": {"source": "ui", "table": "sample"}}
  ]
}
```

## AI 上下文与生成

AI 辅助 DAG 生成使用与 UI/YAML 相同的 connector descriptor、插件 schema、
组件文档和 validate/preflight 路径。它只生成普通 pipeline/DAG spec 草稿；
不会启动管道，也不能绕过人工确认。

```sh
curl -H "X-API-Token: $ETL_API_TOKEN" \
  'http://127.0.0.1:8001/api/v2/ai/context'
```

```sh
curl -X POST -H "X-API-Token: $ETL_API_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"prompt":"从 Kafka 读取 Debezium orders 并 upsert 到 MySQL ODS。"}' \
  'http://127.0.0.1:8001/api/v2/ai/generate'
```

生成响应包含 `yaml`、`context_pack_version`、`validation` 和 `review`。
应用并启动前需要处理或明确接受 `review.missing_fields`、
`review.risk_flags` 和 `review.requires_confirmation`。

## Spec 校验

校验 pipeline spec 而不创建运行时管道。

```sh
curl -X POST -H "X-API-Token: $ETL_API_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"spec":{"name":"example","source":{"type":"file","config":{}},"sink":{"type":"file_sink","config":{}}}}' \
  'http://127.0.0.1:8001/api/v2/specs/validate'
```

响应：

```json
{
  "valid": true,
  "warnings": [],
  "spec": {
    "name": "example",
    "batch_size": 1000,
    "checkpoint_interval_sec": 30,
    "backpressure_buffer": 100
  }
}
```

当 preflight 有足够上下文时，响应还会包含
`preflight.recommendations`：需要操作员审阅的配置补丁，例如
`sink.config.batch_mode=upsert`、`sink.config.pk_columns=["id"]`、
`sink.config.schema_drift=add_columns`、`transforms=[{type:type_convert,...}]`、
`sink.config.prefix=orders/`、`sink.config.key_column=id`、
`sink.config.auto_create_topic=true`、`batch_size=500` 或 `dlq.enable=true`。
Web 向导可以在创建前把这些补丁应用到草稿 spec。

显式多表 `mysql_snapshot_cdc -> clickhouse` 和 `mysql_cdc -> clickhouse` 直连路径返回
`preflight.tables`，逐表保留源/目标、实际主键、schema、权限与 DDL 预览。
CDC-only 的 `snapshot.kind=none`，不要求快照游标；不兼容目标在排空旧运行前阻断。
通用目标断连仍是 warning，该表保持 unknown；高级 transform/routing 不据此宣称已验证。

## 连接测试

构建并可选择性地打开一个 Source、Sink 或 Transform 配置，而不创建管道。

```sh
curl -X POST -H "X-API-Token: $ETL_API_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"kind":"source","type":"file","config":{"path":"/app/data/input/customers.jsonl","format":"json"},"open":true}' \
  'http://127.0.0.1:8001/api/v2/connections/test'
```

响应：

```json
{
  "ok": true,
  "kind": "source",
  "type": "file",
  "opened": true
}
```

## 保存连接上下文

读取保存连接，同时返回 descriptor、健康状态、推荐运行参数和尽力而为的 source/sink introspection。

```sh
curl -H "X-API-Token: $ETL_API_TOKEN" \
  'http://127.0.0.1:8001/api/v2/connections/file-source/context'
```

响应：

```json
{
  "connection": {
    "name": "file-source",
    "kind": "source",
    "type": "file",
    "last_status": "ok"
  },
  "recommendations": [
    {"field": "schedule.type", "value": "once"},
    {"field": "batch_size", "value": 1000},
    {"field": "checkpoint_interval_sec", "value": 30}
  ],
  "introspection": {
    "ok": true,
    "type": "file",
    "schema": [
      {"name": "id", "data_type": "string"},
      {"name": "name", "data_type": "string"}
    ],
    "sample": [
      {"operation": "INSERT", "data": {"id": "1", "name": "Alice"}}
    ]
  }
}
```

当前内置 adapter 覆盖 file/HTTP/demo 采样、MySQL/PostgreSQL 表和字段元数据、Kafka topic/partition 元数据，以及 MySQL、PostgreSQL、ClickHouse、Doris、Kafka、Elasticsearch/OpenSearch、File、S3/local-fallback sink 目标元数据。File/S3 context 会返回 `introspection.targets`，包含解析后的目录或 bucket、prefix、format、可写状态或 bucket 是否存在。Introspection 是控制面提示；真正的启动拦截仍由 `spec validate` 和 preflight 执行。

## Transform 试运行

在单条样本记录上执行 Transform 链，不启动管道。

```sh
curl -X POST -H "X-API-Token: $ETL_API_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"transforms":[{"type":"identity","config":{}}],"record":{"operation":"INSERT","data":{"id":1},"before":{},"metadata":{"source":"ui","table":"sample"}}}' \
  'http://127.0.0.1:8001/api/v2/transforms/dry-run'
```

响应：

```json
{
  "filtered": false,
  "output_count": 1,
  "record": {
    "operation": "INSERT",
    "data": {"id": 1}
  },
  "records": [
    {
      "operation": "INSERT",
      "data": {"id": 1}
    }
  ]
}
```

对于 `flat_map` / `udtf` 这类 `BatchTransform`，`records` 包含全部输出记录；`record` 为兼容旧调用保留第一条输出。记录级解析错误会以 `partial_error: true` 和 `errors` 返回，不会隐藏已经成功生成的输出。

## Spec 重载

从配置的 `etl.specsDir` 加载新的 pipeline spec，不替换已加载的管道。

```sh
curl -X POST -H "X-API-Token: $ETL_API_TOKEN" \
  'http://127.0.0.1:8001/api/v2/specs/reload'
```

响应：

```json
{
  "loaded": ["new-pipeline"],
  "skipped": {"existing.yaml": "pipeline existing already loaded"},
  "errors": {}
}
```

## 审计事件

返回持久化在当前 SQL storage backend 中的最近变更事件。可通过 `ETL_AUDIT_ENABLED=false`、`etl.audit.enabled: false` 或 `--audit-enabled=false` 禁用 audit 写入。

```sh
curl -H "X-API-Token: $ETL_API_TOKEN" \
  'http://127.0.0.1:8001/api/v2/audit?limit=50'
```

响应：

```json
{
  "events": [
    {
      "timestamp": "2026-06-07T00:00:00Z",
      "action": "specs.reload",
      "target": "./pipes",
      "method": "POST",
      "path": "/api/v2/specs/reload",
      "remote": "127.0.0.1:52100"
    }
  ]
}
```

### 当前运行与已保存核验

`GET /api/v2/pipelines/{id}/first-run` 返回当前 generation、该次运行读数/实际 sink 确认数、有界逐表观察和可为空的 DLQ 数。读完不等于交付；空快照分别显示目标未建、已建待核验或未知。进程重启后无法保留的观察返回未知。

`POST /api/v2/pipelines/{id}/reconcile` 原子保留最近有界摘要，持久化失败返回 503。`GET /api/v2/pipelines/{id}/reconcile/latest` 返回 `{pipeline_id, report}`，无历史时 report 为 null；沿用 API token 鉴权。

每个任务只保留最近一条，含表范围、计数/已知标记、判定、方法、schema 列、起止时间、generation/spec/connection/run 身份；不含 endpoint、凭据、业务样本、内容 digest 或数据库错误原文。并发旧结果不覆盖较新结果，删除任务同时删除摘要。

最近状态最长一分钟；观察到新读写/失败/DLQ 变化、新 generation、spec/连接变更或应用重启后显示历史。状态或连接不可读显示未知；未知不会显示当前成功。保存的 match 只描述当时的范围和时间，外部数据变化需要重验；两端不是同一事务快照。读取摘要只在三秒总预算内探测连接，不自动重跑内容对账。

Migration 40 增加 verification_summaries；portable backup format 6 保留摘要及回执并兼容 1–5。备份/恢复前停写并保留密钥，不承诺旧二进制读取 format 6。
