# Source retention 与 replay 恢复边界

本切片维持 at-least-once。sink ACK 后、metadata checkpoint commit 前崩溃会重投；
源日志保留由源管理员负责，OpenETL 不清理源日志，也不自动复制或删除业务表。
只有 sink ACK 或 durable DLQ 覆盖的范围才能提交 checkpoint；Kafka/WAL 外部 ACK
仍在 metadata Save 之后。日志已经永久消失时，报出缺口不等于恢复了历史事件。

## 保留设置与可观测范围

保留窗口至少覆盖最大停机时间、排空、故障修复和 replay 用时，再留容量余量。
数据库/broker 的实际配置是事实源，没有通用默认天数；应在运行前和恢复前保存
下列查询的时间、有效值、checkpoint 与最早可恢复位置。无权限或查不到时记为
**unknown**，不能据 pipeline running 或 metadata 有 checkpoint 推断日志仍在。

| 已有源 | 保留周期/容量由谁设置、如何查询 | 恢复检查和支持条件 |
| --- | --- | --- |
| MySQL CDC / snapshot+CDC | MySQL 管理员设置 `binlog_expire_logs_seconds`；`SHOW GLOBAL VARIABLES LIKE 'binlog_expire_logs_seconds'`、`SHOW BINARY LOGS`、`SHOW MASTER STATUS`（MySQL 8.0）读有效周期与文件/大小。`max_binlog_size` 是轮转大小，并非总保留容量；空间告警与强制 purge 由管理员管理。 | 默认 `cdc_on_binlog_purged: fail`。ERROR 1236 显示 `checkpoint.mysql_cdc.retention_gap`，停止重试旧位置；保留 `ErrBinlogPurged` 兼容 snapshot+CDC 的现有策略。恢复要求原 file/position 或 GTID 的历史仍在同一 lineage。显式 `resume_from_current` 会丢失缺口，`resnapshot` 不能恢复历史 DELETE；这两种旧策略不属于本切片的无缺口恢复证明。 |
| Kafka | broker/topic 管理员设置 `retention.ms`、`retention.bytes`、`cleanup.policy`；用 Kafka 自带 `kafka-configs.sh --bootstrap-server "$BROKER" --entity-type topics --entity-name "$TOPIC" --describe --all` 读 topic 的有效配置，用 `kafka-get-offsets.sh` 的 `--time -2` / `--time -1` 读每 partition 的 oldest / newest next-offset。工具版本和权限必须记录。 | durable checkpoint 存 last-offset，下一条是 last+1；允许 `[oldest,newest]`，newest 表示暂时无新消息。启动及已分配 partition 的 rebalance 检查范围，禁用 Sarama invalid-offset 自动 reset 与 auto-commit。越界/被删除的 partition 显示 `checkpoint.kafka.retention_gap`。compact topic 可能删除窗口内的旧事件，范围检查不能证明完整历史；完整 CDC replay 要求 retained delete log 和稳定 topic/partition 域。 |
| PostgreSQL CDC | DBA 管理 replication slot/WAL 与磁盘空间；`SHOW max_slot_wal_keep_size`、`SHOW wal_keep_size`，并查询 `SELECT slot_name,restart_lsn,confirmed_flush_lsn,wal_status FROM pg_replication_slots`（版本须支持相应列）。`max_slot_wal_keep_size=-1` 不限制 slot 保留容量，仍需空间告警；`wal_keep_size` 不保证 logical slot 有效。 | 恢复的 LSN 不能早于 slot restart/confirmed 位置，缺失 slot、不可用 WAL、显式 slot invalidation 显示 `checkpoint.postgres_cdc.retention_gap`。不能为旧 checkpoint 静默新建 slot。普通网络 EOF 保持可见断线错误，不能当作有限源完成。要求原 slot、publication、数据库位置域可恢复。 |
| 本地 CSV / JSONL | 文件管理方设置归档/删除时间与磁盘容量；用 `stat` 记录大小、保留策略和文件备份。runtime 不设置 TTL。 | 保留不可变前缀和全部未确认后缀，可追加。新 checkpoint 存绝对 byte cursor 及其前最多 4096 字节 SHA-256；CSV 保留 row cursor/headers。缺失文件、大小小于 cursor 或 cursor 附近改写显示 `checkpoint.file.retention_gap`；旧 row-only checkpoint 超出行数也失败。旧 checkpoint 没有 digest 时不能证明同长度替换；digest 也不是整文件身份/完整性证明。读期间改写/轮转及未确认后缀的外部删除不受保护，必须保留原文件。 |

Kafka 资源关闭在最后 durable checkpoint/ACK 后取消并等待消费会话结束，收取残留消费错误，
再关闭 consumer group 和其独立拥有的 client。消费错误保持可见，不能冒充资源关闭失败；
真正的 LeaveGroup/client 关闭错误仍使 drain 失败并保留 checkpoint/DLQ，重复 Close 保留同一错误。
`TestKafkaRetentionCloseAndReopenWire` 通过真实 Sarama/wire mock 核对错误、资源释放与重开；
真实 broker restart 仍由 mandatory `hack/e2e-debezium-mysql.sh` 验证。

错误码、`last_error` 和 `last_error_remediation` 经现有 pipeline stats/API/UI 诊断入口可见。
线性和 DAG runtime 把 retention gap 作为失败，不能以 EOF 成功或无限重试掩盖缺口。
已确认的更早安全范围仍可提交；缺口本身不能跨越 checkpoint 安全门。

## 业务键、版本与 sink 契约

| 模式 | 同批重投 / DLQ replay | 延迟旧版本和 DELETE |
| --- | --- | --- |
| MySQL `batch_mode: upsert`，真实唯一/主键与 `pk_columns` 一致 | 相同键和内容重复投递覆盖同一行。 | 普通 upsert 没有版本比较；v1 晚于 v3 到达会覆盖 v3，旧 INSERT 可以复活已 DELETE 的键。仅限源顺序与人工 replay 顺序能保证的路径；业务 `version` 列本身不提供保护。 |
| ClickHouse `version_mode: source_order`，稳定 `pk_columns`，`_version UInt64` / `_is_deleted UInt8`，`ReplacingMergeTree(_version,_is_deleted)` | HTTP/native 都重写原始源版本，以 `FINAL` 按键/版本/内容核对逻辑状态。物理行可能重复。 | 原始源顺序决定胜者，旧 replay 不能覆盖更新或复活 tombstone。同键同版本必须有相同 operation/content；保留 tombstone。`_version` 来自源位置，不来自业务 `version` 或到达时间。MySQL lineage、Kafka 同键 partition 必须稳定；RESET MASTER、PITR、topic 重建/partition 改变不保证可比较。 |
| ClickHouse 显式 `append` / `MergeTree` | 不吸收重复；fixture 验收要求 10 条 ACK 后崩溃，重启得到 20 条物理行。 | 仅 INSERT；UPDATE/DELETE 仍被拒绝。不能用去重查询或仅 count 相同冒称目标一致。 |
| content-addressed file sink | 同一日期前缀内的完全相同 batch 覆盖同名文件。 | 只作补充进程测试；batch 边界或日期变化可产生不同文件，不提供逐业务键版本保护。 |

MySQL binlog 的 durable cursor 可能落在已确认行的事务之前，重启仍会重复该行；
恢复对账必须包含全部未确认事件，不能为了消除重复而向前移动 checkpoint。
进程崩溃夹具在 Save 前核对 10 条真实 sink 写入及零失败，随后在父进程查询目标
键/版本/内容；仅到达 Save 或写入 durable DLQ 不构成 sink ACK 证据。
所有夹具事件和 DLQ identity 使用同一隔离目标表，checkpoint 保留到旧版本 replay
前后核对完成；失败对照使用不可达 sink，保持原记录表名和冻结身份。

保留 source metadata 和冻结的 DLQ identity；缺键、非法/溢出源位置以及不兼容
ClickHouse schema 保持原有拒绝行为。DLQ 成功只删除选定 ID，不推进源 checkpoint。
sink 写失败保留可重试行；保存 replay `sink_acked` 前崩溃可能重复写，保存后删除
失败的重试只清理。不能因为 DLQ 数量下降就断言业务状态正确。

## 可执行恢复步骤

先准备与原运行一致的 binary/version/source SHA、metadata 备份及原加密密钥。
备份使用现有 metadata 备份/恢复流程，保存到受控目录，禁止提交仓库或公开日志。
以下 API 命令沿用现有鉴权；`PIPELINE` 是已 URL 编码的 pipeline ID。

```sh
: "${API:?}" "${PIPELINE:?}" "${ETL_API_TOKEN:?}" "${RECOVERY_DIR:?}"
mkdir -p "$RECOVERY_DIR"
curl --fail-with-body -sS -X POST -H "X-API-Token: $ETL_API_TOKEN" \
  "$API/api/v2/pipelines/$PIPELINE/stop"
curl --fail-with-body -sS -H "X-API-Token: $ETL_API_TOKEN" \
  "$API/api/v2/pipelines/$PIPELINE" > "$RECOVERY_DIR/stopped.json"
curl --fail-with-body -sS -H "X-API-Token: $ETL_API_TOKEN" \
  "$API/api/v2/pipelines/$PIPELINE/checkpoint" > "$RECOVERY_DIR/checkpoint-before.json"
curl --fail-with-body -sS -H "X-API-Token: $ETL_API_TOKEN" \
  "$API/api/v2/dlq/$PIPELINE" > "$RECOVERY_DIR/dlq-before.json"
```

确认停止已排空；409 `pipeline_stopping` / drain 超时仍须保留 checkpoint/DLQ，
修复后重试 stop，不能直接 start/reset。保存源的有效保留设置和区间，核对当前位置。
缺失文件从同一不可变文件备份恢复，保留未确认后缀；数据库/broker 日志从管理员
证明属于原位置域的可恢复历史恢复。增加保留周期只能防止未来丢失，不能补回已经
purge 的日志。恢复完成后使用原 checkpoint 重启，禁止 reset/set 到最新位置。

```sh
curl --fail-with-body -sS -X POST -H "X-API-Token: $ETL_API_TOKEN" \
  "$API/api/v2/pipelines/$PIPELINE/start"
# 修复目标后明确选择一个 ID；保留原始响应，失败不能算成功。
: "${DLQ_ID:?}"
curl --fail-with-body -sS -X POST -H "X-API-Token: $ETL_API_TOKEN" \
  "$API/api/v2/dlq/$PIPELINE/$DLQ_ID/replay"
curl --fail-with-body -sS -H "X-API-Token: $ETL_API_TOKEN" \
  "$API/api/v2/dlq/$PIPELINE" > "$RECOVERY_DIR/dlq-after.json"
```

要证明 **replay 不推进 checkpoint**，在 replay 前再次 stop/drain，分别读取该 ID replay
前后 checkpoint；running 时正常 source 消费会独立推进 checkpoint。核对选定 ID 消失、
未选 ID 保留，保存按业务键排序的 `id,version,value`（实际项目列可替换）及 DELETE 残留。
MySQL 用 `SELECT id,version,value FROM target ORDER BY id`；ClickHouse source_order
用 `SELECT id,version,value FROM target FINAL ORDER BY id`；append 查询物理行，保留重复。
比较预期内容及源版本域，数量相等不足以证明恢复一致。

历史无法恢复时保持 failed，列出缺失位置/键与可能缺失的 DELETE。有界重新快照只在
已支持的 snapshot+CDC 路径中由管理员另行建立新目标/版本域，保留旧目标并核对删除
残留；不能把当前快照当作完整历史 replay，也不能自动删表。

## 场景与复现入口

从仓库根运行。先记录 `git rev-parse HEAD`、`go version`，真实外部测试还记录
MySQL/PostgreSQL/ClickHouse 版本。所有 fixture 使用隔离合成表；**禁止把 retention
测试连接到业务 MySQL**，它会修改全局 binlog TTL/auto-purge、轮转和 purge，并恢复原设置。

```sh
go test -race -count=1 ./internal/etl/source ./internal/etl/pipeline \
  ./internal/etl/orchestrator ./internal/etl/server -run 'Retention|ClosedSourceChannels|StreamingSource' -v
# 提供真实隔离服务的 MYSQL_DSN、POSTGRES_DSN、MYSQL_HOST/PORT/USER/PASSWORD/DATABASE、
# CLICKHOUSE_HOST/USER/PASSWORD，及可选 CLICKHOUSE_HTTP_PORT/CLICKHOUSE_NATIVE_PORT；不能把 skip 算作执行。
OPENETL_RETENTION_ISOLATED_MYSQL=1 go test -race -count=1 -tags=integration -timeout=12m \
  ./internal/etl/source ./internal/etl/server -run 'Retention|ClosedSourceChannels|StreamingSource' -v
```

| 场景 | 数据范围/入口 | 证明范围 |
| --- | --- | --- |
| 正常保留、追加、缺失、截断、同长度改写、恢复 | `TestFileRetentionRestartAndRecovery`：CSV/JSONL keys 1..3；`TestSourceRetentionMetadataBackends`：三 metadata store，恢复后 keys 1/2/3、versions 1/1/2 | 原 cursor 续读，失败可见且 metadata position 不变，恢复后内容一致。 |
| 正常 binlog 保留、重启 | `TestMySQLSourceLogRetentionIntegration`：100 稳定键，未确认 inserts 2..100、id=2 v2 update、id=3 delete | 原 binlog checkpoint 可恢复未确认事件。 |
| 真正时间过期 / 管理员强制 purge | 同测试：先轮转关闭 checkpoint 所在日志，再核对 TTL=1 秒/auto-purge 生效，有界轮询轮转触发的实际过期；另用 `PURGE BINARY LOGS TO`，不使用 RESET MASTER | `SHOW BINARY LOGS` 证明旧文件消失，缺口 keys 101/102 被明确记录，旧位置失败；无同域备份时不声称恢复历史。强制 purge 是容量清理的对照，不证明自动总容量策略。 |
| Kafka / WAL retained range、异步源终止 | `TestKafkaRetention*`（含 Sarama wire mock）/ `TestPostgresSlotRetentionGap` / `TestStreamingSourceRetentionAndNetworkEOFAreNotCompletion`、linear/DAG tests | 检查已知边界与错误传播；不声称实跑 Kafka TTL/WAL 容量失效。已有 connector 认证范围不变。 |
| sink ACK 后 checkpoint Save 前崩溃及重启 | `TestRetentionReplaySQLSinksIntegration`：10 keys，三 metadata × MySQL upsert / CH HTTP / CH native / CH append | OS 子进程退出 86；独立进程重启。目标 ACK 真实存在、旧 checkpoint 保留；按键/版本/内容核对。source 为确定性 fixture，不替代 live CDC 路径认证。 |
| v1/v2/v3、同版本重投、tombstone、延迟旧 DLQ | 同测试：id=1 update / id=2 delete，旧 v1 按 ID replay | 验收 CH source_order 保持 v3/删除、普通 MySQL upsert 的旧值覆盖与复活边界；append 物理重复且拒绝 DELETE。 |
| DLQ 成功/失败、ACK 保存前与删除前崩溃 | `TestRetentionDLQProcessRecoveryBackends` 及 SQL sink 测试：选定 ID、同 pipeline 未选 ID、另一 pipeline ID | 三 store 持久化，子进程重开；只删选定 ID，source checkpoint 不变；持久化 ACK 后使用无效 sink 配置证明 cleanup-only。 |

checkpoint 夹具写入合法时间戳，先读回数据库保存的真实基线。崩溃和 replay 前后严格核对
JSON 位置语义、job/source/pipeline/generation 与时间戳；PostgreSQL JSONB 的空格或键顺序
差异不表示推进，offset/身份/版本变化仍必须失败，并输出 before/after。file sink 恢复后的
源 offset 经现有 checkpoint envelope 解包核对；“不推进”比较仍核对整个位置及 sink receipt。

新增 Test gate job `source-retention-replay` 对隔离 MySQL 8.0/PostgreSQL 16/ClickHouse 24.3
执行整个真实矩阵并拒绝 skip，纳入原聚合 gate；原 connector/candidate/metadata 测试
全部保留。当前本地 Mac 容器因 Podman socket 不存在无法执行外部矩阵，SQLite 和
本地 runtime 测试与该限制分列在 LOOP implementation 证据中。精确 PR head 的全部
Actions success 由 verify 读回；本文件不是已认证/发布声明。
