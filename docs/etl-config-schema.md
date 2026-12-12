# ETL YAML Config Reference

Pipeline specs are YAML files under `pipes/` or the configured `etl.specsDir`. They express OpenETL-Go's core model: lightweight self-hosted `Source -> Transform -> Sink` pipelines for data synchronization, cleansing, and aggregation. Environment variables are expanded before parsing with `${VAR}` or `${VAR:-default}`.

The config surface should serve common CDC/ETL paths, checkpoints, DLQ, idempotent writes, and lightweight aggregation. Full stream-processing semantics such as arbitrary keyed state, timers, SQL planners, and savepoints are outside the current production target. See [product positioning](./positioning.md).

## Top-Level Spec

```yaml
name: example-pipeline
allow_unsafe: false
source:
  type: file
  connection: saved-source
  config: {}
transforms:
  - type: identity
    connection: saved-transform
    config: {}
sink:
  type: file_sink
  connection: saved-sink
  config: {}
schedule:
  type: once
batch_size: 1000
checkpoint_interval_sec: 30
backpressure_buffer: 100
parallelism:
  max_unavailable_shard_ratio: 0 # finite [0,1); local shards, default zero tolerance
  sharding:
    strategy: pk_mod
    key: id
    logical_shards: 16
  execution:
    max_active_shards: 4
retry:
  max_attempts: 3
  initial_interval_ms: 1000
  max_interval_ms: 30000
restart_policy:
  mode: on-failure
  max_restarts: 5
  initial_delay_ms: 1000
  max_delay_ms: 30000
  backoff_multiplier: 2
dlq:
  enable: true
```

| Field | Required | Description |
| --- | --- | --- |
| `name` | yes | Unique pipeline name. Duplicate runtime creates return `409`; duplicate files are skipped. |
| `allow_unsafe` | no | Explicit opt-in for a CDC/stream source writing to a non-idempotent `file_sink`/`s3` target. Default `false`; use only when duplicate handling and replay boundaries are documented and tested. |
| `source.type` | yes unless `source.connection` is set | Registered source plugin name. If omitted with `connection`, it is inferred from the saved connection. |
| `source.connection` / `source.connection_ref` | no | Saved connection catalog entry to use as the base source config. Inline `source.config` overrides fields from the saved connection. |
| `source.config` | no | Source-specific settings. Defaults to `{}`. |
| `source.config.schema_contract` / `sink.config.schema_contract` | no | Opt-in additive-only schema contract (CH-C2). `"enforce"` freezes the source column set on the next successful spec validation; later preflight compares live schema against the stored contract — added columns pass with a warning, removed columns / renames / incompatible type changes block validation with an explainable diff and remediation. Requires a SQL storage backend (sqlite/mysql/postgresql). |
| `transforms` | no | Ordered transform chain. Omit for no transforms. Each transform can also use `connection` / `connection_ref`. |
| `sink.type` | yes unless `sink.connection` is set | Registered sink plugin name. If omitted with `connection`, it is inferred from the saved connection. |
| `sink.connection` / `sink.connection_ref` | no | Saved connection catalog entry to use as the base sink config. Inline `sink.config` overrides fields from the saved connection. |
| `sink.config` | no | Sink-specific settings. Defaults to `{}`. |
| `schedule.type` | no | Trigger type. If omitted, the source `default_schedule` is applied. Built-in CDC/stream sources (`mysql_cdc`, `postgres_cdc`, `mysql_snapshot_cdc`, `kafka`) currently support only `streaming`; batch/pull sources (`mysql_batch`, `file`, `http`) support `once`, `cron`, `periodic`, and `dependency`. `spec validate` rejects schedule types outside the source descriptor's `supported_schedules`. |
| `schedule.cron` | for `cron` | Cron expression used when `schedule.type: cron`. |
| `schedule.interval_sec` | for `periodic` | Positive interval in seconds used when `schedule.type: periodic`. |
| `schedule.depends_on` | for `dependency` | Upstream pipeline names that trigger this pipeline after completion. |
| `batch_size` | no | Sink flush size. Default `1000`. |
| `checkpoint_interval_sec` | no | Reserved interval setting; checkpoints currently advance after successful writes. Default `30`. |
| `backpressure_buffer` | no | Internal record channel size. Default `100`. |
| `parallelism` | no | Optional sharding and runtime concurrency. New specs should use `parallelism.sharding.logical_shards` for stable data ownership and `parallelism.execution.max_active_shards` for current process concurrency. Legacy `parallelism.count`, `shard_strategy`, `shard_key`, and `shard_total` are still accepted and mapped for compatibility. |
| `retry` | no | Retry policy. Defaults shown above. This is **record-level write retry**: it re-attempts a failed batch write inside the running pipeline and does not restart the process. |
| `restart_policy` | no | Automatic pipeline restart when the pipeline fails (fail-stop). `mode` is `never` (default — omit the key entirely for this), `on-failure`, or `always`; `max_restarts` limits attempts; `initial_delay_ms`/`max_delay_ms`/`backoff_multiplier` control exponential restart backoff. Restarts resume from the durable checkpoint, so the last in-flight batch may be re-delivered (at-least-once) — pair with idempotent sinks (upsert/ReplacingMergeTree). This is process-level recovery and is distinct from `retry`. Since v0.2.13 the wizard and DAG Designer preserve and configure this field. |
| `dlq.enable` | no | Deprecated and ignored. DLQ is always enabled at runtime: failed records are persisted to the control-plane SQL storage backend so they can never be dropped silently. `false` is accepted for backward compatibility and produces a validation warning. |
| `dlq.sink` | no | Deprecated and ignored. It was never wired to the DLQ writer; DLQ rows live in the configured SQL storage backend. Setting it produces a validation warning. |
| `table_mapping` | no | Pipeline-level source→target table rename applied before transforms. Used for multi-table A→B sync. |

### Table mapping (multi-table A→B)

Pipeline-level `table_mapping` rewrites `record.metadata.table` before transforms and preserves the original name in `data._source_table` (and `data._source_database` when present). Leave `sink.config.table` empty so each mapped table routes dynamically.

```yaml
name: multi-table-map-to-mysql
source:
  type: mysql_snapshot_cdc
  config:
    database: src_db
    tables: [customers, products]
    pk_column: id
table_mapping:
  template: "ods_{source_table}"
  # or:
  # rules:
  #   customers: ods_customers
  #   products: ods_products
  # regex:
  #   - {pattern: "^(.*)$", replacement: "ods_$1"}
sink:
  type: mysql
  config:
    database: tgt_db
    # table omitted → Metadata.Table after mapping
    batch_mode: upsert
    pk_columns: [id]
    auto_create: true
    schema_drift: add_columns
```

| Field | Required | Description |
| --- | --- | --- |
| `table_mapping.template` | no | Default target template when no rule matches. Supports `{source_table}`, `{source_db}`, `{table}`, `{db}`. |
| `table_mapping.rules` | no | Glob map of source pattern → target (target may use the same template tokens). Prefers `db.table` keys when metadata.database is set. |
| `table_mapping.regex` | no | List of `{pattern, replacement}` regex rewrites. |

Evidence: `hack/e2e-multi-table-map.sh`, `hack/e2e-mysql-cdc-wide.sh`.

### Parallelism

```yaml
parallelism:
  sharding:
    strategy: pk_mod        # pk_mod, id_range, hash_modulo, round_robin, partition, table
    key: id                 # field/key used by hash or PK strategies
    logical_shards: 16      # stable shard namespace, also used in checkpoint keys
  execution:
    max_active_shards: 4    # standalone in-process concurrency
    transform_workers: 1    # batch-local workers for stateless per-record transforms
    sink_concurrency: 1     # max concurrent sink writes across standalone shard runners
```

`parallelism.execution.source_concurrency` is still parsed for forward
compatibility but is not active in the current runner. Use
`parallelism.sharding.logical_shards` and
`parallelism.execution.max_active_shards` for source-side parallelism.

`parallelism.max_unavailable_shard_ratio` applies to standalone local shards.
Only actual failures in the current generation count; queued, completed and
actively paused/stopped shards do not. With four shards and a ratio of `0.5`,
two unavailable shards continue with degraded health; three stop new shard work
and drain in-flight sink/DLQ/checkpoint work. Failed shards make a batch result
incomplete even below the threshold, so it ends failed. Repair and restart from
retained checkpoints; sinks must absorb replay. Threshold drain has a 35-second
wait budget and remains active/failed if resources have not closed. Remote
worker drain is unproven; nonzero tolerance is rejected in distributed mode.

Legacy form remains valid:

```yaml
parallelism:
  count: 4
  shard_strategy: id_range
  shard_key: id
  shard_total: 0
```

### DAG Execution Workers

DAG specs use the top-level `execution` block instead of linear `parallelism.execution`:

```yaml
execution:
  workers: 4
  batch_size: 1000
  backpressure_buffer: 200
```

`execution.workers` parallelizes DAG route/transform work for records that have already been read from source nodes. Sink batching, sink writes, and checkpoint advancement still pass through a single ordered aggregator, so checkpoints advance in source record order and retain at-least-once semantics. The default is `1`, which preserves the previous single-router behavior.

### Reusing Saved Connections

Connections saved through `GET/POST /api/v2/connections` can be referenced by linear pipeline endpoints and DAG nodes:

```yaml
source:
  connection: orders-mysql
  config:
    table: orders
sink:
  connection_ref: warehouse-clickhouse
  config:
    table: orders_wide
```

The saved connection supplies `kind`, `type`, and base `config`. The pipeline endpoint must use a connection with the matching kind (`source`, `sink`, or `transform`). Inline `config` wins over saved config, so shared credentials can live in the catalog while per-pipeline fields such as `table`, `topic`, or `query` remain in the spec.

### Connection field scope

Connection Catalog entries should store **connection-scope** fields only. Pipeline endpoints own **behavior-scope** fields.

| Scope | Lives in | Typical fields |
| --- | --- | --- |
| `connection` | Connection Catalog | `host`, `port`, `user`, `password`, `database`, `brokers`, `endpoint`, `bucket`, `access_key`, `secret_key`, TLS/SASL credentials |
| `behavior` | pipeline `source.config` / `sink.config` | `table`, `tables`, `topic`, `query`, `batch_mode`, `pk_columns`, `pre_write`, `schema_drift`, `ddl_policy`, `format`, `partition`, `increment_columns` |

Descriptor and `/api/v2/plugins/schema` fields expose `scope: connection|behavior`. The UI Connection Catalog form filters to connection-scope fields; wizard/DAG forms show behavior-only fields when a saved connection is selected.

Legacy connections that still store behavior fields continue to merge for one compatibility window, but `POST /api/v2/specs/validate` emits a deprecation warning asking operators to move those fields into the endpoint config.


### Post-Commit Trigger (dependency schedule)

For the common warehouse pattern "after CDC lands into ODS, recompute an aggregate table", use `schedule.type: dependency`. The downstream pipeline is triggered once each time the upstream pipeline completes a run.

```yaml
# 1) Upstream: CDC continuously lands rows into MySQL ODS
name: cdc-orders-to-ods
source:
  type: mysql_cdc
  config: {host: mysql, user: sync, password: "${MYSQL_PASSWORD}", database: src, server_id: 100}
sink:
  type: mysql
  config: {host: mysql, user: sync, password: "${MYSQL_PASSWORD}", database: ods, table: orders, batch_mode: upsert, pk_columns: [id]}
schedule: {type: streaming}

# 2) Downstream: recompute daily issue_count whenever the upstream CDC run finishes
name: recompute-issue-count
source:
  type: mysql_batch
  config: {host: mysql, user: sync, password: "${MYSQL_PASSWORD}", database: ods, table: orders, query: "SELECT dt, COUNT(*) AS issue_count FROM orders GROUP BY dt"}
sink:
  type: mysql
  config:
    host: mysql
    user: sync
    password: "${MYSQL_PASSWORD}"
    database: dws
    table: issue_count_daily
    batch_mode: upsert
    pk_columns: [dt]
    pre_write: {action: delete, condition: "dt IN (SELECT DISTINCT dt FROM ods.orders WHERE updated_at >= NOW() - INTERVAL 1 DAY)"}
schedule:
  type: dependency
  depends_on: [cdc-orders-to-ods]
```

Notes:
- The downstream re-computation runs every time the upstream finishes a run, so the downstream sink MUST be idempotent — `batch_mode: upsert` with stable `pk_columns`, or `pre_write: {action: delete, condition: ...}` to scope a delete-then-rewrite. `spec validate` warns when a dependency-scheduled pipeline targets an append-only sink (kafka/file/s3) or a relational sink in non-upsert mode.
- This scheme replaces sink-side post-commit hooks (`hooks.on_batch_written`); the pipeline model stays single-direction `source -> transform -> sink`.

## Sources

### `file`

```yaml
source:
  type: file
  config:
    path: /app/data/input/customers.jsonl
    format: json
    delimiter: ","
    has_header: true
```

| Field | Required | Default | Description |
| --- | --- | --- | --- |
| `path` | yes | | File path inside the container. Mount input files under `/app/data/input` for Docker deployments. |
| `format` | no | `csv` | `json` (JSON Lines) or `csv`. |
| `delimiter` | no | `,` | CSV delimiter. |
| `has_header` | no | `true` | Whether CSV first row contains column names. |
| `schema` | no | | Optional preflight-only schema hint, as `[{name,data_type,nullable}]` or `{field: type}`. |
| `sample` | no | | Optional preflight-only sample record used to infer schema when the file path is not readable during validation. |

### `http`

```yaml
source:
  type: http
  config:
    url: http://fixture:8080/items
    method: GET
    headers:
      X-API-Key: ${HTTP_API_KEY}
    pagination: page
    page_param: page
    size_param: size
    page_size: 100
    max_pages: 10
    result_key: data
    auth_token: ${HTTP_BEARER_TOKEN}
```

| Field | Required | Default | Description |
| --- | --- | --- | --- |
| `url` | yes | | Base URL. |
| `method` | no | `GET` | HTTP method. |
| `headers` | no | | Request headers map. |
| `pagination` | no | | `page` or empty. |
| `page_param` | no | | Page query parameter name. |
| `size_param` | no | | Page size query parameter name. |
| `page_size` | no | `100` | Page size. |
| `max_pages` | no | `100` | Maximum pages to read. |
| `result_key` | no | auto | JSON array key. Auto-detects `data`, `items`, `results`. |
| `auth_token` | no | | Bearer token (**secret**). Prefer env interpolation. |
| `schema` | no | | Optional preflight-only schema hint, as `[{name,data_type,nullable}]` or `{field: type}`. |
| `sample` | no | | Optional preflight-only sample response record used to infer schema without calling the remote API. |

### `mysql_batch`

```yaml
source:
  type: mysql_batch
  config:
    host: mysql
    port: 3306
    user: sync_user
    password: ${MYSQL_PASSWORD}
    database: app
    table: customers
    pk_column: id
    limit: 5000
    columns: [id, name, email]
```

| Field | Required | Default | Description |
| --- | --- | --- | --- |
| `host` | yes | | MySQL host. |
| `port` | no | `3306` | MySQL port. |
| `user` | yes | | MySQL user. |
| `password` | no | | MySQL password (**secret**). |
| `database` | yes | | Source database. |
| `table` | yes | | Source table. |
| `pk_column` | no | `id` | Primary key column for pagination. |
| `limit` | no | `5000` | Rows per query page. |
| `columns` | no | `*` | Specific columns to SELECT. |

### `mysql_cdc`

```yaml
source:
  type: mysql_cdc
  config:
    host: mysql
    port: 3306
    user: sync_user
    password: ${MYSQL_PASSWORD}
    database: app
    tables: [customers, orders]
    server_id: 1001
```

| Field | Required | Default | Description |
| --- | --- | --- | --- |
| `host` | yes | | MySQL host. |
| `port` | no | `3306` | MySQL port. |
| `user` | yes | | MySQL user. |
| `password` | no | | MySQL password (**secret**). |
| `database` | yes | | Source database. |
| `tables` | yes | | Array of table names to watch. |
| `server_id` | no | `1001` | Unique replication server ID. |
| `enable_gtid` | no | `false` | Enable GTID-based replication. |
| `server_id_base` | no | | Base replication server ID used with sharding. |
| `shard_index` | no | | Shard index for table partitioning. |
| `shard_total` | no | | Total shard count for table partitioning. |
| `start_from` | no | | CDC start point: `timestamp`, `binlog:<file>:<pos>`, or `gtid:<set>`. |
| `cdc_on_binlog_purged` | no | `fail` | Recovery when the checkpointed binlog file no longer exists on MySQL (ERROR 1236). `fail` stops and surfaces the error. `resume_from_current` continues at the current master coordinate and **drops all changes in the gap**. `resnapshot` (`mysql_snapshot_cdc` only) resumes the snapshot from durable per-table cursors, captures a new handoff, and re-enters CDC. If purge was caused by `RESET MASTER`, PITR, or a source switch that moves coordinates backwards, ClickHouse `source_order` users must rebuild/switch the target version domain first; resnapshot does not make different binlog lineages comparable. |

Requires MySQL binlog `ROW` format and `FULL` row image.

For `mysql_cdc` and `mysql_snapshot_cdc`, configured database/table names are literal,
complete identifiers: `orders` does not select `orders_archive`; `*` selects tables
within the configured database. DDL uses the same source table scope and retains
the existing sink `ddl_policy`. A single DDL statement touching both selected and
unselected tables blocks with a source error; split it into separate statements.
This filter does not delete previously captured DLQ rows or reset checkpoints.

### `mysql_snapshot_cdc`

```yaml
source:
  type: mysql_snapshot_cdc
  config:
    host: mysql
    port: 3306
    user: sync_user
    password: ${MYSQL_PASSWORD}
    database: app
    table: customers
    pk_column: id
    limit: 1000
    server_id: 1101
```

| Field | Required | Default | Description |
| --- | --- | --- | --- |
| `host` | yes | | MySQL host. |
| `port` | no | `3306` | MySQL port. |
| `user` | yes | | MySQL user. |
| `password` | no | | MySQL password (**secret**). |
| `database` | yes | | Source database. |
| `table` | no | | Source table (singular). Required when `tables` is not set. |
| `tables` | no | | Source tables for multi-table/whole-database snapshot+CDC. Use `["*"]` to snapshot every base table in `database`. Required when `table` is not set. |
| `pk_column` | no | `id` | Fallback primary key column for snapshot pagination, applied to every table that does not override it via `pk_columns` and does not expose a single-column PRIMARY KEY. If a table lacks this column, it is auto-detected instead of failing. |
| `pk_columns` | no | | Per-table primary key overrides, e.g. `{orders: order_id, users: user_no}`. Takes precedence over `pk_column` and auto-detection. |
| `skip_no_pk_tables` | no | `false` | Skip snapshot for explicitly-listed tables that have no usable snapshot key (keyless tables) instead of failing. Whole-database snapshots (`tables: ["*"]`) always skip such tables with a warning; those tables are still streamed via CDC. |
| `no_pk_snapshot` | no | `skip` | How to snapshot tables with **no usable primary key**. `skip` leaves their existing rows unsynced (CDC only, the historical behaviour). `hash` streams the table and writes a synthetic `_row_hash` content key so the snapshot is idempotent; it requires a sink with `pk_columns_from_metadata: true` (validated at spec load) and collapses rows whose column values are identical. |
| `limit` | no | `1000` | Rows per snapshot query page. |
| `server_id` | no | `1101` | Unique replication server ID. |
| `server_id_base` | no | | Base replication server ID used with sharding. |
| `consistent_snapshot_lock` | no | `true` | Use table locks for consistent snapshot capture. |
| `shard_index` | no | | Shard index for snapshot partitioning. |
| `shard_total` | no | | Total shard count for snapshot partitioning. |

Snapshots by primary-key chunks, captures a binlog handoff before the consistent read, then switches to CDC. Checkpoints survive crash during both phases. Every snapshot record carries `snapshot_handoff_file` / `snapshot_handoff_pos`; ClickHouse source ordering uses that boundary even when the pagination key is text.

Snapshot cursor resolution order per table: explicit `pk_columns` override > `pk_column` fallback (when the column exists on the table) > auto-detected single-column PRIMARY KEY > auto-detected composite PRIMARY KEY. Composite keys are supported since v0.2.13 when **every** key column is `NOT NULL` and of an orderable type (integer family, `CHAR`/`VARCHAR`, `BINARY`/`VARBINARY`, `DATE`/`DATETIME`/`TIMESTAMP`); such tables page with a row-value comparison cursor (`WHERE (a, b) > (?, ?) ORDER BY a, b LIMIT n`, walking the joint index) and snapshot records carry the full composite key in `PrimaryKeyColumns` plus a JSON-object `Metadata.Key` (same format as CDC records, so metadata-driven sinks like ClickHouse `pk_columns_from_metadata` auto-create `ORDER BY (a, b)` tables and merge versions without any extra config). Composite keys do not participate in `shard_*` MOD sharding — a sharded pipeline snapshots composite-key tables unsharded (INFO log). A composite PK containing nullable or non-orderable columns (e.g. `DECIMAL`, `FLOAT`, `TEXT`, `BLOB`, `JSON`, `ENUM`, `SET`) falls back to skip-with-warning, same as a keyless table.

For whole-database snapshots, set `tables: ["*"]` and omit `pk_column`: each table's snapshot cursor is derived from its own PRIMARY KEY (auto-detected from `information_schema`; single-column or composite), so heterogeneous-PK databases no longer require a single global key. Integer keys page with a numeric cursor (and optional `shard_*` hashing); non-integer orderable keys (e.g. `VARCHAR`, `DATETIME`) page with a lexicographic string cursor; orderable composite keys page with the row-value cursor above. Tables without a usable key are skipped during the historical snapshot but still captured by the CDC phase.

**Keyless tables (`no_pk_snapshot: hash`)**: with `hash`, a table that has no usable primary key is no longer skipped. The snapshot streams the table inside the consistent snapshot transaction and synthesises `_row_hash` = sha256 over the row's sorted column values (NULL hashed distinctly from `''`). The key is delivered through `Metadata.PrimaryKeyColumns` / `Metadata.Key`, so a sink with `pk_columns_from_metadata: true` upserts on it and a re-snapshot (or a restart mid-table) is idempotent. Trade-offs, all deliberate: two rows with identical column values collapse into one; the scan is not resumable, so an interrupted table restarts from its first row (correct, because the write is idempotent); and the read holds the snapshot transaction's undo log for the duration of the table. A pipeline using `hash` without `sink.config.pk_columns_from_metadata: true` fails spec validation.

**Visibility**: `spec validate` / preflight reports a `snapshot_coverage` field issue for `mysql_snapshot_cdc` sources, listing the per-table snapshot plan (`numeric` / `ordered` / `composite` / `row_hash` cursors) and the skipped-table list (with a `snapshot-coverage` warning per skipped table, plus a `no_pk_snapshot: hash` recommendation) so existing-data gaps are visible before the pipeline starts, not only in runtime logs.

Schema preflight for `mysql_cdc` / `mysql_snapshot_cdc` treats a list with more than one table, or `tables: ["*"]`, as a multi-table contract. For explicit unqualified `mysql_snapshot_cdc` tables to ClickHouse without transforms/table_mapping, `preflight.tables` reports each actual source/target, runtime-resolved snapshot key/coverage, sink keys, source-order version/delete columns, target schema status and read-only DDL preview. It checks source SELECT access, existing target schema/nullability/engine, complete ORDER BY keys, INSERT grants and CREATE TABLE grants for absent auto-created targets. Targets that collide block startup. Generic sink outages retain warnings and per-table `unknown`; a ping alone never certifies a table. Advanced transforms/mappings, wildcard scope and row-hash identity remain explicitly unverified. Other multi-table paths retain the partial-warning contract; a fixed target is blocked unless explicit filtering/schema normalization makes consolidation intentional.

### `kafka`

```yaml
source:
  type: kafka
  config:
    brokers: [redpanda:9092]
    topic: events
    group_id: openetl-go
    format: json
    key_column: key
    value_column: payload
    # Optional consumer fetch tuning (Sarama defaults shown):
    # fetch_min_bytes: 1
    # fetch_max_bytes: 1048576
    # fetch_max_wait_ms: 500
    # channel_buffer_size: 256
    # max_processing_time_ms: 100
    # max_open_requests: 5
```

| Field | Required | Default | Description |
| --- | --- | --- | --- |
| `brokers` | yes | `["localhost:9092"]` | Kafka broker addresses. |
| `topic` | yes | | Kafka topic to consume. |
| `group_id` | no | `etl-consumer` | Consumer group ID. All logical shards of a pipeline share this group so Kafka assigns partitions across shards. |
| `topic_partitions` | no | | Optional static partition-count hint for offline validate when brokers are unreachable. When `logical_shards > topic_partitions`, validate warns excess shards will idle. Prefer preflight live metadata in production; recommended `logical_shards` equals topic partition count. |
| `key_column` | no | | Column name for message key. |
| `value_column` | no | | Column name for raw message value. |
| `initial_offset` | no | `newest` | Initial consumer offset when no committed offset exists: `oldest` or `newest`. |
| `format` | no | `json` | Message format: `json` (flat object), `envelope` (Debezium or OpenETL before/after envelope), or `canal_json`. Canal `pkNames` is the authoritative complete-key declaration; UPDATE uses the registered `kafka.canal_json/v1` rule to fill only unchanged key columns omitted from an explicit `old` object. Missing/partial/conflicting identity fails before a metadata-PK sink. OpenETL envelopes carry `primary_key_columns`; schemaful/schemaless JSON-object Kafka keys are recognized for Debezium paths. |
| `on_parse_error` | no | `raw` | Parse-failure policy: `raw` (payload under value, legacy append behavior), `skip` (explicitly drop), or `dlq`. `dlq` emits a positioned rejected record; the runner persists it before checkpoint/consumer-group acknowledgement, and a DLQ failure blocks checkpoint progress. Identity failures cannot be bypassed with `raw`. |
| `tombstone_policy` | no | `delete` | Nil-value (log-compaction tombstone): `delete` (emit OpDelete) or `skip`. |
| `expand_key_json` | no | `false` | Unfold a JSON-object message key into `__key_<col>` virtual columns. |
| `sasl_user` | no | | SASL username. |
| `sasl_password` | no | | SASL password (**secret**). |
| `sasl_mechanism` | no | `PLAIN` | SASL mechanism: `PLAIN`, `SCRAM-SHA-256`, or `SCRAM-SHA-512`. |
| `tls` | no | `false` | Enable TLS for the Kafka connection. |
| `tls_skip_verify` | no | `false` | Skip TLS certificate verification. |
| `fetch_min_bytes` | no | `1` | Minimum bytes returned by each Kafka fetch request (`Consumer.Fetch.Min`). Raise for higher throughput on busy topics; keep low for lower latency. |
| `fetch_max_bytes` | no | `1048576` | Default maximum bytes returned by each Kafka fetch request (`Consumer.Fetch.Default`, 1MB). Raise for high-throughput CDC. |
| `fetch_max_wait_ms` | no | `500` | Maximum time the broker waits for `fetch_min_bytes` before returning (`Consumer.MaxWaitTime`, milliseconds). |
| `channel_buffer_size` | no | `256` | Internal consumer channel buffer size (`ChannelBufferSize`). Larger values improve throughput under bursty load. |
| `max_processing_time_ms` | no | `100` | Maximum time to process a single message before the consumer session is considered stuck (`Consumer.MaxProcessingTime`, milliseconds). Raise when sink writes are slow. |
| `max_open_requests` | no | `5` | Maximum outstanding requests per broker connection (`Net.MaxOpenRequests`). |
| `schema` | no | | Optional preflight-only schema hint, as `[{name,data_type,nullable}]` or `{field: type}`. |
| `sample` | no | | Optional preflight-only sample message used to infer schema without consuming Kafka. |

### `postgres_cdc`

```yaml
source:
  type: postgres_cdc
  config:
    host: postgres
    port: 5432
    user: sync_user
    password: ${PG_PASSWORD}
    database: app
    slot_name: etl_slot
    tables: [customers, orders]
```

| Field | Required | Default | Description |
| --- | --- | --- | --- |
| `host` | yes | | PostgreSQL host. |
| `port` | no | `5432` | PostgreSQL port. |
| `user` | yes | | PostgreSQL user. |
| `password` | no | | PostgreSQL password (**secret**). |
| `database` | yes | | Source database. |
| `slot_name` | no | `etl_slot` | Logical replication slot name. |
| `tables` | no | | Tables to watch. Required when `enable_snapshot: true`; empty means publication for all tables in CDC-only mode. Entries may be unqualified (`orders`) or schema-qualified (`public.orders`). |
| `sslmode` | no | `prefer` | PostgreSQL SSL mode: `disable`, `allow`, `prefer`, `require`, `verify-ca`, or `verify-full`. |
| `enable_snapshot` | no | `false` | Run an initial table snapshot before switching to logical replication. Requires `tables`. |
| `drop_slot_on_close` | no | `false` | Drop the replication slot when the source closes. Keep `false` for restartable CDC. |

Uses pgoutput logical replication protocol. Creates publication and slot if missing.
Preflight validates required connection fields, port, slot name, SSL mode,
snapshot table list, `wal_level=logical`, replication role, publication
readiness, configured table existence, and replication slot ownership.

## Sinks

### `file_sink`

```yaml
sink:
  type: file_sink
  config:
    output_dir: /app/data/output/customers
    format: jsonl
    prefix: "batch_"
```

| Field | Required | Default | Description |
| --- | --- | --- | --- |
| `output_dir` | yes | `/tmp/etl-output` | Output directory path. |
| `format` | no | `json` | `json`, `jsonl`, `csv`, or `parquet`. |
| `prefix` | no | | File name prefix. |
| `manifest` | no | `false` | Two-step commit: after the data object is written, write a manifest that lists it (key, sha256, bytes, rows, batch sequence). Readers treat "listed in a manifest" as the commit boundary; an object no manifest references is a crash-window leftover. The manifest key is also recorded in the checkpoint (`sink_commit.native.manifest_key`). |
| `manifest_prefix` | no | `_manifests/` | Where manifests are written inside the sink prefix. |

Parquet format writes all columns as strings in a flat schema.

#### Object commit semantics (`manifest: true`)

Without a manifest, a crash between the object write and the checkpoint save leaves an object that no reader can classify: it may be a committed batch that lost its checkpoint, or a half-finished attempt. `manifest: true` makes the boundary explicit:

1. the data object is written first (content-addressed, so replaying the same batch overwrites instead of duplicating);
2. the manifest object is written second and lists the data object, its sha256, row count and batch sequence.

The manifest name is derived from its content, so a retried batch rewrites the same manifest instead of adding a second commit marker. Layout: `<prefix><manifest_prefix><date>/<hash>.manifest.json` — with `prefix: batch_` and the default manifest prefix the manifest lands in `batch__manifests/2026/11/01/....manifest.json`. The `.manifest.json` suffix keeps commit markers distinguishable from `*.json` data objects. To read the committed view, list the manifest prefix and take the union of referenced object keys; anything else under the sink prefix is uncommitted and safe to delete. `file_sink` callers can use `sink.ReadLocalManifests` / `sink.CommittedObjectKeys` instead of reimplementing the layout.

Documented boundary: a content-addressed data key also embeds the write date, so replaying the same batch on a later day produces a second (equally valid, equally committed) object. The manifest makes that duplicate visible rather than silently doubling the data.

### `s3`

```yaml
sink:
  type: s3
  config:
    endpoint: http://minio:9000
    bucket: etl-bucket
    access_key: ${S3_ACCESS_KEY}
    secret_key: ${S3_SECRET_KEY}
    region: us-east-1
    format: jsonl
    prefix: "batch_"
```

| Field | Required | Default | Description |
| --- | --- | --- | --- |
| `endpoint` | yes | | S3-compatible endpoint URL (e.g., MinIO). |
| `region` | no | | S3 region. |
| `bucket` | yes | | S3 bucket name. |
| `access_key` | no | | Access key (**secret**). |
| `secret_key` | no | | Secret key (**secret**). |
| `output_dir` | no | `/tmp/etl-output` | Local staging/fallback directory used only by file-compatible writes; use `file_sink` for intentional local output. |
| `format` | no | `json` | `json`, `jsonl`, `csv`, or `parquet`. |
| `prefix` | no | | Object key prefix. |
| `manifest` | no | `false` | Two-step commit: write the data object, then a manifest object that lists it. Readers resolve the commit boundary from `_manifests/`; unreferenced objects are crash-window leftovers. Same semantics as `file_sink` above. |
| `manifest_prefix` | no | `_manifests/` | Manifest key prefix inside the sink prefix. |

Uses MinIO-compatible API. `endpoint` and `bucket` are required; use `file_sink` for local file output. Preflight recommends `manifest: true` for every `s3`/`file_sink` pipeline, because without it the sink cannot distinguish committed data from crash-window leftovers.

### `mysql`

```yaml
sink:
  type: mysql
  config:
    host: mysql
    port: 3306
    user: sync_user
    password: ${MYSQL_PASSWORD}
    database: target
    table: customers
    batch_mode: upsert
    pk_columns: [id]
```

| Field | Required | Default | Description |
| --- | --- | --- | --- |
| `host` | yes | | MySQL host. |
| `port` | no | `3306` | MySQL port. |
| `user` | yes | | MySQL user. |
| `password` | no | | MySQL password (**secret**). |
| `database` | yes | | Target database. |
| `table` | no | | Fixed target table. It may be empty only when a compatible CDC/Kafka envelope source supplies `Metadata.Table` for every record. |
| `batch_mode` | no | `insert` | `insert`, `upsert`, or `increment`. |
| `pk_columns` | no | `["id"]` | Static primary key columns for upsert mode. With `pk_columns_from_metadata`, an explicit list is only the exact safety set for `legacy_verified` replay; it does not repair ordinary records. |
| `pk_columns_from_metadata` | no | `false` | Derive each table's key only from declared complete `Metadata.PrimaryKeyColumns` plus a JSON-object `Metadata.Key`. Empty, partial, conflicting, or unknown-provenance identity fails closed. |
| `increment_columns` | no | | Target column -> source field map for additive `batch_mode: increment`. |
| `pre_write` | no | | Pre-write action block: `delete`, `truncate`, or `truncate_partition` with optional `params`. |
| `auto_create` | no | `false` | Auto-create table if missing. Type resolution: `column_types` → source/Debezium declared types → sample inference. |
| `column_types` | no | | Map of column → target DDL for auto_create/add_columns (e.g. `{deleted: "TINYINT(1)"}`). Highest priority. |
| `schema_drift` | no | `ignore` | `ignore`, `fail`, or `add_columns`. |
| `ddl_policy` | no | `reject` | `reject`, `ignore`, or `apply`. |
| `insert_chunk_size` | no | `500` | Rows per INSERT statement. |

Use `batch_mode: upsert` for CDC/snapshot+CDC idempotency. Metadata-PK auto-create emits the real single/composite `PRIMARY KEY`; a key-changing UPDATE writes the new key and deletes the validated old key in the same transaction. For Kafka Debezium → MySQL with `auto_create`, prefer schema-inclusive JSON or set `column_types` for ambiguous columns such as soft-delete flags.

### `clickhouse`

```yaml
sink:
  type: clickhouse
  config:
    host: clickhouse
    port: 9000
    database: analytics
    table: customers
    user: default
    password: ${CLICKHOUSE_PASSWORD:-}
    auto_create: true
    schema_drift: add_columns
    pk_columns: [id]
    version_mode: source_order
    version_column: _version
    delete_column: _is_deleted
```

| Field | Required | Default | Description |
| --- | --- | --- | --- |
| `host` | yes | | ClickHouse host. |
| `port` | no | `9000` | ClickHouse port (`9000` native, `8123` HTTP). |
| `protocol` | no | `native` | `native` or `http`. |
| `user` | no | `default` | ClickHouse user. |
| `password` | no | | ClickHouse password (**secret**). |
| `database` | yes | | Target database. |
| `table` | no | | Target table. Empty uses the source table name dynamically. |
| `table_template` | no | | Multi-table fan-out template, e.g. `ods_{table}` (also supports `{db}`). Each record's destination is derived from its metadata `table`/`db`; set `table` empty. Requires envelope/json records carrying table metadata (e.g. `kafka` source `format: envelope`). |
| `pk_columns` | no | `["id"]` | Primary key columns for ORDER BY, DELETE, and UPDATE conditions. When `pk_columns_from_metadata` is enabled, an explicit value is also the exact safety set required by the single-row legacy DLQ identity repair API; it never makes ordinary empty Metadata.Key valid. |
| `pk_columns_from_metadata` | no | `false` | Derive per-table primary keys from the declared complete JSON-object `Metadata.Key`. Validate/preflight rejects sources without a registered identity contract; the runner routes missing/partial/conflicting identity to DLQ before this sink. Auto-created tables get `ORDER BY (<key columns>)` per table. Replay reconstructs only from the format contract frozen in each DLQ row. |
| `version_mode` | no | `source_order` | `source_order` writes connector-owned UInt64 versions plus tombstones and requires `ReplacingMergeTree(version, deleted)`; `append` accepts INSERT only and requires a non-replacing MergeTree target. |
| `version_column` | no | `_version` | Writable `UInt64` source-order version column. |
| `delete_column` | no | `_is_deleted` | Writable `UInt8` tombstone column and second ReplacingMergeTree argument. |
| `auto_create` | no | `false` | Auto-create table if missing. |
| `schema_drift` | no | `ignore` | `ignore`, `fail`, `add_columns`, or `sync`. |
| `ddl_policy` | no | `apply` | `reject`, `ignore`, or `apply`. |
| `source_dialect` | no | | Source SQL dialect for DDL translation: `mysql`, `postgres`, `postgresql`, or `clickhouse`. |
| `optimize_interval_sec` | no | `0` | Periodic `OPTIMIZE TABLE FINAL` interval; `0` disables it. |
| `use_final` | no | `false` | Append `FINAL` to internal deduplicated reads. |
| `tls` | no | `false` | Enable TLS for ClickHouse connection. |
| `tls_skip_verify` | no | `false` | Skip TLS certificate verification. |
| `compression` | no | `LZ4` | `LZ4` or `ZSTD`. |
| `hosts` | no | | Failover host list for `protocol: http` (`host:port`, array or comma string); connection-level failures round-robin to the next host; HTTP error responses return immediately. Ignored by native protocol. |
| `async_insert` | no | `false` | Enable ClickHouse `async_insert`. |
| `async_insert_wait` | no | `true` | Wait for async insert completion. |
| `ttl` | no | | TTL expression for auto-created tables. |

For MySQL `ADD COLUMN` with `ddl_policy: apply` and `source_dialect: mysql`, a
column that permits NULL becomes a ClickHouse `Nullable(...)` column. Explicit
`NOT NULL` and primary-key constraints keep the type non-nullable. Multiple or
mixed alterations must be split into single-column statements. Existing target
columns are not silently changed; a real NULL write to a non-nullable column
still fails and follows the normal DLQ/checkpoint contract.

`source_order` supports MySQL binlog file/position, `mysql_snapshot_cdc` handoff, PostgreSQL CDC LSN,
Kafka partition/offset, and numeric MySQL batch cursors. It fails closed for missing/overflowed positions,
text-only batch cursors, file/HTTP/Redis sources, PostgreSQL initial snapshots, and derived `window`
records. Kafka ordering is per partition: keep each business key on one stable partition. MySQL ordering
is per binlog lineage: after `RESET MASTER`, PITR, or coordinate-regressing failover, rebuild or switch
the target. Legacy `Int64`/wall-clock version tables and one-argument ReplacingMergeTree must be rebuilt;
they are not altered or mixed automatically.

### `maxcompute` / `odps`

Experimental connector for Kafka ODS JSON -> MaxCompute partitioned table. The sink is backed by the Aliyun ODPS SDK batch tunnel writer and validates config/schema/partition fields, but maturity remains experimental until a real MaxCompute integration environment provides repeatable write, replay, and failure-injection evidence.

```yaml
sink:
  type: maxcompute
  config:
    endpoint: https://service.cn-hangzhou.maxcompute.aliyun.com/api
    tunnel_endpoint: https://dt.cn-hangzhou.maxcompute.aliyun.com
    project: warehouse
    table: ods_events
    access_key_id: ${ALIYUN_ACCESS_KEY_ID}
    access_key_secret: ${ALIYUN_ACCESS_KEY_SECRET}
    columns:
      id: BIGINT
      event_time: TIMESTAMP
      payload: STRING
    partition_fields: [dt]
    write_mode: append
    auto_create_partition: true
```

| Field | Required | Default | Description |
| --- | --- | --- | --- |
| `endpoint` | yes | | MaxCompute endpoint URL. |
| `tunnel_endpoint` | no | | MaxCompute Tunnel endpoint URL. If omitted, the SDK resolves it from the project. |
| `project` | yes | | MaxCompute project name. |
| `table` | yes | | Target table name. |
| `access_key_id` | yes | | Alibaba Cloud access key ID (**secret**). |
| `access_key_secret` | yes | | Alibaba Cloud access key secret (**secret**). |
| `quota_name` | no | | MaxCompute quota name used by tunnel upload sessions. |
| `columns` | no | | Target column type map. Supported first-pass types: `STRING`, `BIGINT`, `DOUBLE`, `DECIMAL`, `BOOLEAN`, `DATETIME`, `TIMESTAMP`. |
| `partition` | no | | Static partition values, for example `{dt: "2026-06-26"}`. |
| `partition_fields` | no | | Record fields used as dynamic partition values, for example `[dt]`. |
| `write_mode` | no | `append` | `append` or `partition_overwrite`. Append is at-least-once and can duplicate on replay. |
| `auto_create_partition` | no | `true` | Ask the Tunnel SDK to create missing target partitions during upload. |
| `batch_size` | no | `500` | Rows per batch. |
| `max_retries` | no | `3` | Retry attempts for transient writes. |
| `retry_base_ms` | no | `500` | Base retry delay in milliseconds. |

Use `project` / `type_convert` before this sink so the record schema matches the declared MaxCompute `columns` and contains every dynamic `partition_fields` value. Preflight loads the remote table and validates table/partition/permission reachability. `append` is at-least-once and can duplicate after checkpoint reset or replay; use business keys, staging+merge, or controlled `partition_overwrite` flows when duplicates are not acceptable.

### `kafka`

```yaml
sink:
  type: kafka
  config:
    brokers: [redpanda:9092]
    topic: events
    key_column: id
    compression: gzip
```

| Field | Required | Default | Description |
| --- | --- | --- | --- |
| `brokers` | yes | `["localhost:9092"]` | Kafka broker addresses. |
| `topic` | conditional | | Static Kafka topic to produce to. Required unless `topic_template` is set. |
| `topic_template` | no | | Per-record topic template with `{db}`/`{table}` placeholders resolved from record metadata (e.g. `cdc-{db}-{table}` routes one topic per source table). When set, OpenETL does **not** validate/auto-create topics during `Open` (there is no single static topic); ensure broker `auto.create.topics.enable=true` or pre-create all routed topics, otherwise the first send fails with `UNKNOWN_TOPIC_OR_PARTITION`. If the template references `{db}`/`{table}` but the record carries no such metadata, `Write` returns a hard error rather than emitting a malformed topic. |
| `key_column` | no | | Column for message key. |
| `pass_headers` | no | `true` | CH-C3: forward `Metadata.Headers` from the source record to produced messages. Internal `__`-prefixed keys are always filtered. |
| `max_header_bytes` | no | `65536` | CH-C3: per-record total forwarded header byte budget. Records above the budget fail with an explicit error (routed to DLQ) instead of silently bloating the producer. |
| `use_source_timestamp` | no | `true` | CH-C3: stamp produced messages with the source event time (`Metadata.Timestamp`) instead of the write clock. Zero-value timestamps fall back to the write clock. |
| `compression` | no | `none` | `none`, `gzip`, `snappy`, or `lz4`. |

### `elasticsearch` / `es`

```yaml
sink:
  type: elasticsearch
  config:
    hosts: [http://opensearch:9200]
    username: admin
    password: ${ES_PASSWORD}
    index: customers
    id_column: id
```

| Field | Required | Default | Description |
| --- | --- | --- | --- |
| `hosts` | yes | | Elasticsearch/OpenSearch host URLs. |
| `username` | no | | ES username (**secret**). |
| `password` | no | | ES password (**secret**). |
| `index` | no | | Target index name. Required unless `index_template` routes per record. |
| `index_template` | no | | Per-record index template (`{table}`/`{db}` substitution) for multi-table fan-out; without `index`, every record must carry table metadata. |
| `id_column` | no | `id` | Column for document ID (enables upsert). |
| `pk_columns_from_metadata` | no | `false` | Build the document `_id` from the record's declared metadata primary key, so a CDC UPDATE or replay of the same business row rewrites the same document even when the source position differs. Incomplete identity fails closed. |
| `mappings` | no | | Optional Elasticsearch mapping used by preflight schema validation. If omitted, preflight reads `/{index}/_mapping` from the target when reachable. |
| `properties` | no | | Optional mapping properties shorthand, for example `{id: {type: long}, status: {type: keyword}}`. |
| `chunk_size` | no | `500` | Records per bulk request. |
| `max_retries` | no | `3` | Retry attempts for transient bulk failures. |
| `retry_base_ms` | no | `500` | Base retry delay in milliseconds. |
| `tls_skip_verify` | no | `false` | Skip TLS certificate verification. |

Preflight validates source fields against configured or remote mapping properties when available. It reports field-level type mismatches such as string data targeting a `long` mapping before the first bulk write.

### `postgres`

```yaml
sink:
  type: postgres
  config:
    host: postgres
    port: 5432
    user: sync_user
    password: ${PG_PASSWORD}
    database: target
    schema: public
    table: customers
    batch_mode: upsert
    pk_columns: [id]
```

| Field | Required | Default | Description |
| --- | --- | --- | --- |
| `host` | yes | | PostgreSQL host. |
| `port` | no | `5432` | PostgreSQL port. |
| `user` | yes | | PostgreSQL user. |
| `password` | no | | PostgreSQL password (**secret**). |
| `database` | yes | | Target database. |
| `schema` | no | `public` | Target schema. |
| `table` | no | | Fixed target table. It may be empty only when a compatible CDC/Kafka envelope source supplies `Metadata.Table` for every record. |
| `batch_mode` | no | `insert` | `insert`, `upsert` (`INSERT ... ON CONFLICT`), or `increment`. |
| `pk_columns` | no | `["id"]` | Static primary key columns for upsert mode. With `pk_columns_from_metadata`, an explicit list is only the exact safety set for `legacy_verified` replay. |
| `pk_columns_from_metadata` | no | `false` | Derive each table's key only from declared complete `Metadata.PrimaryKeyColumns` plus a JSON-object `Metadata.Key`. Empty, partial, conflicting, or unknown-provenance identity fails closed. Key-changing UPDATE is an atomic new-key upsert plus old-key delete. |
| `increment_columns` | no | | Target column -> source field map for additive `batch_mode: increment`. |
| `pre_write` | no | | Pre-write action block: `delete`, `truncate`, or `truncate_partition` with optional `params`. |
| `auto_create` | no | `false` | Auto-create table if missing. Type resolution: `column_types` → source/Debezium declared types → sample inference. |
| `column_types` | no | | Map of column → target DDL for auto_create/add_columns. Highest priority. |
| `schema_drift` | no | `ignore` | `ignore`, `fail`, or `add_columns`. |
| `ddl_policy` | no | `reject` | `reject`, `ignore`, or `apply`. |
| `sslmode` | no | `prefer` | PostgreSQL SSL mode: `disable`, `allow`, `prefer`, `require`, `verify-ca`, or `verify-full`. |
| `insert_chunk_size` | no | `500` | Rows per INSERT statement. |

### `doris`

```yaml
sink:
  type: doris
  config:
    host: doris-fe
    port: 9030
    http_port: 8030
    user: root
    password: ${DORIS_PASSWORD}
    database: analytics
    table: customers
    write_mode: stream_load
    stream_load_format: json
    batch_mode: upsert
    pk_columns: [id]
    auto_create: true
    schema_drift: add_columns
    ddl_policy: reject
```

| Field | Required | Default | Description |
| --- | --- | --- | --- |
| `host` | yes | | Doris FE host. |
| `port` | no | `9030` | Doris MySQL protocol port used for DDL, fallback INSERT, and DELETE. |
| `http_port` | no | `8030` | Doris Stream Load HTTP port. |
| `user` | no | `root` | Doris user. |
| `password` | no | | Doris password (**secret**). |
| `database` | yes | | Target database name. |
| `table` | no | | Target table name. Leave empty with `table_template` to route per-record by metadata. |
| `table_template` | no | | Per-record target table template (e.g. `ods_{table}`). `{table}`/`{db}` substitute from record metadata; fans out a mixed multi-table stream (e.g. kafka source with `format: envelope`) into multiple Doris tables from one sink. Single-table schema preflight is skipped in this mode; pre-create all routed Unique Key tables or set `auto_create: true`. |
| `write_mode` | no | `stream_load` | `stream_load` or MySQL-protocol `insert` fallback. |
| `batch_mode` | no | `insert` | `insert` or `upsert`. Production CDC/upsert requires a Doris Unique Key table and stable `pk_columns` or `pk_columns_from_metadata: true`. |
| `pk_columns` | no | | Key columns for DELETE, auto-created Unique Key tables, and replay-safe upsert validation. |
| `pk_columns_from_metadata` | no | `false` | Derive each table's key only from declared complete `Metadata.PrimaryKeyColumns` plus a JSON-object `Metadata.Key`. Empty, partial, conflicting, or unknown-provenance identity fails closed; scalar keys require static mode. Key-changing UPDATE writes the new key before deleting the validated old key. |
| `stream_load_format` | no | `json` | `json` or `csv`. |
| `stream_load_scheme` | no | `http` | `http` or `https`. |
| `stream_load_timeout_sec` | no | `30` | Stream Load HTTP timeout in seconds. |
| `insert_chunk_size` | no | `500` | Rows per INSERT statement when `write_mode: insert` is used. |
| `tls_skip_verify` | no | `false` | Skip TLS certificate verification. |
| `auto_create` | no | `false` | Auto-create missing Doris Unique Key tables. Type resolution is `column_types` override → record `Metadata.ColumnTypes`/source declaration → sample inference. If neither `pk_columns` nor `pk_columns_from_metadata: true` is set, an `id` column is required. |
| `schema_drift` | no | `ignore` | `ignore`, `fail`, `add_columns`, or `sync`. `sync` behaves like `add_columns` and additionally `ALTER ... MODIFY COLUMN`s a column whose type widened (e.g. `INT` -> `BIGINT`, `VARCHAR(32)` -> `VARCHAR(128)`); a narrowing request is refused instead of truncating data. |
| `ddl_policy` | no | `reject` | `reject`, `ignore`, or `apply`. The production default rejects source DDL; Doris `apply` is limited to safe `ALTER TABLE ... ADD COLUMN` statements. |
| `allow_mixed_cdc_non_atomic` | no | `false` | Allow mixed write/delete CDC batches even though Stream Load and MySQL DELETE are not atomic together. |
| `version_mode` | no | `off` | `off` (default) keeps Doris last-write-wins. `source_order` injects the connector-owned numeric source position into `sequence_column`, so an older replay is ignored instead of overwriting newer state. Requires `batch_mode: upsert`, `write_mode: stream_load`, and a Unique Key table with merge-on-write + `function_column.sequence_col` — existing tables cannot acquire that contract (see below). |
| `sequence_column` | no | `_version` | Column carrying the source-order version. Must be declared at `CREATE TABLE` time via `PROPERTIES("function_column.sequence_col")`, must not be part of the `UNIQUE KEY`, and must be `LARGEINT` unless `sequence_type: bigint` is set explicitly. |
| `sequence_type` | no | `largeint` | Declared type of `sequence_column`. `largeint` holds the full `uint64` source-order domain (binlog position, Kafka offset). `bigint` is an opt-in that rejects values above `math.MaxInt64` because Doris silently wraps them to negative numbers. |

#### Doris source-order (`version_mode: source_order`)

`source_order` makes the sink replay-safe against out-of-order delivery: each written row carries the connector's durable numeric position (`core.SourceOrder`: MySQL binlog file/pos, PostgreSQL LSN, Kafka partition+offset, numeric cursor), and Doris keeps the row with the greatest sequence value. Sources without a durable numeric position (file, http, redis, streaming window aggregates) are rejected by preflight instead of silently degrading.

Auto-create emits the required contract:

```sql
CREATE TABLE IF NOT EXISTS `customers` (
  `id` bigint NOT NULL,
  `_version` LARGEINT NOT NULL,
  ...
) ENGINE=OLAP
UNIQUE KEY(`id`)
DISTRIBUTED BY HASH(`id`) BUCKETS 10
PROPERTIES (
  "replication_allocation" = "tag.location.default: 1",
  "light_schema_change" = "true",
  "enable_unique_key_merge_on_write" = "true",
  "function_column.sequence_col" = "_version"
)
```

Existing tables are validated, never mutated. Doris cannot add the sequence contract after the fact (`ALTER TABLE ... SET ("function_column.sequence_col")` fails with "Unknown table property", and `ADD COLUMN ... DEFAULT` is a syntax error), so a mismatching table fails closed with a new-table migration path: create the table with the contract, backfill current state with monotonically increasing sequence values, reconcile counts/checksums, then switch the pipeline and keep the old table for rollback.

Guarantees and known boundaries (verified on Doris 2.1.11; see `docs/iterations/IT-7-doris-source-order/findings.md`):

- **Guaranteed**: an older write never overwrites a newer one; an older replay does not resurrect a row deleted at a newer version.
- **Boundary 1**: deleting a key that is not present in Doris writes no tombstone (0 rows affected), so a later *older* insert can create the row.
- **Boundary 2**: sequence comparison is strict — on equal sequence the later arrival wins. A key-changing UPDATE tombstones the old key at the old row's sequence, so replaying that exact version can revive the old key.
- **Boundary 3**: `enable_unique_key_merge_on_write=false` tables are rejected, because there the `DELETE` tombstone does not participate in sequence comparison and an older replay resurrects the deleted row.
- Deletes stay on the MySQL `DELETE` path; `__DORIS_DELETE_SIGN` cannot be written through Stream Load on this version, and `allow_mixed_cdc_non_atomic` is unaffected by this mode.

## Transforms

### `identity`

Passes records through unchanged. No config required.

### `rename`

```yaml
transforms:
  - type: rename
    config:
      mappings:
        old_name: new_name
        foo: bar
```

| Field | Required | Description |
| --- | --- | --- |
| `mappings` | yes | Map of old_name → new_name. |

### `drop_field`

```yaml
transforms:
  - type: drop_field
    config:
      fields: [password_hash, internal_id]
```

| Field | Required | Description |
| --- | --- | --- |
| `fields` | yes | Array of field names to remove. |

### `add_field`

```yaml
transforms:
  - type: add_field
    config:
      field: source_system
      value: crm
```

| Field | Required | Description |
| --- | --- | --- |
| `field` | yes | Field name to add. |
| `value` | yes | Field value. Supports `{{now}}` (RFC3339), `{{ts}}` (unix timestamp). |

### `project` / `select_fields`

Projects a record into an explicit output shape. `select_fields` is an alias for the same transform.

```yaml
transforms:
  - type: project
    config:
      fields: [id, amount]
      mappings:
        user_name: customer_name
        created_at: dt
      constants:
        source_system: crm
      time_formats:
        dt: "2006-01-02"
```

| Field | Required | Description |
| --- | --- | --- |
| `fields` | no | Source fields to keep with the same output names. Missing fields are ignored. |
| `mappings` | no | Map of source field → output field alias. Missing source fields are ignored. |
| `constants` | no | Constant output fields added after fields and mappings. |
| `time_formats` | no | Map of output field → time format. Supports `unix`, `unix_ms`, `rfc3339`, or any Go time layout such as `2006-01-02`. |
| `keep_unmapped` | no | Preserve input fields not listed in `fields` or `mappings` (default `false`). Mapped source fields are renamed to their target names. |

### `type_convert`

```yaml
transforms:
  - type: type_convert
    config:
      conversions:
        id: int
        amount: float
        active: bool
```

| Field | Required | Description |
| --- | --- | --- |
| `conversions` | yes | Map of field → target type: `int`, `float`, `bool`, `string`, `datetime`. |

### `filter`

```yaml
transforms:
  - type: filter
    config:
      expression: "deleted_at != nil"
```

| Field | Required | Description |
| --- | --- | --- |
| `expression` | yes | Filter expression. Supports `deleted_at != nil` and `status == 'value'` patterns. |

Filtered records are not DLQ errors and can advance checkpoint.

### `flat_map` / `udtf`

Expands one input record into zero, one, or many output records. `udtf` is an alias for the same transform. The first core ABI is Lua-backed: the script receives a full `record` table (`record.data`, `record.metadata`, `record.before`, `record.operation`) and returns `nil`/`false`, one record or data map, or an array of records/data maps. Output records inherit the input operation and metadata unless the returned record overrides them.

```yaml
transforms:
  - type: flat_map
    config:
      language: lua
      on_error: dlq
      script: |
        local out = {}
        for i, item in ipairs(record.data.items) do
          out[i] = {
            data = {
              order_id = record.data.id,
              sku = item.sku,
              qty = item.qty,
            },
            metadata = {
              table = "order_items",
            },
          }
        end
        return out
```

| Field | Required | Description |
| --- | --- | --- |
| `language` | no | Script language. Only `lua` is implemented in the first core ABI. |
| `script` | yes | Lua script returning `nil`, one output record/data map, or an array of output records/data maps. |
| `code` | no | Alias for `script`. |
| `on_error` | no | Parse/script error policy: `dlq` (default, record-level DLQ), `drop`, or `error` (batch-level failure). |
| `timeout_ms` | no | Per-input-record script timeout in milliseconds (default `5000`). |

Metrics exposed through `transform_metrics`: `input_records`, `output_records`, `dropped_records`, and `parse_errors`.

### `normalize_envelope` / `debezium_envelope`

Normalizes plain JSON or Debezium-like Kafka envelopes before `lookup` / `window` processing. Plain JSON passes through. Debezium payloads are flattened from `after` / `before` and mapped to `operation`, `metadata.table`, and `metadata.timestamp`.

```yaml
transforms:
  - type: normalize_envelope
    config:
      keep_metadata: true
```

| Field | Required | Default | Description |
| --- | --- | --- | --- |
| `keep_metadata` | no | `true` | Keep `_op`, `_source_table`, and `_event_time` fields in the record. |

### `debezium_cdc`

Normalizes Debezium Kafka CDC messages for ODS-style replication. It parses `c/u/d/r`, `source.db`, `source.table`, `ts_ms`, tombstones, and DDL-like schema-change events into `operation`, `metadata.database`, `metadata.table`, `metadata.timestamp`, and optional metadata fields.

```yaml
transforms:
  - type: debezium_cdc
    config:
      keep_metadata: true
      skip_tombstone: true
      table_mapping:
        template: "ods_{source_db}__{source_table}"
  - type: cdc_policy
    config:
      include_databases:
        - dl_vls_dev
      include_tables:
        - dl_vls_dev.vehicle_charge
      skip_delete: false
      skip_snapshot: true
      dangerous_ddl: reject
```

| Field | Required | Default | Description |
| --- | --- | --- | --- |
| `keep_metadata` | no | `true` | Keep `_debezium_op`, `_debezium_snapshot`, `_source_database`, `_source_table`, `_op`, and `_event_time` fields. |
| `skip_tombstone` | no | `true` | Filter Debezium tombstone messages. |
| `target_table_template` | no | | Target table template. Supports `{source_db}`, `{source_table}`, `{YYYYMMDD}`, and `{YYYY-MM-DD}`. |
| `table_mapping` | no | | String template, rules map, or `{template, rules}` map for source db/table to target table mapping. |

### `cdc_policy` / `ddl_guard`

Applies explicit CDC migration policy after `debezium_cdc`. `ddl_guard` is an alias focused on schema-change events.

| Field | Required | Default | Description |
| --- | --- | --- | --- |
| `include_databases` | no | | Source database exact/glob allowlist. |
| `exclude_databases` | no | | Source database exact/glob denylist. |
| `include_tables` | no | | Source table or `db.table` exact/glob allowlist. Matches the Debezium source table, not the mapped target table. |
| `exclude_tables` | no | | Source table or `db.table` exact/glob denylist. |
| `skip_delete` | no | `false` | Filter DELETE events. Use only when losing deletes is an explicit migration choice. |
| `skip_snapshot` | no | `false` | Filter Debezium snapshot events (`op=r` or snapshot marker). |
| `skip_tombstone` | no | `true` | Filter Debezium tombstone markers. |
| `dangerous_ddl` | no | `reject` | Action for dangerous DDL: `reject`, `drop`, or `pass`. Rejected DDL goes through normal transform error/DLQ handling. |
| `ddl_allowlist` | no | | DDL patterns allowed to pass. |
| `ddl_denylist` | no | | DDL patterns always treated as dangerous. |

Metrics exposed through `transform_metrics`: `processed`, `skipped_filter`, `skipped_delete`, `skipped_snapshot`, `skipped_tombstone`, `ddl_rejected`, `ddl_dropped`, and `ddl_passed`.

### `lookup`

Performs stream-table join by loading a MySQL/PostgreSQL dimension query into memory and copying selected dimension fields by `join_key`.

```yaml
transforms:
  - type: lookup
    config:
      dsn: root:root123456@tcp(mysql:3306)/app
      query: SELECT id, name, tier FROM dim_users
      join_key: user_id
      dim_key: id
      fields: [name, tier]
      refresh_interval_sec: 300
      max_cache_entries: 100000
      on_miss: "null"
      on_refresh_error: error
      state_backend: redis
      state_pipeline: orders-wide-table
      state_node: lookup-users
      state_ttl_seconds: 86400
```

| Field | Required | Default | Description |
| --- | --- | --- | --- |
| `dsn` | yes | | Dimension database DSN. |
| `query` | yes | | SQL used to load the dimension table. |
| `join_key` | no | `id` | Field in the input record. |
| `dim_key` | no | `id` | Field in the dimension result. |
| `fields` | yes | | Dimension fields copied into the record. |
| `refresh_interval_sec` | no | `300` | Refresh interval, `0` means load once. With `incremental_column` set this is the incremental poll interval instead of a full reload. |
| `incremental_column` | no | | Opt-in incremental dimension refresh (CDC-lite): a monotonic column such as `updated_at` or an auto-increment id. After the first full load only rows newer than the high-water mark are fetched and merged into the cache, instead of reloading the whole table. |
| `incremental_query` | no | | Watermark query used with `incremental_column`. Must take exactly one placeholder (`?`/`$1`) and project `dim_key`, the copied `fields` and `incremental_column`. |
| `incremental_delete_column` | no | | Optional soft-delete flag column: a truthy value in an incremental row removes that key from the cache instead of upserting it. |
| `full_refresh_interval_sec` | no | `0` | Safety-net full reload interval when `incremental_column` is set (`0` = never). Hard `DELETE`s and rows whose marker did not change are only visible through a full reload. |
| `max_cache_entries` | no | `0` | Maximum distinct dimension cache entries, `0` means unlimited. Exceeding the cap fails the refresh/restore and increments `cache_limit_exceeded`. |
| `on_miss` | no | `pass` | Action when no dimension row is found: `pass` keeps the record unchanged, `null` writes the configured fields with null values, `dlq`/`error` returns an error so the runner routes the record to DLQ. |
| `on_refresh_error` | no | `pass` | Action when dimension refresh fails and no usable cache can be loaded: `pass` keeps the record unchanged, `error` returns an error so the runner routes the record to DLQ. |
| `state_backend` | no | | Runtime lookup cache backend. Only `redis` is allowed and it requires deployment Redis config. |
| `state_pipeline` | no | pipeline name | Pipeline namespace for persisted lookup cache. Runtime injects the pipeline name when omitted. |
| `state_node` | no | transform node id | Node namespace for persisted lookup cache. Runtime injects the transform node id when omitted. |
| `state_ttl_seconds` | no | `0` | TTL for persisted lookup rows, `0` means no expiry. |

#### Incremental dimension refresh

Loading a large dimension table on every `refresh_interval_sec` is the usual
bottleneck in wide-table pipelines. With `incremental_column`, the first load is
a full `query`, and every later refresh issues `incremental_query` with the
current high-water mark as its single parameter, then merges only the returned
rows into the cache:

```yaml
transforms:
  - type: lookup
    config:
      dsn: root:root123456@tcp(mysql:3306)/app
      query: SELECT id, name, tier, updated_at FROM dim_users
      incremental_column: updated_at
      incremental_query: SELECT id, name, tier, updated_at FROM dim_users WHERE updated_at > ?
      full_refresh_interval_sec: 3600
      join_key: user_id
      dim_key: id
      fields: [name, tier]
      refresh_interval_sec: 30
```

Contract and boundaries:

- `query` must project `incremental_column` (the first load derives the watermark from it) and `incremental_query` must return it too; a query that omits it fails loudly instead of refreshing forever without advancing.
- Rows are upserted by `dim_key`. Hard `DELETE`s are invisible to an incremental refresh — either soft-delete with `incremental_delete_column` or set `full_refresh_interval_sec` as the safety net.
- Any incremental failure falls back to a full reload (logged, counted as `incremental_skips`); a partial merge is never left behind.
- The watermark is per-process: after a restart the next refresh is a full load. Persisted cache state (`state_backend: redis`) is still restored, so a restart does not lose enrichment data.
- Metrics: `incremental_merge` (successful incremental refreshes), `incremental_rows` (rows merged), `incremental_deleted` (soft deletes applied), `incremental_skips` (refreshes that fell back to a full reload or were skipped for the safety-net interval).

When `state_backend` is enabled, every successful dimension refresh is persisted
to `StateStore`. If the dimension query later fails, lookup can restore the last
non-expired cache snapshot and continue enriching records with stale-but-known
dimension values.

For production wide-table pipelines, prefer `on_miss: "null"` when a left-join
miss is acceptable and explicit null dimension fields are useful downstream.
Use `on_miss: dlq` or `on_refresh_error: error` when dimension misses or cache
refresh failures should stop the current record and enter the normal DLQ path.

### `join`

Performs a stream-stream interval join by buffering records for `join_window_sec`
and matching later records on `join_key`. For production-like recovery tests,
enable the Redis `StateStore` backend so buffered records can be restored after
process restart.

```yaml
transforms:
  - type: join
    config:
      join_type: left
      join_key: user_id
      join_window_sec: 60
      join_fields: [amount, status]
      join_prefix: prev_
      on_miss: dlq
      state_backend: redis
      state_pipeline: orders-wide-table
      state_node: join-orders
```

| Field | Required | Default | Description |
| --- | --- | --- | --- |
| `join_type` | no | `inner` | Join type. Supported values: `inner`, `left`. |
| `join_key` | yes | | Field name to join on. |
| `join_window_sec` | no | `60` | How long to keep buffered records in join state. |
| `join_fields` | yes | | Fields copied from the matched buffered record. |
| `join_prefix` | no | `joined_` | Prefix for copied fields. |
| `where` | no | | Optional filter expression for buffered records. |
| `on_miss` | no | `drop` | Action for an inner-join miss: `drop`, `dlq`, or `error`. |
| `max_buffered_keys` | no | `0` | Maximum distinct join keys kept in memory, `0` means unlimited. |
| `max_buffered_records` | no | `0` | Maximum total join records kept in memory, `0` means unlimited. |
| `state_backend` | no | | Runtime join buffer backend. Only `redis` is allowed and it requires deployment Redis config. |
| `state_pipeline` | no | pipeline name | Pipeline namespace for persisted join buffers. Runtime injects the pipeline name when omitted. |
| `state_node` | no | transform node id | Node namespace for persisted join buffers. Runtime injects the transform node id when omitted. |
| `state_ttl_seconds` | no | `0` | TTL for persisted join buffers. `0` uses `join_window_sec`. |

When `state_backend` is enabled, `join` persists each join key's buffered
records after every update and restores non-expired records on startup. This
improves crash/restart recovery for stream-stream joins, but it does not by
itself provide exactly-once semantics across Kafka offsets, state snapshots, and
sink commits.

When `max_buffered_keys` or `max_buffered_records` is exceeded, `join` rejects
the current record with an error instead of growing unbounded state. The existing
pipeline retry/DLQ path handles that error, and `state_limit_exceeded` is exposed
through transform metrics.

### `window`

Windowed aggregation. The production configuration path exposes only `tumbling`; `sliding` / `session` are not supported by the pipeline spec.

```yaml
transforms:
  - type: window
    config:
      window_type: tumbling
      window_size_seconds: 60
      allowed_lateness_seconds: 10
      group_by: [region, tier]
      aggregates:
        order_count:
          func: count
        total_amount:
          func: sum
          field: amount
      state_backend: redis
      state_pipeline: orders-wide-table
      state_node: window-orders
```

| Field | Required | Default | Description |
| --- | --- | --- | --- |
| `window_type` | no | `tumbling` | Only `tumbling` is supported. |
| `window_size_seconds` | no | `60` | Fixed window size. |
| `allowed_lateness_seconds` | no | `0` | Allowed event-time lateness. |
| `group_by` | no | | Group-by fields. |
| `aggregates` | yes | | Aggregation definitions. Supports `count`, `sum`, `avg`, `min`, `max`, `first`, `last`. |
| `state_backend` | no | | Runtime tumbling-window state backend. Only `redis` is allowed and it requires deployment Redis config. |
| `state_pipeline` | no | pipeline name | Pipeline namespace for persisted window state. Runtime injects the pipeline name when omitted. |
| `state_node` | no | transform node id | Node namespace for persisted window state. Runtime injects the transform node id when omitted. |
| `state_ttl_seconds` | no | `0` | TTL for persisted window state, `0` means no expiry. |

When `state_backend` is enabled, `window` persists buffered tumbling-window
aggregate state and restores it on startup, so records accumulated before a
restart can still contribute to the final aggregate. This is a recovery aid for
at-least-once pipelines; it does not make window emission transactional with
Kafka offsets or downstream sink commits.

### `dbt`

Optional bridge that stages a batch into a source table, runs a dbt model, and
reads the model output as records. Phase 1 supports `postgres` and `duckdb`
adapters only. dbt is **not** a core dependency — the host must provide a
working `dbt` CLI plus adapter (`dbt-postgres` / `dbt-duckdb`).

```yaml
transforms:
  - type: dbt
    config:
      project_dir: /etc/etl/dbt/my_project
      model_name: transformed_orders
      source_schema: etl_staging
      source_table: orders_raw
      target_schema: etl_output
      target_table: transformed_orders
      adapter: postgres
      dsn: postgres://user:pass@localhost:5432/etl?sslmode=disable
      threads: 4
      target: dev
      exec_timeout_sec: 600
      write_mode: replace
```

| Field | Required | Default | Description |
| --- | --- | --- | --- |
| `project_dir` | yes | | Path to the dbt project (must contain `dbt_project.yml`). |
| `model_name` | yes | | Model passed to `dbt run --select`. |
| `source_table` | yes | | Staging table for upstream records. |
| `source_schema` | no | | Staging schema. |
| `target_schema` | no | `source_schema` | Schema of the dbt output table. |
| `target_table` | no | `model_name` | dbt output table name. |
| `adapter` | no | `postgres` | `postgres` or `duckdb` (phase 1). |
| `dsn` | for postgres | | Connection used to stage rows and read output. |
| `path` | for duckdb | | DuckDB database file path. |
| `threads` | no | `4` | dbt `--threads`. |
| `target` | no | `dev` | dbt target name. |
| `dbt_binary` | no | `dbt` | Path to the dbt executable. |
| `profiles_dir` | no | temp dir | Existing profiles dir; otherwise OpenETL-Go generates one. |
| `exec_timeout_sec` | no | `600` | Subprocess timeout. |
| `write_mode` | no | `replace` | `replace` truncates the staging table per batch; `insert` appends. |
| `full_refresh` | no | `false` | Pass `--full-refresh`. |
| `vars` | no | | Optional dbt `--vars` map. |

Prerequisite: install `dbt-core` and the matching adapter on the runtime host.
Non-zero dbt exit codes and timeouts surface as transform errors so the pipeline
retry/DLQ path can handle the batch. Checkpoint advances only after a successful
batch write downstream (same as other batch transforms).

### `deduplicate`

Drops repeated records by a composite key. By default it keeps the recent key
set in memory. For crash/restart recovery, enable the Redis `StateStore`
backend.

```yaml
transforms:
  - type: deduplicate
    config:
      keys: [order_id]
      window_size: 10000
      state_backend: redis
      state_pipeline: orders-wide-table
      state_node: dedup-orders
      state_ttl_seconds: 86400
```

| Field | Required | Default | Description |
| --- | --- | --- | --- |
| `keys` | yes | | Fields forming the dedup key. |
| `window_size` | no | `10000` | Process-local ring size for recently seen keys. |
| `state_backend` | no | | Runtime deduplicate state backend. Only `redis` is allowed and it requires deployment Redis config. |
| `state_pipeline` | no | pipeline name | Pipeline namespace for persisted dedup keys. Runtime injects the pipeline name when omitted. |
| `state_node` | no | transform node id | Node namespace for persisted dedup keys. Runtime injects the transform node id when omitted. |
| `state_ttl_seconds` | no | `0` | TTL for persisted dedup keys, `0` means no expiry. |

### `lua`

```yaml
transforms:
  - type: lua
    config:
      script: |
        record.data.name = string.upper(record.data.name)
        return record
```

| Field | Required | Description |
| --- | --- | --- |
| `script` | yes | Lua script code. Receives `record` table and `metadata` table. |

### `ts` / `javascript` / `js`

Requires a CGO build with QuickJS enabled. The function receives a full
`core.Record` JSON object and may return `null` / `undefined` / `false` to drop
the input, one full record object, one plain data object, or an array of record
objects / data objects for one-to-many parser flows.

```yaml
transforms:
  - type: javascript
    config:
      script: |
        function transform(record) {
          return record.data.items.map(function(item) {
            return {
              data: {
                order_id: record.data.id,
                sku: item.sku,
                qty: item.qty
              },
              metadata: {
                table: "order_items"
              }
            }
          })
        }
```

| Field | Required | Description |
| --- | --- | --- |
| `script` | yes | TypeScript/JavaScript function body or function declaration. |
| `code` | no | Alias for `script`. |
| `timeout_ms` | no | Per-input-record script timeout in milliseconds. QuickJS timeout granularity is seconds, with sub-second values rounded up. |

## Runtime APIs For Config Workflows

- Validate spec: `POST /api/v2/specs/validate` — returns idempotency warnings for dangerous source/sink combos
- Connection catalog: `GET/POST /api/v2/connections`, `GET/PUT/DELETE /api/v2/connections/{name}`, `POST /api/v2/connections/{name}/test` — stores reusable source/sink/transform configs, masks secret fields in responses, and records last health status
- Test ad-hoc connection: `POST /api/v2/connections/test`
- Connector descriptors: `GET /api/v2/connectors/descriptors` — returns Connector Descriptor v1 records merged from registry, config schema, secret markers, capabilities, maturity metadata, and readiness gates
- Transform dry-run: `POST /api/v2/transforms/dry-run` — returns `records`/`output_count` for multi-output transforms such as `flat_map` / `udtf` / `javascript`
- Reload specs: `POST /api/v2/specs/reload`
- Plugin schema: `GET /api/v2/plugins/schema` — returns typed field schemas with secret markers

## Stateful Processing Foundation

Stateful transforms use the `StateStore` v1 contract in `internal/etl/state`. It currently has:

- `MemoryStore` for tests and development.
- `RedisStore` for runtime state/cache with TTL, snapshot/restore, and state size stats.
- `SQLiteStore` remains only as a local test/reference implementation; SQLite/MySQL/PostgreSQL runtime storage is for checkpoint/metadata and must not be configured as state/cache backends.
- `checkpoint.Envelope` for stateful checkpoint payloads. It groups the source position, per-node state snapshot versions, sink commit metadata, and the documented `at_least_once` delivery mode in one JSON payload while remaining distinguishable from legacy source positions.

`lookup`, `join`, `window`, and `deduplicate` can use `StateStore` through
`state_backend: redis` when `etl.state.redis.addr` or `ETL_STATE_REDIS_ADDR` is configured. `lookup` persists refreshed dimension-cache rows and
can restore the latest non-expired snapshot when the dimension query fails;
`join` persists buffered interval-join records by join key; `window` persists
buffered tumbling-window aggregates; `deduplicate` persists seen keys across
restarts. Complex window semantics such as sliding/session, side outputs, and
transactional emission are outside the current ETL runtime boundary.

When a pipeline is built by the linear runner or DAG executor, stateful
transforms with `state_backend` enabled automatically receive `state_pipeline`
from the pipeline name and `state_node` from the transform/node id. Set these
fields only when you need an explicit shared or migrated state namespace.

The linear runner and DAG executor now save checkpoint envelopes that bind the
source position, latest state snapshot versions, and sink acknowledgement
metadata after a successful sink write. They unwrap the source position again
before reopening the source. If state snapshot or sink acknowledgement metadata
collection fails, the source checkpoint is not advanced.

`deduplicate`, `lookup`, `join`, and `window` also expose basic state metrics
when `state_backend` is enabled. `/api/v2/metrics` includes `state_metrics`
entries per node, and Prometheus `/metrics` exports:

- `etl_state_keys{pipeline,node}`
- `etl_state_bytes{pipeline,node}`
- `etl_state_updated_timestamp_seconds{pipeline,node}`

`deduplicate` exposes `processed`, `passed`, `duplicate_dropped`,
`memory_duplicate_dropped`, `state_duplicate_dropped`, and `evicted_keys` in
`/api/v2/metrics` as `transform_metrics` and in Prometheus as
`etl_transform_metric_total{pipeline,node,transform,metric}`.

`lookup` exposes `processed`, `hit`, `miss`, `missing_key`, `miss_null`,
`miss_dlq`, `miss_error`, `refresh_success`, `refresh_error`,
`refresh_error_dlq`, `restore_success`, `scan_error`, and
`cache_limit_exceeded` through the same `transform_metrics` and Prometheus
counter family. These counters make dimension-cache hit ratio, miss handling,
stale-state restore, external dependency failures, row scan failures, and
cache-cap pressure visible.

`join` also exposes domain counters in `/api/v2/metrics` as `transform_metrics`
and in Prometheus as `etl_transform_metric_total{pipeline,node,transform,metric}`.
Current join metrics are `hit`, `miss`, `miss_dropped`, `miss_dlq`, and
`miss_error`, and `state_limit_exceeded`.

`window` exposes `accumulated`, `late_dropped`, `emitted_records`,
`emitted_windows`, and `flushed_records` through the same `transform_metrics`
and Prometheus counter family.

## Connector Descriptor And Plugin ABI

`GET /api/v2/connectors/descriptors` returns Connector Descriptor v1 records. Each descriptor includes:

- `kind`, `type`, `version`, `registered`
- typed config `fields`
- `required` and `secret_fields`
- `capabilities`
- evidence-driven `maturity`: `production`, `beta`, `experimental`, or `dev-only`
- `readiness`: machine-readable gates for registry/config schema, schema/preflight, checkpoint or replay absorption, and e2e evidence. This helps UI/wizard flows explain production gaps without replacing the maturity value.

WASM plugins use Plugin ABI v1 metadata in `internal/etl/plugin/pluginsystem`:

- ABI string: `openetl.plugin.abi/v1`
- Minimum runtime contract: `openetl-runtime/v1`
- Required entrypoints: source plugins export `read`, sink plugins export `write`, transform plugins export `transform`
- Transform output contract: empty output, `null`, or `false` drops the input; a JSON record object or plain data object emits one record; an array of record/data objects emits multiple records through the batch transform path
- Config field types: `string`, `int`, `bool`, `float`, `string_array`, `map`
- `/api/v2/plugins/install` accepts an optional multipart `manifest` JSON field. Explicit manifests are validated before the WASM file is loaded; legacy uploads without a manifest are reported as `manifest_validated=false`.
- `/api/v2/plugins/compile` is transform-only. Source and sink plugins must be compiled offline and installed through `/api/v2/plugins/install`.

See `docs/plugin-abi-v1.md` for the manifest shape, compatibility matrix, and deprecation policy.

## Idempotency Warnings

Spec validation (`POST /api/v2/specs/validate`) returns warnings for potentially dangerous combinations:

- CDC source + file/S3 sink: no deduplication, risk of duplicates on restart
- `mysql_batch` + `mysql` sink with `batch_mode: insert`: duplicate key errors on re-run
- CDC source + append-only sink: UPDATE/DELETE written as rows, not mutations

## Pipeline resource budgets (CH-C5)

An explicit `resource_budget` enables retained-record limits on a standalone linear pipeline
or its local shards. Omitted budgets retain the existing queue behavior. Omitted or zero-valued
fields in an explicit budget use these defaults; unknown budget keys and negative limits are rejected:

```yaml
resource_budget:
  max_inflight_records: 10000
  max_inflight_bytes: 67108864
  max_batch_records: 1000
  max_batch_bytes: 8388608
  max_parallelism: 4
```

`batch_size` must fit `max_batch_records`; in-flight limits must fit a full batch per active
shard. Local shards share one pipeline pool. Byte charges include a record's JSON encoded
length and retained `Metadata.RawPayload` bytes; they are estimates of retained data, not
heap/RSS isolation. Oversized input or complete transform output fails before sink write,
fences checkpoint advancement, and remains replayable. Budgeted `mysql_batch` uses single-row
reads to avoid unaccounted page buffers; measure this tradeoff with your workload.

The API exposes per-pipeline `resource_budget` in `/api/v2/metrics`, and process admission/heap
in `GET /api/v2/resources`. Prometheus exposes `etl_inflight_*`, `etl_max_*`,
`etl_backpressure_wait_*`, `etl_resource_*`, and `etl_process_heap_*`; resource series include
`pipeline_id` to distinguish equal display names. Heap metrics describe the whole process.

Process admission is configured by `etl.resources.maxRunningPipelines` or
`ETL_MAX_RUNNING_PIPELINES` (default `0`, no limit). At capacity, start/resume returns HTTP 429
with `resource_admission_rejected`, creates no run-history row, and does not mark the pipeline
failed. Retry after a run finishes. Startup cleanup holds its slot until `Done`.

DAG budgets retain an input lease across routes and every target buffer, and only checkpoint
a contiguous source prefix after all destinations finish. Graph stages count toward
`max_parallelism`; oversized routed output fails without advancing its source cursor.
Multi-sink DAGs retain the explicit `allow_unsafe` contract and at-least-once semantics.
Distributed resource scheduling is outside this standalone profile. Fixed-profile capacity
and recovery evidence is in `docs/iterations/IT-12-runtime-operations/evidence/r3.md`;
final H1/C5/C6 candidate evidence is in `docs/iterations/IT-12-runtime-operations/evidence/r5.md`. Connector/plugin temporary allocations
and state stores require separate sizing. No production maturity upgrade is implied.

## Diagnostic timeline

`etl.diagnostics` configures retention/maxRows/queueSize/sampleEvery (defaults24h/10000/256/10).
`GET /api/v2/events` uses a stable pipeline UUID and ascending `after` cursor.
See [diagnostic-events.md](./diagnostic-events.md) for event boundaries, sampling,
observer failure, bounded persistence and backup/downgrade semantics.
