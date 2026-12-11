# ETL/CDC 快速入门

先运行一条 **MySQL 已有数据＋持续变更 → ClickHouse** 的示例，再接入自己的库表。
默认路径是 `Source -> Transform -> Sink`，使用同一份 YAML/API/UI spec。
这是本机隔离演示；生产部署与幂等/恢复边界见[生产检查清单](#6-生产部署检查清单)和[产品定位](./positioning.zh.md)。

## 1. 准备凭据并启动

在项目根目录执行。需要 Docker Compose 或 Podman Compose；仅启动 MySQL、ClickHouse 与 OpenETL app。

```bash
# 只创建一次，不覆盖已有 .env 或加密密钥。
./hack/quickstart-env.sh

docker compose --env-file .env -f docker-compose.quickstart.yml up -d --build
# Podman: 把 docker 换成 podman；同时安装其 Compose provider。
```

新建 `.env` 包含本机凭据，权限为仅当前用户可读；已有文件保持原内容。凭据和临时文件已排除出 Git 和镜像构建上下文。
Compose 缺少 token/key 会在启动前解释所缺变量。**不要在复用数据时重新生成加密密钥**。
Shell 环境变量优先于 env-file；若已有配置，请使用与旧数据匹配的 key。

打开 `http://localhost:8000`，在 API Token 设置中填入 `.env` 的 `ETL_API_TOKEN`。
健康检查可访问；管道/连接等 API 必须带 token。

| 服务 | 本机地址 | app 容器访问地址 | 演示账号 |
| --- | --- | --- | --- |
| Web UI/API | `http://localhost:8000` | — | `.env` 中的 API token |
| MySQL 来源 | `127.0.0.1:13306` | `mysql:3306` | `etl` / `etl123`，仅本机演示 |
| ClickHouse 目标 | `http://127.0.0.1:8124` | `clickhouse:8123` | `default` / `clickhouse`，仅本机演示 |

连接由 app 服务端访问，容器内不要把 `localhost` 当成另一个数据库容器。
可在 env-file 设置 `QUICKSTART_MYSQL_PASSWORD`、`QUICKSTART_MYSQL_ROOT_PASSWORD`、
`QUICKSTART_CLICKHOUSE_PASSWORD` 改变 fresh demo 的密码；复用旧卷不会修改已有数据库账号。

## 2. 确认首批数据，再接入自己的库表

### 先确认默认示例

fresh MySQL 初始化后已有 100 行合成 `orders`。app 默认仅加载
[`quickstart-orders-live`](../pipes-quickstart/first-sync/mysql-orders-to-clickhouse.yaml)：

- 来源为 `mysql_snapshot_cdc`：先复制已有数据，再从保存的 binlog handoff 持续接收增删改。
- 无 Transform，目标为独立的 `orders_current`，不会覆盖早期示例的 `orders` 目标或冒用旧 CDC checkpoint。
- 目标使用源序版本与 `ReplacingMergeTree(_version, _is_deleted)`。UPDATE/DELETE 会产生版本/删除标记，
  用 `FINAL` 查询当前业务数据，物理行数不等于当前订单数。
- 自动建表保留 Describe 提供的源列可空属性，示例的 `note` 包含 NULL。
  已有目标列不能接收 NULL 时会报告写入错误；请明确修复列类型或配置转换。

在 Pipelines 中查看 `quickstart-orders-live`。可用实际目标查询核对首批：

```bash
docker compose --env-file .env -f docker-compose.quickstart.yml exec clickhouse \
  sh -c 'clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --query "SELECT count() FROM dzh3136_go.orders_current FINAL"'
# fresh demo 在首批交付后返回 100。
```

### 接入自己的数据

在现有 **Create from wizard** 中选择数据库同步，选择真实来源/目标连接与库表。
需要同步已有数据时选择 `mysql_snapshot_cdc`，仅增量 `mysql_cdc` 不会自动复制历史行。
来源需要 SELECT、复制和一致快照所需权限；预检失败按具体字段/权限提示修复。

选择独立目标表，确认实际主键、auto-create/DDL、`source_order` 与删除语义。
先不配置 Transform；用户主动添加清洗步骤时保留它，并核对该形状支持的验证范围。
执行 **Validate + preflight**，分别查看创建和启动的实际结果。
默认不要求使用 Designer、AI、worker 或编写脚本；已有高级 YAML/API 入口仍可使用。

同一个 MySQL 库需要同步多张表时，在来源步骤切换多表选择，只勾选所需表。
向导读取真实主键并为每张表保留独立键；ClickHouse 默认按 `{table}_synced` 路由，
使用 `pk_columns_from_metadata` 与 `source_order`。在逐表预检中确认目标、历史数据覆盖、
键和建表预览；不可达/高级配置的 unknown 表示尚未验证，不代表已经可以安全写入。

进入同一任务的核验页，直接勾选要核验的表。报告比较当前业务行与共同摘要，
行数相同仍可能内容不同；count-only、不支持类型和读取故障不会显示内容已核验。

首次提交前向导保留提交身份；保存响应丢失或刷新后先查回执，使用原任务 ID 恢复。
已经保存但启动失败时，修复连接后只重试启动；结果未知、回执过期或存储不可读时按页面提示处理，
不要自行用另一个草稿替代原任务。任务概览会分别显示读侧进度、目标确认写入、空表和 DLQ；
读完快照不等于交付，未建空目标也不等于数据丢失，可按真实预检 DDL 建表后核验 0/0。

最近核验摘要在刷新和应用重启后保留表范围、方法及时间，不保存业务行样本。
观察到新读写、配置/连接变更、重启或超过一分钟后显示历史结果；连接不可读显示未知。
历史 match 只说明记录时间的核验范围，需重新核验当前数据；两端查询不是同一事务快照。
需要补传时先修复目标问题，在 DLQ 页做真实 dry-run，再明确确认 replay 并查看剩余量。
单表重同步也需先停止整个任务：其他表会一起暂停，共享 checkpoint 和 binlog anchor。
重同步不清目标，也不自动处理目标多余行；完成后重新核验每张受影响的表。

YAML 用户可从首例复制一份，改成自己的连接、数据库、表、唯一 pipeline name 和独立目标。
在当前 Compose 下，替换 specs 挂载需要重新创建 app 容器；仅在已挂载的目录里增加文件才会被热加载。
示例与更早的仅增量/批量管道区别见 [pipes-quickstart 说明](../pipes-quickstart/README.md)。

### 重启、更新配置与旧数据

```bash
# 保留相同 .env：重新创建 app 才会应用新的环境变量。
docker compose --env-file .env -f docker-compose.quickstart.yml up -d --force-recreate etl

# 停止而不删除数据，之后用相同项目名/.env 再 up。
docker compose --env-file .env -f docker-compose.quickstart.yml down
```

旧 MySQL 数据卷不会重新运行新初始化 SQL，也不会变成 100 行样例或自动补复制权限。
旧 app 卷里的 pipeline/checkpoint 仍会恢复；改变 YAML 挂载不会自动删除它们。
如需纯净演示，选择独立 Compose 项目名与卷；只有明确决定丢弃演示数据后才使用 `down -v`。
不要把旧 `mysql_cdc` 的名字/checkpoint 改装成 `mysql_snapshot_cdc`，也不要混用不同源 lineage 的版本域。

生产请使用 [production 配置与部署](../manifest/examples/config.production.yaml)、
`docker-compose.yml` 与下方检查清单，不把演示账号/HTTP 配置作为生产默认。

## 3. 管道管理

```bash
# 从本例生成的 .env 读取 token，不执行文件内容。
TOKEN="$(sed -n 's/^ETL_API_TOKEN=//p' .env)"

# 列出所有管道
curl -H "X-API-Token: $TOKEN" http://localhost:8000/api/v2/pipelines

# 启动 / 停止 / 暂停 / 恢复
curl -X POST -H "X-API-Token: $TOKEN" http://localhost:8000/api/v2/pipelines/my-pipeline/start
curl -X POST -H "X-API-Token: $TOKEN" http://localhost:8000/api/v2/pipelines/my-pipeline/stop
curl -X POST -H "X-API-Token: $TOKEN" http://localhost:8000/api/v2/pipelines/my-pipeline/pause
curl -X POST -H "X-API-Token: $TOKEN" http://localhost:8000/api/v2/pipelines/my-pipeline/resume

# 查看指标
curl -H "X-API-Token: $TOKEN" http://localhost:8000/api/v2/metrics

# Prometheus 格式
curl http://localhost:8000/metrics
```

---

## 4. 连接器一览

| 类型 | 连接器 | 说明 |
|------|--------|------|
| **Source** | `mysql_cdc` | MySQL binlog 增量（支持 GTID） |
| | `mysql_snapshot_cdc` | MySQL 全量+增量无缝衔接 |
| | `mysql_batch` | MySQL 批量读取（支持自定义 SQL） |
| | `postgres_cdc` | PostgreSQL 逻辑复制（pgoutput） |
| | `kafka` | Kafka 消费者组 |
| | `redis` | Redis SCAN 全量读取 |
| | `file` | 文件读取（JSONL/CSV） |
| | `http` | HTTP API 分页轮询 |
| **Sink** | `clickhouse` | ClickHouse（自动建表 / Schema 漂移 / DDL 翻译） |
| | `mysql` | MySQL（INSERT / UPSERT / DELETE，自动建表） |
| | `postgres` | PostgreSQL（INSERT / UPSERT，自动建表） |
| | `kafka` | Kafka 生产者（支持幂等） |
| | `elasticsearch` | ES 批量索引（多 host 轮询，429 重试） |
| | `doris` | Doris（Stream Load + MySQL 协议 DELETE） |
| | `redis` | Redis（HASH/STRING/LIST 三种模式） |
| | `s3` | S3/MinIO（Parquet/JSON，分片上传） |
| | `jdbc` | 任意 JDBC 数据库 |
| | `file_sink` | 本地文件输出 |
| **Transform** | `filter`、`project`、`select_fields`、`flat_map`、`udtf`、`rename`、`add_field`、`drop_field`、`type_convert` | 基础转换 |
| | `deduplicate`、`validate` | 数据清洗 |
| | `lua` | Lua 脚本（内联，gopher-lua 纯 Go） |
| | `normalize_envelope`、`debezium_cdc`、`cdc_policy`、`ddl_guard`、`lookup`、`window` | Kafka envelope/CDC 策略 / 维表 JOIN / tumbling 窗口聚合 |
| | `join` | 流流 interval JOIN，可选 Redis 状态恢复；生产级 crash/rebalance 认证仍在 roadmap 中 |
| | `router`、`fanout`、`tap` | 条件路由 / 扇出 / 旁路 |
| | `enricher`、`lookup` | 数据增强 / 维表查找 |
| | `rate_limiter` | 流量控制 |

---

## 5. 关键配置说明

| 配置项 | 默认值 | 说明 |
|--------|--------|------|
| `batch_size` | 1000 | 每批最大记录数 |
| `flush_interval_ms` | 1000 | 批次 flush 间隔（毫秒） |
| `checkpoint_interval_sec` | 30 | 检查点保存间隔（秒） |
| `backpressure_buffer` | 100 | Source↔Sink 缓冲区大小 |
| `parallelism.sharding.logical_shards` | 1 | 稳定分片命名空间 |
| `parallelism.execution.max_active_shards` | logical shards | standalone 活跃 shard 并发 |
| `parallelism.execution.transform_workers` | 1 | 批内无状态逐记录 transform worker 数 |
| `parallelism.execution.sink_concurrency` | 不限制 | standalone shard 间并发 sink 写入数 |
| `retry.max_attempts` | 3 | 最大重试次数 |
| `retry.initial_interval_ms` | 1000 | 初始重试间隔 |
| `retry.max_interval_ms` | 30000 | 最大重试间隔 |
| `dlq.enable` | true | 是否启用死信队列 |

---

## 6. 生产部署检查清单

- [ ] 设置 `ETL_API_TOKEN` 环境变量
- [ ] 设置 `ETL_SPEC_ENCRYPTION_KEY` 加密 spec
- [ ] 配置 TLS（`ETL_TLS_CERT`、`ETL_TLS_KEY`），并把 `ETL_TLS_SERVER_NAME` 设为证书 SAN
- [ ] 配置告警渠道（`ALERT_DINGTALK_WEBHOOK` / `ALERT_FEISHU_WEBHOOK` / `ALERT_SLACK_WEBHOOK`）
- [ ] 设置 DLQ 过期（`ETL_DLQ_TTL=168h`）
- [ ] 设置 audit / run-history 过期（`ETL_AUDIT_TTL=720h`、`ETL_RUN_HISTORY_TTL=168h`，否则控制面 sqlite 会无限膨胀）
- [ ] **多 streaming pipeline 或慢盘生产环境，控制面 storage 后端用 MySQL/PostgreSQL 而非 sqlite**（sqlite 单写连接下，高频 DLQ/audit/checkpoint 争用会导致 checkpoint 写入排队超时阻塞；见 `docs/ROADMAP.zh.md` BUG-3）
- [ ] 验证所有 CDC 管道使用幂等 sink（UPSERT 模式）
- [ ] 数据库用户授予复制权限（`REPLICATION SLAVE`、`REPLICATION CLIENT`）
- [ ] MySQL binlog 配置 `ROW` 格式 + `FULL` row image
- [ ] PostgreSQL 配置 `wal_level=logical`
- [ ] 设置资源限制（Docker 或 systemd 的 CPU/内存限制）

上方 quickstart compose 仍是 HTTP 演示环境。生产 `docker-compose.yml`
通过 `https://localhost:8000` 提供 UI 和代理 API；`8001` 同样为 HTTPS，
通常只保留在内部网络。

---

## 7. 常见问题

### Q: 管道创建失败提示 "unsafe pipeline"？
CDC 源 + 非幂等 sink（file_sink/s3）会被拦截。请使用 MySQL/ClickHouse/Doris 的 UPSERT 模式，或在 spec 中显式设置 `allow_unsafe: true`。

### Q: 如何从特定时间点回填数据？
```yaml
source:
  type: mysql_cdc
  config:
    start_from: "2026-06-01T00:00:00Z"  # RFC3339 时间戳
    # 或指定 binlog 位置:
    # start_from: "binlog:mysql-bin.000003:12345"
    # 或指定 GTID:
    # start_from: "gtid:3E11FA47-...:1-100"
```

### Q: 如何暂停管道不丢数据？
使用 `pause`（而非 `stop`）。Pause 暂停源读取但保留 checkpoint，`resume` 从同一位置继续。

### Q: DLQ 中的记录如何查看和重放？
DLQ 页面点击每条的 "▼ Data" 展开查看完整 JSON 数据。支持按条件过滤重放：
```bash
# 按错误信息过滤重放
curl -X POST -H "X-API-Token: $TOKEN" \
  'http://localhost:8000/api/v2/dlq/my-pipeline/replay?error_contains=Duplicate'

# 按时间范围重放
curl -X POST -H "X-API-Token: $TOKEN" \
  'http://localhost:8000/api/v2/dlq/my-pipeline/replay?from=2026-06-01T00:00:00Z'

# 按稳定 DLQ ID 单条重放或删除
curl -X POST -H "X-API-Token: $TOKEN" \
  'http://localhost:8000/api/v2/dlq/my-pipeline/123/replay'
curl -X DELETE -H "X-API-Token: $TOKEN" \
  'http://localhost:8000/api/v2/dlq/my-pipeline/123'
```

### Q: 管道启动后无数据？
检查 preflight 结果：
```bash
curl -X POST -H "X-API-Token: $TOKEN" \
  -H "Content-Type: application/json" \
  -d @pipes/my-pipeline.yaml \
  http://localhost:8000/api/v2/specs/validate
```
常见原因：binlog 格式错误、复制权限不足、源表不存在、网络不通。

### Q: 如何监控管道运行状态？
- **Web UI**：Dashboard 页面查看实时指标
- **Prometheus**：`curl http://localhost:8000/metrics`
- **API**：`curl -H "X-API-Token: $TOKEN" http://localhost:8000/api/v2/metrics`
- **日志**：设置 `LOGGER_FORMAT=json` 输出结构化 JSON 日志

### Q: ClickHouse 自动建表的字段类型不对？
自动建表通过采样数据值推断类型。如需精确类型映射，请先在 ClickHouse 中手动建表，然后设置 `auto_create: false`。

### Q: 分布式部署如何配置？
```yaml
# Master 节点
etl:
  role: master
  storage:
    type: mysql
    # ... MySQL 连接配置

# Worker 节点
etl:
  role: worker
  storage:
    type: mysql
    # ... 相同的 MySQL 连接配置
```
Master 负责任务调度，Worker 执行分片任务。Worker 崩溃后分片自动重分配到其他 Worker。

---

## 8. 示例管道

`pipes/` 目录包含完整示例：
- `file-to-file.yaml` — 最简 file→file
- `mysql-batch-to-mysql.yaml` — MySQL 批量同步
- `mysql-cdc-to-clickhouse.yaml` — MySQL CDC→ClickHouse（自动建表）
- `order-realtime-analytics.yaml` — 窗口聚合 + JOIN 实时分析
- `ultimate-complex-demo.yaml` — DAG 多源多汇复杂场景

---

## 9. 获取帮助

- **GitHub Issues**：报告 Bug / 功能需求
- **API Docs**：`/api/v2/docs`（Swagger UI）
- **示例管道**：`pipes/` 目录
- **配置参考**：[`docs/etl-config-schema.zh.md`](./etl-config-schema.zh.md)
- **API 参考**：[`docs/etl-api.zh.md`](./etl-api.zh.md)
