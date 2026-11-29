# ETL/CDC Quick Start

Run one **existing MySQL table + continuous CDC → ClickHouse** example, then connect your own table.
YAML, API and UI operate the same `Source -> Transform -> Sink` spec.
This is a local disposable demo; use the [production checklist](#6-production-deployment-checklist)
and [product positioning](./positioning.md) for production guidance.

## 1. Prepare credentials and start

From the repository root, with Docker Compose or Podman Compose installed:

```bash
./hack/quickstart-env.sh
docker compose --env-file .env -f docker-compose.quickstart.yml up -d --build
# Podman users: replace docker with podman.
```

The helper creates a mode-0600 `.env` once and preserves an existing file/key.
Credentials and temporary files are excluded from Git and the image build context.
Keep the original encryption key when reusing data. Shell variables override
values in env-file, so use the key matching your stored metadata.
Compose explains missing token/key inputs before starting.

Open `http://localhost:8000` and enter `ETL_API_TOKEN` from `.env` in the API Token settings.
Health remains reachable; pipeline/connection operations require the token.

| Service | Host address | Address used by the app | Demo account |
| --- | --- | --- | --- |
| Web UI/proxied API | `http://localhost:8000` | — | API token from `.env` |
| MySQL | `127.0.0.1:13306` | `mysql:3306` | `etl` / `etl123`, local demo only |
| ClickHouse HTTP | `http://127.0.0.1:8124` | `clickhouse:8123` | `default` / `clickhouse`, local demo only |

Only MySQL, ClickHouse and the app are started. Connections originate in the app,
so `localhost` does not identify another database container.
Optional env-file values `QUICKSTART_MYSQL_PASSWORD`, `QUICKSTART_MYSQL_ROOT_PASSWORD`
and `QUICKSTART_CLICKHOUSE_PASSWORD` customize fresh demo passwords; existing
volumes do not recreate database accounts or change their passwords.

## 2. Verify the example, then use your own table

### Existing data and subsequent changes

Fresh MySQL initialization creates 100 synthetic `orders`. The app loads only
[`quickstart-orders-live`](../pipes-quickstart/first-sync/mysql-orders-to-clickhouse.yaml):

- `mysql_snapshot_cdc` copies existing rows, then resumes CDC from its saved binlog handoff.
- No Transform is configured. The separate `orders_current` target/name does not
  reinterpret a legacy CDC checkpoint or replace an earlier demo table.
- Source-owned versions and `ReplacingMergeTree(_version, _is_deleted)` absorb replay.
  UPDATE/DELETE retain versions/tombstones; read current business rows with `FINAL`.
- Auto-create preserves source nullability from Describe; the fixture includes NULL notes.
  NULL values sent to a non-nullable existing column report a write error; explicitly
  repair the target type or configure a transform.

Inspect `quickstart-orders-live` in Pipelines. Verify its first delivery with the actual target query:

```bash
docker compose --env-file .env -f docker-compose.quickstart.yml exec clickhouse \
  sh -c 'clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --query "SELECT count() FROM dzh3136_go.orders_current FINAL"'
# A fresh demo returns 100 after its initial delivery.
```

### Connect your own data

Use **Create from wizard**, choose database sync and select actual source/target
connections and a table. Choose `mysql_snapshot_cdc` for existing rows plus later
changes; `mysql_cdc` alone does not backfill historical rows.
The source account needs SELECT, replication and consistent-snapshot permissions.
Use field/permission remediation when preflight fails.

Choose an independent target table; confirm its key, auto-create/DDL,
`source_order` and deletion semantics. Leave Transform empty for the first path;
if you add cleansing, retain it and check the supported verification scope.
Run **Validate + preflight** and review create and start results separately.
Designer/AI/worker/script configuration is not required; advanced YAML/API inputs remain available.

YAML users may copy the first spec with their own connections, table, unique
pipeline name and independent target. Changing the Compose specs mount requires
recreating the app; hot reload applies only to files inside an already mounted
spec directory. See [example modes](../pipes-quickstart/README.md).

### Restart and existing data

```bash
# Keep the same key; recreate the app to apply environment changes.
docker compose --env-file .env -f docker-compose.quickstart.yml up -d --force-recreate etl
# Stop without deleting data.
docker compose --env-file .env -f docker-compose.quickstart.yml down
```

An existing MySQL volume does not rerun the new initializer, gain 100 sample rows
or automatically gain replication permissions. Stored app pipelines/checkpoints
are retained; changing mounts does not delete them. Use an independent Compose
project/volumes for a clean demo. Use `down -v` only after explicitly choosing to
discard this demo's data. Do not reuse a `mysql_cdc` checkpoint under a
`mysql_snapshot_cdc` spec, or mix version domains from different source lineages.

Production uses [production config](../manifest/examples/config.production.yaml),
`docker-compose.yml` and the checklist below, with its own credentials/TLS/backup settings.

## 3. Pipeline Management

```bash
# Read the token from the generated demo .env without executing its contents.
TOKEN="$(sed -n 's/^ETL_API_TOKEN=//p' .env)"

# List all pipelines
curl -H "X-API-Token: $TOKEN" http://localhost:8000/api/v2/pipelines

# Start / Stop / Pause / Resume
curl -X POST -H "X-API-Token: $TOKEN" http://localhost:8000/api/v2/pipelines/my-pipeline/start
curl -X POST -H "X-API-Token: $TOKEN" http://localhost:8000/api/v2/pipelines/my-pipeline/stop
curl -X POST -H "X-API-Token: $TOKEN" http://localhost:8000/api/v2/pipelines/my-pipeline/pause
curl -X POST -H "X-API-Token: $TOKEN" http://localhost:8000/api/v2/pipelines/my-pipeline/resume

# View metrics
curl -H "X-API-Token: $TOKEN" http://localhost:8000/api/v2/metrics

# Prometheus format
curl http://localhost:8000/metrics
```

---

## 4. Connector Reference

| Category | Connector | Description |
|----------|-----------|-------------|
| **Source** | `mysql_cdc` | MySQL binlog CDC (supports GTID) |
| | `mysql_snapshot_cdc` | MySQL full snapshot + incremental CDC handoff |
| | `mysql_batch` | MySQL batch read (supports custom SQL queries) |
| | `postgres_cdc` | PostgreSQL logical replication (pgoutput) |
| | `kafka` | Kafka consumer group |
| | `redis` | Redis SCAN full read |
| | `file` | File read (JSONL/CSV) |
| | `http` | HTTP API paginated polling |
| **Sink** | `clickhouse` | ClickHouse (auto-create / schema drift / DDL translation) |
| | `mysql` | MySQL (INSERT / UPSERT / DELETE, auto-create) |
| | `postgres` | PostgreSQL (INSERT / UPSERT, auto-create) |
| | `kafka` | Kafka producer (idempotent) |
| | `elasticsearch` | ES bulk indexing (multi-host round-robin, 429 retry) |
| | `doris` | Doris (Stream Load + MySQL protocol DELETE) |
| | `redis` | Redis (HASH/STRING/LIST modes) |
| | `s3` | S3/MinIO (Parquet/JSON, multipart upload) |
| | `jdbc` | Any JDBC database |
| | `file_sink` | Local file output |
| **Transform** | `filter`, `project`, `select_fields`, `flat_map`, `udtf`, `rename`, `add_field`, `drop_field`, `type_convert` | Basic transforms |
| | `deduplicate`, `validate` | Data cleansing |
| | `lua` | Lua scripting (inline, gopher-lua pure Go) |
| | `normalize_envelope`, `debezium_cdc`, `cdc_policy`, `ddl_guard`, `lookup`, `window` | Kafka envelope/CDC policy / dimension JOIN / tumbling window aggregation |
| | `join` | Stream-stream interval JOIN with optional Redis state recovery; production crash/rebalance certification remains on the roadmap |
| | `router`, `fanout`, `tap` | Conditional routing / fan-out / tap |
| | `enricher`, `lookup` | Data enrichment / dimension lookup |
| | `rate_limiter` | Rate limiting |

---

## 5. Key Configuration

| Config | Default | Description |
|--------|---------|-------------|
| `batch_size` | 1000 | Max records per batch |
| `flush_interval_ms` | 1000 | Batch flush interval (ms) |
| `checkpoint_interval_sec` | 30 | Checkpoint save interval (seconds) |
| `backpressure_buffer` | 100 | Source↔Sink channel buffer size |
| `parallelism.sharding.logical_shards` | 1 | Stable shard namespace |
| `parallelism.execution.max_active_shards` | logical shards | Standalone active shard concurrency |
| `parallelism.execution.transform_workers` | 1 | Batch-local workers for stateless per-record transforms |
| `parallelism.execution.sink_concurrency` | unlimited | Standalone concurrent sink writes across shards |
| `retry.max_attempts` | 3 | Max retry attempts |
| `retry.initial_interval_ms` | 1000 | Initial retry interval |
| `retry.max_interval_ms` | 30000 | Max retry interval |
| `dlq.enable` | true | Enable dead-letter queue |

---

## 6. Production Deployment Checklist

- [ ] Set `ETL_API_TOKEN` environment variable
- [ ] Set `ETL_SPEC_ENCRYPTION_KEY` to encrypt specs at rest
- [ ] Configure TLS (`ETL_TLS_CERT`, `ETL_TLS_KEY`) and set `ETL_TLS_SERVER_NAME` to a certificate SAN
- [ ] Configure alert channels (`ALERT_DINGTALK_WEBHOOK` / `ALERT_FEISHU_WEBHOOK` / `ALERT_SLACK_WEBHOOK`)
- [ ] Set DLQ TTL (`ETL_DLQ_TTL=168h`)
- [ ] Verify all CDC pipelines use idempotent sinks (UPSERT mode)
- [ ] Grant replication privileges to database users (`REPLICATION SLAVE`, `REPLICATION CLIENT`)
- [ ] Configure MySQL `binlog_format=ROW` + `binlog_row_image=FULL`
- [ ] Configure PostgreSQL `wal_level=logical`
- [ ] Set resource limits (CPU/memory via Docker or systemd)

The quickstart compose above remains an HTTP demo. The production
`docker-compose.yml` serves the UI and proxied API at
`https://localhost:8000`; port `8001` is HTTPS too and should remain internal.

---

## 7. FAQ

### Q: Pipeline creation fails with "unsafe pipeline"?
CDC source + non-idempotent sink (file_sink/s3) is blocked by default. Use MySQL/ClickHouse/Doris UPSERT mode, or explicitly set `allow_unsafe: true` in the spec.

### Q: How to backfill data from a specific point in time?
```yaml
source:
  type: mysql_cdc
  config:
    start_from: "2026-06-01T00:00:00Z"  # RFC3339 timestamp
    # Or specify binlog position:
    # start_from: "binlog:mysql-bin.000003:12345"
    # Or specify GTID:
    # start_from: "gtid:3E11FA47-...:1-100"
```

### Q: How to pause a pipeline without losing data?
Use `pause` (not `stop`). Pause halts source reading but preserves the checkpoint; `resume` continues from the same position.

### Q: How to view and replay DLQ records?
The DLQ page shows each record's full JSON data via "▼ Data" expand. Filter and replay:
```bash
# Replay by error message
curl -X POST -H "X-API-Token: $TOKEN" \
  'http://localhost:8000/api/v2/dlq/my-pipeline/replay?error_contains=Duplicate'

# Replay by time range
curl -X POST -H "X-API-Token: $TOKEN" \
  'http://localhost:8000/api/v2/dlq/my-pipeline/replay?from=2026-06-01T00:00:00Z'

# Replay or delete one record by stable DLQ ID
curl -X POST -H "X-API-Token: $TOKEN" \
  'http://localhost:8000/api/v2/dlq/my-pipeline/123/replay'
curl -X DELETE -H "X-API-Token: $TOKEN" \
  'http://localhost:8000/api/v2/dlq/my-pipeline/123'
```

### Q: Pipeline starts but produces no data?
Run a preflight check:
```bash
curl -X POST -H "X-API-Token: $TOKEN" \
  -H "Content-Type: application/json" \
  -d @pipes/my-pipeline.yaml \
  http://localhost:8000/api/v2/specs/validate
```
Common causes: wrong binlog format, missing replication grants, source table doesn't exist, network issues.

### Q: How to monitor pipeline status?
- **Web UI**: Dashboard page shows real-time metrics
- **Prometheus**: `curl http://localhost:8000/metrics`
- **API**: `curl -H "X-API-Token: $TOKEN" http://localhost:8000/api/v2/metrics`
- **Logs**: Set `LOGGER_FORMAT=json` for structured JSON logging

### Q: ClickHouse auto-create produces wrong column types?
Auto-create infers types by sampling data values. For precise type mapping, create the table manually in ClickHouse first, then set `auto_create: false`.

### Q: How to configure distributed deployment?
```yaml
# Master node
etl:
  role: master
  storage:
    type: mysql
    # ... MySQL connection config

# Worker node
etl:
  role: worker
  storage:
    type: mysql
    # ... same MySQL connection config
```
Master schedules tasks; workers execute shards. Crashed worker shards are automatically reassigned.

---

## 8. Example Pipelines

The `pipes/` directory contains complete examples:
- `file-to-file.yaml` — Minimal file→file
- `mysql-batch-to-mysql.yaml` — MySQL batch sync
- `mysql-cdc-to-clickhouse.yaml` — MySQL CDC→ClickHouse (auto-create)
- `order-realtime-analytics.yaml` — Window aggregation + JOIN real-time analytics
- `ultimate-complex-demo.yaml` — DAG multi-source multi-sink complex scenario

---

## 9. Getting Help

- **GitHub Issues**: Bug reports / feature requests
- **API Docs**: `/api/v2/docs` (Swagger UI)
- **Example Pipelines**: `pipes/` directory
- **Config Reference**: [`docs/etl-config-schema.md`](./etl-config-schema.md)
- **API Reference**: [`docs/etl-api.md`](./etl-api.md)
