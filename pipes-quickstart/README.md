# Quickstart examples

The default `docker-compose.quickstart.yml` mounts only `first-sync/`:

- `quickstart-orders-live`: `mysql_snapshot_cdc -> clickhouse` HTTP, one table,
  existing rows followed by INSERT/UPDATE/DELETE, source-owned versions,
  `ReplacingMergeTree(_version, _is_deleted)` and `orders_current` as the target.
- The app receives passwords through the Compose environment. Configure the API
  token and preserve the encryption key as described in [quickstart](../docs/quickstart.zh.md).

The parent directory retains earlier examples for explicit use:

- `mysql-to-clickhouse.yaml`: multi-table **CDC only**; it does not copy rows
  already present before the binlog start position.
- `mysql-batch-to-clickhouse.yaml`: a batch job.
- `mysql-cdc-to-mysql-upsert.yaml`: a separate MySQL CDC/upsert example.

Mount the chosen file/directory intentionally. Do not load every example to
represent the single-table first run. Existing volumes/pipelines/checkpoints
are retained; changing mounts does not remove stored old pipelines. Never reuse
a CDC checkpoint under a snapshot+CDC spec or replace an old target in place.

The new initializer in `testdata/first-sync/mysql/` runs only for a **fresh**
MySQL data volume and provides 100 synthetic orders plus the demo `etl` account
permissions. Reusing an older volume does not rerun it or change its accounts.
Keep the original encryption key, inspect permissions and existing pipeline
state, and use an independently named demo project if a fresh start is needed.
