const test = require('node:test');
const assert = require('node:assert/strict');
const { loadSource } = require('./load-typescript.cjs');
const { mergeWizardSpec, scrubWizardSpec, snapshotTableConfig, snapshotTablesConfig, selectedSnapshotTables, multiTableClickHouseConfig, connectionBehaviorConfig, sourceConnectionConfig } = loadSource('src/pages/pipelines/wizard-spec.ts');

test('wizard keeps unexposed spec fields while structured edits and removals remain authoritative', () => {
  const base = {
    name: 'previous', schedule: { type: 'streaming' }, resources: { memory_mb: 256 },
    source: { type: 'mysql_snapshot_cdc', connection_ref: 'source-one', config: { limit: 777 }, include: ['orders'] },
    sink: { type: 'clickhouse', connection: 'sink-one', config: { table: 'old', pk_columns: ['order_id'] } },
    retry: { max_attempts: 4, multiplier: 1.7 }, dlq: { enable: true, ttl_hours: 48 },
    tags: ['owned'], restart_policy: { mode: 'on_failure' }, table_mapping: { template: 'old_{table}' },
  };
  const edits = {
    name: 'edited', source: { type: 'mysql_snapshot_cdc', connection: 'source-two', config: { limit: 999 } },
    sink: { type: 'clickhouse', config: { table: 'new' } }, retry: { max_attempts: 2 },
    dlq: { enable: false }, transforms: [{ type: 'filter', config: { expression: 'id > 0' } }], tags: ['ui-wizard'],
  };
  const result = mergeWizardSpec(base, edits);
  assert.deepEqual(result.schedule, base.schedule);
  assert.deepEqual(result.resources, base.resources);
  assert.equal(result.source.connection_ref, 'source-two');
  assert.equal(result.source.connection, undefined);
  assert.deepEqual(result.source.include, ['orders']);
  assert.deepEqual(result.source.config, { limit: 999 });
  assert.equal(result.sink.connection, undefined);
  assert.equal(result.sink.config.pk_columns, undefined, 'removed fields must not reappear');
  assert.deepEqual(result.retry, { max_attempts: 2, multiplier: 1.7 });
  assert.deepEqual(result.dlq, { enable: false, ttl_hours: 48 });
  assert.deepEqual(result.tags, ['owned']);
  assert.deepEqual(result.transforms, edits.transforms);
  assert.equal(result.restart_policy, undefined);
  assert.equal(result.table_mapping, undefined);
  assert.equal(base.name, 'previous', 'the imported spec remains immutable');
});

test('real table selection emits a per-table snapshot key map and synchronizes table selectors', () => {
  const config = snapshotTableConfig({ tables: ['example'], limit: 777, pk_columns: { other: 'other_id' } }, 'orders', ['order_no', 'tenant_id']);
  assert.equal(config.table, 'orders');
  assert.deepEqual(config.tables, ['orders']);
  assert.deepEqual(config.pk_columns, { other: 'other_id', orders: 'order_no,tenant_id' });
  assert.equal(config.limit, 777);
  const keyless = snapshotTableConfig(config, 'orders', []);
  assert.deepEqual(keyless.pk_columns, { other: 'other_id' }, 'a stale selected-table key must not survive');
  assert.equal(keyless.pk_column, '', 'a previous table cursor must not masquerade as the keyless table key');
});

test('connection refresh keeps advanced behavior fields while connection credentials stay in the catalog', () => {
  const result = connectionBehaviorConfig({ limit: 1000, server_id: 1101 }, {
    host: 'old', password: 'credential', limit: 777, server_id: 12007, cdc_on_binlog_purged: 'fail',
  }, ['host', 'password']);
  assert.deepEqual(result, { limit: 777, server_id: 12007, cdc_on_binlog_purged: 'fail' });
});

test('multi-table snapshot preserves different real keys and does not spread a scalar cursor to other tables', () => {
  const previous = { table: 'orders', pk_column: 'custom_order_key', limit: 777, pk_columns: { future: 'future_key' } };
  const selected = snapshotTablesConfig(previous, [
    { name: 'orders', primary_key: ['order_id'] }, { name: 'users', primary_key: ['user_id'] },
    { name: 'items', primary_key: ['tenant_id', 'item_id'] }, { name: 'no_key', primary_key: [] },
  ]);
  assert.deepEqual(selected.tables, ['orders', 'users', 'items', 'no_key']);
  assert.deepEqual(selected.pk_columns, { future: 'future_key', orders: 'custom_order_key', users: 'user_id', items: 'tenant_id,item_id' });
  assert.equal(selected.table, undefined);
  assert.equal(selected.pk_column, undefined);
  assert.equal(selected.limit, 777);
  assert.deepEqual(previous, { table: 'orders', pk_column: 'custom_order_key', limit: 777, pk_columns: { future: 'future_key' } });
  const single = snapshotTablesConfig(selected, [{ name: 'users', primary_key: ['user_id'] }]);
  assert.deepEqual(single.tables, ['users']);
  assert.equal(single.table, 'users');
  assert.equal(single.pk_column, 'user_id');
  assert.deepEqual(snapshotTablesConfig(single, []).tables, []);
});

test('multi-table routing defaults cannot replace an imported target or explicitly edited keys', () => {
  const config = { table: 'explicit_target', table_template: 'existing_{table}', pk_columns: ['business_key'], auto_create: false, version_mode: 'source_order' };
  assert.deepEqual(multiTableClickHouseConfig(config, true, true), config);
  const recommended = multiTableClickHouseConfig(config, false, false);
  assert.equal(recommended.table, undefined);
  assert.equal(recommended.table_template, '{table}_synced');
  assert.equal(recommended.pk_columns, undefined);
  assert.equal(recommended.pk_columns_from_metadata, true);
  assert.equal(recommended.auto_create, false);
  assert.deepEqual(selectedSnapshotTables({ tables: ' orders,users,orders ' }), ['orders', 'users']);
});

test('source refresh preserves the chosen database and cannot invent a global cursor for multi-table data', () => {
  const result = sourceConnectionConfig({ table: '', pk_column: 'id', server_id: 12001 }, {
    database: 'business', host: 'old-host', password: 'secret', tables: ['orders', 'users'],
    pk_columns: { orders: 'order_id', users: 'user_id' }, limit: 777,
  }, ['database', 'host', 'password']);
  assert.equal(result.database, 'business');
  assert.equal(result.table, undefined);
  assert.equal(result.pk_column, undefined);
  assert.equal(result.host, undefined);
  assert.equal(result.password, undefined);
  assert.deepEqual(result.pk_columns, { orders: 'order_id', users: 'user_id' });
  assert.equal(result.limit, 777);
  assert.equal(sourceConnectionConfig({}, { tables: ['orders', 'users'], pk_column: 'explicit_key' }, []).pk_column, 'explicit_key');
});

test('retained spec drafts redact secrets and preserve catalog/environment references', () => {
  const base = { source: { connection_ref: 'source', config: { password: '${MYSQL_PASSWORD}' } },
    sink: { config: { password: 'sensitive', client_value: 'descriptor-secret' } },
    hooks: { headers: { authorization: 'sensitive-header' } }, key: { secret_ref: 'catalog-secret' } };
  const scrubbed = scrubWizardSpec(base, new Set(['client_value']));
  assert.equal(scrubbed.source.connection_ref, 'source');
  assert.equal(scrubbed.source.config.password, '${MYSQL_PASSWORD}');
  assert.equal(scrubbed.sink.config.password, '__secret_omitted__');
  assert.equal(scrubbed.sink.config.client_value, '__secret_omitted__');
  assert.equal(scrubbed.hooks.headers.authorization, '__secret_omitted__');
  assert.deepEqual(scrubbed.key, { secret_ref: 'catalog-secret' });
  assert.equal(base.sink.config.password, 'sensitive');
});
