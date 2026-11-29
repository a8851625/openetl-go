const test = require('node:test');
const assert = require('node:assert/strict');
const { loadSource } = require('./load-typescript.cjs');
const { mergeWizardSpec, scrubWizardSpec, snapshotTableConfig, connectionBehaviorConfig } = loadSource('src/pages/pipelines/wizard-spec.ts');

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
