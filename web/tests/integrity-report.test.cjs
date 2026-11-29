const test = require('node:test');
const assert = require('node:assert/strict');
const { loadSource } = require('./load-typescript.cjs');
const { integrityContentKnown, integrityScopeKey, integrityVerdictKey, integrityReportContentKnown, integrityReadKey, integritySelectedTables, integrityReportMatchesTables } = loadSource('src/lib/integrity-report.ts');

const full = {
  verdict: 'match', comparison_scope: 'full_table_digest', content_compared: true,
  source_rows_known: true, target_rows_known: true,
  digest_method: 'sha256-prefix64-sum/v1', digest_encoding: 'scalar-null-length-utf8-hex/v1',
};

test('count-only and older results cannot become verified content', () => {
  assert.equal(integrityContentKnown(full), true);
  for (const key of ['comparison_scope', 'content_compared', 'source_rows_known', 'target_rows_known', 'digest_method', 'digest_encoding']) {
    const missing = { ...full };
    delete missing[key];
    assert.equal(integrityContentKnown(missing), false, key);
  }
  assert.equal(integrityContentKnown({ verdict: 'match' }), false);
  assert.equal(integrityScopeKey({ comparison_scope: 'count_only' }), 'integrity.scopeCount');
  assert.equal(integrityScopeKey({ verdict: 'match' }), 'integrity.scopeUnknown');
  assert.equal(integrityVerdictKey('match', false, true), 'integrity.countMatch');
  assert.equal(integrityVerdictKey('match', false), 'integrity.unverified');
  assert.equal(integrityVerdictKey('match', true), 'integrity.contentMatch');
});

test('a mixed or empty report cannot certify all table content', () => {
  assert.equal(integrityReportContentKnown({ tables: [full] }), true);
  assert.equal(integrityReportContentKnown({ tables: [] }), false);
  assert.equal(integrityReportContentKnown({ tables: [full, { ...full, content_compared: false }] }), false);
});

test('unknown read scope stays explicit for older or unsupported backends', () => {
  assert.equal(integrityReadKey('final_live_rows'), 'integrity.readCurrent');
  assert.equal(integrityReadKey('table_rows'), 'integrity.readTable');
  assert.equal(integrityReadKey(undefined), 'integrity.readUnknown');
});

test('deselecting all tables cannot silently request all pipeline tables', () => {
  const tables = ['orders', 'order_items', 'users'];
  assert.deepEqual(integritySelectedTables(tables, null, '', false), tables);
  assert.deepEqual(integritySelectedTables(tables, [], '', false), []);
  assert.deepEqual(integritySelectedTables(tables, ['users'], '', false), ['users']);
  assert.deepEqual(integritySelectedTables(tables, null, ' orders, orders ', true), ['orders']);
  assert.deepEqual(integritySelectedTables([], null, 'users', false), ['users']);
});

test('a partial, duplicate or different-table report cannot certify the selection', () => {
  const report = (names) => ({ tables: names.map((source_table) => ({ ...full, source_table })) });
  assert.equal(integrityReportMatchesTables(report(['orders', 'users']), ['users', 'orders']), true);
  assert.equal(integrityReportMatchesTables(report(['orders']), ['orders', 'users']), false);
  assert.equal(integrityReportMatchesTables(report(['orders', 'orders']), ['orders', 'users']), false);
  assert.equal(integrityReportMatchesTables(report(['ignored']), ['orders']), false);
});
