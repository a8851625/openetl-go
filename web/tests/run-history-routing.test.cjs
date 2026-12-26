const test = require('node:test');
const assert = require('node:assert/strict');
const { loadSource } = require('./load-typescript.cjs');
const { parseHash, routeToHash } = loadSource('src/lib/routing.ts');
const id = 'ebd3b045-0a15-4d71-b46e-e9e55dd7b0c9';
test('persisted run identity survives refresh/share without error text', () => {
  const route = { page: 'pipeline-detail', id, tab: 'runs', context: { pipelineId: id, runId: '42' } };
  assert.deepEqual(parseHash(routeToHash(route)), route);
});
test('invalid run and unsupported context cannot select another identity', () => {
  for (const hash of [
    `#/pipelines/${id}/runs?pipeline_id=${id}&run_id=0`,
    `#/pipelines/${id}/runs?pipeline_id=${id}&run_id=42&run_id=43`,
    `#/pipelines/${id}/runs?run_id=42`,
    `#/pipelines/${id}/runs?pipeline_id=${id}&run_id=42&password=secret`,
  ]) {
    const route = parseHash(hash);
    assert.equal(route.invalidContext, true, hash);
    assert.ok(!JSON.stringify(route).includes('secret'));
  }
});
test('a run stays in context through repair, replay and verification entries', () => {
  const context = { pipelineId: id, runId: '42', recoveryId: id, connectionName: 'warehouse' };
  for (const page of ['issues', 'dlq', 'connections']) {
    const route = { page, context };
    assert.deepEqual(parseHash(routeToHash(route)), route);
  }
  for (const tab of ['runs', 'issues', 'logs', 'integrity']) {
    const route = { page: 'pipeline-detail', id, tab, context };
    assert.deepEqual(parseHash(routeToHash(route)), route);
  }
});

const { diagnosticsForRun } = loadSource('src/lib/run-history.ts');
test('diagnostic correlation requires exact server pipeline/history identity', () => {
  const event = { id: 1, pipeline_id: id, run_history_id: 42, run_id: id, kind: 'sink_write', outcome: 'failure' };
  assert.deepEqual(diagnosticsForRun([event, { ...event, id: 2, pipeline_id: 'other' }, { ...event, id: 3, run_history_id: undefined }, { ...event, id: 4, run_history_id: 43 }], id, '42'), [event]);
  assert.deepEqual(diagnosticsForRun([{ ...event, run_history_id: 9007199254740992 }], id, '9007199254740992'), []);
});
