const test = require('node:test');
const assert = require('node:assert/strict');
const { loadSource } = require('./load-typescript.cjs');
const { dlqReplayOutcome } = loadSource('src/lib/dlq-replay-result.ts');

test('remaining backlog comes from the complete filtered SQL count', () => {
  const result = dlqReplayOutcome({ replayed: 120 }, { total: 200, total_known: true, items: Array(50) });
  assert.equal(result.replayed, 120);
  assert.equal(result.remaining, 200);
  assert.equal(result.failed, 0);
});
test('partial HTTP failure retains completed rows and does not invent failed zero', () => {
  const result = dlqReplayOutcome({ replayed: 19 }, { total: 1, total_known: true }, false, 'write failed');
  assert.equal(result.replayed, 19);
  assert.equal(result.remaining, 1);
  assert.equal(result.failed, undefined);
  assert.equal(result.error, 'write failed');
});
test('dry-run counts eligibility independently of actual writes', () => {
  const result = dlqReplayOutcome({ replayable: 20, blocked: 0 }, { total: 20, total_known: true }, true);
  assert.equal(result.replayed, 20);
  assert.equal(result.failed, 0);
  assert.equal(result.remaining, 20);
  assert.equal(result.dryRun, true);
});
test('missing, failed and invalid measurements remain unknown', () => {
  for (const value of [undefined, null, '', '0', -1, NaN, Infinity, 1.5]) {
    assert.equal(dlqReplayOutcome({ replayed: value }, { total: value, total_known: true }).replayed, undefined);
    assert.equal(dlqReplayOutcome({ replayed: 1 }, { total: value, total_known: true }).remaining, undefined);
  }
  assert.equal(dlqReplayOutcome({ replayed: 1 }, { total: 0, total_known: false }).remaining, undefined);
});
