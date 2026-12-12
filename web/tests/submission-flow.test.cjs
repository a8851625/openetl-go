const test = require('node:test');
const assert = require('node:assert/strict');
const { loadSource } = require('./load-typescript.cjs');
const { runSubmission, readPendingSubmission, retainSubmission, prepareSubmission, SUBMISSION_STORAGE_KEY } = loadSource('src/pages/pipelines/submission-flow.ts');
const pending = { key: '00000000-0000-4000-8000-000000000001', start: true };
const missing = () => Object.assign(new Error('not found'), { status: 404, payload: { code: 'submission_not_found' } });

test('lost create response resumes the same saved ID without validation or another create', async () => {
  let saved = null; const calls = [];
  const request = async (path, options) => {
    calls.push([path, options?.method || 'GET']);
    if (path.endsWith('/lookup')) { if (!saved) throw missing(); return saved; }
    if (path === '/api/v2/pipelines') { saved = { id: 'original', name: 'one' }; throw new TypeError('Failed to fetch'); }
    if (path.endsWith('/start')) return { ...saved, status: 'running', generation: 1 };
    return { ...saved, status: 'stopped', generation: 0 };
  };
  let validations = 0;
  const opts = { request, pending, getSpec: async () => { validations++; return {}; }, onStage() {}, onSaved() {} };
  await assert.rejects(runSubmission(opts), /Failed to fetch/);
  const resumed = await runSubmission(opts);
  assert.equal(resumed.id, 'original');
  assert.equal(validations, 1);
  assert.equal(calls.filter(([p]) => p === '/api/v2/pipelines').length, 1);
});

test('lost start response checks current generation and never starts an already running task again', async () => {
  let starts = 0; let current = { id: 'one', status: 'stopped', generation: 0 };
  const request = async (path) => {
    if (path.endsWith('/lookup')) return { id: 'one' };
    if (path.endsWith('/start')) { starts++; current = { id: 'one', status: 'running', generation: 1 }; throw new TypeError('response lost'); }
    return current;
  };
  const opts = { request, pending, getSpec: async () => assert.fail('must not recreate'), onStage() {}, onSaved() {} };
  await assert.rejects(runSubmission(opts), /response lost/);
  assert.equal((await runSubmission(opts)).generation, 1);
  assert.equal(starts, 1);
});

test('start failure retries only start on the original task, while unknown and expired receipts block create', async () => {
  let starts = 0;
  const opts = { pending, getSpec: async () => assert.fail('must not recreate'), onStage() {}, onSaved() {} };
  const request = async (path) => {
    if (path.endsWith('/lookup')) return { id: 'one' };
    if (path.endsWith('/start')) { starts++; if (starts === 1) throw new Error('start failed'); return { id: 'one', generation: 2, status: 'running' }; }
    return { id: 'one', generation: 1, status: 'failed' };
  };
  await assert.rejects(runSubmission({ ...opts, request }), /start failed/);
  assert.equal((await runSubmission({ ...opts, request })).id, 'one');
  assert.equal(starts, 2);
  for (const status of [410, 503]) await assert.rejects(runSubmission({ ...opts, request: async () => { throw Object.assign(new Error('unavailable'), { status }); } }), /unavailable/);
});

test('unreadable or unwritable identity never becomes an implicit new submission; storage contains only key and intent', () => {
  const data = new Map();
  const storage = { getItem: (key) => data.get(key), setItem: (key, value) => data.set(key, value) };
  retainSubmission(storage, pending);
  assert.deepEqual(readPendingSubmission(storage), pending);
  assert.deepEqual(Object.keys(JSON.parse(data.get(SUBMISSION_STORAGE_KEY))).sort(), ['key', 'start']);
  data.set(SUBMISSION_STORAGE_KEY, '{');
  assert.throws(() => readPendingSubmission(storage));
  assert.throws(() => retainSubmission({ getItem() { return null; }, setItem() {} }, pending));
});

test('an explicit save-only or start choice retains the original creation key', () => {
  let value = JSON.stringify(pending);
  const storage = { getItem() { return value; }, setItem(key, next) { value = next; } };
  const makeKey = () => assert.fail('must not replace a retained creation key');
  assert.deepEqual(prepareSubmission(storage, false, makeKey), { ...pending, start: false });
  assert.deepEqual(readPendingSubmission(storage), { ...pending, start: false });
  assert.deepEqual(prepareSubmission(storage, true, makeKey), pending);
});
