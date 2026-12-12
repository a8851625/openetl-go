export const SUBMISSION_STORAGE_KEY = 'etl_wizard_submission_v1';

export type PendingSubmission = { key: string; start: boolean };
export type SubmissionResult = { id: string; name?: string; status?: string; generation?: number };
type Request = <T>(path: string, options?: RequestInit) => Promise<T>;

export function readPendingSubmission(storage: Pick<Storage, 'getItem'>): PendingSubmission | null {
  const raw = storage.getItem(SUBMISSION_STORAGE_KEY);
  if (!raw) return null;
  const value = JSON.parse(raw);
  if (!value || typeof value.key !== 'string' || !/^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i.test(value.key) || typeof value.start !== 'boolean') {
    throw new Error('Saved submission identity is unreadable. Inspect existing tasks before explicitly starting a new submission.');
  }
  return { key: value.key, start: value.start };
}

export function retainSubmission(storage: Pick<Storage, 'setItem' | 'getItem'>, value: PendingSubmission) {
  const raw = JSON.stringify(value);
  storage.setItem(SUBMISSION_STORAGE_KEY, raw);
  if (storage.getItem(SUBMISSION_STORAGE_KEY) !== raw) throw new Error('Cannot retain submission identity. Enable browser storage before submitting.');
}

export function prepareSubmission(storage: Pick<Storage, 'setItem' | 'getItem'>, start: boolean, makeKey = () => crypto.randomUUID()): PendingSubmission {
  const existing = readPendingSubmission(storage);
  // The key identifies creation. An explicit save-only/start choice can change
  // without allocating another task; Resume passes the retained original choice.
  const pending = { key: existing?.key || makeKey(), start };
  retainSubmission(storage, pending);
  return pending;
}

// A missing committed receipt permits retry with the same key. Every other
// error preserves uncertainty; never silently rotate the key or retry start.
export async function runSubmission(options: {
  request: Request;
  pending: PendingSubmission;
  getSpec: () => Promise<unknown>;
  onStage: (stage: 'checking' | 'validating' | 'saving' | 'starting') => void;
  onSaved: (result: SubmissionResult) => void;
}): Promise<SubmissionResult> {
  const { request, pending, onStage, onSaved } = options;
  onStage('checking');
  let saved: SubmissionResult;
  try {
    saved = await request<SubmissionResult>('/api/v2/submissions/lookup', {
      method: 'POST', body: JSON.stringify({ submission_key: pending.key }),
    });
  } catch (error) {
    const failure = error as { status?: number; payload?: { code?: string } };
    if (failure.status !== 404 || failure.payload?.code !== 'submission_not_found') throw error;
    onStage('validating');
    const spec = await options.getSpec();
    onStage('saving');
    saved = await request<SubmissionResult>('/api/v2/pipelines', {
      method: 'POST', body: JSON.stringify({ spec, submission_key: pending.key }),
    });
  }
  if (!saved.id) throw new Error('Submission outcome is unknown: no task ID returned. Retry this submission.');
  onSaved(saved);
  if (!pending.start) return saved;
  onStage('checking');
  const current = await request<SubmissionResult>(`/api/v2/pipelines/${encodeURIComponent(saved.id)}`);
  if (!current.id || current.id !== saved.id || !Number.isFinite(current.generation)) {
    throw new Error('Saved task state is unknown. Inspect the same task before retrying start.');
  }
  if (['running', 'starting', 'paused', 'scheduled'].includes(current.status || '') || (current.status === 'completed' && Number(current.generation) > 0)) return current;
  onStage('starting');
  return await request<SubmissionResult>(`/api/v2/pipelines/${encodeURIComponent(saved.id)}/start`, { method: 'POST' });
}
