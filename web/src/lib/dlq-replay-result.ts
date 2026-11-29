export type DLQReplayOutcome = {
  replayed?: number;
  failed?: number;
  remaining?: number;
  dryRun: boolean;
  error?: string;
};

function count(value: unknown): number | undefined {
  return typeof value === 'number' && Number.isSafeInteger(value) && value >= 0 ? value : undefined;
}

// A page length cannot measure the remaining filtered backlog. HTTP failures
// may still carry confirmed completions; absent failure counts stay unknown.
export function dlqReplayOutcome(payload: Record<string, unknown> | null, current: { total?: unknown; total_known?: unknown } | null, dryRun = false, error?: string): DLQReplayOutcome {
  return {
    replayed: count(dryRun ? payload?.replayable : payload?.replayed),
    failed: dryRun ? count(payload?.blocked) : error ? count(payload?.failed) : 0,
    remaining: current?.total_known === true ? count(current.total) : undefined,
    dryRun,
    error,
  };
}
