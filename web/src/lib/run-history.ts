export type RunDiagnostic = {
  id: number; pipeline_id: string; run_history_id?: number;
  run_id: string; batch_id?: string; kind: string; outcome: string; code?: string;
};

export function diagnosticsForRun(items: RunDiagnostic[], pipelineId: string, runId: string): RunDiagnostic[] {
  return items.filter(event => event.pipeline_id === pipelineId
    && Number.isSafeInteger(event.run_history_id) && String(event.run_history_id) === runId);
}
