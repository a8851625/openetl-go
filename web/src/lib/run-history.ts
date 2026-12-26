import type { RecoveryEvent } from './types';

export type RunDiagnostic = {
  id: number; pipeline_id: string; run_history_id?: number;
  run_id: string; batch_id?: string; kind: string; outcome: string; code?: string;
};

export type RunRecoveryLinks = {
  pipeline_id: string; run_id: string; events: RecoveryEvent[]; diagnostics: RunDiagnostic[];
  method: string; reason: string; best_effort: boolean;
  diagnostics_limit: number; recovery_limit: number;
  diagnostics_has_more: boolean; recovery_has_more: boolean; unmatched_captures: boolean;
};

export function diagnosticsForRun(items: RunDiagnostic[], pipelineId: string, runId: string): RunDiagnostic[] {
  return items.filter(event => event.pipeline_id === pipelineId
    && Number.isSafeInteger(event.run_history_id) && String(event.run_history_id) === runId);
}
