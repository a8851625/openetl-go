import { useEffect, useState } from 'react';
import { api, apiErrorSummary } from '@/lib/api';
import { Button } from '@/components/ui/button';
import type { TFunc } from '@/lib/types';

type FirstRun = {
  pipeline_id: string; generation: number; current_run_known: boolean; stage: string;
  read: number; acknowledged: number; dlq_count: number | null;
  tables: { source_table: string; target_table: string; stage: string; read: number; acknowledged: number }[];
};

export function FirstRunStatus({ pipelineId, t, onVerify, onDLQ }: { pipelineId: string; t: TFunc; onVerify: () => void; onDLQ: () => void }) {
  const [data, setData] = useState<FirstRun | null>(null);
  const [error, setError] = useState('');
  useEffect(() => {
    let cancelled = false;
    const refresh = async () => {
      try {
        const result = await api<FirstRun>(`/api/v2/pipelines/${encodeURIComponent(pipelineId)}/first-run`);
        if (result.pipeline_id !== pipelineId) throw new Error('Task identity changed');
        if (!cancelled) { setData(result); setError(''); }
      } catch (e) { if (!cancelled) { setData(null); setError(apiErrorSummary(e)); } }
    };
    void refresh(); const timer = window.setInterval(refresh, 4000);
    return () => { cancelled = true; window.clearInterval(timer); };
  }, [pipelineId]);
  return (
    <section data-testid="first-run-status" data-pipeline-id={pipelineId} className="mb-4 rounded-lg border border-border bg-card p-4">
      <h3 className="text-sm font-semibold">{t('firstRun.title')}</h3>
      <p data-testid="first-run-stage" className="mt-1 text-sm" role="status">{t(`firstRun.${data?.stage || 'unknown'}`)}</p>
      {error && <p className="mt-1 text-xs text-rose-700 dark:text-rose-300">{error}</p>}
      {data && data.dlq_count == null && <p className="mt-1 text-xs text-amber-700 dark:text-amber-300">{t('firstRun.dlqUnknown')}</p>}
      {data?.current_run_known && <p className="mt-2 text-xs text-muted-foreground">{t('firstRun.counts').replace('{read}', String(data.read)).replace('{ack}', String(data.acknowledged))}</p>}
      {data && data.tables.length > 1 && <ul className="mt-2 space-y-1 text-xs">{data.tables.map(table => <li key={table.source_table} data-testid="first-run-table" className="flex flex-wrap justify-between gap-2"><span>{table.source_table} → {table.target_table || '—'}</span><span>{t(`firstRun.${table.stage}`)}</span></li>)}</ul>}
      <p className="mt-2 text-xs text-muted-foreground">{t('firstRun.boundary')}</p>
      <div className="mt-3 flex gap-2"><Button variant="outline" size="sm" data-testid="first-run-verify" onClick={onVerify}>{t('firstRun.verify')}</Button>{data?.dlq_count != null && data.dlq_count > 0 && <Button variant="outline" size="sm" onClick={onDLQ}>{t('firstRun.dlq')}</Button>}</div>
    </section>
  );
}
