import { useEffect, useRef, useState } from 'react';
import { Button } from '@/components/ui/button';
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card';
import { Input } from '@/components/ui/input';
import { EmptyState, ErrorBox } from '@/components/shared/empty-state';
import { MiniStat } from '@/components/shared/progress';
import { ToneBadge } from '@/components/shared/status-badge';
import { ConfirmDialog } from '@/components/shared/confirm-dialog';
import { apiErrorSummary } from '@/lib/api';
import { fetchLatestReconcile, fetchReconcileCapabilities, resyncPipelineTables, runReconcile } from '@/lib/api';
import { fmtTime } from '@/lib/format';
import { integrityContentKnown, integrityCountsKnown, integrityScopeKey, integrityVerdictKey, integrityReportContentKnown, integrityReportCountsKnown, integrityReadKey, integritySelectedTables, integrityReportMatchesTables } from '@/lib/integrity-report';
import type {
  ReconcileCapabilities,
  ReconcileReport,
  ReconcileRowDiff,
  ReconcileTableReport,
  ResyncResult,
  TFunc,
} from '@/lib/types';

type Props = {
  t: TFunc;
  /** Pipeline id (the DLQ/reconcile APIs are addressed by pipeline id). */
  pipelineId: string;
  /** Current observed status, used to explain why resync may be refused. */
  status?: string;
  recordsWritten?: number;
};

function verdictTone(verdict: string, contentKnown = false): 'emerald' | 'amber' | 'rose' | 'slate' {
  switch (verdict) {
    case 'match':
      return contentKnown ? 'emerald' : 'slate';
    case 'count_mismatch':
    case 'content_mismatch':
      return 'amber';
    case 'schema_mismatch':
    case 'missing_target_table':
    case 'error':
      return 'rose';
    default:
      return 'slate';
  }
}

function rowDiffTone(kind: string): 'rose' | 'amber' | 'blue' {
  switch (kind) {
    case 'missing_in_target':
      return 'rose';
    case 'extra_in_target':
      return 'blue';
    default:
      return 'amber';
  }
}

export function PipelineIntegrityPanel({ t, pipelineId, status, recordsWritten }: Props) {
  const [capabilities, setCapabilities] = useState<ReconcileCapabilities | null>(null);
  const [report, setReport] = useState<ReconcileReport | null>(null);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState('');
  const [tablesFilter, setTablesFilter] = useState('');
  const [checkedTables, setCheckedTables] = useState<string[] | null>(null);
  const [manualTables, setManualTables] = useState(false);
  const [contextLoading, setContextLoading] = useState(true);
  const [sampleRows, setSampleRows] = useState('20');
  const [deep, setDeep] = useState(true);
  const [resyncInput, setResyncInput] = useState('');
  const [checkedResyncTables, setCheckedResyncTables] = useState<string[]>([]);
  const [manualResync, setManualResync] = useState(false);
  const [resyncBusy, setResyncBusy] = useState(false);
  const [resyncResult, setResyncResult] = useState<ResyncResult | null>(null);
  const [resyncError, setResyncError] = useState('');
  const [confirmResync, setConfirmResync] = useState(false);
  const reportRequest = useRef(0);
  const reportBusy = useRef(false);
  const savedHidden = useRef(false);
  const activePipeline = useRef(pipelineId);
  activePipeline.current = pipelineId;

  useEffect(() => {
    let cancelled = false;
    setReport(null);
    setCapabilities(null);
    setError('');
    setContextLoading(true);
    savedHidden.current = false;
    const load = async () => {
      if (reportBusy.current || savedHidden.current) return;
      const request = ++reportRequest.current;
      try {
        const saved = await fetchLatestReconcile(pipelineId);
        if (cancelled || request !== reportRequest.current || reportBusy.current || savedHidden.current) return;
        if (saved.pipeline_id !== pipelineId || (saved.report && saved.report.pipeline_id !== pipelineId)) throw new Error(t('integrity.wrongPipeline'));
        setReport((current) => current?.finished_at === saved.report?.finished_at && current
          ? { ...current, verification: saved.report?.verification } : saved.report);
      } catch (err) {
        if (!cancelled && request === reportRequest.current) {
          setReport(null);
          setError(apiErrorSummary(err, t('integrity.savedUnavailable')));
        }
      }
    };
    void load();
    const timer = window.setInterval(() => void load(), 4000);
    return () => { cancelled = true; window.clearInterval(timer); };
  }, [pipelineId, t]);

  const tableContext = capabilities?.pipeline_id === pipelineId && capabilities.table_scope === 'explicit_tables' ? capabilities.tables || [] : [];
  // Preserve the existing single-table/manual flow; multi-table tasks use their
  // real server-side selection, including an explicit empty checkbox selection.
  const selectableTables = tableContext.length > 1 ? tableContext : [];
  const parsedTables = integritySelectedTables(selectableTables.map((table) => table.source_table), checkedTables, tablesFilter, manualTables);
  const resyncTables = integritySelectedTables(selectableTables.map((table) => table.source_table), checkedResyncTables, resyncInput, manualResync);
  const resyncNeedsStop = !['stopped', 'paused', 'failed', 'completed'].includes(capabilities?.pipeline_status ?? status ?? '');

  useEffect(() => {
    let cancelled = false;
    fetchReconcileCapabilities(pipelineId)
      .then((doc) => {
        if (cancelled) return;
        if (doc.pipeline_id && doc.pipeline_id !== pipelineId) throw new Error(t('integrity.wrongPipeline'));
        setCapabilities(doc);
      })
      .catch((err) => { if (!cancelled) setError(apiErrorSummary(err, t('integrity.loadFailed'))); })
      .finally(() => { if (!cancelled) setContextLoading(false); });
    return () => { cancelled = true; };
  }, [pipelineId, t, status]);

  async function loadCapabilities() {
    try {
      const doc = await fetchReconcileCapabilities(pipelineId);
      if (doc.pipeline_id && doc.pipeline_id !== pipelineId) throw new Error(t('integrity.wrongPipeline'));
      setCapabilities(doc);
      if (doc.table_scope === 'explicit_tables' && parsedTables.length) setCheckedTables(parsedTables);
    } catch (err) {
      // Capabilities are informational; a failure must not block the run button.
      setCapabilities(null);
      setError(apiErrorSummary(err, t('integrity.loadFailed')));
    }
  }

  async function onReconcile() {
    if (reportBusy.current) return;
    reportBusy.current = true;
    savedHidden.current = false;
    ++reportRequest.current;
    setBusy(true);
    setError('');
    setReport(null);
    try {
      const next = await runReconcile(pipelineId, {
        tables: parsedTables,
        deep,
        sample_rows: Number(sampleRows) || 0,
      });
      if (activePipeline.current !== pipelineId) return;
      if (next.pipeline_id !== pipelineId) throw new Error(t('integrity.wrongPipeline'));
      if (!integrityReportMatchesTables(next, parsedTables)) throw new Error(t('integrity.wrongTableScope'));
      setReport(next);
      if (!capabilities) await loadCapabilities();
    } catch (err) {
      if (activePipeline.current !== pipelineId) return;
      setError(apiErrorSummary(err, t('integrity.failed')));
      try {
        const saved = await fetchLatestReconcile(pipelineId);
        if (activePipeline.current === pipelineId && saved.pipeline_id === pipelineId && saved.report?.pipeline_id === pipelineId) setReport(saved.report);
      } catch { setReport(null); }
    } finally {
      reportBusy.current = false;
      setBusy(false);
    }
  }

  function clearSelectedReport() {
    savedHidden.current = true;
    ++reportRequest.current;
    setReport(null);
  }

  async function onResync() {
    setConfirmResync(false);
    setResyncBusy(true);
    setResyncError('');
    try {
      const result = await resyncPipelineTables(pipelineId, resyncTables);
      setResyncResult(result);
    } catch (err) {
      setResyncError(apiErrorSummary(err, t('integrity.resyncFailed')));
    } finally {
      setResyncBusy(false);
    }
  }

  return (
    <div className="space-y-4" data-testid="pipeline-integrity">
      <Card>
        <CardHeader>
          <CardTitle className="text-sm">{t('integrity.title')}</CardTitle>
        </CardHeader>
        <CardContent className="space-y-3">
          <p className="text-xs text-muted-foreground">{t('integrity.hint')}</p>
          {(!report || report.verification?.state !== 'recent') && !busy && !error ? <p className="text-xs text-muted-foreground" data-testid="integrity-not-verified">{t('integrity.notVerified')}</p> : null}
          {(!report || report.verification?.state !== 'recent') && status === 'running' && recordsWritten === 0 && <p className="text-xs text-muted-foreground" data-testid="integrity-waiting-data">{t('integrity.waitingData')}</p>}
          {contextLoading ? <p className="text-xs text-muted-foreground">{t('common.loading')}</p> : null}
          {selectableTables.length > 0 && <fieldset className="space-y-2" data-testid="integrity-table-selection">
            <legend className="mb-2 text-xs font-medium">{t('integrity.selectedTables')}</legend>
            {selectableTables.map((table) => <label key={table.source_table} className="flex items-center gap-2 text-sm">
              <input type="checkbox" data-testid={`integrity-select-${table.source_table}`} checked={parsedTables.includes(table.source_table)} onChange={(event) => {
                setManualTables(false);
                setCheckedTables((current) => {
                  const selected = manualTables ? parsedTables : current ?? selectableTables.map((entry) => entry.source_table);
                  return event.target.checked ? [...selected, table.source_table] : selected.filter((name) => name !== table.source_table);
                });
                clearSelectedReport();
              }} />
              <span>{table.source_table} → {table.target_table || t('wizard.targetUnknown')}</span>
            </label>)}
            {parsedTables.length === 0 && !manualTables && <p className="text-xs text-amber-700">{t('integrity.selectAtLeastOne')}</p>}
          </fieldset>}
          {!contextLoading && capabilities?.table_scope !== 'explicit_tables' && <p className="text-xs text-muted-foreground">{t('integrity.tableContextUnknown')}</p>}
          <div className="flex flex-wrap items-end gap-2">
            <details open={!selectableTables.length} className="text-xs text-muted-foreground">
              <summary className="mb-2 cursor-pointer">{t('integrity.manualTableFilter')}</summary>
              {selectableTables.length > 0 && <label className="mb-2 flex items-center gap-2"><input type="checkbox" checked={manualTables} onChange={(event) => { setManualTables(event.target.checked); clearSelectedReport(); }} />{t('integrity.useManualFilter')}</label>}
              <label className="flex flex-col gap-1">
              {t('integrity.tables')}
              <Input
                className="w-56"
                data-testid="integrity-tables"
                placeholder={t('integrity.tablesPlaceholder')}
                value={tablesFilter}
                disabled={selectableTables.length > 0 && !manualTables}
                onChange={(event) => { setTablesFilter(event.target.value); clearSelectedReport(); }}
              />
              </label>
            </details>
            <label className="flex flex-col gap-1 text-xs text-muted-foreground">
              {t('integrity.sampleRows')}
              <Input
                className="w-24"
                data-testid="integrity-sample-rows"
                value={sampleRows}
                onChange={(event) => { setSampleRows(event.target.value.replace(/[^0-9]/g, '')); clearSelectedReport(); }}
              />
            </label>
            <label className="flex items-center gap-2 pb-1 text-xs text-muted-foreground">
              <input
                type="checkbox"
                data-testid="integrity-deep"
                checked={deep}
                onChange={(event) => { setDeep(event.target.checked); clearSelectedReport(); }}
              />
              {t('integrity.deep')}
            </label>
            <Button
              size="sm"
              data-testid="integrity-run"
              disabled={busy || contextLoading || (selectableTables.length > 0 && !manualTables && parsedTables.length === 0)}
              onClick={() => void onReconcile()}
            >
              {busy ? t('integrity.running') : t('integrity.run')}
            </Button>
          </div>
          {error ? (
            <div data-testid="integrity-error">
              <ErrorBox message={error} />
            </div>
          ) : null}
          {capabilities?.limits?.length ? (
            <details className="rounded-lg bg-muted/40 px-3 py-2 text-xs text-muted-foreground">
              <summary className="cursor-pointer font-medium">{t('integrity.limits')}</summary>
              <ul className="mt-2 list-disc space-y-1 pl-5">
                {capabilities.limits.map((limit) => (
                  <li key={limit}>{limit}</li>
                ))}
              </ul>
            </details>
          ) : null}
        </CardContent>
      </Card>

      {report ? (
        <Card data-testid="integrity-report">
          <CardHeader className="flex flex-row items-center justify-between gap-2">
            <CardTitle className="text-sm">{t('integrity.report')}</CardTitle>
            <ToneBadge tone={verdictTone(report.verdict, report.verification?.state === 'recent' && integrityReportContentKnown(report))} data-testid="integrity-verdict" data-verdict={report.verdict}>
              {t(integrityVerdictKey(report.verdict, integrityReportContentKnown(report), integrityReportCountsKnown(report)))}
            </ToneBadge>
          </CardHeader>
          <CardContent className="space-y-3">
            {report.verification && <div className="rounded-lg bg-muted/40 px-3 py-2 text-xs" data-testid="integrity-freshness" data-state={report.verification.state}>
              <p className="font-medium">{t(`integrity.saved.${report.verification.state}`)} · {fmtTime(report.finished_at)}</p>
              <p className="mt-1">{t('integrity.savedScope')} {report.tables.map((table) => table.source_table).join(', ') || '—'} · {t('integrity.generation')}: {report.verification.identity.generation} · v{report.verification.identity.spec_version}</p>
              <p className="mt-1">{t('integrity.savedLimit')}</p>
              <p className="mt-1" data-testid="integrity-freshness-reason">{t(`integrity.reason.${report.verification.reason}`)} · {fmtTime(report.verification.checked_at)}</p>
            </div>}
            <div className="grid gap-2 sm:grid-cols-2 lg:grid-cols-4">
              <MiniStat label={t('integrity.source')} value={`${report.source.type} · ${report.source.database}`} />
              <MiniStat label={t('integrity.target')} value={`${report.target.type} · ${report.target.database}`} />
              <MiniStat
                label={t('integrity.matched')}
                value={`${report.summary.matched}/${report.summary.tables}`}
              />
              <MiniStat label={t('integrity.duration')} value={`${report.duration_ms ?? 0} ms`} />
            </div>
            {report.finished_at ? (
              <p className="text-xs text-muted-foreground">
                {t('integrity.finishedAt')}: {fmtTime(report.finished_at)}
              </p>
            ) : null}
            {report.tables.length === 0 ? (
              <EmptyState text={t('integrity.noTables')} />
            ) : (
              <div className="space-y-3">
                {report.tables.map((table) => (
                  <TableReport key={`${table.source_table}:${table.target_table}`} t={t} table={table} recent={report.verification?.state === 'recent'} />
                ))}
              </div>
            )}
            {report.limits?.length ? (
              <details className="rounded-lg bg-muted/40 px-3 py-2 text-xs text-muted-foreground">
                <summary className="cursor-pointer font-medium">{t('integrity.limits')}</summary>
                <ul className="mt-2 list-disc space-y-1 pl-5">
                  {report.limits.map((limit) => (
                    <li key={limit}>{limit}</li>
                  ))}
                </ul>
              </details>
            ) : null}
          </CardContent>
        </Card>
      ) : null}

      <Card>
        <CardHeader>
          <CardTitle className="text-sm">{t('integrity.resyncTitle')}</CardTitle>
        </CardHeader>
        <CardContent className="space-y-3">
          <p className="text-xs text-muted-foreground">{t('integrity.resyncHint')}</p>
          {selectableTables.length > 0 && <p className="text-xs text-amber-700" data-testid="integrity-resync-shared-impact">{t('integrity.resyncSharedImpact')} {selectableTables.map((table) => table.source_table).join(', ')}</p>}
          <p className="text-xs text-muted-foreground">{t('integrity.resyncScopeLimit')}</p>
          {resyncNeedsStop ? (
            <p className="text-xs text-amber-600 dark:text-amber-400">{t('integrity.resyncNeedsStop')}</p>
          ) : null}
          {selectableTables.length > 0 && <fieldset className="space-y-2" data-testid="integrity-resync-selection">
            <legend className="mb-2 text-xs font-medium">{t('integrity.resyncChooseTables')}</legend>
            {selectableTables.map((table) => <label key={table.source_table} className="flex items-center gap-2 text-sm"><input type="checkbox" data-testid={`integrity-resync-select-${table.source_table}`} checked={resyncTables.includes(table.source_table)} onChange={(event) => {
              setManualResync(false);
              setCheckedResyncTables((current) => { const selected = manualResync ? resyncTables : current; return event.target.checked ? [...selected, table.source_table] : selected.filter((name) => name !== table.source_table); });
              setResyncResult(null);
            }} />{table.source_table}</label>)}
          </fieldset>}
          <div className="flex flex-wrap items-end gap-2">
            <details open={!selectableTables.length} className="text-xs text-muted-foreground">
              <summary className="mb-2 cursor-pointer">{t('integrity.manualTableFilter')}</summary>
              {selectableTables.length > 0 && <label className="mb-2 flex items-center gap-2"><input type="checkbox" checked={manualResync} onChange={(event) => setManualResync(event.target.checked)} />{t('integrity.useManualFilter')}</label>}
              <label className="flex flex-col gap-1">
              {t('integrity.tables')}
              <Input
                className="w-64"
                data-testid="integrity-resync-tables"
                placeholder={t('integrity.resyncPlaceholder')}
                value={resyncInput}
                disabled={selectableTables.length > 0 && !manualResync}
                onChange={(event) => setResyncInput(event.target.value)}
              />
              </label>
            </details>
            <Button
              size="sm"
              variant="outline"
              data-testid="integrity-resync"
              disabled={resyncBusy || resyncNeedsStop || resyncTables.length === 0}
              onClick={() => setConfirmResync(true)}
            >
              {resyncBusy ? t('integrity.resyncing') : t('integrity.resync')}
            </Button>
          </div>
          {resyncError ? (
            <div data-testid="integrity-resync-error">
              <ErrorBox message={resyncError} />
            </div>
          ) : null}
          {resyncResult ? (
            <div className="rounded-lg bg-muted/40 px-3 py-2 text-xs" data-testid="integrity-resync-result">
              <div className="font-medium">
                {t('integrity.resyncScheduled')}: {(resyncResult.tables || []).join(', ')}
              </div>
              <div className="mt-1 text-muted-foreground">
                {t('integrity.generation')}: {resyncResult.generation ?? '—'} ·{' '}
                {resyncResult.status || ''}
              </div>
            </div>
          ) : null}
        </CardContent>
      </Card>

      <ConfirmDialog
        open={confirmResync}
        onOpenChange={setConfirmResync}
        title={t('integrity.resyncConfirmTitle')}
        description={`${t('integrity.resyncConfirmBody')} ${resyncTables.join(', ')}${selectableTables.length > 0 ? ` · ${t('integrity.resyncSharedImpact')} ${selectableTables.map((table) => table.source_table).join(', ')}` : ''}`}
        confirmLabel={t('integrity.resync')}
        onConfirm={() => void onResync()}
      />
    </div>
  );
}

function TableReport({ t, table, recent }: { t: TFunc; table: ReconcileTableReport; recent: boolean }) {
  const [showDiffs, setShowDiffs] = useState(true);
  return (
    <div className="rounded-lg border border-border px-3 py-2" data-testid="integrity-table" data-source-table={table.source_table} data-target-table={table.target_table} data-verdict={table.verdict} data-content-known={integrityContentKnown(table)}>
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="text-sm font-medium">
          {table.source_table}
          {table.source_table !== table.target_table ? (
            <span className="text-muted-foreground"> → {table.target_table}</span>
          ) : null}
        </div>
        <ToneBadge tone={verdictTone(table.verdict, recent && integrityContentKnown(table))}>{t(integrityVerdictKey(table.verdict, integrityContentKnown(table), integrityCountsKnown(table)))}</ToneBadge>
      </div>
      <div className="mt-2 grid gap-2 text-xs sm:grid-cols-3">
        <div>
          {t('integrity.rows')}: {table.source_rows_known === true ? table.source_rows : '—'} / {table.target_rows_known === true ? table.target_rows : '—'}
          {table.source_rows_known === true && table.target_rows_known === true && table.row_delta !== 0 ? (
            <span className="ml-1 text-amber-600 dark:text-amber-400">
              ({table.row_delta > 0 ? '+' : ''}
              {table.row_delta})
            </span>
          ) : null}
        </div>
        <div>
          {t('integrity.comparedColumns')}: {table.compared_columns?.length ?? 0}
        </div>
        <div>
          {t('integrity.duration')}: {table.duration_ms ?? 0} ms
        </div>
      </div>
      <p className="mt-2 text-xs text-muted-foreground" data-testid="integrity-comparison-scope">{t('integrity.scope')}: {t(integrityScopeKey(table))}</p>
      <p className="mt-1 text-xs text-muted-foreground" data-testid="integrity-read-scope">{t('integrity.source')}: {t(integrityReadKey(table.source_read_mode))} · {t('integrity.target')}: {t(integrityReadKey(table.target_read_mode))}</p>
      {table.digest_method ? (
        <details className="mt-2 text-xs text-muted-foreground" data-testid="integrity-method">
          <summary className="cursor-pointer">{t('integrity.method')}</summary>
          <p className="mt-1 break-all">{table.digest_method} · {table.digest_encoding || t('integrity.readUnknown')}</p>
        </details>
      ) : null}
      {table.detail ? <p className="mt-2 text-xs text-muted-foreground">{table.detail}</p> : null}
      {table.missing_target_columns?.length ? (
        <p className="mt-2 text-xs text-rose-600 dark:text-rose-400">
          {t('integrity.missingColumns')}: {table.missing_target_columns.join(', ')}
        </p>
      ) : null}
      {table.bucket_mismatches?.length ? (
        <div className="mt-2 text-xs">
          <div className="font-medium">
            {t('integrity.buckets')} ({table.bucket_key || '—'}, {table.buckets ?? 0})
          </div>
          <div className="mt-1 flex flex-wrap gap-1">
            {table.bucket_mismatches.map((bucket) => (
              <ToneBadge key={bucket.bucket} tone="amber">
                #{bucket.bucket} {bucket.source_rows}/{bucket.target_rows}
              </ToneBadge>
            ))}
          </div>
          {table.bucket_scan_truncated ? (
            <p className="mt-1 text-muted-foreground">{t('integrity.truncated')}</p>
          ) : null}
        </div>
      ) : null}
      {table.row_diffs?.length ? (
        <div className="mt-2 text-xs">
          <button
            type="button"
            className="font-medium underline-offset-2 hover:underline"
            onClick={() => setShowDiffs((prev) => !prev)}
          >
            {t('integrity.rowDiffs')} ({table.row_diffs.length}
            {table.row_diff_scope ? ` · ${table.row_diff_scope}` : ''})
          </button>
          {showDiffs ? (
            <ul className="mt-1 space-y-1">
              {table.row_diffs.map((diff) => (
                <RowDiff key={`${diff.kind}:${diff.key}`} t={t} diff={diff} />
              ))}
            </ul>
          ) : null}
          {table.row_diff_truncated ? (
            <p className="mt-1 text-muted-foreground">{t('integrity.truncated')}</p>
          ) : null}
        </div>
      ) : null}
    </div>
  );
}

function RowDiff({ t, diff }: { t: TFunc; diff: ReconcileRowDiff }) {
  return (
    <li className="flex flex-wrap items-center gap-2">
      <ToneBadge tone={rowDiffTone(diff.kind)}>{diff.kind}</ToneBadge>
      <span className="font-mono">{diff.key}</span>
      {diff.source_row ? (
        <span className="text-muted-foreground">
          {t('integrity.sourceRow')}: {diff.source_row}
        </span>
      ) : null}
      {diff.target_row ? (
        <span className="text-muted-foreground">
          {t('integrity.targetRow')}: {diff.target_row}
        </span>
      ) : null}
    </li>
  );
}
