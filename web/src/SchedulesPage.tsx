import React, { useEffect, useMemo, useState } from 'react';
import cronstrue from 'cronstrue';
import type { TFunc, Lang } from './types';
import { Button } from '@/components/ui/button';
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card';
import { Input } from '@/components/ui/input';
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table';
import { EmptyState, ErrorBox } from '@/components/shared/empty-state';
import { StatusDot, ToneBadge } from '@/components/shared/status-badge';
import { cn } from '@/lib/utils';
import { ConfirmDialog } from '@/components/shared/confirm-dialog';
import { ScheduleEditorDialog } from '@/components/schedule-editor-dialog';
import { routeToHash } from '@/lib/routing';
import { getToken } from '@/lib/api';

type Pipeline = { id?: string; name: string; status: string; stats?: Record<string, number> };
type Schedule = { type: string; cron?: string; interval_sec?: number; depends_on?: string[] };
type ScheduleRow = Pipeline & { enabled: boolean; schedule?: Schedule };
type RunHistory = {
 last_error?: string;
 last_error_code?: string;
 last_error_remediation?: string;
  id: number;
  status: string;
  started_at?: string;
  finished_at?: string;
  records_read?: number;
  records_written?: number;
  records_failed?: number;
  records_dlq?: number;
};

const selectClass =
  'flex h-9 w-full rounded-md border border-input bg-transparent px-3 py-1 text-sm shadow-sm transition-colors focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring';

async function api<T>(path: string, init: RequestInit = {}): Promise<T> {
  const token = getToken();
  const headers = new Headers(init.headers);
  headers.set('Content-Type', 'application/json');
  if (token) headers.set('X-API-Token', token);
  const res = await fetch(path, { ...init, headers });
  const text = await res.text();
  const data = text ? JSON.parse(text) : {};
  if (!res.ok) throw new Error(data.error || text || `${res.status}`);
  return data as T;
}

function normalizePipelines(data: any): Pipeline[] {
  if (!Array.isArray(data?.pipelines)) return [];
  return data.pipelines
    .filter((p: any) => p && typeof p.name === 'string')
    .map((p: any) => ({
      id: typeof p.id === 'string' && p.id.trim() ? p.id.trim() : undefined,
      name: p.name,
      status: typeof p.status === 'string' ? p.status : 'unknown',
      stats: p.stats || {},
    }));
}

function pipelineKey(p?: Pick<Pipeline, 'id' | 'name'> | null) {
  return (p?.id || p?.name || '').trim();
}

function pipelineRef(p?: Pick<Pipeline, 'id' | 'name'> | null) {
  return encodeURIComponent(pipelineKey(p));
}

function describeSchedule(t: TFunc, lang: Lang, schedule?: Schedule) {
  if (!schedule) return t('sched.manual');
  if (schedule.type === 'cron' && schedule.cron) {
    try {
      return cronstrue.toString(schedule.cron, { locale: lang === 'zh' ? 'zh_CN' : 'en' });
    } catch {
      return t('sched.invalidCron');
    }
  }
  if (schedule.type === 'periodic') return `${schedule.interval_sec || 0}s`;
  if (schedule.type === 'dependency') {
    const deps = Array.isArray(schedule.depends_on) ? schedule.depends_on : [];
    return deps.length > 0 ? deps.join(', ') : t('sched.dependency');
  }
  return t(`sched.${schedule.type}`);
}

const typeTone: Record<string, 'emerald' | 'emerald' | 'blue' | 'emerald' | 'slate' | 'slate'> = {
  streaming: 'emerald',
  once: 'emerald',
  periodic: 'blue',
  cron: 'emerald',
  dependency: 'slate',
  manual: 'slate',
};

export function SchedulesPage({ t, lang, pipelines }: { t: TFunc; lang: Lang; pipelines: any }) {
  const [filter, setFilter] = useState('all');
  const [rows, setRows] = useState<ScheduleRow[]>([]);
  const [selected, setSelected] = useState('');
  const [editorOpen, setEditorOpen] = useState(false);
  const [cronInput, setCronInput] = useState('');
  const [cronDesc, setCronDesc] = useState('');
  const [history, setHistory] = useState<RunHistory[]>([]);
 const [historyError,setHistoryError]=useState('');
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState('');
  const [message, setMessage] = useState('');
  const [refreshKey, setRefreshKey] = useState(0);

  const allPipelines = useMemo(() => normalizePipelines(pipelines.data), [pipelines.data]);

  useEffect(() => {
    let cancelled = false;
    async function load() {
      // UI-A.4 (P1-17): avoid the N+1 fan-out on every refresh/selection —
      // load schedule state once per pipeline-list change (not per `selected`
      // change), and mark fetch failures as `unavailable` instead of silently
      // rendering them as disabled.
      const loaded = await Promise.all(
        allPipelines.map(async (p) => {
          try {
            const res = await api<{ enabled: boolean; schedule?: Schedule }>(
              `/api/v2/pipelines/${pipelineRef(p)}/schedule`,
            );
            return { ...p, enabled: !!res.enabled, schedule: res.schedule, unavailable: false };
          } catch {
            return { ...p, enabled: false, unavailable: true };
          }
        }),
      );
      if (!cancelled) {
        setRows(loaded);
        if (!selected && loaded[0]) setSelected(pipelineKey(loaded[0]));
      }
    }
    load();
    return () => {
      cancelled = true;
    };
    // `selected` intentionally excluded: selecting a row must not refetch
    // schedules for every pipeline (was the N+1 amplifier).
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [allPipelines, refreshKey]);

  const selectedRow = rows.find((r) => pipelineKey(r) === selected || r.name === selected);

  useEffect(() => {
    if (!selected) {
      setHistory([]);
      setHistoryError('');
      return;
    }
    let cancelled = false;
    setHistory([]);
    setHistoryError('');
    api<{ history: RunHistory[]; history_persistence_failed?: boolean }>(`/api/v2/pipelines/${encodeURIComponent(selected)}/history`)
      .then((res) => {
        if (!cancelled) {
          setHistory(Array.isArray(res.history) ? res.history : []);
          setHistoryError(res.history_persistence_failed ? t('sched.historyPending') : '');
        }
      })
      .catch(() => {
        if (!cancelled) { setHistory([]); setHistoryError(t('sched.historyUnavailable')); }
      });
    return () => {
      cancelled = true;
    };
  }, [selected, refreshKey, t]);

  const filtered =
    filter === 'all'
      ? rows
      : rows.filter((p) => (p.enabled ? p.schedule?.type : 'manual') === filter);

  const counts = {
    streaming: rows.filter((p) => p.enabled && p.schedule?.type === 'streaming').length,
    cron: rows.filter((p) => p.enabled && p.schedule?.type === 'cron').length,
    periodic: rows.filter((p) => p.enabled && p.schedule?.type === 'periodic').length,
    manual: rows.filter((p) => !p.enabled).length,
  };

  const parseCron = () => {
    if (!cronInput) {
      setCronDesc('');
      return;
    }
    try {
      const desc = cronstrue.toString(cronInput, { locale: lang === 'zh' ? 'zh_CN' : 'en' });
      setCronDesc(desc);
    } catch {
      setCronDesc(t('sched.invalidCron'));
    }
  };

  // UI-B.3: pending-confirmation state instead of window.confirm.
  const [pendingRunNow, setPendingRunNow] = useState(false);
  const runNow = async () => {
    if (!selected) return;
    // UI-A.4 (P1-18): Run now is a high-impact action — confirm first.
    // UI-B.3: replaced the blocking window.confirm with the shared dialog.
    setBusy(true);
    setError('');
    setMessage('');
    try {
      await api(`/api/v2/pipelines/${encodeURIComponent(selected)}/start`, { method: 'POST' });
      setMessage(t('sched.runStarted'));
      setRefreshKey((n) => n + 1);
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    } finally {
      setBusy(false);
    }
  };

  const selectedName = selectedRow?.name || selected;

  return (
    <div className="space-y-6">
      <div className="rounded-xl border border-border bg-muted/30 px-4 py-3 text-sm text-muted-foreground" data-testid="sched-overview-hint">
        {t('sched.overviewHint')}
      </div>
      <div className="grid grid-cols-2 gap-4 md:grid-cols-4">
        <Summary label={t('sched.streaming')} value={counts.streaming} tone="text-primary" />
        <Summary label={t('sched.cron')} value={counts.cron} tone="text-primary" />
        <Summary label={t('sched.periodic')} value={counts.periodic} tone="text-blue-600 dark:text-blue-400" />
        <Summary label={t('sched.manual')} value={counts.manual} tone="text-slate-600 dark:text-slate-300" />
      </div>

      {error && <ErrorBox message={error} />}
      {message && (
        <div className="rounded-lg border border-emerald-200 bg-emerald-50 p-4 text-sm text-emerald-700 dark:border-emerald-900 dark:bg-emerald-950/40 dark:text-emerald-300">
          {message}
        </div>
      )}

      {/* UI-D.3: grid items otherwise use their min-content width at 390px,
          allowing editor controls to widen the whole application. Keep both
          columns shrinkable; desktop retains the xl detail layout. */}
      <div className="grid min-w-0 gap-6 xl:grid-cols-[380px_minmax(0,1fr)]">
        <div className="min-w-0 space-y-6">
          <Card>
            <CardHeader className="pb-3">
              <CardTitle className="text-sm">{t('sched.editor')}</CardTitle>
            </CardHeader>
            <CardContent className="space-y-3">
              <p className="text-xs text-muted-foreground">{t('sched.dialogHint')}</p>
              <label className="block">
                <span className="mb-1 block text-xs font-medium uppercase tracking-wide text-muted-foreground">
                  {t('sched.pipeline')}
                </span>
                <select
                  className={selectClass}
                  value={selected}
                  onChange={(e) => setSelected(e.target.value)}
                >
                  {rows.map((p) => (
                    <option key={pipelineKey(p)} value={pipelineKey(p)}>
                      {p.name}
                    </option>
                  ))}
                </select>
              </label>
              <div className="flex flex-wrap gap-2">
                <Button
                  size="sm"
                  disabled={!selected}
                  onClick={() => setEditorOpen(true)}
                  data-testid="sched-open-editor"
                >
                  {t('sched.editInDialog')}
                </Button>
                <Button
                  size="sm"
                  variant="secondary"
                  disabled={busy || !selected}
                  onClick={() => setPendingRunNow(true)}
                >
                  {t('sched.runNow')}
                </Button>
              </div>
              {selectedRow && (
                <div className="rounded-lg bg-muted/40 px-3 py-2 text-xs text-muted-foreground">
                  {describeSchedule(t, lang, selectedRow.enabled ? selectedRow.schedule : undefined)}
                </div>
              )}
            </CardContent>
          </Card>

          <Card>
            <CardHeader className="pb-3">
              <CardTitle className="text-sm">{t('common.cron')}</CardTitle>
            </CardHeader>
            <CardContent className="space-y-3">
              <label htmlFor="schedules-cron-input" className="sr-only">
                {t('common.cron')}
              </label>
              <div className="flex gap-2">
                <Input
                  id="schedules-cron-input"
                  className="flex-1 font-mono"
                  placeholder="*/5 * * * *"
                  value={cronInput}
                  onChange={(e) => {
                    setCronInput(e.target.value);
                    setCronDesc('');
                  }}
                />
                <Button variant="secondary" onClick={parseCron}>
                  {t('common.parse')}
                </Button>
              </div>
              {cronDesc && (
                <div
                  className={cn(
                    'text-sm',
                    cronDesc === t('sched.invalidCron')
                      ? 'text-rose-600'
                      : 'text-emerald-600 dark:text-emerald-400',
                  )}
                >
                  {cronDesc}
                </div>
              )}
            </CardContent>
          </Card>
        </div>

        <div className="min-w-0 space-y-6">
          <Card>
            <CardHeader className="flex flex-row flex-wrap items-center justify-between gap-2 space-y-0 pb-3">
              <CardTitle className="text-sm">{t('sched.title')}</CardTitle>
              <div className="flex flex-wrap gap-2">
                {['all', 'cron', 'periodic', 'streaming', 'dependency', 'manual'].map((f) => (
                  <Button
                    key={f}
                    size="sm"
                    variant={filter === f ? 'default' : 'secondary'}
                    onClick={() => setFilter(f)}
                  >
                    {f === 'all' ? t('common.all') : t(`sched.${f}`)}
                  </Button>
                ))}
              </div>
            </CardHeader>
            <CardContent className="p-0">
              {filtered.length === 0 ? (
                <div className="p-6">
                  <EmptyState text={t('sched.noSchedules')} />
                </div>
              ) : (
                <Table>
                  <TableHeader>
                    <TableRow>
                      <TableHead>{t('sched.pipeline')}</TableHead>
                      <TableHead>{t('sched.triggerType')}</TableHead>
                      <TableHead>{t('sched.expression')}</TableHead>
                      <TableHead>{t('common.status')}</TableHead>
                      <TableHead>{t('sched.nextRun')}</TableHead>
                      <TableHead className="w-[100px]"></TableHead>
                    </TableRow>
                  </TableHeader>
                  <TableBody>
                    {filtered.map((p) => {
                      const schedType = p.enabled ? p.schedule?.type || 'manual' : 'manual';
                      const key = pipelineKey(p);
                      return (
                        <TableRow
                          key={key}
                          className={cn('cursor-pointer', selected === key && 'bg-muted/50')}
                          onDoubleClick={() => { setSelected(key); setEditorOpen(true); }}
                          onClick={() => setSelected(key)}
                        >
                          <TableCell className="font-medium">{p.name}</TableCell>
                          <TableCell>
                            <ToneBadge tone={typeTone[schedType] || 'slate'}>{schedType}</ToneBadge>
                            {(p as any).unavailable && (
                              <span className="ml-2 rounded bg-amber-100 px-1.5 py-0.5 text-[11px] text-amber-800 dark:bg-amber-950/50 dark:text-amber-300" title="schedule state could not be loaded">
                                {t('sched.unavailable')}
                              </span>
                            )}
                          </TableCell>
                          <TableCell className="text-sm text-muted-foreground">
                            {p.schedule?.cron ||
                              (p.schedule?.interval_sec ? `${p.schedule.interval_sec}s` : '—')}
                          </TableCell>
                          <TableCell>
                            <StatusDot status={p.status} className="mr-2 inline-block" />
                            <span className="text-sm">{p.status}</span>
                          </TableCell>
                          <TableCell className="text-sm text-muted-foreground">
                            {describeSchedule(t, lang, p.enabled ? p.schedule : undefined)}
                          </TableCell>
                          <TableCell className="text-right">
                            <Button
                              size="sm"
                              variant="outline"
                              onClick={(e) => {
                                e.stopPropagation();
                                setSelected(key);
                                setEditorOpen(true);
                              }}
                            >
                              {t('sched.edit')}
                            </Button>
                          </TableCell>
                        </TableRow>
                      );
                    })}
                  </TableBody>
                </Table>
              )}
            </CardContent>
          </Card>

          <Card>
            <CardHeader className="pb-3">
              <CardTitle className="text-sm">{t('sched.history')}</CardTitle>
            </CardHeader>
            <CardContent className="p-0">
              {historyError && <p role="alert" data-testid="history-persistence-error" className="mb-3 text-sm text-destructive">{historyError}</p>}
              {history.length === 0 ? (
                <div className="p-8 text-center text-sm text-muted-foreground">
                  {t('sched.noHistory')}
                </div>
              ) : (
                <Table>
                  <TableHeader>
                    <TableRow>
                      <TableHead>ID</TableHead>
                      <TableHead>{t('common.status')}</TableHead>
                      <TableHead>{t('sched.started')}</TableHead>
                      <TableHead>{t('sched.finished')}</TableHead>
                      <TableHead>{t('pipe.written')}</TableHead>
                      <TableHead>DLQ</TableHead>
                      <TableHead>{t('sched.runError')}</TableHead>
                    </TableRow>
                  </TableHeader>
                  <TableBody>
                    {history.map((run) => (
                      <TableRow key={run.id}>
                        <TableCell>{run.id}</TableCell>
                        <TableCell>{run.status}</TableCell>
                        <TableCell className="text-xs text-muted-foreground">
                          {run.started_at || '—'}
                        </TableCell>
                        <TableCell className="text-xs text-muted-foreground">
                          {run.finished_at || '—'}
                        </TableCell>
                        <TableCell>{run.records_written || 0}</TableCell>
                        <TableCell>{run.records_dlq || 0}</TableCell>
                        <TableCell className="min-w-48 max-w-md whitespace-normal break-words" data-testid="run-history-error">
                          {run.last_error || run.last_error_code || run.last_error_remediation ? <details>
                            <summary className="cursor-pointer">{run.last_error_code || t('sched.runError')}</summary>
                            <p className="mt-2 whitespace-pre-wrap">{run.last_error}</p>
                            {run.last_error_remediation && <p className="mt-2">{run.last_error_remediation}</p>}
                          </details> : '—'}
                          {selected && Number.isSafeInteger(run.id) && <a className="block text-primary underline" data-testid="run-history-link" href={routeToHash({ page: 'pipeline-detail', id: selected, tab: 'runs', context: { pipelineId: selected, runId: String(run.id) } })}>{lang === 'zh' ? '定位本次运行' : 'Inspect this run'}</a>}
                        </TableCell>
                      </TableRow>
                    ))}
                  </TableBody>
                </Table>
              )}
            </CardContent>
          </Card>
        </div>
      </div>

      <ScheduleEditorDialog
        t={t}
        lang={lang}
        open={editorOpen && !!selected}
        pipelineRef={encodeURIComponent(selected)}
        pipelineName={selectedName}
        onClose={() => setEditorOpen(false)}
        onSaved={() => setRefreshKey((n) => n + 1)}
      />
      <ConfirmDialog
        open={pendingRunNow}
        onOpenChange={setPendingRunNow}
        title={t('sched.confirmRunNowTitle')}
        description={t('sched.confirmRunNow').replace('{name}', selectedName || selected)}
        confirmLabel={t('sched.runNow')}
        cancelLabel={t('ui.cancel')}
        destructive
        onConfirm={() => runNow()}
      />
    </div>
  );
}

function Summary({ label, value, tone }: { label: string; value: number; tone: string }) {
  return (
    <Card>
      <CardContent className="p-5">
        <span className="text-xs font-medium uppercase tracking-wide text-muted-foreground">
          {label}
        </span>
        <div className={`mt-2 text-3xl font-bold ${tone}`}>{value}</div>
      </CardContent>
    </Card>
  );
}
