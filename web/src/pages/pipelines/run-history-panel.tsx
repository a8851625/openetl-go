import { useEffect, useState } from 'react';
import { api } from '@/lib/api';
import { type RunRecoveryLinks } from '@/lib/run-history';
import { recoveryContext } from '@/lib/recovery';
import { routeToHash } from '@/lib/routing';
import type { Lang } from '@/i18n';

type Run = {
  id: number; status: string; started_at?: string; finished_at?: string;
  last_error?: string; last_error_code?: string; last_error_remediation?: string;
  records_written?: number; records_dlq?: number;
};
type History = { history: Run[]; history_persistence_failed?: boolean };

/** SQL history is separate from current-process stats and recovery facts. */
export function RunHistoryPanel({ pipelineId, runId, lang }: { pipelineId?: string; runId?: string; lang: Lang }) {
  const [result, setResult] = useState<{ pipelineId: string; data?: History; error?: string }>();
  const [diagnostics, setDiagnostics] = useState<{ pipelineId: string; runId: string; data?: RunRecoveryLinks; error?: boolean }>();
  const zh = lang === 'zh';
  useEffect(() => {
    if (!pipelineId) return;
    let active = true;
    api<History>(`/api/v2/pipelines/${encodeURIComponent(pipelineId)}/history`)
      .then(data => { if (active) setResult({ pipelineId, data }); })
      .catch(() => { if (active) setResult({ pipelineId, error: 'unavailable' }); });
    return () => { active = false; };
  }, [pipelineId, runId]);
  useEffect(() => {
    if (!pipelineId || !runId) return;
    let active = true;
    api<RunRecoveryLinks>(`/api/v2/pipelines/${encodeURIComponent(pipelineId)}/history/recovery?run_id=${encodeURIComponent(runId)}`)
      .then(data => { if (active && data.pipeline_id === pipelineId && data.run_id === runId) setDiagnostics({ pipelineId, runId, data }); })
      .catch(() => { if (active) setDiagnostics({ pipelineId, runId, error: true }); });
    return () => { active = false; };
  }, [pipelineId, runId]);
  const events = diagnostics && diagnostics.pipelineId === pipelineId && diagnostics.runId === runId ? diagnostics : undefined;
  const current = result?.pipelineId === pipelineId ? result : undefined;
  const rows = current?.data?.history.filter(row => !runId || (Number.isSafeInteger(row.id) && String(row.id) === runId));
  const context = { pipelineId, ...(runId ? { runId } : {}) };
  return <section className="mb-4 space-y-3 rounded-lg border p-3" data-testid="detail-run-history">
    <h3>{zh ? '持久化运行历史（最近 20 次）' : 'Persisted run history (latest 20)'}</h3>
    {!pipelineId ? <p role="alert">{zh ? '管道身份未知，无法读取历史。' : 'Pipeline identity unknown; history unavailable.'}</p>
      : current?.error ? <p role="alert">{zh ? '运行历史不可用，请恢复元数据存储后重试。' : 'History unavailable. Restore metadata storage and retry.'}</p>
      : !current?.data ? <p>{zh ? '加载中…' : 'Loading…'}</p>
      : <>
        {current.data.history_persistence_failed && <p role="alert">{zh ? '历史保存失败；数据库中的 running 不能证明仍在运行。保留当前进程，恢复元数据存储后重试启动。' : 'History persistence failed; SQL running does not prove execution is active. Keep this process, restore metadata storage, then retry start.'}</p>}
        {rows?.length === 0 && <p role={runId ? 'alert' : undefined}>{runId
          ? (zh ? '本次运行不在最近 20 行中：可能已过期或不属于此管道。未选择其他运行。' : 'This run is outside the latest 20 rows, expired, or belongs to another pipeline. No other run selected.')
          : (zh ? '无已保留运行；启动前拒绝可能不产生历史行。' : 'No retained runs; rejection before startup may create no history row.')}</p>}
        {rows?.map(row => <article key={row.id} data-testid="persisted-run" className="space-y-2 border-t pt-2">
          <p>#{row.id} · {row.status} · {row.started_at || '—'} → {row.finished_at || (zh ? '结束未知' : 'Completion unknown')}</p>
          <p>{zh ? '写入 / DLQ' : 'Written / DLQ'}: {row.records_written ?? '—'} / {row.records_dlq ?? '—'}</p>
          <p className="whitespace-pre-wrap break-words">{row.last_error || (zh ? '未保存错误原因，不能据此推断成功。' : 'No recorded error reason; absence does not prove success.')}</p>
          <p>{row.last_error_code || (zh ? '错误码未知' : 'Error code unknown')}</p>
          <p className="whitespace-pre-wrap break-words">{row.last_error_remediation || (zh ? '修复建议未知：检查当前管道诊断与配置，修复后重新预检。' : 'Remediation unknown: inspect current diagnostics and configuration, repair, then repeat preflight.')}</p>
          {Number.isSafeInteger(row.id) && <a className="text-primary underline" href={routeToHash({ page: 'pipeline-detail', id: pipelineId!, tab: 'runs', context: { pipelineId, runId: String(row.id) } })}>{zh ? '本次运行链接' : 'Link to this run'}</a>}
        </article>)}
        {runId && <div data-testid="run-diagnostics">
          <h4>{zh ? '按管道与历史行 ID 关联的诊断' : 'Diagnostics linked by pipeline and history ID'}</h4>
          {events?.data?.diagnostics.map(event => <p key={event.id}>#{event.id} · {event.kind} · {event.outcome} · {event.code || '—'} · run={event.run_id} · batch={event.batch_id || '—'}</p>)}
          <p>{zh ? '仅检查最早的 1000 个已保留事件；采样、过期与保存失败会造成缺失，缺事件不证明未执行。' : 'Only the first 1000 retained events are inspected; sampling, expiry and save failure can omit evidence. Absence does not prove no execution.'}</p>
          {!events?.data?.diagnostics.length && <p>{zh ? '未取得关联诊断：可能加载中、不可用或没有已保留关联。' : 'Linked diagnostics unknown: loading, unavailable or no retained association.'}</p>}
          {(events?.data?.diagnostics_has_more || events?.data?.recovery_has_more || events?.data?.unmatched_captures) && <p>{zh ? '还有事件或恢复记录未检查，部分关联未知。' : 'Uninspected events or recovery records remain; some associations are unknown.'}</p>}
          {events?.data?.events.map(record => {
            const task = { ...recoveryContext(record), runId };
            return <div key={record.id} className="space-x-3" data-testid="run-recovery-link" data-recovery-id={record.id}>
              <span>{record.id} · {record.state}</span>
              <a className="text-primary underline" href={routeToHash({ page: 'issues', context: task })}>{zh ? '本次捕获的恢复记录' : 'Recovery captured in this run'}</a>
              <a className="text-primary underline" href={routeToHash({ page: 'dlq', context: task })}>DLQ / replay</a>
              <a className="text-primary underline" href={routeToHash({ page: 'pipeline-detail', id: pipelineId!, tab: 'integrity', context: task })}>{zh ? '修复后核验' : 'Verify after repair'}</a>
            </div>;
          })}
          {!events?.data?.events.length && <p>{zh ? '恢复关联未知：未取得持久化捕获身份；不会按时间或错误文本匹配。' : 'Recovery association unknown: no retained capture identity. Time and error text are not used to match.'}</p>}
        </div>}
        <p>{zh ? '关联只来自成功持久化捕获的精确身份，可能跨多次运行；它不推断故障根因。无已保留关联时，核验仍只代表所查询的数据范围。' : 'Association uses the exact committed capture identity and may span runs; it does not infer a root cause. Without retained links, verification describes only its queried data scope.'}</p>
        <div className="flex gap-3">
          <a className="text-primary underline" href={routeToHash({ page: 'pipeline-detail', id: pipelineId!, tab: 'logs', context })}>{zh ? '诊断' : 'Diagnostics'}</a>
          <a className="text-primary underline" href={routeToHash({ page: 'dlq', context })}>DLQ / replay</a>
          <a className="text-primary underline" href={routeToHash({ page: 'pipeline-detail', id: pipelineId!, tab: 'integrity', context })}>{zh ? '修复后核验' : 'Verify after repair'}</a>
        </div>
        <p>{zh ? '先修复并预检，再 dry-run，显式 replay 后按业务键/版本核对目标。at-least-once：replay 可能重复，resolved 或 replay 成功不代表业务核验通过。' : 'Repair and preflight, then dry-run; explicitly replay and verify target business keys/versions. At-least-once: replay may duplicate; resolved or replay success does not prove business verification.'}</p>
      </>}
  </section>;
}
