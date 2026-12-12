import React, { useState, useCallback, useMemo, useEffect, useRef } from 'react';
import {
  ReactFlow, Controls, Background, MiniMap, Handle, Position,
  addEdge, useNodesState, useEdgesState,
  type Node, type Edge, type Connection, type NodeTypes, NodeProps,
  BackgroundVariant, MarkerType,
} from '@xyflow/react';
import '@xyflow/react/dist/style.css';
import { Workflow } from 'lucide-react';
import YAML from 'yaml';
import cronstrue from 'cronstrue';
import type { TFunc, Lang } from './types';
import { ConfigForm, filterFieldsByScope, type ConfigFieldIssue, type PluginSchemaField } from './configFields';
import { Button } from '@/components/ui/button';
import { ApiErrorPanel } from '@/components/shared/api-error-panel';
import { ToneBadge } from '@/components/shared/status-badge';
import { ErrorDetails } from '@/components/shared/error-details';
import { ConfirmDialog } from '@/components/shared/confirm-dialog';
import { cn } from '@/lib/utils';
import {
  validateTopology,
  wouldCreateCycle,
  issueNodeIds,
  type TopologyIssue,
} from '@/lib/dag-topology';
import { useTheme } from '@/components/theme-provider';
import {
  api,
  apiErrorIssues,
  apiErrorPayload,
  toApiErrorDetails,
  type ApiErrorDetails,
  type ApiIssue,
} from '@/lib/api';

const selectClass =
  'flex h-9 w-full rounded-md border border-input bg-transparent px-3 py-1 text-sm shadow-sm focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring';
const fieldClass =
  'flex h-9 w-full rounded-md border border-input bg-transparent px-3 py-1 text-sm shadow-sm focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring';
const areaClass =
  'flex min-h-[60px] w-full rounded-md border border-input bg-transparent px-3 py-2 text-sm shadow-sm focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring';

// ── Types ─────────────────────────────────────────────────────────────

type PluginSchemaResp = {
  sources: Record<string, PluginSchemaField[]>;
  sinks: Record<string, PluginSchemaField[]>;
  transforms: Record<string, PluginSchemaField[]>;
};

type PluginListResp = { sources: string[]; sinks: string[]; transforms: string[] };

type ConnectorDescriptor = {
  kind: string;
  type: string;
  supported_schedules?: string[];
  default_schedule?: string;
};

type ConnectionEntry = {
  name: string;
  kind: 'source' | 'sink' | 'transform';
  type: string;
  last_status?: string;
  last_error?: string;
  updated_at?: string;
};

type ConnectionContext = {
  recommendations?: { field: string; value: unknown; reason: string }[];
  introspection?: {
    ok?: boolean;
    status?: string;
    error?: string;
    tables?: { name: string; schema?: string; columns?: { name: string; data_type?: string }[] }[];
    topics?: { name: string; partitions?: { id: number }[] }[];
    targets?: { kind: string; location: string; prefix?: string; format?: string; writable?: boolean }[];
    schema?: { name: string; data_type?: string }[];
    sample?: Record<string, unknown>[];
    warnings?: string[];
  };
};
type ConnectionRecommendation = { field: string; value: unknown; reason: string };

function normalizeConnectionEntry(raw: any): ConnectionEntry | null {
  if (!raw || typeof raw !== 'object') return null;
  const name = String(raw.name || raw.Name || '').trim();
  const kind = String(raw.kind || raw.Kind || '').trim();
  const type = String(raw.type || raw.Type || '').trim();
  if (!name || !type || (kind !== 'source' && kind !== 'sink' && kind !== 'transform')) return null;
  return {
    name,
    kind,
    type,
    last_status: raw.last_status || raw.LastStatus,
    last_error: raw.last_error || raw.LastError,
    updated_at: raw.updated_at || raw.UpdatedAt,
  };
}

type DAGNodeData = {
  kind: string;
  plugin: string;
  connection?: string;
  config: Record<string, unknown>;
  label: string;
};

type ScheduleConfig = {
  type: string;
  cron?: string;
  interval_sec?: number;
  depends_on?: string[];
};

type ValidateResult = {
  valid?: boolean;
  warnings?: string[];
  errors?: string[];
  issues?: ApiIssue[];
  field_issues?: { level?: string; field: string; node?: string; check?: string; message: string; remediation?: string }[];
  preflight_warnings?: string[];
  preflight_valid?: boolean;
  preflight?: {
    passed?: boolean;
    summary?: string;
    issues?: { level: string; check: string; message: string; remediation?: string }[];
    field_issues?: { level: string; field: string; check: string; message: string; remediation?: string }[];
    ddl_preview?: { dialect: string; table: string; statements?: string[]; warnings?: string[] };
    guidance?: { level: string; category: string; code: string; message: string; action?: string }[];
    readiness?: {
      kind: string;
      type: string;
      maturity: string;
      status: string;
      summary?: string;
      gates?: { code: string; label: string; status: string; evidence?: string; remediation?: string }[];
    }[];
    recommendations?: { path: string; value: unknown; reason: string; safety?: string }[];
  };
};

type AIGenerationResp = {
  yaml?: string;
  context_pack_version?: string;
  validation?: ValidateResult;
  review?: {
    missing_fields?: { kind: string; type: string; field: string; secret?: boolean; message: string }[];
    risk_flags?: { code: string; level: string; message: string; remediation?: string }[];
    requires_confirmation?: { code: string; message: string }[];
    recommended_actions?: string[];
  };
};

// ── Visual Constants ──────────────────────────────────────────────────

const KIND_STYLES: Record<string, { color: string; bg: string; border: string; icon: string }> = {
  source:       { color: '#0ea5e9', bg: '#ecfeff', border: '#67e8f9', icon: '⬛' },
  transform:    { color: '#8b5cf6', bg: '#f5f3ff', border: '#c4b5fd', icon: '◆' },
  sink:         { color: '#10b981', bg: '#ecfdf5', border: '#6ee7b7', icon: '▼' },
  fanout:       { color: '#f59e0b', bg: '#fffbeb', border: '#fcd34d', icon: 'Ⓕ' },
  router:       { color: '#ef4444', bg: '#fef2f2', border: '#fca5a5', icon: 'Ⓡ' },
  tap:          { color: '#06b6d4', bg: '#ecfeff', border: '#67e8f9', icon: 'Ⓣ' },
  rate_limiter: { color: '#84cc16', bg: '#f7fee7', border: '#bef264', icon: 'ⓛ' },
  enricher:     { color: '#ec4899', bg: '#fdf2f8', border: '#f9a8d4', icon: 'Ⓔ' },
  lookup:       { color: '#a855f7', bg: '#faf5ff', border: '#d8b4fe', icon: 'Ⓛ' },
};

const ADVANCED_NODE_KINDS = ['fanout', 'router', 'tap', 'rate_limiter', 'enricher', 'lookup'];
const ADVANCED_TRANSFORM_PLUGINS = new Set(ADVANCED_NODE_KINDS);

// Toolbar palette grouped by category
const NODE_PALETTE = (t: (key: string) => string): { category: string; catLabel: string; catColor: string; nodes: { kind: string; label: string; defaultPlugin: string }[] }[] => [
  {
    category: 'io', catLabel: t('category.io'), catColor: '#0ea5e9',
    nodes: [
      { kind: 'source', label: t('node.source'), defaultPlugin: 'file' },
      { kind: 'sink', label: t('node.sink'), defaultPlugin: 'file_sink' },
    ],
  },
  {
    category: 'process', catLabel: t('category.process'), catColor: '#8b5cf6',
    nodes: [
      { kind: 'transform', label: t('node.transform'), defaultPlugin: 'identity' },
    ],
  },
  {
    category: 'flow', catLabel: t('category.flowControl'), catColor: '#f59e0b',
    nodes: [
      { kind: 'fanout', label: t('node.fanout'), defaultPlugin: 'fanout' },
      { kind: 'router', label: t('node.router'), defaultPlugin: 'router' },
    ],
  },
  {
    category: 'observe', catLabel: t('category.observe'), catColor: '#06b6d4',
    nodes: [
      { kind: 'tap', label: t('node.tap'), defaultPlugin: 'tap' },
      { kind: 'rate_limiter', label: t('node.rateLimiter'), defaultPlugin: 'rate_limiter' },
    ],
  },
  {
    category: 'enrich', catLabel: t('category.enrich'), catColor: '#ec4899',
    nodes: [
      { kind: 'enricher', label: t('node.enricher'), defaultPlugin: 'enricher' },
      { kind: 'lookup', label: t('node.lookup'), defaultPlugin: 'lookup' },
    ],
  },
];

// Allocate `${kind}-${n}` that does not collide with any node already on the
// canvas. A module-level counter alone is wrong when editing an existing
// pipeline: loadSpecIntoCanvas seeds transform-1..N, but the counter resets
// on page load, so the next palette click reused transform-1 and React Flow
// replaced the previous transform node instead of appending.
function nextNodeId(kind: string, existingIds: Iterable<string>) {
  const used = new Set(existingIds);
  let n = 1;
  while (used.has(`${kind}-${n}`)) n += 1;
  return `${kind}-${n}`;
}

function schedulePolicyForSources(sourcePlugins: string[], descriptors: ConnectorDescriptor[]) {
  if (sourcePlugins.length === 0) return { supported: ALL_SCHEDULE_TYPES, defaultType: 'streaming' };
  const sourceDescriptors = sourcePlugins
    .map((plugin) => descriptors.find((d) => d.kind === 'source' && d.type === plugin))
    .filter(Boolean) as ConnectorDescriptor[];
  if (sourceDescriptors.length !== sourcePlugins.length) {
    return { supported: ALL_SCHEDULE_TYPES, defaultType: 'streaming' };
  }
  const supported = sourceDescriptors
    .map((d) => d.supported_schedules || ALL_SCHEDULE_TYPES)
    .reduce((acc, current) => acc.filter((value) => current.includes(value)), ALL_SCHEDULE_TYPES);
  const firstDefault = sourceDescriptors[0]?.default_schedule || supported[0] || 'streaming';
  return {
    supported: supported.length > 0 ? supported : [],
    defaultType: supported.includes(firstDefault) ? firstDefault : supported[0] || firstDefault,
  };
}

// ── Custom Node Component with Handles ────────────────────────────────

function PipelineNode({ id, data, selected }: NodeProps) {
  const d = data as DAGNodeData;
  const style = KIND_STYLES[d.kind] || KIND_STYLES.transform;
  // Topology failures are anchored to the offending node so the operator can
  // see which one to fix instead of reading a detached error list.
  const invalid = Boolean((d as DAGNodeData & { invalid?: boolean }).invalid);
  return (
    <div
      data-invalid={invalid ? 'true' : undefined}
      title={invalid ? (d as DAGNodeData & { invalidReason?: string }).invalidReason : undefined}
      style={{
        background: invalid ? '#fff1f2' : style.bg,
        borderColor: invalid ? '#e11d48' : selected ? style.color : style.border,
        borderWidth: invalid ? 2.5 : selected ? 2.5 : 2,
        borderStyle: 'solid',
        borderRadius: 10,
        padding: '10px 16px',
        minWidth: 150,
        position: 'relative',
      }}
    >
      {/* Input handle (top) — except for sources */}
      {d.kind !== 'source' && (
        <Handle
          type="target"
          position={Position.Top}
          style={{ background: style.color, width: 10, height: 10, border: 'none' }}
          id="in"
        />
      )}
      {/* Node label */}
      <div style={{ display: 'flex', alignItems: 'center', gap: 6 }}>
        <span style={{ fontSize: 10, color: style.color }}>{style.icon}</span>
        <span style={{ fontSize: 10, textTransform: 'uppercase', letterSpacing: 0.5, color: '#64748b' }}>{d.kind}</span>
      </div>
      <div style={{ fontSize: 13, fontWeight: 600, color: style.color, marginTop: 2 }}>{d.label || d.plugin}</div>
      <div style={{ fontSize: 11, color: '#475569', marginTop: 1 }}>{d.plugin}</div>
      {/* Output handle (bottom) — except for sinks */}
      {d.kind !== 'sink' && (
        <Handle
          type="source"
          position={Position.Bottom}
          style={{ background: style.color, width: 10, height: 10, border: 'none' }}
          id="out"
        />
      )}
    </div>
  );
}

const nodeTypes: NodeTypes = { pipelineNode: PipelineNode as any };

// ── Schedule Config Form ──────────────────────────────────────────────

const ALL_SCHEDULE_TYPES = ['streaming', 'cron', 'periodic', 'once', 'dependency'];

function ScheduleForm({
  schedule,
  onChange,
  t,
  supportedTypes = ALL_SCHEDULE_TYPES,
}: {
  schedule: ScheduleConfig;
  onChange: (s: ScheduleConfig) => void;
  t: TFunc;
  supportedTypes?: string[];
}) {
  const [cronDesc, setCronDesc] = useState('');
  const types = [
    { value: 'streaming', label: t('sched.streaming') },
    { value: 'cron', label: t('sched.cron') },
    { value: 'periodic', label: t('sched.periodic') },
    { value: 'once', label: t('sched.once') },
    { value: 'dependency', label: t('sched.dependency') },
  ].filter((tp) => supportedTypes.includes(tp.value));

  const updateType = (type: string) => {
    onChange({ ...schedule, type });
  };

  const parseCron = (cron: string) => {
    onChange({ ...schedule, cron });
    if (!cron) { setCronDesc(''); return; }
    try { setCronDesc(cronstrue.toString(cron)); } catch { setCronDesc('⚠ Invalid expression'); }
  };

  return (
    <div className="space-y-3">
      <div>
        <label className="mb-1 block text-xs font-medium text-muted-foreground">{t('sched.triggerType')}</label>
        <div className="flex flex-wrap gap-1">
          {types.map((tp) => (
            <Button
              key={tp.value}
              size="sm"
              variant={schedule.type === tp.value ? 'default' : 'secondary'}
              onClick={() => updateType(tp.value)}
            >
              {tp.label}
            </Button>
          ))}
        </div>
      </div>
      {schedule.type === 'cron' && (
        <div>
          <label className="mb-1 block text-xs font-medium text-muted-foreground">{t('common.cron')}</label>
          <input className={cn(fieldClass, "font-mono")} value={schedule.cron || ''} onChange={(e) => parseCron(e.target.value)} placeholder="*/5 * * * *" />
          {cronDesc && <div className={`mt-1 text-xs ${cronDesc.startsWith('⚠') ? 'text-rose-500' : 'text-emerald-600'}`}>{cronDesc}</div>}
          <div className="mt-1 flex flex-wrap gap-1 text-xs">
            <code className="cursor-pointer rounded bg-muted px-1.5 py-0.5 text-muted-foreground" onClick={() => parseCron('*/5 * * * *')}>*/5 * * * *</code>
            <code className="cursor-pointer rounded bg-muted px-1.5 py-0.5 text-muted-foreground" onClick={() => parseCron('0 */6 * * *')}>0 */6 * * *</code>
            <code className="cursor-pointer rounded bg-muted px-1.5 py-0.5 text-muted-foreground" onClick={() => parseCron('0 2 * * *')}>0 2 * * *</code>
          </div>
        </div>
      )}
      {schedule.type === 'periodic' && (
        <div>
          <label className="mb-1 block text-xs font-medium text-muted-foreground">{t('common.interval')}</label>
          <input type="number" className={fieldClass} value={schedule.interval_sec || 60} onChange={(e) => onChange({ ...schedule, interval_sec: parseInt(e.target.value) || 60 })} />
        </div>
      )}
      {schedule.type === 'dependency' && (
        <div>
          <label className="mb-1 block text-xs font-medium text-muted-foreground">{t('sched.dependsOn')}</label>
          <input className={fieldClass} value={(schedule.depends_on || []).join(', ')} onChange={(e) => onChange({ ...schedule, depends_on: e.target.value.split(',').map((s) => s.trim()).filter(Boolean) })} />
        </div>
      )}
      {schedule.type === 'streaming' && (
        <div className="rounded-lg bg-accent px-3 py-2 text-xs text-primary">
          {t('sched.streaming')} — {t('dag.streamingDesc')}
        </div>
      )}
      {schedule.type === 'once' && (
        <div className="rounded-lg bg-emerald-50 px-3 py-2 text-xs text-emerald-700">
          {t('sched.once')} — {t('dag.onceDesc')}
        </div>
      )}
    </div>
  );
}

// ── Main Designer Component ───────────────────────────────────────────

export function DagEditorPage({ t, lang, plugins, schema, onAction, editTarget }: {
  t: TFunc;
  lang: Lang;
  plugins: any;
  schema: any;
  onAction: (
    label: string,
    fn: () => Promise<unknown>,
    onError?: (details: ApiErrorDetails) => void,
  ) => void;
  editTarget?: string;
}) {
  const { resolvedTheme } = useTheme();
  const [nodes, setNodes, onNodesChange] = useNodesState<Node<DAGNodeData>>([]);
  const [edges, setEdges, onEdgesChange] = useEdgesState<Edge>([]);
  const [selectedNodeId, setSelectedNodeId] = useState<string | null>(null);
  const [dagFormat, setDagFormat] = useState(false);
  const [pipelineName, setPipelineName] = useState('my-pipeline');
  const [tags, setTags] = useState('');
  const [workerLabels, setWorkerLabels] = useState('');
  const [schedule, setSchedule] = useState<ScheduleConfig>({ type: 'streaming' });
  const [yamlOutput, setYamlOutput] = useState('');
  const [validateResult, setValidateResult] = useState<ValidateResult | null>(null);
  const [validateError, setValidateError] = useState<ApiErrorDetails | null>(null);
  const [operationError, setOperationError] = useState<ApiErrorDetails | null>(null);
  // Drawer: 'schedule' | 'hooks' | 'advanced' | 'ai' | 'yaml' | null
  const [drawerTab, setDrawerTab] = useState<string | null>(null);
  const [aiPrompt, setAiPrompt] = useState('');
  const [aiLoading, setAiLoading] = useState(false);
  const [aiError, setAiError] = useState('');
  const [aiResult, setAiResult] = useState<AIGenerationResp | null>(null);
  const [parallelism, setParallelism] = useState(1);
  const [maxActiveShards, setMaxActiveShards] = useState(1);
  const [maxUnavailableShardRatio, setMaxUnavailableShardRatio] = useState(0);
  const [transformWorkers, setTransformWorkers] = useState(1);
  const [sinkConcurrency, setSinkConcurrency] = useState(0);
  const [shardStrategy, setShardStrategy] = useState('round_robin');
  const [shardKey, setShardKey] = useState('');
  const [batchSize, setBatchSize] = useState(1000);
  const [flushIntervalMs, setFlushIntervalMs] = useState(1000);
  // UI-G.3: DAG Designer exposes restart_policy with the same semantics as the
  // linear wizard. '' = not configured (spec omits the key; server = never).
  const [restartMode, setRestartMode] = useState<'never' | 'on-failure' | 'always'>('never');
  const [restartMaxRestarts, setRestartMaxRestarts] = useState(3);
  const [restartInitialDelay, setRestartInitialDelay] = useState(1000);
  const [restartMaxDelay, setRestartMaxDelay] = useState(30000);
  const [restartBackoff, setRestartBackoff] = useState(2);
  const [checkpointIntervalSec, setCheckpointIntervalSec] = useState(30);
  const [backpressureBuffer, setBackpressureBuffer] = useState(100);
  const [hooks, setHooks] = useState<Record<string, { type: string; code: string; name: string; enabled: boolean }>>({});
  const [showNodeProps, setShowNodeProps] = useState(false);
  /** Transient feedback for a rejected connection (cycle / self loop). */
  const [topologyNotice, setTopologyNotice] = useState('');
  /** Topology problems surfaced on the last validate/create attempt. */
  const [topologyIssues, setTopologyIssues] = useState<TopologyIssue[]>([]);
  /** Node ids to outline as invalid (kept separate so edge-level checks can
   *  flag both endpoints). */
  const [invalidNodeIds, setInvalidNodeIds] = useState<Set<string>>(new Set());
  /** Node id awaiting delete confirmation (deleting is destructive and was
   *  previously instant and irreversible). */
  const [pendingDeleteNodeId, setPendingDeleteNodeId] = useState<string | null>(null);
  /** True once the canvas has content the operator has not saved yet. */
  const [canvasDirty, setCanvasDirty] = useState(false);
  /** React Flow instance, used to place new nodes in the visible viewport. */
  const flowRef = useRef<any>(null);
  const [testResult, setTestResult] = useState<string>('');
  const [connections, setConnections] = useState<ConnectionEntry[]>([]);
  const [descriptors, setDescriptors] = useState<ConnectorDescriptor[]>([]);
  const [selectedConnectionContext, setSelectedConnectionContext] = useState<ConnectionContext | null>(null);
  const redisStateConfigured = Boolean(schema?.data?.runtime?.redis_state_configured);

  const runEditorAction = useCallback((label: string, action: () => Promise<unknown>) => {
    onAction(label, async () => {
      try {
        const result = await action();
        setOperationError(null);
        return result;
      } catch (error) {
        setOperationError(toApiErrorDetails(error));
        throw error;
      }
    });
  }, [onAction]);

  const navigateToIssue = useCallback((issue: ApiIssue) => {
    if (issue.field === 'name') {
      window.setTimeout(() => document.querySelector<HTMLElement>('[data-field-path="name"]')?.focus(), 0);
      return;
    }
    let nodeID = issue.node_id || issue.node || '';
    if (!nodeID && issue.field?.startsWith('dag.nodes.')) {
      nodeID = issue.field.slice('dag.nodes.'.length).split('.')[0] || '';
    }
    if (!nodeID && issue.field) {
      nodeID = issue.field.match(/^dag\.nodes\[([^\]]+)\]/)?.[1] || '';
    }
    if (nodeID && nodes.some((node) => node.id === nodeID)) {
      setSelectedNodeId(nodeID);
      setShowNodeProps(true);
      setDrawerTab(null);
      // Bring the offending node into view: it may sit outside the current
      // viewport (nodes keep their stored x/y), which made "jump to node"
      // highlight something the operator could not see.
      window.setTimeout(() => {
        document
          .querySelector<HTMLElement>(`.react-flow__node[data-id="${CSS.escape(nodeID)}"]`)
          ?.scrollIntoView({ block: 'center', inline: 'center', behavior: 'smooth' });
      }, 50);
      const fieldPath = issue.field?.replace(/^dag\.nodes\[([^\]]+)\]/, 'dag.nodes.$1') || '';
      window.setTimeout(() => {
        document.querySelector<HTMLElement>(`[data-field-path="${CSS.escape(fieldPath)}"]`)?.focus();
      }, 0);
    }
  }, [nodes]);

  const testNodeConnection = async () => {
    if (!selectedNode) {
      setTestResult('⚠ ' + t('dag.testSelectNode'));
      return;
    }
    setTestResult('⏳ ' + t('dag.testing'));
    try {
      const kind = selKind === 'source' ? 'source' : selKind === 'sink' ? 'sink' : 'transform';
      if (selectedNode.data.connection) {
        const res = await apiPost(`/api/v2/connections/${encodeURIComponent(selectedNode.data.connection)}/test`, { open: true });
        if (res.ok) {
          setTestResult(`✅ ${selectedNode.data.connection} connection OK`);
        } else {
          setTestResult(`❌ ${res.stage || 'error'}: ${res.error}`);
        }
        return;
      }
      const res = await apiPost('/api/v2/connections/test', {
        kind,
        type: selPlugin,
        config: selectedNode.data.config,
        open: true,
      });
      if (res.ok) {
        const sampleInfo = res.sample ? ` (${res.count} sample records)` : '';
        setTestResult(`✅ ${kind}/${selPlugin} connection OK${sampleInfo}`);
      } else {
        setTestResult(`❌ ${res.stage || 'error'}: ${res.error}`);
      }
    } catch (e) {
      setTestResult(`❌ ${e instanceof Error ? e.message : String(e)}`);
    }
  };

  useEffect(() => {
    apiGet<{ connections?: ConnectionEntry[] }>('/api/v2/connections')
      .then((res) => setConnections((res.connections || []).map(normalizeConnectionEntry).filter((conn): conn is ConnectionEntry => conn !== null)))
      .catch(() => setConnections([]));
    apiGet<{ descriptors?: ConnectorDescriptor[] }>('/api/v2/connectors/descriptors')
      .then((res) => setDescriptors(res.descriptors || []))
      .catch(() => setDescriptors([]));
  }, []);

  const loadSpecIntoCanvas = useCallback((spec: any) => {
    if (!spec || typeof spec !== 'object') return;
    setPipelineName(spec.name || 'my-pipeline');
    setTags(Array.isArray(spec.tags) ? spec.tags.join(', ') : '');
    if (spec.schedule?.type) setSchedule(spec.schedule);
    const parallelismSpec = spec.parallelism || {};
    setMaxUnavailableShardRatio(Number(parallelismSpec.max_unavailable_shard_ratio || 0));
    const shardingSpec = parallelismSpec.sharding || {};
    const executionSpec = parallelismSpec.execution || {};
    const logicalShards = Math.max(1, Number(shardingSpec.logical_shards || parallelismSpec.shard_total || parallelismSpec.count) || 1);
    const activeShards = Math.max(1, Number(executionSpec.max_active_shards || parallelismSpec.count || logicalShards) || logicalShards);
    setParallelism(logicalShards);
    setMaxActiveShards(Math.min(activeShards, logicalShards));
    setTransformWorkers(Math.max(1, Number(executionSpec.transform_workers) || 1));
    setSinkConcurrency(Math.max(0, Number(executionSpec.sink_concurrency) || 0));
    setShardStrategy(shardingSpec.strategy || parallelismSpec.shard_strategy || 'round_robin');
    setShardKey(shardingSpec.key || parallelismSpec.shard_key || '');
    // Prefer execution.* (DAG) then top-level (linear). Fixed defaults only.
    // Do NOT close over current editor state — that recreates this callback and
    // re-triggers the editTarget load effect, snapping batch_size back.
    const nextBatch = Number(spec.execution?.batch_size ?? spec.batch_size);
    const nextFlush = Number(spec.execution?.flush_interval_ms ?? spec.flush_interval_ms);
    const nextCheckpoint = Number(spec.execution?.checkpoint_interval_sec ?? spec.checkpoint_interval_sec);
    const nextBuffer = Number(spec.execution?.backpressure_buffer ?? spec.backpressure_buffer);
    setBatchSize(Number.isFinite(nextBatch) && nextBatch > 0 ? nextBatch : 1000);
    setFlushIntervalMs(Number.isFinite(nextFlush) && nextFlush > 0 ? nextFlush : 1000);
    setCheckpointIntervalSec(Number.isFinite(nextCheckpoint) && nextCheckpoint > 0 ? nextCheckpoint : 30);
    setBackpressureBuffer(Number.isFinite(nextBuffer) && nextBuffer > 0 ? nextBuffer : 100);
    // UI-G.3: keep restart_policy when a spec is loaded into the canvas.
    const rp = spec.restart_policy || {};
    setRestartMode(rp.mode === 'on-failure' || rp.mode === 'always' ? rp.mode : 'never');
    setRestartMaxRestarts(Number(rp.max_restarts) >= 0 ? Number(rp.max_restarts) : 3);
    setRestartInitialDelay(Number(rp.initial_delay_ms) > 0 ? Number(rp.initial_delay_ms) : 1000);
    setRestartMaxDelay(Number(rp.max_delay_ms) > 0 ? Number(rp.max_delay_ms) : 30000);
    setRestartBackoff(Number(rp.backoff_multiplier) > 0 ? Number(rp.backoff_multiplier) : 2);

    if (spec.dag?.nodes) {
      setDagFormat(true);
      const nextNodes: Node<DAGNodeData>[] = (spec.dag.nodes || []).map((n: any, i: number) => ({
        id: n.id || `${n.kind || 'node'}-${i + 1}`,
        type: 'pipelineNode',
        position: { x: Number(n.x) || 220 + i * 40, y: Number(n.y) || 80 + i * 100 },
        data: {
          kind: n.kind || 'transform',
          plugin: n.plugin || n.kind || 'identity',
          connection: n.connection || n.connection_ref || '',
          config: n.config || {},
          label: n.id || `${n.kind || 'node'}-${i + 1}`,
        },
      }));
      const nextEdges: Edge[] = (spec.dag.edges || []).map((e: any, i: number) => ({
        id: e.id || `e-${i}`,
        source: e.from || e.source,
        target: e.to || e.target,
        animated: true,
        markerEnd: { type: MarkerType.ArrowClosed },
      })).filter((e: Edge) => e.source && e.target);
      setNodes(nextNodes);
      setEdges(nextEdges);
      setSelectedNodeId(nextNodes[0]?.id || null);
      setValidateResult(null);
      setValidateError(null);
      setOperationError(null);
      return;
    }

    setDagFormat(false);
    const nextNodes: Node<DAGNodeData>[] = [];
    const nextEdges: Edge[] = [];
    if (spec.source?.type) {
      nextNodes.push({ id: 'source-1', type: 'pipelineNode', position: { x: 250, y: 50 }, data: { kind: 'source', plugin: spec.source.type, connection: spec.source.connection || spec.source.connection_ref || '', config: spec.source.config || {}, label: 'source-1' } });
    }
    const tfms = spec.transforms || [];
    tfms.forEach((tf: any, i: number) => {
      nextNodes.push({ id: `transform-${i + 1}`, type: 'pipelineNode', position: { x: 250, y: 150 + i * 100 }, data: { kind: 'transform', plugin: tf.type, connection: tf.connection || tf.connection_ref || '', config: tf.config || {}, label: `transform-${i + 1}` } });
    });
    if (spec.sink?.type) {
      const lastY = 150 + tfms.length * 100;
      nextNodes.push({ id: 'sink-1', type: 'pipelineNode', position: { x: 250, y: lastY }, data: { kind: 'sink', plugin: spec.sink.type, connection: spec.sink.connection || spec.sink.connection_ref || '', config: spec.sink.config || {}, label: 'sink-1' } });
    }
    for (let i = 0; i < nextNodes.length - 1; i++) {
      nextEdges.push({ id: `e-${i}`, source: nextNodes[i].id, target: nextNodes[i + 1].id, animated: true, markerEnd: { type: MarkerType.ArrowClosed } });
    }
    setNodes(nextNodes);
    setEdges(nextEdges);
    setSelectedNodeId(nextNodes[0]?.id || null);
    setValidateResult(null);
    setValidateError(null);
    setOperationError(null);
  }, [setEdges, setNodes]);

  // Load pipeline only when the target pipeline id changes.
  // Intentionally omit loadSpecIntoCanvas from deps so local batch_size edits
  // never re-fetch and overwrite the form.
  useEffect(() => {
    if (editTarget) return; // explicit edit target wins over wizard seed
    try {
      const raw = window.sessionStorage.getItem('etl_dag_seed_v1');
      if (!raw) return;
      const seed = JSON.parse(raw);
      if (seed?.spec && typeof seed.spec === 'object') {
        loadSpecIntoCanvas(seed.spec);
        if (seed.from === 'wizard') setDagFormat(false); // linear draft stays linear until advanced nodes added
      }
      window.sessionStorage.removeItem('etl_dag_seed_v1');
    } catch {
      /* bad seed — start empty */
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  // ── Unsaved-draft persistence ───────────────────────────────────────────
  // The canvas used to lose everything on refresh while the wizard kept a
  // local draft; both creation paths now behave the same way. The key is
  // per-pipeline so editing pipeline A never overwrites B's draft.
  const draftKey = `etl_dag_draft_v1:${editTarget || '__new__'}`;

  // Restore once, before the operator starts editing.
  const restoredDraftRef = useRef(false);
  useEffect(() => {
    if (restoredDraftRef.current) return;
    restoredDraftRef.current = true;
    try {
      const raw = window.localStorage.getItem(draftKey);
      if (!raw) return;
      const draft = JSON.parse(raw);
      // Only restore when the canvas is still empty: an explicitly opened
      // pipeline (editTarget) already loaded its spec and must win.
      if (nodes.length > 0) return;
      if (!Array.isArray(draft?.nodes) || draft.nodes.length === 0) return;
      setNodes(draft.nodes);
      setEdges(Array.isArray(draft.edges) ? draft.edges : []);
      if (typeof draft.pipelineName === 'string' && draft.pipelineName) setPipelineName(draft.pipelineName);
      if (Number.isFinite(draft.maxUnavailableShardRatio) && draft.maxUnavailableShardRatio >= 0 && draft.maxUnavailableShardRatio < 1) setMaxUnavailableShardRatio(draft.maxUnavailableShardRatio);
      if (Number.isInteger(draft.parallelism) && draft.parallelism >= 1) setParallelism(draft.parallelism);
      if (Number.isInteger(draft.maxActiveShards) && draft.maxActiveShards >= 1) setMaxActiveShards(Math.min(draft.maxActiveShards, Math.max(1, draft.parallelism || 1)));
      if (['round_robin', 'pk_mod', 'hash_modulo', 'partition', 'id_range', 'table'].includes(draft.shardStrategy)) setShardStrategy(draft.shardStrategy);
      if (typeof draft.shardKey === 'string') setShardKey(draft.shardKey);
      if (Number.isInteger(draft.transformWorkers) && draft.transformWorkers >= 1) setTransformWorkers(draft.transformWorkers);
      if (Number.isInteger(draft.sinkConcurrency) && draft.sinkConcurrency >= 0) setSinkConcurrency(draft.sinkConcurrency);
      setCanvasDirty(true);
      setTopologyNotice(t('dag.draftRestored'));
    } catch {
      /* corrupt draft — start empty */
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [draftKey]);

  // Persist on every graph mutation (cheap: the graph is small).
  useEffect(() => {
    if (nodes.length === 0 && edges.length === 0) return;
    try {
      window.localStorage.setItem(draftKey, JSON.stringify({ nodes, edges, pipelineName, maxUnavailableShardRatio, parallelism, maxActiveShards, shardStrategy, shardKey, transformWorkers, sinkConcurrency }));
    } catch {
      /* quota or private mode — persistence is best effort */
    }
  }, [nodes, edges, pipelineName, maxUnavailableShardRatio, parallelism, maxActiveShards, shardStrategy, shardKey, transformWorkers, sinkConcurrency, draftKey]);

  // Warn before losing unsaved work on a real navigation/refresh.
  useEffect(() => {
    if (!canvasDirty) return;
    const handler = (e: BeforeUnloadEvent) => {
      e.preventDefault();
      e.returnValue = t('dag.unsavedWarning');
      return t('dag.unsavedWarning');
    };
    window.addEventListener('beforeunload', handler);
    return () => window.removeEventListener('beforeunload', handler);
  }, [canvasDirty, t]);

  useEffect(() => {
    if (!editTarget) return;
    let cancelled = false;
    apiGet<{ spec: any }>(`/api/v2/pipelines/${encodeURIComponent(editTarget)}/spec`).then((res) => {
      if (!cancelled && res.spec) loadSpecIntoCanvas(res.spec);
    }).catch(() => {});
    return () => { cancelled = true; };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [editTarget]);

  const onConnect = useCallback((params: Connection) => {
    if (!params.source || !params.target) return;
    // Reject connections that would close a loop: the runtime walks the graph
    // forward only, so a cycle can never make progress and would be caught
    // much later at validation with no indication of which edge caused it.
    const topoNodes = nodes.map((n) => ({ id: n.id, kind: n.data.kind }));
    const topoEdges = edges.map((e) => ({ source: e.source, target: e.target }));
    if (wouldCreateCycle(topoNodes, topoEdges, params.source, params.target)) {
      setTopologyNotice(
        params.source === params.target
          ? t('dag.rejectSelfLoop')
          : t('dag.rejectCycle'),
      );
      return;
    }
    setTopologyNotice('');
    setEdges((eds) => {
      if (eds.some((e) => e.source === params.source && e.target === params.target)) return eds;
      return addEdge({
        ...params,
        animated: true,
        markerEnd: { type: MarkerType.ArrowClosed, width: 18, height: 18 },
        style: { stroke: '#94a3b8', strokeWidth: 2 },
      }, eds);
    });
  }, [setEdges, nodes, edges, t]);

  const addNode = (kind: string, defaultPlugin: string) => {
    if (ADVANCED_NODE_KINDS.includes(kind)) setDagFormat(true);
    // Compute id against the live node list so concurrent adds and loaded
    // specs never reuse an existing transform/source/sink id.
    setNodes((nds) => {
      const id = nextNodeId(kind, nds.map((n) => n.id));
      const offset = nds.length * 30;
      // Lane Y positions by category for visual grouping
      const laneY: Record<string, number> = {
        source: 50, sink: 500,
        transform: 200, fanout: 200, router: 200, tap: 200,
        rate_limiter: 350, enricher: 350, lookup: 350,
      };
      // Stack multiple nodes of the same kind so they don't sit on top of each
      // other.
      const sameKindCount = nds.filter((n) => n.data.kind === kind).length;
      // Place the node where the operator is actually looking. The old
      // hardcoded lane coordinates put a new Sink ~500px down the graph, which
      // on a short viewport landed outside the visible canvas and read as
      // "the click did nothing".
      const viewport = flowRef.current?.screenToFlowPosition({
        x: window.innerWidth / 2,
        y: window.innerHeight / 2,
      });
      // Fan every new node out from the viewport centre on a small spiral so
      // two different kinds added in a row never land on top of each other.
      const step = nds.length;
      const pos = viewport
        ? {
            x: viewport.x - 80 + (step % 3) * 220 + sameKindCount * 24,
            y: viewport.y - 40 + Math.floor(step / 3) * 130 + sameKindCount * 24,
          }
        : { x: 200 + offset, y: (laneY[kind] || 250) + sameKindCount * 90 };
      const newNode: Node<DAGNodeData> = {
        id,
        type: 'pipelineNode',
        position: pos,
        data: { kind, plugin: defaultPlugin, config: {}, label: id },
      };
      // Defer selection so it observes the committed id from this updater.
      queueMicrotask(() => setSelectedNodeId(id));
      setCanvasDirty(true);
      return [...nds, newNode];
    });
  };

  /** Destructive: removing a node also drops every edge touching it. */
  const performDeleteNode = useCallback((nodeId: string) => {
    setNodes((nds) => nds.filter((n) => n.id !== nodeId));
    setEdges((eds) => eds.filter((e) => e.source !== nodeId && e.target !== nodeId));
    setSelectedNodeId((cur) => (cur === nodeId ? null : cur));
    setShowNodeProps(false);
    setCanvasDirty(true);
    setPendingDeleteNodeId(null);
  }, [setNodes, setEdges]);

  // The delete button and the Delete key both route through the confirmation
  // dialog; only performDeleteNode mutates the graph.
  const deleteSelected = useCallback(() => {
    if (!selectedNodeId) return;
    setPendingDeleteNodeId(selectedNodeId);
  }, [selectedNodeId]);

  // Keyboard delete
  useEffect(() => {
    const handler = (e: KeyboardEvent) => {
      if ((e.key === 'Delete' || e.key === 'Backspace') && selectedNodeId) {
        const target = e.target as HTMLElement;
        if (target.tagName !== 'INPUT' && target.tagName !== 'TEXTAREA' && target.tagName !== 'SELECT') {
          deleteSelected();
        }
      }
    };
    window.addEventListener('keydown', handler);
    return () => window.removeEventListener('keydown', handler);
  }, [selectedNodeId, deleteSelected]);

  const updateNodeConfig = (config: Record<string, unknown>) => {
    if (!selectedNodeId) return;
    setNodes((nds) => nds.map((n) => n.id === selectedNodeId ? { ...n, data: { ...n.data, config } } : n));
  };

  const setValueAtPath = (target: Record<string, unknown>, path: string, value: unknown) => {
    const parts = path.split('.').filter(Boolean);
    let cursor: Record<string, unknown> = target;
    parts.forEach((part, index) => {
      if (index === parts.length - 1) {
        cursor[part] = value;
        return;
      }
      const next = cursor[part];
      if (!next || typeof next !== 'object' || Array.isArray(next)) cursor[part] = {};
      cursor = cursor[part] as Record<string, unknown>;
    });
  };

  const configPathForConnectionRecommendation = (rec: ConnectionRecommendation): string | null => {
    if (!selKind || (selKind !== 'source' && selKind !== 'sink')) return null;
    if (rec.value === 'review' || rec.value === '') return null;
    const prefix = `${selKind}.config.`;
    if (rec.field.startsWith(prefix)) return rec.field.slice(prefix.length);
    if (selKind === 'source' && !rec.field.includes('.') && !['batch_size', 'checkpoint_interval_sec'].includes(rec.field)) {
      return rec.field;
    }
    return null;
  };

  const applyConnectionRecommendation = (rec: ConnectionRecommendation) => {
    if (!selectedNode) return;
    const configPath = configPathForConnectionRecommendation(rec);
    if (!configPath) return;
    const next = { ...(selectedNode.data.config || {}) };
    setValueAtPath(next, configPath, rec.value);
    updateNodeConfig(next);
  };

  const updateNodePlugin = (plugin: string) => {
    if (!selectedNodeId) return;
    setNodes((nds) => nds.map((n) => n.id === selectedNodeId ? { ...n, data: { ...n.data, plugin, connection: '', config: {} } } : n));
  };

  const updateNodeLabel = (label: string) => {
    if (!selectedNodeId) return;
    setNodes((nds) => nds.map((n) => n.id === selectedNodeId ? { ...n, data: { ...n.data, label } } : n));
  };

  const updateNodeConnection = (connectionName: string) => {
    if (!selectedNodeId) return;
    const conn = connections.find((c) => c.name === connectionName);
    setNodes((nds) => nds.map((n) => {
      if (n.id !== selectedNodeId) return n;
      return {
        ...n,
        data: {
          ...n.data,
          connection: connectionName || '',
          plugin: conn?.type || n.data.plugin,
          config: connectionName ? {} : n.data.config,
        },
      };
    }));
  };

  // ── Export & Create ───────────────────────────────────────────────

  const buildSpec = (): any => {
    const sourceNode = nodes.find((n) => n.data.kind === 'source');
    const sinkNode = nodes.find((n) => n.data.kind === 'sink');
    const transforms = nodes.filter((n) => n.data.kind === 'transform');
    // UI-G.3: same restart_policy contract in DAG and linear formats; omit
    // the key entirely when not configured (equivalent to server `never`).
    const restartPolicySpec = restartMode === 'never' ? undefined : {
      mode: restartMode,
      max_restarts: restartMaxRestarts,
      initial_delay_ms: restartInitialDelay,
      max_delay_ms: restartMaxDelay,
      backoff_multiplier: restartBackoff,
    };
    const tagList = tags.split(',').map((s) => s.trim()).filter(Boolean);
    const matchLabels: Record<string, string> = {};
    workerLabels.split(',').forEach((pair) => {
      const [k, v] = pair.trim().split('=');
      if (k && v) matchLabels[k.trim()] = v.trim();
    });

    // Detect non-linear nodes that require DAG format
    const hasComplexTopology = nodes.some((n) => ADVANCED_NODE_KINDS.includes(n.data.kind));
    const hasMultipleSources = nodes.filter((n) => n.data.kind === 'source').length > 1;
    const hasMultipleSinks = nodes.filter((n) => n.data.kind === 'sink').length > 1;

    if (dagFormat || hasComplexTopology || hasMultipleSources || hasMultipleSinks) {
      // ── DAG format ───────────────────────────────────
      return {
        name: pipelineName,
        dag: {
          nodes: nodes.map((n) => ({
            id: n.id,
            kind: n.data.kind,
            plugin: n.data.plugin || n.data.kind,
            connection: n.data.connection || undefined,
            config: n.data.config || {},
            x: n.position.x,
            y: n.position.y,
          })),
          edges: edges.map((e) => ({ id: e.id, from: e.source, to: e.target })),
        },
        schedule: schedule.type !== 'streaming' ? schedule : undefined,
        tags: tagList.length > 0 ? tagList : undefined,
        worker_selector: Object.keys(matchLabels).length > 0 ? { match_labels: matchLabels } : undefined,
        execution: {
          batch_size: batchSize,
          flush_interval_ms: flushIntervalMs,
          checkpoint_interval_sec: checkpointIntervalSec,
          backpressure_buffer: backpressureBuffer,
        },
        retry: { max_attempts: 3, initial_interval_ms: 1000, max_interval_ms: 30000 },
        hooks: buildHooksSpec(),
        ...(restartPolicySpec ? { restart_policy: restartPolicySpec } : {}),
      };
    }

    // ── Linear format (backward compatible) ────────────
    // Note: do NOT silently fall back to 'file'/'file_sink' when sourceNode/
    // sinkNode are missing — that would let an empty canvas create a phantom
    // pipeline. Leave source/sink undefined so validateAndCreate() rejects it.
    return {
      name: pipelineName,
      source: sourceNode ? { type: sourceNode.data.plugin || 'file', connection: sourceNode.data.connection || undefined, config: sourceNode.data.config || {} } : undefined,
      transforms: transforms.map((n) => ({ type: n.data.plugin, connection: n.data.connection || undefined, config: n.data.config })),
      sink: sinkNode ? { type: sinkNode.data.plugin || 'file_sink', connection: sinkNode.data.connection || undefined, config: sinkNode.data.config || {} } : undefined,
      schedule: schedule.type !== 'streaming' ? schedule : undefined,
      tags: tagList.length > 0 ? tagList : undefined,
      worker_selector: Object.keys(matchLabels).length > 0 ? { match_labels: matchLabels } : undefined,
      parallelism: parallelism > 1 || maxUnavailableShardRatio !== 0 ? {
        max_unavailable_shard_ratio: maxUnavailableShardRatio || undefined,
        sharding: {
          strategy: shardStrategy,
          key: shardKey || undefined,
          logical_shards: parallelism,
        },
        execution: {
          max_active_shards: Math.min(maxActiveShards, parallelism),
          transform_workers: transformWorkers > 1 ? transformWorkers : undefined,
          sink_concurrency: sinkConcurrency > 0 ? sinkConcurrency : undefined,
        },
      } : undefined,
      batch_size: batchSize,
      flush_interval_ms: flushIntervalMs,
      checkpoint_interval_sec: checkpointIntervalSec,
      backpressure_buffer: backpressureBuffer,
      hooks: buildHooksSpec(),
      ...(restartPolicySpec ? { restart_policy: restartPolicySpec } : {}),
    };
  };

  const exportYaml = () => {
    const spec = { ...buildSpec(), name: pipelineName.trim() || pipelineName };
    const yamlStr = YAML.stringify(spec);
    setYamlOutput(yamlStr);
    return spec;
  };

  const syncYamlToCanvas = () => {
    try {
      const parsed = YAML.parse(yamlOutput);
      loadSpecIntoCanvas(parsed);
      setValidateError(null);
    } catch (e) {
      setValidateError(toApiErrorDetails(e, 0, 'YAML parse error'));
    }
  };

  const validateCurrentSpec = async (spec = { ...buildSpec(), name: pipelineName.trim() || pipelineName }) => {
    setValidateError(null);
    setOperationError(null);
    setValidateResult(null);
    try {
      const res = await apiPost<ValidateResult>('/api/v2/specs/validate', { spec });
      setValidateResult(res as ValidateResult);
      if ((res as ValidateResult).valid === false) {
        throw Object.assign(new Error('Validation failed'), { payload: res });
      }
      setOperationError(null);
      return res as ValidateResult;
    } catch (e) {
      const payload = apiErrorPayload(e);
      if (payload) {
        const candidate = payload as ValidateResult;
        if (candidate.valid === false || candidate.errors || candidate.field_issues || candidate.preflight) {
          setValidateResult(candidate);
        }
      }
      setValidateError(toApiErrorDetails(e, 0, 'Validation failed'));
      throw e;
    }
  };

  // Build hooks spec from state, filtering disabled hooks
  const buildHooksSpec = (): any | undefined => {
    const result: any = {};
    const hookKeys: [string, string][] = [
      ['on_init', 'OnInit'],
      ['on_pre_batch', 'OnPreBatch'],
      ['on_post_batch', 'OnPostBatch'],
      ['on_error', 'OnError'],
      ['on_checkpoint', 'OnCheckpoint'],
      ['on_shutdown', 'OnShutdown'],
    ];
    for (const [yamlKey, stateKey] of hookKeys) {
      const h = hooks[stateKey];
      if (h && h.enabled && (h.code || h.name)) {
        result[yamlKey] = { type: h.type, code: h.code, name: h.name };
      }
    }
    return Object.keys(result).length > 0 ? result : undefined;
  };

  // Update a single hook's state
  const updateHook = (key: string, patch: Partial<{ type: string; code: string; name: string; enabled: boolean }>) => {
    setHooks((prev) => {
      const prevHook = prev[key];
      return {
        ...prev,
        [key]: {
          type: patch.type ?? prevHook?.type ?? 'lua',
          code: patch.code ?? prevHook?.code ?? '',
          name: patch.name ?? prevHook?.name ?? '',
          enabled: patch.enabled ?? prevHook?.enabled ?? true,
        },
      };
    });
  };

  const aiGenerate = async () => {
    if (!aiPrompt.trim()) return;
    setAiLoading(true);
    setAiError('');
    setAiResult(null);
    try {
      const res = await apiPost('/api/v2/ai/generate', { prompt: aiPrompt }) as AIGenerationResp;
      const yamlStr = res.yaml || '';
      setYamlOutput(yamlStr);
      setAiResult(res);
    } catch (e) {
      setAiError(e instanceof Error ? e.message : String(e));
    } finally {
      setAiLoading(false);
    }
  };

  const applyAiGeneratedSpec = () => {
    if (!aiResult?.yaml) return;
    try {
      const parsed = YAML.parse(aiResult.yaml);
      loadSpecIntoCanvas(parsed);
      setYamlOutput(aiResult.yaml);
      setValidateResult(aiResult.validation || null);
      setValidateError(null);
      setDrawerTab(null);
    } catch (e) {
      setAiError(`YAML parse error: ${e instanceof Error ? e.message : String(e)}`);
    }
  };

  const validateAndCreate = () => {
    setOperationError(null);
    // Guard: pipeline name must be non-empty (otherwise the backend creates
    // a pipeline with name="" which corrupts subsequent pipeline listing and
    // renders the Pipelines page blank).
    const trimmedName = pipelineName.trim();
    if (!trimmedName) {
      const failure = {
        error: t('dag.errNameRequired'),
        valid: false,
        issues: [{ code: 'required', scope: 'pipeline', field: 'name', message: t('dag.errNameRequired'), remediation: 'Enter a pipeline name.' }],
      };
      const details = toApiErrorDetails(failure);
      setOperationError(details);
      onAction(t('dag.validate'), () => Promise.reject(Object.assign(new Error(details.summary), { payload: failure })));
      return;
    }
    setPipelineName(trimmedName);

    const spec = buildSpec();

    // Topology gate: the server preflight only inspects per-node config, so a
    // canvas whose sink is not connected from any source used to pass. Run the
    // graph checks first and anchor the failures to their nodes.
    const topo = validateTopology(
      nodes.map((n) => ({ id: n.id, kind: n.data.kind })),
      edges.map((e) => ({ source: e.source, target: e.target })),
    );
    if (!topo.ok) {
      setTopologyIssues(topo.issues);
      setInvalidNodeIds(issueNodeIds(topo));
      const failure = {
        error: t('dag.errTopologyInvalid'),
        valid: false,
        issues: topo.issues.map((i) => ({
          code: i.code,
          scope: 'dag',
          field: i.nodeIds[0] ? `dag.nodes.${i.nodeIds[0]}` : 'dag',
          message: i.message,
          remediation: t('dag.topologyRemediation'),
        })),
      };
      const details = toApiErrorDetails(failure);
      setOperationError(details);
      onAction(t('dag.validate'), () => Promise.reject(Object.assign(new Error(details.summary), { payload: failure })));
      return;
    }
    setTopologyIssues([]);
    setInvalidNodeIds(new Set());

    const hasSource = spec.source?.type || spec.dag?.nodes?.some((n: any) => n.kind === 'source');
    const hasSink = spec.sink?.type || spec.dag?.nodes?.some((n: any) => n.kind === 'sink');
    if (!hasSource || !hasSink) {
      const failure = {
        error: t('dag.errEmptyDag'),
        valid: false,
        issues: [{ code: 'invalid_dag', scope: 'dag', field: 'dag.nodes', message: t('dag.errEmptyDag'), remediation: 'Add at least one source node and one sink node.' }],
      };
      const details = toApiErrorDetails(failure);
      setOperationError(details);
      onAction(t('dag.validate'), () => Promise.reject(Object.assign(new Error(details.summary), { payload: failure })));
      return;
    }
    // Once the server has the pipeline the local draft is no longer "unsaved".
    const clearDraft = () => {
      setCanvasDirty(false);
      try {
        window.localStorage.removeItem(draftKey);
      } catch {
        /* best effort */
      }
    };
    if (editTarget) {
      // Update follows the same validation contract as create; a failed
      // validation never reaches persistence or replaces the active runner.
      runEditorAction(`${t('dag.updatePipeline')}: ${pipelineName}`, async () => {
        await validateCurrentSpec(spec);
        const res = await apiPost('/api/v2/pipelines', { id: editTarget, spec, reset_checkpoint: false }, 'PUT');
        clearDraft();
        return res;
      });
    } else {
      // Create mode: POST
      runEditorAction(`${t('dag.createPipeline')}: ${pipelineName}`, () =>
        validateCurrentSpec(spec).then(() =>
          apiPost('/api/v2/pipelines', { spec }, 'POST').then((res) => {
            clearDraft();
            return res;
          })
        )
      );
    }
  };

  const resetCheckpointAndUpdate = () => {
    if (!editTarget) return;
    setOperationError(null);
    const spec = buildSpec();
    runEditorAction(`${t('dag.updatePipeline')}: ${pipelineName}`, async () => {
      await validateCurrentSpec(spec);
      return apiPost('/api/v2/pipelines', { id: editTarget, spec, reset_checkpoint: true }, 'PUT');
    });
  };

  // ── Schema for selected node ──────────────────────────────────────

  const selectedNode = nodes.find((n) => n.id === selectedNodeId);
  // Decorate nodes with topology validity so the custom node can outline the
  // offending ones without threading a second prop through React Flow.
  const displayNodes = useMemo(() => {
    if (invalidNodeIds.size === 0) return nodes;
    const reasonByNode = new Map<string, string>();
    for (const issue of topologyIssues) {
      for (const id of issue.nodeIds) {
        if (!reasonByNode.has(id)) reasonByNode.set(id, issue.message);
      }
    }
    return nodes.map((n) =>
      invalidNodeIds.has(n.id)
        ? { ...n, data: { ...n.data, invalid: true, invalidReason: reasonByNode.get(n.id) } }
        : { ...n, data: { ...n.data, invalid: false, invalidReason: undefined } },
    );
  }, [nodes, invalidNodeIds, topologyIssues]);
  const selectedNodeIssues = useMemo(() => {
    return [...apiErrorIssues(validateError), ...apiErrorIssues(operationError)].filter((issue) => {
      if (!selectedNode) return false;
      return issue.node_id === selectedNode.id || issue.node === selectedNode.id ||
        issue.field?.startsWith(`dag.nodes.${selectedNode.id}.`) ||
        issue.field?.startsWith(`dag.nodes[${selectedNode.id}].`);
    });
  }, [validateError, operationError, selectedNode]);
  const selectedNodeFieldIssues = useMemo(() => {
    const result: Record<string, ConfigFieldIssue[]> = {};
    if (!selectedNode) return result;
    const dotPrefix = `dag.nodes.${selectedNode.id}.config.`;
    const bracketPrefix = `dag.nodes[${selectedNode.id}].config.`;
    selectedNodeIssues.forEach((issue) => {
      const field = issue.field || '';
      const name = field.startsWith(dotPrefix)
        ? field.slice(dotPrefix.length)
        : field.startsWith(bracketPrefix)
          ? field.slice(bracketPrefix.length)
          : '';
      if (!name) return;
      (result[name] ||= []).push({
        level: issue.level,
        check: issue.check || issue.code,
        message: issue.message,
        remediation: issue.remediation,
      });
    });
    return result;
  }, [selectedNode, selectedNodeIssues]);
  const selectedPluginIssues = selectedNode
    ? selectedNodeIssues.filter((issue) => {
        const field = issue.field || '';
        return field === `dag.nodes.${selectedNode.id}.plugin` || field === `dag.nodes[${selectedNode.id}].plugin`;
      })
    : [];
  const selKind = selectedNode?.data.kind;
  const selPlugin = selectedNode?.data.plugin;
  const pluginList: string[] = selKind === 'source' ? (plugins?.data?.sources || [])
    : selKind === 'sink' ? (plugins?.data?.sinks || [])
    : ADVANCED_NODE_KINDS.includes(selKind || '') ? [selKind || '']
    : (plugins?.data?.transforms || []).filter((name: string) => !ADVANCED_TRANSFORM_PLUGINS.has(name));
  const schemaFields: PluginSchemaField[] = useMemo(() => {
    if (!schema?.data || !selKind || !selPlugin) return [];
    const kindKey = selKind === 'source' ? 'sources' : selKind === 'sink' ? 'sinks' : 'transforms';
    const all = (schema.data[kindKey]?.[selPlugin] || []) as PluginSchemaField[];
    if (selKind === 'transform' || !selectedNode?.data.connection) return all;
    return filterFieldsByScope(all, 'behavior');
  }, [schema, selKind, selPlugin, selectedNode?.data.connection]);

  const nodeConnectionKind = selKind === 'source' ? 'source' : selKind === 'sink' ? 'sink' : 'transform';
  const nodeSupportsConnection = ['source', 'sink', 'transform', 'enricher', 'lookup'].includes(selKind || '');
  const matchingConnections = connections
    .filter((c) => c.kind === nodeConnectionKind)
    .sort((a, b) => Number(b.type === selPlugin) - Number(a.type === selPlugin) || a.name.localeCompare(b.name));
  const selectedConnection = connections.find((conn) => conn.name === selectedNode?.data.connection);
  const selectedConnectionName = selectedNode?.data.connection || '';
  const sourcePlugins = useMemo(() => nodes.filter((n) => n.data.kind === 'source').map((n) => n.data.plugin), [nodes]);
  const schedulePolicy = useMemo(() => schedulePolicyForSources(sourcePlugins, descriptors), [sourcePlugins, descriptors]);

  useEffect(() => {
    if (!selectedConnectionName) {
      setSelectedConnectionContext(null);
      return;
    }
    let cancelled = false;
    apiGet<ConnectionContext>(`/api/v2/connections/${encodeURIComponent(selectedConnectionName)}/context`)
      .then((res) => { if (!cancelled) setSelectedConnectionContext(res); })
      .catch((e) => { if (!cancelled) setSelectedConnectionContext({ introspection: { ok: false, error: e instanceof Error ? e.message : String(e) } }); });
    return () => { cancelled = true; };
  }, [selectedConnectionName]);

  useEffect(() => {
    if (schedulePolicy.supported.length === 0) return;
    if (schedulePolicy.supported.includes(schedule.type)) return;
    setSchedule({ type: schedulePolicy.defaultType });
  }, [schedule.type, schedulePolicy.defaultType, schedulePolicy.supported]);

  // Toggle drawer: clicking same tab again closes it
  const toggleDrawer = (tab: string) => setDrawerTab((prev) => (prev === tab ? null : tab));

  return (
    <div className="flex h-[calc(100vh-120px)] flex-col gap-2">
      <ConfirmDialog
        open={pendingDeleteNodeId !== null}
        onOpenChange={(open) => {
          if (!open) setPendingDeleteNodeId(null);
        }}
        title={t('dag.confirmDeleteTitle').replace('{id}', pendingDeleteNodeId || '')}
        description={t('dag.confirmDeleteBody')}
        confirmLabel={t('common.delete')}
        cancelLabel={t('ui.cancel')}
        destructive
        onConfirm={() => {
          if (pendingDeleteNodeId) performDeleteNode(pendingDeleteNodeId);
        }}
      />

      {/* ── Compact Toolbar ─────────────────────────────────────────── */}
      <div className="flex flex-wrap items-center gap-2 rounded-xl border border-border bg-card p-3 shadow-sm">
        <div className="flex items-center gap-2">
          <input data-field-path="name" id="dag-pipeline-name" aria-label={t('design.name')} className={cn(fieldClass, "w-48")} value={pipelineName} onChange={(e) => setPipelineName(e.target.value)} placeholder={t('design.name')} />
          {editTarget && <ToneBadge tone="amber" className="text-xs">{t('dag.editing').replace('{name}', editTarget)}</ToneBadge>}
        </div>
        <div className="h-5 w-px bg-border" />
        {/* Node palette — icon-only compact. On narrow screens the palette row
            scrolls horizontally inside its own container instead of widening
            the document (UI-D.3 containment contract). */}
        <div
          className="flex max-w-full min-w-0 items-center gap-0.5 overflow-x-auto"
          role="group"
          aria-label={t('dag.groupNodes')}
          data-testid="dag-toolbar-nodes"
        >
          {NODE_PALETTE(t).map((cat) => cat.nodes.map((nd) => {
            const st = KIND_STYLES[nd.kind] || KIND_STYLES.transform;
            const disabled = nd.kind === 'lookup' && !redisStateConfigured;
            return (
              <Button
                key={nd.kind}
                className={cn('flex shrink-0 items-center gap-1 px-2', disabled && 'cursor-not-allowed opacity-50')}
                variant="secondary"
                size="sm"
                title={disabled ? `${cat.catLabel}: ${nd.label} requires Redis state/cache` : `${cat.catLabel}: ${nd.label}`}
                onClick={() => { if (!disabled) addNode(nd.kind, nd.defaultPlugin); }}
                disabled={disabled}
              >
                <span style={{ color: st.color }}>{st.icon}</span>
                <span className="text-xs">{nd.label}</span>
              </Button>
            );
          }))}
        </div>
        {selectedNodeId ? <Button variant="destructive" size="sm" className="shrink-0 px-2" onClick={deleteSelected} title={t('dag.deleteNode')} aria-label={t('dag.deleteNode')}>{t('common.delete')}</Button> : null}
        {/* Drawer tabs */}
        <div
          className="flex max-w-full min-w-0 items-center gap-0.5 overflow-x-auto"
          role="group"
          aria-label={t('dag.groupActions')}
          data-testid="dag-toolbar-actions"
        >
          <Button size="sm" className="shrink-0 px-2" variant={drawerTab === 'schedule' ? 'default' : 'secondary'} onClick={() => toggleDrawer('schedule')} title={t('dag.toolbarSchedule')}><span className="hidden sm:inline">{t('dag.toolbarSchedule')}</span></Button>
          <Button size="sm" className="shrink-0 px-2" variant={drawerTab === 'hooks' ? 'default' : 'secondary'} onClick={() => toggleDrawer('hooks')} title={t('dag.toolbarHooks')}><span className="hidden sm:inline">{t('dag.toolbarHooks')}</span></Button>
          <Button size="sm" className="shrink-0 px-2" variant={drawerTab === 'advanced' ? 'default' : 'secondary'} onClick={() => toggleDrawer('advanced')} title={t('dag.toolbarAdvanced')}><span className="hidden sm:inline">{t('dag.toolbarAdvanced')}</span></Button>
          <Button size="sm" className="shrink-0 px-2" variant={drawerTab === 'ai' ? 'default' : 'secondary'} onClick={() => toggleDrawer('ai')} title={t('dag.toolbarAI')}><span className="hidden sm:inline">{t('dag.toolbarAI')}</span></Button>
          <Button variant="secondary" size="sm" className="shrink-0 px-2" onClick={() => { exportYaml(); setDrawerTab('yaml'); }} title={t('dag.exportYaml')}><span className="hidden sm:inline">{t('dag.toolbarYaml')}</span></Button>
          <Button variant="secondary" size="sm" className="px-2" onClick={() => validateCurrentSpec().catch(() => {})} title={t('dag.toolbarValidate')} data-testid="dag-validate-preflight"><span className="hidden sm:inline">{t('dag.toolbarValidate')}</span></Button>
          <Button variant="secondary" size="sm" className="px-2" onClick={testNodeConnection} title={t('dag.toolbarTest')} disabled={!selectedNode}><span className="hidden sm:inline">{t('dag.toolbarTest')}</span></Button>
        </div>
        {testResult && (
          <span className={`text-xs ${testResult.startsWith('✅') ? 'text-emerald-600' : testResult.startsWith('⏳') ? 'text-amber-600' : 'text-rose-600'}`}>{testResult}</span>
        )}
        <div className="ml-auto flex gap-2">
          {editTarget ? (
            <>
              <Button size="sm" onClick={validateAndCreate}>{t('dag.updatePipeline')}</Button>
              <Button size="sm" className="border border-amber-300 bg-amber-50 text-amber-700 hover:bg-amber-100 dark:border-amber-800 dark:bg-amber-950/40 dark:text-amber-300" onClick={resetCheckpointAndUpdate}>{t('dag.updateResetCheckpoint')}</Button>
            </>
          ) : (
            <Button size="sm" onClick={validateAndCreate}>{t('dag.createPipeline')}</Button>
          )}
        </div>
      </div>

      {topologyNotice && (
        <div
          data-testid="dag-topology-notice"
          className="flex items-start justify-between gap-3 rounded-lg border border-amber-200 bg-amber-50 px-3 py-2 text-xs text-amber-800 dark:border-amber-900 dark:bg-amber-950/30 dark:text-amber-200"
        >
          <span>{topologyNotice}</span>
          <button type="button" className="shrink-0 font-medium" onClick={() => setTopologyNotice('')}>
            ✕
          </button>
        </div>
      )}

      {validateError && !operationError && (
        <ErrorDetails
          error={validateError}
          title={t("dag.validationFailed")}
          testId="dag-validation-error"
          onDismiss={() => setValidateError(null)}
          onNavigate={navigateToIssue}
          navigateLabel={t("dag.openNode")}
        />
      )}

      {!validateError && !operationError && validateResult && (
        <div data-testid="dag-validate-result" className={`rounded-lg border px-3 py-2 text-xs ${validateResult.valid === false ? 'border-rose-200 bg-rose-50 text-rose-800' : validateResult.warnings?.length ? 'border-amber-200 bg-amber-50 text-amber-900' : 'border-emerald-200 bg-emerald-50 text-emerald-800'}`}>
          <div className="flex items-start justify-between gap-3">
            <div className="font-semibold">{validateResult.valid === false ? t('dag.validationFailed') : t('dag.validationPassed')} · {validateResult.preflight?.summary || 'spec checked'}</div>
            <button
              type="button"
              className="shrink-0 rounded px-1.5 py-0.5 text-[11px] font-medium opacity-70 hover:bg-black/5 hover:opacity-100"
              data-testid="dag-validate-dismiss"
              aria-label={t("dag.dismissValidation")}
              onClick={() => {
                setValidateResult(null);
                setValidateError(null);
              }}
            >
              ✕
            </button>
          </div>
          <div className="max-h-[min(46vh,480px)] overflow-y-auto pr-1">
              {(validateResult.warnings || validateResult.errors || []).map((msg, i) => <div key={`message-${i}`} className="mt-1 break-words whitespace-pre-wrap">{msg}</div>)}
              {(validateResult.field_issues || validateResult.preflight?.field_issues || []).map((issue, i) => (
                <div key={`field-${i}`} className="mt-2 rounded border border-white/70 bg-white/70 p-2">
                  <div className="font-semibold">{issue.field} · {issue.check}</div>
                  <div className="break-words whitespace-pre-wrap">{issue.message}</div>
                  {issue.remediation && <div className="mt-1 text-muted-foreground">Fix: {issue.remediation}</div>}
                </div>
              ))}
              {(validateResult.preflight?.issues || []).map((issue, i) => (
                <div key={`issue-${i}`} className="mt-2 rounded border border-white/70 bg-white/70 p-2">
                  <div className="font-semibold">{issue.level} · {issue.check}</div>
                  <div className="break-words whitespace-pre-wrap">{issue.message}</div>
                  {issue.remediation && <div className="mt-1 text-muted-foreground">Fix: {issue.remediation}</div>}
                </div>
              ))}
              {(validateResult.preflight?.guidance || []).map((item, i) => (
                <div key={`guidance-${i}`} className="mt-2 rounded border border-white/70 bg-white/70 p-2">
                  <div className="font-semibold">{item.level} · {item.category} · {item.code}</div>
                  <div className="break-words whitespace-pre-wrap">{item.message}</div>
                  {item.action && <div className="mt-1 text-muted-foreground">Action: {item.action}</div>}
                </div>
              ))}
              {(validateResult.preflight?.recommendations || []).map((rec, i) => (
                <div key={`recommendation-${rec.path}-${i}`} className="mt-2 rounded border border-white/70 bg-white/70 p-2">
                  <div className="font-semibold">{rec.safety || 'review'} · {rec.path}</div>
                  <div className="break-words whitespace-pre-wrap">{rec.reason}</div>
                </div>
              ))}
              {(validateResult.preflight?.readiness || []).map((connector, i) => (
                <div key={`readiness-${connector.kind}-${connector.type}-${i}`} className="mt-2 rounded border border-white/70 bg-white/70 p-2">
                  <div className="font-semibold">{connector.kind} · {connector.type} · {connector.maturity} · {connector.status}</div>
                  {connector.summary && <div className="break-words whitespace-pre-wrap">{connector.summary}</div>}
                  {(connector.gates || []).filter((gate) => gate.status === 'missing' || gate.status === 'partial').map((gate) => (
                    <div key={gate.code} className="mt-1 break-words text-muted-foreground">
                      {gate.status} · {gate.label}{gate.remediation ? ` · ${gate.remediation}` : ''}
                    </div>
                  ))}
                </div>
              ))}
          </div>
        </div>
      )}

      {operationError && (
        <ApiErrorPanel
          error={operationError}
          title={t("dag.operationFailed")}
          testId="dag-operation-error"
          onDismiss={() => setOperationError(null)}
          onNavigate={navigateToIssue}
          navigateLabel={t("dag.openNode")}
        />
      )}

      {/* ── Main Area: Canvas + Drawer ──────────────────────────────── */}
      <div className="flex min-h-0 flex-1 gap-2">
        {/* DAG Canvas — primary focus, fills available space */}
        <div
          className={cn(
            'relative min-w-0 flex-1 overflow-hidden rounded-xl border border-border bg-slate-50 shadow-sm dark:bg-slate-100',
            showNodeProps && selectedNode && 'sm:mr-80',
          )}
        >
          <ReactFlow
            nodes={displayNodes}
            edges={edges}
            onNodesChange={onNodesChange}
            onEdgesChange={onEdgesChange}
            onConnect={onConnect}
            onNodeClick={(_, node) => { setSelectedNodeId(node.id); setShowNodeProps(true); }}
            onPaneClick={() => { setSelectedNodeId(null); setShowNodeProps(false); }}
            nodeTypes={nodeTypes}
            onInit={(inst) => { flowRef.current = inst; }}
            fitView
            defaultEdgeOptions={{
              animated: true,
              markerEnd: { type: MarkerType.ArrowClosed },
              style: { stroke: '#94a3b8', strokeWidth: 2 },
            }}
          >
            <Background variant={BackgroundVariant.Dots} gap={20} size={1} color={resolvedTheme === "dark" ? "#334155" : "#cbd5e1"} />
            <Controls showInteractive={false} position="bottom-left" />
            {/* MiniMap is noise on an empty canvas and eats a third of a
                phone screen; render it only when there is a graph to navigate
                and there is room for it. */}
            {nodes.length > 0 && (
              <MiniMap
                className="hidden sm:block"
                nodeColor={(n) => KIND_STYLES[(n.data as DAGNodeData)?.kind]?.color || '#94a3b8'}
                nodeStrokeWidth={2}
                maskColor={resolvedTheme === "dark" ? "rgba(0,0,0,0.4)" : "rgba(0,0,0,0.05)"}
                position="bottom-right"
              />
            )}
          </ReactFlow>

          {/* ── Node Properties (docked column, not an overlay) ──────
               A floating card covered the right edge of the graph, so the
               operator could not see the node they were editing in context.
               The panel now takes its own column and the canvas keeps the rest
               of the width. */}
          {showNodeProps && selectedNode && (
            <div
              data-testid="dag-node-props"
              className="absolute right-0 top-0 z-20 h-full w-80 overflow-y-auto rounded-r-xl border-l border-border bg-card shadow-[-8px_0_16px_-12px_rgba(0,0,0,0.25)]"
            >
              <div className="flex items-center justify-between border-b border-border px-3 py-2">
                <div className="flex items-center gap-2">
                  <ToneBadge tone={selKind === 'source' ? 'emerald' : selKind === 'sink' ? 'emerald' : 'slate'}>{selKind}</ToneBadge>
                  <span className="text-sm font-semibold text-foreground/80">{selectedNode.id}</span>
                </div>
                <button className="text-xs text-muted-foreground hover:text-muted-foreground" onClick={() => setShowNodeProps(false)}>✕</button>
              </div>
              <div className="space-y-3 p-3">
                <div>
                  <label className="mb-1 block text-xs font-medium text-muted-foreground">{t('dag.nodeId')}</label>
                  <input className={fieldClass} value={selectedNode.data.label || ''} onChange={(e) => updateNodeLabel(e.target.value)} />
                </div>
                <div data-field-path={`dag.nodes.${selectedNode.id}.plugin`} tabIndex={-1}>
                  <label className="mb-1 block text-xs font-medium text-muted-foreground">{t('dag.plugin')}</label>
                  {ADVANCED_NODE_KINDS.includes(selKind || '') ? (
                    <div className="rounded-lg border border-border bg-muted/40 px-3 py-2 text-sm font-medium text-foreground/80">{selPlugin}</div>
                  ) : (
                    <select className={cn(fieldClass, selectedPluginIssues.length > 0 && 'border-rose-400 ring-1 ring-rose-200')} value={selPlugin} onChange={(e) => updateNodePlugin(e.target.value)}>
                      {pluginList.length > 0 ? pluginList.map((p) => <option key={p} value={p}>{p}</option>) : <option value={selPlugin}>{selPlugin}</option>}
                    </select>
                  )}
                  {selectedPluginIssues.map((issue, index) => (
                    <div key={`${issue.code || issue.check || 'plugin'}-${index}`} className="mt-1 rounded border border-rose-200 bg-rose-50 px-2 py-1 text-[11px] text-rose-700">
                      <div className="break-words whitespace-pre-wrap">{issue.message}</div>
                      {issue.remediation && <div className="mt-0.5 break-words whitespace-pre-wrap opacity-80">Fix: {issue.remediation}</div>}
                    </div>
                  ))}
                </div>
                {nodeSupportsConnection && (
                  <div>
                    <div className="mb-1 flex items-center justify-between">
                      <label className="block text-xs font-medium text-muted-foreground">{t('conn.useSaved')}</label>
                      {selectedNode.data.connection && (
                        <button className="text-xs font-medium text-primary hover:text-primary/80" onClick={() => updateNodeConnection('')}>
                          {t('conn.useInline')}
                        </button>
                      )}
                    </div>
                    {selectedConnection ? (
                      <div className="rounded-lg border border-primary/20 bg-accent p-2.5">
                        <div className="flex items-center justify-between gap-2">
                          <div className="min-w-0">
                            <div className="truncate text-sm font-semibold text-primary">{selectedConnection.name}</div>
                            <div className="text-xs text-primary">{selectedConnection.kind} / {selectedConnection.type}</div>
                          </div>
                          <ToneBadge tone={selectedConnection.last_status === 'ok' ? 'emerald' : selectedConnection.last_status === 'error' ? 'rose' : 'slate'}>
                            {selectedConnection.last_status || 'unknown'}
                          </ToneBadge>
                        </div>
                        {selectedConnection.last_error && <div className="mt-1 text-xs text-rose-600">{selectedConnection.last_error}</div>}
                      </div>
                    ) : (
                      // This is a mode switch, not a dropdown value: style it as
                      // an explicit selected-state row so it does not read as
                      // "a picker showing a missing option".
                      <div className="flex items-center justify-between rounded-lg border border-primary/30 bg-accent/60 px-3 py-2">
                        <span className="text-sm font-medium text-foreground/80">{t('conn.inlineConfig')}</span>
                        <ToneBadge tone="blue">{t('dag.activeMode')}</ToneBadge>
                      </div>
                    )}
                    {matchingConnections.length > 0 ? (
                      <div className="mt-2 max-h-36 space-y-1 overflow-y-auto">
                        {matchingConnections.slice(0, 8).map((conn) => (
                          <button
                            key={conn.name}
                            className={`w-full rounded-lg border px-2.5 py-2 text-left transition ${conn.name === selectedNode.data.connection ? 'border-primary bg-accent' : conn.type === selPlugin ? 'border-border bg-white hover:border-primary/40' : 'border-border bg-muted/40 hover:border-border'}`}
                            onClick={() => updateNodeConnection(conn.name)}
                          >
                            <div className="flex items-center justify-between gap-2">
                              <span className="truncate text-xs font-semibold text-foreground/80">{conn.name}</span>
                              <ToneBadge tone={conn.type === selPlugin ? 'emerald' : 'slate'}>{conn.type}</ToneBadge>
                            </div>
                          </button>
                        ))}
                      </div>
                    ) : (
                      <div className="mt-2 rounded-lg bg-muted/40 px-3 py-2 text-xs text-muted-foreground">{t('conn.noMatchingSaved')}</div>
                    )}
                    {selectedConnectionContext && (
                      <div className={`mt-2 rounded-lg border p-2.5 text-xs ${selectedConnectionContext.introspection?.ok === false ? 'border-rose-200 bg-rose-50 text-rose-700' : 'border-primary/20 bg-accent text-muted-foreground'}`} data-testid="dag-connection-context">
                        <div className="mb-1 flex items-center justify-between">
                          <span className="font-semibold">{t('dag.context')}</span>
                          <ToneBadge tone={selectedConnectionContext.introspection?.ok === false ? 'rose' : 'blue'}>{selectedConnectionContext.introspection?.status || 'ready'}</ToneBadge>
                        </div>
                        {selectedConnectionContext.introspection?.error && <div className="mb-1 text-rose-700">{selectedConnectionContext.introspection.error}</div>}
                        {selectedConnectionContext.recommendations?.length ? (
                          <div className="mb-1 flex flex-wrap gap-1">
                            {selectedConnectionContext.recommendations.slice(0, 3).map((rec) => {
                              const canApply = Boolean(configPathForConnectionRecommendation(rec));
                              return (
                                <span key={rec.field} className="inline-flex items-center gap-1 rounded-full border border-primary/20 bg-card px-1.5 py-0.5 text-[10px] text-muted-foreground">
                                  <span>{rec.field}: {String(rec.value || 'review')}</span>
                                  {canApply && (
                                    <button
                                      type="button"
                                      data-testid="connection-recommendation-apply"
                                      className="font-semibold text-primary hover:text-primary"
                                      onClick={() => applyConnectionRecommendation(rec)}
                                    >
                                      Apply
                                    </button>
                                  )}
                                </span>
                              );
                            })}
                          </div>
                        ) : null}
                        {selectedConnectionContext.introspection?.tables?.length ? (
                          <div className="truncate">Tables: {selectedConnectionContext.introspection.tables.slice(0, 4).map((table) => table.schema ? `${table.schema}.${table.name}` : table.name).join(', ')}</div>
                        ) : null}
                        {selectedConnectionContext.introspection?.topics?.length ? (
                          <div className="truncate">Topics: {selectedConnectionContext.introspection.topics.slice(0, 4).map((topic) => `${topic.name}${topic.partitions?.length ? `(${topic.partitions.length})` : ''}`).join(', ')}</div>
                        ) : null}
                        {selectedConnectionContext.introspection?.targets?.length ? (
                          <div className="truncate">Targets: {selectedConnectionContext.introspection.targets.slice(0, 4).map((target) => `${target.kind}:${target.location}${target.prefix ? `/${target.prefix}` : ''}${target.writable === false ? ' (not writable)' : ''}`).join(', ')}</div>
                        ) : null}
                        {(selectedConnectionContext.introspection?.schema || selectedConnectionContext.introspection?.tables?.find((table) => table.columns?.length)?.columns || []).slice(0, 6).map((col) => (
                          <span key={col.name} className="mr-1 mt-1 inline-block rounded bg-white/80 px-1.5 py-0.5 font-mono text-[10px]">{col.name}{col.data_type ? ` ${col.data_type}` : ''}</span>
                        ))}
                      </div>
                    )}
                  </div>
                )}
                <div data-testid="dag-node-config-form">
                  <label className="mb-1 block text-xs font-semibold uppercase tracking-wide text-muted-foreground">
                    {t('dag.config')}
                    {selectedNode.data.connection ? ` · ${t('field.scopeBehavior')}` : ''}
                  </label>
                  {selectedNode.data.connection && (
                    <div className="mb-2 text-[11px] text-muted-foreground">{t('dag.behaviorOnly')}</div>
                  )}
                  <ConfigForm
                    fields={schemaFields}
                    config={selectedNode.data.config}
                    onChange={updateNodeConfig}
                    t={t}
                    fieldPathPrefix={`dag.nodes.${selectedNode.id}.config`}
                    fieldIssues={selectedNodeFieldIssues}
                  />
                </div>
              </div>
            </div>
          )}

          {/* ── Empty State Hint ─────────────────────────────────── */}
          {nodes.length === 0 && !selectedNodeId && (
            <div className="pointer-events-none absolute inset-0 flex items-center justify-center">
              <div className="pointer-events-auto rounded-xl border border-dashed border-border bg-card/90 px-8 py-6 text-center backdrop-blur-sm">
                <div className="mb-2 flex justify-center text-muted-foreground">
                  <Workflow className="h-7 w-7" strokeWidth={1.5} />
                </div>
                <div className="text-sm font-medium text-muted-foreground">{t('dag.emptyHint')}</div>
                <div className="mt-1 text-xs text-muted-foreground">{t('dag.emptyHint2')}</div>
                {/* Small screens cannot meaningfully drag a graph; say so
                    instead of letting the operator fight the canvas. */}
                <div className="mt-3 border-t border-border pt-2 text-[11px] text-amber-600 sm:hidden">
                  {t('dag.mobileHint')}
                </div>
              </div>
            </div>
          )}
        </div>

        {/* ── Right Drawer ───────────────────────────────────────── */}
        {drawerTab && (
          <div className="w-80 flex-shrink-0 overflow-hidden rounded-xl border border-border bg-card shadow-sm">
            <div className="flex items-center justify-between border-b border-border px-4 py-2">
              <h3 className="text-sm font-semibold">
                {drawerTab === 'schedule' && `${t('nav.schedules')}`}
                {drawerTab === 'hooks' && `${t('drawer.hooks')}`}
                {drawerTab === 'advanced' && `${t('drawer.advanced')}`}
                {drawerTab === 'ai' && `${t('drawer.ai')}`}
                {drawerTab === 'yaml' && `${t('design.yamlSpec')}`}
              </h3>
              <button className="text-xs text-muted-foreground hover:text-muted-foreground" onClick={() => setDrawerTab(null)}>✕</button>
            </div>
            <div className="max-h-[calc(100%-44px)] overflow-y-auto p-4">
              {/* Schedule */}
              {drawerTab === 'schedule' && <ScheduleForm schedule={schedule} onChange={setSchedule} t={t} supportedTypes={schedulePolicy.supported} />}

              {/* Hooks */}
              {drawerTab === 'hooks' && (
                <>
                  <p className="mb-3 text-xs text-muted-foreground">
                    {t('dag.hooksDesc')}
                  </p>
                  <div className="space-y-2">
                    {([
                      { key: 'OnInit', label: t('hook.onInit'), desc: t('dag.hookOnInit') },
                      { key: 'OnPreBatch', label: t('hook.preBatch'), desc: t('dag.hookOnPreBatch') },
                      { key: 'OnPostBatch', label: t('hook.postBatch'), desc: t('dag.hookOnPostBatch') },
                      { key: 'OnError', label: t('hook.onError'), desc: t('dag.hookOnError') },
                      { key: 'OnCheckpoint', label: t('hook.onCheckpoint'), desc: t('dag.hookOnCheckpoint') },
                      { key: 'OnShutdown', label: t('hook.onShutdown'), desc: t('dag.hookOnShutdown') },
                    ] as const).map((hk) => {
                      const h = hooks[hk.key];
                      const enabled = h?.enabled ?? false;
                      return (
                        <div key={hk.key} className={`rounded-lg border p-2.5 ${enabled ? 'border-primary/20 bg-accent/30' : 'border-border'}`}>
                          <div className="flex items-center justify-between">
                            <div className="flex-1 min-w-0">
                              <span className="text-xs font-semibold">{hk.label}</span>
                              <span className="ml-1.5 text-[10px] text-muted-foreground">{hk.desc}</span>
                            </div>
                            <label className="flex cursor-pointer items-center gap-1 text-[10px]">
                              <input type="checkbox" checked={enabled} onChange={(e) => updateHook(hk.key, { enabled: e.target.checked })} className="h-3 w-3 rounded border-border text-primary" />
                              {enabled ? t('ui.on') : t('ui.off')}
                            </label>
                          </div>
                          {enabled && (
                            <div className="mt-2 space-y-1.5">
                              <select className={cn(selectClass, "h-8 py-0.5 text-xs")} value={h?.type || 'lua'} onChange={(e) => updateHook(hk.key, { type: e.target.value })}>
                                <option value="lua">{t('dag.hookLuaInline')}</option>
                                <option value="webhook">{t('dag.hookWebhook')}</option>
                              </select>
                              {h?.type === 'lua' ? (
                                <textarea className={cn(areaClass, "font-mono text-xs")} rows={2} placeholder="log('hook fired')" value={h?.code || ''} onChange={(e) => updateHook(hk.key, { code: e.target.value })} />
                              ) : (
                                <input className={cn(fieldClass, "text-xs")} placeholder="https://alert-svc/notify" value={h?.name || ''} onChange={(e) => updateHook(hk.key, { name: e.target.value })} />
                              )}
                            </div>
                          )}
                        </div>
                      );
                    })}
                  </div>
                </>
              )}

              {/* Advanced Settings */}
              {drawerTab === 'advanced' && (
                <div className="space-y-4">
                  {/* Parallelism */}
                  <div>
                    <label className="mb-1 block text-xs font-medium text-muted-foreground">{t('dag.parallelism')}</label>
                    <div className="grid grid-cols-2 gap-2">
                      <div>
                        <label className="mb-1 block text-[11px] font-medium text-muted-foreground">{t('dag.logicalShards')}</label>
                        <input
                          type="number"
                          className={fieldClass}
                          min={1}
                          max={256}
                          value={parallelism}
                          onChange={(e) => {
                            const next = Math.max(1, parseInt(e.target.value) || 1);
                            setParallelism(next);
                            setMaxActiveShards((cur) => Math.min(Math.max(1, cur), next));
                          }}
                        />
                      </div>
                      <div>
                        <label className="mb-1 block text-[11px] font-medium text-muted-foreground">{t('dag.activeShards')}</label>
                        <input
                          type="number"
                          className={fieldClass}
                          min={1}
                          max={parallelism}
                          value={Math.min(maxActiveShards, parallelism)}
                          onChange={(e) => setMaxActiveShards(Math.min(parallelism, Math.max(1, parseInt(e.target.value) || 1)))}
                        />
                      </div>
                    </div>
                    <div className="mt-2 flex gap-1">
                      <select className={cn(selectClass, "flex-1")} value={shardStrategy} onChange={(e) => setShardStrategy(e.target.value)}>
                        <option value="round_robin">round_robin</option>
                        <option value="pk_mod">pk_mod (MySQL)</option>
                        <option value="hash_modulo">hash_modulo</option>
                        <option value="partition">partition (Kafka)</option>
                        <option value="id_range">id_range (MySQL)</option>
                        <option value="table">table (CDC)</option>
                      </select>
                    </div>
                    {parallelism > 1 && (
                      <input className={cn(fieldClass, "mt-1")} value={shardKey} onChange={(e) => setShardKey(e.target.value)} placeholder={t("dag.shardKeyPlaceholder")} />
                    )}
                    <div className="mt-2">
                      <label className="mb-1 block text-[11px] font-medium text-muted-foreground">{t('dag.transformWorkers')}</label>
                      <input
                        type="number"
                        className={fieldClass}
                        min={1}
                        max={256}
                        value={transformWorkers}
                        onChange={(e) => setTransformWorkers(Math.max(1, parseInt(e.target.value) || 1))}
                      />
                    </div>
                    <div className="mt-2">
                      <label className="mb-1 block text-[11px] font-medium text-muted-foreground">{t('dag.sinkConcurrency')}</label>
                      <input
                        type="number"
                        className={fieldClass}
                        min={0}
                        max={256}
                        value={sinkConcurrency}
                        onChange={(e) => setSinkConcurrency(Math.max(0, parseInt(e.target.value) || 0))}
                      />
                    </div>
                    <p className="mt-1 text-xs text-muted-foreground">{t('dag.parallelInstances').replace('{n}', String(parallelism))}</p>
                    {(() => {
                      const kafkaSources = nodes.filter((n) => n.data.kind === 'source' && n.data.plugin === 'kafka');
                      if (kafkaSources.length === 0) return null;
                      const topicName = String(kafkaSources[0]?.data?.config?.topic || '').trim();
                      const topics = selectedConnectionContext?.introspection?.topics || [];
                      const match = topicName
                        ? topics.find((tp) => tp.name === topicName)
                        : topics[0];
                      const partitionCount = match?.partitions?.length || 0;
                      return (
                        <div className="mt-2 space-y-1 rounded-md border border-border bg-muted/30 p-2">
                          <p className="text-[11px] text-muted-foreground">{t('dag.kafkaShardHint')}</p>
                          {partitionCount > 0 && (
                            <button
                              type="button"
                              className="text-[11px] font-medium text-primary hover:underline"
                              onClick={() => {
                                setParallelism(partitionCount);
                                setMaxActiveShards((cur) => Math.min(Math.max(1, cur), partitionCount));
                                setShardStrategy('partition');
                              }}
                            >
                              {t('dag.kafkaSuggestShards').replace('{n}', String(partitionCount))}
                            </button>
                          )}
                        </div>
                      );
                    })()}
                  </div>
                  <hr className="border-border" />
                  {/* Batch & Flow Control */}
                  <div className="space-y-2.5">
                    <div>
                      <label className="mb-1 block text-xs font-medium text-muted-foreground">📦 Batch Size</label>
                      <input
                        type="number"
                        className={fieldClass}
                        min={1}
                        max={100000}
                        value={batchSize}
                        data-testid="dag-batch-size"
                        onChange={(e) => {
                          const raw = e.target.value;
                          if (raw === '') return; // allow clearing while typing
                          const n = parseInt(raw, 10);
                          if (!Number.isNaN(n)) setBatchSize(Math.min(100000, Math.max(1, n)));
                        }}
                      />
                    </div>
                    <div>
                      <label className="mb-1 block text-xs font-medium text-muted-foreground">⏱ Flush Interval (ms)</label>
                      <input
                        type="number"
                        className={fieldClass}
                        min={100}
                        max={60000}
                        value={flushIntervalMs}
                        onChange={(e) => {
                          const raw = e.target.value;
                          if (raw === '') {
                            setFlushIntervalMs(100);
                            return;
                          }
                          const n = parseInt(raw, 10);
                          if (!Number.isNaN(n)) setFlushIntervalMs(Math.min(60000, Math.max(100, n)));
                        }}
                      />
                    </div>
                    <div>
                      <label className="mb-1 block text-xs font-medium text-muted-foreground">💾 Checkpoint Interval (s)</label>
                      <input
                        type="number"
                        className={fieldClass}
                        min={1}
                        max={3600}
                        value={checkpointIntervalSec}
                        onChange={(e) => {
                          const raw = e.target.value;
                          if (raw === '') {
                            setCheckpointIntervalSec(1);
                            return;
                          }
                          const n = parseInt(raw, 10);
                          if (!Number.isNaN(n)) setCheckpointIntervalSec(Math.min(3600, Math.max(1, n)));
                        }}
                      />
                    </div>
                    <div>
                      <label className="mb-1 block text-xs font-medium text-muted-foreground">🔄 Backpressure Buffer</label>
                      <input
                        type="number"
                        className={fieldClass}
                        min={1}
                        max={10000}
                        value={backpressureBuffer}
                        onChange={(e) => {
                          const raw = e.target.value;
                          if (raw === '') {
                            setBackpressureBuffer(1);
                            return;
                          }
                          const n = parseInt(raw, 10);
                          if (!Number.isNaN(n)) setBackpressureBuffer(Math.min(10000, Math.max(1, n)));
                        }}
                      />
                    </div>
                    {/* UI-G.3: restart policy parity with the linear wizard. */}
                    <div className="sm:col-span-2" data-testid="dag-restart-policy-form">
                      <label className="mb-1 block text-xs font-medium text-muted-foreground">{t('wizard.restartPolicyMode')}</label>
                      <select
                        data-testid="dag-restart-mode"
                        className={fieldClass}
                        value={restartMode}
                        onChange={(e) => setRestartMode(e.target.value as 'never' | 'on-failure' | 'always')}
                      >
                        <option value="never">{t('wizard.restartModeNever')}</option>
                        <option value="on-failure">{t('wizard.restartModeOnFailure')}</option>
                        <option value="always">{t('wizard.restartModeAlways')}</option>
                      </select>
                      {restartMode !== 'never' && (
                        <div className="mt-2 grid grid-cols-2 gap-2">
                          <div>
                            <label className="mb-1 block text-xs text-muted-foreground">{t('wizard.restartMaxRestarts')}</label>
                            <input data-testid="dag-restart-max-restarts" type="number" min={0} className={fieldClass} value={restartMaxRestarts}
                              onChange={(e) => { const n = parseInt(e.target.value, 10); if (!Number.isNaN(n)) setRestartMaxRestarts(Math.max(0, n)); }} />
                          </div>
                          <div>
                            <label className="mb-1 block text-xs text-muted-foreground">{t('wizard.restartInitialDelay')}</label>
                            <input data-testid="dag-restart-initial-delay" type="number" min={1} className={fieldClass} value={restartInitialDelay}
                              onChange={(e) => { const n = parseInt(e.target.value, 10); if (!Number.isNaN(n) && n > 0) setRestartInitialDelay(n); }} />
                          </div>
                          <div>
                            <label className="mb-1 block text-xs text-muted-foreground">{t('wizard.restartMaxDelay')}</label>
                            <input data-testid="dag-restart-max-delay" type="number" min={1} className={fieldClass} value={restartMaxDelay}
                              onChange={(e) => { const n = parseInt(e.target.value, 10); if (!Number.isNaN(n) && n > 0) setRestartMaxDelay(n); }} />
                          </div>
                          <div>
                            <label className="mb-1 block text-xs text-muted-foreground">{t('wizard.restartBackoff')}</label>
                            <input data-testid="dag-restart-backoff" type="number" min={1} step={0.5} className={fieldClass} value={restartBackoff}
                              onChange={(e) => { const n = Number(e.target.value); if (!Number.isNaN(n) && n > 0) setRestartBackoff(n); }} />
                          </div>
                        </div>
                      )}
                      <p className="mt-1 text-[11px] text-muted-foreground" data-testid="dag-restart-help">{t('wizard.restartPolicyHint')}</p>
                    </div>
                  </div>
                  <hr className="border-border" />
                  {/* Tags & Worker Selector */}
                  <div>
                    <label className="mb-1 block text-xs font-medium text-muted-foreground">{t('dag.tags')}</label>
                    <input className={fieldClass} value={tags} onChange={(e) => setTags(e.target.value)} placeholder="production, critical" />
                  </div>
                  <div>
                    <label className="mb-1 block text-xs font-medium text-muted-foreground">{t('dag.workerSelector')}</label>
                    <input className={fieldClass} value={workerLabels} onChange={(e) => setWorkerLabels(e.target.value)} placeholder="zone=us-east, gpu=true" />
                  </div>
                </div>
              )}

              {/* AI Generator */}
              {drawerTab === 'ai' && (
                <div className="space-y-3">
                  <textarea
                    className={cn(areaClass, "h-24")}
                    placeholder={t('dag.aiPlaceholder')}
                    value={aiPrompt}
                    onChange={(e) => setAiPrompt(e.target.value)}
                  />
                  {aiError && <div className="rounded-lg border border-rose-200 bg-rose-50 px-3 py-2 text-xs text-rose-700">{aiError}</div>}
                  <Button size="sm" className="w-full" onClick={aiGenerate} disabled={aiLoading}>
                    {aiLoading ? '⏳ ' + t('dag.generating') : '✨ ' + t('dag.generatePipeline')}
                  </Button>
                  {aiResult && (
                    <div className="space-y-2 rounded-lg border border-primary/20 bg-accent p-3 text-xs" data-testid="dag-ai-review">
                      <div className="flex items-center justify-between gap-2">
                        <span className="font-semibold text-primary">{t('dag.aiReview')}</span>
                        <ToneBadge tone={aiResult.validation?.valid === false ? 'rose' : 'blue'}>
                          {aiResult.validation?.valid === false ? t('dag.needsFixes') : t('dag.validated')}
                        </ToneBadge>
                      </div>
                      {aiResult.context_pack_version && <div className="text-muted-foreground">Context: {aiResult.context_pack_version}</div>}
                      {(aiResult.validation?.errors || []).map((msg, i) => <div key={`ai-err-${i}`} className="rounded border border-rose-200 bg-white/80 p-2 text-rose-700">{msg}</div>)}
                      {(aiResult.validation?.warnings || []).slice(0, 4).map((msg, i) => <div key={`ai-warn-${i}`} className="rounded border border-amber-200 bg-white/80 p-2 text-amber-800">{msg}</div>)}
                      {(aiResult.review?.missing_fields || []).length > 0 && (
                        <div className="rounded border border-rose-200 bg-white/80 p-2">
                          <div className="mb-1 font-semibold text-rose-700">{t('dag.missingFields')}</div>
                          {aiResult.review?.missing_fields?.map((item, i) => <div key={i}>{item.kind}/{item.type}.{item.field}{item.secret ? ' (secret)' : ''}: {item.message}</div>)}
                        </div>
                      )}
                      {(aiResult.review?.risk_flags || []).length > 0 && (
                        <div className="rounded border border-amber-200 bg-white/80 p-2">
                          <div className="mb-1 font-semibold text-amber-800">{t('dag.risks')}</div>
                          {aiResult.review?.risk_flags?.map((risk, i) => (
                            <div key={i} className={risk.level === 'error' ? 'text-rose-700' : 'text-amber-800'}>
                              {risk.level} · {risk.code}: {risk.message}
                              {risk.remediation ? <span className="block text-muted-foreground">Fix: {risk.remediation}</span> : null}
                            </div>
                          ))}
                        </div>
                      )}
                      {(aiResult.review?.requires_confirmation || []).length > 0 && (
                        <div className="rounded border border-border bg-white/80 p-2">
                          <div className="mb-1 font-semibold text-foreground/80">{t('dag.requiresConfirmation')}</div>
                          {aiResult.review?.requires_confirmation?.slice(0, 6).map((item, i) => <div key={i}>{item.message}</div>)}
                        </div>
                      )}
                      <div className="grid gap-2">
                        <div>
                          <div className="mb-1 font-semibold text-muted-foreground">{t('dag.currentYaml')}</div>
                          <pre className="max-h-28 overflow-auto rounded bg-white p-2 font-mono text-[11px] text-muted-foreground">{YAML.stringify(buildSpec())}</pre>
                        </div>
                        <div>
                          <div className="mb-1 font-semibold text-muted-foreground">{t('dag.aiYaml')}</div>
                          <pre className="max-h-40 overflow-auto rounded bg-white p-2 font-mono text-[11px] text-foreground/80">{aiResult.yaml}</pre>
                        </div>
                      </div>
                      <Button data-testid="dag-ai-apply" variant="secondary" size="sm" className="w-full" onClick={applyAiGeneratedSpec}>
                        {t('dag.applyReviewedDraft')}
                      </Button>
                    </div>
                  )}
                  <p className="text-xs text-muted-foreground">{t('dag.aiDesc')}</p>
                </div>
              )}

              {/* YAML Output */}
              {drawerTab === 'yaml' && (
                <div className="space-y-2">
                  <div className="grid grid-cols-2 gap-2">
                    <Button variant="ghost" size="sm" className="w-full" onClick={() => navigator.clipboard.writeText(yamlOutput)}>📋 {t('design.copy')}</Button>
                    <Button data-testid="dag-sync-yaml" variant="secondary" size="sm" className="w-full" onClick={syncYamlToCanvas}>{t('dag.syncYamlToCanvas')}</Button>
                  </div>
                  <textarea data-testid="dag-yaml" className="h-96 w-full rounded-lg border border-border bg-muted/40 p-2 font-mono text-xs" value={yamlOutput} onChange={(e) => setYamlOutput(e.target.value)} />
                </div>
              )}
            </div>
          </div>
        )}
      </div>
    </div>
  );
}

// ── Helper ────────────────────────────────────────────────────────────

async function apiPost<T = any>(path: string, body: unknown, method: string = 'POST'): Promise<T> {
  return api<T>(path, { method, body: JSON.stringify(body) });
}

async function apiGet<T>(path: string): Promise<T> {
  return api<T>(path);
}
