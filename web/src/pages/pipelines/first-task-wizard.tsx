import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import YAML from 'yaml';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { Textarea } from '@/components/ui/textarea';
import { ToneBadge } from '@/components/shared/status-badge';
import { cn } from '@/lib/utils';
import { ApiErrorPanel } from '@/components/shared/api-error-panel';
import { ConfirmDialog } from '@/components/shared/confirm-dialog';
import {
  ConfigForm,
  buildDefaultConfig,
  essentialFields,
  filterFieldsByScope,
  missingRequiredFields,
  type ConfigFieldIssue,
  type PluginSchemaField,
} from '@/configFields';
import {
  api,
  apiErrorPayload,
  apiErrorSummary,
  normalizeConnectionEntry,
  toApiErrorDetails,
  type ApiErrorDetails,
  type ApiIssue,
} from '@/lib/api';
import type { ToastFn } from '@/lib/toast';
import { parseJSONObject, parseJSONText, prettyJSON } from '@/lib/format';
import { navigate, routeToHash } from '@/lib/routing';
import type {
  ConnectionContext,
  ConnectionEntry,
  ConnectionRecommendation,
  PreflightTableResult,
  TFunc,
} from '@/lib/types';
import { ArrowLeft, ArrowRight, Check, GitBranch, Save } from 'lucide-react';
import { connectionBehaviorConfig, isWizardSecretReference, mergeWizardSpec, multiTableClickHouseConfig, scrubWizardSpec, selectedSnapshotTables, snapshotTableConfig, snapshotTablesConfig, sourceConnectionConfig } from './wizard-spec';

import { readPendingSubmission, prepareSubmission, runSubmission, SUBMISSION_STORAGE_KEY, type PendingSubmission, type SubmissionResult } from './submission-flow';

const WIZARD_DRAFT_KEY = 'etl_wizard_draft_v1';
const WIZARD_SECRET_SENTINEL = '__secret_omitted__';
// UI-A.2 (P1-14): connectors whose writer is disabled / maturity is
// experimental get an explicit label in wizard selects so users learn the
// blocker before reaching Safety preflight.
const EXPERIMENTAL_CONNECTORS = new Set(['maxcompute', 'odps']);
// UI-A.4 (P2-4): transform picker grouped by intent so 39 flat options do not
// read as one undifferentiated list.
const TRANSFORM_GROUPS: Record<string, string[]> = {
  'Field shaping': ['project', 'select_fields', 'rename', 'add_field', 'drop_field', 'type_convert', 'cast', 'coalesce', 'map_fields', 'extract', 'normalize_envelope', 'identity'],
  'Cleansing': ['filter', 'validate', 'deduplicate', 'distinct', 'limit', 'sample', 'sort', 'skip'],
  'CDC': ['debezium_cdc', 'debezium_envelope', 'cdc_policy', 'ddl_guard'],
  'Enrichment (external DB)': ['lookup', 'join', 'enricher'],
  'Stateful (needs Redis for HA)': ['window', 'rate_limiter', 'router', 'fanout', 'tap'],
  'Scripting / code': ['flat_map', 'udtf', 'lua', 'javascript', 'js', 'ts', 'dbt'],
};
const WIZARD_STEPS = [
  { id: 'scenario', labelKey: 'wizard.stepScenario' },
  { id: 'source', labelKey: 'wizard.stepSource' },
  { id: 'sink', labelKey: 'wizard.stepSink' },
  { id: 'transform', labelKey: 'wizard.stepTransform' },
  { id: 'safety', labelKey: 'wizard.stepSafety' },
  { id: 'confirm', labelKey: 'wizard.stepConfirm' },
] as const;

type WizardStepId = (typeof WIZARD_STEPS)[number]['id'];

function readStepFromHash(): WizardStepId {
  const raw = (window.location.hash || '').split('?')[1] || '';
  const step = new URLSearchParams(raw).get('step') || 'scenario';
  return (WIZARD_STEPS.some((s) => s.id === step) ? step : 'scenario') as WizardStepId;
}

function writeStepToHash(step: WizardStepId) {
  const next = `#/pipelines/new?step=${encodeURIComponent(step)}`;
  if (window.location.hash !== next) {
    window.history.replaceState(null, '', next);
  }
}

const wizardSelectClass =
  'flex h-9 w-full rounded-md border border-input bg-transparent px-3 py-1 text-sm shadow-sm focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring';

// First Task Wizard
// ════════════════════════════════════════════════
type WizardTemplate = {
  id: string;
  title: string;
  descKey?: string;
  recommended?: boolean;
  /** UI-B.2: honest badge — required inputs the template does not pre-fill. */
  needsInputKeys?: string[];
  sourceTypes: string[];
  sinkTypes: string[];
  transforms: { type: string; config: Record<string, unknown> }[];
  sample: Record<string, unknown>;
  tableMapping?: { template?: string; rules?: Record<string, string> };
  hideSinkTable?: boolean;
};

type ValidateResult = {
  valid?: boolean;
  warnings?: string[];
  errors?: string[];
  issues?: ApiIssue[];
  field_issues?: ApiIssue[];
  preflight_warnings?: string[];
  preflight_valid?: boolean;
  preflight?: {
    passed?: boolean;
    summary?: string;
    issues?: ApiIssue[];
    field_issues?: ApiIssue[];
    ddl_preview?: { dialect: string; table: string; statements?: string[]; warnings?: string[] };
    tables?: PreflightTableResult[];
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

const WIZARD_TEMPLATES: WizardTemplate[] = [
  { id: 'database-sync', title: 'database-sync', descKey: 'wizard.databaseSync', recommended: true, sourceTypes: ['mysql_snapshot_cdc', 'mysql_cdc', 'mysql_batch'], sinkTypes: ['clickhouse', 'mysql', 'postgresql', 'doris'], transforms: [], sample: { operation: 'INSERT', data: { id: 1, revision: 1, amount_cents: 100, note: 'order-1', updated_at: '2026-11-28T00:00:00Z' }, metadata: { source: 'wizard', table: 'orders' } } },
  {
    id: 'multi-table-sync',
    title: 'multi-table-sync',
    descKey: 'wizard.multiTableSyncDesc',
    recommended: true,
    sourceTypes: ['mysql_snapshot_cdc', 'mysql_cdc'],
    sinkTypes: ['mysql', 'postgresql', 'clickhouse', 'doris'],
    transforms: [{ type: 'identity', config: {} }],
    sample: { operation: 'INSERT', data: { id: 1, name: 'Alice', updated_at: '2026-06-27T10:00:00Z' }, metadata: { source: 'wizard', table: 'customers' } },
    tableMapping: { template: 'ods_{source_table}' },
    hideSinkTable: true,
  },
  {
    id: 'cdc-wide-table',
    title: 'cdc-wide-table',
    descKey: 'wizard.cdcWideTableDesc',
    recommended: true,
    needsInputKeys: ['lookup dsn / query (dimension DB)'],
    sourceTypes: ['mysql_cdc'],
    sinkTypes: ['clickhouse', 'mysql', 'postgresql'],
    transforms: [
      { type: 'cdc_policy', config: { include_tables: ['orders'], skip_tombstone: true } },
      { type: 'lookup', config: { join_key: 'customer_id', dim_key: 'id', fields: ['name', 'tier', 'region'], on_miss: 'null', on_refresh_error: 'pass', refresh_interval_sec: 60 } },
      { type: 'rename', config: { mappings: { name: 'user_name', tier: 'user_tier', region: 'user_region' } } },
      { type: 'add_field', config: { field: '_version', value: '1' } },
    ],
    sample: { operation: 'INSERT', data: { id: 1001, customer_id: 42, amount: 19.5 }, metadata: { source: 'wizard', table: 'orders' } },
    tableMapping: { rules: { orders: 'order_detail_wide' } },
  },
  { id: 'kafka-detail', title: 'kafka-detail', descKey: 'wizard.kafkaDetail', sourceTypes: ['kafka'], sinkTypes: ['clickhouse', 'mysql', 'postgresql'], transforms: [{ type: 'project', config: { fields: ['id', 'user_id', 'amount', 'dt'] } }, { type: 'deduplicate', config: { keys: ['id'] } }], sample: { operation: 'INSERT', data: { id: 1001, user_id: 42, amount: 19.5, dt: '20260627' }, metadata: { source: 'kafka', table: 'orders' } } },
  { id: 'debezium-cdc', title: 'debezium-cdc', descKey: 'wizard.debeziumCdc', sourceTypes: ['kafka'], sinkTypes: ['mysql', 'postgresql', 'clickhouse', 'doris'], transforms: [{ type: 'debezium_cdc', config: { skip_snapshot: true } }, { type: 'cdc_policy', config: { skip_delete: false, dangerous_ddl: 'reject' } }], sample: { operation: 'INSERT', data: { payload: { op: 'c', source: { db: 'app', table: 'orders' }, after: { id: 1, amount: 29.9 } } }, metadata: { source: 'debezium', table: 'orders' } } },
  { id: 'kafka-parser', title: 'kafka-parser', descKey: 'wizard.kafkaParser', sourceTypes: ['kafka'], sinkTypes: ['kafka', 'clickhouse', 'file_sink'], transforms: [{ type: 'flat_map', config: { script: 'return { { data = { id = record.data.id, value = record.data.value } } }' } }, { type: 'project', config: { fields: ['id', 'value'] } }], sample: { operation: 'INSERT', data: { id: 'raw-1', value: 7, payload: '010203' }, metadata: { source: 'kafka', table: 'raw' } } },
  { id: 'file-http-landing', title: 'file-http-landing', descKey: 'wizard.fileHttp', sourceTypes: ['file', 'http'], sinkTypes: ['file_sink', 's3', 'maxcompute'], transforms: [{ type: 'identity', config: {} }], sample: { operation: 'INSERT', data: { id: 1, name: 'UI Wizard', dt: '20260627' }, metadata: { source: 'wizard', table: 'landing' } } },
];

function defaultSourceConfig(type: string): Record<string, unknown> {
  switch (type) {
    case 'mysql_batch':
    case 'mysql_cdc':
      return { host: 'host.docker.internal', port: 13306, user: '', password: '', database: '', table: 'customers', tables: ['customers'], pk_column: 'id', server_id: 12001 };
    case 'mysql_snapshot_cdc':
      return { host: '', port: 3306, user: '', password: '', database: '', table: '', tables: [], pk_columns: {}, server_id: 12001, consistent_snapshot_lock: true };
    case 'kafka':
      return { brokers: ['host.docker.internal:19092'], topic: 'orders', group_id: 'openetl-ui-wizard', format: 'json' };
    case 'http':
      return { url: 'http://host.docker.internal:18080/customers', method: 'GET', format: 'json' };
    case 'file':
    default:
      return { path: '/app/testdata/files/customers.jsonl', format: 'json' };
  }
}

function defaultSinkConfig(type: string): Record<string, unknown> {
  switch (type) {
    case 'mysql':
    case 'postgresql':
      return { host: 'host.docker.internal', port: type === 'mysql' ? 13306 : 15432, user: '', password: '', database: '', table: 'wizard_output', batch_mode: 'upsert', pk_columns: ['id'], auto_create: true };
    case 'clickhouse':
      return { host: '', port: 8123, protocol: 'http', database: '', table: 'orders_synced', user: 'default', password: '', pk_columns: [], auto_create: true, version_mode: 'source_order', version_column: '_version', delete_column: '_is_deleted' };
    case 'doris':
      return { host: 'host.docker.internal', port: 9030, http_port: 8030, user: 'root', database: '', table: 'wizard_output', batch_mode: 'upsert', pk_columns: ['id'], auto_create: true };
    case 'kafka':
      return { brokers: ['host.docker.internal:19092'], topic: 'ods.orders', format: 'json' };
    case 's3':
      return { endpoint: 'http://host.docker.internal:9001', bucket: 'openetl', prefix: 'wizard/', access_key: '', secret_key: '', format: 'jsonl' };
    case 'maxcompute':
      return { endpoint: 'http://127.0.0.1:1/api', project: 'demo_project', table: 'wizard_output', access_key_id: 'replace-me', access_key_secret: 'replace-me', columns: { id: 'BIGINT', name: 'STRING', dt: 'STRING' }, partition_fields: ['dt'] };
    case 'file_sink':
    default:
      return { output_dir: '/app/data/output/ui-wizard', format: 'jsonl', prefix: 'wizard_' };
  }
}


function sourceSupportsSampleSchemaHint(type: string): boolean {
  return ['file', 'http', 'kafka'].includes(type);
}

// UI-A.1: strict JSON parse state — never silently fall back to {} / [] when
// the user's edited text is invalid. The wizard blocks progression instead.
// UI-B.2 (P1-15): the runtime deduplicate transform reads `keys`; older
// drafts and docs used `key_fields`, which the backend silently ignores
// (falling back to whole-record keys). Normalize on submit so legacy drafts
// keep their intent.
function normalizeTransforms(list: unknown): { type: string; config?: Record<string, unknown> }[] {
  if (!Array.isArray(list)) return [];
  return list
    .filter((x): x is { type: string; config?: Record<string, unknown> } => !!x && typeof x === 'object' && typeof (x as any).type === 'string')
    .map((t) => {
      if (t.type === 'deduplicate' && t.config && 'key_fields' in t.config && !('keys' in t.config)) {
        const { key_fields: keyFields, ...rest } = t.config as Record<string, unknown>;
        return { ...t, config: { ...rest, keys: keyFields } };
      }
      return t;
    });
}

function jsonParseState(text: string): { ok: boolean; error?: string } {
  try {
    JSON.parse(text);
    return { ok: true };
  } catch (e) {
    return { ok: false, error: e instanceof Error ? e.message : String(e) };
  }
}

function yamlParseError(text: string): string | null {
  try {
    YAML.parse(text);
    return null;
  } catch (e) {
    return e instanceof Error ? e.message : String(e);
  }
}

// A `project` transform with no fields/mappings/constants and keep_unmapped
// off projects every record to {} — silent full data loss. Block it.
function projectDropsAllFields(config: Record<string, unknown> | undefined): boolean {
  const c = config || {};
  if (c.keep_unmapped === true) return false;
  const fields = c.fields;
  if (Array.isArray(fields) && fields.length > 0) return false;
  const mappings = c.mappings;
  if (mappings && typeof mappings === 'object' && Object.keys(mappings).length > 0) return false;
  const constants = c.constants;
  if (constants && typeof constants === 'object' && Object.keys(constants).length > 0) return false;
  return true;
}


function parseTransformList(text: string): { type: string; config: Record<string, unknown> }[] {
  const parsed = parseJSONText(text, []);
  if (!Array.isArray(parsed)) return [];
  return parsed
    .filter((item) => item && typeof item === 'object' && typeof (item as any).type === 'string')
    .map((item) => ({ type: (item as any).type, config: parseJSONObject(prettyJSON((item as any).config || {})) }));
}



// UI-B.4 (P1-8): helpers that merge introspection-driven picks into the
// editable JSON config text without discarding user edits.
function mergeConfigText(text: string, patch: Record<string, unknown>): string {
  const parsed = parseJSONText(text, null);
  const base = parsed && typeof parsed === 'object' && !Array.isArray(parsed)
    ? parsed as Record<string, unknown>
    : {};
  return prettyJSON({ ...base, ...patch });
}

type IntroTable = NonNullable<ConnectionContext['introspection']>['tables'] extends (infer T)[] | undefined ? T : never;

function tablesForDatabase(tables: IntroTable[] | undefined, database: string): IntroTable[] {
  if (!tables) return [];
  if (!database) return tables;
  return tables.filter((tb) => (tb.database || tb.schema || '') === database);
}

export function FirstTaskWizard({
  t,
  schema,
  onClose,
  onCreated,
  initialStep,
  onShowToast,
}: {
  t: TFunc;

  schema: any;
  onClose: () => void;
  onCreated: (ref: string, name?: string) => void;
  initialStep?: string;
  onShowToast?: ToastFn;
}) {
  const restored = useMemo(() => {
    try {
      // E2E runs start clean so form defaults stay deterministic.
      if (
        typeof window !== 'undefined' &&
        (window.location.search.includes('e2e=') ||
          window.localStorage.getItem('etl_e2e') === '1')
      ) {
        localStorage.removeItem(WIZARD_DRAFT_KEY);
        return null;
      }
      const raw = localStorage.getItem(WIZARD_DRAFT_KEY);
      if (!raw) return null;
      const parsed = JSON.parse(raw);
      // UI-A.2: sentinel secrets restore as blanks — never resurrect credentials.
      const strip = (v: unknown) => (typeof v === 'string' ? v.split(WIZARD_SECRET_SENTINEL).join('') : v);
      if (parsed && typeof parsed === 'object') {
        parsed.sourceConfigText = strip(parsed.sourceConfigText);
        parsed.sinkConfigText = strip(parsed.sinkConfigText);
        parsed.transformsText = strip(parsed.transformsText);
        parsed.yamlText = strip(parsed.yamlText);
        if (parsed.specBase) parsed.specBase = JSON.parse(JSON.stringify(parsed.specBase).split(WIZARD_SECRET_SENTINEL).join(''));
      }
      return parsed;
    } catch {
      return null;
    }
  }, []);
  const [pendingTransformRemove, setPendingTransformRemove] = useState<number | null>(null);
  const [step, setStep] = useState<WizardStepId>(
    () => (initialStep as WizardStepId) || readStepFromHash(),
  );
  // UI-D.4: mobile has a horizontally scrollable step rail. Keep explicit
  // refs so a route/deep-link, Next/Previous, touch click, or keyboard focus
  // always makes the current step visible without scrolling the whole page.
  const stepRailRef = useRef<HTMLDivElement | null>(null);
  const stepButtonRefs = useRef<Partial<Record<WizardStepId, HTMLButtonElement>>>({});
  const scrollStepIntoView = useCallback((targetStep: WizardStepId) => {
    if (typeof window === 'undefined' || window.matchMedia('(min-width: 1280px)').matches) return;
    const rail = stepRailRef.current;
    const target = stepButtonRefs.current[targetStep];
    if (!rail || !target) return;

    const railRect = rail.getBoundingClientRect();
    const targetRect = target.getBoundingClientRect();
    const maxScroll = Math.max(0, rail.scrollWidth - rail.clientWidth);
    const centeredLeft = rail.scrollLeft + (targetRect.left - railRect.left) - (rail.clientWidth - targetRect.width) / 2;
    rail.scrollTo({ left: Math.max(0, Math.min(maxScroll, centeredLeft)), behavior: 'auto' });
  }, []);
  const [templateId, setTemplateId] = useState(restored?.templateId || 'database-sync');
  const template = WIZARD_TEMPLATES.find((tpl) => tpl.id === templateId) || WIZARD_TEMPLATES[0];
  const [name, setName] = useState(restored?.name || 'mysql-orders-live');
  const [specBase, setSpecBase] = useState<Record<string, unknown> | null>(restored?.specBase || null);
  const [sinkKeysEdited, setSinkKeysEdited] = useState(restored?.sinkKeysEdited ?? Boolean(restored));
  const [sinkRoutingEdited, setSinkRoutingEdited] = useState(restored?.sinkRoutingEdited ?? Boolean(restored));
  const [sourceMultiOpen, setSourceMultiOpen] = useState(false);
  const [sourceType, setSourceType] = useState(restored?.sourceType || template.sourceTypes[0]);
  const [sinkType, setSinkType] = useState(restored?.sinkType || template.sinkTypes[0]);
  const [sourceConfigText, setSourceConfigText] = useState(
    restored?.sourceConfigText || prettyJSON(defaultSourceConfig(sourceType)),
  );
  const [sinkConfigText, setSinkConfigText] = useState(
    restored?.sinkConfigText || prettyJSON(defaultSinkConfig(sinkType)),
  );
  const [transformsText, setTransformsText] = useState(
    restored?.transformsText || prettyJSON(template.transforms),
  );
  const [sampleText, setSampleText] = useState(
    restored?.sampleText || prettyJSON(template.sample),
  );
  const [yamlText, setYamlText] = useState(restored?.yamlText || '');
  // UI-A.1: true while the user hand-edited the YAML textarea and it has not
  // been applied back to the form or discarded. While dirty the structured
  // form is frozen so there is exactly one source of truth at create time.
  const [yamlDirty, setYamlDirty] = useState(false);
  const [sourceJsonOpen, setSourceJsonOpen] = useState(false);
  const [sinkJsonOpen, setSinkJsonOpen] = useState(false);
  const [transformJsonOpen, setTransformJsonOpen] = useState(false);
  const [sourceMoreOpen, setSourceMoreOpen] = useState(false);
  const [sinkMoreOpen, setSinkMoreOpen] = useState(false);
  const [transformMoreOpen, setTransformMoreOpen] = useState(false);
  const [safetyMoreOpen, setSafetyMoreOpen] = useState(false);
  const [tableMappingOpen, setTableMappingOpen] = useState(false);
  const [tableMappingText, setTableMappingText] = useState(
    restored?.tableMappingText ||
      (template.tableMapping ? prettyJSON(template.tableMapping) : ''),
  );
  const [result, setResult] = useState<ValidateResult | null>(null);
  const [dryRunResult, setDryRunResult] = useState<unknown>(null);
  const [stageDryRunResult, setStageDryRunResult] = useState<{
    index: number;
    result?: unknown;
    error?: string;
  } | null>(null);
  const [error, setError] = useState('');
  const [errorDetails, setErrorDetails] = useState<ApiErrorDetails | null>(null);
  const [busy, setBusy] = useState('');
  const submitting = useRef(false);
  const [submissionStage, setSubmissionStage] = useState('');
  const [savedSubmission, setSavedSubmission] = useState<SubmissionResult | null>(null);
  const [pendingSubmission, setPendingSubmission] = useState<PendingSubmission | null>(() => {
    try { return readPendingSubmission(localStorage); } catch { return null; }
  });
  const [pendingNewSubmission, setPendingNewSubmission] = useState(false);
  const [submissionIdentityError, setSubmissionIdentityError] = useState(() => {
    try { readPendingSubmission(localStorage); return false; } catch { return true; }
  });
  const [connections, setConnections] = useState<ConnectionEntry[]>([]);
  const [sourceConnection, setSourceConnection] = useState(restored?.sourceConnection || '');
  const [sinkConnection, setSinkConnection] = useState(restored?.sinkConnection || '');
  const [sourceContext, setSourceContext] = useState<ConnectionContext | null>(null);
  // UI-B.4 (P1-8): selected database for introspection-driven table pickers.
  const [currentDatabase, setCurrentDatabase] = useState('');
  const [sinkDatabase, setSinkDatabase] = useState('');
  const [sinkContext, setSinkContext] = useState<ConnectionContext | null>(null);
  const [batchSize, setBatchSize] = useState(restored?.batchSize ?? 100);
  const [checkpointIntervalSec, setCheckpointIntervalSec] = useState(
    restored?.checkpointIntervalSec ?? 1,
  );
  // UI-B.2 (P1-10): retry/backpressure were hidden hard-coded values; expose
  // them as editable advanced runtime knobs (collapsed by default).
  const [retryMaxAttempts, setRetryMaxAttempts] = useState(restored?.retryMaxAttempts ?? 3);
  const [retryInitialMs, setRetryInitialMs] = useState(restored?.retryInitialMs ?? 100);
  const [retryMaxMs, setRetryMaxMs] = useState(restored?.retryMaxMs ?? 1000);
  const [backpressureBuffer, setBackpressureBuffer] = useState(restored?.backpressureBuffer ?? 100);
  const [runtimeTouched, setRuntimeTouched] = useState(restored?.runtimeTouched ?? Boolean(restored));
  // UI-G.2: restart_policy roundtrip. Kept as JSON text exactly like other
  // config fields; empty = not configured (spec omits the key entirely, which
  // is equivalent to `never` on the server and changes no existing behavior).
  const [restartPolicyText, setRestartPolicyText] = useState(
    restored?.restartPolicyText || '',
  );
  // UI-G.1: structured form view over restartPolicyText (single source of
  // truth). Values are derived on render; edits re-serialize to the text.
  const restartPolicy = useMemo(() => {
    const parsed = parseJSONText(restartPolicyText, null) as Record<string, unknown> | null;
    if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) return null;
    return parsed;
  }, [restartPolicyText]);
  const restartMode = typeof restartPolicy?.mode === 'string' && restartPolicy.mode ? restartPolicy.mode : 'never';
  const setRestartField = (patch: Record<string, unknown>) => {
    const next: Record<string, unknown> = { ...(restartPolicy || {}), ...patch };
    setRestartPolicyText(Object.keys(next).length ? prettyJSON(next) : '');
  };
  const onRestartModeChange = (mode: string) => {
    if (mode === 'never') {
      setRestartPolicyText('');
      return;
    }
    setRestartField({
      mode,
      max_restarts: Number(restartPolicy?.max_restarts ?? 3),
      initial_delay_ms: Number(restartPolicy?.initial_delay_ms ?? 1000),
      max_delay_ms: Number(restartPolicy?.max_delay_ms ?? 30000),
      backoff_multiplier: Number(restartPolicy?.backoff_multiplier ?? 2),
    });
  };
  const [runtimeMoreOpen, setRuntimeMoreOpen] = useState(false);
  const [dlqEnabled, setDlqEnabled] = useState(restored?.dlqEnabled ?? true);
  const [draftSavedAt, setDraftSavedAt] = useState<string | null>(null);
  // UI-A.2: any structured edit marks the draft dirty (guards template switch).
  const [wizardTouched, setWizardTouched] = useState(false);
  // UI-A.4 (P2-6): DLQ disable needs an explicit confirmation (non-blocking dialog).
  const [pendingDlqDisable, setPendingDlqDisable] = useState(false);

  const reportError = (value: unknown, fallback = 'Operation failed') => {
    const details = toApiErrorDetails(value, 0, fallback);
    setErrorDetails(details);
    setError(details.summary);
    onShowToast?.('error', `${fallback}: ${details.summary}`);
    return details;
  };

  const clearError = () => {
    setError('');
    setErrorDetails(null);
  };

  const editSinkConfigText = (text: string) => {
    const next = parseJSONObject(text);
    const previous = parseJSONObject(sinkConfigText);
    if (JSON.stringify(next.pk_columns) !== JSON.stringify(previous.pk_columns) || next.pk_columns_from_metadata !== previous.pk_columns_from_metadata) {
      setSinkKeysEdited(true);
    }
    if (next.table !== previous.table || next.table_template !== previous.table_template) setSinkRoutingEdited(true);
    setWizardTouched(true);
    setSinkConfigText(text);
  };

  const visibleIssues = useMemo(() => {
    const resultIssues: ApiIssue[] = [
      ...(result?.issues || []),
      ...(result?.field_issues || []),
      ...(result?.preflight?.issues || []),
      ...(result?.preflight?.field_issues || []),
    ];
    const merged = [...(errorDetails?.issues || []), ...resultIssues];
    const seen = new Set<string>();
    return merged.filter((issue) => {
      const key = [issue.code || issue.check, issue.field, issue.node_id || issue.node, issue.message].join('|');
      if (seen.has(key)) return false;
      seen.add(key);
      return true;
    });
  }, [errorDetails, result]);

  const issuesForField = useCallback(
    (field: string) => visibleIssues.filter((issue) => issue.field === field),
    [visibleIssues],
  );

  const navigateToIssue = useCallback((issue: ApiIssue) => {
    const field = (issue.field || '').replace(/^transforms\[(\d+)\]/, 'transforms.$1');
    let next: WizardStepId = 'safety';
    if (field === 'name') {
      next = 'scenario';
    } else if (field.startsWith('schedule') || field.startsWith('retry') || field.startsWith('batch_') || field.startsWith('checkpoint_') || field.startsWith('backpressure_')) {
      // These runtime knobs live on the Safety step, not Scenario.
      next = 'safety';
    } else if (field.startsWith('source.')) {
      next = 'source';
      setSourceMoreOpen(true);
    } else if (field.startsWith('sink.')) {
      next = 'sink';
      setSinkMoreOpen(true);
    } else if (field.startsWith('transforms.')) {
      next = 'transform';
      setTransformMoreOpen(true);
    } else if (/^schema-field-|^schema-partition-field-/.test(issue.check || issue.code || '')) {
      next = 'sink';
      setSinkMoreOpen(true);
    }
    setStep(next);
    writeStepToHash(next);
    window.setTimeout(() => {
      if (field) {
        const canonical = field.replace(/^dag\.nodes\[([^\]]+)\]/, 'dag.nodes.$1');
        const control = document.querySelector<HTMLElement>(`[data-field-path="${CSS.escape(canonical)}"]`)
          || (/^(source|sink)\.connection(_ref)?$/.test(field) ? document.querySelector<HTMLElement>(`[data-testid="wizard-${next}-connection"]`) : null)
          || (/^schema-field-|^schema-partition-field-/.test(issue.check || issue.code || '') ? document.querySelector<HTMLElement>('[data-field-path="sink.config.table"] input') : null);
        control?.focus();
      }
    }, 0);
  }, []);

  // UI-A.1: derived parse states — invalid JSON blocks progression instead of
  // silently degrading to {} / [] (which dropped user config on create).
  const sourceConfigParse = jsonParseState(sourceConfigText);
  const sinkConfigParse = jsonParseState(sinkConfigText);
  const transformsParse = jsonParseState(transformsText);
  // UI-B.2 (P1-16): warn when a multi-table template user enters sink.table
  // manually — table_mapping owns routing and the manual value is dropped.
  const sinkHasManualTable = useMemo(() => {
    if (!template.hideSinkTable) return false;
    const cfg = parseJSONText(sinkConfigText, {}) as Record<string, unknown>;
    return typeof cfg.table === 'string' && cfg.table.trim() !== '';
  }, [template.hideSinkTable, sinkConfigText]);  const tableMappingParse = tableMappingText.trim() === '' ? { ok: true } : jsonParseState(tableMappingText);
  const sampleParse = jsonParseState(sampleText);
  const sampleRequired = sourceSupportsSampleSchemaHint(sourceType) || parseTransformList(transformsText).length > 0;
  const yamlParse = useMemo(() => {
    if (!yamlDirty) return { ok: true };
    const err = yamlParseError(yamlText);
    return err ? { ok: false, error: err } : { ok: true };
  }, [yamlDirty, yamlText]);
  const configBlocked =
    !sourceConfigParse.ok || !sinkConfigParse.ok || !transformsParse.ok || !tableMappingParse.ok || (sampleRequired && !sampleParse.ok);
  const wizardBlocked = configBlocked || (yamlDirty && !yamlParse.ok);

  const allSourceFields = (schema?.data?.sources?.[sourceType] || []) as PluginSchemaField[];
  const allSinkFields = (schema?.data?.sinks?.[sinkType] || []) as PluginSchemaField[];
  const sourceFields = filterFieldsByScope(allSourceFields, sourceConnection ? 'behavior' : 'all');
  const sinkFields = filterFieldsByScope(allSinkFields, sinkConnection ? 'behavior' : 'all');
  const sourceConfig = parseJSONObject(sourceConfigText);
  const sinkConfig = parseJSONObject(sinkConfigText);
  const transformConfigs = parseTransformList(transformsText);
  // Compact form: only essentials up front; full schema stays under "More options".
  const sourceEssentialFields = essentialFields(sourceFields, sourceConfig).filter((field) => !(template.id === 'database-sync'
    && sourceType === 'mysql_snapshot_cdc' && (sourceContext?.introspection?.tables?.length || 0) > 0 && sourceContext?.introspection?.ok !== false
    && selectedSnapshotTables(sourceConfig).length > 1 && ['table', 'tables', 'pk_column', 'pk_columns', 'skip_no_pk_tables', 'no_pk_snapshot', 'cdc_on_binlog_purged'].includes(field.name)));
  const sinkEssentialFields = template.id === 'database-sync' && sinkType === 'clickhouse'
    ? sinkFields.filter((field) => field.required || (selectedSnapshotTables(sourceConfig).length > 1
      ? ['table', 'table_template', 'pk_columns_from_metadata', 'auto_create', ...(Array.isArray(sinkConfig.pk_columns) && sinkConfig.pk_columns.length ? ['pk_columns'] : [])]
      : ['table', 'pk_columns', 'auto_create']).includes(field.name))
    : essentialFields(sinkFields, sinkConfig);
  const sourceHiddenCount = Math.max(0, sourceFields.length - sourceEssentialFields.length);
  const sinkHiddenCount = Math.max(0, sinkFields.length - sinkEssentialFields.length);
  const sourceMissing = sourceConnection
    ? missingRequiredFields(sourceFields, sourceConfig)
    : missingRequiredFields(allSourceFields, sourceConfig);
  const sinkMissing = sinkConnection
    ? missingRequiredFields(sinkFields, sinkConfig)
    : missingRequiredFields(allSinkFields, sinkConfig);
  const validationFieldIssues = result?.preflight?.field_issues || result?.field_issues || [];
  const fieldIssuesFor = (prefix: string): Record<string, ConfigFieldIssue[]> => {
    const map: Record<string, ConfigFieldIssue[]> = {};
    visibleIssues.forEach((issue) => {
      if (!issue.field) return;
      const marker = `${prefix}.`;
      if (!issue.field.startsWith(marker)) return;
      const name = issue.field.slice(marker.length);
      if (!name) return;
      (map[name] ||= []).push({
        level: issue.level,
        check: issue.check,
        message: issue.message,
        remediation: issue.remediation,
      });
    });
    return map;
  };
  const sourceFieldIssues = fieldIssuesFor('source.config');
  const sinkFieldIssues = fieldIssuesFor('sink.config');
  const transformTypes = Object.keys(schema?.data?.transforms || {}).sort();
  // UI-A.2 (P1-6): saved connections are filtered by template compatibility —
  // selecting a mismatched type silently rewrote sourceType/sinkType and broke
  // template semantics. Incompatible ones stay visible but clearly grouped.
  const sourceConnections = useMemo(
    () => connections.filter((conn) => conn.kind === 'source' && template.sourceTypes.includes(conn.type)),
    [connections, template.sourceTypes],
  );
  const incompatibleSourceConnections = useMemo(
    () => connections.filter((conn) => conn.kind === 'source' && !template.sourceTypes.includes(conn.type)),
    [connections, template.sourceTypes],
  );
  const sinkConnections = useMemo(
    () => connections.filter((conn) => conn.kind === 'sink' && template.sinkTypes.includes(conn.type)),
    [connections, template.sinkTypes],
  );
  const incompatibleSinkConnections = useMemo(
    () => connections.filter((conn) => conn.kind === 'sink' && !template.sinkTypes.includes(conn.type)),
    [connections, template.sinkTypes],
  );
  const recommendationNumber = (recommendations: ConnectionRecommendation[] | undefined, field: string, fallback: number) => {
    const rec = recommendations?.find((item) => item.field === field);
    return typeof rec?.value === 'number' ? rec.value : fallback;
  };
  const positiveIntValue = (value: string, fallback: number) => {
    const parsed = Number.parseInt(value, 10);
    return Number.isFinite(parsed) && parsed > 0 ? parsed : fallback;
  };
  const refreshConnections = useCallback(() => {
    return api<{ connections?: ConnectionEntry[] }>('/api/v2/connections')
      .then((data) => setConnections((data.connections || []).map(normalizeConnectionEntry).filter((conn): conn is ConnectionEntry => conn !== null)))
      .catch(() => setConnections([]));
  }, []);

  const seedSourceConfig = useCallback((type: string) => {
    const fields = filterFieldsByScope((schema?.data?.sources?.[type] || []) as PluginSchemaField[], 'all');
    return { ...buildDefaultConfig(fields), ...defaultSourceConfig(type) };
  }, [schema?.data]);

  const seedSinkConfig = useCallback((type: string) => {
    const fields = filterFieldsByScope((schema?.data?.sinks?.[type] || []) as PluginSchemaField[], 'all');
    return { ...buildDefaultConfig(fields), ...defaultSinkConfig(type) };
  }, [schema?.data]);

  const seedBehaviorConfig = useCallback((kind: 'source' | 'sink', type: string) => {
    const group = kind === 'source' ? schema?.data?.sources : schema?.data?.sinks;
    const fields = filterFieldsByScope((group?.[type] || []) as PluginSchemaField[], 'behavior');
    return buildDefaultConfig(fields);
  }, [schema?.data]);

  const buildSpec = useCallback(() => {
    const sourceConfigForSpec = parseJSONText(sourceConfigText, {}) as Record<string, unknown>;
    if (sourceSupportsSampleSchemaHint(sourceType) && !sourceConfigForSpec.schema && !sourceConfigForSpec.sample) {
      sourceConfigForSpec.sample = parseJSONText(sampleText, template.sample);
    }
    const source: Record<string, unknown> = { type: sourceType, config: sourceConfigForSpec };
    const sinkConfigForSpec = parseJSONText(sinkConfigText, {}) as Record<string, unknown>;
    // UI-B.2 (P1-16): for multi-table templates the table_mapping owns table
    // routing, so a manually entered sink.table would be silently wrong.
    // Drop it from the spec but surface it as an explicit warning instead of
    // the old silent delete.
    if (template.hideSinkTable && 'table' in sinkConfigForSpec) {
      const t = sinkConfigForSpec.table;
      delete sinkConfigForSpec.table;
      const m = parseJSONText(tableMappingText, null);
      if (!(m && typeof m === 'object' && !Array.isArray(m) && Object.keys(m).length > 0)) {
        // No mapping present: keep the user's table rather than dropping it.
        sinkConfigForSpec.table = t;
      }
    }
    const sink: Record<string, unknown> = { type: sinkType, config: sinkConfigForSpec };
    if (sourceConnection) source.connection = sourceConnection;
    if (sinkConnection) sink.connection = sinkConnection;
    const spec: Record<string, unknown> = {
      name: name.trim(),
      source,
      transforms: normalizeTransforms(parseJSONText(transformsText, [])),
      sink,
      batch_size: batchSize,
      checkpoint_interval_sec: checkpointIntervalSec,
      backpressure_buffer: backpressureBuffer,
      retry: {
        max_attempts: retryMaxAttempts,
        initial_interval_ms: retryInitialMs,
        max_interval_ms: retryMaxMs,
      },
      dlq: { enable: dlqEnabled },
      tags: ['ui-wizard', template.id],
    };
    const tm = parseJSONText(tableMappingText, null);
    if (tm && typeof tm === 'object' && !Array.isArray(tm) && Object.keys(tm).length > 0) {
      spec.table_mapping = tm;
    }
    // UI-G.2: only emit restart_policy when the wizard actually holds one,
    // so the default path stays byte-compatible with pre-UI-G specs.
    const rp = parseJSONText(restartPolicyText, null);
    if (rp && typeof rp === 'object' && !Array.isArray(rp) && Object.keys(rp).length > 0) {
      spec.restart_policy = rp;
    }
    return mergeWizardSpec(specBase, spec);
  }, [name, sourceType, sourceConfigText, sampleText, transformsText, sinkType, sinkConfigText, sourceConnection, sinkConnection, batchSize, checkpointIntervalSec, backpressureBuffer, retryMaxAttempts, retryInitialMs, retryMaxMs, dlqEnabled, template.id, template.sample, template.hideSinkTable, tableMappingText, restartPolicyText, specBase]);

  useEffect(() => {
    refreshConnections();
    const timer = window.setInterval(refreshConnections, 3000);
    return () => window.clearInterval(timer);
  }, [refreshConnections]);

  useEffect(() => {
    writeStepToHash(step);
  }, [step]);

  useEffect(() => {
    const frame = window.requestAnimationFrame(() => scrollStepIntoView(step));
    return () => window.cancelAnimationFrame(frame);
  }, [step, scrollStepIntoView]);

  useEffect(() => {
    if (initialStep && WIZARD_STEPS.some((s) => s.id === initialStep)) {
      setStep(initialStep as WizardStepId);
    }
  }, [initialStep]);

  // UI-A.2: never persist secret values in the local draft. Fields flagged
  // secret in the current source/sink descriptors are replaced by a sentinel;
  // restoring keeps them blank with a visible "re-enter secret" hint.
  const secretFieldNames = useMemo(() => {
    const names = new Set<string>();
    const collect = (fields: unknown) => {
      (Array.isArray(fields) ? fields : []).forEach((f) => {
        if (f && typeof f === 'object' && (f as PluginSchemaField).secret) {
          names.add((f as PluginSchemaField).name);
        }
      });
    };
    collect(schema?.data?.sources?.[sourceType]);
    collect(schema?.data?.sinks?.[sinkType]);
    Object.keys(schema?.data?.transforms || {}).forEach((type) => collect(schema?.data?.transforms?.[type]));
    return names;
  }, [schema?.data, sourceType, sinkType]);

  const scrubSecrets = useCallback(
    (text: string, yamlMode = false): { text: string; scrubbed: string[] } => {
      const scrubbed: string[] = [];
      if (!text.trim()) return { text, scrubbed };
      if (yamlMode) {
        // YAML view: line-level key scrub for known secret field names.
        const out = text
          .split('\n')
          .map((line) => {
            const m = line.match(/^\s*([A-Za-z0-9_]+):\s*(.+)$/);
            if (m && secretFieldNames.has(m[1]) && !m[2].includes(WIZARD_SECRET_SENTINEL) && !isWizardSecretReference(m[2].replace(/^['"]|['"]$/g, ''))) {
              scrubbed.push(m[1]);
              return line.replace(/^(\s*[A-Za-z0-9_]+:)\s*.+$/, `$1 ${WIZARD_SECRET_SENTINEL}`);
            }
            return line;
          })
          .join('\n');
        return { text: out, scrubbed };
      }
      try {
        const parsed = JSON.parse(text);
        const walk = (node: unknown): unknown => {
          if (Array.isArray(node)) return node.map(walk);
          if (node && typeof node === 'object') {
            const out: Record<string, unknown> = {};
            for (const [k, v] of Object.entries(node as Record<string, unknown>)) {
              if (secretFieldNames.has(k) && typeof v === 'string' && v !== '' && v !== WIZARD_SECRET_SENTINEL && !isWizardSecretReference(v)) {
                scrubbed.push(k);
                out[k] = WIZARD_SECRET_SENTINEL;
              } else {
                out[k] = walk(v);
              }
            }
            return out;
          }
          return node;
        };
        return { text: JSON.stringify(walk(parsed), null, 2), scrubbed };
      } catch {
        return { text, scrubbed }; // unparseable text is saved verbatim (already blocks create)
      }
    },
    [secretFieldNames],
  );

  // Auto-save draft (secrets scrubbed)
  useEffect(() => {
    const sourceScrub = scrubSecrets(sourceConfigText);
    const sinkScrub = scrubSecrets(sinkConfigText);
    const transformScrub = scrubSecrets(transformsText);
    const draft = {
      templateId,
      specBase: scrubWizardSpec(specBase, secretFieldNames),
      sinkKeysEdited,
      sinkRoutingEdited,
      runtimeTouched,
      name,
      sourceType,
      sinkType,
      sourceConfigText: sourceScrub.text,
      sinkConfigText: sinkScrub.text,
      transformsText: transformScrub.text,
      // yamlText mirrors the configs (incl. passwords) — scrub its YAML form.
      yamlText: scrubSecrets(yamlText, true).text,
      sampleText,
      tableMappingText,
      sourceConnection,
      sinkConnection,
      batchSize,
      checkpointIntervalSec,
      // UI-B.2 (P1-10): runtime knobs persist too (plain numbers, no secrets).
      retryMaxAttempts,
      retryInitialMs,
      retryMaxMs,
      backpressureBuffer,
      // UI-G.2: plain JSON text, no secrets — safe to persist in the draft.
      restartPolicyText,
      dlqEnabled,
      step,
    };
    try {
      localStorage.setItem(WIZARD_DRAFT_KEY, JSON.stringify(draft));
      setDraftSavedAt(new Date().toISOString());
    } catch {
      /* ignore quota */
    }
  }, [
    templateId,
    specBase,
    sinkKeysEdited,
    sinkRoutingEdited,
    runtimeTouched,
    name,
    sourceType,
    sinkType,
    sourceConfigText,
    sinkConfigText,
    transformsText,
    sampleText,
    yamlText,
    tableMappingText,
    sourceConnection,
    sinkConnection,
    batchSize,
    checkpointIntervalSec,
    retryMaxAttempts,
    retryInitialMs,
    retryMaxMs,
    backpressureBuffer,
    restartPolicyText,
    dlqEnabled,
    step,
    scrubSecrets,
    secretFieldNames,
  ]);

  // UI-A.2: draft restore swaps sentinel values back to blanks so the user
  // re-enters secrets instead of silently resurrecting scrubbed credentials.
  const [restoredSecretHint, setRestoredSecretHint] = useState(false);
  useEffect(() => {
    if (!restored) return;
    const containsSentinel = (text?: string) =>
      typeof text === 'string' && text.includes(WIZARD_SECRET_SENTINEL);
    if (
      containsSentinel(restored.sourceConfigText) ||
      containsSentinel(restored.sinkConfigText) ||
      containsSentinel(restored.transformsText)
    ) {
      setRestoredSecretHint(true);
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  // UI-A.2 (P1-7): switching templates destroys everything the user typed
  // (configs, connections, runtime params). Confirm first when dirty.
  const [pendingTemplateId, setPendingTemplateId] = useState<string | null>(null);
  const draftDirtyVsTemplate = useMemo(() => {
    // Heuristic: the draft is considered dirty once any structured field was
    // touched after mount. Track via a lightweight touched flag set by edits.
    return wizardTouched;
  }, [wizardTouched]);

  const requestTemplate = (nextId: string) => {
    if (nextId === templateId) return;
    if (draftDirtyVsTemplate) {
      setPendingTemplateId(nextId);
      return;
    }
    applyTemplate(nextId);
  };

  const applyTemplate = (nextId: string) => {
    const nextTemplate = WIZARD_TEMPLATES.find((tpl) => tpl.id === nextId) || WIZARD_TEMPLATES[0];
    const nextSource = nextTemplate.sourceTypes[0];
    const nextSink = nextTemplate.sinkTypes[0];
    setTemplateId(nextId);
    setSpecBase(null);
    setSinkKeysEdited(false);
    setSinkRoutingEdited(false);
    setSourceMultiOpen(false);
    setSourceType(nextSource);
    setSinkType(nextSink);
    setSourceConfigText(prettyJSON(seedSourceConfig(nextSource)));
    setSinkConfigText(prettyJSON(seedSinkConfig(nextSink)));
    setSourceConnection('');
    setSinkConnection('');
    setSourceContext(null);
    setSinkContext(null);
    setBatchSize(100);
    setCheckpointIntervalSec(1);
    setDlqEnabled(true);
    setTransformsText(prettyJSON(nextTemplate.transforms));
    setSampleText(prettyJSON(nextTemplate.sample));
    setTableMappingText(nextTemplate.tableMapping ? prettyJSON(nextTemplate.tableMapping) : '');
    setName(`ui-wizard-${nextTemplate.id}`);
    setSourceJsonOpen(false);
    setSinkJsonOpen(false);
    setTransformJsonOpen(false);
    setSourceMoreOpen(false);
    setSinkMoreOpen(false);
    setTransformMoreOpen(false);
    setSafetyMoreOpen(false);
    setResult(null);
    setDryRunResult(null);
    setStageDryRunResult(null);
  };

  const stepIndex = WIZARD_STEPS.findIndex((s) => s.id === step);
  const stepProgress = t('wizard.progressCurrent')
    .replace('{current}', String(stepIndex + 1))
    .replace('{total}', String(WIZARD_STEPS.length))
    .replace('{step}', t(WIZARD_STEPS[stepIndex].labelKey));
  const goNext = () => {
    if (configBlocked) return; // invalid JSON blocks progression (UI-A.1)
    if (stepIndex < WIZARD_STEPS.length - 1) setStep(WIZARD_STEPS[stepIndex + 1].id);
  };
  const goBack = () => {
    if (stepIndex > 0) setStep(WIZARD_STEPS[stepIndex - 1].id);
  };
  const saveDraftAndExit = () => {
    onClose();
  };
  const clearDraft = () => {
    try {
      localStorage.removeItem(WIZARD_DRAFT_KEY);
    } catch {
      /* ignore */
    }
  };

  // UI-A.2 (P1-9): recommendations display only — they never overwrite values
  // the user has explicitly edited. Apply happens via the Apply button.
  const [startDespiteWarnings, setStartDespiteWarnings] = useState(false);

  const currentYaml = useRef(yamlText);
  currentYaml.current = yamlText;
  const validationRequest = useRef(0);
  const validating = useRef(false);
  useEffect(() => {
    setResult(null);
    setError('');
    setErrorDetails(null);
    setStartDespiteWarnings(false);
  }, [yamlText]);

  useEffect(() => {
    if (yamlDirty) return; // YAML edits are authoritative until applied/discarded
    setYamlText(YAML.stringify(buildSpec()));
  }, [buildSpec, yamlDirty]);

  const loadConnectionContext = useCallback(async (name: string, target: 'source' | 'sink') => {
    if (!name) {
      if (target === 'source') setSourceContext(null);
      if (target === 'sink') setSinkContext(null);
      return;
    }
    const data = await api<ConnectionContext>(`/api/v2/connections/${encodeURIComponent(name)}/context`);
    if (target === 'source') {
      if (data.connection?.type) setSourceType(data.connection.type);
      const introDb = String((data.connection?.config as Record<string, unknown>)?.database || data.introspection?.databases?.[0] || '');
      setCurrentDatabase(introDb || String(((data.introspection?.tables || [])[0]?.database) || ''));
      setSourceConfigText((previous: string) => prettyJSON(sourceConnectionConfig(
        seedBehaviorConfig('source', data.connection?.type || sourceType),
        data.connection?.type === sourceType ? parseJSONObject(previous) : {},
        filterFieldsByScope((schema?.data?.sources?.[data.connection?.type || sourceType] || []) as PluginSchemaField[], 'connection').map((field) => field.name),
      )));
      const firstSample = data.introspection?.sample?.[0];
      if (firstSample && !restored && !wizardTouched) setSampleText(prettyJSON(firstSample));
      if (!runtimeTouched) {
        setBatchSize(recommendationNumber(data.recommendations, 'batch_size', batchSize));
        setCheckpointIntervalSec(recommendationNumber(data.recommendations, 'checkpoint_interval_sec', checkpointIntervalSec));
      }
      setSourceContext(data);
    } else {
      if (data.connection?.type) setSinkType(data.connection.type);
      setSinkDatabase(String((data.connection?.config as Record<string, unknown>)?.database || data.introspection?.databases?.[0] || ''));
      setSinkConfigText((previous: string) => prettyJSON(connectionBehaviorConfig(
        seedBehaviorConfig('sink', data.connection?.type || sinkType),
        data.connection?.type === sinkType ? parseJSONObject(previous) : {},
        filterFieldsByScope((schema?.data?.sinks?.[data.connection?.type || sinkType] || []) as PluginSchemaField[], 'connection').map((field) => field.name),
      )));
      setSinkContext(data);
    }
  }, [batchSize, checkpointIntervalSec, seedBehaviorConfig, sourceType, sinkType, runtimeTouched, schema?.data, restored, wizardTouched]);

  const selectSourceConnection = async (connName: string) => {
    setSourceConnection(connName);
    setResult(null);
    clearError();
    try {
      await loadConnectionContext(connName, 'source');
    } catch (e) {
      setSourceContext({ introspection: { ok: false, error: e instanceof Error ? e.message : String(e) } });
    }
  };

  const selectSinkConnection = async (connName: string) => {
    setSinkConnection(connName);
    setResult(null);
    clearError();
    try {
      await loadConnectionContext(connName, 'sink');
    } catch (e) {
      setSinkContext({ introspection: { ok: false, error: e instanceof Error ? e.message : String(e) } });
    }
  };

  // Reload metadata for an existing draft without re-seeding its edited spec.
  useEffect(() => {
    if (!restored) return;
    let cancelled = false;
    const load = async (target: 'source' | 'sink', connection: string) => {
      if (!connection) return;
      try {
        const data = await api<ConnectionContext>(`/api/v2/connections/${encodeURIComponent(connection)}/context`);
        if (cancelled) return;
        if (target === 'source') {
          setSourceContext(data);
          setCurrentDatabase(String(parseJSONObject(restored.sourceConfigText || '{}').database || data.connection?.config?.database || data.introspection?.databases?.[0] || ''));
        } else {
          setSinkContext(data);
          setSinkDatabase(String(parseJSONObject(restored.sinkConfigText || '{}').database || data.connection?.config?.database || data.introspection?.databases?.[0] || ''));
        }
      } catch (error) {
        if (cancelled) return;
        const context = { introspection: { ok: false, error: apiErrorSummary(error) } };
        if (target === 'source') setSourceContext(context);
        else setSinkContext(context);
      }
    };
    void load('source', restored.sourceConnection || '');
    void load('sink', restored.sinkConnection || '');
    return () => { cancelled = true; };
  }, [restored]);

  const validate = async (throwOnInvalid = false) => {
    if (validating.current) return undefined;
    validating.current = true;
    const request = ++validationRequest.current;
    const checkedYaml = yamlText;
    const isCurrent = () => request === validationRequest.current && checkedYaml === currentYaml.current;
    if (!submitting.current) setBusy('validate'); clearError(); setResult(null);
    let reported = false;
    if (wizardBlocked) {
      // UI-A.1: never post a spec whose JSON/YAML text failed to parse.
      const detail = !sourceConfigParse.ok ? `source config: ${sourceConfigParse.error}`
        : !sinkConfigParse.ok ? `sink config: ${sinkConfigParse.error}`
        : !transformsParse.ok ? `transforms: ${transformsParse.error}`
        : !tableMappingParse.ok ? `table mapping: ${tableMappingParse.error}`
        : !sampleParse.ok ? `sample: ${sampleParse.error}`
        : `YAML: ${yamlParse.error}`;
      reportError(new Error(`Invalid configuration text (${detail})`), 'Validation blocked');
      if (!submitting.current) setBusy('');
      validating.current = false;
      if (throwOnInvalid) throw new Error('invalid configuration text');
      return undefined;
    }
    try {
      const spec = YAML.parse(yamlText);
      if (!spec || typeof spec !== 'object' || Array.isArray(spec)) throw new Error('Pipeline YAML must be an object');
      const data = await api<ValidateResult>('/api/v2/specs/validate', {
        method: 'POST',
        body: JSON.stringify({ spec }),
      });
      if (!isCurrent()) {
        if (throwOnInvalid) throw new Error(t('wizard.checkChanged'));
        return undefined;
      }
      setResult(data);
      if (data.valid === false) {
        const details = reportError(data, 'Preflight failed');
        reported = true;
        if (throwOnInvalid) throw Object.assign(new Error(details.summary), { payload: data });
      }
      return data;
    } catch (e) {
      if (!isCurrent()) {
        if (throwOnInvalid) throw Object.assign(new Error(t('wizard.checkChanged')), { cause: e });
        return undefined;
      }
      const payload = apiErrorPayload(e);
      if (payload) setResult(payload as ValidateResult);
      if (!reported) reportError(e, 'Validation failed');
      throw e;
    } finally {
      validating.current = false;
      if (!submitting.current) setBusy('');
    }
  };

  const dryRun = async () => {
    setBusy('dry-run'); clearError(); setDryRunResult(null); setStageDryRunResult(null);
    try {
      const data = await api('/api/v2/transforms/dry-run', {
        method: 'POST',
        body: JSON.stringify({ transforms: parseJSONText(transformsText, []), record: parseJSONText(sampleText, template.sample) }),
      });
      setDryRunResult(data);
    } catch (e) {
      reportError(e, 'Transform dry-run failed');
    } finally {
      setBusy('');
    }
  };

  // UI-A.2 (P0-9): a "valid" spec whose source/sink cannot be reached is NOT
  // ready to start. Surface this explicitly instead of "Preflight passed".
  const reachabilityWarnings = useMemo(() => {
    const issues = [...(result?.preflight?.issues || []), ...(result?.field_issues || [])];
    return issues.filter(
      (issue) =>
        (issue.level === 'warning' || issue.level === 'error') &&
        /reachable|connect|refused|ping/i.test(`${issue.check || ''} ${issue.message || ''}`),
    );
  }, [result]);
  const validatedNotReady = result?.valid !== false && result != null && reachabilityWarnings.length > 0;

  const createPipeline = async (start: boolean) => {
    if (submitting.current || busy) return;
    submitting.current = true;
    setBusy('create'); clearError();
    try {
      // Read again so malformed/inaccessible stored identity cannot silently
      // become a fresh submission. Persist synchronously before any request.
      const pending = prepareSubmission(localStorage, start);
      setPendingSubmission(pending);
      const saved = await runSubmission({
        request: api,
        pending,
        onStage: setSubmissionStage,
        onSaved: setSavedSubmission,
        getSpec: async () => {
          const checked = await validate(true);
          if (!checked || checked.valid === false) throw new Error('Fix the highlighted configuration before submitting.');
          return YAML.parse(yamlText);
        },
      });
      localStorage.removeItem(SUBMISSION_STORAGE_KEY);
      setPendingSubmission(null);
      clearDraft();
      onCreated(saved.id, saved.name || savedSubmission?.name || name);
    } catch (e) {
      try { readPendingSubmission(localStorage); } catch { setSubmissionIdentityError(true); }
      reportError(e, t('wizard.submissionRecoveryFailed'));
    } finally {
      submitting.current = false;
      setBusy('');
      setSubmissionStage('');
    }
  };

  const createAndStart = () => createPipeline(true);

  const syncFromYaml = () => {
    try {
      const spec = YAML.parse(yamlText);
      if (!spec || typeof spec !== 'object' || Array.isArray(spec)) throw new Error('Pipeline YAML must be an object');
      setSpecBase(spec);
      setSinkKeysEdited(true);
      setSinkRoutingEdited(true);
      setRuntimeTouched(true);
      setName(spec.name || name);
      if (spec.source?.type) {
        setSourceType(spec.source.type);
        setSourceConnection(spec.source.connection_ref || spec.source.connection || '');
        if (!spec.source.connection_ref && !spec.source.connection) setSourceContext(null);
        setSourceConfigText(prettyJSON(spec.source.config || {}));
      }
      if (spec.sink?.type) {
        setSinkType(spec.sink.type);
        setSinkConnection(spec.sink.connection_ref || spec.sink.connection || '');
        if (!spec.sink.connection_ref && !spec.sink.connection) setSinkContext(null);
        setSinkConfigText(prettyJSON(spec.sink.config || {}));
      }
      if (typeof spec.batch_size === 'number') setBatchSize(spec.batch_size);
      if (typeof spec.checkpoint_interval_sec === 'number') setCheckpointIntervalSec(spec.checkpoint_interval_sec);
      if (typeof spec.backpressure_buffer === 'number') setBackpressureBuffer(spec.backpressure_buffer);
      if (typeof spec.retry?.max_attempts === 'number') setRetryMaxAttempts(spec.retry.max_attempts);
      if (typeof spec.retry?.initial_interval_ms === 'number') setRetryInitialMs(spec.retry.initial_interval_ms);
      if (typeof spec.retry?.max_interval_ms === 'number') setRetryMaxMs(spec.retry.max_interval_ms);
      setTableMappingText(spec.table_mapping ? prettyJSON(spec.table_mapping) : '');
      // UI-G.2: preserve restart_policy across the YAML→form→submit path.
      // An absent or null field clears the local draft (matching the YAML),
      // while any object is kept verbatim so values survive byte-for-byte.
      if (spec.restart_policy && typeof spec.restart_policy === 'object') {
        setRestartPolicyText(prettyJSON(spec.restart_policy));
      } else {
        setRestartPolicyText('');
      }
      if (typeof spec.dlq?.enable === 'boolean') setDlqEnabled(spec.dlq.enable);
      setTransformsText(prettyJSON(spec.transforms || []));
      setYamlDirty(false); // form is canonical again after applying YAML
      clearError();
    } catch (e) {
      reportError(e, 'YAML sync failed');
    }
  };

  // UI-A.1: discard hand-edited YAML and regenerate from the (frozen) form.
  const discardYamlEdits = () => {
    setYamlDirty(false);
    setYamlText(YAML.stringify(buildSpec()));
    clearError();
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

  const applyPreflightRecommendation = (rec: { path: string; value: unknown; reason: string; safety?: string }) => {
    try {
      const spec = (YAML.parse(yamlText) || buildSpec()) as Record<string, unknown>;
      setValueAtPath(spec, rec.path, rec.value);
      if (rec.path.startsWith('source.config.')) {
        const next = parseJSONObject(sourceConfigText);
        setValueAtPath(next, rec.path.replace('source.config.', ''), rec.value);
        setSourceConfigText(prettyJSON(next));
      }
      if (rec.path.startsWith('sink.config.')) {
        const next = parseJSONObject(sinkConfigText);
        setValueAtPath(next, rec.path.replace('sink.config.', ''), rec.value);
        setSinkConfigText(prettyJSON(next));
      }
      if (rec.path === 'transforms') {
        setTransformsText(prettyJSON(Array.isArray(rec.value) ? rec.value : []));
      }
      if (rec.path === 'batch_size' && typeof rec.value === 'number') {
        setBatchSize(rec.value);
      }
      if (rec.path === 'checkpoint_interval_sec' && typeof rec.value === 'number') {
        setCheckpointIntervalSec(rec.value);
      }
      if (rec.path === 'dlq.enable' && typeof rec.value === 'boolean') {
        setDlqEnabled(rec.value);
      }
      setYamlText(YAML.stringify(spec));
      setResult(null);
      clearError();
    } catch (e) {
      reportError(e, 'Recommendation could not be applied');
    }
  };

  const configPathForConnectionRecommendation = (title: string, rec: ConnectionRecommendation): string | null => {
    if (rec.value === 'review' || rec.value === '') return null;
    const scope = title.toLowerCase() === 'sink' ? 'sink' : 'source';
    const scopedPrefix = `${scope}.config.`;
    if (rec.field.startsWith(scopedPrefix)) return rec.field.slice(scopedPrefix.length);
    if (scope === 'source' && !rec.field.includes('.') && !['batch_size', 'checkpoint_interval_sec'].includes(rec.field)) {
      return rec.field;
    }
    return null;
  };

  const canApplyConnectionRecommendation = (title: string, rec: ConnectionRecommendation): boolean => {
    if (configPathForConnectionRecommendation(title, rec)) return true;
    return title.toLowerCase() === 'source' && ['batch_size', 'checkpoint_interval_sec'].includes(rec.field) && typeof rec.value === 'number';
  };

  const applyConnectionRecommendation = (title: string, rec: ConnectionRecommendation) => {
    const configPath = configPathForConnectionRecommendation(title, rec);
    const scope = title.toLowerCase() === 'sink' ? 'sink' : 'source';
    if (!configPath) {
      if (scope === 'source' && rec.field === 'batch_size' && typeof rec.value === 'number') {
        setBatchSize(rec.value);
        setResult(null);
        clearError();
      }
      if (scope === 'source' && rec.field === 'checkpoint_interval_sec' && typeof rec.value === 'number') {
        setCheckpointIntervalSec(rec.value);
        setResult(null);
        clearError();
      }
      return;
    }
    const next = title.toLowerCase() === 'sink' ? parseJSONObject(sinkConfigText) : parseJSONObject(sourceConfigText);
    setValueAtPath(next, configPath, rec.value);
    try {
      const spec = (YAML.parse(yamlText) || buildSpec()) as Record<string, unknown>;
      const endpoint = (spec[scope] && typeof spec[scope] === 'object' ? spec[scope] : {}) as Record<string, unknown>;
      const endpointConfig = (endpoint.config && typeof endpoint.config === 'object' && !Array.isArray(endpoint.config) ? endpoint.config : {}) as Record<string, unknown>;
      setValueAtPath(endpointConfig, configPath, rec.value);
      endpoint.config = endpointConfig;
      spec[scope] = endpoint;
      setYamlText(YAML.stringify(spec));
    } catch {
      // The form state below remains authoritative if the YAML editor is temporarily invalid.
    }
    if (scope === 'sink') {
      setSinkConfigText(prettyJSON(next));
    } else {
      setSourceConfigText(prettyJSON(next));
    }
    setResult(null);
    clearError();
  };

  const renderConfigEditor = (
    title: string,
    fields: PluginSchemaField[],
    config: Record<string, unknown>,
    configText: string,
    setConfigText: (text: string) => void,
    jsonOpen: boolean,
    setJsonOpen: (open: boolean) => void,
    testId: string,
    opts?: {
      moreOpen?: boolean;
      setMoreOpen?: (open: boolean) => void;
      hiddenCount?: number;
      essential?: PluginSchemaField[];
      connectionSelected?: boolean;
      fieldIssues?: Record<string, ConfigFieldIssue[]>;
      fieldPathPrefix?: string;
      jsonError?: string;
    },
  ) => {
    const showAll = !!opts?.moreOpen || !opts?.essential;
    const issueFields = fields.filter((field) => (opts?.fieldIssues?.[field.name] || []).length > 0);
    const compactFields = Array.from(new Map([...(opts?.essential || fields), ...issueFields].map((field) => [field.name, field])).values());
    const visibleFields = showAll ? fields : compactFields;
    const hidden = Math.max(0, fields.length - visibleFields.length);
    return (
      <div className="rounded-lg border border-border bg-card p-3" data-testid={testId}>
        <div className="mb-2 flex flex-wrap items-center justify-between gap-2">
          <div className="text-xs font-semibold text-slate-600">{title}</div>
          <div className="flex flex-wrap gap-1">
            {opts?.setMoreOpen && hidden > 0 && (
              <Button
                variant="secondary"
                size="sm"
                className="text-[11px]"
                data-testid={`${testId}-more`}
                onClick={() => opts.setMoreOpen?.(!opts.moreOpen)}
              >
                {opts.moreOpen ? t('wizard.hideOptions') : `${t('wizard.moreOptions')} (${hidden})`}
              </Button>
            )}
            <Button variant="secondary" size="sm" className="text-[11px]" onClick={() => setJsonOpen(!jsonOpen)}>
              {jsonOpen ? 'Hide JSON' : 'JSON'}
            </Button>
          </div>
        </div>
        {opts?.connectionSelected ? (
          <div className="mb-2 text-[11px] text-emerald-700" data-testid={`${testId}-scope-hint`}>
            {t('field.behaviorOnlyHint')}
          </div>
        ) : (
          <div className="mb-2 text-[11px] text-muted-foreground" data-testid={`${testId}-scope-hint`}>
            {t('wizard.inlineFallback')}
          </div>
        )}
        {yamlDirty && (
          <div className="mb-2 rounded border border-amber-200 bg-amber-50 px-2 py-1 text-[11px] text-amber-800 dark:border-amber-900 dark:bg-amber-950/30 dark:text-amber-300">
            {t('wizard.formFrozenHint')}
          </div>
        )}
        <ConfigForm
          fields={visibleFields}
          config={config}
          onChange={yamlDirty ? () => {} : (next) => setConfigText(prettyJSON(next))}
          t={t}
          fieldIssues={opts?.fieldIssues}
          emptyText={opts?.connectionSelected ? t('wizard.connectionFirst') : undefined}
          fieldPathPrefix={opts?.fieldPathPrefix}
        />
        {jsonOpen && (
          <>
            <Textarea data-testid={`${testId}-json`} className="mt-3 min-h-28 font-mono text-xs" value={configText} onChange={(e) => { setWizardTouched(true); setConfigText(e.target.value); }} />
            {opts?.jsonError && (
              <div data-testid="wizard-json-parse-error" className="mt-1 rounded border border-rose-300 bg-rose-50 px-2 py-1 font-mono text-[11px] text-rose-700 dark:border-rose-900 dark:bg-rose-950/30 dark:text-rose-300">
                {opts.jsonError}
              </div>
            )}
          </>
        )}
      </div>
    );
  };

  const renderConnectionContext = (title: 'Source' | 'Sink', ctx: ConnectionContext | null) => {
    if (!ctx) return null;
    const intro = ctx.introspection;
    const ok = intro?.ok !== false;
    const name = ctx.connection?.name || 'connection';
    const status = intro?.status || ctx.connection?.last_status || 'ready';
    const recCount = ctx.recommendations?.length || 0;
    const isSource = title === 'Source';
    const introDatabases = intro?.databases || [];
    const currentCfg = parseJSONText(isSource ? sourceConfigText : sinkConfigText, {}) as Record<string, unknown>;
    const selectedDatabase = isSource ? String(currentCfg.database || currentDatabase) : sinkDatabase;
    const introTables = tablesForDatabase(intro?.tables, selectedDatabase);
    const introTopics = intro?.topics || [];
    const pickedTables = selectedSnapshotTables(currentCfg);
    const supportsMultiPick = isSource && sourceType === 'mysql_snapshot_cdc' && template.id === 'database-sync';
    const multiPick = supportsMultiPick && (sourceMultiOpen || pickedTables.length > 1);
    const supportsDbTable = isSource
      ? ['mysql_batch', 'mysql_cdc', 'mysql_snapshot_cdc', 'postgres_cdc'].includes(sourceType)
      : ['mysql', 'postgres', 'postgresql', 'clickhouse', 'doris'].includes(sinkType);
    const isKafka = (isSource ? sourceType : sinkType) === 'kafka';
    const cfgTable = String(currentCfg.table || currentCfg.tables || '');
    const selectedTableMeta = introTables.find((tb) => tb.name === cfgTable);
    const applyPick = (patch: Record<string, unknown>) => {
      if (isSource) setSourceConfigText(mergeConfigText(sourceConfigText, patch));
      else setSinkConfigText(mergeConfigText(sinkConfigText, patch));
      setWizardTouched(true);
    };
    return (
      <div
        className={`mb-2 rounded-lg border px-3 py-2 text-xs ${ok ? 'border-primary/20 bg-accent/50' : 'border-rose-200 bg-rose-50'}`}
        data-testid={`${title.toLowerCase()}-context`}
      >
        <div className="flex flex-wrap items-center justify-between gap-2">
          <div className="font-medium text-slate-700">
            {title}: {name}
            {ctx.connection?.type ? ` · ${ctx.connection.type}` : ''}
          </div>
          <ToneBadge tone={ok ? 'blue' : 'rose'}>{status}</ToneBadge>
        </div>
        {intro?.error && <div className="mt-1 text-rose-700">{intro.error}</div>}
        {ctx.connection?.name && <div className="mt-2 flex gap-3">
          <a data-testid={`${title.toLowerCase()}-repair-connection`} href={routeToHash({ page: 'connections', context: { connectionName: ctx.connection.name } })} target="_blank" rel="noopener noreferrer" className="underline">{t('wizard.repairConnection')}</a>
          <Button variant="link" size="sm" disabled={Boolean(busy)} data-testid={`${title.toLowerCase()}-refresh-context`} onClick={async () => {
            setResult(null); setStartDespiteWarnings(false); clearError();
            try {
              const data = await api<ConnectionContext>(`/api/v2/connections/${encodeURIComponent(ctx.connection!.name!)}/context`);
              if (title === 'Source') setSourceContext(data); else setSinkContext(data);
            } catch (e) { reportError(e, t('wizard.checkChanged')); }
          }}>{t('wizard.refreshContext')}</Button>
        </div>}
        {(intro?.warnings || []).slice(0, 2).map((w, i) => (
          <div key={i} className="mt-1 text-amber-700">⚠ {w}</div>
        ))}
        {ok && supportsDbTable && introTables.length >= 0 && (
          <div className="mt-2 grid gap-2 sm:grid-cols-2" data-testid={`${title.toLowerCase()}-introspection-picker`}>
            {introDatabases.length > 0 && (
              <div>
                <label className="mb-1 block text-[10px] font-medium uppercase tracking-wide text-muted-foreground">
                  {t('wizard.introDatabase')}
                </label>
                <select
                  data-testid={`${title.toLowerCase()}-intro-database`}
                  className={wizardSelectClass}
                  value={selectedDatabase}
                  onChange={(e) => {
                    const db = e.target.value;
                    if (isSource) setCurrentDatabase(db);
                    else setSinkDatabase(db);
                    if (supportsMultiPick && db !== selectedDatabase) {
                      const next = snapshotTablesConfig(currentCfg, []);
                      const keys = { ...(next.pk_columns as Record<string, unknown>) };
                      for (const table of pickedTables) delete keys[table];
                      setSourceConfigText(prettyJSON({ ...next, database: db, pk_columns: keys }));
                      setWizardTouched(true);
                    } else if (db !== selectedDatabase) applyPick(db ? { database: db } : {});
                  }}
                >
                  <option value="">— {t('wizard.introPickDatabase')} —</option>
                  {introDatabases.map((db) => (
                    <option key={db} value={db}>{db}</option>
                  ))}
                </select>
              </div>
            )}
            <div>
              <label className="mb-1 block text-[10px] font-medium uppercase tracking-wide text-muted-foreground">
                {t('wizard.introTable')}
              </label>
              {!multiPick && <select
                data-testid={`${title.toLowerCase()}-intro-table`}
                className={wizardSelectClass}
                value={cfgTable}
                onChange={(e) => {
                  const tb = e.target.value;
                  const meta = introTables.find((x) => x.name === tb);
                  if (isSource && sourceType === 'mysql_snapshot_cdc' && !template.hideSinkTable) {
                    applyPick(snapshotTableConfig(currentCfg, tb, meta?.primary_key || []));
                    if (template.id === 'database-sync' && !sinkKeysEdited) {
                      setSinkConfigText(mergeConfigText(sinkConfigText, { pk_columns: meta?.primary_key || [] }));
                    }
                  } else {
                    const patch: Record<string, unknown> = { table: tb };
                    if (isSource && sourceType === 'mysql_batch' && meta?.primary_key?.length === 1) patch.pk_column = meta.primary_key[0];
                    applyPick(patch);
                  }
                }}
              >
                <option value="">— {t('wizard.introPickTable')} —</option>
                {introTables.map((tb) => (
                  <option key={tb.name} value={tb.name}>
                    {tb.name}{tb.primary_key?.length ? ` · PK: ${tb.primary_key.join(',')}` : ''}
                  </option>
                ))}
              </select>}
              {supportsMultiPick && (
                <Button variant="outline" size="sm" className="mt-2" data-testid="source-multi-picker-toggle"
                  disabled={multiPick && pickedTables.length > 1}
                  onClick={() => setSourceMultiOpen(!multiPick)}>
                  {t(multiPick ? 'wizard.singleTablePick' : 'wizard.multipleTablePick')}
                </Button>
              )}
            </div>
            {multiPick && (
              <fieldset className="space-y-2 sm:col-span-2" data-testid="source-multi-table-picker">
                <legend className="mb-2 font-medium">{t('wizard.selectedTables')} ({pickedTables.length})</legend>
                <p className="text-muted-foreground">{t('wizard.multiTablePickHint')}</p>
                <div className="max-h-64 overflow-y-auto rounded border divide-y">
                  {introTables.map((table) => (
                    <label key={table.name} className="flex items-center gap-3 px-3 py-2">
                      <input type="checkbox" data-testid={`source-multi-table-${table.name}`} checked={pickedTables.includes(table.name)}
                        onChange={(event) => {
                          const names = event.target.checked ? [...pickedTables, table.name] : pickedTables.filter((name) => name !== table.name);
                          const selected = names.map((name) => introTables.find((item) => item.name === name) || { name });
                          setSourceConfigText(prettyJSON(snapshotTablesConfig(currentCfg, selected)));
                          if (sinkType === 'clickhouse' && names.length > 1) {
                            setSinkConfigText(prettyJSON(multiTableClickHouseConfig(parseJSONObject(sinkConfigText), sinkRoutingEdited || Boolean(tableMappingText), sinkKeysEdited)));
                          } else if (names.length === 1 && !sinkKeysEdited) {
                            setSinkConfigText(mergeConfigText(sinkConfigText, { pk_columns: selected[0].primary_key || [] }));
                          }
                          setWizardTouched(true);
                          setResult(null);
                        }} />
                      <span className="flex-1">{table.name}</span>
                      <span className={table.primary_key?.length ? 'text-muted-foreground' : 'text-amber-700'}>
                        {table.primary_key?.length ? `PK: ${table.primary_key.join(', ')}` : t('wizard.tableNoKey')}
                      </span>
                    </label>
                  ))}
                </div>
                {pickedTables.some((name) => !introTables.some((table) => table.name === name)) && (
                  <p className="text-amber-700">{t('wizard.unlistedSelectedTables')}: {pickedTables.filter((name) => !introTables.some((table) => table.name === name)).join(', ')}</p>
                )}
              </fieldset>
            )}
          </div>
        )}
        {ok && isKafka && introTopics.length > 0 && (
          <div className="mt-2" data-testid={`${title.toLowerCase()}-introspection-picker`}>
            <label className="mb-1 block text-[10px] font-medium uppercase tracking-wide text-muted-foreground">
              {t('wizard.introTopic')}
            </label>
            <select
              data-testid={`${title.toLowerCase()}-intro-topic`}
              className={wizardSelectClass}
              value={String(currentCfg.topic || '')}
              onChange={(e) => applyPick({ topic: e.target.value })}
            >
              <option value="">— {t('wizard.introPickTopic')} —</option>
              {introTopics.map((tp) => (
                <option key={tp.name} value={tp.name}>
                  {tp.name}{tp.partitions?.length ? ` · ${tp.partitions.length}p` : ''}
                </option>
              ))}
            </select>
          </div>
        )}
        {ok && !supportsDbTable && !isKafka && (intro?.targets || []).length > 0 ? (
          <div className="mt-2 grid gap-1 text-[10px] text-slate-600" data-testid={`${title.toLowerCase()}-intro-targets`}>
            {intro!.targets!.slice(0, 2).map((tg, i) => (
              <div key={i} className="flex flex-wrap items-center gap-1">
                <span className="rounded border border-slate-200 bg-white/80 px-1.5 py-0.5 uppercase tracking-wide">{tg.kind}</span>
                <span className="font-mono">{tg.location}</span>
                {tg.prefix ? <span>· prefix <span className="font-mono">{tg.prefix}</span></span> : null}
                <span className={tg.exists ? 'text-emerald-600' : 'text-amber-600'}>
                  {tg.exists ? '✓ exists' : '⚠ missing'}
                </span>
                <span className={tg.writable ? 'text-emerald-600' : 'text-rose-600'}>
                  {tg.writable ? '✓ writable' : '✗ not writable'}
                </span>
              </div>
            ))}
          </div>
        ) : null}
        {ok && selectedTableMeta?.columns?.length ? (
          <div className="mt-2 flex flex-wrap gap-1" data-testid={`${title.toLowerCase()}-intro-columns`}>
            {selectedTableMeta.columns.slice(0, 12).map((col) => (
              <span key={col.name} className="rounded-full border border-slate-200 bg-white/80 px-2 py-0.5 text-[10px] text-slate-600">
                {col.name}{col.data_type ? `: ${col.data_type}` : ''}
              </span>
            ))}
            {selectedTableMeta.columns.length > 12 && (
              <span className="text-[10px] text-muted-foreground">+{selectedTableMeta.columns.length - 12}</span>
            )}
          </div>
        ) : null}
        {ok && isSource && selectedTableMeta && !(selectedTableMeta.primary_key?.length) && template.id === 'database-sync' && (
          <div className="mt-2 text-amber-700" data-testid="wizard-source-no-primary-key">{t('wizard.noPrimaryKeyHint')}</div>
        )}
        {ok && isSource && intro?.schema?.length && !selectedTableMeta ? (
          <div className="mt-2 flex flex-wrap gap-1" data-testid={`${title.toLowerCase()}-intro-schema`}>
            {intro.schema.slice(0, 12).map((col) => (
              <span key={col.name} className="rounded-full border border-slate-200 bg-white/80 px-2 py-0.5 text-[10px] text-slate-600">
                {col.name}{col.data_type ? `: ${col.data_type}` : ''}
              </span>
            ))}
          </div>
        ) : null}
        {recCount > 0 && (
          <div className="mt-1 flex flex-wrap gap-1">
            {ctx.recommendations!.slice(0, 4).map((rec) => {
              const canApply = canApplyConnectionRecommendation(title, rec);
              return (
                <span key={rec.field} className="inline-flex items-center gap-1 rounded-full border border-cyan-200 bg-white/80 px-2 py-0.5 text-[10px] text-slate-600">
                  <span>{rec.field}: {String(rec.value || 'review')}</span>
                  {canApply && (
                    <button
                      type="button"
                      data-testid="connection-recommendation-apply"
                      className="font-semibold text-primary hover:text-primary/80"
                      onClick={() => applyConnectionRecommendation(title, rec)}
                    >
                      Apply
                    </button>
                  )}
                </span>
              );
            })}
            {recCount > 4 && <span className="text-[10px] text-muted-foreground">+{recCount - 4}</span>}
          </div>
        )}
      </div>
    );
  };

  const updateTransformConfig = (index: number, nextConfig: Record<string, unknown>) => {
    const next = transformConfigs.map((item, i) => i === index ? { ...item, config: nextConfig } : item);
    setTransformsText(prettyJSON(next));
  };

  const updateTransformType = (index: number, type: string) => {
    const fields = (schema?.data?.transforms?.[type] || []) as PluginSchemaField[];
    const next = transformConfigs.map((item, i) => i === index ? { type, config: buildDefaultConfig(fields) } : item);
    setTransformsText(prettyJSON(next));
    setStageDryRunResult(null);
  };

  const addTransform = () => {
    // UI-A.1: default to `identity`, never an empty `project` — an empty
    // project projects every record to {} (silent full data loss).
    const type = transformTypes.includes('identity') ? 'identity' : transformTypes[0] || 'identity';
    const fields = (schema?.data?.transforms?.[type] || []) as PluginSchemaField[];
    setTransformsText(prettyJSON([...transformConfigs, { type, config: buildDefaultConfig(fields) }]));
    setStageDryRunResult(null);
  };

  const removeTransform = (index: number) => {
    setTransformsText(prettyJSON(transformConfigs.filter((_, i) => i !== index)));
    setStageDryRunResult(null);
    setSelectedTransforms(new Set());
  };

  const moveTransform = (index: number, direction: -1 | 1) => {
    const target = index + direction;
    if (target < 0 || target >= transformConfigs.length) return;
    const next = [...transformConfigs];
    [next[index], next[target]] = [next[target], next[index]];
    setTransformsText(prettyJSON(next));
    setStageDryRunResult(null);
    // UI-C: changing step order changes downstream semantics (e.g. filter
    // before/after project yields different records) — surface it explicitly.
    onShowToast?.('info', t('wizard.transformMoved'));
  };

  // UI-C: batch selection over the transform chain (PipelinesPage pattern).
  const [selectedTransforms, setSelectedTransforms] = useState<Set<number>>(new Set());
  const [pendingBatchDelete, setPendingBatchDelete] = useState(false);
  const toggleTransformSelect = (index: number, checked: boolean) => {
    setSelectedTransforms((prev) => {
      const next = new Set(prev);
      if (checked) next.add(index); else next.delete(index);
      return next;
    });
  };
  const removeSelectedTransforms = () => {
    if (selectedTransforms.size === 0) return;
    const keep = transformConfigs.filter((_, i) => !selectedTransforms.has(i));
    setTransformsText(prettyJSON(keep));
    setStageDryRunResult(null);
    onShowToast?.('success', t('wizard.batchDeleteDone').replace('{n}', String(selectedTransforms.size)));
    setSelectedTransforms(new Set());
    setPendingBatchDelete(false);
  };

  const dryRunThroughStage = async (index: number) => {
    setBusy(`stage-${index}`); clearError(); setStageDryRunResult(null);
    try {
      const data = await api('/api/v2/transforms/dry-run', {
        method: 'POST',
        body: JSON.stringify({ transforms: transformConfigs.slice(0, index + 1), record: parseJSONText(sampleText, template.sample) }),
      });
      if ((data as any)?.partial_error) {
        const message = prettyJSON((data as any).errors || data);
        setStageDryRunResult({ index, error: message });
        const failure = {
          error: `Stage ${index + 1} dry-run failed`,
          valid: false,
          code: 'transform_dry_run_partial',
          issues: [{
            code: 'transform_dry_run_partial',
            scope: 'transform',
            field: `transforms.${index}.config`,
            message,
            remediation: 'correct this transform configuration or sample input, then run the stage again',
          }],
        };
        reportError(failure, `Stage ${index + 1} failed`);
        return;
      }
      setStageDryRunResult({ index, result: data });
    } catch (e) {
      const details = reportError(e, `Stage ${index + 1} failed`);
      setStageDryRunResult({ index, error: details.summary });
    } finally {
      setBusy('');
    }
  };

  // UI-A.1: the confirm summary must reflect what will actually be submitted.
  // When YAML is hand-edited (dirty) the YAML is authoritative, not the form.
  const submissionSpec = useMemo(() => {
    if (yamlDirty) {
      try {
        return YAML.parse(yamlText) as Record<string, unknown> | null;
      } catch {
        return null;
      }
    }
    return buildSpec();
  }, [yamlDirty, yamlText, buildSpec]);
  const submittedBatch = Number(submissionSpec?.batch_size ?? batchSize);
  const submittedCheckpoint = Number(submissionSpec?.checkpoint_interval_sec ?? checkpointIntervalSec);
  const submittedDlq = ((submissionSpec?.dlq as Record<string, unknown> | undefined)?.enable ?? dlqEnabled) ? 'on' : 'off';
  const submittedName = String(submissionSpec?.name ?? name);
  // UI-B.2 (P1-13): show the delivery semantics actually being submitted.
  const submittedWriteMode = (() => {
    const sc = submissionSpec?.sink as { config?: Record<string, unknown> } | undefined;
    const mode = (sc?.config?.write_mode ?? sc?.config?.mode) as string | undefined;
    return mode || 'default (insert)';
  })();
  const submittedRetrySummary = (() => {
    const r = submissionSpec?.retry as { max_attempts?: number; initial_interval_ms?: number; max_interval_ms?: number } | undefined;
    const b = Number(submissionSpec?.backpressure_buffer ?? backpressureBuffer);
    return `${r?.max_attempts ?? retryMaxAttempts}× / ${r?.initial_interval_ms ?? retryInitialMs}-${r?.max_interval_ms ?? retryMaxMs}ms / buf ${b}`;
  })();
  // UI-G.1: the confirm summary must state the restart policy that will be
  // submitted, or honestly say it is not configured.
  const submittedRestartSummary = (() => {
    const rp = submissionSpec?.restart_policy as { mode?: string; max_restarts?: number } | undefined;
    if (!rp || !rp.mode) return t('wizard.restartNotConfigured');
    return `${rp.mode} / ${rp.max_restarts ?? 0}×`;
  })();
  const submittedSchedule = (() => {
    const sc = submissionSpec?.schedule as { type?: string; cron?: string; interval_sec?: number } | undefined;
    if (!sc) return '';
    if (sc.cron) return `cron ${sc.cron}`;
    if (sc.interval_sec) return `every ${sc.interval_sec}s`;
    return String(sc.type || '');
  })();
  const submissionMatchesForm = !yamlDirty;

  const summaryPath = `${sourceType}${sourceConnection ? ` (${sourceConnection})` : ''} → ${transformConfigs.map((x) => x.type).join(' · ') || '—'} → ${sinkType}${sinkConnection ? ` (${sinkConnection})` : ''}`;

  return (
    <div className="space-y-4" data-testid="wizard-fullpage">
      <ConfirmDialog
        open={pendingDlqDisable}
        onOpenChange={(open) => { if (!open) setPendingDlqDisable(false); }}
        title={t('wizard.dlqDisableTitle')}
        description={t('wizard.dlqDisableWarning')}
        confirmLabel={t('wizard.dlqDisableConfirm')}
        destructive
        onConfirm={() => {
          setDlqEnabled(false);
          setPendingDlqDisable(false);
        }}
      />
      <ConfirmDialog
        open={pendingTransformRemove !== null}
        onOpenChange={(open) => { if (!open) setPendingTransformRemove(null); }}
        title={t('wizard.transformRemoveTitle')}
        description={t('wizard.transformRemoveDesc')}
        confirmLabel={t('wizard.transformRemoveConfirm')}
        destructive
        onConfirm={() => {
          if (pendingTransformRemove !== null) removeTransform(pendingTransformRemove);
          setPendingTransformRemove(null);
        }}
      />
      <ConfirmDialog
        open={pendingBatchDelete}
        onOpenChange={(open) => { if (!open) setPendingBatchDelete(false); }}
        title={t('wizard.batchDeleteTitle')}
        description={t('wizard.batchDeleteDesc').replace('{n}', String(selectedTransforms.size))}
        confirmLabel={t('wizard.batchDelete')}
        destructive
        onConfirm={removeSelectedTransforms}
      />
      <ConfirmDialog
        open={pendingTemplateId !== null}
        onOpenChange={(open) => { if (!open) setPendingTemplateId(null); }}
        title={t('wizard.switchTemplateTitle')}
        description={t('wizard.switchTemplateDesc')}
        confirmLabel={t('wizard.switchTemplateConfirm')}
        destructive
        onConfirm={() => {
          if (pendingTemplateId) applyTemplate(pendingTemplateId);
          setPendingTemplateId(null);
          setWizardTouched(false);
        }}
      />
      <ConfirmDialog
        open={pendingNewSubmission}
        onOpenChange={setPendingNewSubmission}
        title={t('wizard.newSubmission')}
        description={t('wizard.newSubmissionWarning')}
        confirmLabel={t('wizard.newSubmission')}
        onConfirm={() => {
          try {
            localStorage.removeItem(SUBMISSION_STORAGE_KEY);
            setPendingSubmission(null); setSavedSubmission(null); setSubmissionIdentityError(false); clearError();
          } catch (e) { reportError(e, t('wizard.submissionRecoveryFailed')); }
          setPendingNewSubmission(false);
        }}
      />
      {(pendingSubmission || savedSubmission || submissionIdentityError) && (
        <div data-testid="wizard-submission-recovery" className="rounded-lg border border-border bg-muted/30 p-3 text-sm" role="status">
          <p>{submissionIdentityError ? t('wizard.submissionIdentityError') : savedSubmission ? t('wizard.submissionSaved').replace('{id}', savedSubmission.id) : t('wizard.submissionPending')}</p>
          <div className="mt-2 flex flex-wrap gap-2">
            <Button data-testid="wizard-resume-submission" disabled={Boolean(busy)} onClick={() => createPipeline(pendingSubmission?.start ?? true)}>{t('wizard.resumeSubmission')}</Button>
            {savedSubmission && <Button variant="outline" disabled={Boolean(busy)} onClick={() => onCreated(savedSubmission.id, savedSubmission.name)}>{t('wizard.openSavedSubmission')}</Button>}
            <Button variant="ghost" disabled={Boolean(busy)} onClick={() => setPendingNewSubmission(true)}>{t('wizard.newSubmission')}</Button>
          </div>
        </div>
      )}
      {submissionStage && <p data-testid="wizard-submission-stage" aria-live="polite" className="text-sm text-muted-foreground">{t(`wizard.submissionStage.${submissionStage}`)}</p>}
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div className="flex items-center gap-2">
          <Button variant="ghost" size="sm" onClick={onClose} aria-label={t('wizard.back')}>
            <ArrowLeft className="h-4 w-4" /> {t('wizard.back')}
          </Button>
          <div>
            <div className="text-xs font-bold uppercase tracking-[0.08em] text-primary">{t('wizard.eyebrow')}</div>
            <h2 className="text-xl font-semibold tracking-tight">{t('wizard.title')}</h2>
          </div>
        </div>
        <div className="flex flex-wrap items-center gap-2">
          {draftSavedAt && (
            <span className="text-[11px] text-muted-foreground">{t('wizard.draftSaved')}</span>
          )}
          <Button variant="outline" size="sm" onClick={saveDraftAndExit} data-testid="wizard-save-draft">
            <Save className="h-3.5 w-3.5" /> {t('wizard.saveDraftExit')}
          </Button>
        </div>
      </div>

      <div className="overflow-hidden rounded-[14px] border border-border bg-card">
        <div className="grid min-h-[520px] gap-0 xl:grid-cols-[200px_minmax(0,1fr)_250px]">
          {/* Left steps
              UI-A.3 (P0-4): min-w-0 lets the horizontal step strip shrink on
              mobile — as a grid item its default min-width:auto kept the
              nowrap buttons at ~695px and blew the 390px viewport. */}
          <aside className="min-w-0 border-b border-border p-4 xl:border-b-0 xl:border-r" data-testid="wizard-steps">
            <div className="mb-2 flex flex-wrap items-baseline justify-between gap-x-2 gap-y-1">
              <div className="text-xs font-semibold text-muted-foreground">{t('wizard.progress')}</div>
              <div data-testid="wizard-step-progress" aria-live="polite" className="text-xs font-medium text-primary">
                {stepProgress}
              </div>
            </div>
            <p data-testid="wizard-step-scroll-hint" className="mb-3 text-[11px] leading-relaxed text-muted-foreground xl:hidden">
              {t('wizard.stepScrollHint')}
            </p>
            <nav aria-label={t('wizard.progress')}>
              <div
                ref={stepRailRef}
                data-testid="wizard-step-rail"
                className="flex max-w-full gap-2 overflow-x-auto pb-1 xl:flex-col xl:overflow-visible"
              >
                {WIZARD_STEPS.map((s, i) => {
                  const active = s.id === step;
                  const done = i < stepIndex;
                  return (
                    <button
                      key={s.id}
                      ref={(element) => {
                        if (element) stepButtonRefs.current[s.id] = element;
                        else delete stepButtonRefs.current[s.id];
                      }}
                      type="button"
                      data-testid={`wizard-step-${s.id}`}
                      aria-current={active ? 'step' : undefined}
                      className={cn(
                        'rounded-lg px-3 py-2.5 text-left text-sm transition whitespace-nowrap',
                        active && 'bg-accent font-semibold text-primary',
                        done && !active && 'text-foreground',
                        !active && !done && 'text-muted-foreground',
                      )}
                      onFocus={() => scrollStepIntoView(s.id)}
                      onClick={() => setStep(s.id)}
                    >
                      <span className="mr-2 tabular text-xs opacity-70">{i + 1}</span>
                      {t(s.labelKey)}
                      {done && <Check className="ml-1 inline h-3 w-3 text-primary" />}
                    </button>
                  );
                })}
              </div>
            </nav>
          </aside>

          {/* Center form: only the active step is rendered to reduce visual clutter.
              UI-A.3 (P0-4): min-w-0 keeps long config text/template cards from
              stretching the grid past the 390px viewport (was scrollWidth 729). */}
          <div className="min-w-0 space-y-4 overflow-x-hidden p-5 md:p-6" data-testid="wizard-step-body">
            <ApiErrorPanel
              error={errorDetails || (error ? { error } : null)}
              title={t('wizard.errorConfigFailed')}
              testId="wizard-error-details"
              onDismiss={clearError}
              onNavigate={navigateToIssue}
              navigateLabel={t('wizard.openField')}
              className="mb-2"
            />
            {restoredSecretHint && (
              <div data-testid="wizard-secret-restore-hint" className="mb-2 rounded border border-amber-200 bg-amber-50 px-3 py-2 text-xs text-amber-800 dark:border-amber-900 dark:bg-amber-950/30 dark:text-amber-300">
                {t('wizard.secretRestoreHint')}
              </div>
            )}
            {/* Scenario */}
            {step === 'scenario' && (
            <div id="wizard-section-scenario" className="ring-1 ring-primary/20 rounded-lg p-1">
              <h3 className="mb-1 text-lg font-semibold">{t('wizard.stepScenario')}</h3>
              <p className="mb-4 text-sm text-muted-foreground">{t('wizard.emptyStart')}</p>
              <div className="mb-4" data-field-path="name" tabIndex={-1}>
                <label className="mb-1 block text-xs font-medium text-muted-foreground">{t('wizard.fieldPipelineName')}</label>
                <Input data-testid="wizard-pipeline-name" value={name} onChange={(e) => { setWizardTouched(true); setName(e.target.value); }} />
                {issuesForField('name').map((issue, i) => (
                  <div key={i} className="mt-1 text-xs text-rose-700">
                    {issue.message}{issue.remediation ? ` · Fix: ${issue.remediation}` : ''}
                  </div>
                ))}
              </div>
              {template.id === 'database-sync' && (
                <p className="mb-4 text-sm text-muted-foreground" data-testid="wizard-first-sync-hint">{t('wizard.firstSyncHint')}</p>
              )}
              <div className="grid gap-3 sm:grid-cols-2">
                {WIZARD_TEMPLATES.map((tpl) => (
                  <button
                    key={tpl.id}
                    type="button"
                    className={cn(
                      'rounded-[10px] border p-4 text-left text-sm transition',
                      templateId === tpl.id
                        ? 'border-primary shadow-[0_0_0_2px_hsl(var(--accent))]'
                        : 'border-border hover:border-primary/40',
                    )}
                    onClick={() => requestTemplate(tpl.id)}
                  >
                    <div className="flex items-center gap-1.5">
                      <span className="font-semibold">{tpl.id === 'database-sync' ? t('wizard.firstDatabaseSync') : tpl.title}</span>
                      {tpl.needsInputKeys && tpl.needsInputKeys.length > 0 && (
                        <span
                          data-testid={`wizard-template-needs-${tpl.id}`}
                          className="rounded-full border border-amber-300 bg-amber-50 px-1.5 py-0.5 text-[10px] font-medium text-amber-800 dark:border-amber-900 dark:bg-amber-950/40 dark:text-amber-300"
                          title={tpl.needsInputKeys.join('; ')}
                        >
                          {t('wizard.needsInput')} ({tpl.needsInputKeys.length})
                        </span>
                      )}
                      {tpl.recommended && (
                        <ToneBadge tone="emerald" className="px-1.5 py-0 text-[10px]">
                          {t('wizard.recommended')}
                        </ToneBadge>
                      )}
                    </div>
                    <div className="mt-1 text-xs text-muted-foreground">
                      {tpl.descKey ? t(tpl.descKey) : `${tpl.sourceTypes.join(' / ')} → ${tpl.sinkTypes.join(' / ')}`}
                    </div>
                  </button>
                ))}
              </div>
            </div>
            )}

            {/* Source */}
            {step === 'source' && (
            <div id="wizard-section-source" className="ring-1 ring-primary/20 rounded-lg p-1">
              <h3 className="mb-1 text-lg font-semibold">{t('wizard.stepSource')}</h3>
              <p className="mb-3 text-sm text-muted-foreground">{t('wizard.sourceHint')}</p>
              <div className="mb-3 grid gap-3 sm:grid-cols-2">
                <div data-field-path="source.type" tabIndex={-1}>
                  <label className="mb-1 block text-xs font-medium text-muted-foreground">{t('wizard.fieldType')}</label>
                  <select
                    data-testid="wizard-source-type"
                    className={wizardSelectClass}
                    value={sourceType}
                    onChange={(e) => {
                      setWizardTouched(true);
                      setSourceType(e.target.value);
                      setSourceConnection('');
                      setSourceContext(null);
                      setSourceMoreOpen(false);
                      setSourceConfigText(prettyJSON(seedSourceConfig(e.target.value)));
                    }}
                  >
                    {template.sourceTypes.map((tp) => (
                      <option key={tp} value={tp}>{tp}</option>
                    ))}
                  </select>
                  {issuesForField('source.type').map((issue, i) => (
                    <div key={i} className="mt-1 text-xs text-rose-700">
                      {issue.message}{issue.remediation ? ` · Fix: ${issue.remediation}` : ''}
                    </div>
                  ))}
                </div>
                <div>
                  <label className="mb-1 block text-xs font-medium text-muted-foreground">{t('wizard.fieldConnection')}</label>
                  <select
                    data-testid="wizard-source-connection"
                    className={cn(wizardSelectClass, 'text-sm')}
                    value={sourceConnection}
                    onFocus={() => refreshConnections()}
                    onChange={(e) => {
                      setSourceMoreOpen(false);
                      selectSourceConnection(e.target.value);
                    }}
                  >
                    <option value="">{sourceConnections.length ? '— select saved connection —' : 'No saved connection (inline)'}</option>
                    {sourceConnections.map((conn) => (
                      <option key={conn.name} value={conn.name}>
                        {conn.name} · {conn.type} · {conn.last_status || 'untested'}
                      </option>
                    ))}
                    {incompatibleSourceConnections.length > 0 && (
                      <optgroup label="Incompatible with this template (switches source type)">
                        {incompatibleSourceConnections.map((conn) => (
                          <option key={conn.name} value={conn.name}>
                            {conn.name} · {conn.type} (not in {template.id})
                          </option>
                        ))}
                      </optgroup>
                    )}
                  </select>
                </div>
              </div>
              {sourceMissing.length > 0 && (
                <div className="mb-2 text-xs text-rose-600">Missing: {sourceMissing.join(', ')}</div>
              )}
              {renderConnectionContext('Source', sourceContext)}
              <div className="mt-3">
                {renderConfigEditor(
                  'Source essentials',
                  sourceFields,
                  sourceConfig,
                  sourceConfigText,
                  setSourceConfigText,
                  sourceJsonOpen,
                  setSourceJsonOpen,
                  'wizard-source-config-form',
                  {
                    moreOpen: sourceMoreOpen,
                    setMoreOpen: setSourceMoreOpen,
                    hiddenCount: sourceHiddenCount,
                    essential: sourceEssentialFields,
                    connectionSelected: Boolean(sourceConnection),
                    fieldIssues: sourceFieldIssues,
                    fieldPathPrefix: 'source.config',
                    jsonError: sourceConfigParse.ok ? undefined : sourceConfigParse.error,
                  },
                )}
              </div>
            </div>
            )}

            {/* Sink */}
            {step === 'sink' && (
            <div id="wizard-section-sink" className="ring-1 ring-primary/20 rounded-lg p-1">
              <h3 className="mb-1 text-lg font-semibold">{t('wizard.stepSink')}</h3>
              <p className="mb-3 text-sm text-muted-foreground">{t('wizard.sinkHint')}</p>
              {template.hideSinkTable && sinkHasManualTable && (
                <div data-testid="wizard-sink-table-mapping-hint" className="mb-3 rounded border border-amber-300 bg-amber-50 px-3 py-2 text-xs leading-relaxed text-amber-800 dark:border-amber-900 dark:bg-amber-950/30 dark:text-amber-300">
                  {t('wizard.sinkTableMappingHint')}
                </div>
              )}
              <div className="mb-3 grid gap-3 sm:grid-cols-2">
                <div data-field-path="sink.type" tabIndex={-1}>
                  <label className="mb-1 block text-xs font-medium text-muted-foreground">{t('wizard.fieldType')}</label>
                  <select
                    data-testid="wizard-sink-type"
                    className={wizardSelectClass}
                    value={sinkType}
                    onChange={(e) => {
                      setWizardTouched(true);
                      setSinkType(e.target.value);
                      setSinkConnection('');
                      setSinkContext(null);
                      setSinkMoreOpen(false);
                      setSinkConfigText(prettyJSON(seedSinkConfig(e.target.value)));
                      setSinkKeysEdited(false);
                      setSinkRoutingEdited(false);
                    }}
                  >
                    {template.sinkTypes.map((tp) => (
                      <option key={tp} value={tp}>
                        {tp}{EXPERIMENTAL_CONNECTORS.has(tp) ? ' (Experimental · writer disabled)' : ''}
                      </option>
                    ))}
                  </select>
                  {issuesForField('sink.type').map((issue, i) => (
                    <div key={i} className="mt-1 text-xs text-rose-700">
                      {issue.message}{issue.remediation ? ` · Fix: ${issue.remediation}` : ''}
                    </div>
                  ))}
                </div>
                <div>
                  <label className="mb-1 block text-xs font-medium text-muted-foreground">{t('wizard.fieldConnection')}</label>
                  <select
                    data-testid="wizard-sink-connection"
                    className={cn(wizardSelectClass, 'text-sm')}
                    value={sinkConnection}
                    onFocus={() => refreshConnections()}
                    onChange={(e) => {
                      setSinkMoreOpen(false);
                      selectSinkConnection(e.target.value);
                    }}
                  >
                    <option value="">{sinkConnections.length ? '— select saved connection —' : 'No saved connection (inline)'}</option>
                    {sinkConnections.map((conn) => (
                      <option key={conn.name} value={conn.name}>
                        {conn.name} · {conn.type} · {conn.last_status || 'untested'}
                      </option>
                    ))}
                    {incompatibleSinkConnections.length > 0 && (
                      <optgroup label="Incompatible with this template (switches sink type)">
                        {incompatibleSinkConnections.map((conn) => (
                          <option key={conn.name} value={conn.name}>
                            {conn.name} · {conn.type} (not in {template.id})
                          </option>
                        ))}
                      </optgroup>
                    )}
                  </select>
                </div>
              </div>
              {sinkMissing.length > 0 && (
                <div className="mb-2 text-xs text-rose-600">Missing: {sinkMissing.join(', ')}</div>
              )}
              {EXPERIMENTAL_CONNECTORS.has(sinkType) && (
                <div data-testid="wizard-sink-experimental-warning" className="mb-2 rounded border border-amber-200 bg-amber-50 px-2 py-1.5 text-xs text-amber-800 dark:border-amber-900 dark:bg-amber-950/30 dark:text-amber-300">
                  {t('wizard.experimentalSink')} — {sinkType} pipelines are blocked by preflight until real-environment certification lands (P0 blocked_external).
                </div>
              )}
              {(template.tableMapping || tableMappingOpen) && (
                <div className="mb-3 rounded-lg border border-primary/20 bg-accent/40 p-3" data-testid="wizard-table-mapping">
                  <div className="mb-2 flex items-center justify-between">
                    <div>
                      <div className="text-xs font-semibold">{t('wizard.tableMapping')}</div>
                      <div className="text-[11px] text-muted-foreground">{t('wizard.tableMappingHint')}</div>
                    </div>
                    <Button
                      variant="ghost"
                      size="sm"
                      className="text-[11px]"
                      onClick={() => setTableMappingOpen(!tableMappingOpen)}
                    >
                      {tableMappingOpen ? '−' : '+'}
                    </Button>
                  </div>
                  {tableMappingOpen ? (
                    <Textarea
                      data-testid="wizard-table-mapping-json"
                      className="min-h-20 w-full font-mono text-xs"
                      value={tableMappingText}
                      onChange={(e) => { setWizardTouched(true); setTableMappingText(e.target.value); }}
                      placeholder={'{\n  "template": "ods_{source_table}"\n}'}
                    />
                  ) : (
                    <pre className="overflow-auto rounded bg-card/70 p-2 text-xs text-muted-foreground">
                      {tableMappingText || '—'}
                    </pre>
                  )}
                </div>
              )}
              {renderConnectionContext('Sink', sinkContext)}
              {template.id === 'database-sync' && sinkType === 'clickhouse' && (
                <p className="mt-3 text-sm text-muted-foreground" data-testid="wizard-first-write-contract">
                  {t('wizard.firstWriteContract')
                    .replace('{mode}', String(sinkConfig.version_mode || '—'))
                    .replace('{version}', String(sinkConfig.version_column || '—'))
                    .replace('{deleted}', String(sinkConfig.delete_column || '—'))}
                </p>
              )}
              <div className="mt-3">
                {renderConfigEditor(
                  'Sink essentials',
                  sinkFields,
                  sinkConfig,
                  sinkConfigText,
                  editSinkConfigText,
                  sinkJsonOpen,
                  setSinkJsonOpen,
                  'wizard-sink-config-form',
                  {
                    moreOpen: sinkMoreOpen,
                    setMoreOpen: setSinkMoreOpen,
                    hiddenCount: sinkHiddenCount,
                    essential: sinkEssentialFields,
                    connectionSelected: Boolean(sinkConnection),
                    fieldIssues: sinkFieldIssues,
                    fieldPathPrefix: 'sink.config',
                    jsonError: sinkConfigParse.ok ? undefined : sinkConfigParse.error,
                  },
                )}
              </div>
            </div>
            )}

            {/* Transform */}
            {step === 'transform' && (
            <div id="wizard-section-transform" className="ring-1 ring-primary/20 rounded-lg p-1">
              <h3 className="mb-1 text-lg font-semibold">{t('wizard.stepTransform')}</h3>
              <p className="mb-3 text-sm text-muted-foreground">{t('wizard.transformHint')}</p>
              {template.id === 'database-sync' && (
                <p className="mb-3 text-sm text-muted-foreground" data-testid="wizard-first-transform-scope">
                  {t(transformConfigs.length ? 'wizard.transformVerificationScope' : 'wizard.directSyncTransformHint')}
                </p>
              )}
              {transformConfigs.length > 1 && selectedTransforms.size > 0 && (
                <div data-testid="wizard-transform-batch-bar" className="mb-3 flex items-center gap-3 rounded-md border border-amber-200 bg-amber-50 px-3 py-2 text-xs dark:border-amber-800 dark:bg-amber-950/30">
                  <span data-testid="wizard-transform-selected-count">
                    {t('wizard.selectedCount').replace('{n}', String(selectedTransforms.size))}
                  </span>
                  <Button
                    data-testid="wizard-transform-batch-delete"
                    variant="destructive"
                    size="sm"
                    onClick={() => setPendingBatchDelete(true)}
                  >
                    {t('wizard.batchDelete')}
                  </Button>
                </div>
              )}
              <div className="mb-3 flex flex-wrap gap-2">
                <Button
                  variant="secondary"
                  size="sm"
                  data-testid="wizard-skip-transform"
                  onClick={() => {
                    setTransformsText('[]');
                    setTransformMoreOpen(false);
                  }}
                >
                  {t('wizard.skipTransform')}
                </Button>
                <Button
                  data-testid="wizard-add-transform"
                  variant="secondary"
                  size="sm"
                  className="text-[11px]"
                  onClick={addTransform}
                >
                  Add transform
                </Button>
              </div>
              <div className="mb-3 rounded-lg border border-border bg-card p-3" data-testid="wizard-transform-config-form">
                {transformConfigs.length ? (
                  <div className="space-y-3">
                    {transformConfigs.map((item, index) => {
                      const fields = (schema?.data?.transforms?.[item.type] || []) as PluginSchemaField[];
                      const compactFields = essentialFields(fields, item.config || {}, { maxOptionalEmpty: 2 });
                      const showAll = transformMoreOpen || compactFields.length >= fields.length;
                      return (
                        <div
                          key={`${item.type}-${index}`}
                          className="rounded border border-border bg-muted/40 p-3"
                          data-testid={`wizard-transform-stage-${index}`}
                        >
                          <div className="mb-2 flex items-center justify-between gap-2">
                            <div className="min-w-0 flex-1" data-field-path={`transforms.${index}.type`} tabIndex={-1}>
                              <div className="flex items-center gap-2">
                              <input
                                type="checkbox"
                                data-testid={`wizard-transform-select-${index}`}
                                aria-label={`${t('wizard.transformSelect')} ${index + 1}`}
                                checked={selectedTransforms.has(index)}
                                onChange={(e) => toggleTransformSelect(index, e.target.checked)}
                                className="h-3.5 w-3.5 shrink-0 accent-primary"
                              />
                              <span className="shrink-0 text-xs font-semibold text-muted-foreground">
                                {index + 1}.
                              </span>
                              <select
                                data-testid={`wizard-transform-type-${index}`}
                                className={cn(wizardSelectClass, 'h-8 min-w-0 flex-1 text-xs')}
                                value={item.type}
                                onChange={(e) => updateTransformType(index, e.target.value)}
                              >
                                {Object.entries(TRANSFORM_GROUPS).map(([group, types]) => {
                                  const avail = types.filter((type) => transformTypes.includes(type));
                                  if (!avail.length) return null;
                                  return (
                                    <optgroup key={group} label={group}>
                                      {avail.map((type) => (
                                        <option key={type} value={type}>{type}</option>
                                      ))}
                                    </optgroup>
                                  );
                                })}
                                {/* keep ungrouped types visible */}
                                {transformTypes
                                  .filter((type) => !Object.values(TRANSFORM_GROUPS).some((g) => g.includes(type)))
                                  .map((type) => (
                                    <option key={type} value={type}>{type}</option>
                                  ))}
                              </select>
                              </div>
                              {issuesForField(`transforms.${index}.type`).map((issue, i) => (
                                <div key={i} className="mt-1 text-xs text-rose-700">
                                  {issue.message}{issue.remediation ? ` · Fix: ${issue.remediation}` : ''}
                                </div>
                              ))}
                            </div>
                            <div className="flex shrink-0 gap-1">
                              <Button
                                data-testid={`wizard-transform-move-up-${index}`}
                                variant="ghost"
                                size="sm"
                                className="px-2"
                                onClick={() => moveTransform(index, -1)}
                                disabled={index === 0}
                                title={t('wizard.transformMoveUp')}
                                aria-label={t('wizard.transformMoveUp')}
                              >
                                ↑
                              </Button>
                              <Button
                                data-testid={`wizard-transform-move-down-${index}`}
                                variant="ghost"
                                size="sm"
                                className="px-2"
                                onClick={() => moveTransform(index, 1)}
                                disabled={index === transformConfigs.length - 1}
                                title={t('wizard.transformMoveDown')}
                                aria-label={t('wizard.transformMoveDown')}
                              >
                                ↓
                              </Button>
                              <Button
                                data-testid={`wizard-transform-dry-run-${index}`}
                                variant="secondary"
                                size="sm"
                                className="px-2"
                                onClick={() => {
                                  setTransformMoreOpen(true);
                                  dryRunThroughStage(index);
                                }}
                                disabled={busy === `stage-${index}`}
                                title="Dry-run through this stage"
                                aria-label={`Dry-run stage ${index + 1}`}
                              >
                                <PlayIcon />
                              </Button>
                              <Button
                                data-testid={`wizard-transform-remove-${index}`}
                                variant="destructive"
                                size="sm"
                                className="px-2"
                                onClick={() => setPendingTransformRemove(index)}
                                title={t('wizard.transformRemoveTitle')}
                                aria-label={t('wizard.transformRemoveTitle')}
                              >
                                ×
                              </Button>
                            </div>
                          </div>
                          <ConfigForm
                            fields={showAll ? fields : compactFields}
                            config={item.config || {}}
                            onChange={yamlDirty ? () => {} : (next) => updateTransformConfig(index, next)}
                            t={t}
                            emptyText="No config fields for this transform."
                            fieldPathPrefix={`transforms.${index}.config`}
                            fieldIssues={fieldIssuesFor(`transforms.${index}.config`)}
                          />
                          {item.type === 'project' && projectDropsAllFields(item.config) && (
                            <div data-testid="wizard-transform-project-danger" className="mt-2 rounded border border-rose-300 bg-rose-50 px-2 py-1.5 text-xs text-rose-700 dark:border-rose-900 dark:bg-rose-950/30 dark:text-rose-300">
                              {t('wizard.projectDropsAll')}
                            </div>
                          )}
                        </div>
                      );
                    })}
                  </div>
                ) : (
                  <div className="text-xs text-muted-foreground">No transforms — source writes straight to sink.</div>
                )}
              </div>
              <Button
                variant="secondary"
                size="sm"
                className="text-[11px]"
                data-testid="wizard-transform-more"
                onClick={() => setTransformMoreOpen(!transformMoreOpen)}
              >
                {transformMoreOpen ? t('wizard.hideOptions') : t('wizard.moreOptions')}
              </Button>
              {/* Stage dry-run feedback stays visible even when advanced options collapse. */}
              {stageDryRunResult?.result !== undefined && (
                <div data-testid={`wizard-transform-stage-result-${stageDryRunResult.index}`} className="mt-3 rounded border border-emerald-100 bg-card p-2">
                  <div className="mb-1 text-[11px] font-semibold text-emerald-700">Stage {stageDryRunResult.index + 1} output</div>
                  <pre className="max-h-36 overflow-auto text-xs">{prettyJSON(stageDryRunResult.result)}</pre>
                </div>
              )}
              {stageDryRunResult?.error && (
                <div data-testid={`wizard-transform-stage-error-${stageDryRunResult.index}`} className="mt-3 rounded border border-rose-100 bg-card p-2 text-xs text-rose-700">
                  <div className="mb-1 font-semibold">Stage {(stageDryRunResult.index ?? 0) + 1} failed</div>
                  <pre className="max-h-36 overflow-auto whitespace-pre-wrap">{stageDryRunResult.error}</pre>
                </div>
              )}
              {transformMoreOpen && (
                <div className="mt-3 space-y-3 rounded-lg border border-dashed border-border p-3">
                  <div className="flex flex-wrap gap-2">
                    {transformConfigs.map((_, index) => (
                      <div key={index} className="flex gap-1">
                        <Button size="sm" variant="ghost" className="px-2" onClick={() => moveTransform(index, -1)} disabled={index === 0}>↑</Button>
                        <Button size="sm" variant="ghost" className="px-2" onClick={() => moveTransform(index, 1)} disabled={index === transformConfigs.length - 1}>↓</Button>
                        <Button size="sm" variant="secondary" className="px-2" onClick={() => dryRunThroughStage(index)} disabled={busy === `stage-${index}`}>
                          <PlayIcon /> {t('wizard.stageN').replace('{n}', String(index + 1))}
                        </Button>
                      </div>
                    ))}
                  </div>
                  <div>
                    <label className="mb-1 block text-xs font-medium text-muted-foreground">{t('wizard.fieldSampleRecord')}</label>
                    <Textarea
                      className={cn('min-h-24 font-mono text-xs', !sampleParse.ok && 'border-rose-400 ring-1 ring-rose-200')}
                      value={sampleText}
                      onChange={(e) => { setWizardTouched(true); setSampleText(e.target.value); }}
                    />
                    {!sampleParse.ok && (
                      <div data-testid="wizard-sample-parse-error" className="mt-1 rounded border border-rose-300 bg-rose-50 px-2 py-1 font-mono text-[11px] text-rose-700 dark:border-rose-900 dark:bg-rose-950/30 dark:text-rose-300">
                        {sampleParse.error}
                      </div>
                    )}
                  </div>
                  <div className="flex flex-wrap gap-2">
                    <Button data-testid="wizard-dry-run" variant="secondary" disabled={busy === 'dry-run'} onClick={dryRun}>
                      Transform dry-run
                    </Button>
                    <Button variant="secondary" size="sm" className="text-[11px]" onClick={() => setTransformJsonOpen(!transformJsonOpen)}>
                      {transformJsonOpen ? 'Hide chain JSON' : 'Chain JSON'}
                    </Button>
                  </div>
                  <p className="mt-1 text-[11px] leading-relaxed text-muted-foreground" data-testid="wizard-dryrun-scope-hint">
                    {t('wizard.dryRunScope')}
                  </p>
                  {transformJsonOpen && (
                    <>
                      <Textarea
                        data-testid="wizard-transform-json"
                        className={cn('min-h-28 w-full font-mono text-xs', !transformsParse.ok && 'border-rose-400 ring-1 ring-rose-200')}
                        value={transformsText}
                        onChange={(e) => { setWizardTouched(true); setTransformsText(e.target.value); }}
                      />
                      {!transformsParse.ok && (
                        <div data-testid="wizard-transforms-parse-error" className="mt-1 rounded border border-rose-300 bg-rose-50 px-2 py-1 font-mono text-[11px] text-rose-700 dark:border-rose-900 dark:bg-rose-950/30 dark:text-rose-300">
                          {transformsParse.error}
                        </div>
                      )}
                    </>
                  )}
                  {dryRunResult !== null && (
                    <div className="rounded-lg border border-primary/20 bg-accent/40 p-3">
                      <div className="mb-2 text-xs font-semibold text-primary">{t('wizard.dryRunOutput')}</div>
                      <pre className="max-h-56 overflow-auto text-xs">{prettyJSON(dryRunResult)}</pre>
                    </div>
                  )}
                </div>
              )}
            </div>
            )}

            {/* Safety */}
            {step === 'safety' && (
            <div id="wizard-section-safety" className="ring-1 ring-primary/20 rounded-lg p-1">
              <h3 className="mb-1 text-lg font-semibold">{t('wizard.stepSafety')}</h3>
              <p className="mb-3 text-sm text-muted-foreground">{t('wizard.safetyHint')}</p>
              <div className="rounded-lg border border-border bg-card p-3" data-testid="wizard-runtime-safety">
                <div className="mb-3 text-xs font-semibold">{t('wizard.runtimeDefaults')}</div>
                <div className="grid gap-3 sm:grid-cols-3">
                  <label className="block text-xs text-muted-foreground">
                    <span className="mb-1 block font-medium">{t('wizard.fieldBatchSize')}</span>
                    <Input
                      data-testid="wizard-batch-size"
                      type="number"
                      min={1}
                      value={batchSize}
                      onChange={(e) => { setRuntimeTouched(true); setBatchSize(positiveIntValue(e.target.value, batchSize)); }}
                    />
                  </label>
                  <label className="block text-xs text-muted-foreground">
                    <span className="mb-1 block font-medium">{t('wizard.fieldCheckpointSec')}</span>
                    <Input
                      data-testid="wizard-checkpoint-sec"
                      type="number"
                      min={1}
                      value={checkpointIntervalSec}
                      onChange={(e) => {
                        setRuntimeTouched(true);
                        setCheckpointIntervalSec(positiveIntValue(e.target.value, checkpointIntervalSec));
                      }}
                    />
                  </label>
                  <label className="flex items-center gap-2 rounded border border-border bg-muted/40 px-3 py-2 text-xs font-medium">
                    <input
                      data-testid="wizard-dlq-enabled"
                      type="checkbox"
                      checked={dlqEnabled}
                      onChange={(e) => {
                        setWizardTouched(true);
                        if (!e.target.checked && dlqEnabled) {
                          setPendingDlqDisable(true);
                          return;
                        }
                        setDlqEnabled(e.target.checked);
                      }}
                    />
                    {t('wizard.dlqEnabled')}
                  </label>
                </div>
                <button
                  type="button"
                  data-testid="wizard-runtime-more-toggle"
                  className="mt-2 text-[11px] font-medium text-muted-foreground underline-offset-2 hover:underline"
                  onClick={() => setRuntimeMoreOpen((v) => !v)}
                >
                  {runtimeMoreOpen ? t('wizard.hideRetryBackpressure') : t('wizard.retryBackpressureOptions')}
                </button>
                {runtimeMoreOpen && (
                  <div data-testid="wizard-runtime-advanced" className="mt-2 grid gap-3 rounded border border-dashed border-border p-2 sm:grid-cols-2 lg:grid-cols-4">
                    <label className="block text-xs text-muted-foreground">
                      <span className="mb-1 block font-medium">{t('wizard.fieldRetryMaxAttempts')}</span>
                      <Input
                        data-testid="wizard-retry-max-attempts"
                        type="number" min={1}
                        value={retryMaxAttempts}
                        onChange={(e) => { setRuntimeTouched(true); setRetryMaxAttempts(positiveIntValue(e.target.value, retryMaxAttempts)); }}
                      />
                    </label>
                    <label className="block text-xs text-muted-foreground">
                      <span className="mb-1 block font-medium">{t('wizard.fieldRetryInitialMs')}</span>
                      <Input
                        data-testid="wizard-retry-initial-ms"
                        type="number" min={1}
                        value={retryInitialMs}
                        onChange={(e) => { setRuntimeTouched(true); setRetryInitialMs(positiveIntValue(e.target.value, retryInitialMs)); }}
                      />
                    </label>
                    <label className="block text-xs text-muted-foreground">
                      <span className="mb-1 block font-medium">{t('wizard.fieldRetryMaxMs')}</span>
                      <Input
                        data-testid="wizard-retry-max-ms"
                        type="number" min={1}
                        value={retryMaxMs}
                        onChange={(e) => { setRuntimeTouched(true); setRetryMaxMs(positiveIntValue(e.target.value, retryMaxMs)); }}
                      />
                    </label>
                    <label className="block text-xs text-muted-foreground">
                      <span className="mb-1 block font-medium">{t('wizard.fieldBackpressureBuffer')}</span>
                      <Input
                        data-testid="wizard-backpressure-buffer"
                        type="number" min={1}
                        value={backpressureBuffer}
                        onChange={(e) => { setRuntimeTouched(true); setBackpressureBuffer(positiveIntValue(e.target.value, backpressureBuffer)); }}
                      />
                    </label>
                    <p className="col-span-full text-[11px] leading-relaxed text-muted-foreground">
                      Defaults follow the spec (retry 3 / 100ms–1000ms, buffer 100). Raise retry limits only when transient sink outages are expected; each retry may re-deliver records (at-least-once).
                    </p>
                    {/* UI-G.1: restart policy as a real form (JSON kept in sync
                        as the single source of truth for roundtrips). */}
                    <div className="col-span-full mt-1 space-y-2 rounded border border-border p-2" data-testid="wizard-restart-policy-form">
                      <label className="block text-xs text-muted-foreground">
                        <span className="mb-1 block font-medium">{t('wizard.restartPolicyMode')}</span>
                        <select
                          data-testid="wizard-restart-mode"
                          className="w-full rounded-md border border-border bg-transparent px-2 py-1.5 text-sm"
                          value={restartMode}
                          onChange={(e) => { setWizardTouched(true); onRestartModeChange(e.target.value); }}
                        >
                          <option value="never">{t('wizard.restartModeNever')}</option>
                          <option value="on-failure">{t('wizard.restartModeOnFailure')}</option>
                          <option value="always">{t('wizard.restartModeAlways')}</option>
                        </select>
                      </label>
                      {restartMode !== 'never' && (
                        <div className="grid gap-2 sm:grid-cols-2 lg:grid-cols-4">
                          <label className="block text-xs text-muted-foreground">
                            <span className="mb-1 block font-medium">{t('wizard.restartMaxRestarts')}</span>
                            <Input data-testid="wizard-restart-max-restarts" type="number" min={0}
                              value={Number(restartPolicy?.max_restarts ?? 3)}
                              onChange={(e) => setRestartField({ max_restarts: positiveIntValue(e.target.value, Number(restartPolicy?.max_restarts ?? 3)) })} />
                          </label>
                          <label className="block text-xs text-muted-foreground">
                            <span className="mb-1 block font-medium">{t('wizard.restartInitialDelay')}</span>
                            <Input data-testid="wizard-restart-initial-delay" type="number" min={1}
                              value={Number(restartPolicy?.initial_delay_ms ?? 1000)}
                              onChange={(e) => setRestartField({ initial_delay_ms: positiveIntValue(e.target.value, Number(restartPolicy?.initial_delay_ms ?? 1000)) })} />
                          </label>
                          <label className="block text-xs text-muted-foreground">
                            <span className="mb-1 block font-medium">{t('wizard.restartMaxDelay')}</span>
                            <Input data-testid="wizard-restart-max-delay" type="number" min={1}
                              value={Number(restartPolicy?.max_delay_ms ?? 30000)}
                              onChange={(e) => setRestartField({ max_delay_ms: positiveIntValue(e.target.value, Number(restartPolicy?.max_delay_ms ?? 30000)) })} />
                          </label>
                          <label className="block text-xs text-muted-foreground">
                            <span className="mb-1 block font-medium">{t('wizard.restartBackoff')}</span>
                            <Input data-testid="wizard-restart-backoff" type="number" min={1} step={0.5}
                              value={Number(restartPolicy?.backoff_multiplier ?? 2)}
                              onChange={(e) => setRestartField({ backoff_multiplier: Number(e.target.value) || 2 })} />
                          </label>
                        </div>
                      )}
                      <p className="text-[11px] leading-relaxed text-muted-foreground" data-testid="wizard-restart-help">
                        {t('wizard.restartPolicyHint')}
                      </p>
                    </div>
                  </div>
                )}
              </div>
              <div className="mt-3 flex flex-wrap gap-2">
                <Button
                  data-testid="wizard-validate"
                  variant="secondary"
                  disabled={Boolean(busy)}
                  onClick={() => validate().catch(() => {})}
                >
                  Validate + preflight
                </Button>
                <Button
                  variant="secondary"
                  size="sm"
                  className="text-[11px]"
                  data-testid="wizard-advanced-checks"
                  onClick={() => setSafetyMoreOpen(!safetyMoreOpen)}
                >
                  {safetyMoreOpen ? t('wizard.hideOptions') : t('wizard.advancedChecks')}
                </Button>
              </div>
              {result && (
                <div
                  data-testid="wizard-preflight-result"
                  className={cn(
                    'mt-3 max-h-[min(58vh,620px)] overflow-y-auto rounded-lg border p-3',
                    result.valid === false
                      ? 'border-rose-200 bg-rose-50 dark:border-rose-900 dark:bg-rose-950/30'
                      : 'border-emerald-200 bg-emerald-50 dark:border-emerald-900 dark:bg-emerald-950/30',
                  )}
                >
                  <div className="mb-2 flex items-start justify-between gap-2">
                    <div className="text-sm font-semibold">
                      {result.valid === false
                        ? 'Preflight failed'
                        : validatedNotReady
                          ? `Validated with reachability warnings — not ready to start (${reachabilityWarnings.length})`
                          : result.preflight?.tables?.some((table) => table.status === 'unknown')
                            ? t('wizard.tablesUnverified')
                            : result.preflight?.issues?.some((issue) => issue.level === 'warning') || result.preflight?.guidance?.some((item) => item.level === 'warning')
                              ? t('wizard.checkWarnings')
                            : t('wizard.configurationChecked')}{' '}
                      · {result.preflight?.summary || 'validation complete'}
                      <span className="ml-2 text-[11px] font-normal opacity-75">
                        {(result.errors?.length || 0) + (result.warnings?.length || 0) + (result.preflight?.issues?.length || 0) + validationFieldIssues.length} issue(s)
                      </span>
                    </div>
                    <Button variant="ghost" size="sm" className="h-7 px-2" onClick={() => setResult(null)}>✕</Button>
                  </div>
                  <p data-testid="wizard-check-boundary" className="text-xs">{t('wizard.checkBoundary')}</p>
                  {(result.errors || []).map((msg, i) => (
                    <div key={`error-${i}`} className="break-words whitespace-pre-wrap text-xs text-rose-700">{msg}</div>
                  ))}
                  {!!result.preflight?.tables?.length && (
                    <div className="mt-3 space-y-3" data-testid="wizard-table-preflight">
                      <div className="font-semibold">{t('wizard.tablePreflight')}</div>
                      {result.preflight.tables.map((table) => (
                        <div key={table.source_table} className="border-t border-border pt-3 text-xs" data-testid={`preflight-table-${table.source_table}`} data-status={table.status}>
                          <div className="flex flex-wrap items-center justify-between gap-2">
                            <span className="font-mono font-semibold">{table.source_table} → {table.target_table || t('wizard.targetUnknown')}</span>
                            <span>{t(`wizard.tableStatus.${table.status}`)}</span>
                          </div>
                          <div className="mt-1">{t('wizard.tableKeys')}: {table.sink_keys?.join(', ') || '—'} · {t('wizard.tableSnapshot')}: {table.snapshot.kind} · {t('wizard.tableSchema')}: {t(`wizard.tableSchema.${table.schema_status}`)}</div>
                          <div className="mt-1 text-muted-foreground">{table.version_mode} · {table.version_column} / {table.delete_column}</div>
                          {(table.issues || []).map((issue, index) => <div key={index} className="mt-2 break-words">{issue.message}{issue.remediation && <div className="text-muted-foreground">{issue.remediation}</div>}</div>)}
                          {table.ddl_preview && <details className="mt-2"><summary className="cursor-pointer">{t('wizard.tableDDL')}</summary><pre className="mt-2 overflow-auto whitespace-pre-wrap font-mono">{table.ddl_preview.statements?.join('\n')}</pre>{table.ddl_preview.warnings?.map((warning, index) => <div key={index}>{warning}</div>)}</details>}
                        </div>
                      ))}
                    </div>
                  )}
                  {!!result.warnings?.length && <details open={!result.preflight?.tables?.length} className="mt-3 text-xs">
                    <summary className="cursor-pointer font-semibold">{t('wizard.otherNotices')} ({result.warnings.length})</summary>
                    {result.warnings.map((msg, i) => <div key={`warning-${i}`} className="mt-2 break-words whitespace-pre-wrap">{msg}</div>)}
                  </details>}
                  {(result.preflight?.issues || []).map((issue, i) => (
                    <div key={`issue-${i}`} className="mt-2 rounded border border-border bg-card/70 p-2 text-xs">
                      <div className="font-semibold">{issue.level} · {issue.check}</div>
                      <div className="break-words whitespace-pre-wrap">{issue.message}</div>
                      {issue.remediation && <div className="mt-1 break-words whitespace-pre-wrap text-muted-foreground">Fix: {issue.remediation}</div>}
                    </div>
                  ))}
                  {validationFieldIssues.map((issue, i) => (
                    <details key={`field-${i}`} open={issue.level === 'error' || !result.preflight?.tables?.length} className="mt-2 rounded border border-border bg-card/70 p-2 text-xs">
                      <summary className="cursor-pointer font-semibold">{issue.field} · {issue.check || 'field validation'}</summary>
                      <div className="break-words whitespace-pre-wrap">{issue.message}</div>
                      {issue.remediation && <div className="mt-1 break-words whitespace-pre-wrap text-muted-foreground">Fix: {issue.remediation}</div>}
                      {issue.field && (
                        <Button variant="link" size="sm" className="h-auto px-0 py-0 text-xs" onClick={() => navigateToIssue(issue)}>
                          {t('wizard.openField')}
                        </Button>
                      )}
                    </details>
                  ))}
                  {(result.preflight?.recommendations || []).map((rec, i) => (
                    <div key={`recommendation-${rec.path}-${i}`} className="mt-2 rounded border border-border bg-card/70 p-2 text-xs">
                      <div className="flex items-start justify-between gap-2">
                        <div>
                          <div className="font-semibold">{rec.safety || 'review'} · {rec.path}</div>
                          <div className="break-words whitespace-pre-wrap">{rec.reason}</div>
                        </div>
                        <Button variant="secondary" size="sm" className="shrink-0 text-[11px]" onClick={() => applyPreflightRecommendation(rec)}>
                          Apply
                        </Button>
                      </div>
                    </div>
                  ))}
                </div>
              )}
              {safetyMoreOpen && (
                <div className="mt-3 space-y-3 rounded-lg border border-dashed border-border p-3">
                  <div className="mb-1 flex items-center justify-between gap-2">
                    <label className="block text-xs font-medium text-muted-foreground">{yamlDirty ? 'Hand-edited YAML (form frozen)' : 'Generated YAML'}</label>
                    <div className="flex gap-1">
                      {yamlDirty && (
                        <Button variant="outline" size="sm" data-testid="wizard-yaml-discard" onClick={discardYamlEdits}>
                          Discard YAML edits
                        </Button>
                      )}
                      <Button variant="secondary" size="sm" onClick={syncFromYaml}>
                        Apply YAML to form
                      </Button>
                    </div>
                  </div>
                  {yamlDirty && (
                    <div data-testid="wizard-yaml-dirty-banner" className="rounded border border-amber-200 bg-amber-50 px-3 py-2 text-xs text-amber-800 dark:border-amber-900 dark:bg-amber-950/30 dark:text-amber-300">
                      {t('wizard.yamlDirtyHint')}
                    </div>
                  )}
                  {yamlDirty && !yamlParse.ok && (
                    <div data-testid="wizard-yaml-parse-error" className="rounded border border-rose-300 bg-rose-50 px-3 py-2 font-mono text-xs text-rose-700 dark:border-rose-900 dark:bg-rose-950/30 dark:text-rose-300">
                      YAML parse error: {yamlParse.error}
                    </div>
                  )}
                  {/* UI-G.2: read-only mirror of the wizard-held restart_policy
                      (the structured form is the editing surface). Kept so the
                      YAML roundtrip state is visible next to the YAML editor. */}
                  <div className="rounded border border-border bg-card/70 p-2 text-xs">
                    <div className="mb-1 font-medium text-muted-foreground">{t('wizard.restartPolicyField')}</div>
                    <div data-testid="wizard-restart-policy" className="font-mono text-[11px] text-muted-foreground">
                      {restartPolicyText.trim() ? restartPolicyText.trim() : t('wizard.restartPolicyNotConfigured')}
                    </div>
                  </div>
                  <Textarea
                    data-testid="wizard-yaml"
                    className={cn('min-h-40 w-full font-mono text-xs', yamlDirty && !yamlParse.ok && 'border-rose-400 ring-1 ring-rose-200')}
                    value={yamlText}
                    onChange={(e) => {
                      setYamlText(e.target.value);
                      setYamlDirty(true);
                    }}
                  />
                  {(result?.preflight?.guidance || []).map((item, i) => (
                    <div key={`guidance-${i}`} className="rounded border border-border bg-card/70 p-2 text-xs">
                      <div className="font-semibold">{item.level} · {item.category} · {item.code}</div>
                      <div>{item.message}</div>
                    </div>
                  ))}
                  {(result?.preflight?.readiness || []).map((connector, i) => (
                    <div key={`readiness-${connector.kind}-${connector.type}-${i}`} className="rounded border border-border bg-card/70 p-2 text-xs">
                      <div className="font-semibold">{connector.kind} · {connector.type} · {connector.maturity} · {connector.status}</div>
                      {connector.summary && <div>{connector.summary}</div>}
                    </div>
                  ))}
                </div>
              )}
            </div>
            )}

            {/* Confirm */}
            {step === 'confirm' && (
            <div id="wizard-section-confirm" className="ring-1 ring-primary/20 rounded-lg p-1">
              <h3 className="mb-1 text-lg font-semibold">{t('wizard.stepConfirm')}</h3>
              <p className="mb-4 text-sm text-muted-foreground">{t('wizard.confirmHint')}</p>
              <div className="space-y-3 rounded-lg border border-border bg-muted/30 p-4 text-sm" data-testid="wizard-confirm-summary">
                {!submissionMatchesForm && (
                  <div className="rounded border border-amber-200 bg-amber-50 px-2 py-1 text-xs text-amber-800 dark:border-amber-900 dark:bg-amber-950/30 dark:text-amber-300">
                    {t('wizard.confirmFromYaml')}
                  </div>
                )}
                <div className="flex justify-between gap-3">
                  <span className="text-muted-foreground">{t('wizard.fieldName')}</span>
                  <span className="font-semibold">{submittedName}</span>
                </div>
                <div className="flex justify-between gap-3">
                  <span className="text-muted-foreground">{t('wizard.fieldPath')}</span>
                  <span className="text-right font-mono text-xs">{summaryPath}</span>
                </div>
                <div className="flex justify-between gap-3">
                  <span className="text-muted-foreground">{t('wizard.fieldRuntimeSummary')}</span>
                  <span className="tabular" data-testid="wizard-confirm-runtime">
                    {submittedBatch} / {submittedCheckpoint}s / {submittedDlq}
                  </span>
                </div>
                <div className="flex justify-between gap-3">
                  <span className="text-muted-foreground">{t('wizard.fieldWriteMode')}</span>
                  <span className="font-mono text-xs" data-testid="wizard-confirm-write-mode">{submittedWriteMode}</span>
                </div>
                <div className="flex justify-between gap-3">
                  <span className="text-muted-foreground">{t('wizard.fieldRetryBuffer')}</span>
                  <span className="font-mono text-xs" data-testid="wizard-confirm-retry">{submittedRetrySummary}</span>
                </div>
                <div className="flex justify-between gap-3">
                  <span className="text-muted-foreground">{t('wizard.fieldRestartPolicy')}</span>
                  <span className="font-mono text-xs" data-testid="wizard-confirm-restart">{submittedRestartSummary}</span>
                </div>
                {submittedSchedule && (
                  <div className="flex justify-between gap-3">
                    <span className="text-muted-foreground">{t('wizard.fieldSchedule')}</span>
                    <span className="font-mono text-xs" data-testid="wizard-confirm-schedule">{submittedSchedule}</span>
                  </div>
                )}
                <div className="flex justify-between gap-3">
                  <span className="text-muted-foreground">{t('wizard.fieldTemplate')}</span>
                  <span>{template.id}</span>
                </div>
              </div>
              <div className="mt-4 flex flex-wrap gap-2">
                {validatedNotReady ? (
                  <>
                    <Button
                      data-testid="wizard-create-no-start"
                      disabled={Boolean(busy) || (!pendingSubmission && wizardBlocked) || submissionIdentityError}
                      onClick={() => createPipeline(false)}
                    >
                      {t('wizard.createWithoutStarting')}
                    </Button>
                    <Button
                      data-testid="wizard-create-start"
                      disabled={Boolean(busy) || (!pendingSubmission && wizardBlocked) || !startDespiteWarnings}
                      onClick={createAndStart}
                    >
                      Start despite warnings
                    </Button>
                    <label className="flex items-center gap-2 text-xs text-muted-foreground" data-testid="wizard-start-despite-warning">
                      <input
                        type="checkbox"
                        checked={startDespiteWarnings}
                        onChange={(e) => setStartDespiteWarnings(e.target.checked)}
                      />
                      {t('wizard.startDespiteWarnings')}
                    </label>
                  </>
                ) : (
                  <Button
                    data-testid="wizard-create-start"
                    disabled={Boolean(busy) || (!pendingSubmission && wizardBlocked) || submissionIdentityError}
                    onClick={createAndStart}
                  >
                    Create and start
                  </Button>
                )}
                <Button
                  variant="outline"
                  size="default"
                  data-testid="wizard-open-dag"
                  onClick={() => {
                    // UI-A.1: hand the current draft spec to the DAG editor via
                    // sessionStorage instead of dropping it on the floor (the
                    // old flow navigated to designer with editTarget=<draft
                    // name>, which loads nothing and shows an empty canvas).
                    try {
                      const spec = yamlDirty ? YAML.parse(yamlText) : buildSpec();
                      window.sessionStorage.setItem('etl_dag_seed_v1', JSON.stringify({
                        spec,
                        from: 'wizard',
                        savedAt: new Date().toISOString(),
                      }));
                    } catch {
                      /* keep form state; designer will start empty */
                    }
                    saveDraftAndExit();
                    navigate({ page: 'designer' });
                  }}
                >
                  <GitBranch className="h-4 w-4" /> {t('wizard.openAdvancedDag')}
                </Button>
              </div>
            </div>
            )}

            {/* Step nav footer */}
            <div className="flex flex-wrap items-center justify-between gap-2 border-t border-border pt-4">
              <Button variant="ghost" size="sm" onClick={goBack} disabled={stepIndex === 0}>
                <ArrowLeft className="h-4 w-4" /> {t('wizard.prev')}
              </Button>
              {step !== 'confirm' ? (
                <Button size="sm" onClick={goNext} data-testid="wizard-next" disabled={configBlocked} title={configBlocked ? 'Fix invalid configuration text before continuing' : undefined}>
                  {t('wizard.next')} <ArrowRight className="h-4 w-4" />
                </Button>
              ) : (
                <span className="text-xs text-muted-foreground">{t('wizard.readyHint')}</span>
              )}
            </div>
          </div>

          {/* Right summary */}
          <aside className="hidden border-l border-border bg-muted/30 p-5 xl:block" data-testid="wizard-summary">
            <h3 className="mb-3 text-xs font-semibold uppercase tracking-wide text-muted-foreground">
              {t('wizard.summary')}
            </h3>
            <div className="space-y-3 text-sm">
              <div>
                <div className="text-[11px] text-muted-foreground">{t('wizard.fieldName')}</div>
                <div className="font-semibold">{name || '—'}</div>
              </div>
              {/* Only reflect what the user has actually reached: the draft keeps
                  the previous run's source/sink, and showing them at step 1 made
                  the wizard look pre-configured. */}
              <div>
                <div className="text-[11px] text-muted-foreground">{t('wizard.fieldSource')}</div>
                <div className="rounded-md bg-card px-2 py-1.5 text-xs">
                  {stepIndex >= 1 ? (
                    <>
                      {sourceType}
                      {sourceConnection ? ` · ${sourceConnection}` : ''}
                    </>
                  ) : (
                    <span className="text-muted-foreground">{t('wizard.notSelected')}</span>
                  )}
                </div>
              </div>
              <div>
                <div className="text-[11px] text-muted-foreground">{t('wizard.fieldTransform')}</div>
                <div className="rounded-md bg-card px-2 py-1.5 text-xs">
                  {stepIndex >= 3 ? (
                    transformConfigs.map((x) => x.type).join(' → ') || '—'
                  ) : (
                    <span className="text-muted-foreground">{t('wizard.notSelected')}</span>
                  )}
                </div>
              </div>
              <div>
                <div className="text-[11px] text-muted-foreground">{t('wizard.fieldSink')}</div>
                <div className="rounded-md bg-card px-2 py-1.5 text-xs">
                  {stepIndex >= 2 ? (
                    <>
                      {sinkType}
                      {sinkConnection ? ` · ${sinkConnection}` : ''}
                    </>
                  ) : (
                    <span className="text-muted-foreground">{t('wizard.notSelected')}</span>
                  )}
                </div>
              </div>
              <div className="rounded-md border border-border bg-card p-3 text-xs text-muted-foreground">
                batch {batchSize} · cp {checkpointIntervalSec}s · DLQ {dlqEnabled ? 'on' : 'off'}
              </div>
              <a
                href="/api/v2/docs"
                target="_blank"
                rel="noreferrer"
                className="inline-flex text-xs font-medium text-primary hover:underline"
                data-testid="wizard-docs-link"
              >
                API docs
              </a>
            </div>
          </aside>
        </div>
      </div>
    </div>
  );
}

function PlayIcon() {
  return (
    <svg viewBox="0 0 24 24" className="h-3.5 w-3.5 fill-current" aria-hidden>
      <path d="M8 5v14l11-7z" />
    </svg>
  );
}


// ════════════════════════════════════════════════
