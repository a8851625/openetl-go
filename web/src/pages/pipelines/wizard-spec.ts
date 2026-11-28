type Spec = Record<string, unknown>;

const object = (value: unknown): Spec =>
  value && typeof value === 'object' && !Array.isArray(value) ? value as Spec : {};

/** Structured fields own their edited values; unexposed spec fields survive. */
export function mergeWizardSpec(base: Spec | null, current: Spec): Spec {
  const result: Spec = { ...(base || {}), ...current };
  for (const key of ['source', 'sink']) {
    const previous = object(base?.[key]);
    const edited = object(current[key]);
    const endpoint = previous.type === edited.type ? { ...previous, ...edited } : { ...edited };
    // Removing/changing a connection must not resurrect the previous ref.
    delete endpoint.connection;
    delete endpoint.connection_ref;
    const reference = edited.connection ?? edited.connection_ref;
    if (reference) {
      const field = previous.connection_ref && !previous.connection ? 'connection_ref' : 'connection';
      endpoint[field] = reference;
    }
    result[key] = endpoint;
  }
  for (const key of ['retry', 'dlq']) {
    result[key] = { ...object(base?.[key]), ...object(current[key]) };
  }
  for (const key of ['restart_policy', 'table_mapping']) {
    if (!(key in current)) delete result[key];
  }
  if (base && 'tags' in base) result.tags = base.tags;
  return result;
}

export function isWizardSecretReference(value: unknown): boolean {
  return typeof value === 'string' && /^\$\{[A-Za-z_][A-Za-z0-9_]*\}$/.test(value);
}

/** Scrub the retained YAML spec before storing it in a browser draft. */
export function scrubWizardSpec(value: unknown, secretFields: ReadonlySet<string>): unknown {
  if (Array.isArray(value)) return value.map((entry) => scrubWizardSpec(entry, secretFields));
  if (!value || typeof value !== 'object') return value;
  const result: Spec = {};
  for (const [key, entry] of Object.entries(value)) {
    const sensitive = key !== 'secret_ref' && (secretFields.has(key) || /(password|passwd|secret|token|api[_-]?key|authorization|credential|dsn)/i.test(key));
    result[key] = sensitive && typeof entry === 'string' && entry && !isWizardSecretReference(entry)
      ? '__secret_omitted__' : scrubWizardSpec(entry, secretFields);
  }
  return result;
}

/** A table picked from introspection uses the connector's real key shape. */
export function snapshotTableConfig(current: Spec, table: string, primaryKey: readonly string[]): Spec {
  const overrides = { ...object(current.pk_columns) };
  if (primaryKey.length) overrides[table] = primaryKey.join(',');
  else delete overrides[table];
  return {
    ...current,
    table,
    tables: table ? [table] : [],
    pk_columns: overrides,
    // The per-table override owns composite keys; the legacy scalar remains
    // a valid value for older preflight clients and is not an invented key.
    pk_column: primaryKey[0] || '',
  };
}

export function connectionBehaviorConfig(defaults: Spec, current: Spec, connectionFields: readonly string[]): Spec {
  const result = { ...defaults, ...current };
  for (const field of connectionFields) delete result[field];
  return result;
}
