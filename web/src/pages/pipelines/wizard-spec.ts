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

export type SnapshotTableSelection = { name: string; primary_key?: readonly string[] };

export function selectedSnapshotTables(config: Spec): string[] {
  const value = Array.isArray(config.tables) ? config.tables
    : typeof config.tables === 'string' ? config.tables.split(',') : [];
  const names = value.filter((name): name is string => typeof name === 'string').map((name) => name.trim()).filter(Boolean);
  if (!names.length && typeof config.table === 'string' && config.table.trim()) names.push(config.table.trim());
  return [...new Set(names)];
}

/** Explicit selection owns tables; existing per-table key overrides keep their meaning. */
export function snapshotTablesConfig(current: Spec, tables: readonly SnapshotTableSelection[]): Spec {
  const selected = [...new Map(tables.map((table) => [table.name, table])).values()];
  const overrides = { ...object(current.pk_columns) };
  const previous = selectedSnapshotTables(current);
  // A legacy scalar key belongs to its previous single table, never every new table.
  if (previous.length === 1 && !overrides[previous[0]] && typeof current.pk_column === 'string' && current.pk_column) {
    overrides[previous[0]] = current.pk_column;
  }
  for (const table of selected) {
    if (!overrides[table.name] && table.primary_key?.length) overrides[table.name] = table.primary_key.join(',');
  }
  const result: Spec = { ...current, tables: selected.map((table) => table.name), pk_columns: overrides };
  if (selected.length === 1) {
    result.table = selected[0].name;
    result.pk_column = typeof overrides[selected[0].name] === 'string' ? String(overrides[selected[0].name]).split(',')[0] : '';
  } else {
    delete result.table;
    delete result.pk_column;
  }
  return result;
}

/** First-path defaults are recommendations, not permission to rewrite edited targets/keys. */
export function multiTableClickHouseConfig(current: Spec, preserveRouting: boolean, preserveKeys: boolean): Spec {
  const result = { ...current };
  if (!preserveRouting) {
    delete result.table;
    result.table_template = '{table}_synced';
  }
  if (!preserveKeys) {
    delete result.pk_columns;
    result.pk_columns_from_metadata = true;
  }
  return result;
}

export function connectionBehaviorConfig(defaults: Spec, current: Spec, connectionFields: readonly string[]): Spec {
  const result = { ...defaults, ...current };
  for (const field of connectionFields) delete result[field];
  return result;
}

/** Source data scope and explicitly selected table identities survive catalog refreshes. */
export function sourceConnectionConfig(defaults: Spec, current: Spec, connectionFields: readonly string[]): Spec {
  const result = connectionBehaviorConfig(defaults, current, connectionFields);
  if (typeof current.database === 'string' && current.database) result.database = current.database;
  if (selectedSnapshotTables(current).length > 1) {
    for (const field of ['table', 'pk_column']) {
      if (!(field in current)) delete result[field];
    }
  }
  return result;
}
