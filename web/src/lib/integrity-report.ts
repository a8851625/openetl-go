import type { ReconcileReport, ReconcileTableReport } from './types';

export function integrityContentKnown(table: ReconcileTableReport): boolean {
  return table.content_compared === true && table.comparison_scope === 'full_table_digest'
    && integrityCountsKnown(table)
    && Boolean(table.digest_method && table.digest_encoding);
}

export function integrityCountsKnown(table: ReconcileTableReport): boolean {
  return table.source_rows_known === true && table.target_rows_known === true;
}

export function integrityScopeKey(table: ReconcileTableReport): string {
  if (integrityContentKnown(table)) return 'integrity.scopeFull';
  if (table.comparison_scope === 'count_only') return 'integrity.scopeCount';
  return 'integrity.scopeUnknown';
}

export function integrityVerdictKey(verdict: string, contentKnown: boolean, countsKnown = false): string {
  if (verdict === 'match') {
    if (contentKnown) return 'integrity.contentMatch';
    return countsKnown ? 'integrity.countMatch' : 'integrity.unverified';
  }
  return `integrity.verdict.${verdict}`;
}

export function integrityReportCountsKnown(report: ReconcileReport): boolean {
  return report.tables.length > 0 && report.tables.every(integrityCountsKnown);
}

export function integrityReportContentKnown(report: ReconcileReport): boolean {
  return report.tables.length > 0 && report.tables.every(integrityContentKnown);
}

export function integrityReadKey(mode?: string): string {
  if (mode === 'table_rows') return 'integrity.readTable';
  if (mode === 'final_live_rows') return 'integrity.readCurrent';
  return 'integrity.readUnknown';
}

export function integritySelectedTables(configured: string[], checked: string[] | null, manual: string, manualMode: boolean): string[] {
  const selected = configured.length && !manualMode ? checked ?? configured : manual.split(',').map((table) => table.trim()).filter(Boolean);
  return [...new Set(selected)];
}

export function integrityReportMatchesTables(report: ReconcileReport, selected: string[]): boolean {
  if (!selected.length) return true; // legacy unspecified filter: server chooses the scope
  const actual = report.tables.map((table) => table.source_table);
  return actual.length === selected.length && new Set(actual).size === actual.length && selected.every((table) => actual.includes(table));
}
