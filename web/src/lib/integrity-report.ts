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
