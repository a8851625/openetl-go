#!/usr/bin/env python3
"""Real FR-C1.3 persisted verification and freshness, using the full app."""
import argparse
import json
from pathlib import Path
import sqlite3
import traceback

from first_run_status_e2e import FirstRunUI
from multi_table_ui_e2e import NAME


class VerificationUI(FirstRunUI):
    def latest(self, id):
        return self.http('GET', 'pipelines/'+id+'/reconcile/latest')[1]['report']

    def run(self):
        super().run()
        self.receipt['result']='active'
        self.receipt['format']='openetl-verification-status-ui/v1'
        id=self.pipeline_id
        self.browser('goto',self.url+'/#/pipelines/'+id+'/integrity')
        self.ui('real_verification_is_saved',
            "await page.getByTestId('integrity-run').click();\n"
            "await page.getByTestId('integrity-report').waitFor();\n"
            "await page.getByTestId('integrity-freshness').filter({hasText:'Recent saved verification'}).waitFor();")
        report=self.latest(id)
        self.check('saved_match_binds_generation_version_and_tables',report['verdict']=='match' and report['verification']['persisted'] and report['verification']['state']=='recent' and report['verification']['identity']['generation']==self.pipeline_named(NAME)['generation'] and len(report['tables'])==3)
        finished=report['finished_at']
        self.browser('reload')
        self.ui('refresh_restores_saved_summary_without_query',"await page.getByTestId('integrity-freshness').filter({hasText:'Recent saved verification'}).waitFor();\nif (await page.getByTestId('integrity-table').count()!==3) throw new Error('saved scope lost');")
        self.check('refresh_keeps_original_query_time',self.latest(id)['finished_at']==finished)
        self.insert_multi_row('orders',301,'freshness_new_source_write')
        self.match('orders','freshness_new_write_arrives')
        report=self.wait('new write invalidates summary',lambda:report if (report:=self.latest(id))['verification']['state']=='historical' else None)
        self.check('new_write_keeps_historical_verdict_and_query_time',report['verdict']=='match' and report['finished_at']==finished)
        self.ui('observed_write_is_visible_as_historical',"await page.getByTestId('integrity-freshness').filter({hasText:'Historical result'}).waitFor();")
        self.http('POST','pipelines/'+id+'/reconcile',{'tables':['users'],'deep':True})
        subset=self.latest(id)
        self.check('latest_subset_keeps_exact_recorded_scope',len(subset['tables'])==1 and subset['tables'][0]['source_table']=='users')
        self.target("ALTER TABLE dzh3136_go.users_synced UPDATE name='fr-summary-real-diff' WHERE user_id=1 SETTINGS mutations_sync=2")
        _,diff=self.http('POST','pipelines/'+id+'/reconcile',{'tables':['users'],'deep':True,'sample_rows':20})
        stored=self.latest(id)
        self.check('real_content_difference_survives_summary',diff['verdict']=='content_mismatch' and stored['verdict']=='content_mismatch' and stored['tables'][0]['content_compared'] and not stored['tables'][0].get('row_diffs') and not stored['tables'][0].get('source_digest'))
        self.browser('reload')
        self.ui('refresh_preserves_real_difference',"await page.getByTestId('integrity-verdict').filter({hasText:'Content differs'}).waitFor();")
        # Actual connectivity failure; the previous match must not be retained.
        self.compose('stop','clickhouse')
        self.http('POST','pipelines/'+id+'/reconcile',{'tables':['users'],'deep':True},expected=400)
        failed=self.latest(id)
        self.check('real_read_failure_replaces_match_with_unknown',failed['verdict']=='error' and failed['verification']['state']=='unknown' and all(not table['target_rows_known'] for table in failed['tables']))
        self.compose('start','clickhouse')
        self.wait('actual clickhouse health after outage',lambda:self.command([self.cli,'healthcheck','run',self.project+'-clickhouse'],check=False).returncode==0)
        self.http('POST','pipelines/'+id+'/reconcile',{'tables':['orders'],'deep':True})
        before=self.latest(id)
        self.compose('restart','etl');self.wait_ready(NAME)
        after=self.latest(id)
        self.check('process_restart_recovers_historical_original_result',after['finished_at']==before['finished_at'] and after['verification']['state']=='historical' and after['pipeline_id']==id)
        self.browser('reload')
        self.ui('restart_history_is_visible',"await page.getByTestId('integrity-freshness').filter({hasText:'Historical result'}).waitFor();")
        self.compose('stop','etl')
        destination=self.private/'verification-state';destination.mkdir()
        self.command([self.cli,'cp',self.project+'-etl:/app/data/.',str(destination)])
        with sqlite3.connect(destination/'etl.db') as db:
            payloads=[row[0] for row in db.execute('SELECT summary_json FROM verification_summaries')]
        for payload in payloads:
            for excluded in [self.source_password,self.ch_password,'fr-summary-real-diff']:
                if excluded and excluded in payload:raise RuntimeError('excluded material in persisted summary')
            def check_fields(value):
                if isinstance(value,dict):
                    if set(value)&{'source_digest','target_digest','row_diffs','source_row','target_row'}:
                        raise RuntimeError('excluded business field in persisted summary')
                    for child in value.values():check_fields(child)
                elif isinstance(value,list):
                    for child in value:check_fields(child)
            check_fields(json.loads(payload))
        self.check('actual_sqlite_summary_contains_no_credentials_or_business_samples',bool(payloads))
        self.receipt['result']='passed'


def main():
    p=argparse.ArgumentParser();p.add_argument('--cli',required=True);p.add_argument('--image',required=True);p.add_argument('--proxy',type=Path,required=True);p.add_argument('--out',type=Path,required=True);a=p.parse_args();a.out.mkdir(parents=True,exist_ok=False)
    probe=VerificationUI(a.cli,a.image,a.out,a.proxy)
    try:probe.run()
    except Exception as error:
        probe.receipt.update(result='failed',error=probe.safe(error),error_trace=probe.safe(traceback.format_exc()));print('ERROR '+probe.safe(error),flush=True)
    finally:probe.close()
    return 0 if probe.receipt.get('result')=='passed' else 1

if __name__=='__main__':raise SystemExit(main())
