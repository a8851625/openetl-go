#!/usr/bin/env python3
"""FR-C1.2 real first-run status: empty, delayed HTTP sink, DLQ and multi-table."""
import argparse
import json
from pathlib import Path
import traceback

from first_sync_smoke import PIPELINE
from first_sync_ui_e2e import SOURCE,SINK
from multi_table_ui_e2e import MultiTableUI,TABLES,NAME
from submission_ui_e2e import SubmissionUI


class FirstRunUI(MultiTableUI):
    def __init__(self,cli,image,out,proxy):
        super().__init__(cli,image,out,'first-run')
        self.proxy=proxy;self.proxy_container=None
        self.receipt.update(format='openetl-first-run-status-ui/v1')

    def select_task(self,name,target,source_table='orders',sink=SINK):
        self.browser('goto',self.url+'/#/pipelines/new?step=scenario')
        self.ui('choose_real_tables_'+name,
            "await page.getByTestId('wizard-pipeline-name').fill("+json.dumps(name)+");\n"
            "await page.getByTestId('wizard-step-source').click();\n"
            "await page.getByTestId('wizard-source-connection').selectOption('"+SOURCE+"');\n"
            "await page.getByTestId('source-intro-table').selectOption("+json.dumps(source_table)+");\n"
            "await page.getByTestId('wizard-step-sink').click();\n"
            "await page.getByTestId('wizard-sink-connection').selectOption("+json.dumps(sink)+");\n"
            "await page.getByTestId('sink-context').waitFor();\n"
            "await page.locator('[data-field-path=\"sink.config.table\"] input').fill("+json.dumps(target)+");\n"
            "await page.getByTestId('wizard-step-safety').click();\n"
            "await page.getByTestId('wizard-validate').click();\n"
            "await page.getByTestId('wizard-preflight-result').waitFor();\n"
            "await page.getByTestId('wizard-step-confirm').click();")
        self.ui('start_selected_task_'+name,"await page.getByTestId('wizard-create-start').click();")
        return self.wait(name+' starts',lambda:row if (row:=self.pipeline_named(name)) and row['status']=='running' else None)

    def first_run(self,id):return self.http('GET','pipelines/'+id+'/first-run')[1]

    def wait_stage(self,id,stage):
        return self.wait('first-run '+stage,lambda:report if (report:=self.first_run(id))['stage']==stage else None)

    def run(self):
        self.prepare();self.started=True;self.compose('up','-d','mysql','clickhouse')
        if Path(self.cli).name=='podman':
            for name in ['mysql','clickhouse']:
                self.wait('actual '+name+' health',lambda name=name:self.command([self.cli,'healthcheck','run',self.project+'-'+name],check=False).returncode==0)
        self.compose('up','-d');self.wait_ready();self.wait_rows(self.source_rows(),'initial_baseline')
        self.capture_executable();demo=self.pipeline_named(PIPELINE);self.http('POST','pipelines/'+demo['id']+'/stop')
        self.setup_catalog();self.source('CREATE TABLE dzh3136_go.orders_empty LIKE dzh3136_go.orders;')
        self.browser_started=True;self.browser('open',self.url+'/#/settings');self.browser('localstorage-set','etl_lang','en');self.browser('reload')
        self.ui('login_actual_app',"await page.getByTestId('settings-token-input').fill("+json.dumps(self.token)+");\n"
            "await page.getByTestId('settings-remember-token').check();\n"
            "await page.getByRole('button',{name:'Save Token',exact:true}).click();")

        task=self.select_task('fr-first-normal','fr_first_normal')
        report=self.wait_stage(task['id'],'written_pending_verification')
        self.check('normal_current_generation_ack_is_not_match',report['current_run_known'] and report['generation']==task['generation'] and report['acknowledged']>0)
        self.match_table('fr_first_normal','normal_100_rows_match')
        self.ui('overview_explains_first_ack_and_verification',"await page.getByTestId('first-run-status').waitFor();\n"
            "await page.getByTestId('first-run-stage').filter({hasText:'acknowledged writes'}).waitFor();\n"
            "await page.getByTestId('first-run-verify').click();\n"
            "await page.getByTestId('detail-integrity-panel').waitFor();")

        empty=self.select_task('fr-first-empty','fr_first_empty','orders_empty')
        report=self.wait_stage(empty['id'],'empty_source_target_missing')
        self.check('empty_source_missing_target_is_not_failure_or_match',report['acknowledged']==0 and report['tables'][0]['empty_snapshot'] and report['tables'][0]['target_exists'] is False and self.pipeline_named('fr-first-empty')['status']=='running')
        self.ui('empty_missing_target_visible',"await page.getByTestId('first-run-stage').filter({hasText:'has not been created'}).waitFor();")
        _,spec=self.http('GET','pipelines/'+empty['id']+'/spec')
        _,preflight=self.http('POST','specs/validate',{'spec':spec.get('spec',spec)})
        ddl=preflight.get('preflight',{}).get('ddl_preview',{}).get('statements',[])
        if not ddl:
            for table in preflight.get('preflight',{}).get('tables',[]):ddl.extend(table.get('ddl_preview',{}).get('statements',[]))
        self.check('empty_target_uses_real_preflight_ddl',bool(ddl))
        for statement in ddl:self.target(statement)
        report=self.wait_stage(empty['id'],'empty_source_pending_verification')
        _,verified=self.http('POST','pipelines/'+empty['id']+'/reconcile',{'tables':['orders_empty'],'deep':True})
        self.check('empty_existing_target_can_verify_zero_zero',report['tables'][0]['target_exists'] is True and verified['verdict']=='match' and verified['tables'][0]['source_rows']==verified['tables'][0]['target_rows']==0)

        info=json.loads(self.command([self.cli,'inspect',self.project+'-etl']).stdout)[0]
        networks=info['NetworkSettings']['Networks']
        if len(networks)!=1 or not next(iter(networks)).startswith(self.project):
            raise RuntimeError('refusing an unexpected or unowned proxy network')
        network=next(iter(networks))
        self.proxy_container=self.project+'-slow-target'
        self.command([self.cli,'run','-d','--name',self.proxy_container,'--network',network,'-v',str(self.proxy.resolve())+':/proxy:ro','--entrypoint','/proxy','docker.io/library/alpine:3.19','--target','http://clickhouse:8123','--delay','8s'])
        self.http('POST','connections',{'name':'fr-slow-sink','kind':'sink','type':'clickhouse','config':{'host':self.proxy_container,'port':18123,'protocol':'http','user':'default','password':self.ch_password,'database':'dzh3136_go'}})
        slow=self.select_task('fr-first-slow','fr_first_slow',sink='fr-slow-sink')
        report=self.wait_stage(slow['id'],'in_flight')
        self.check('snapshot_read_complete_is_not_slow_sink_ack',report['read']>0 and report['acknowledged']==0 and any(table['read_complete'] for table in report['tables']))
        self.ui('slow_sink_read_not_ack_visible',"await page.getByTestId('first-run-stage').filter({hasText:'not acknowledged'}).waitFor();")
        report=self.wait_stage(slow['id'],'written_pending_verification');self.match_table('fr_first_slow','delayed_real_sink_all_100_rows')

        self.target("ALTER TABLE dzh3136_go.fr_first_normal ADD CONSTRAINT reject_fr_row CHECK id!=101")
        self.source("INSERT INTO dzh3136_go.orders VALUES(101,1,10100,'fr-new','2026-11-28 00:00:00')")
        report=self.wait_stage(task['id'],'needs_attention')
        self.check('retained_dlq_does_not_claim_success',report['dlq_count'] is not None and report['dlq_count']>0)
        self.target('ALTER TABLE dzh3136_go.fr_first_normal DROP CONSTRAINT reject_fr_row')
        self.http('POST','dlq/'+task['id']+'/replay')
        self.match_table('fr_first_normal','real_dlq_replay_restores_all_rows')

        self.catalog();self.selection()
        self.browser('goto',self.url+'/#/pipelines/'+self.pipeline_id+'/overview')
        report=self.wait('all multi-table acknowledgements',lambda:report if (report:=self.first_run(self.pipeline_id))['current_run_known'] and len(report['tables'])==3 and all(table['acknowledged']>0 for table in report['tables']) else None)
        self.check('multi_table_progress_keeps_real_scope',set(table['source_table'].split('.')[-1] for table in report['tables'])==set(TABLES) and report['stage']=='written_pending_verification')
        self.ui('three_table_states_in_same_detail',"await page.getByTestId('first-run-table').nth(2).waitFor();\nif (await page.getByTestId('first-run-table').count()!==3) throw new Error('wrong table scope');")
        self.browser('screenshot','--filename',str(self.out/'first-run-multi.png'))
        self.receipt['result']='passed'

    def close(self):
        if self.proxy_container:self.command([self.cli,'rm','-f',self.proxy_container],check=False)
        super().close()


def main():
    p=argparse.ArgumentParser();p.add_argument('--cli',required=True);p.add_argument('--image',required=True);p.add_argument('--proxy',type=Path,required=True);p.add_argument('--out',type=Path,required=True);a=p.parse_args();a.out.mkdir(parents=True,exist_ok=False)
    probe=FirstRunUI(a.cli,a.image,a.out,a.proxy)
    try:probe.run()
    except Exception as error:
        probe.receipt.update(result='failed',error=probe.safe(error),error_trace=probe.safe(traceback.format_exc()));print('ERROR '+probe.safe(error),flush=True)
    finally:probe.close()
    return 0 if probe.receipt.get('result')=='passed' else 1

if __name__=='__main__':raise SystemExit(main())
