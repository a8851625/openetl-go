#!/usr/bin/env python3
"""FR-C1.1: owned full app, real DBs/UI, delayed and lost HTTP responses.

Routes forward to the real app; they only delay or discard responses. No
fabricated API outcome, UI-only runtime, or user database is used.
"""
import argparse
import json
import secrets
from pathlib import Path
import time
import traceback

from first_sync_smoke import PIPELINE
from first_sync_ui_e2e import FirstSyncUI, SOURCE, SINK


class SubmissionUI(FirstSyncUI):
    def __init__(self, cli, image, out):
        super().__init__(cli, image, out, 'submission')
        self.receipt.update(format='openetl-submission-ui/v1', scope='standalone/sqlite MySQL snapshot+CDC -> ClickHouse HTTP')

    def select_task(self, name, target):
        self.ui('remove_previous_response_faults', 'await page.unrouteAll({behavior:"wait"});')
        self.browser('goto', self.url + '/#/pipelines/new?step=scenario')
        self.ui('select_real_connections_' + name,
            "await page.getByTestId('wizard-pipeline-name').fill(" + json.dumps(name) + ");\n"
            "await page.getByTestId('wizard-step-source').click();\n"
            "await page.getByTestId('wizard-source-connection').selectOption('" + SOURCE + "');\n"
            "await page.getByTestId('source-intro-table').selectOption('orders');\n"
            "await page.getByTestId('wizard-step-sink').click();\n"
            "await page.getByTestId('wizard-sink-connection').selectOption('" + SINK + "');\n"
            "await page.getByTestId('sink-context').waitFor();\n"
            "await page.locator('[data-field-path=\"sink.config.table\"] input').fill(" + json.dumps(target) + ");\n"
            "await page.getByTestId('wizard-step-transform').click();\n"
            "await page.getByTestId('wizard-step-safety').click();\n"
            "await page.getByTestId('wizard-validate').click();\n"
            "await page.getByTestId('wizard-preflight-result').waitFor();\n"
            "await page.getByTestId('wizard-step-confirm').click();")

    def install_fault(self, mode):
        self.ui('install_real_response_fault_' + mode, """
await page.unrouteAll({behavior:'wait'});
page.__fr = { mode: MODE, creates: [], starts: [], startCodes: [], stage: '', release: null };
const gate = async (stage) => {
  page.__fr.stage = stage;
  await new Promise(resolve => { page.__fr.release = resolve; });
  page.__fr.release = null;
};
await page.route('**/api/v2/specs/validate', async route => {
  if (page.__fr.mode === 'gates') await gate('validating');
  await route.continue();
});
await page.route('**/api/v2/pipelines', async route => {
  if (route.request().method() !== 'POST') return route.continue();
  if (page.__fr.mode === 'gates') await gate('saving');
  const response = await route.fetch();
  const body = await response.json();
  page.__fr.creates.push(body.id);
  if (page.__fr.mode === 'lost-create') return route.abort('failed');
  await route.fulfill({response});
});
await page.route('**/api/v2/pipelines/*/start', async route => {
  page.__fr.starts.push(route.request().url().split('/pipelines/')[1].split('/')[0]);
  if (['gates','start-failure'].includes(page.__fr.mode)) await gate('starting');
  const response = await route.fetch();
  page.__fr.startCodes.push(response.status());
  if (page.__fr.mode === 'lost-start') return route.abort('failed');
  await route.fulfill({response});
});
""".replace('MODE', json.dumps(mode)))

    def gated_stage(self, stage):
        self.ui('submit_mutex_' + stage, """
const deadline = Date.now()+15000;
while (page.__fr.stage !== STAGE || !page.__fr.release) {
  if (Date.now()>deadline) throw new Error('stage not reached');
  await page.waitForTimeout(50);
}
const button = page.getByTestId('wizard-create-start');
if (!(await button.isDisabled())) throw new Error('submit enabled during stage');
await button.evaluate(element => element.click());
if (!(await page.getByTestId('wizard-submission-stage').isVisible())) throw new Error('stage not visible');
""".replace('STAGE', json.dumps(stage)))

    def release(self):
        self.ui('release_real_request', 'page.__fr.release();')

    def observation(self):
        return self.ui('read_submission_request_identity', 'return JSON.stringify({creates:page.__fr.creates,starts:page.__fr.starts,start_codes:page.__fr.startCodes});', data=True)

    def wait_recovery(self):
        self.ui('unfinished_submission_can_be_retried', """
await page.getByTestId('wizard-submission-recovery').waitFor();
await page.waitForFunction(() => {
  const button=document.querySelector('[data-testid="wizard-resume-submission"]');
  return button && !button.disabled;
});
if (!(await page.evaluate(() => Boolean(localStorage.getItem('etl_wizard_submission_v1'))))) throw new Error('pending identity lost');
""")

    def resumed(self, name, target):
        task=self.wait('same saved task running',lambda: row if (row:=self.pipeline_named(name)) and row.get('status')=='running' else None)
        self.ui('same_task_detail_identity', "await page.getByTestId('pipeline-detail-page').waitFor();\n"
            "if (await page.getByTestId('pipeline-detail-page').getAttribute('data-pipeline-key') !== " + json.dumps(task['id']) + ") throw new Error('different task route');")
        self.match_table(target, name + '_100_rows_match_by_key_and_fields')
        _,versions=self.http('GET','pipelines/'+task['id']+'/versions')
        self.check(name+'_one_saved_version',len(versions.get('versions',[]))==1)
        return task

    def run(self):
        self.prepare();self.started=True
        self.compose('up','-d','mysql','clickhouse')
        if Path(self.cli).name == 'podman':
            # A temporary Podman service has no systemd health timers. Run the
            # unchanged real Compose TCP/HTTP probes before the dependent app.
            # No health status is synthesized and Docker keeps its own scheduler.
            self.receipt['manual_compose_health_probes'] = True
            for service in ['mysql','clickhouse']:
                self.wait(service+' real health probe',lambda service=service:
                    self.command([self.cli,'healthcheck','run',self.project+'-'+service],check=False).returncode == 0)
        self.compose('up','-d');self.wait_ready()
        self.wait_rows(self.source_rows(),'initial_real_snapshot')
        self.capture_executable()
        demo=self.pipeline_named(PIPELINE);self.http('POST','pipelines/'+demo['id']+'/stop')
        self.setup_catalog()
        self.browser_started=True
        self.browser('open',self.url+'/#/settings');self.browser('localstorage-set','etl_lang','en');self.browser('reload')
        self.ui('actual_token_login',"await page.getByTestId('settings-token-input').fill("+json.dumps(self.token)+");\n"
            "await page.getByTestId('settings-remember-token').check();\n"
            "await page.getByRole('button',{name:'Save Token',exact:true}).click();")
        self.check('submission_lookup_requires_auth',self.api('submissions/lookup',None)[0]==401 and self.api('submissions/lookup','wrong-token')[0]==401)

        name,target='fr-c1-double','fr_c1_double'
        self.select_task(name,target);self.install_fault('gates')
        self.ui('begin_single_submission',"await page.getByTestId('wizard-create-start').click();")
        for stage in ['validating','saving','starting']:
            self.gated_stage(stage);self.release()
        task=self.resumed(name,target);observed=self.observation()
        self.check('double_click_one_create_and_start',observed['creates']==[task['id']] and observed['starts']==[task['id']])

        name,target='fr-c1-lost-create','fr_c1_lost_create'
        self.select_task(name,target);self.install_fault('lost-create')
        self.ui('discard_successful_create_response',"await page.getByTestId('wizard-create-start').click();")
        self.wait_recovery();observed=self.observation()
        self.check('lost_create_saved_once_without_start',len(observed['creates'])==1 and not observed['starts'])
        original=observed['creates'][0]
        self.compose('restart','etl')
        task=self.wait('restart restores saved task stopped',lambda: row if (row:=self.pipeline_named(name)) and row.get('status')=='stopped' else None)
        self.check('restart_does_not_implicitly_start_created_task',task['id']==original and task.get('generation',0)==0)
        self.browser('reload');self.wait_recovery()
        self.ui('refresh_recovers_same_saved_submission',"page.__fr.mode='normal';\nawait page.getByTestId('wizard-resume-submission').click();")
        task=self.resumed(name,target);observed=self.observation()
        self.check('lost_create_refresh_restart_same_id',task['id']==original and observed['creates']==[original] and observed['starts']==[original])

        name,target='fr-c1-start-failure','fr_c1_start_failure'
        self.select_task(name,target);self.install_fault('start-failure')
        self.ui('begin_task_before_permission_failure',"await page.getByTestId('wizard-create-start').click();")
        self.gated_stage('starting')
        temporary_password = secrets.token_hex(16)
        self.secrets.append(temporary_password)
        try:
            self.source("ALTER USER 'etl'@'%' IDENTIFIED BY '"+temporary_password+"';")
            self.release();self.wait_recovery()
            observed=self.observation();original=observed['creates'][0]
            self.check('real_start_failure_retains_saved_task',self.pipeline_named(name)['id']==original and observed['start_codes'][0]>=400)
        finally:
            self.source("ALTER USER 'etl'@'%' IDENTIFIED BY '"+self.source_password+"';")
        self.ui('retry_only_same_task_start',"page.__fr.mode='normal';\nawait page.getByTestId('wizard-resume-submission').click();")
        task=self.resumed(name,target);observed=self.observation()
        self.check('start_retry_does_not_create_another_task',task['id']==original and observed['creates']==[original] and observed['starts']==[original,original] and observed['start_codes'][0]>=400 and observed['start_codes'][1]==200)

        name,target='fr-c1-lost-start','fr_c1_lost_start'
        self.select_task(name,target);self.install_fault('lost-start')
        self.ui('discard_actual_start_response',"await page.getByTestId('wizard-create-start').click();")
        self.wait_recovery();original=self.observation()['creates'][0]
        task=self.wait('real task runs despite lost response',lambda: row if (row:=self.pipeline_named(name)) and row.get('status')=='running' else None)
        generation=task['generation']
        self.browser('reload')
        self.ui('lost_start_reads_state_before_retry',"page.__fr.mode='normal';\nawait page.getByTestId('wizard-resume-submission').click();")
        task=self.resumed(name,target);observed=self.observation()
        self.check('lost_start_no_second_generation_or_start',task['id']==original and task['generation']==generation and observed['starts']==[original] and observed['creates']==[original])

        name,target='fr-c1-save-only-choice','fr_c1_save_only_choice'
        self.compose('stop','clickhouse')
        try:
            self.select_task(name,target);self.install_fault('lost-create')
            self.ui('save_only_during_real_sink_outage',"await page.getByTestId('wizard-create-no-start').click();")
            self.wait_recovery();observed=self.observation();original=observed['creates'][0]
            self.check('save_only_retains_creation_without_start',observed['creates']==[original] and observed['starts']==[] and self.pipeline_named(name)['status']=='stopped')
        finally:
            self.compose('start','clickhouse')
            if Path(self.cli).name=='podman':
                self.wait('restored sink real health probe',lambda:self.command([self.cli,'healthcheck','run',self.project+'-clickhouse'],check=False).returncode==0)
        self.wait('restored sink accepts authenticated SQL',lambda:
            (result:=self.target('SELECT 1',check=False)).returncode==0 and result.stdout.strip()=='1')
        self.check('restored_sink_accepts_authenticated_sql',True)
        self.ui('explicit_start_choice_keeps_same_submission',"""
page.__fr.mode='normal';
await page.getByTestId('wizard-step-safety').click();
// Wait for this check's real response, rather than an earlier visible result.
const [response] = await Promise.all([
  page.waitForResponse(response => response.url().endsWith('/api/v2/specs/validate') && response.request().method() === 'POST'),
  page.getByTestId('wizard-validate').click(),
]);
const checked = await response.json();
if (!response.ok() || checked.valid !== true) throw new Error('restored sink configuration check failed');
await page.waitForFunction(() => !document.querySelector('[data-testid="wizard-validate"]').disabled);
await page.getByTestId('wizard-preflight-result').waitFor();
await page.getByTestId('wizard-step-confirm').click();
const start = page.getByTestId('wizard-create-start');
const confirmation = page.getByTestId('wizard-start-despite-warning').locator('input[type="checkbox"]');
if (await confirmation.count()) {
  if (!(await start.isDisabled())) throw new Error('warning confirmation gate missing');
  await confirmation.check();
}
await start.click();
""")
        task=self.resumed(name,target);observed=self.observation()
        self.check('explicit_start_after_save_only_no_new_task',task['id']==original and observed['creates']==[original] and observed['starts']==[original])
        self.browser('screenshot','--filename',str(self.out/'same-task-result.png'))
        self.receipt['result']='passed'


def main():
    parser=argparse.ArgumentParser();parser.add_argument('--cli',required=True);parser.add_argument('--image',required=True);parser.add_argument('--out',type=Path,required=True)
    args=parser.parse_args();args.out.mkdir(parents=True,exist_ok=False)
    probe=SubmissionUI(args.cli,args.image,args.out)
    try: probe.run()
    except Exception as error:
        probe.receipt.update(result='failed',error=probe.safe(error),error_trace=probe.safe(traceback.format_exc()))
        print('ERROR '+probe.safe(error),flush=True)
    finally: probe.close()
    return 0 if probe.receipt.get('result')=='passed' else 1


if __name__=='__main__':raise SystemExit(main())
