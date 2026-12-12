#!/usr/bin/env python3
"""Use task-owned C7 fixtures. Editor checks use the real API; health payloads
are explicit UI projection fixtures, not standalone runtime certification.
Secrets and browser scripts are kept in the private evidence directory.
"""
from pathlib import Path
import sys,os,subprocess,json,argparse
from ch_c7_e2e import C7
class UI(C7):
 def cmd(self,argv,**kw):
  argv=[x.replace('127.0.0.1:28000:8001','127.0.0.1:28100:8001').replace('127.0.0.1:28080:8000','127.0.0.1:28180:8000') for x in argv]
  return super().cmd(argv,**kw)
 def browser(self,*argv):
  return self.cmd(['playwright-cli','-s='+self.case,'--raw',*argv],timeout=90).stdout.strip()
 def ui(self,name,code):
  file=self.private/(name+'.js');file.write_text('async (page) => {\n'+code+'\nreturn true;\n}');file.chmod(0o600)
  result = self.browser('run-code','--filename',str(file))
  self.check(name,result=='true', response=result if result!='true' else None)
 def close(self):
  self.browser('close')
  log=self.cmd([self.args.cli,'logs',self.app],check=False).stdout
  (self.out/'app.log').write_text(self.safe(log));self.cmd([self.args.cli,'rm','-f',self.app],check=False)
  self.result['passed']='error' not in self.result and all(c['passed'] for c in self.result['checks'])
  (self.out/'result.json').write_text(self.safe(json.dumps(self.result,indent=2))+'\n')
parser = argparse.ArgumentParser(description='Real embedded C7 editor round-trip and explicitly stubbed health projection checks.')
parser.add_argument('--out', type=Path, required=True)
parser.add_argument('--image', required=True)
parser.add_argument('--cli', default='podman')
parser.set_defaults(source='mysql_snapshot_cdc', protocol='http', backend='sqlite', tables=1, shards=1, faults=False)
a = parser.parse_args()
h=UI(a);h.app='c7-ui-app';h.url='http://127.0.0.1:28100/api/v2/'
h.result['format']='openetl-ch-c7-ui/v1'
h.result['scope']='real embedded editor/API and explicit health projection fixtures'
try:
 h.prepare();(h.data/'empty.jsonl').write_text('')
 spec={'name':'c7-ui-policy','source':{'type':'file','config':{'path':'/app/data/empty.jsonl','format':'json'}},'sink':{'type':'file_sink','config':{'output_dir':'/app/data/output','format':'jsonl'}},'parallelism':{'max_unavailable_shard_ratio':0.5,'sharding':{'logical_shards':2,'strategy':'round_robin'},'execution':{'max_active_shards':2,'transform_workers':3,'sink_concurrency':1}}}
 h.pipeline_id=h.http('POST','pipelines',{'spec':spec})[1]['id'];h.result['pipeline_id']=h.pipeline_id
 route='http://127.0.0.1:28180/#/designer?edit='+h.pipeline_id
 h.browser('open','about:blank')
 h.ui('real_embedded_editor_loads_policy',f"await page.addInitScript((token)=>{{localStorage.setItem('etl_api_token',token);localStorage.setItem('etl_lang','en');}}, {json.dumps(h.token)}); await page.goto({json.dumps(route)}); await page.waitForLoadState('networkidle'); await page.locator('#dag-pipeline-name').waitFor(); if(await page.locator('#dag-pipeline-name').inputValue()!=='c7-ui-policy')throw Error('wrong task');")
 snapshot=h.browser('snapshot');(h.out/'editor-snapshot.txt').write_text(h.safe(snapshot))
 h.ui('loaded_hidden_ratio_survives_yaml_export',"await page.getByRole('button',{name:'YAML',exact:true}).click(); const text=await page.getByTestId('dag-yaml').inputValue(); if(!/max_unavailable_shard_ratio: 0.5/.test(text)) throw Error('ratio lost');")
 h.ui('editor_update_reaches_real_api_with_hidden_ratio',"await page.locator('#dag-pipeline-name').fill('c7-ui-policy-edited'); const pending=page.waitForResponse(r=>r.url().endsWith('/api/v2/pipelines')&&r.request().method()==='PUT'); await page.getByRole('button',{name:'Update Pipeline',exact:true}).click(); const response=await pending; if(!response.ok())throw Error('update failed '+response.status()); const body=response.request().postDataJSON(); if(body.spec.parallelism.max_unavailable_shard_ratio!==0.5)throw Error('update ratio lost');")
 stored=h.http('GET','pipelines/'+h.pipeline_id+'/spec')[1]['spec'];h.check('server_retains_editor_ratio',stored['parallelism']['max_unavailable_shard_ratio']==0.5)
 h.ui('draft_retains_hidden_ratio',f"await page.goto({json.dumps(route)}); await page.waitForLoadState('networkidle'); await page.locator('#dag-pipeline-name').fill('c7-unsaved-draft'); await page.waitForFunction((key)=>JSON.parse(localStorage.getItem(key)||'{{}}').pipelineName==='c7-unsaved-draft','etl_dag_draft_v1:'+{json.dumps(h.pipeline_id)}); const draft=await page.evaluate((key)=>JSON.parse(localStorage.getItem(key)), 'etl_dag_draft_v1:'+{json.dumps(h.pipeline_id)}); if(draft.maxUnavailableShardRatio!==0.5)throw Error('draft ratio lost'); await page.evaluate((draft)=>localStorage.setItem('etl_dag_draft_v1:__new__',JSON.stringify(draft)),draft); page.once('dialog', dialog=>dialog.accept()); await page.goto('http://127.0.0.1:28180/?c7=draft-restore#/designer'); await page.waitForLoadState('networkidle'); await page.getByRole('button',{{name:'YAML',exact:true}}).click(); const restored=await page.getByTestId('dag-yaml').inputValue(); if(!/max_unavailable_shard_ratio: 0.5/.test(restored))throw Error('restored ratio lost'); if(!/logical_shards: 2/.test(restored)||!/max_active_shards: 2/.test(restored))throw Error('restored policy denominator/concurrency lost'); if(!/transform_workers: 3/.test(restored)||!/sink_concurrency: 1/.test(restored))throw Error('restored execution limits lost');")
 # Use a fresh owned tab so draft beforeunload handlers cannot interrupt the independent health projections.
 h.browser('tab-new','about:blank')
 h.ui('health_projection_ignores_stale_shard_generation',f"await page.route('**/api/v2/pipelines',route=>route.fulfill({{json:{{pipelines:[{{id:{json.dumps(h.pipeline_id)},name:'c7-ui-policy-edited',status:'running',dlq_backlog:0,dlq_backlog_known:true,stats:{{shard_availability:{{generation:2,unavailable_shards:0,threshold_exceeded:false}}}}}}]}}}})); await page.route('**/api/v2/metrics',route=>route.fulfill({{json:{{pipelines:[{{id:{json.dumps(h.pipeline_id)},name:'c7-ui-policy-edited',status:'running',health:'degraded',shard_generation:1,unavailable_shards:1,shard_threshold_exceeded:true}}]}}}})); page.once('dialog', dialog=>dialog.accept()); await page.goto('http://127.0.0.1:28180/?c7=stale-health#/pipelines'); await page.waitForLoadState('networkidle'); const row=page.locator('.pipeline-row').filter({{hasText:'c7-ui-policy-edited'}}); await row.waitFor(); if(await row.locator('[data-health]').getAttribute('data-health')==='failed'||await row.locator('[data-health]').getAttribute('data-health')==='degraded')throw Error('stale shard fact applied');")
 h.ui('health_projection_over_threshold_reports_failed_during_drain',f"await page.unroute('**/api/v2/pipelines'); await page.unroute('**/api/v2/metrics'); await page.route('**/api/v2/metrics',route=>route.fulfill({{json:{{pipelines:[]}}}})); await page.route('**/api/v2/pipelines',route=>route.fulfill({{json:{{pipelines:[{{id:{json.dumps(h.pipeline_id)},name:'c7-ui-policy-edited',status:'draining',dlq_backlog:0,dlq_backlog_known:true,stats:{{shard_availability:{{generation:2,unavailable_shards:2,threshold_exceeded:true}}}}}}]}}}})); await page.goto('http://127.0.0.1:28180/?c7=threshold#/pipelines'); await page.waitForLoadState('networkidle'); const row=page.locator('.pipeline-row').filter({{hasText:'c7-ui-policy-edited'}}); await row.waitFor(); await row.locator('[data-health=failed]').waitFor();")
except Exception as e:
 h.result['error']=h.safe(e);raise
finally:h.close()
