#!/usr/bin/env python3
"""Current budgeted app: real CH ack/crash/reset and live outage/DLQ replay.
The append MergeTree fixture deliberately exposes its duplicate boundary.
"""
import argparse,json,time,sys,hashlib,uuid
from pathlib import Path
from resource_capacity import Capacity,LIMITS
p=argparse.ArgumentParser();p.add_argument('--image',required=True);p.add_argument('--binary',required=True);p.add_argument('--proxy',required=True);p.add_argument('--output',required=True);p.add_argument('--cli',default='docker');p.add_argument('--diagnostics',action='store_true');a=p.parse_args();a.rows=1000
c=Capacity(a);checks=[]
c.report["rows_per_pipeline"]=8
c.report["limits"]={**LIMITS,"max_batch_records":2,"max_batch_bytes":4096,"max_inflight_records":4,"max_inflight_bytes":8192}
c.report["result"]="failed"
def check(name,condition,**facts):
 checks.append({'name':name,'result':'passed' if condition else 'failed',**facts})
 if not condition:raise AssertionError(name)
def facts(table):return [int(x) for x in c.query(f"SELECT count(),uniqExact(id),countIf(value!=repeat('x',512)) FROM capacity.{table}").split('\t')]
def complete(id):
 metrics=c.request('/api/v2/metrics')['pipelines']
 for m in metrics:
  if m['id']==id and m['status']!='running' and m['resource_budget']['inflight_records']==0:return m
 return None
try:
 c.setup()
 if a.diagnostics:
  with c.env.open('a')as f:f.write('ETL_DIAGNOSTICS_SAMPLE_EVERY=1\n')
 def events(id):return c.request('/api/v2/events?pipeline_id='+id+'&limit=1000')['items']
 def settled(id):
  page=c.request('/api/v2/events?pipeline_id='+id+'&limit=1000');observer=page['observer']
  return page if observer['queue']==0 and observer['saved']+observer['save_failed']==observer['enqueued'] else None

 c.cli('rm','-f',c.proxy);c.created.remove(c.proxy)
 c.created.append(c.proxy);c.cli('run','-d','--name',c.proxy,'--network',c.prefix,'-v',str(Path(a.proxy).resolve())+':/proxy:ro','--entrypoint','/proxy','etl-go-dev:latest','--target','http://'+c.ch+':8123','--delay','1s')
 with(c.private/'input.jsonl').open('w')as f:
  for i in range(8):f.write(json.dumps({'id':f'key-{i:06d}','value':'x'*512})+'\n')
 data=c.private/'recovery-data';data.mkdir();data.chmod(0o777);(data/'pipes').mkdir();(data/'pipes').chmod(0o777)
 app=c.prefix+'-app';c.created.append(app)
 c.cli('run','-d','--name',app,'--network',c.prefix,'--cpus','2','--memory','1g','--env-file',str(c.env),'-p','127.0.0.1::8001','-v',str(c.private)+':/fixture:ro','-v',str(data)+':/data',a.image,'--config','/fixture/config.yaml','--profile','production','--role','standalone','--audit-enabled=true','--storage','sqlite','--sqlite-path','/data/etl.db','--specs-dir','/data/pipes','--log-dir','/data/logs','--tls-cert','/fixture/tls.crt','--tls-key','/fixture/tls.key','--etl-api-host','0.0.0.0','--etl-api-port','8001')
 c.base='https://127.0.0.1:'+c.cli('port',app,'8001').strip().split(':')[-1]
 c.wait(lambda:c.request('/api/v2/health'))
 runtime_sha=c.cli('exec',app,'sha256sum','/app/main').split()[0];runtime_uid=c.cli('exec',app,'id','-u').strip()
 check('current artifact executes as production uid',runtime_sha==c.report['binary_sha256'] and runtime_uid=='1001',binary_sha256=runtime_sha,uid=runtime_uid)
 def create(table,interval):
  c.query(f'CREATE TABLE capacity.{table}(id String,value String)ENGINE=MergeTree ORDER BY id')
  limits=dict(LIMITS);limits.update(max_batch_records=2,max_batch_bytes=4096,max_inflight_records=4,max_inflight_bytes=8192)
  spec={'name':table,'source':{'type':'file','config':{'path':'/fixture/input.jsonl','format':'json'}},'sink':{'type':'clickhouse','config':{'protocol':'http','version_mode':'append','host':c.proxy,'port':18123,'database':'capacity','table':table,'user':'default','password':c.password}},'batch_size':2,'backpressure_buffer':16,'checkpoint_interval_sec':interval,'resource_budget':limits,'retry':{'max_attempts':2 if a.diagnostics else 1,'initial_interval_ms':10,'max_interval_ms':10},'dlq':{'enable':True}}
  return c.request('/api/v2/pipelines',{'spec':spec})['id']
 crash=create('crash',120)
 c.request('/api/v2/pipelines/'+crash+'/start',{})
 c.wait(lambda:facts('crash')[0]>=4)
 before=c.request('/api/v2/pipelines/'+crash+'/checkpoint')['checkpoint']['position']
 position=json.loads(before) if isinstance(before,str) else before
 source=position.get('source',position)
 if isinstance(source,str):source=json.loads(source)
 acknowledged=facts('crash')[0]
 check('ack ahead of checkpoint',acknowledged>=4 and 0<source.get('offset',-1)<acknowledged,checkpoint=before,acknowledged_rows=acknowledged,source_offset=source.get('offset'))
 if a.diagnostics:
  c.wait(lambda:sum(e['records']for e in events(crash)if e['kind']=='sink_ack')>=4)
  pre=events(crash);old_run=next(e['run_id']for e in pre if e['kind']=='start')
  ack_batches={e['batch_id']for e in pre if e['kind']=='sink_ack' and e['run_id']==old_run}
  committed_batches={e.get('batch_id')for e in pre if e['kind']=='checkpoint' and e['outcome']=='success' and e['run_id']==old_run}
  check('retained ACK event without checkpoint for same batch',bool(ack_batches-committed_batches),ack_batches=len(ack_batches),checkpoint_batches=len(committed_batches),run_id=old_run)
 c.cli('kill','--signal','KILL',app);c.cli('start',app)
 c.wait(lambda:c.request('/api/v2/health'));c.wait(lambda:complete(crash),60)
 recovered=facts('crash');check('crash/restart retains all keys',recovered[1]==8 and recovered[2]==0 and recovered[0]>=8,rows=recovered[0],keys=recovered[1])
 if a.diagnostics:
  c.wait(lambda:len({e['run_id']for e in events(crash)if e['kind']=='start'})>=2)
  current=events(crash);check('restart retains old run and allocates new run',any(e['run_id']==old_run for e in current) and len({e['run_id']for e in current if e['kind']=='start'})>=2)
 c.request('/api/v2/pipelines/'+crash+'/stop',{});c.wait(lambda:complete(crash),60)
 c.request('/api/v2/pipelines/'+crash+'/checkpoint/reset',{});c.request('/api/v2/pipelines/'+crash+'/start',{})
 c.wait(lambda:complete(crash),60)
 reset=facts('crash');check('reset exposes append duplicate boundary',reset[1]==8 and reset[0]>=recovered[0]+8 and reset[2]==0,rows=reset[0])
 if a.diagnostics:
  c.wait(lambda:any(e['kind']=='checkpoint_reset'for e in events(crash)))
  paused=create('paused',1);c.request('/api/v2/pipelines/'+paused+'/start',{})
  c.wait(lambda:facts('paused')[0]>=2)
  c.request('/api/v2/pipelines/'+paused+'/pause',{});c.wait(lambda:complete(paused),60)
  c.wait(lambda:any(e['kind']=='pause'for e in events(paused)))
  c.request('/api/v2/pipelines/'+paused+'/resume',{});c.wait(lambda:complete(paused),60)
  c.wait(lambda:any(e['kind']=='resume'for e in events(paused)))
  check('pause/resume retains all business keys',facts('paused')[1]==8 and facts('paused')[2]==0)
 outage=create('outage',1);c.request('/api/v2/pipelines/'+outage+'/start',{})
 c.wait(lambda:facts('outage')[0]>=2)
 c.cli('stop','--time','0',c.proxy)
 c.wait(lambda:complete(outage),60)
 dlq=c.request('/api/v2/dlq/'+outage+'?limit=100')
 check('live target outage persists DLQ',dlq.get('total_known') is True and dlq.get('total',0)>0,dlq=dlq.get('total'))
 check('outage rows accounted',facts('outage')[1]+dlq['total']==8)
 if a.diagnostics:
  c.wait(lambda:len([e for e in events(outage)if e['kind']=='dlq' and e['outcome']=='success'])==dlq['total'])
  original_links={e['linked_id']for e in events(outage)if e['kind']=='dlq' and e['outcome']=='success'}
  check('outage emits unsampled retry and durable capture',bool(original_links) and any(e['kind']=='retry'for e in events(outage)),linked_rows=len(original_links))
 c.cli('start',c.proxy)
 replay=c.request('/api/v2/dlq/'+outage+'/replay',{})
 c.wait(lambda:facts('outage')[1]==8,60)
 after=c.request('/api/v2/dlq/'+outage+'?limit=100')
 check('durable replay removes acknowledged DLQ',after.get('total')==0 and facts('outage')[2]==0,replay=replay)
 if a.diagnostics:
  c.wait(lambda:len([e for e in events(outage)if e['kind']=='replay' and e['outcome']=='success'])==len(original_links))
  done=events(outage);replayed_links={e['linked_id']for e in done if e['kind']=='replay' and e['outcome']=='success'}
  check('replay links original capture and acknowledged cleanup',replayed_links==original_links and original_links<={e.get('linked_id')for e in done if e['kind']=='sink_ack'},linked_rows=len(replayed_links))
  pages={id:c.wait(lambda id=id:settled(id))for id in [crash,paused,outage]}
  raw=json.dumps(pages)
  check('event allowlist contains no secrets or complete business payload',all(secret not in raw for secret in [c.password,c.token,c.key,'x'*512,'key-000000']))
  check('complete selected incident timeline has no observer drop/save failure',all(p['observer']['dropped']==0 and p['observer']['save_failed']==0 and p['observer']['invalid']==0 for p in pages.values()))
  for page in pages.values():
   for e in page['items']:
    uuid.UUID(e['pipeline_id']);uuid.UUID(e['run_id'])
    if e.get('batch_id'):uuid.UUID(e['batch_id'])
    if e['kind']=='checkpoint' and e['outcome']=='success':check('checkpoint is digest-only',len(e['position_sha256'])==64 and 'position'not in e and 'payload'not in e)
  c.report['event_pages']=pages
 c.report["result"]="passed"
finally:
 c.report.update(format='openetl-diagnostic-recovery/v1' if a.diagnostics else 'openetl-resource-recovery/v1',checks=checks);c.write();c.cleanup()
