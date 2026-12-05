#!/usr/bin/env python3
"""Fixed hardware CH-C5 workload, real app/SQL/ClickHouse, owned fixtures only."""
import argparse,base64,hashlib,json,math,os,platform,secrets,shutil,ssl,statistics,subprocess,time,urllib.request,urllib.error,uuid
from pathlib import Path

ROOT=Path(__file__).resolve().parents[1]
LIMITS={'max_inflight_records':256,'max_inflight_bytes':131072,'max_batch_records':64,'max_batch_bytes':65536,'max_parallelism':4}

def digest(path):return hashlib.sha256(Path(path).read_bytes()).hexdigest()
def source_hash():
    files=subprocess.check_output(['git','ls-files'],cwd=ROOT,text=True).splitlines()+subprocess.check_output(['git','ls-files','--others','--exclude-standard'],cwd=ROOT,text=True).splitlines()
    h=hashlib.sha256()
    for name in sorted(set(files)):
        if name.startswith(('internal/','web/src/','resource/','manifest/')) or name in ['main.go','go.mod','go.sum']:
            path=ROOT/name
            if path.is_file():h.update(name.encode()+b'\0'+path.read_bytes())
    return h.hexdigest()

class Capacity:
    def __init__(self,args):
        self.a=args;self.prefix='it12-cap-'+uuid.uuid4().hex[:10];self.private=ROOT/'.test'/self.prefix;self.private.mkdir(parents=True)
        self.created=[];self.network=False;self.token=secrets.token_hex(24);self.key=base64.b64encode(secrets.token_bytes(32)).decode();self.password=secrets.token_hex(24)
        self.env=self.private/'env';self.env.write_text('ETL_API_TOKEN='+self.token+'\nETL_SPEC_ENCRYPTION_KEY='+self.key+'\nGOMAXPROCS=2\n');self.env.chmod(0o600)
        self.context=ssl._create_unverified_context()
        self.report={'format':'openetl-runtime-capacity/v1','source_commit':subprocess.check_output(['git','rev-parse','HEAD'],cwd=ROOT,text=True).strip(),'source_sha256':source_hash(),'binary_sha256':digest(args.binary),'image_digest':self.cli('image','inspect',args.image,'--format','{{.Id}}').strip(),'profile':{'cpus':2,'memory_bytes':1073741824,'gomaxprocs':2,'mode':'standalone/production/sqlite/TLS/uid1001','architecture':platform.machine()},'rows_per_pipeline':args.rows,'limits':LIMITS,'policy':{'rss_p95_max_bytes':int(.8*1073741824),'rationale':'20% headroom under the fixed 1 GiB container; warning by default, explicit enforce only'},'cases':[]}
    def cli(self,*args):
        p=subprocess.run([self.a.cli,*map(str,args)],cwd=ROOT,text=True,capture_output=True,timeout=180)
        if p.returncode:raise RuntimeError('container command failed: '+p.stderr[-1200:].replace(self.password,'[redacted]').replace(self.token,'[redacted]').replace(self.key,'[redacted]'))
        return p.stdout
    def request(self,path,body=None,base=None):
        req=urllib.request.Request((base or self.base)+path,data=None if body is None else json.dumps(body).encode(),headers={'X-API-Token':self.token,'Content-Type':'application/json'})
        try:
            with urllib.request.urlopen(req,context=self.context,timeout=30) as r:return json.load(r)
        except urllib.error.HTTPError as error:
            text=error.read().decode()
            for secret in [self.token,self.key,self.password]:text=text.replace(secret,'[redacted]')
            Path(self.a.output).with_suffix('.error.json').write_text(text)
            raise RuntimeError('API rejected owned fixture: '+text)

    def query(self,query):
        return self.cli('exec',self.ch,'clickhouse-client','--password',self.password,'--query',query).strip()
    def wait(self,check,seconds=60):
        deadline=time.monotonic()+seconds
        while time.monotonic()<deadline:
            try:
                value=check()
                if value:return value
            except Exception:pass
            time.sleep(.1)
        raise RuntimeError('owned service/scenario did not become ready')
    def setup(self):
        self.cli('network','create',self.prefix);self.network=True
        ch_data=self.private/'ch-data';ch_logs=self.private/'ch-logs'
        ch_data.mkdir();ch_data.chmod(0o777);ch_logs.mkdir();ch_logs.chmod(0o777)
        self.ch=self.prefix+'-ch';self.created.append(self.ch)
        self.cli('run','-d','--name',self.ch,'--network',self.prefix,'-v',str(ch_data)+':/var/lib/clickhouse','-v',str(ch_logs)+':/var/log/clickhouse-server','-e','CLICKHOUSE_PASSWORD='+self.password,'-e','CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1','docker.io/clickhouse/clickhouse-server:24.3-alpine')
        self.wait(lambda:self.query('SELECT 1')=='1')
        self.report['dependencies']={'clickhouse_version':self.query('SELECT version()'),'clickhouse_image':self.cli('image','inspect','docker.io/clickhouse/clickhouse-server:24.3-alpine','--format','{{.Id}}').strip()}
        self.proxy=self.prefix+'-proxy';self.created.append(self.proxy)
        self.cli('run','-d','--name',self.proxy,'--network',self.prefix,'-v',str(Path(self.a.proxy).resolve())+':/proxy:ro','--entrypoint','/proxy','etl-go-dev:latest','--target','http://'+self.ch+':8123','--delay','20ms')
        subprocess.run(['openssl','req','-x509','-newkey','rsa:2048','-nodes','-keyout',str(self.private/'tls.key'),'-out',str(self.private/'tls.crt'),'-days','1','-subj','/CN=localhost'],check=True,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
        (self.private/'tls.key').chmod(0o644)
        with (self.private/'input.jsonl').open('w') as f:
            for i in range(self.a.rows):f.write(json.dumps({'id':f'key-{i:06d}','value':'x'*512},separators=(',',':'))+'\n')
        (self.private/'config.yaml').write_text('server:\n  address: ":8000"\netl:\n  enabled: true\n  profile: production\n  address: ":8001"\n')
        self.query('CREATE DATABASE capacity')
    def trial(self,n,trial):
        app=self.prefix+f'-app-{n}-{trial}';self.created.append(app)
        data=self.private/f'data-{n}-{trial}';data.mkdir();data.chmod(0o777);(data/'pipes').mkdir();(data/'pipes').chmod(0o777)
        self.cli('run','-d','--name',app,'--network',self.prefix,'--cpus','2','--memory','1g','--env-file',str(self.env),'-e','ETL_MAX_RUNNING_PIPELINES='+str(n),'-p','127.0.0.1::8001','-v',str(self.private)+':/fixture:ro','-v',str(data)+':/data',self.a.image,'--config','/fixture/config.yaml','--profile','production','--role','standalone','--audit-enabled=true','--restore-strict=true','--storage','sqlite','--sqlite-path','/data/etl.db','--data-dir','/data','--specs-dir','/data/pipes','--log-dir','/data/logs','--tls-cert','/fixture/tls.crt','--tls-key','/fixture/tls.key','--etl-api-host','0.0.0.0','--etl-api-port','8001')
        port=self.cli('port',app,'8001').strip().split(':')[-1];self.base='https://127.0.0.1:'+port
        try:self.wait(lambda:self.request('/api/v2/health'))
        except Exception:
            text=self.cli('logs',app)
            for secret in [self.token,self.password,self.key]:text=text.replace(secret,'[redacted]')
            Path(self.a.output).with_suffix('.startup.log').write_text(text)
            raise
        profile=json.loads(self.cli('inspect',app))[0]
        host=profile.get('HostConfig',{})
        if host.get('Memory')!=1073741824 or host.get('CpuQuota',host.get('NanoCpus',0)) not in [200000,2000000000]:raise RuntimeError('runtime did not apply fixed CPU/memory limits')
        if self.cli('exec',app,'id','-u').strip()!='1001':raise RuntimeError('runtime UID is not 1001')
        if self.cli('exec',app,'sha256sum','/app/main').split()[0]!=self.report['binary_sha256']:raise RuntimeError('runtime binary differs from supplied artifact')
        ids=[];tables=[]
        for p in range(n):
            table=f'p{n}_{trial}_{p}';tables.append(table)
            self.query(f'CREATE TABLE capacity.{table} (id String,value String) ENGINE=MergeTree ORDER BY id')
            spec={'name':table,'source':{'type':'file','config':{'path':'/fixture/input.jsonl','format':'json'}},'sink':{'type':'clickhouse','config':{'protocol':'http','version_mode':'append','host':self.proxy,'port':18123,'database':'capacity','table':table,'username':'default','password':self.password}},'batch_size':64,'backpressure_buffer':512,'checkpoint_interval_sec':1,'resource_budget':LIMITS}
            ids.append(self.request('/api/v2/pipelines',{'spec':spec})['id'])
        started=time.monotonic()
        for id in ids:self.request('/api/v2/pipelines/'+id+'/start',{})
        samples=[];maxrecords=maxbytes=maxqueue=waits=0
        deadline=started+240
        while time.monotonic()<deadline:
            metrics=self.request('/api/v2/metrics')['pipelines']
            rss=int(self.cli('exec',app,'sh','-c',"awk '/VmRSS:/{print $2*1024}' /proc/1/status").strip())
            samples.append({'elapsed_seconds':time.monotonic()-started,'rss_bytes':rss,'pipelines':[{'id':m['id'],'records_written':m['records_written'],'backpressure_depth':m['backpressure_depth'],'resource_budget':m.get('resource_budget')} for m in metrics]})
            for m in metrics:
                budget=m['resource_budget'];maxrecords=max(maxrecords,budget['inflight_records_high_water']);maxbytes=max(maxbytes,budget['inflight_bytes_high_water']);maxqueue=max(maxqueue,m['backpressure_depth']);waits=max(waits,sum(x['resource_budget']['backpressure_wait_count'] for x in metrics))
                if m['records_failed'] or m['records_dlq'] or m['status']=='failed':
                    text=json.dumps(metrics,indent=2)+'\n'+self.cli('logs',app)
                    for secret in [self.password,self.token,self.key]:text=text.replace(secret,'[redacted]')
                    Path(self.a.output).with_suffix('.delivery.log').write_text(text)
                    raise RuntimeError('capacity run encountered delivery failure: '+m.get('last_error_code',''))

            if len(metrics)==n and all(m['records_written']==self.a.rows and m['status']!='running' and m['resource_budget']['inflight_records']==0 for m in metrics):break
            time.sleep(.1)
        else:raise RuntimeError('capacity workload timed out')
        elapsed=time.monotonic()-started;target=0;target_facts=[]
        for table in tables:
            facts=self.query(f"SELECT count(),uniqExact(id),countIf(value!=repeat('x',512)) FROM capacity.{table}").split('\t')
            if facts!=[str(self.a.rows),str(self.a.rows),'0']:raise RuntimeError('target data reconciliation failed')
            target+=int(facts[0]);target_facts.append({'table':table,'rows':int(facts[0]),'distinct_keys':int(facts[1]),'invalid_values':int(facts[2])})
        rss=sorted(x['rss_bytes'] for x in samples);point={'pipelines':n,'trial':trial,'result':'passed','target_rows':target,'target_facts':target_facts,'elapsed_seconds':elapsed,'throughput_rows_s':target/elapsed,'rss_p95_bytes':rss[max(0,math.ceil(.95*len(rss))-1)],'max_inflight_records':maxrecords,'max_inflight_bytes':maxbytes,'max_queue_depth':maxqueue,'budget_wait_count':waits,'samples':samples}
        self.report['cases'].append(point);self.write();print(f'{n} pipelines trial {trial}: {point["throughput_rows_s"]:.1f} rows/s, RSS p95 {point["rss_p95_bytes"]/1048576:.1f} MiB',flush=True)
        self.cli('rm','-f',app);self.created.remove(app)
    def write(self):Path(self.a.output).write_text(json.dumps(self.report,indent=2)+'\n')
    def cleanup(self):
        failures=[]
        for name in reversed(self.created):
            try:self.cli('rm','-f',name)
            except Exception as error:failures.append(str(error))
        if self.network:
            try:self.cli('network','rm',self.prefix)
            except Exception as error:failures.append(str(error))
        shutil.rmtree(self.private)
        if failures:raise RuntimeError('owned fixture cleanup failed')

def main():
    p=argparse.ArgumentParser();p.add_argument('--cli',default='docker');p.add_argument('--image',required=True);p.add_argument('--binary',required=True);p.add_argument('--proxy',required=True);p.add_argument('--output',required=True);p.add_argument('--rows',type=int,default=25000);a=p.parse_args()
    if a.rows<1000:raise ValueError('at least 1000 rows required')
    runner=Capacity(a)
    try:
        runner.setup()
        for n in [1,2,4,8]:
            for trial in [1,2,3]:runner.trial(n,trial)
    finally:runner.cleanup()
if __name__=='__main__':main()
